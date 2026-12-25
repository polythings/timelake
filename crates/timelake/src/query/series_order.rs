//! Series order (spec 26): scans under a run aggregate ([`super::runs`]) or a window over each
//! series in time order read each series' rows in time order, so runs from different partitions
//! join exactly and windows need no sort. Settings `series-order` and `window-series-order` choose
//! which files are merged for it.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, JoinType, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::datasource::provider_as_source;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::expr::Sort;
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, ExprSchemable, Extension, LogicalPlan, Operator, Projection, SubqueryAlias, Window,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::prelude::Expr;

use super::asof::AsofJoin;
use super::in_time_order::InTimeOrder;
use super::provider::{Kind, TimelakeProvider};
use super::rollup::unalias;
use super::runs::over_readings;
use super::settings::{SERIES_ORDER, WINDOW_SERIES_ORDER};
use crate::table::LiveEntry;
use crate::write::file_partition;
use timelake_format::{AutoBool, SeriesOrder as Setting};

/// How a scan under a signal aggregate reads each series in time order (setting `series-order`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Order {
    /// Only copies merged (with dedup on read): files that overlap are the aggregate's error.
    Segments,
    /// Files that overlap or aren't sorted merged too, with the files in the time they span.
    Auto,
    /// All files merged.
    Merge,
    /// All files merged if they're in one time partition (a window's `auto`); else read as other
    /// scans are, which DataFusion then splits by series and sorts.
    MergeOnePartition,
}

impl Order {
    /// How `files` are read: [`Order::MergeOnePartition`] is a merge if they're all in one time
    /// partition, else no particular order.
    pub(crate) fn for_files<'a>(self, files: impl IntoIterator<Item = &'a LiveEntry>) -> Option<Self> {
        if self != Self::MergeOnePartition {
            return Some(self);
        }
        let mut partitions = files.into_iter().map(|f| file_partition(&f.data_file));
        let first = partitions.next();
        partitions.all(|p| Some(p) == first).then_some(Self::Merge)
    }
}

impl From<Setting> for Order {
    fn from(setting: Setting) -> Self {
        match setting {
            Setting::Auto => Self::Auto,
            Setting::Segments => Self::Segments,
            Setting::Merge => Self::Merge,
        }
    }
}

/// The optimizer rule: the Timelake scans under a signal aggregate over readings read in series
/// order, and other inputs of one brought into the order of the time ([`InTimeOrder`]).
#[derive(Debug)]
pub(super) struct SeriesOrder;

impl OptimizerRule for SeriesOrder {
    fn name(&self) -> &'static str {
        "timelake_series_order"
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        let options = config.options();
        plan.transform_down_with_subqueries(|node| match node {
            LogicalPlan::Aggregate(aggregate) => in_time_order(aggregate, &options),
            LogicalPlan::Window(window) => scans_under_window(window, &options),
            node => Ok(Transformed::no(node)),
        })
    }
}

/// `aggregate` with the readings of its functions over runs in the order of their time, if it has such functions.
fn in_time_order(aggregate: Aggregate, options: &ConfigOptions) -> DfResult<Transformed<LogicalPlan>> {
    let input = &aggregate.input;
    let times: Vec<&Expr> = aggregate.aggr_expr.iter().filter_map(|e| over_readings(e, input.schema())).collect();
    let Some(&time) = times.first() else { return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate))) };
    let wants = |p: &TimelakeProvider| Some(SERIES_ORDER.of(options, p.table().contract()).into());
    let marked = if SERIES_ORDER.session(options) == Some(Setting::Segments) {
        mark_all(LogicalPlan::clone(input), &wants)?
    } else {
        let mut origins = times.iter().map(|time| origin_of(input, column_of(time, input.schema())?));
        let origin = origins.next().flatten().filter(|time| time.role == Role::Time);
        let origin = origin.filter(|time| origins.all(|other| other.as_ref() == Some(time)));
        let marked = match &origin {
            Some(time) if time.order != RowOrder::New => mark_at(LogicalPlan::clone(input), &time.children, &wants)?,
            _ => Transformed::no(LogicalPlan::clone(input)),
        };
        if origin.as_ref().is_some_and(|time| time.order == RowOrder::Kept) || is_in_time_order(input) {
            marked
        } else {
            let sets = aggregate.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_)));
            let groups: Vec<Expr> =
                if sets { vec![] } else { aggregate.group_expr.iter().map(|e| unalias(e).clone()).collect() };
            let over_scan = origin.as_ref().is_some_and(|time| time.order == RowOrder::Joined);
            let (input, mut series) = match origin {
                Some(time) => with_series(marked.data, &time)?,
                None => (marked.data, vec![]),
            };
            series.retain(|column| !groups.contains(column));
            let node = InTimeOrder { input, time: time.clone(), groups, series, over_scan };
            Transformed::yes(LogicalPlan::Extension(Extension { node: Arc::new(node) }))
        }
    };
    marked.map_data(|input| {
        let Aggregate { group_expr, aggr_expr, schema, .. } = aggregate;
        Ok(LogicalPlan::Aggregate(Aggregate::try_new_with_schema(Arc::new(input), group_expr, aggr_expr, schema)?))
    })
}

/// `plan` and its columns with the series of the readings whose `time` is a column of it. Where the rows are in a new
/// order, columns that it leaves out are added at the end: sorted by the series first, a group that mixes series is the
/// error that it is without the sort, and not a number without a meaning. A join would have to put them together for
/// queries that need no sort, too, so there they stay out.
fn with_series(plan: LogicalPlan, time: &Origin) -> DfResult<(LogicalPlan, Vec<Expr>)> {
    let (plan, series) = match plan {
        LogicalPlan::Projection(p) if time.order == RowOrder::New => {
            let below = Origin { children: time.children[1..].to_vec(), ..time.clone() };
            let passed: HashSet<&Column> = p.expr.iter().filter_map(|e| column_of(e, p.input.schema())).collect();
            let missing = series_columns(&p.input, &below).into_iter().filter(|column| !passed.contains(column));
            let missing: Vec<Expr> =
                missing.enumerate().map(|(i, column)| Expr::Column(column).alias(format!("{SERIES}{i}"))).collect();
            let plan = Projection::try_new(p.expr.into_iter().chain(missing).collect(), p.input)?;
            (LogicalPlan::Projection(plan), None)
        }
        LogicalPlan::SubqueryAlias(a) => {
            let below = Origin { children: time.children[1..].to_vec(), ..time.clone() };
            let (input, _) = with_series(Arc::unwrap_or_clone(a.input), &below)?;
            (LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(input), a.alias)?), None)
        }
        plan => {
            let series = series_columns(&plan, time);
            (plan, Some(series))
        }
    };
    let series = series.unwrap_or_else(|| series_columns(&plan, time));
    Ok((plan, series.into_iter().map(Expr::Column).collect()))
}

/// The name of a column that [`with_series`] adds, before its number.
const SERIES: &str = "__timelake_series_";

/// The columns of `plan` that are the series key of the table that `time` comes from.
fn series_columns(plan: &LogicalPlan, time: &Origin) -> Vec<Column> {
    let schema = plan.schema();
    let is_series = |position: &usize| {
        origin_at(plan, *position).is_some_and(|o| o.role == Role::Series && o.children == time.children)
    };
    (0..schema.fields().len()).filter(is_series).map(|i| Column::from(schema.qualified_field(i))).collect()
}

/// `window` with the Timelake scans under it read in series order, if it goes through each series in the order of time.
fn scans_under_window(window: Window, options: &ConfigOptions) -> DfResult<Transformed<LogicalPlan>> {
    let windows: Vec<(HashSet<String>, String)> = window.window_expr.iter().filter_map(series_window).collect();
    if windows.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }
    let wants = |p: &TimelakeProvider| {
        let contract = p.table().contract();
        let keys: HashSet<String> = contract.series_key.iter().cloned().collect();
        let fits = windows.iter().any(|(by, order)| *by == keys && contract.time_column.as_ref() == Some(order));
        match WINDOW_SERIES_ORDER.of(options, contract) {
            AutoBool::False => None,
            AutoBool::True => fits.then_some(Order::Merge),
            AutoBool::Auto => fits.then_some(Order::MergeOnePartition),
        }
    };
    LogicalPlan::Window(window).map_children(|child| mark_all(child, &wants))
}

/// How a node needs a Timelake scan read, if it does.
type Wants<'a> = dyn Fn(&TimelakeProvider) -> Option<Order> + 'a;

/// `plan` with every Timelake scan in it marked as `wants` says, but for those under an aggregate, which has an order
/// of its own.
fn mark_all(plan: LogicalPlan, wants: &Wants<'_>) -> DfResult<Transformed<LogicalPlan>> {
    plan.transform_down(|node| match node {
        LogicalPlan::Aggregate(_) => Ok(Transformed::new(node, false, TreeNodeRecursion::Jump)),
        node => Ok(mark(node, wants)),
    })
}

/// `plan` with the scan marked that following `children`, from its own to the scan, leads to.
fn mark_at(plan: LogicalPlan, children: &[usize], wants: &Wants<'_>) -> DfResult<Transformed<LogicalPlan>> {
    let Some((next, rest)) = children.split_first() else { return Ok(mark(plan, wants)) };
    let mut position = 0..;
    plan.map_children(|child| {
        if position.next() == Some(*next) { mark_at(child, rest, wants) } else { Ok(Transformed::no(child)) }
    })
}

/// `node` with its Timelake scan reading in series order, if `wants` says so.
fn mark(node: LogicalPlan, wants: &Wants<'_>) -> Transformed<LogicalPlan> {
    let LogicalPlan::TableScan(scan) = &node else { return Transformed::no(node) };
    let Some(p) = TimelakeProvider::of_scan(scan) else { return Transformed::no(node) };
    if p.kind() != Kind::Data || p.reads_in_series_order() {
        return Transformed::no(node);
    }
    let Some(order) = wants(p) else { return Transformed::no(node) };
    let mut scan = scan.clone();
    scan.source = provider_as_source(Arc::new(p.in_series_order(order)));
    Transformed::yes(LogicalPlan::TableScan(scan))
}

/// Where a column of a plan comes from: a Timelake scan below it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Origin {
    /// Which child to take at each plan on the way down to the scan.
    children: Vec<usize>,
    /// What the column is there.
    role: Role,
    /// What the way up does to the order of the rows.
    order: RowOrder,
}

/// What a column is in the table that a scan reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Time,
    Series,
    Other,
}

/// The order of a scan's rows further up in the plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum RowOrder {
    /// Every plan on the way hands them on as they come.
    Kept,
    /// There is a join, which may split them by its keys, or collect them to stream the other side.
    Joined,
    /// They are other rows, or in an order of their own.
    New,
}

/// Where `column` of `plan` comes from; `None` if it is computed, or not of a table's data files.
fn origin_of(plan: &LogicalPlan, column: &Column) -> Option<Origin> {
    origin_at(plan, plan.schema().index_of_column(column).ok()?)
}

/// [`origin_of`], for the column at `position`.
fn origin_at(plan: &LogicalPlan, position: usize) -> Option<Origin> {
    let from = |child: usize, order: RowOrder, input: &LogicalPlan, position: usize| {
        let mut origin = origin_at(input, position)?;
        origin.children.insert(0, child);
        origin.order = origin.order.max(order);
        Some(origin)
    };
    match plan {
        LogicalPlan::TableScan(scan) => {
            let provider = TimelakeProvider::of_scan(scan).filter(|p| p.kind() == Kind::Data)?;
            let (contract, name) = (provider.table().contract(), plan.schema().field(position).name());
            let role = match () {
                () if contract.time_column.as_ref() == Some(name) => Role::Time,
                () if contract.series_key.contains(name) => Role::Series,
                () => Role::Other,
            };
            Some(Origin { children: vec![], role, order: RowOrder::Kept })
        }
        LogicalPlan::Projection(p) => {
            let below = p.input.schema();
            let position = below.index_of_column(column_of(&p.expr[position], below)?).ok()?;
            from(0, RowOrder::Kept, &p.input, position)
        }
        LogicalPlan::Filter(f) => from(0, RowOrder::Kept, &f.input, position),
        LogicalPlan::SubqueryAlias(a) => from(0, RowOrder::Kept, &a.input, position),
        LogicalPlan::Join(join) => {
            let left = join.left.schema().fields().len();
            match join.join_type {
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                    from(1, RowOrder::Joined, &join.right, position)
                }
                _ if position < left => from(0, RowOrder::Joined, &join.left, position),
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => None,
                _ => from(1, RowOrder::Joined, &join.right, position - left),
            }
        }
        LogicalPlan::Extension(e) if e.node.as_any().is::<AsofJoin>() => {
            let left = e.node.inputs()[0];
            (position < left.schema().fields().len()).then(|| from(0, RowOrder::Kept, left, position))?
        }
        LogicalPlan::Extension(e) if e.node.as_any().is::<InTimeOrder>() => {
            from(0, RowOrder::New, e.node.inputs()[0], position)
        }
        // A DISTINCT is one, too.
        LogicalPlan::Aggregate(a) => {
            let below = a.input.schema();
            let position = below.index_of_column(column_of(a.group_expr.get(position)?, below)?).ok()?;
            from(0, RowOrder::New, &a.input, position)
        }
        LogicalPlan::Window(w) if position < w.input.schema().fields().len() => {
            from(0, RowOrder::New, &w.input, position)
        }
        LogicalPlan::Sort(sort) => from(0, RowOrder::New, &sort.input, position),
        LogicalPlan::Limit(limit) => from(0, RowOrder::New, &limit.input, position),
        // The first of them stands for all.
        LogicalPlan::Union(union) => from(0, RowOrder::New, union.inputs.first()?, position),
        _ => None,
    }
}

/// Whether an earlier pass has already brought `plan`, an aggregate's input, into the order of the time.
fn is_in_time_order(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Extension(e) => e.node.as_any().is::<InTimeOrder>(),
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => {
            plan.inputs().into_iter().all(is_in_time_order)
        }
        _ => false,
    }
}

/// The column of `schema` that a time argument goes up with: it, another type of it, or a fixed time before or after it.
fn column_of<'a>(e: &'a Expr, schema: &DFSchema) -> Option<&'a Column> {
    match e {
        Expr::Column(column) => Some(column),
        Expr::Alias(alias) => column_of(&alias.expr, schema),
        Expr::Cast(cast) => column_of(&cast.expr, schema),
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Plus | Operator::Minus, right }) => {
            let Expr::Literal(value, _) = right.as_ref() else { return None };
            keeps_order(value, &left.get_type(schema).ok()?).then(|| column_of(left, schema))?
        }
        _ => None,
    }
}

/// Whether all times of the type `time` keep their order with `value` added. With months they don't: a day that the
/// month doesn't have becomes its last one. With days they don't in a time zone where clocks change.
fn keeps_order(value: &ScalarValue, time: &DataType) -> bool {
    let equal_days = match time {
        DataType::Timestamp(_, Some(zone)) => zone.as_ref() == "UTC" || zone.starts_with(['+', '-']),
        _ => true,
    };
    match value {
        ScalarValue::IntervalDayTime(Some(value)) => value.days == 0 || equal_days,
        ScalarValue::IntervalMonthDayNano(Some(value)) => value.months == 0 && (value.days == 0 || equal_days),
        value => matches!(value.data_type(), DataType::Duration(_)),
    }
}

/// The columns a window partitions by and the one it orders by, if it partitions by columns and
/// orders by one, ascending.
fn series_window(e: &Expr) -> Option<(HashSet<String>, String)> {
    let Expr::WindowFunction(w) = unalias(e) else { return None };
    let by = w.params.partition_by.iter().map(|e| match e {
        Expr::Column(c) => Some(c.name.clone()),
        _ => None,
    });
    let order = match w.params.order_by.as_slice() {
        [Sort { expr: Expr::Column(c), asc: true, .. }] => c.name.clone(),
        _ => return None,
    };
    Some((by.collect::<Option<_>>()?, order))
}

#[cfg(test)]
mod tests {
    use crate::testing::{T0, answer, batch, faulty_lake, memory_table, no_maintenance, opts, schema};
    use crate::{AppendOptions, Lake, Session, TableOptions};

    const SECOND: i64 = 1_000_000;

    /// Two appends whose readings interleave in time for the same devices, dedup off: the segments
    /// would overlap, so `auto` merges the files in series order, which gives the definition's
    /// answer; the segments form refuses. On rows in order, both forms agree.
    #[tokio::test]
    async fn interleaved_files_are_merged_in_series_order() {
        let (lake, _) = faulty_lake();
        let o = TableOptions { dedup: Some(false), ..opts() };
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        // Device 1: values 0, 10, 20… every 10 s from one append, 5, 15… at the odd 5 s from another.
        let even: Vec<(i64, i32, f64)> = (0..30).map(|i| (T0 + i * 10 * SECOND, 1, (i * 10) as f64)).collect();
        let odd: Vec<(i64, i32, f64)> = (0..30).map(|i| (T0 + (i * 10 + 5) * SECOND, 1, (i * 10 + 5) as f64)).collect();
        let (t, _) = t.append(&[batch(&even)], no_maintenance()).await.unwrap();
        t.append(&[batch(&odd)], no_maintenance()).await.unwrap();

        let sql =
            "SELECT device, time_weighted_mean(time, value) AS ff, time_weighted_mean(time, value, 'linear') AS lin,
                          counter_diff(time, value) AS grew, count(*) AS n FROM iot.r GROUP BY device";
        let session = |mode: &'static str| {
            let lake = lake.clone();
            async move {
                let s = Session::new(lake);
                s.sql(&format!("SET timelake.series_order = '{mode}'")).await.unwrap();
                s
            }
        };
        let auto = answer(&session("auto").await, sql).await.unwrap();
        assert_eq!(auto, answer(&session("merge").await, sql).await.unwrap());
        // Readings 0, 5, 10, … 295 every 5 s: forward fill holds each for 5 s over 0..295 s, so the
        // mean is that of 0..290 (145), linear the midpoint (147.5); the counter grew 295; 60 rows.
        assert!(auto.contains("| 145.0 | 147.5 | 295.0 | 60 |"), "{auto}");
        let err = answer(&session("segments").await, sql).await.unwrap_err().to_string();
        assert!(err.contains("overlap in time"), "{err}");
    }

    /// More files than partitions, a day each, as a table of many days has: each partition reads
    /// a stretch of days, so its runs hold no other partition's readings and join (spread by size,
    /// a partition's run went over days other partitions held: an overlap). A second copy of a
    /// day (a copy with dedup on, an overlap without) merges that day only, which gives the same.
    #[tokio::test]
    async fn partitions_read_stretches_of_time() {
        const MINUTE: i64 = 60 * SECOND;
        let day = |d: i64| -> Vec<(i64, i32, f64)> {
            (d * 1440..(d + 1) * 1440).flat_map(|i| [1, 2].map(|dev| (T0 + i * MINUTE, dev, i as f64))).collect()
        };
        let sql = "SELECT device, time_weighted_mean(time, value) AS mean, counter_diff(time, value) AS grew
                   FROM iot.r GROUP BY device ORDER BY device";
        // Values 0, 1, … 17279 a minute apart: forward fill holds each for a minute up to the last.
        let expected = "| 1      | 8639.0 | 17279.0 |";
        for dedup in [true, false] {
            let (lake, _) = faulty_lake();
            let t = lake.create_table("iot.r", &schema(), TableOptions { dedup: Some(dedup), ..opts() }).await.unwrap();
            let mut t = t;
            for d in 0..12 {
                t = t.append(&[batch(&day(d))], no_maintenance()).await.unwrap().0;
            }
            let modes: &[&str] = &["auto", "segments", "merge"];
            for copy in [false, true] {
                if copy {
                    t.append(&[batch(&day(5))], no_maintenance()).await.unwrap();
                }
                for mode in modes.iter().filter(|m| !(copy && !dedup && **m == "segments")) {
                    let s = Session::new(lake.clone());
                    s.sql("SET datafusion.execution.target_partitions = 4").await.unwrap();
                    s.sql(&format!("SET timelake.series_order = '{mode}'")).await.unwrap();
                    let got = answer(&s, sql).await.unwrap();
                    if copy && *mode == "auto" {
                        // Only the copied day is merged; the days before and after are read as they are.
                        let plan = answer(&s, &format!("EXPLAIN {sql}")).await.unwrap();
                        let merged = plan
                            .lines()
                            .skip_while(|l| !l.contains("DedupExec"))
                            .find(|l| l.contains("DataSourceExec"));
                        let days: Vec<&str> = merged.unwrap().split("time_day=").skip(1).map(|d| &d[..10]).collect();
                        assert!(!days.is_empty() && days.iter().all(|d| *d == "2026-01-06"), "{plan}");
                        assert_eq!(plan.matches("DataSourceExec").count(), 3, "{plan}");
                    }
                    assert!(got.contains(expected), "dedup {dedup}, copy {copy}, {mode}\n{got}");
                }
            }
        }
    }

    /// A window over each series in time order gives the same rows merged or not; merged, the plan
    /// doesn't sort. `auto` merges one day's files, not several days'.
    #[tokio::test]
    async fn windows_read_each_series_in_order() {
        let (lake, _) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let rows: Vec<(i64, i32, f64)> =
            (0..3000).map(|i| (T0 + i * 60 * SECOND, i32::try_from(i % 4).unwrap(), ((i * 37) % 101) as f64)).collect();
        t.append(&[batch(&rows)], AppendOptions::default()).await.unwrap();
        let window = |filter: &str| {
            format!(
                "SELECT device, time, value, lead(value) OVER (PARTITION BY device ORDER BY time) AS next
                 FROM iot.r {filter} ORDER BY device, time"
            )
        };
        for (filter, auto_merges) in [("", false), ("WHERE time < TIMESTAMP '2026-01-02 00:00:00'", true)] {
            let sql = window(filter);
            let mut answers = vec![];
            for (mode, merges) in [("true", true), ("false", false), ("auto", auto_merges)] {
                let s = Session::new(lake.clone());
                s.sql(&format!("SET timelake.window_series_order = '{mode}'")).await.unwrap();
                let plan = answer(&s, &format!("EXPLAIN {sql}")).await.unwrap();
                let window_input = plan.lines().skip_while(|l| !l.contains("WindowAggExec")).nth(1).unwrap();
                assert_eq!(!window_input.contains("SortExec"), merges, "{mode} {filter}\n{plan}");
                answers.push(answer(&s, &sql).await.unwrap());
            }
            assert!(answers.iter().all(|a| *a == answers[0]));
        }
    }

    /// Readings in order give the same answers merged or not.
    #[tokio::test]
    async fn merging_ordered_readings_changes_nothing() {
        let (lake, _) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let rows: Vec<(i64, i32, f64)> =
            (0..500).map(|i| (T0 + i * 7 * SECOND, i32::try_from(i % 3).unwrap(), ((i * 37) % 101) as f64)).collect();
        t.append(&[batch(&rows)], AppendOptions::default()).await.unwrap();
        let sql = "SELECT device, time_bucket(INTERVAL '10 minutes', time) AS b, time_weighted_mean(time, value) AS ff,
                          time_weighted_mean(time, value, 'linear') AS lin, integral(time, value) AS area,
                          counter_diff(time, value) AS grew, counter_rate(time, value) AS rate, max(value) AS m
                   FROM iot.r GROUP BY 1, 2 ORDER BY 1, 2";
        let mut answers = vec![];
        for mode in ["segments", "merge"] {
            let s = Session::new(lake.clone());
            s.sql(&format!("SET timelake.series_order = '{mode}'")).await.unwrap();
            answers.push(answer(&s, sql).await.unwrap());
        }
        assert_eq!(answers[0], answers[1]);
    }

    /// A session of `lake` with this many partitions, whatever the machine has. Each reads the files that the plan gives it.
    /// By default, partitions take files from each other, and in a test, whose reads don't wait, the first one has them all.
    async fn with_partitions(lake: &Lake, partitions: usize) -> Session {
        let s = Session::new(lake.clone());
        s.sql(&format!("SET datafusion.execution.target_partitions = {partitions}")).await.unwrap();
        s.sql("SET datafusion.execution.enable_file_stream_work_stealing = false").await.unwrap();
        s
    }

    /// One small file of 2 devices and 60,000 seconds: more batches than most of the partitions tested, and too few
    /// bytes for DataFusion to split it. With each device's integral, from the definition.
    async fn one_small_file() -> (Lake, [f64; 2]) {
        let value = |i: i64, device: i32| ((i * 7 + i64::from(device)) % 100) as f64;
        let rows: Vec<(i64, i32, f64)> =
            (0..60_000).flat_map(|i| [1, 2].map(|d| (T0 + i * SECOND, d, value(i, d)))).collect();
        let (lake, _) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        t.append(&[batch(&rows)], AppendOptions::default()).await.unwrap();
        // Each reading holds until the next, a second later.
        (lake, [1, 2].map(|d| (0..59_999).map(|i| value(i, d)).sum()))
    }

    const PARTITIONS: [usize; 3] = [1, 4, 32];

    /// The signal functions give the same whatever is between them and the table, and however many partitions there are.
    #[tokio::test]
    async fn readings_come_in_the_order_of_their_time() {
        let (lake, integrals) = one_small_file().await;
        let r = "SELECT device, time, value FROM iot.r";
        let tags = "(VALUES (1, 'x'), (2, 'y')) t(d, name)";
        let half = "'2026-01-01T08:00:00Z'";
        let inputs = [
            r.to_string(),
            format!("{r} WHERE value >= 0"),
            "SELECT DISTINCT device, time, value FROM iot.r".into(),
            format!("{r} ORDER BY time DESC"),
            format!("{r} ORDER BY time LIMIT 1000000"),
            format!("{r} LIMIT 1000000"),
            format!("{r} WHERE time < {half} UNION ALL {r} WHERE time >= {half}"),
            format!("{r} WHERE value < 4 UNION ALL {r} WHERE value >= 4"),
            "SELECT device, time, value, lead(value) OVER (PARTITION BY device ORDER BY time) AS n FROM iot.r".into(),
            "SELECT device, time, value, row_number() OVER (ORDER BY value) AS n FROM iot.r".into(),
            "SELECT device, date_bin('1 second', time) AS time, avg(value) AS value FROM iot.r GROUP BY 1, 2".into(),
            "SELECT device, time + INTERVAL '1 day' AS time, value FROM iot.r".into(),
            "SELECT a.device, a.time, a.value FROM iot.r a ASOF JOIN iot.r b MATCH_CONDITION (a.time >= b.time)
                 ON a.device = b.device"
                .into(),
            "SELECT a.device, a.time, b.value FROM iot.r a JOIN iot.r b ON a.device = b.device AND a.time = b.time"
                .into(),
            format!("SELECT r.* FROM iot.r r JOIN {tags} ON r.device = t.d"),
            format!("SELECT r.* FROM {tags} LEFT JOIN iot.r r ON r.device = t.d"),
            format!("SELECT r.* FROM iot.r r LEFT JOIN {tags} ON r.device = t.d"),
            format!("SELECT r.* FROM iot.r r CROSS JOIN {tags} WHERE t.d = 1"),
            format!("{r} WHERE device IN (SELECT d FROM {tags})"),
        ];
        let [one, two] = integrals;
        for partitions in PARTITIONS {
            let s = with_partitions(&lake, partitions).await;
            for input in &inputs {
                let sql = format!(
                    "SELECT device, integral(time, value) AS area FROM ({input}) GROUP BY device ORDER BY device"
                );
                let got = answer(&s, &sql).await.unwrap_or_else(|e| panic!("{partitions} partitions, {input}: {e}"));
                assert!(got.contains(&format!("| 1      | {one:?} |")), "{partitions} partitions, {input}\n{got}");
                assert!(got.contains(&format!("| 2      | {two:?} |")), "{partitions} partitions, {input}\n{got}");
                let sql = format!("SELECT integral(time, value) AS area FROM ({input}) WHERE device = 1");
                let got = answer(&s, &sql).await.unwrap_or_else(|e| panic!("{partitions} partitions, {input}: {e}"));
                assert!(got.contains(&format!("| {one:?} |")), "{partitions} partitions, {input}\n{got}");
            }
        }
    }

    /// Adding months can change the order of times, since a day that the month doesn't have becomes its last one. So can
    /// adding days where clocks change.
    #[tokio::test]
    async fn times_that_change_places_are_sorted_again() {
        const HOUR: i64 = 3600 * SECOND;
        // Every 6 hours from 28 to 31 January, each day 10 minutes later: all of it becomes 28 February.
        let january = (0..16).map(|i| T0 + (27 * 24 + i * 6) * HOUR + i / 4 * 600 * SECOND);
        // Every 10 minutes around 06:00 UTC on 1 November, when it's 01:00 in New York for the second time.
        let november = (0..18).map(|i| T0 + (304 * 24 + 5) * HOUR + i * 600 * SECOND + i / 6 * SECOND);
        // How long it is from the first to the last of them then, in seconds: 18:30 and 1:50 hours.
        let cases: [(&str, Vec<i64>, f64); 2] = [
            ("time + INTERVAL '1 month'", january.collect(), 66_600.0),
            ("time AT TIME ZONE 'America/New_York' - INTERVAL '1 day'", november.collect(), 6_602.0),
        ];
        for (shifted, times, seconds) in cases {
            let (lake, _) = faulty_lake();
            let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            let rows: Vec<(i64, i32, f64)> = times.iter().map(|&time| (time, 1, 2.0)).collect();
            t.append(&[batch(&rows)], AppendOptions::default()).await.unwrap();
            for partitions in PARTITIONS {
                let s = with_partitions(&lake, partitions).await;
                for sql in [
                    format!("SELECT device, integral({shifted}, value) AS area FROM iot.r GROUP BY device"),
                    format!(
                        "SELECT device, integral(t, value) AS area FROM (SELECT device, {shifted} AS t, value FROM iot.r)
                         GROUP BY device"
                    ),
                ] {
                    let got = answer(&s, &sql).await.unwrap_or_else(|e| panic!("{partitions} partitions, {sql}: {e}"));
                    assert!(got.contains(&format!("| {:?} ", 2.0 * seconds)), "{partitions} partitions, {sql}\n{got}");
                }
            }
        }
    }

    /// Large files are read in parts, by several partitions. Each group's readings are brought together again, whether
    /// the plan sorts them or not.
    #[tokio::test]
    async fn parts_of_a_file_give_the_same_as_the_whole() {
        let times = ["time", "time + INTERVAL '1 day'", "time + INTERVAL '1 month'", "date_trunc('second', time)"];
        // Without a check for copies, the files of a day are read side by side.
        for (series_key, files, dedup) in
            [("device", 1, true), ("device", 3, true), ("device", 3, false), ("", 1, false), ("", 3, false)]
        {
            let (lake, _) = faulty_lake();
            let key = (!series_key.is_empty()).then(|| series_key.to_string());
            let mut o = TableOptions { series_key: key.into_iter().collect(), dedup: Some(dedup), ..opts() };
            o.properties.insert(crate::property::ROW_GROUP_ROWS.into(), "1000".into());
            let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            for file in 0..files {
                // Several files have the readings in turns.
                let seconds = (0..20_000).filter(|i| i % files == file);
                let rows = seconds.flat_map(|i| [1, 2].map(|d| (T0 + i * SECOND, d, ((i * 7) % 100) as f64)));
                t = t.append(&[batch(&rows.collect::<Vec<_>>())], no_maintenance()).await.unwrap().0;
            }
            for groups in ["device", "device, time_bucket(INTERVAL '1 hour', time)"] {
                let mut answers = vec![];
                for partitions in PARTITIONS {
                    let s = with_partitions(&lake, partitions).await;
                    s.sql("SET datafusion.optimizer.repartition_file_min_size = 1").await.unwrap();
                    for time in times {
                        let sql =
                            format!("SELECT {groups}, integral({time}, value) AS area FROM iot.r GROUP BY {groups}");
                        let case = format!(
                            "series [{series_key}], {files} files, dedup {dedup}, {partitions} partitions, {sql}"
                        );
                        let sorted = format!("{sql} ORDER BY {groups}");
                        answers.push((answer(&s, &sorted).await.unwrap_or_else(|e| panic!("{case}: {e}")), case));
                    }
                }
                let (whole, _) = &answers[0];
                for (got, case) in &answers {
                    assert_eq!(got, whole, "{case}");
                }
            }
        }
    }

    /// Rows of one time partition in two files that hold the same rows, so that they are merged. With a filter that
    /// leaves one series, that series still isn't split; a table without a series key is one series.
    #[tokio::test]
    async fn copies_are_merged_without_splitting_a_series() {
        for series_key in [vec!["device".to_string()], vec![]] {
            let (lake, _) = faulty_lake();
            let one = series_key.is_empty();
            let o = TableOptions { series_key, dedup: Some(true), ..opts() };
            let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            let rows: Vec<(i64, i32, f64)> = (0..20_000)
                .flat_map(|i| [1, 2].into_iter().take(if one { 1 } else { 2 }).map(move |d| (T0 + i * SECOND, d, 2.0)))
                .collect();
            let (t, _) = t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
            t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
            for partitions in PARTITIONS {
                let s = with_partitions(&lake, partitions).await;
                let sql = "SELECT device, integral(time, value) AS area FROM iot.r WHERE device = 1 GROUP BY device";
                let got = answer(&s, sql).await.unwrap_or_else(|e| panic!("{partitions} partitions, {one}: {e}"));
                assert!(got.contains("| 1      | 39998.0 |"), "{partitions} partitions, {one}\n{got}");
            }
        }
    }

    /// Groups that hold several series have no single signal. That is an error, also if the rows have to be sorted.
    #[tokio::test]
    async fn groups_of_several_series_are_an_error() {
        let (lake, _) = one_small_file().await;
        for partitions in PARTITIONS {
            let s = with_partitions(&lake, partitions).await;
            for sql in [
                "SELECT integral(time, value) FROM iot.r",
                "SELECT device % 1 AS all, integral(time, value) FROM iot.r GROUP BY 1",
                "SELECT site, integral(time, value) FROM iot.r JOIN (VALUES (1, 'x'), (2, 'x')) t(d, site) ON device = d
                 GROUP BY site",
                "SELECT integral(time, value) FROM (SELECT DISTINCT * FROM iot.r)",
                "SELECT site, integral(time, value) FROM (SELECT DISTINCT iot.r.*, site FROM iot.r
                 JOIN (VALUES (1, 'x'), (2, 'x')) t(d, site) ON device = d) s GROUP BY site",
            ] {
                let got = answer(&s, sql).await.map_err(|e| e.to_string());
                let is_error = got.as_ref().is_err_and(|e| e.contains("overlap in time"));
                assert!(is_error, "{partitions} partitions, {sql}: {got:?}");
            }
        }
    }

    /// Readings of other tables, in any order, and queries that hide the aggregate from a rule that looks at the top.
    #[tokio::test]
    async fn readings_of_any_source_come_in_order() {
        let (lake, [one, two]) = one_small_file().await;
        let row = |i: i64| (T0 + i * SECOND, (i % 2) as i32, ((i / 2) % 9) as f64);
        let rows = batch(&(0..5000).map(|i| row(i * 7919 % 5000)).collect::<Vec<_>>());
        // 2,500 readings each, two seconds apart: of the values 0 to 8 in turns, the last one not held.
        let area: f64 = (0..2499).map(|i| f64::from(i % 9) * 2.0).sum();
        for partitions in PARTITIONS {
            let s = with_partitions(&lake, partitions).await;
            memory_table(&s, "other", rows.clone());
            let sets = "GROUP BY GROUPING SETS ((device), (device, date_trunc('day', time)))";
            for (sql, expected) in [
                (
                    "SELECT device, integral(time, value) FROM memory.t.other GROUP BY device".to_string(),
                    format!("| {area:?} "),
                ),
                (format!("SELECT device, integral(time, value) FROM memory.t.other {sets}"), format!("| {area:?} ")),
                (format!("SELECT device, integral(time, value) FROM iot.r {sets}"), format!("| {one:?} ")),
                (
                    "SELECT (SELECT integral(time, value) FROM iot.r WHERE device = 2) AS area".into(),
                    format!("| {two:?} "),
                ),
                (
                    "SELECT * FROM (VALUES (2)) t(d) JOIN (SELECT device, integral(time, value) AS area,
                         gap_count(time, INTERVAL '1 minute'), flatline_count(time, value, INTERVAL '1 minute')
                     FROM (SELECT DISTINCT * FROM iot.r) GROUP BY device) ON d = device"
                        .into(),
                    format!("| {two:?} "),
                ),
                (
                    "SELECT device, lag(area) OVER (PARTITION BY device ORDER BY time) FROM (SELECT device,
                         date_bin('1 day', time) AS time, integral(time, value) AS area FROM iot.r GROUP BY 1, 2)"
                        .into(),
                    "| 2 ".into(),
                ),
            ] {
                let got = answer(&s, &sql).await.unwrap_or_else(|e| panic!("{partitions} partitions, {sql}: {e}"));
                assert!(got.contains(&expected), "{partitions} partitions, {sql}\n{got}");
            }
        }
    }

    /// A rollup's refresh, which has as many partitions as the machine has cores, and several functions with one state.
    #[tokio::test]
    async fn a_small_table_has_a_rollup() {
        let (lake, _) = one_small_file().await;
        let s = with_partitions(&lake, 4).await;
        let aggregates = "SELECT time_bucket(INTERVAL '1 hour', time) AS hour, device, integral(time, value) AS area,
                          time_weighted_mean(time, value) AS mean, counter_diff(time, value) AS grew FROM iot.r";
        answer(&s, &format!("CREATE MATERIALIZED ROLLUP iot.r_hour AS {aggregates} GROUP BY 1, 2")).await.unwrap();
        answer(&s, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
        let sql = format!("{aggregates} GROUP BY 1, 2 ORDER BY 1, 2");
        assert!(answer(&s, &format!("EXPLAIN {sql}")).await.unwrap().contains("r_hour"));
        let from_rollup = answer(&s, &sql).await.unwrap();
        s.sql("SET timelake.rollup_routing = false").await.unwrap();
        assert_eq!(from_rollup, answer(&s, &sql).await.unwrap());
        assert_eq!(from_rollup.lines().count(), 4 + 2 * 17, "60,000 seconds are 17 hours\n{from_rollup}");
    }

    /// Rows are only sorted where the plan has none in their order: not under a filter, new columns, a bucket, or a join
    /// with a table of tags. `segments` never sorts, so that a query fails instead.
    #[tokio::test]
    async fn rows_are_sorted_only_if_they_must_be() {
        let (lake, _) = one_small_file().await;
        let t = lake.create_table("iot.tags", &schema(), opts()).await.unwrap();
        t.append(&[batch(&[(T0, 1, 5.0), (T0, 2, 5.0)])], AppendOptions::default()).await.unwrap();
        let distinct = "SELECT device, integral(time, value) FROM (SELECT DISTINCT * FROM iot.r) GROUP BY device";
        for partitions in PARTITIONS {
            let s = with_partitions(&lake, partitions).await;
            for (sorted, sql) in [
                (false, "SELECT device, integral(time, value) FROM iot.r GROUP BY device"),
                (false, "SELECT device, integral(time, value) FROM iot.r WHERE value > 3 GROUP BY device"),
                (false, "SELECT device, date_bin('1 hour', time), integral(time, value) FROM iot.r GROUP BY 1, 2"),
                (
                    false,
                    "SELECT r.device, integral(r.time, r.value > t.value) FROM iot.r r JOIN iot.tags t
                     ON r.device = t.device WHERE t.value = 5 GROUP BY r.device",
                ),
                (
                    false,
                    "SELECT device, integral(time, value) FROM iot.r WHERE device IN (SELECT device FROM iot.tags)
                     GROUP BY device",
                ),
                (
                    false,
                    "SELECT device, integral(time, value) FROM (SELECT *, lead(value) OVER (PARTITION BY device
                     ORDER BY time) FROM iot.r WHERE value > 3) GROUP BY device",
                ),
                (false, "SELECT device, integral(time + INTERVAL '1 day', value) FROM iot.r GROUP BY device"),
                (
                    false,
                    "SELECT device, integral(time AT TIME ZONE 'America/New_York' - INTERVAL '1 hour', value) FROM iot.r
                     GROUP BY device",
                ),
                (true, "SELECT device, integral(time + INTERVAL '1 month', value) FROM iot.r GROUP BY device"),
                // In one partition, the groups of a DISTINCT come out in the order of the file.
                (partitions > 1, distinct),
            ] {
                let plan = answer(&s, &format!("EXPLAIN {sql}")).await.unwrap();
                assert_eq!(plan.contains("SortExec"), sorted, "{partitions} partitions\n{plan}");
                answer(&s, sql).await.unwrap();
            }
            s.sql("SET timelake.series_order = 'segments'").await.unwrap();
            assert!(!answer(&s, &format!("EXPLAIN {distinct}")).await.unwrap().contains("SortExec"));
        }
        let s = with_partitions(&lake, 4).await;
        s.sql("SET timelake.series_order = 'segments'").await.unwrap();
        assert!(answer(&s, distinct).await.unwrap_err().to_string().contains("overlap in time"));
    }
}
