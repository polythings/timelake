//! Answers queries from the last-value index where the newest row of each series is enough. What stands between them and
//! the scan may only pick series, or ask for a newest time that isn't before some time ([`newest_sources`]).
//!
//! - The newest row per series (`ROW_NUMBER() OVER (PARTITION BY <series key> ORDER BY <time> DESC) = 1`) and the newest
//!   row (`ORDER BY <time> DESC LIMIT 1`).
//! - Which series there are, how many, whether there is any row, and `max(<time>)`: what doesn't change if older rows of a
//!   series are left out ([`without_older_rows`]). These scan the data files if the index may lack a series
//!   ([`Table::index_has_every_series`]), or if an upper bound for the time leaves out the newest row of one.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::datasource::provider_as_source;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::expr::{AggregateFunction, Sort, WindowFunction};
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, Expr, FetchType, Filter, Join, JoinType, LogicalPlan, Operator, Projection, SkipType,
    TableScan, Window, WindowFunctionDefinition,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

use super::provider::{Kind, TimelakeProvider};
use super::settings::{LAST_VALUE_INDEX_QUERIES, READ_DEDUP};
use crate::table::Table;

/// The optimizer rule. Runs after DataFusion's own rules, so filters are already pushed into scans.
#[derive(Debug)]
pub(super) struct LatestRewrite;

impl OptimizerRule for LatestRewrite {
    fn name(&self) -> &'static str {
        "timelake_latest_rewrite"
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        let options = config.options();
        // Scalar subqueries are plans of their own, in an expression.
        plan.transform_down_with_subqueries(|node| {
            let rewritten = match rewrite_row_number(&node, &options)? {
                Some(new) => Some(new),
                None => match rewrite_top1(&node, &options)? {
                    Some(new) => Some(new),
                    None => without_older_rows(&node, &options)?,
                },
            };
            Ok(rewritten.map_or(Transformed::no(node), Transformed::yes))
        })
    }
}

/// The Timelake data table behind a scan, if it has a last-value index and queries may use it (setting
/// `last-value-index-queries`).
fn indexed_table(scan: &TableScan, options: &ConfigOptions) -> Option<(Table, String)> {
    let p = TimelakeProvider::of_scan(scan)?;
    let table = p.table();
    let time_column = table.contract().time_column.clone()?;
    let may = p.kind() == Kind::Data && LAST_VALUE_INDEX_QUERIES.of(options, table.contract());
    (may && table.index_by_series().is_some()).then(|| (table.clone(), time_column))
}

/// `scan` reading the last-value index instead of the data files. That takes no filters, so they are above it.
fn latest_scan(scan: &TableScan, table: Table) -> DfResult<LogicalPlan> {
    let mut s = scan.clone();
    s.source = provider_as_source(Arc::new(TimelakeProvider::latest(table)));
    let filters = std::mem::take(&mut s.filters);
    let index = LogicalPlan::TableScan(s);
    Ok(match conjunction(filters) {
        Some(predicate) => LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(index))?),
        None => index,
    })
}

/// `scan` reading only the newest row of each series if the index has them, by its filters, and else the data files.
fn newest_of_each_scan(scan: &TableScan, table: Table) -> LogicalPlan {
    let mut s = scan.clone();
    s.source = provider_as_source(Arc::new(TimelakeProvider::newest_of_each(table)));
    LogicalPlan::TableScan(s)
}

/// Whether `e` only leaves out rows that are newer than some time.
pub(super) fn is_upper_bound(e: &Expr, time: &str) -> bool {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e else { return false };
    let ends = |column: &Expr, end: &Expr| {
        matches!(column, Expr::Column(c) if c.name == time) && matches!(end, Expr::Literal(..))
    };
    match op {
        Operator::Lt | Operator::LtEq => ends(left, right),
        Operator::Gt | Operator::GtEq => ends(right, left),
        _ => false,
    }
}

/// What a column of a plan has to do with the rows of the table that is scanned under it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Origin {
    /// This column of the series key.
    Key(String),
    /// The time.
    Time,
    /// Another value of the row.
    Row,
    /// The same for all rows of a series: a constant, something made of the key, or a value of another table.
    Series,
}

/// A plan whose rows are those of a table, or of some of its series, and of no series without its newest row if it has any.
struct NewestSource<'a> {
    scan: &'a TableScan,
    table: Table,
    /// Where each column of the plan comes from.
    origins: Vec<Origin>,
    /// Whether a row of the table can be there more than once, as a join with a list does it.
    repeats: bool,
    /// Whether the scan's filters have an [upper bound](is_upper_bound) for the time, which can leave out a series' newest
    /// row and no others. Only the scan can tell.
    until: bool,
}

impl<'a> NewestSource<'a> {
    /// This source, the left or the right side of `join`, with the columns of both sides, as the join's conditions see them.
    fn beside(&self, join: &Join, is_left: bool) -> NewestSource<'a> {
        let other = if is_left { &join.right } else { &join.left };
        let others = vec![Origin::Series; other.schema().fields().len()];
        let own = self.origins.clone();
        let origins = if is_left { [own, others].concat() } else { [others, own].concat() };
        NewestSource { origins, table: self.table.clone(), ..*self }
    }

    /// Where the values of `e` over the columns of `schema` come from.
    fn origin(&self, schema: &DFSchema, e: &Expr) -> Origin {
        let of = |c: &Column| schema.maybe_index_of_column(c).map_or(Origin::Row, |i| self.origins[i].clone());
        match e {
            Expr::Column(c) => of(c),
            Expr::Alias(a) => self.origin(schema, &a.expr),
            e if e.is_volatile() || contains_subquery(e) => Origin::Row,
            e if e.column_refs().into_iter().all(|c| matches!(of(c), Origin::Key(_) | Origin::Series)) => {
                Origin::Series
            }
            _ => Origin::Row,
        }
    }

    fn same_in_series(&self, schema: &DFSchema, e: &Expr) -> bool {
        matches!(self.origin(schema, e), Origin::Key(_) | Origin::Series)
    }

    /// Whether `predicate` holds for the newest row of a series if it holds for any of them: it says something of the
    /// series, or that the time isn't before one.
    fn keeps_newest(&self, schema: &DFSchema, predicate: &Expr) -> bool {
        split_conjunction(predicate).into_iter().all(|e| {
            let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e else { return self.same_in_series(schema, e) };
            let since = |time: &Expr, from: &Expr| {
                self.origin(schema, time) == Origin::Time && self.same_in_series(schema, from)
            };
            match op {
                Operator::Gt | Operator::GtEq if since(left, right) => true,
                Operator::Lt | Operator::LtEq if since(right, left) => true,
                _ => self.same_in_series(schema, e),
            }
        })
    }
}

/// The tables that `plan` has rows of, if they have a last-value index, and if the plan leaves out the newest row of a
/// series only together with all others, but for an upper bound for the time ([`NewestSource::until`]). Then the newest rows
/// of the plan are those that it has with the index in place of one of these tables. A join can have two.
fn newest_sources<'a>(plan: &'a LogicalPlan, options: &ConfigOptions) -> Vec<NewestSource<'a>> {
    match plan {
        LogicalPlan::TableScan(scan) => scanned_source(scan, options).into_iter().collect(),
        LogicalPlan::SubqueryAlias(alias) => newest_sources(&alias.input, options),
        LogicalPlan::Projection(p) => {
            let mut sources = newest_sources(&p.input, options);
            for source in &mut sources {
                source.origins = p.expr.iter().map(|e| source.origin(p.input.schema(), e)).collect();
            }
            sources
        }
        LogicalPlan::Filter(f) => {
            let mut sources = newest_sources(&f.input, options);
            sources.retain(|source| {
                let in_scan = |e: &Expr| source.until && source.scan.filters.contains(e);
                let conditions = split_conjunction(&f.predicate);
                conditions.into_iter().all(|e| source.keeps_newest(f.input.schema(), e) || in_scan(e))
            });
            sources
        }
        LogicalPlan::Join(join) => {
            let (of_left, of_right) = match join.join_type {
                JoinType::Inner => (true, true),
                JoinType::LeftSemi | JoinType::LeftAnti => (true, false),
                JoinType::RightSemi | JoinType::RightAnti => (false, true),
                _ => (false, false),
            };
            let left = if of_left { newest_sources(&join.left, options) } else { vec![] };
            let right = if of_right { newest_sources(&join.right, options) } else { vec![] };
            let left = left.into_iter().filter_map(|source| joined_source(join, &source, true));
            left.chain(right.into_iter().filter_map(|source| joined_source(join, &source, false))).collect()
        }
        _ => vec![],
    }
}

fn scanned_source<'a>(scan: &'a TableScan, options: &ConfigOptions) -> Option<NewestSource<'a>> {
    let (table, time) = indexed_table(scan, options).filter(|_| scan.fetch.is_none())?;
    let key = &table.contract().series_key;
    let origin = |name: &String| match name {
        name if key.contains(name) => Origin::Key(name.clone()),
        name if *name == time => Origin::Time,
        _ => Origin::Row,
    };
    let schema = &scan.projected_schema;
    let origins = schema.fields().iter().map(|f| origin(f.name())).collect();
    let mut source = NewestSource { scan, table, origins, repeats: false, until: false };
    for filter in &scan.filters {
        let until = is_upper_bound(filter, &time);
        if !until && !source.keeps_newest(schema, filter) {
            return None;
        }
        source.until |= until;
    }
    Some(source)
}

/// `source`, the left or the right side of `join`, after the join, if that picks series, as by a list of them, or adds the
/// values of another table to them.
fn joined_source<'a>(join: &Join, source: &NewestSource<'a>, is_left: bool) -> Option<NewestSource<'a>> {
    let columns = source.origins.len();
    let before = if is_left { 0 } else { join.left.schema().fields().len() };
    let mut both = source.beside(join, is_left);
    let schema = join.left.schema().join(join.right.schema()).ok()?;
    let own_first = |(l, r): &(Expr, Expr)| if is_left { (l.clone(), r.clone()) } else { (r.clone(), l.clone()) };
    let on: Vec<(Expr, Expr)> = join.on.iter().map(own_first).collect();
    // An anti join keeps what doesn't meet the condition, so one on the time could keep older rows only.
    let anti = matches!(join.join_type, JoinType::LeftAnti | JoinType::RightAnti);
    let meets = |filter| if anti { both.same_in_series(&schema, filter) } else { both.keeps_newest(&schema, filter) };
    if !on.iter().all(|(own, _)| both.same_in_series(&schema, own)) || !join.filter.as_ref().is_none_or(meets) {
        return None;
    }
    if join.join_type != JoinType::Inner {
        both.origins = both.origins[before..before + columns].to_vec();
        return Some(both);
    }
    // A column that is equal to one of the key is that one.
    for (own, other) in &on {
        if let (key @ Origin::Key(_), Expr::Column(other)) = (both.origin(&schema, own), other)
            && let Some(i) = schema.maybe_index_of_column(other)
        {
            both.origins[i] = key;
        }
    }
    both.repeats = true;
    Some(both)
}

fn contains_subquery(e: &Expr) -> bool {
    let subquery = |e: &Expr| {
        Ok(matches!(
            e,
            Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_) | Expr::OuterReferenceColumn(..)
        ))
    };
    e.exists(subquery).unwrap_or(true)
}

/// `plan` with the last-value index in place of the scan of `source`, which is in it.
fn with_index(plan: &LogicalPlan, source: &NewestSource<'_>) -> DfResult<LogicalPlan> {
    with_scan(plan, source.scan, &|| latest_scan(source.scan, source.table.clone()))
}

/// `plan` with `new` in place of `scan`, which is in it.
fn with_scan(plan: &LogicalPlan, scan: &TableScan, new: &dyn Fn() -> DfResult<LogicalPlan>) -> DfResult<LogicalPlan> {
    if let LogicalPlan::TableScan(other) = plan {
        return if std::ptr::eq(other, scan) { new() } else { Ok(plan.clone()) };
    }
    let inputs = plan.inputs().into_iter().map(|input| with_scan(input, scan, new)).collect::<DfResult<Vec<_>>>()?;
    if inputs.is_empty() { Ok(plan.clone()) } else { plan.with_new_exprs(plan.expressions(), inputs) }
}

/// `node` with its tables read by the newest row of each series, if its result is the same without the older ones: it
/// groups series, and aggregates what is the same for all rows of one, or the newest time; or it asks for any one row, or
/// whether there is one.
fn without_older_rows(node: &LogicalPlan, options: &ConfigOptions) -> DfResult<Option<LogicalPlan>> {
    let mut rewritten: Option<LogicalPlan> = None;
    // A join can have several tables. Each one that is replaced isn't a source any more.
    loop {
        let node = rewritten.as_ref().unwrap_or(node);
        let sources = match node {
            LogicalPlan::Aggregate(a) => {
                let mut sources = newest_sources(&a.input, options);
                sources.retain(|source| needs_no_older_rows(a, source));
                sources
            }
            LogicalPlan::Limit(limit) => match (limit.get_skip_type()?, limit.get_fetch_type()?) {
                (SkipType::Literal(0), FetchType::Literal(Some(1))) => newest_sources(&limit.input, options),
                _ => vec![],
            },
            LogicalPlan::Join(join) => looked_for(join, options),
            _ => vec![],
        };
        let complete = |source: &&NewestSource<'_>| {
            !source.table.contract().series_key.is_empty() && source.table.index_has_every_series()
        };
        let Some(source) = sources.iter().find(complete) else { return Ok(rewritten) };
        let new = with_scan(node, source.scan, &|| Ok(newest_of_each_scan(source.scan, source.table.clone())))?;
        rewritten = Some(new);
    }
}

/// Whether the result of `aggregate` is the same if older rows of the series of `source` are left out.
fn needs_no_older_rows(aggregate: &Aggregate, source: &NewestSource<'_>) -> bool {
    let schema = aggregate.input.schema();
    let of_series = |e: &Expr| !matches!(e, Expr::GroupingSet(_)) && source.same_in_series(schema, e);
    let same = |e: &Expr| {
        let Expr::AggregateFunction(AggregateFunction { func, params }) = e.clone().unalias() else { return false };
        let [arg] = params.args.as_slice() else { return false };
        let kept = params.filter.as_ref().is_none_or(|filter| source.keeps_newest(schema, filter));
        let of_one = match func.name() {
            "max" => of_series(arg) || source.origin(schema, arg) == Origin::Time,
            "min" => of_series(arg),
            "count" => params.distinct && of_series(arg),
            _ => false,
        };
        kept && of_one && params.order_by.is_empty()
    };
    aggregate.group_expr.iter().all(of_series) && aggregate.aggr_expr.iter().all(same)
}

/// The tables of the side of a semi, anti, or mark join in which it only looks for a row, if older rows of a series make no
/// difference to that.
fn looked_for<'a>(join: &'a Join, options: &ConfigOptions) -> Vec<NewestSource<'a>> {
    let is_left = match join.join_type {
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => false,
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => true,
        _ => return vec![],
    };
    let side = if is_left { &join.left } else { &join.right };
    let Ok(schema) = join.left.schema().join(join.right.schema()) else { return vec![] };
    let mut sources = newest_sources(side, options);
    sources.retain(|source| {
        let both = source.beside(join, is_left);
        let own = |(l, r): &(Expr, Expr)| both.same_in_series(&schema, if is_left { l } else { r });
        join.on.iter().all(own) && join.filter.as_ref().is_none_or(|filter| both.keeps_newest(&schema, filter))
    });
    sources
}

/// An integer literal 1 (`rn = 1`). Other types, such as the string `'1'`, are not rewritten.
fn is_one(e: &Expr) -> bool {
    use ScalarValue as S;
    matches!(
        e,
        Expr::Literal(
            S::Int8(Some(1))
                | S::Int16(Some(1))
                | S::Int32(Some(1))
                | S::Int64(Some(1))
                | S::UInt8(Some(1))
                | S::UInt16(Some(1))
                | S::UInt32(Some(1))
                | S::UInt64(Some(1)),
            _
        )
    )
}

/// Splits `rn = 1` (either side), where `is_rn` says which column is `rn`, from the other
/// conjuncts of a filter predicate.
fn split_rn_equals_one(predicate: &Expr, is_rn: impl Fn(&Column) -> bool) -> (Option<&Column>, Vec<Expr>) {
    let mut rn = None;
    let mut others = vec![];
    for c in split_conjunction(predicate) {
        let hit = match c {
            Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if rn.is_none() => {
                match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(col), one) | (one, Expr::Column(col)) if is_one(one) && is_rn(col) => Some(col),
                    _ => None,
                }
            }
            _ => None,
        };
        match hit {
            Some(col) => rn = Some(col),
            None => others.push(c.clone()),
        }
    }
    (rn, others)
}

/// `Filter(rn = 1) ← [Projection] ← Window(row_number() PARTITION BY series ORDER BY time DESC) ← rows of the table`
fn rewrite_row_number(node: &LogicalPlan, options: &ConfigOptions) -> DfResult<Option<LogicalPlan>> {
    let LogicalPlan::Filter(filter) = node else { return Ok(None) };
    let Some((window, projections)) = window_under(&filter.input) else { return Ok(None) };
    // `rn = 1` on the window's output, possibly AND-ed with other predicates, kept in a filter above.
    let is_rn = |rn: &Column| names_window_output(rn, window, &projections);
    let (Some(rn), others) = split_rn_equals_one(&filter.predicate, is_rn) else { return Ok(None) };
    if others.iter().any(|e| e.column_refs().iter().any(|c| c.name == rn.name)) {
        return Ok(None);
    }
    let mut sources = newest_sources(&window.input, options).into_iter().filter(|source| !source.until);
    let Some(source) = sources.find(|source| is_newest_per_series(window, source, options)) else { return Ok(None) };
    let input = with_index(&window.input, &source)?;
    if source.repeats {
        // Of the copies of a newest row, one is still to be picked.
        return replace_input_of_window(node, input).map(Some);
    }
    // Window → Projection(input columns…, 1 AS <window column>) over the index scan.
    let mut exprs: Vec<Expr> = window.input.schema().columns().into_iter().map(Expr::Column).collect();
    let (qualifier, field) = window.schema.qualified_field(window.schema.fields().len() - 1);
    exprs.push(Expr::Literal(ScalarValue::UInt64(Some(1)), None).alias_qualified(qualifier.cloned(), field.name()));
    let mut rebuilt =
        LogicalPlan::Projection(Projection::try_new_with_schema(exprs, Arc::new(input), window.schema.clone())?);
    // Rebuild the projections between filter and window on top, keeping the other predicates.
    for p in projections.iter().rev() {
        rebuilt = LogicalPlan::Projection(Projection::try_new_with_schema(
            p.expr.clone(),
            Arc::new(rebuilt),
            p.schema.clone(),
        )?);
    }
    match conjunction(others) {
        Some(predicate) => Ok(Some(LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(rebuilt))?))),
        None => Ok(Some(rebuilt)),
    }
}

/// The window node under `plan` and the projections above it (column-only or aliases), outermost
/// first.
fn window_under(mut plan: &LogicalPlan) -> Option<(&Window, Vec<&Projection>)> {
    let mut projections = vec![];
    loop {
        match plan {
            LogicalPlan::Projection(p) => {
                projections.push(p);
                plan = &p.input;
            }
            LogicalPlan::Window(w) => return Some((w, projections)),
            _ => return None,
        }
    }
}

/// Whether `rn` is the window's output column, directly or by an alias in one of `projections`.
fn names_window_output(rn: &Column, window: &Window, projections: &[&Projection]) -> bool {
    let output = window.schema.field(window.schema.fields().len() - 1).name();
    let aliased = |e: &Expr| {
        matches!(e, Expr::Alias(a) if a.name == rn.name
            && matches!(a.expr.as_ref(), Expr::Column(c) if c.name == *output))
    };
    rn.name == *output || projections.iter().any(|p| p.expr.iter().any(aliased))
}

/// Whether the window is only `row_number() OVER (PARTITION BY <series key> ORDER BY <time> DESC)`. It can have further
/// columns: to partition by, those that are the same in a series, and to order by, any if a series has one row at a time.
fn is_newest_per_series(window: &Window, source: &NewestSource<'_>, options: &ConfigOptions) -> bool {
    let [window_expr] = window.window_expr.as_slice() else { return false };
    let Expr::WindowFunction(wf) = window_expr.clone().unalias() else { return false };
    let WindowFunction { fun, params } = wf.as_ref();
    if !matches!(fun, WindowFunctionDefinition::WindowUDF(u) if u.name() == "row_number") {
        return false;
    }
    let schema = window.input.schema();
    let by: Vec<Origin> = params.partition_by.iter().map(|e| source.origin(schema, e)).collect();
    let contract = source.table.contract();
    let whole_key = contract.series_key.iter().all(|name| by.contains(&Origin::Key(name.clone())));
    let series = whole_key && by.iter().all(|origin| matches!(origin, Origin::Key(_) | Origin::Series));
    let [Sort { expr, asc: false, .. }, then @ ..] = params.order_by.as_slice() else { return false };
    let one_row_at_a_time = contract.dedup && READ_DEDUP.of(options, contract);
    series && source.origin(schema, expr) == Origin::Time && (then.is_empty() || one_row_at_a_time)
}

/// `node` with `input` in place of that of the window under it.
fn replace_input_of_window(node: &LogicalPlan, input: LogicalPlan) -> DfResult<LogicalPlan> {
    let below = match node {
        LogicalPlan::Window(_) => input,
        other => replace_input_of_window(other.inputs()[0], input)?,
    };
    node.with_new_exprs(node.expressions(), vec![below])
}

/// `Limit(1) ← Sort(time DESC) ← rows of the table`: the newest of the newest rows of its series.
fn rewrite_top1(node: &LogicalPlan, options: &ConfigOptions) -> DfResult<Option<LogicalPlan>> {
    let LogicalPlan::Sort(sort) = node else { return Ok(None) };
    let [Sort { expr, asc: false, .. }] = sort.expr.as_slice() else { return Ok(None) };
    if sort.fetch != Some(1) {
        return Ok(None);
    }
    // Without a series key, the index has the newest row of the table, but nobody relies on it for that yet.
    let is_newest = |source: &NewestSource<'_>| {
        !source.until
            && !source.table.contract().series_key.is_empty()
            && source.origin(sort.input.schema(), expr) == Origin::Time
    };
    let Some(source) = newest_sources(&sort.input, options).into_iter().find(is_newest) else { return Ok(None) };
    let input = with_index(&sort.input, &source)?;
    Ok(Some(node.with_new_exprs(node.expressions(), vec![input])?))
}

#[cfg(test)]
mod tests {
    use arrow::array::RecordBatch;
    use datafusion::prelude::lit;

    use super::*;
    use crate::query::Session;
    use crate::testing::{
        T0, answer, append_to_no_partition, append_without_index, batch, change_fields, change_metadata, faulty_lake,
        no_maintenance, opts, reopen, schema,
    };
    use crate::{AppendOptions, Lake};

    #[test]
    fn only_integer_one_is_one() {
        for one in [lit(1i32), lit(1i64), lit(1u64), lit(1u8)] {
            assert!(is_one(&one), "{one}");
        }
        for other in [lit("1"), lit(1.0f64), lit(2i64), lit(ScalarValue::Int64(None)), lit(true)] {
            assert!(!is_one(&other), "{other}");
        }
    }

    /// Whether the optimized plan reads the last-value index.
    async fn reads_index(s: &Session, sql: &str) -> bool {
        let plan = s.sql(sql).await.unwrap().into_optimized_plan().unwrap();
        let mut found = false;
        plan.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Some(p) = TimelakeProvider::of_scan(scan)
            {
                found |= p.kind() == Kind::Latest;
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        found
    }

    async fn lake_with_data() -> Lake {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let rows: Vec<_> =
            (0..3).flat_map(|d| (0..4).map(move |i| (T0 + i, d, f64::from(d * 10) + i as f64))).collect();
        t.append(&[batch(&rows)], AppendOptions::default()).await.unwrap();
        lake
    }

    const ROW_NUMBER: &str = "(SELECT *, ROW_NUMBER() OVER (PARTITION BY device ORDER BY time DESC) AS rn FROM iot.r)";

    #[tokio::test]
    async fn rewrites_latest_row_shapes() {
        let s = Session::new(lake_with_data().await);
        let cases = [
            (format!("SELECT * FROM {ROW_NUMBER} WHERE rn = 1"), true),
            (format!("SELECT * FROM {ROW_NUMBER} WHERE 1 = rn"), true),
            (format!("SELECT device, value FROM {ROW_NUMBER} WHERE rn = 1 AND value > 5"), true),
            (format!("SELECT device FROM {ROW_NUMBER} t WHERE t.rn = 1"), true),
            // DataFusion leaves out what follows from the rest.
            (format!("SELECT * FROM {ROW_NUMBER} WHERE rn = 1 AND rn < 5"), true),
            ("SELECT * FROM iot.r WHERE device = 1 ORDER BY time DESC LIMIT 1".into(), true),
            ("SELECT value FROM iot.r WHERE device IN (1, 2) ORDER BY time DESC LIMIT 1".into(), true),
            // Not the latest row per series: rn = 2, other conditions on rn, other windows.
            (format!("SELECT * FROM {ROW_NUMBER} WHERE rn = 2"), false),
            (format!("SELECT * FROM {ROW_NUMBER} WHERE rn <= 1"), false),
            (format!("SELECT * FROM {ROW_NUMBER} WHERE rn = 1 OR value > 5"), false),
            ("SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY device ORDER BY time ASC) AS rn FROM iot.r) WHERE rn = 1".into(), false),
            ("SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY value ORDER BY time DESC) AS rn FROM iot.r) WHERE rn = 1".into(), false),
            ("SELECT * FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY time DESC) AS rn FROM iot.r) WHERE rn = 1".into(), false),
            ("SELECT * FROM (SELECT *, RANK() OVER (PARTITION BY device ORDER BY time DESC) AS rn FROM iot.r) WHERE rn = 1".into(), false),
            // A filter below the window changes which row is newest.
            ("SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY device ORDER BY time DESC) AS rn FROM iot.r WHERE value < 5) WHERE rn = 1".into(), false),
            // Top-1 filtered on a non-key column, ascending, or more than one row.
            ("SELECT * FROM iot.r WHERE value < 5 ORDER BY time DESC LIMIT 1".into(), false),
            ("SELECT * FROM iot.r WHERE device = 1 ORDER BY time ASC LIMIT 1".into(), false),
            ("SELECT * FROM iot.r WHERE device = 1 ORDER BY time DESC LIMIT 2".into(), false),
            ("SELECT * FROM iot.r ORDER BY value DESC LIMIT 1".into(), false),
        ];
        for (sql, rewritten) in cases {
            assert_eq!(reads_index(&s, &sql).await, rewritten, "{sql}");
        }
    }

    const HOUR: i64 = 3_600_000_000;

    /// A table with the readings of two days, and the time it starts at. A newest reading can be in any file:
    /// - Devices 0 to 5 have their newest one 40 to 45 hours after the start, in the middle of older ones that came later.
    /// - Device 1 has its newest one twice, and others were sent again, too.
    /// - Device 0 had a newer one, whose file another program has deleted.
    /// - Device 6 had rows only before the start, in a day that the retention has dropped.
    /// - Devices 8 and 9 came when the table had no index, and after it was built again. Device 7 has no rows.
    async fn lake_with_late_rows() -> (Lake, i64) {
        use crate::commit::{Change, commit};
        use crate::storage::Uploads;
        use crate::testing::away_from_midnight;

        away_from_midnight();
        let (lake, store) = faulty_lake();
        let now = chrono::Utc::now().timestamp_micros();
        let start = now - now.rem_euclid(24 * HOUR) - 48 * HOUR;
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let some = |append: i32| {
            let rows = (0..60).map(|i| {
                let hour = i64::from((i * 5 + append * 11) % 40);
                (start + hour * HOUR, (i * 7 + append) % 6, f64::from(append * 100 + i))
            });
            batch(&rows.collect::<Vec<_>>())
        };
        for append in 0..6 {
            t = t.append(&[some(append)], no_maintenance()).await.unwrap().0;
        }
        let newest: Vec<_> = (0..6).map(|d| (start + (40 + i64::from(d)) * HOUR, d, 10.0)).collect();
        let day_before = (start - 24 * HOUR, 6, 1.0);
        for rows in [&newest[..], &[(newest[1].0, 1, 800.0), day_before], &[(start + 46 * HOUR, 0, 1.0)]] {
            t = t.append(&[batch(rows)], no_maintenance()).await.unwrap().0;
        }
        let removed = t.files().await.unwrap().iter().max_by_key(|f| f.sequence_number).unwrap().clone();
        let deleted = Change::Replace { removed: vec![removed], added: vec![], sequence_numbers: vec![] };
        let t = commit(&t, deleted, std::collections::HashMap::new(), Uploads::default()).await.unwrap().0;
        change_metadata(&t, |metadata| {
            for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
                snapshot["summary"].as_object_mut().unwrap().retain(|name, _| !name.starts_with("timelake."));
            }
        })
        .await;
        let t = lake.table("iot.r").await.unwrap();
        let t = append_without_index(&t, &[batch(&[(start + 30 * HOUR, 8, 1.0), (start + 44 * HOUR, 8, 2.0)])]).await;
        assert_eq!(t.last_value_index(), None);
        let t = t.set_properties(&[("timelake.retention", Some("1d"))]).await.unwrap();
        let options = crate::MaintainOptions { compact: false, ..Default::default() };
        let (mut t, report) = t.maintain(options).await.unwrap();
        assert!(report.rows_dropped > 0 && report.index_built, "{report:?}");
        for append in 6..12 {
            t = t.append(&[some(append)], no_maintenance()).await.unwrap().0;
        }
        let t = t.append(&[batch(&[(start + 41 * HOUR, 9, 1.0)])], no_maintenance()).await.unwrap().0;
        set_mark(&t, Some("0")).await;
        (reopen(&store), start)
    }

    /// Sets in all snapshots since when no Timelake up to 0.7.0 has done more than append.
    async fn set_mark(table: &Table, since: Option<&str>) {
        crate::flush().await;
        change_metadata(table, |metadata| {
            for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
                let summary = snapshot["summary"].as_object_mut().unwrap();
                summary.remove(crate::summary::BY_FIELD_ID_AFTER);
                summary.extend(since.map(|n| (crate::summary::BY_FIELD_ID_AFTER.to_string(), n.into())));
            }
        })
        .await;
    }

    /// The time `hours` after `start`, in SQL.
    fn after(start: i64, hours: i64) -> String {
        format!("to_timestamp_micros({})", start + hours * HOUR)
    }

    /// What the table has, whichever way it is read.
    #[tokio::test]
    async fn the_newest_rows_are_the_right_ones() {
        let (lake, start) = lake_with_late_rows().await;
        let s = Session::new(lake);
        for one in ["rn = 1", "rn < 2"] {
            let sql = |filter: &str| {
                format!(
                    "SELECT concat_ws(' ', device, (to_unixtime(time) - {}) / 3600, value) AS row FROM {} WHERE {one} \
                     ORDER BY device",
                    start / 1_000_000,
                    ROW_NUMBER.replace("iot.r", &format!("iot.r WHERE {filter}"))
                )
            };
            for (filter, expected) in [
                ("device IN (0, 1, 6, 7, 8, 9)".to_string(), &["0 40 10.0", "1 41 800.0", "8 44 2.0", "9 41 1.0"][..]),
                (format!("time >= {}", after(start, 43)), &["3 43 10.0", "4 44 10.0", "5 45 10.0", "8 44 2.0"]),
                (format!("time > {} AND device < 9", after(start, 43)), &["4 44 10.0", "5 45 10.0", "8 44 2.0"]),
                (format!("time > {}", after(start, 45)), &[]),
            ] {
                assert_eq!(reads_index(&s, &sql(&filter)).await, one == "rn = 1");
                let found = answer(&s, &sql(&filter)).await.unwrap();
                let rows: Vec<_> = found.lines().filter_map(|l| l.strip_prefix("| ")).skip(1).collect();
                let rows: Vec<_> = rows.iter().map(|row| row.trim_end_matches(['|', ' '])).collect();
                assert_eq!(rows, expected, "{one}, {filter}");
            }
        }
    }

    /// Another table with devices, two of them twice, one that has no rows, and times.
    fn list_of_devices(s: &Session) {
        crate::testing::memory_table(s, "list", batch(&[(T0, 1, 1.0), (T0, 3, 2.0), (T0, 3, 3.0), (T0, 7, 4.0)]));
    }

    /// For each form, `@R` is the table, and `@N` the condition on the row number. The rows are those of a scan.
    #[tokio::test]
    async fn the_newest_rows_of_some_series_come_from_the_index() {
        let (lake, start) = lake_with_late_rows().await;
        let ago = after(start, 42);
        // A list of devices with a time and an index of its own.
        let devices = lake.create_table("iot.devices", &schema(), opts()).await.unwrap();
        devices.append(&[batch(&[(T0, 2, 1.0), (T0, 5, 2.0), (T0 + 1, 5, 3.0)])], no_maintenance()).await.unwrap();
        let s = Session::new(lake);
        list_of_devices(&s);
        let numbered = |from: &str, by: &str, order: &str| {
            format!(
                "SELECT device, time, value FROM (SELECT r.device, r.time, r.value, \
                 ROW_NUMBER() OVER (PARTITION BY {by} ORDER BY {order}) AS rn FROM {from}) WHERE @N ORDER BY 1, 2, 3"
            )
        };
        let by_device = |from: &str| numbered(from, "r.device", "r.time DESC");
        let joined = "iot.r JOIN memory.t.list l ON r.device = l.device";
        let forms = [
            (by_device("iot.r WHERE device = 3"), true),
            (by_device("iot.r WHERE device IN (0, 2, 7)"), true),
            (
                by_device(
                    "iot.r WHERE device IN (0, 1, 2, 3, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22)",
                ),
                true,
            ),
            (by_device("iot.r WHERE device BETWEEN 1 AND 4 OR device % 5 = 0"), true),
            (by_device(&format!("iot.r WHERE time >= {ago}")), true),
            (by_device(&format!("iot.r WHERE {ago} < time AND device IN (1, 2, 5)")), true),
            (by_device("iot.r WHERE time >= now() - INTERVAL '30 days'"), true),
            (by_device("iot.r WHERE device IN (SELECT device FROM memory.t.list)"), true),
            (by_device("iot.r WHERE device NOT IN (SELECT device FROM memory.t.list)"), true),
            (by_device("iot.r WHERE EXISTS (SELECT 1 FROM memory.t.list l WHERE l.device = r.device)"), true),
            (by_device(joined), true),
            (by_device("memory.t.list l JOIN iot.r ON r.device = l.device AND r.time >= l.time"), true),
            (by_device("iot.devices l JOIN iot.r ON r.device = l.device"), true),
            (by_device("iot.r JOIN iot.devices l ON r.device = l.device AND r.time > l.time"), true),
            (by_device("memory.t.list l RIGHT SEMI JOIN iot.r ON r.device = l.device"), true),
            (by_device("memory.t.list l RIGHT ANTI JOIN iot.r ON r.device = l.device"), true),
            (numbered(joined, "l.device", "r.time DESC"), true),
            (numbered(joined, "l.device, l.value", "r.time DESC"), true),
            (numbered("iot.r WHERE device < 4", "r.device", "r.time DESC, r._ingest_ts DESC, r.value"), true),
            (by_device("(SELECT device, time, value FROM iot.r WHERE device > 1) r WHERE r.device < 5"), true),
            // The newest row that meets the condition can be an older one of the series.
            (by_device("iot.r WHERE value < 700"), false),
            (by_device(&format!("iot.r WHERE time < {ago}")), false),
            (by_device(&format!("iot.r WHERE time >= {ago} AND time < now()")), false),
            (by_device(&format!("iot.r WHERE time >= {ago} OR device = 1")), false),
            (by_device("iot.r WHERE time >= to_timestamp_micros(CAST(value AS BIGINT))"), false),
            (by_device("iot.r WHERE random() < 2"), false),
            (by_device("iot.r JOIN iot.devices l ON r.device = l.device AND l.time > r.time"), false),
            (by_device("iot.r WHERE device = 1 OR value < 700"), false),
            (by_device("iot.r JOIN memory.t.list l ON r.device = l.device AND r.value < l.value * 300"), false),
            (by_device("iot.r JOIN memory.t.list l ON r.device = l.device AND r.value = l.value * 100"), false),
            (by_device("iot.r JOIN memory.t.list l ON r.device = CAST(l.value AS INT) AND r.value > 700"), false),
            (
                by_device(&format!(
                    "iot.r WHERE NOT EXISTS \
                     (SELECT 1 FROM memory.t.list l WHERE l.device = r.device AND r.time > {ago})"
                )),
                false,
            ),
            (numbered("iot.r WHERE device < 4", "r.device, r.value", "r.time DESC"), false),
            (numbered("iot.r WHERE device < 4", "r.device", "r.value DESC"), false),
            (numbered(joined, "l.value", "r.time DESC, r.device"), false),
        ];
        for (sql, from_index) in forms {
            let by_index = sql.replace("@N", "rn = 1");
            assert_eq!(reads_index(&s, &by_index).await, from_index, "{by_index}");
            let by_scan = sql.replace("@N", "rn < 2");
            assert!(!reads_index(&s, &by_scan).await, "{by_scan}");
            assert_eq!(answer(&s, &by_index).await.unwrap(), answer(&s, &by_scan).await.unwrap(), "{by_index}");
        }
        // Copies of a reading are then rows of their own, and the index has only one of them.
        let further = numbered("iot.r WHERE device < 4", "r.device", "r.time DESC, r.value").replace("@N", "rn = 1");
        assert!(reads_index(&s, &further).await);
        s.sql("SET timelake.read_dedup = false").await.unwrap().collect().await.unwrap();
        assert!(!reads_index(&s, &further).await);
    }

    /// A series is told by its whole key, in any order.
    #[tokio::test]
    async fn part_of_the_key_is_not_a_series() {
        let (lake, _store) = faulty_lake();
        let by_two = crate::TableOptions { series_key: vec!["device".into(), "value".into()], ..opts() };
        let table = lake.create_table("iot.two", &schema(), by_two).await.unwrap();
        let rows = [(T0, 1, 1.0), (T0 + 1, 1, 1.0), (T0 + 2, 1, 2.0), (T0, 2, 1.0)];
        table.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        let s = Session::new(lake);
        for (by, from_index, expected) in [("device", false, 2), ("value, device", true, 3), ("value", false, 2)] {
            let sql = format!(
                "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {by} ORDER BY time DESC) AS rn FROM iot.two \
                 WHERE device < 5) WHERE rn = 1"
            );
            assert_eq!(reads_index(&s, &sql).await, from_index, "{by}");
            let rows: usize =
                s.sql(&sql).await.unwrap().collect().await.unwrap().iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, expected, "{by}");
        }
    }

    /// The same for the newest row of some series together. A second column to sort by keeps the scan.
    #[tokio::test]
    async fn the_newest_row_of_some_series_comes_from_the_index() {
        let (lake, start) = lake_with_late_rows().await;
        let ago = after(start, 42);
        // A list of devices with a time and an index of its own.
        let devices = lake.create_table("iot.devices", &schema(), opts()).await.unwrap();
        devices.append(&[batch(&[(T0, 2, 1.0), (T0, 5, 2.0), (T0 + 1, 5, 3.0)])], no_maintenance()).await.unwrap();
        let s = Session::new(lake);
        list_of_devices(&s);
        let forms = [
            ("iot.r WHERE device IN (0, 2, 7)".to_string(), true),
            (format!("iot.r WHERE device = 1 AND time >= {ago}"), true),
            ("iot.r WHERE device = 7".into(), true),
            ("iot.r WHERE time >= now()".into(), true),
            ("iot.r WHERE device IN (SELECT device FROM memory.t.list)".into(), true),
            ("iot.r JOIN memory.t.list l ON r.device = l.device".into(), true),
            (format!("iot.r WHERE device = 1 AND time < {ago}"), false),
            ("iot.r WHERE device = 1 AND value < 700".into(), false),
        ];
        for (from, from_index) in forms {
            let by_index = format!("SELECT r.time FROM {from} ORDER BY r.time DESC LIMIT 1");
            assert_eq!(reads_index(&s, &by_index).await, from_index, "{by_index}");
            let by_scan = format!("SELECT max(r.time) AS time FROM {from} HAVING max(r.time) IS NOT NULL");
            assert_eq!(answer(&s, &by_index).await.unwrap(), answer(&s, &by_scan).await.unwrap(), "{by_index}");
        }
    }

    /// Whether the query reads the last-value index and no data files, and its rows, in order.
    async fn answered(s: &Session, sql: &str) -> (bool, String) {
        let result = s.sql_with_stats(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let text = arrow::util::pretty::pretty_format_batches(&result.batches).unwrap().to_string();
        let mut lines: Vec<&str> = text.lines().collect();
        lines.sort_unstable();
        (result.stats.scan.files == 0, lines.join("\n"))
    }

    /// Compares each query of `forms` with the same one without the index, and says whether it has to read that.
    async fn same_without_index(s: &Session, forms: &[(String, bool)]) {
        let set = async |on: bool| {
            let sql = format!("SET timelake.last_value_index_queries = {on}");
            s.sql(&sql).await.unwrap().collect().await.unwrap();
        };
        for (sql, from_index) in forms {
            set(false).await;
            let (by_scan, expected) = answered(s, sql).await;
            assert!(!by_scan, "{sql}");
            set(true).await;
            let (by_index, found) = answered(s, sql).await;
            assert_eq!(found, expected, "{sql}");
            assert_eq!(by_index, *from_index, "{sql}");
        }
    }

    /// Questions whose answer is the same without the older rows of a series.
    #[tokio::test]
    async fn what_needs_no_older_rows_comes_from_the_index() {
        let (lake, start) = lake_with_late_rows().await;
        let s = Session::new(lake);
        list_of_devices(&s);
        let ago = after(start, 42);
        // The newest reading is 45 hours after the start.
        let (end, before_end) = (after(start, 45), after(start, 44));
        let list = "memory.t.list l";
        let yes = [
            format!("SELECT 1 FROM iot.r WHERE time > {ago} LIMIT 1"),
            format!("SELECT 1 FROM iot.r WHERE time > {end} LIMIT 1"),
            format!("SELECT 1 FROM iot.r WHERE device IN (0, 7) AND time >= {ago} LIMIT 1"),
            format!("SELECT 1 FROM iot.r WHERE time > {ago} AND time <= {end} LIMIT 1"),
            format!("SELECT 1 FROM iot.r WHERE time > {ago} AND time <= now() LIMIT 1"),
            format!("SELECT EXISTS (SELECT 1 FROM iot.r WHERE time > {ago}) AS found"),
            format!("SELECT EXISTS (SELECT 1 FROM iot.r WHERE time > {end}) AS found"),
            format!("SELECT 5 AS five WHERE NOT EXISTS (SELECT 1 FROM iot.r WHERE time > {end})"),
            "SELECT max(time) AS newest FROM iot.r".into(),
            format!("SELECT max(time) AS newest FROM iot.r WHERE time > {end}"),
            "SELECT max(time) AS newest FROM iot.r WHERE device = 1".into(),
            "SELECT max(time) AS newest, count(DISTINCT device) AS devices FROM iot.r".into(),
            "SELECT device, max(time) AS newest FROM iot.r GROUP BY device".into(),
            "SELECT device % 2 AS half, max(time) AS newest, max(device) AS d FROM iot.r GROUP BY device % 2".into(),
            format!(
                "SELECT max(time) FILTER (WHERE device < 3) AS a, max(time) FILTER (WHERE time > {end}) AS b FROM iot.r"
            ),
            format!("SELECT count(DISTINCT device) AS devices FROM iot.r WHERE time > {ago}"),
            format!("SELECT count(DISTINCT device) AS devices FROM iot.r WHERE time BETWEEN {ago} AND {end}"),
            "SELECT DISTINCT device FROM iot.r".into(),
            "SELECT count(*) AS devices FROM (SELECT DISTINCT device FROM iot.r)".into(),
            format!("SELECT device FROM iot.r WHERE time >= {ago} GROUP BY device"),
            format!(
                "SELECT l.device FROM {list} WHERE EXISTS (SELECT 1 FROM iot.r r WHERE r.device = l.device AND r.time > {ago})"
            ),
            format!(
                "SELECT l.device FROM {list} WHERE NOT EXISTS (SELECT 1 FROM iot.r r WHERE r.device = l.device AND r.time > {ago})"
            ),
            format!(
                "SELECT l.device, EXISTS (SELECT 1 FROM iot.r r WHERE r.device = l.device AND r.time > {ago}) AS here FROM {list}"
            ),
            format!("SELECT device FROM {list} WHERE device IN (SELECT device FROM iot.r WHERE time > {ago})"),
            format!("SELECT device FROM {list} WHERE device NOT IN (SELECT device FROM iot.r WHERE time > {ago})"),
            format!("SELECT DISTINCT r.device, l.value FROM iot.r r JOIN {list} ON r.device = l.device"),
            "SELECT DISTINCT a.device FROM iot.r a JOIN iot.r b ON a.device = b.device".into(),
        ];
        let no = [
            // The newest row of a device is after the end: it can have older ones.
            format!("SELECT 1 FROM iot.r WHERE time > {ago} AND time < {end} LIMIT 1"),
            format!("SELECT count(DISTINCT device) AS devices FROM iot.r WHERE time < {before_end}"),
            format!("SELECT max(time) AS newest FROM iot.r WHERE time < {before_end}"),
            format!("SELECT device, max(time) AS newest FROM iot.r WHERE {before_end} > time GROUP BY device"),
            format!("SELECT max(time) FILTER (WHERE time < {before_end}) AS newest FROM iot.r"),
            // A condition or a value of a row.
            "SELECT 1 FROM iot.r WHERE value > 700 LIMIT 1".into(),
            "SELECT count(DISTINCT value) AS v FROM iot.r".into(),
            "SELECT device, max(value) AS v FROM iot.r GROUP BY device".into(),
            "SELECT max(time) AS newest FROM iot.r WHERE device = 1 OR value < 300".into(),
            "SELECT max(time) FILTER (WHERE value < 300) AS newest FROM iot.r".into(),
            "SELECT DISTINCT device, value FROM iot.r".into(),
            // Each row counts.
            format!("SELECT count(*) AS n FROM iot.r WHERE time > {ago}"),
            "SELECT count(device) AS n FROM iot.r".into(),
            "SELECT device, max(time) AS newest, count(*) AS n FROM iot.r GROUP BY device".into(),
            "SELECT count(*) AS n FROM (SELECT 1 FROM iot.r LIMIT 2)".into(),
            "SELECT count(*) AS n FROM (SELECT 1 FROM iot.r WHERE device < 3 LIMIT 1 OFFSET 1)".into(),
            format!(
                "SELECT l.device FROM {list} WHERE EXISTS (SELECT 1 FROM iot.r r WHERE r.device = l.device AND r.value > 700)"
            ),
            format!(
                "SELECT l.device FROM {list} WHERE EXISTS (SELECT 1 FROM iot.r r WHERE r.time < l.time + INTERVAL '30 days')"
            ),
            "SELECT min(time) AS oldest FROM iot.r".into(),
        ];
        let forms: Vec<_> = yes.into_iter().map(|q| (q, true)).chain(no.into_iter().map(|q| (q, false))).collect();
        same_without_index(&s, &forms).await;
    }

    /// An index that Timelake 0.7.0 went on with can lack series.
    #[tokio::test]
    async fn an_index_that_may_lack_series_answers_no_such_question() {
        for (mark, from_index) in [(Some("0"), true), (Some("3"), false), (None, false)] {
            let (lake, store) = faulty_lake();
            let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            let t = t.append(&[batch(&[(T0, 1, 1.0), (T0, 2, 1.0)])], no_maintenance()).await.unwrap().0;
            set_mark(&t, mark).await;
            let s = Session::new(reopen(&store));
            same_without_index(&s, &[("SELECT DISTINCT device FROM iot.r".into(), from_index)]).await;
        }
    }

    /// The index and the files were written with other columns than the table has now.
    #[tokio::test]
    async fn what_needs_no_older_rows_after_the_columns_changed() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let rows = [(T0, 1, 1.0), (T0 + HOUR, 1, 2.0), (T0, 2, 3.0)];
        let t = t.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
        crate::flush().await;
        change_fields(&t, |fields| {
            fields[1]["type"] = "long".into();
            fields[2]["name"] = "reading".into();
            fields.insert(0, serde_json::json!({"id": 50, "name": "added", "required": false, "type": "string"}));
        })
        .await;
        let s = Session::new(reopen(&store));
        let forms = [
            (format!("SELECT 1 FROM iot.r WHERE time > {} LIMIT 1", after(T0, 0)), true),
            ("SELECT device, max(time) AS newest FROM iot.r GROUP BY device".into(), true),
            ("SELECT count(DISTINCT device) AS n FROM iot.r WHERE device >= 2".into(), true),
            ("SELECT 1 FROM iot.r WHERE added IS NULL LIMIT 1".into(), false),
        ];
        same_without_index(&s, &forms).await;
    }

    /// The index answers for a series without a key, but not if the newest row of one has no time.
    #[tokio::test]
    async fn series_and_times_that_are_null() {
        series_of_null(false).await;
        series_of_null(true).await;
    }

    async fn series_of_null(without_times: bool) {
        use arrow::array::{Float64Array, Int32Array, TimestampMicrosecondArray};
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

        let (lake, store) = faulty_lake();
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
            Field::new("device", DataType::Int32, true),
            Field::new("value", DataType::Float64, true),
        ]));
        let t = lake.create_table("iot.n", &schema, opts()).await.unwrap();
        // Timelake makes the time column required, but other programs can change that.
        crate::flush().await;
        change_fields(&t, |fields| fields.iter_mut().for_each(|field| field["required"] = false.into())).await;
        let lake = reopen(&store);
        // Device 1 has times and a NULL, device 2 only NULL, and the device NULL a time.
        let appends = [
            [(None, Some(1)), (None, Some(2))],
            [(Some(T0), Some(1)), (Some(T0 + 5), None)],
            [(Some(T0 - 9), Some(1)), (Some(T0 - 9), Some(3))],
        ];
        for rows in &appends[usize::from(!without_times)..] {
            let rows = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(rows.iter().map(|r| r.0).collect::<TimestampMicrosecondArray>().with_timezone("UTC")),
                    Arc::new(rows.iter().map(|r| r.1).collect::<Int32Array>()),
                    Arc::new(Float64Array::from(vec![1.0, 2.0])),
                ],
            );
            append_to_no_partition(&lake.table("iot.n").await.unwrap(), None, rows.unwrap()).await;
        }
        // Timelake refuses such rows. Other programs write them, and maintenance then builds the index.
        let options = crate::MaintainOptions { compact: false, ..Default::default() };
        let (t, report) = lake.table("iot.n").await.unwrap().maintain(options).await.unwrap();
        assert!(report.index_built && t.index_has_every_series());
        let s = Session::new(lake);
        list_of_devices(&s);
        let now = format!("to_timestamp_micros({})", T0 + 5);
        let forms = [
            "SELECT DISTINCT device FROM iot.n".to_string(),
            "SELECT count(DISTINCT device) AS n FROM iot.n".into(),
            "SELECT device, max(time) AS newest FROM iot.n GROUP BY device".into(),
            "SELECT max(time) AS newest FROM iot.n WHERE device IN (1, 2)".into(),
            "SELECT max(time) AS newest FROM iot.n WHERE device IS NULL".into(),
            format!("SELECT device FROM iot.n WHERE time >= {now} GROUP BY device"),
            format!("SELECT device FROM iot.n WHERE time <= {now} GROUP BY device"),
            "SELECT device FROM memory.t.list WHERE device NOT IN (SELECT device FROM iot.n)".into(),
        ];
        same_without_index(&s, &forms.map(|sql| (sql, !without_times))).await;
    }

    /// `rn = 1` is found among other conjuncts that compare a column with 1.
    #[tokio::test]
    async fn finds_rn_among_other_equalities() {
        use arrow::array::{Int32Array, TimestampMicrosecondArray};
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

        let (lake, _store) = faulty_lake();
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("device", DataType::Int32, true),
            Field::new("code", DataType::Int32, true),
        ]));
        let t = lake.create_table("iot.c", &schema, opts()).await.unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![T0, T0 + 1, T0, T0 + 1]).with_timezone("UTC")),
                Arc::new(Int32Array::from(vec![1, 1, 2, 2])),
                Arc::new(Int32Array::from(vec![0, 1, 1, 0])),
            ],
        )
        .unwrap();
        t.append(&[batch], AppendOptions::default()).await.unwrap();
        let s = Session::new(lake);
        let inner = "(SELECT *, ROW_NUMBER() OVER (PARTITION BY device ORDER BY time DESC) AS rn FROM iot.c)";
        for sql in [
            format!("SELECT device FROM {inner} WHERE code = 1 AND rn = 1"),
            format!("SELECT device FROM {inner} WHERE rn = 1 AND code = 1"),
        ] {
            assert!(reads_index(&s, &sql).await, "{sql}");
            let rows = answer(&s, &sql).await.unwrap();
            assert!(rows.contains("| 1      |") && !rows.contains("| 2      |"), "{sql}\n{rows}");
        }
    }

    /// `rn = '1'` compares as a number after type coercion, so rewriting it is correct; the
    /// rewrite must give the same rows either way.
    #[tokio::test]
    async fn string_one_gives_the_same_rows() {
        let s = Session::new(lake_with_data().await);
        let count = async |sql: String| answer(&s, &format!("SELECT count(*) FROM ({sql})")).await.unwrap();
        let by_int = count(format!("SELECT * FROM {ROW_NUMBER} WHERE rn = 1")).await;
        assert_eq!(count(format!("SELECT * FROM {ROW_NUMBER} WHERE rn = '1'")).await, by_int);
        assert!(by_int.contains("| 3 "), "{by_int}");
    }
}
