//! Routing of buckets on the clock of a time zone (spec 48): days that start at 6:00 in Chicago, from an hourly rollup.
//!
//! If no bucket of a rollup has rows of two of the query's buckets, the query's are sums of the rollup's. So the readings
//! are aggregated by the rollup's buckets first, in mergeable form, which [`RollupRewrite::route`] answers from the
//! rollup and from the raw rows for what it doesn't have. Then those rows are joined, grouped, and merged as the query
//! asks for its readings.
//!
//! If the zone and the start of the day are constants, the widest rollup that fits is known here. If they are columns, of
//! a table of sites, each site has its own. There is a branch for every rollup then, and one for the raw rows, and each
//! row of the sites goes to one of them, which is decided while the query runs.

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::Column;
use datafusion::common::config::ConfigOptions;
use datafusion::common::internal_datafusion_err;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::error::Result as DfResult;
use datafusion::functions::datetime::date_bin;
use datafusion::functions_aggregate::expr_fn as agg;
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{Aggregate, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Projection, Union};
use datafusion::prelude::{cast, ident, lit};

use super::{
    Merge, RollupRewrite, as_schema, fixed_key, mark_routed, merges, part_columns, partial, routable, time_bounds,
    transform_rows, with_column, with_scans,
};
use crate::query::BUCKET;
use crate::query::clock::{Width, gcd};
use crate::query::limits::max_time_buckets;
use crate::query::provider::{Kind, TimelakeProvider, scan_under};
use crate::query::rollup::{aggregate_of, bucket, unalias};
use crate::query::time;
use crate::query::time_bucket::{ClockCall, constant, fitting_rollup};
use crate::ranges::floor;
use crate::rollup::RollupFunction;
use crate::table::Table;

/// When the readings of a row end, in microseconds: what first and last values are merged by.
pub(super) const UNTIL: &str = "__until";

/// Where a query's buckets start.
#[derive(Clone)]
enum Starts {
    /// On a clock: a width with a start wherever one of the query's buckets has one, and the zone and start of the day.
    Clock(Width, Vec<Expr>),
    /// Every so many microseconds from an origin.
    Every(i64, i64),
}

impl Starts {
    /// The buckets of `e`, and the column of their time, if `e` is a call for buckets that don't start at the epoch's.
    fn of(e: &Expr) -> Option<(Self, &Column)> {
        if let Some(call) = ClockCall::of(e) {
            return Some((Self::Clock(call.width, call.clock.to_vec()), column_of(call.time)?));
        }
        let Expr::ScalarFunction(f) = e else { return None };
        let time = column_of(f.args.get(1)?)?;
        let (width, origin) = bucket(e, &time.name)?;
        let origin = i64::try_from(origin).ok().filter(|nanos| nanos % 1000 == 0)? / 1000;
        Some((Self::Every(width, origin), time))
    }

    /// Buckets with a start wherever one of both has one.
    fn common(self, other: &Self) -> Option<Self> {
        match (self, other) {
            (Self::Clock(a, clock), Self::Clock(b, other)) if clock == *other => Some(Self::Clock(a.common(*b), clock)),
            (Self::Every(a, origin), Self::Every(b, other)) if origin == *other => {
                Some(Self::Every(gcd(a, *b), origin))
            }
            _ => None,
        }
    }

    /// Widens `all` to buckets with a start wherever one of `e`'s calls for buckets of `time` has one. False if there is
    /// no such width.
    fn include(all: &mut Option<Self>, e: &Expr, time: &Column) -> DfResult<bool> {
        let mut fit = true;
        e.apply(|e| {
            let Some((starts, of)) = Self::of(e) else { return Ok(TreeNodeRecursion::Continue) };
            *all = match all.take() {
                Some(all) => all.common(&starts),
                None => Some(starts),
            };
            fit &= all.is_some() && of == time;
            Ok(if fit { TreeNodeRecursion::Jump } else { TreeNodeRecursion::Stop })
        })?;
        Ok(fit)
    }

    /// Whether they are more than `max` within `within`. Not known if the zone or start is a column.
    fn exceed(&self, within: &Range<i64>, max: u64) -> bool {
        let n = match self {
            Self::Every(width, _) => usize::try_from((within.end - within.start) / width).ok(),
            Self::Clock(width, clock) => constant(*width, clock).and_then(|buckets| {
                let max = usize::try_from(max).ok()?;
                Some(buckets.starts(within.start, within.end, max)?.len())
            }),
        };
        n.is_some_and(|n| u64::try_from(n).is_ok_and(|n| n > max))
    }
}

/// The column that `e` is, but for casts.
fn column_of(e: &Expr) -> Option<&Column> {
    match e {
        Expr::Column(c) => Some(c),
        Expr::Cast(c) => column_of(&c.expr),
        _ => None,
    }
}

/// A query's aggregate over readings, or over readings joined with other tables.
struct Shape<'a> {
    /// Without the projections right below the aggregate: these are over `input`.
    groups: Vec<Expr>,
    aggregates: Vec<Expr>,
    input: &'a LogicalPlan,
    starts: Starts,
    time: Column,
}

impl<'a> Shape<'a> {
    fn of(a: &'a Aggregate) -> DfResult<Option<Self>> {
        let (mut groups, mut aggregates) = (a.group_expr.clone(), a.aggr_expr.clone());
        let mut input = a.input.as_ref();
        while let LogicalPlan::Projection(p) = input {
            for e in groups.iter_mut().chain(&mut aggregates) {
                *e = below(e.clone(), p)?;
            }
            input = &p.input;
        }
        let mut time = None;
        for group in &groups {
            group.apply(|e| {
                time = time.take().or_else(|| Starts::of(e).map(|(_, time)| time.clone()));
                Ok(if time.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
            })?;
        }
        let Some(time) = time else { return Ok(None) };
        let mut starts = None;
        for group in &groups {
            if !Starts::include(&mut starts, group, &time)? {
                return Ok(None);
            }
        }
        Ok(starts.map(|starts| Self { groups, aggregates, input, starts, time }))
    }

    /// The query's groups for rows that have the start of a rollup's `bucket` instead of a time. `None` if a group needs
    /// the time for something else.
    fn groups_of_buckets(&self, bucket: &Expr) -> DfResult<Option<Vec<Expr>>> {
        self.groups.iter().map(|group| on_buckets(group, &self.time, bucket)).collect()
    }
}

/// `e` for rows that have the start of a rollup's `bucket` instead of `time`. `None` if it needs the time for more than the
/// query's buckets.
fn on_buckets(e: &Expr, time: &Column, bucket: &Expr) -> DfResult<Option<Expr>> {
    let start = |e: Expr| match e {
        Expr::Column(c) if c == *time => Ok(Transformed::yes(bucket.clone())),
        other => Ok(Transformed::no(other)),
    };
    let e = e.clone().transform_down(|e| {
        Ok(match Starts::of(&e) {
            Some(_) => Transformed::new(e.transform(start)?.data, true, TreeNodeRecursion::Jump),
            None => Transformed::no(e),
        })
    });
    let e = e.data()?;
    Ok((!e.column_refs().contains(time)).then_some(e))
}

/// `e` over the input of `p` instead of its output.
fn below(e: Expr, p: &Projection) -> DfResult<Expr> {
    e.transform(|e| {
        Ok(match &e {
            Expr::Column(c) => match p.schema.maybe_index_of_column(c) {
                Some(i) => Transformed::yes(unalias(&p.expr[i]).clone()),
                None => Transformed::no(e),
            },
            _ => Transformed::no(e),
        })
    })
    .data()
}

/// The readings in a query's input, with what is said about them.
struct Readings<'a> {
    plan: &'a LogicalPlan,
    table: Table,
    /// The columns that filters and joins use, and the groups: series-key columns.
    keys: BTreeSet<String>,
    /// Those that a filter holds to one value.
    fixed: HashSet<String>,
    /// The filters of the readings that need the time only for its bucket.
    by_bucket: Vec<Expr>,
    /// The starts of the buckets of the groups and of all filters.
    starts: Starts,
    /// The pairs of columns that joins hold equal.
    equal: Vec<(&'a Column, &'a Column)>,
    /// Inclusive bounds on the time, in microseconds.
    from: i64,
    to: i64,
}

impl<'a> Readings<'a> {
    /// The readings under `shape`, if its filters and joins need nothing but their series keys and buckets.
    fn of(shape: &Shape<'a>) -> DfResult<Option<Self>> {
        let (mut above, mut equal) = (vec![], vec![]);
        let Some(plan) = readings_under(shape.input, &shape.time, &mut above, &mut equal) else { return Ok(None) };
        let (mut filters, mut keys) = (vec![], BTreeSet::new());
        let scan = scan_under(plan, |node| match node {
            LogicalPlan::Filter(f) => {
                filters.extend(split_conjunction(&f.predicate));
                Some(&f.input)
            }
            LogicalPlan::Join(j) if j.join_type == JoinType::LeftSemi => {
                keys.extend(j.on.iter().flat_map(|(left, _)| left.column_refs()).map(|c| c.name.clone()));
                Some(&j.left)
            }
            _ => None,
        });
        let Some(scan) = scan else { return Ok(None) };
        filters.extend(&scan.filters);
        let Some(provider) = TimelakeProvider::of_scan(scan) else { return Ok(None) };
        let table = provider.table().clone();
        let Some(time) = &table.contract().time_column else { return Ok(None) };
        if provider.kind() != Kind::Data || provider.is_routed() || *time != shape.time.name {
            return Ok(None);
        }
        let (mut from, mut to, mut fixed) = (i64::MIN, i64::MAX, HashSet::new());
        let (mut starts, mut by_bucket) = (Some(shape.starts.clone()), vec![]);
        let bucket = ident(BUCKET);
        for filter in filters {
            if let Some((lo, hi)) = time_bounds(filter, time) {
                (from, to) = (from.max(lo), to.min(hi));
                continue;
            }
            if filter.column_refs().iter().any(|c| c.name == *time) {
                let of_time = with_time(filter, &shape.time)?;
                if !Starts::include(&mut starts, &of_time, &shape.time)? {
                    return Ok(None);
                }
                let Some(on_buckets) = on_buckets(&of_time, &shape.time, &bucket)? else { return Ok(None) };
                keys.extend(on_buckets.column_refs().into_iter().map(|c| c.name.clone()).filter(|c| c != BUCKET));
                // The scan can have it, too.
                if !by_bucket.contains(filter) {
                    by_bucket.push(filter.clone());
                }
                continue;
            }
            keys.extend(filter.column_refs().into_iter().map(|c| c.name.clone()));
            fixed.extend(fixed_key(filter, &table).map(String::from));
        }
        for e in &above {
            if e.column_refs().contains(&shape.time) {
                if !Starts::include(&mut starts, e, &shape.time)? {
                    return Ok(None);
                }
                if on_buckets(e, &shape.time, &bucket)?.is_none() {
                    return Ok(None);
                }
            }
        }
        let used = above.into_iter().chain(&shape.groups).flat_map(Expr::column_refs);
        let used = used.filter(|c| **c != shape.time && plan.schema().has_column(c));
        keys.extend(used.map(|c| c.name.clone()));
        let series_key = &table.contract().series_key;
        if !keys.iter().all(|key| series_key.contains(key)) {
            return Ok(None);
        }
        Ok(starts.map(|starts| Self { plan, table, keys, fixed, by_bucket, starts, equal, from, to }))
    }

    /// Whether every group has the readings of one series only, as far as the keys used tell.
    fn by_series(&self, groups: &[Expr]) -> bool {
        let mut known: HashSet<&Column> =
            groups.iter().filter_map(|g| if let Expr::Column(c) = unalias(g) { Some(c) } else { None }).collect();
        for _ in &self.equal {
            for &(a, b) in &self.equal {
                if known.contains(a) || known.contains(b) {
                    known.extend([a, b]);
                }
            }
        }
        let is_known = |key: &str| known.iter().any(|c| c.name == key && self.plan.schema().has_column(c));
        self.keys.iter().all(|key| self.fixed.contains(key) || is_known(key))
    }

    /// `plan`, which reads the readings, without the filters by bucket.
    fn without_filters_by_bucket(&self, plan: &LogicalPlan) -> DfResult<LogicalPlan> {
        let kept = |e: &Expr| !self.by_bucket.contains(e);
        let plan = transform_rows(plan.clone(), &mut |node| {
            Ok(match node {
                LogicalPlan::Filter(f) if !split_conjunction(&f.predicate).into_iter().all(kept) => {
                    match conjunction(split_conjunction(&f.predicate).into_iter().filter(|e| kept(e)).cloned()) {
                        Some(rest) => Transformed::yes(LogicalPlanBuilder::from(f.input).filter(rest)?.build()?),
                        None => Transformed::yes(Arc::unwrap_or_clone(f.input)),
                    }
                }
                LogicalPlan::TableScan(mut scan) if !scan.filters.iter().all(kept) => {
                    scan.filters.retain(kept);
                    Transformed::yes(LogicalPlan::TableScan(scan))
                }
                other => Transformed::no(other),
            })
        })?;
        Ok(plan.data)
    }

    /// The filters by bucket for the rows of a rollup, which have the `keys` and the start of a `bucket`.
    fn filter_of_buckets(&self, time: &Column, keys: &[Expr], bucket: &Expr) -> DfResult<Option<Expr>> {
        let key = |c: &Column| keys.iter().find(|key| matches!(key, Expr::Column(k) if k.name == c.name));
        let filters = self.by_bucket.iter().map(|filter| {
            let filter = on_buckets(&with_time(filter, time)?, time, bucket)?;
            let filter = filter.ok_or_else(|| internal_datafusion_err!("a filter that needs the time"))?;
            let of_keys = filter.transform(|e| {
                Ok(match &e {
                    Expr::Column(c) => key(c).cloned().map_or_else(|| Transformed::no(e.clone()), Transformed::yes),
                    _ => Transformed::no(e),
                })
            });
            of_keys.data()
        });
        Ok(conjunction(filters.collect::<DfResult<Vec<_>>>()?))
    }

    /// The readings with the columns of the keys and `time`, even if the query's plan has left them out.
    fn with_keys(&self, time: &str) -> DfResult<(Arc<LogicalPlan>, Vec<Expr>)> {
        let names = self.keys.iter().map(String::as_str);
        let plan = names.clone().chain([time]).try_fold(self.plan.clone(), with_column)?;
        let column = |name| {
            let (qualifier, _) = plan.schema().qualified_field_with_unqualified_name(name)?;
            Ok(Expr::Column(Column::new(qualifier.cloned(), name)))
        };
        let keys = names.map(column).collect::<DfResult<_>>()?;
        Ok((Arc::new(plan), keys))
    }
}

/// A filter below the query's names for its tables, with `time` for the column of that name.
fn with_time(filter: &Expr, time: &Column) -> DfResult<Expr> {
    let named = |e: Expr| match e {
        Expr::Column(c) if c.name == time.name => Ok(Transformed::yes(Expr::Column(time.clone()))),
        other => Ok(Transformed::no(other)),
    };
    filter.clone().transform(named).data()
}

/// The part of `plan` that reads the table of the column `time` and nothing else, below filters and inner joins, whose
/// expressions go to `above`, and those that hold two columns equal to `equal`.
fn readings_under<'a>(
    plan: &'a LogicalPlan,
    time: &Column,
    above: &mut Vec<&'a Expr>,
    equal: &mut Vec<(&'a Column, &'a Column)>,
) -> Option<&'a LogicalPlan> {
    if is_readings(plan) {
        return Some(plan);
    }
    match plan {
        LogicalPlan::Filter(f) => {
            above.push(&f.predicate);
            readings_under(&f.input, time, above, equal)
        }
        LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
            readings_under(&p.input, time, above, equal)
        }
        LogicalPlan::Join(j) if j.join_type == JoinType::Inner => {
            for (left, right) in &j.on {
                above.extend([left, right]);
                if let (Expr::Column(left), Expr::Column(right)) = (left, right) {
                    equal.push((left, right));
                }
            }
            above.extend(&j.filter);
            readings_under(if j.left.schema().has_column(time) { &j.left } else { &j.right }, time, above, equal)
        }
        _ => None,
    }
}

/// Whether `plan` reads one table, with filters and semi-joins.
fn is_readings(plan: &LogicalPlan) -> bool {
    let scan = scan_under(plan, |node| match node {
        LogicalPlan::Filter(f) => Some(&f.input),
        LogicalPlan::Join(j) if j.join_type == JoinType::LeftSemi && j.filter.is_none() => Some(&j.left),
        _ => None,
    });
    scan.is_some()
}

/// `plan` with `rows` instead of its readings, and without the projections of columns between. Rows of a rollup have the
/// start of a `bucket` instead of a time. The readings themselves come second in each join: what they are joined with is
/// read first then, and they aren't read if that has no rows.
fn with_rows(plan: &LogicalPlan, time: &Column, rows: &LogicalPlan, bucket: Option<&Expr>) -> DfResult<LogicalPlan> {
    if is_readings(plan) {
        return Ok(rows.clone());
    }
    let for_rows = |e: &Expr| match bucket {
        Some(bucket) => {
            on_buckets(e, time, bucket)?.ok_or_else(|| internal_datafusion_err!("a condition that needs the time"))
        }
        None => Ok(e.clone()),
    };
    match plan {
        LogicalPlan::Projection(p) => with_rows(&p.input, time, rows, bucket),
        LogicalPlan::Filter(f) => {
            let input = with_rows(&f.input, time, rows, bucket)?;
            LogicalPlanBuilder::from(input).filter(for_rows(&f.predicate)?)?.build()
        }
        LogicalPlan::Join(join) => {
            let mut join = join.clone();
            join.filter = join.filter.as_ref().map(for_rows).transpose()?;
            let side = if join.left.schema().has_column(time) { &mut join.left } else { &mut join.right };
            *side = Arc::new(with_rows(side, time, rows, bucket)?);
            if bucket.is_none() && join.left.schema().has_column(time) {
                std::mem::swap(&mut join.left, &mut join.right);
                join.on = join.on.into_iter().map(|(left, right)| (right, left)).collect();
            }
            LogicalPlan::Join(join).recompute_schema()
        }
        other => Ok(other.clone()),
    }
}

/// An aggregate as parts, as [`partial`], but also the first and last value in order of `time`.
fn parts_of(e: &Expr, time: &str) -> Option<(Vec<Expr>, Merge)> {
    let merge = match aggregate_of(e, time) {
        Some((RollupFunction::FirstValue, _)) => Merge::First,
        Some((RollupFunction::LastValue, _)) => Merge::Last,
        _ => return partial(e, time),
    };
    Some((vec![unalias(e).clone()], merge))
}

impl RollupRewrite {
    /// The plan of an aggregate whose buckets don't start at the epoch's, from the rollups whose buckets fit in.
    pub(super) fn route_on_clock(&self, a: &Aggregate, options: &ConfigOptions) -> DfResult<Option<LogicalPlan>> {
        let Some(shape) = Shape::of(a)? else { return Ok(None) };
        let Some(readings) = Readings::of(&shape)? else { return Ok(None) };
        let (time, of_readings) = (&shape.time.name, readings.plan.schema());
        if !routable(&readings.table, options)
            || !shape.aggregates.iter().flat_map(Expr::column_refs).all(|c| of_readings.has_column(c))
        {
            return Ok(None);
        }
        let Some(routes) = self.routes_of(&readings.table) else { return Ok(None) };
        // `date_bin` makes nanoseconds, and the time is in microseconds.
        let DataType::Timestamp(TimeUnit::Microsecond, zone) =
            of_readings.field_with_unqualified_name(time)?.data_type()
        else {
            return Ok(None);
        };
        let nanos = cast(Expr::Column(shape.time.clone()), DataType::Timestamp(TimeUnit::Nanosecond, zone.clone()));
        let bucket = cast(ident(BUCKET), DataType::Timestamp(TimeUnit::Microsecond, zone.clone()));
        let parts = shape.aggregates.iter().map(|e| parts_of(e, time)).collect::<Option<Vec<_>>>();
        let (Some(parts), Some(groups)) = (parts, shape.groups_of_buckets(&bucket)?) else { return Ok(None) };
        let ordered = parts.iter().any(|(_, merge)| matches!(merge, Merge::First | Merge::Last));
        if ordered && !readings.by_series(&shape.groups) {
            return Ok(None);
        }
        let within = readings.from.max(routes.span.start)..readings.to.saturating_add(1).min(routes.span.end);
        let is_over = max_time_buckets(options).is_some_and(|max| readings.starts.exceed(&within, max));
        if within.is_empty() || is_over {
            return Ok(None);
        }

        let (input, keys) = readings.with_keys(time)?;
        let before_filters = Arc::new(readings.without_filters_by_bucket(&input)?);
        let by_bucket = readings.filter_of_buckets(&shape.time, &keys, &bucket)?;
        let branches = Branches { shape: &shape, parts: &parts, groups, bucket, by_bucket, ordered };
        // The rows of each rollup that has all the query needs, the widest first.
        let rows = |width: i64| {
            let bucket = date_bin().call(vec![lit(time::micros_interval(width)), nanos.clone()]);
            let groups = keys.iter().cloned().chain([bucket.alias(BUCKET)]).collect();
            self.route(&Aggregate::try_new(before_filters.clone(), groups, part_columns(&parts))?, options)
        };
        let around = |width: i64| floor(within.start, width)..within.end;
        let mut widths: Vec<i64> = routes.rollups.iter().map(|c| c.def.width).collect();
        widths.dedup();
        let is_constant = |clock: &[Expr]| clock.iter().all(|e| matches!(e, Expr::Literal(..)));
        let merged = match &readings.starts {
            Starts::Clock(narrowest, clock) if !is_constant(clock) => {
                let mut rollups = vec![];
                for width in widths {
                    rollups.extend(rows(width)?.map(|rows| (width, rows)));
                }
                if rollups.is_empty() {
                    return Ok(None);
                }
                let widths = rollups.iter().map(|&(width, _)| (width, around(width))).collect();
                let fitting = fitting_rollup(*narrowest, widths, clock.clone());
                let mut plans = vec![branches.of_readings(&input, fitting.clone().eq(lit(0i64)))?];
                for (width, rows) in &rollups {
                    plans.push(branches.of_rollup(*width, rows, Some(fitting.clone().eq(lit(*width))))?);
                }
                let plans = plans.into_iter().map(Arc::new).collect();
                LogicalPlan::Union(Union::try_new_with_loose_types(plans)?)
            }
            starts => {
                let fits = |width: &i64| match starts {
                    Starts::Clock(narrowest, clock) => {
                        constant(*narrowest, clock).is_some_and(|b| b.fit(*width, &around(*width)))
                    }
                    Starts::Every(every, origin) => every % width == 0 && origin % width == 0,
                };
                let mut fitting = widths.into_iter().filter(fits);
                let found = fitting.find_map(|width| rows(width).map(|r| r.map(|r| (width, r))).transpose());
                let Some((width, rows)) = found.transpose()? else { return Ok(None) };
                branches.of_rollup(width, &rows, None)?
            }
        };
        let groups = (0..shape.groups.len()).map(|i| ident(format!("g{i}")));
        let merged = LogicalPlanBuilder::from(merged).aggregate(groups, merges(&parts))?.build()?;
        let schema = merged.schema().clone();
        let columns = schema.columns().into_iter().map(Expr::Column);
        let exprs = as_schema(columns, &schema, &a.schema)?;
        let plan = Projection::try_new_with_schema(exprs, Arc::new(merged), a.schema.clone())?;
        Ok(Some(LogicalPlan::Projection(plan)))
    }
}

/// The plans whose rows, the parts of the query's aggregates by its groups, are merged to its answer.
struct Branches<'a> {
    shape: &'a Shape<'a>,
    parts: &'a [(Vec<Expr>, Merge)],
    /// The query's groups, for rows of a rollup.
    groups: Vec<Expr>,
    /// The start of a row's bucket, in microseconds.
    bucket: Expr,
    /// The filter of the readings by their bucket, for rows of a rollup.
    by_bucket: Option<Expr>,
    /// Whether rows need [`UNTIL`].
    ordered: bool,
}

impl Branches<'_> {
    /// From the `rows` of a rollup of `width`, those that `filter` keeps once they are joined.
    fn of_rollup(&self, width: i64, rows: &LogicalPlan, filter: Option<Expr>) -> DfResult<LogicalPlan> {
        let rows = match &self.by_bucket {
            Some(filter) => &LogicalPlanBuilder::from(rows.clone()).filter(filter.clone())?.build()?,
            None => rows,
        };
        let rows = with_rows(self.shape.input, &self.shape.time, rows, Some(&self.bucket))?;
        let groups = self.groups.iter().map(|g| unalias(g).clone());
        self.project(rows, filter, groups, cast(self.bucket.clone(), DataType::Int64) + lit(width))
    }

    /// From the readings themselves, for the sites that no rollup fits. Often there are none, and nothing is read: the
    /// optimizer mustn't take the readings for the smaller side of a join, and read them first.
    fn of_readings(&self, readings: &LogicalPlan, filter: Expr) -> DfResult<LogicalPlan> {
        let readings = with_scans(mark_routed(readings.clone())?, TimelakeProvider::of_hidden_size)?;
        let rows = with_rows(self.shape.input, &self.shape.time, &readings, None)?;
        let groups = self.shape.groups.iter().enumerate().map(|(i, g)| unalias(g).clone().alias(format!("g{i}")));
        let last = agg::max(Expr::Column(self.shape.time.clone())).alias(BUCKET);
        let parts = part_columns(self.parts).into_iter().chain([last]);
        let rows = LogicalPlanBuilder::from(rows).filter(filter)?.aggregate(groups, parts)?.build()?;
        let groups = (0..self.groups.len()).map(|i| ident(format!("g{i}")));
        self.project(rows, None, groups, cast(ident(BUCKET), DataType::Int64) + lit(1i64))
    }

    fn project(
        &self,
        rows: LogicalPlan,
        filter: Option<Expr>,
        groups: impl Iterator<Item = Expr>,
        until: Expr,
    ) -> DfResult<LogicalPlan> {
        let mut rows = LogicalPlanBuilder::from(rows);
        if let Some(filter) = filter {
            rows = rows.filter(filter)?;
        }
        let groups = groups.enumerate().map(|(i, g)| g.alias(format!("g{i}")));
        let parts =
            self.parts.iter().flat_map(|(parts, _)| parts).enumerate().map(|(i, _)| ident(format!("__part{i}")));
        rows.project(groups.chain(parts).chain(self.ordered.then(|| until.alias(UNTIL))))?.build()
    }
}
