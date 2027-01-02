//! Rollups in DataFusion terms (spec 27): a rollup's definition read from a planned `SELECT`,
//! the query that computes its buckets, and the expressions routing matches against it.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::max;
use arrow::datatypes::{DataType, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, Result as DfResult, ScalarValue};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::functions_aggregate::expr_fn as agg;
use datafusion::logical_expr::expr::{AggregateFunction, Sort};
use datafusion::logical_expr::{Aggregate as AggregateNode, Expr, LogicalPlan};
use datafusion::prelude::{DataFrame, SessionContext, ident, lit};
use futures::StreamExt;

use super::among::among;
use super::dedup::overlapping_groups;
use super::distribution;
use super::outside::outside;
use super::provider::{Kind, TimelakeProvider, scan_under};
use super::session::Session;
use super::signal::{Method, Output, udaf};
use super::time;
use crate::error::{Error, Result};
use crate::footer;
use crate::ranges::{FAR, Ranges, complement};
use crate::rollup::{Aggregate, Definition, Part, RollupFunction};
use crate::table::{LiveEntry, Table};
use timelake_format::rollup::{FunctionFamily, GapFunction, Weight};
use timelake_format::rows::align_batch;

/// How many values of a key column a refresh looks for in the bounds of files and row groups, at most.
const MAX_VALUES: usize = 1000;

/// The width of `date_bin(width, <time>)` (`time_bucket` is its alias) in microseconds: a fixed
/// width and the default origin. `None` for any other expression.
pub(crate) fn bucket_width(e: &Expr, time: &str) -> Option<i64> {
    bucket(e, time).filter(|&(_, origin)| origin == 0).map(|(width, _)| width)
}

/// The width (µs) and the origin (ns) of `date_bin(width, <time>[, origin])`, if both are fixed.
pub(crate) fn bucket(e: &Expr, time: &str) -> Option<(i64, i128)> {
    let Expr::ScalarFunction(f) = unalias(e) else { return None };
    if f.func.name() != "date_bin" {
        return None;
    }
    let (stride, column, origin) = match f.args.as_slice() {
        [stride, column] => (stride, column, 0),
        [stride, column, Expr::Literal(origin, _)] => (stride, column, time::timestamp_nanos(origin)?),
        _ => return None,
    };
    if !is_time(column, time) {
        return None;
    }
    let Expr::Literal(stride, _) = stride else { return None };
    // Microsecond times have no buckets of fractions of a microsecond.
    if matches!(stride, ScalarValue::IntervalMonthDayNano(Some(v)) if v.nanoseconds % 1000 != 0) {
        return None;
    }
    let width = time::interval_micros(stride)?;
    (width > 0).then_some((width, origin))
}

/// `e` without the aliases around it.
pub(crate) fn unalias(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unalias(&a.expr),
        other => other,
    }
}

/// The time column, or the time column cast to a timestamp at least as fine (no truncation), as
/// DataFusion does for `date_bin` and comparisons with `now()`.
pub(crate) fn is_time(e: &Expr, time: &str) -> bool {
    match e {
        Expr::Column(c) => c.name == time,
        Expr::Cast(c) => {
            matches!(c.field.data_type(), DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _))
                && is_time(&c.expr, time)
        }
        _ => false,
    }
}

/// The column in `e`, itself or as a double, which the functions that take doubles make of any number.
fn double_of(e: &Expr) -> Option<String> {
    match unalias(e) {
        Expr::Column(c) => Some(c.name.clone()),
        Expr::Cast(c) if *c.field.data_type() == DataType::Float64 => match c.expr.as_ref() {
            Expr::Column(c) => Some(c.name.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// `a` with each cast in its functions again, if its input is a projection of nothing but columns and casts of columns:
/// DataFusion makes one if several functions take the same column as a double.
pub(crate) fn casts_in_place(a: &AggregateNode) -> DfResult<Option<AggregateNode>> {
    let LogicalPlan::Projection(p) = a.input.as_ref() else { return Ok(None) };
    let mut casts = HashMap::new();
    for e in &p.expr {
        match (e, unalias(e)) {
            (Expr::Column(_), _) => {}
            (Expr::Alias(alias), cast @ Expr::Cast(c)) if matches!(c.expr.as_ref(), Expr::Column(_)) => {
                casts.insert(Column::new(alias.relation.clone(), &alias.name), cast);
            }
            _ => return Ok(None),
        }
    }
    if casts.is_empty() {
        return Ok(None);
    }
    let in_place = |e: &Expr| {
        let e = e.clone().transform(|e| {
            Ok(match &e {
                Expr::Column(c) => {
                    casts.get(c).map_or(Transformed::no(e.clone()), |&cast| Transformed::yes(cast.clone()))
                }
                _ => Transformed::no(e),
            })
        });
        e.map(|e| e.data)
    };
    let all = |of: &[Expr]| of.iter().map(in_place).collect::<DfResult<Vec<_>>>();
    let (groups, functions) = (all(&a.group_expr)?, all(&a.aggr_expr)?);
    AggregateNode::try_new_with_schema(Arc::clone(&p.input), groups, functions, Arc::clone(&a.schema)).map(Some)
}

/// The function and column of an aggregate a rollup can store (`None` column for `count(*)`).
pub(crate) fn aggregate_of(e: &Expr, time: &str) -> Option<(RollupFunction, Option<String>)> {
    let Expr::AggregateFunction(AggregateFunction { func, params }) = unalias(e) else { return None };
    if params.distinct || params.filter.is_some() || params.null_treatment.is_some() {
        return None;
    }
    let name = func.name();
    // The gap aggregates take `(time, threshold)`: the threshold is part of what is stored.
    if let Some(output) = GapFunction::of(name) {
        return match params.args.as_slice() {
            [Expr::Column(t), Expr::Literal(threshold, _)] if t.name == time && params.order_by.is_empty() => {
                let threshold = super::gaps::threshold_of_literal(threshold)?;
                Some((RollupFunction::Gap(output, threshold), None))
            }
            _ => None,
        };
    }
    // m4 and the signal aggregates take `(time, value)`: they're of `value`.
    let signal = Output::of(name);
    let readings = match (name, signal) {
        ("m4", _) => Some(RollupFunction::M4),
        ("time_weighted_distribution", _) => Some(RollupFunction::Distribution(Weight::Time)),
        (_, Some(output)) => Some(RollupFunction::signal(output, Method::ForwardFill)),
        _ => None,
    };
    let (function, column) = match (params.args.as_slice(), readings) {
        ([value], None) if name == Weight::Rows.function() => {
            (RollupFunction::Distribution(Weight::Rows), Some(double_of(value)?))
        }
        ([Expr::Column(c)], None) => (name.parse().ok()?, Some(c.name.clone())),
        ([Expr::Column(t), value], Some(f)) if t.name == time => (f, Some(double_of(value)?)),
        // A signal aggregate's method is part of what is stored: `integral(time, value, 'linear')`.
        ([Expr::Column(t), value, Expr::Literal(ScalarValue::Utf8(Some(m)), _)], _) if t.name == time => {
            let output = signal.filter(|o| o.takes_method())?;
            (RollupFunction::signal(output, m.parse().ok()?), Some(double_of(value)?))
        }
        ([Expr::Literal(ScalarValue::Int64(Some(1)), _)], None) if name == "count" => (RollupFunction::Count, None),
        _ => return None,
    };
    let by_time =
        matches!(params.order_by.as_slice(), [Sort { expr: Expr::Column(c), asc: true, .. }] if c.name == time);
    let fits = match function {
        RollupFunction::FirstValue | RollupFunction::LastValue => by_time && column.is_some(),
        _ => params.order_by.is_empty(),
    };
    fits.then_some((function, column))
}

/// The expression computing `a` over the raw table.
fn aggregate_expr(a: &Aggregate, time: &str) -> Result<Expr> {
    let column =
        || a.column.as_deref().map(ident).ok_or_else(|| Error::invalid(format!("{} needs a column", a.function)));
    let by_time = || vec![ident(time).sort(true, false)];
    Ok(match a.function {
        RollupFunction::Count => agg::count(a.column.as_deref().map_or_else(|| lit(1i64), ident)),
        RollupFunction::Sum => agg::sum(column()?),
        RollupFunction::Min => agg::min(column()?),
        RollupFunction::Max => agg::max(column()?),
        RollupFunction::Avg => agg::avg(column()?),
        RollupFunction::FirstValue => agg::first_value(column()?, by_time()),
        RollupFunction::LastValue => agg::last_value(column()?, by_time()),
        RollupFunction::M4 => super::m4::m4_udaf().call(vec![ident(time), column()?]),
        RollupFunction::Distribution(Weight::Rows) => distribution::udaf(Weight::Rows).call(vec![column()?]),
        RollupFunction::Distribution(Weight::Time) => {
            distribution::udaf(Weight::Time).call(vec![ident(time), column()?])
        }
        // The state: a bucket's runs, which wider buckets merge.
        RollupFunction::Signal(_, Method::Linear) => {
            udaf(Output::State).call(vec![ident(time), column()?, lit("linear")])
        }
        RollupFunction::Signal(_, Method::ForwardFill) => udaf(Output::State).call(vec![ident(time), column()?]),
        RollupFunction::Gap(_, threshold) => {
            super::gaps::udaf(GapFunction::State).call(vec![ident(time), super::gaps::threshold_literal(threshold)])
        }
    })
}

/// A refresh under a memory limit has at most one partition per this much of it. Each keeps buckets, and buffers that
/// can't go to the disk: with a quarter of this, a refresh of a day of 60,000 series took up to 40% longer on 32 cores, and
/// with more, no less (decision 67).
const PARTITION_MEMORY: usize = 64 << 20;

/// A session for computing `rollup` from this version of `raw`: reads with dedup on, whatever the table says, so
/// each reading counts once, and routes to the raw table's other rollups, so a rollup is computed
/// from a finer one where that one is up to date (hours from minutes) instead of from every row.
/// A rollup may have any number of buckets.
///
/// Its queries take at most `memory` bytes, and write to the disk what doesn't fit.
pub(crate) async fn refresh_session(raw: &Table, rollup: &crate::TableName, memory: Option<u64>) -> Result<Session> {
    let mut config = Session::config();
    config.options_mut().set("timelake.read_dedup", "true")?;
    config.options_mut().set("timelake.max_time_buckets", "0")?;
    config.options_mut().set("timelake.memory_limit", &memory.unwrap_or(0).to_string())?;
    let session = Session::with_config(raw.lake().clone(), config).with_partitions_of(PARTITION_MEMORY);
    let options = session.context().state().config().options().clone();
    super::route::prepare_refresh(raw, rollup, &options, &session.routes).await;
    Ok(session)
}

/// A rollup of `raw` that a refresh of `def` in `times` reads instead of it, by the routes of its `session`, and in
/// which times it does. In the others it reads `raw`.
pub(crate) fn read_instead(
    session: &Session,
    raw: &Table,
    def: &Definition,
    times: &Range<i64>,
) -> Result<Option<(Table, Ranges)>> {
    let plan = rollup_frame(session.context(), raw, def, &Part::whole(Some(times.clone())))?.into_optimized_plan()?;
    let mut read = None;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            let table = TimelakeProvider::of_scan(scan).map(TimelakeProvider::table);
            read = read.take().or_else(|| table.filter(|table| table.name() != raw.name()).cloned());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(read.and_then(|rollup| {
        let times = super::route::right_of(&session.routes, raw.name(), rollup.name(), def.width)?;
        Some((rollup, times))
    }))
}

/// The buckets of rollup `def` computed from `raw`, for the rows in `ranges` (all rows for `None`):
/// the bucket, the keys, then the aggregates.
pub(crate) fn rollup_frame(ctx: &SessionContext, raw: &Table, def: &Definition, part: &Part) -> Result<DataFrame> {
    let time = raw
        .contract()
        .time_column
        .clone()
        .ok_or_else(|| Error::invalid(format!("{} has no time column", raw.name())))?;
    let DataType::Timestamp(TimeUnit::Microsecond, tz) = raw.schema().field_with_name(&time)?.data_type().clone()
    else {
        return Err(Error::invalid(format!("{}.{time} must be a microsecond timestamp", raw.name())));
    };
    let mut df = ctx.read_table(Arc::new(TimelakeProvider::data(raw.clone())))?;
    if let Some(filter) = in_part(part, &time, tz.as_ref())? {
        df = df.filter(filter)?;
    }
    let bucket = datafusion::functions::datetime::date_bin()
        .call(vec![lit(time::micros_interval(def.width)), ident(&time)])
        .alias(&def.bucket);
    let group = std::iter::once(bucket).chain(def.keys.iter().map(ident)).collect();
    let aggregates =
        def.aggregates.iter().map(|a| Ok(aggregate_expr(a, &time)?.alias(&a.name))).collect::<Result<Vec<_>>>()?;
    Ok(df.aggregate(group, aggregates)?)
}

/// What tells the rows of `part` apart, in a table with the time in column `time`. `None` if it is all of them.
fn in_part(part: &Part, time: &str, tz: Option<&Arc<str>>) -> Result<Option<Expr>> {
    let mut filter = part.range.as_ref().map(|range| is_in(range, time, tz.cloned()));
    let mut and = |more: Expr| filter = Some(filter.take().map_or(more.clone(), |filter| filter.and(more)));
    if let Some(changes) = &part.among {
        // Only these can skip files, row groups, and pages.
        for (key, values) in changes.few_values(MAX_VALUES)? {
            and(ident(key).in_list(values.into_iter().map(|v| Expr::Literal(v, None)).collect(), false));
        }
        and(among(changes, time));
    }
    if let Some(keys) = &part.keys {
        let from = keys.from.iter().map(|from| is_beside(&keys.names, from, false));
        for side in from.chain(keys.until.iter().map(|until| is_beside(&keys.names, until, true))) {
            and(side);
        }
    }
    Ok(filter)
}

/// Whether the columns `names` come `before` the `values`, which have no null, or not. A null comes after all values. Written
/// so that the bounds of a file's columns can answer it.
fn is_beside(names: &[String], values: &[ScalarValue], before: bool) -> Expr {
    let mut out: Option<Expr> = None;
    for (i, (name, value)) in names.iter().zip(values).enumerate().rev() {
        let value = || Expr::Literal(value.clone(), None);
        let is_last = i + 1 == names.len();
        let here = match (before, is_last) {
            (true, _) => ident(name).lt(value()),
            (false, true) => ident(name).gt_eq(value()).or(ident(name).is_null()),
            (false, false) => ident(name).gt(value()).or(ident(name).is_null()),
        };
        out = Some(match out {
            Some(next) => here.or(ident(name).eq(value()).and(next)),
            None => here,
        });
    }
    out.unwrap_or_else(|| lit(!before))
}

/// The `columns` of the rows of `rollup` that a refresh compares with those it computes for `part`.
pub(crate) async fn stored_rows(rollup: &Table, part: &Part, columns: &[&str]) -> Result<Vec<RecordBatch>> {
    let (time, tz) = time_of(rollup)?;
    let mut rows = data(rollup, true)?;
    if let Some(filter) = in_part(part, &time, tz.as_ref())? {
        rows = rows.filter(filter)?;
    }
    let columns: Vec<_> = columns.iter().map(|c| ident(*c)).collect();
    Ok(rows.select(columns)?.collect().await?)
}

/// The columns `keys`, the time, and the columns `values` of the rows in the data files of `table` that have a time,
/// copies too.
pub(crate) async fn keys_times_and(table: &Table, keys: &[&str], values: &[&str]) -> Result<SendableRecordBatchStream> {
    let (time, _) = time_of(table)?;
    let columns = keys.iter().copied().chain([time.as_str()]).chain(values.iter().copied());
    let columns: Vec<_> = columns.enumerate().map(|(i, c)| ident(c).alias(format!("c{i}"))).collect();
    let rows = data(table, false)?.filter(ident(&time).is_not_null())?;
    Ok(rows.select(columns)?.execute_stream().await?)
}

/// How many rows of `table` are older than `until` (µs since the epoch).
pub(crate) async fn rows_older_than(table: &Table, until: i64) -> Result<u64> {
    let mut rows = 0;
    let mut times = times(table, |time, tz| time.lt(time::timestamp_literal(until, tz))).await?;
    while let Some(batch) = times.next().await {
        rows += u64::try_from(batch?.num_rows()).unwrap_or(u64::MAX);
    }
    Ok(rows)
}

/// The newest time of `table` that is in the sorted `ranges`.
pub(crate) async fn last_time_in(table: &Table, ranges: Ranges) -> Result<Option<i64>> {
    if ranges.is_empty() {
        return Ok(None);
    }
    let mut newest = None;
    let mut times = times(table, |time, tz| inside(time, tz, &ranges)).await?;
    while let Some(batch) = times.next().await {
        let batch = batch?;
        newest = newest.max(max(batch.column(0).as_primitive::<TimestampMicrosecondType>()));
    }
    Ok(newest)
}

/// Whether `table`, one that Timelake writes, has a row in the sorted `ranges`. Most often the time bounds of its
/// files, which are times of rows, are enough to tell. Otherwise it reads up to the first such row.
pub(crate) async fn has_time_in(table: &Table, ranges: Ranges) -> Result<bool> {
    if ranges.is_empty() {
        return Ok(false);
    }
    if let Some(id) = table.time_field_id() {
        let inside = |t: Option<i64>| t.is_some_and(|t| ranges.iter().any(|r| r.contains(&t)));
        if table.files().await?.iter().map(|f| f.time_bounds(id)).any(|(lo, hi)| inside(lo) || inside(hi)) {
            return Ok(true);
        }
    }
    let mut times = times(table, |time, tz| inside(time, tz, &ranges)).await?;
    while let Some(batch) = times.next().await {
        if batch?.num_rows() > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// How many rows each bucket of `rollup` that begins before `until` was computed from, by its start: what the highest
/// of its columns `counts` say, and one for a row without any. After that, the sum of each of these columns.
pub(crate) async fn counted(rollup: &Table, counts: &[&str], until: i64) -> Result<BTreeMap<i64, Vec<u64>>> {
    let (bucket, tz) = time_of(rollup)?;
    let columns: Vec<_> = std::iter::once(bucket.as_str()).chain(counts.iter().copied()).collect();
    let rows = data(rollup, true)?.filter(ident(&bucket).lt(time::timestamp_literal(until, tz)))?;
    let mut rows = rows.select_columns(&columns)?.execute_stream().await?;
    let mut counted = BTreeMap::new();
    while let Some(batch) = rows.next().await {
        let batch = batch?;
        let times = batch.column(0).as_primitive::<TimestampMicrosecondType>().values();
        let counts: Vec<_> = batch.columns().iter().skip(1).map(AsArray::as_primitive::<Int64Type>).collect();
        for (row, time) in times.iter().enumerate() {
            let counts: Vec<_> = counts.iter().map(|c| u64::try_from(c.value(row)).unwrap_or(0)).collect();
            let most = counts.iter().copied().max().unwrap_or(0).max(1);
            let bucket = counted.entry(*time).or_insert_with(|| vec![0; counts.len() + 1]);
            for (sum, count) in bucket.iter_mut().zip(std::iter::once(most).chain(counts)) {
                *sum += count;
            }
        }
    }
    Ok(counted)
}

/// How many readings `table` has: rows, but copies of a reading count once. With a `column` that isn't the time, those
/// that have a value there. With `within`, those with a time in it.
pub(crate) async fn readings_in(table: &Table, column: Option<&str>, within: Option<&Range<i64>>) -> Result<u64> {
    let (time, tz) = time_of(table)?;
    let mut rows = data(table, true)?;
    if let Some(range) = within {
        rows = rows.filter(is_in(range, &time, tz))?;
    }
    let columns: Vec<_> = std::iter::once(time.as_str()).chain(column).collect();
    let (mut rows, mut readings) = (rows.select_columns(&columns)?.execute_stream().await?, 0);
    while let Some(batch) = rows.next().await {
        let batch = batch?;
        let nulls = if column.is_some() { batch.column(1).null_count() } else { 0 };
        readings += u64::try_from(batch.num_rows() - nulls).unwrap_or(u64::MAX);
    }
    Ok(readings)
}

/// How many readings `files`, data files of `table`, have for sure. Of files that can hold copies of the same readings,
/// that is as many as the largest has. A file that can hold copies in itself, as its footer shows, has one for sure.
/// With the field id of a `column`, those that have a value there: none for sure of files with copies, since the newest
/// of them can be without one. With `within`, those with a time in it: none for sure of a file that has others, too.
pub(crate) async fn sure_readings(
    table: &Table,
    files: &[LiveEntry],
    column: Option<i32>,
    within: Option<&Range<i64>>,
) -> Result<u64> {
    let (contract, time) = (table.contract(), table.time_field_id());
    let is_whole = |f: &LiveEntry| within.is_none_or(|range| f.is_within(time, range) == Some(true));
    let rows = files.iter().map(|f| f.values(column).filter(|_| is_whole(f)).unwrap_or(0));
    let mut rows: Vec<u64> = rows.collect();
    if !contract.dedup {
        return Ok(rows.iter().sum());
    }
    let footers = files.iter().map(|f| async move {
        let named = contract.names_key_order(f.data_file.sort_order_id());
        if named { footer::read(table, f, None).await.map(Some) } else { Ok(None) }
    });
    let footers = futures::future::try_join_all(footers).await?;
    for ((rows, f), footer) in rows.iter_mut().zip(files).zip(footers) {
        let order = f.data_file.sort_order_id();
        if !footer.is_some_and(|footer| contract.in_key_order_once(order, footer.metadata())) {
            *rows = (*rows).min(u64::from(column.is_none()));
        }
    }
    for group in overlapping_groups(table, files)? {
        let most = group.iter().map(|&i| rows[i]).max().unwrap_or(0);
        for &i in &group {
            rows[i] = 0;
        }
        rows[group[0]] = if group.len() > 1 && column.is_some() { 0 } else { most };
    }
    Ok(rows.iter().sum())
}

/// Whether `time` is in one of the sorted `ranges`.
fn inside(time: Expr, tz: Option<Arc<str>>, ranges: &[Range<i64>]) -> Expr {
    let (first, end) = (ranges.first().map_or(FAR, |r| r.start), ranges.last().map_or(FAR, |r| r.end));
    let from = time.clone().gt_eq(time::timestamp_literal(first, tz.clone()));
    let until = time.clone().lt(time::timestamp_literal(end, tz));
    from.and(until).and(outside(time, complement(ranges, -FAR, FAR)))
}

/// The times of the rows of `table` that `filter` keeps: in no order, and not deduplicated. Read here, since an
/// aggregate could be answered from a rollup.
async fn times(
    table: &Table,
    filter: impl FnOnce(Expr, Option<Arc<str>>) -> Expr,
) -> Result<SendableRecordBatchStream> {
    let (time, tz) = time_of(table)?;
    let rows = data(table, false)?;
    Ok(rows.select_columns(&[&time])?.filter(filter(ident(&time), tz))?.execute_stream().await?)
}

/// The rows of `table` with a time in `range`, the newest copy of each.
pub(crate) async fn rows_in(table: &Table, range: Range<i64>) -> Result<SendableRecordBatchStream> {
    let (time, tz) = time_of(table)?;
    Ok(data(table, true)?.filter(is_in(&range, &time, tz))?.execute_stream().await?)
}

/// Whether the column `time`, with time zone `tz`, is in `range`.
fn is_in(range: &Range<i64>, time: &str, tz: Option<Arc<str>>) -> Expr {
    let from = ident(time).gt_eq(time::timestamp_literal(range.start, tz.clone()));
    from.and(ident(time).lt(time::timestamp_literal(range.end, tz)))
}

/// All rows in the data files of `table`.
pub(crate) async fn all_rows(table: &Table) -> Result<Vec<RecordBatch>> {
    let schema = table.schema();
    let rows = data(table, false)?.collect().await?;
    rows.iter().map(|rows| Ok(align_batch(rows, &schema)?)).collect()
}

/// The rows in the data files of `table`: every copy of each, or with `dedup` the newest.
fn data(table: &Table, dedup: bool) -> Result<DataFrame> {
    let mut config = Session::config();
    config.options_mut().set("timelake.read_dedup", &dedup.to_string())?;
    let session = Session::with_config(table.lake().clone(), config);
    Ok(session.context().read_table(Arc::new(TimelakeProvider::data(table.clone())))?)
}

/// The time column of `table`, and its time zone.
fn time_of(table: &Table) -> Result<(String, Option<Arc<str>>)> {
    let no_time = || Error::invalid(format!("{} has no time column", table.name()));
    let time = table.contract().time_column.clone().ok_or_else(no_time)?;
    let DataType::Timestamp(_, tz) = table.schema().field_with_name(&time)?.data_type().clone() else {
        return Err(no_time());
    };
    Ok((time, tz))
}

/// Output columns of a rollup query: (name, aggregate output index, whether the query named it).
type Outputs = Vec<(String, usize, bool)>;

/// The raw table and the rollup a planned `SELECT … FROM <raw> GROUP BY time_bucket(…), keys…`
/// defines (`name` is the rollup's), with its output columns in the query's order.
pub(crate) fn definition_of(plan: &LogicalPlan, name: &crate::TableName) -> Result<(Table, Definition, Vec<String>)> {
    let fail = |msg: String| Error::invalid(format!("rollup {name}: {msg}"));
    let (outputs, node) = outputs_of(plan).map_err(fail)?;
    let in_place = casts_in_place(node)?;
    let node = in_place.as_ref().unwrap_or(node);
    let raw = raw_table_of(node).map_err(fail)?;
    let Some(time) = raw.contract().time_column.clone() else { return Err(fail(SHAPE.into())) };
    let (width, keys) = grouping_of(node, &raw, &time).map_err(fail)?;
    let selected = Selected::of(outputs, node, &keys, &time).map_err(fail)?;
    let Some(bucket) = selected.bucket else { return Err(fail("select the time_bucket".into())) };
    if selected.keys.len() != keys.iter().flatten().count() {
        return Err(fail("select every grouping column".into()));
    }
    if selected.aggregates.is_empty() {
        return Err(fail("select at least one aggregate".into()));
    }
    let (keys, aggregates) = (selected.keys, selected.aggregates);
    let def = Definition { source: raw.name().clone(), width, bucket, keys, aggregates };
    Ok((raw, def, selected.order))
}

/// What a rollup query groups by: the bucket width, and for each grouping expression the
/// series-key column it is (`None` for the bucket).
fn grouping_of(
    node: &AggregateNode,
    raw: &Table,
    time: &str,
) -> std::result::Result<(i64, Vec<Option<String>>), String> {
    let series_key = &raw.contract().series_key;
    let mut width = None;
    let mut keys: Vec<Option<String>> = vec![None; node.group_expr.len()];
    for (i, g) in node.group_expr.iter().enumerate() {
        if let Some(w) = bucket_width(g, time) {
            if width.replace(w).is_some() {
                return Err("group by one time_bucket".into());
            }
        } else if let Expr::Column(c) = unalias(g)
            && series_key.contains(&c.name)
        {
            keys[i] = Some(c.name.clone());
        } else {
            let series_key = series_key.join(", ");
            return Err(format!(
                "group by time_bucket(<fixed width>, {time}) and series-key columns ({series_key}), not {g}"
            ));
        }
    }
    let Some(width) = width else { return Err(format!("group by time_bucket(<width>, {time})")) };
    if width % time::SECOND_MICROS != 0 {
        return Err("the bucket width must be whole seconds".into());
    }
    Ok((width, keys))
}

/// The columns a rollup query selects: the bucket's name, the keys, the aggregates, and all of
/// them in the query's order.
struct Selected {
    bucket: Option<String>,
    keys: Vec<String>,
    aggregates: Vec<Aggregate>,
    order: Vec<String>,
}

impl Selected {
    /// The columns of `outputs`, over `node` grouping by `keys` (as [`grouping_of`] gives them).
    fn of(
        outputs: Outputs,
        node: &AggregateNode,
        keys: &[Option<String>],
        time: &str,
    ) -> std::result::Result<Self, String> {
        let mut selected = Self { bucket: None, keys: vec![], aggregates: vec![], order: vec![] };
        for (output, index, named) in outputs {
            let column = match keys.get(index) {
                Some(Some(key)) if *key == output || !named => {
                    selected.keys.push(key.clone());
                    key.clone()
                }
                Some(Some(key)) => return Err(format!("keep the name of key column {key}")),
                Some(None) => {
                    let b = if named { output } else { "bucket".to_string() };
                    selected.bucket = Some(b.clone());
                    b
                }
                None => {
                    let a = stored_aggregate(&node.aggr_expr[index - keys.len()], output, named, time)?;
                    let name = a.name.clone();
                    selected.aggregates.push(a);
                    name
                }
            };
            selected.order.push(column);
        }
        Ok(selected)
    }
}

/// The aggregate a rollup stores for `e`, in column `output` if the query `named` it.
fn stored_aggregate(e: &Expr, output: String, named: bool, time: &str) -> std::result::Result<Aggregate, String> {
    let Some((function, column)) = aggregate_of(e, time) else {
        return Err(format!(
            "{e} isn't an aggregate a rollup stores: count, sum, min, max, avg, first_value / last_value ORDER BY \
             {time}, m4, distribution, time_weighted_distribution, a signal aggregate or a gap aggregate, each of a \
             column"
        ));
    };
    // `integral:linear` of `value` is `integral_linear_value`; `gap_count:300s` is `gap_count_300s`.
    let stem = function.to_string().replace(':', "_");
    let default = column.as_ref().map_or_else(|| stem.clone(), |c| format!("{stem}_{c}"));
    Ok(Aggregate { name: if named { output } else { default }, function, column })
}

const SHAPE: &str = "the query must be SELECT … FROM <time-series table> GROUP BY time_bucket(…), <series-key columns>";

/// The aggregate of a rollup query and its outputs: a projection over it, or itself.
fn outputs_of(plan: &LogicalPlan) -> std::result::Result<(Outputs, &AggregateNode), String> {
    match plan {
        LogicalPlan::Projection(p) => {
            let LogicalPlan::Aggregate(a) = p.input.as_ref() else { return Err(SHAPE.into()) };
            let mut outputs = vec![];
            for e in &p.expr {
                // DataFusion names what the query didn't (`count(*)`, `min(t.value)`): those get
                // plain names here.
                let (output, inner) = match e {
                    Expr::Alias(alias) => (alias.name.clone(), unalias(e)),
                    Expr::Column(c) => (c.name.clone(), e),
                    other => (other.schema_name().to_string(), other),
                };
                let named = !output.contains('(');
                let Expr::Column(c) = inner else {
                    return Err("select only the grouping columns and aggregates".into());
                };
                let index = a.schema.index_of_column(c).map_err(|e| e.to_string())?;
                outputs.push((output, index, named));
            }
            Ok((outputs, a))
        }
        LogicalPlan::Aggregate(a) => {
            let outputs = a.schema.fields().iter().enumerate();
            Ok((outputs.map(|(i, f)| (f.name().clone(), i, !f.name().contains('('))).collect(), a))
        }
        _ => Err(SHAPE.into()),
    }
}

/// The Timelake table a rollup query's aggregate reads, whole (no filters).
fn raw_table_of(node: &AggregateNode) -> std::result::Result<Table, String> {
    let mut filtered = false;
    let scan = scan_under(&node.input, |n| {
        filtered |= matches!(n, LogicalPlan::Filter(_));
        None
    });
    let Some(scan) = scan else {
        return Err(if filtered { "WHERE isn't supported in a rollup" } else { SHAPE }.into());
    };
    match TimelakeProvider::of_scan(scan) {
        Some(p) if p.kind() == Kind::Data && scan.filters.is_empty() && scan.fetch.is_none() => Ok(p.table().clone()),
        _ => Err(SHAPE.into()),
    }
}
