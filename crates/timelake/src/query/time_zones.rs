//! `AT TIME ZONE` in filters, and comparisons of times with and without a time zone (spec 23).
//!
//! `time AT TIME ZONE 'Europe/Berlin'` is the local time there, and a filter on it picks a range of `time`. [`InZone`] is
//! DataFusion's function for it, and says which range, so that files are skipped and rollups answer.
//!
//! A time without a zone is UTC in Timelake, as in the docs. DataFusion reads it in the zone of the time that it is compared
//! with, so `'2026-07-01'` was midnight in Berlin if the other side was a time in Berlin. [`UtcWithoutZone`] runs before
//! types are matched and says that it is UTC.

use std::sync::Arc;

use arrow::array::timezone::Tz;
use arrow::datatypes::{DataType, FieldRef, TimeUnit};
use chrono::{DateTime, MappedLocalTime, NaiveDateTime, Offset, TimeZone};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::functions::datetime::timezone::TimezoneFunc;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult};
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, cast, lit,
};
use datafusion::optimizer::AnalyzerRule;

use super::decimal_literals::is_comparison;

const UTC: &str = "UTC";

/// Plans `AT TIME ZONE` with [`InZone`].
#[derive(Debug)]
pub(super) struct AtTimeZone;

impl ExprPlanner for AtTimeZone {
    fn plan_at_time_zone(&self, args: Vec<Expr>) -> DfResult<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Planned(Expr::ScalarFunction(ScalarFunction::new_udf(in_zone().into(), args))))
    }
}

/// `timezone(zone, time)`, which is `time AT TIME ZONE zone`.
pub(super) fn in_zone() -> ScalarUDF {
    ScalarUDF::new_from_impl(InZone(TimezoneFunc::new()))
}

/// DataFusion's `timezone`, which also says what range of times a local time stands for.
#[derive(Debug, PartialEq, Eq, Hash)]
struct InZone(TimezoneFunc);

impl ScalarUDFImpl for InZone {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_name(&self, args: &[Expr]) -> DfResult<String> {
        self.0.schema_name(args)
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        self.0.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> DfResult<FieldRef> {
        self.0.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        self.0.invoke_with_args(args)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.0.documentation()
    }

    /// The times for which this is `literal`. None, if the clock was set back and the local time came twice: the times
    /// before and after `literal` are no ranges then.
    fn preimage(&self, args: &[Expr], literal: &Expr, info: &SimplifyContext) -> DfResult<PreimageResult> {
        Ok(match range_of(args, literal, info)? {
            Some((expr, [first, end])) => {
                PreimageResult::Range { expr, interval: Box::new(Interval::try_new(first, end)?) }
            }
            None => PreimageResult::None,
        })
    }
}

/// The time in `args` of [`InZone`], and for which values of it, from the first up to the second, the result is `literal`.
fn range_of(args: &[Expr], literal: &Expr, info: &SimplifyContext) -> DfResult<Option<(Expr, [ScalarValue; 2])>> {
    let ([Expr::Literal(zone, _), time], Expr::Literal(value, _)) = (args, literal) else { return Ok(None) };
    let (DataType::Timestamp(unit, zone_of_time), Some((value, unit_of_value, _))) =
        (info.get_data_type(time)?, value.try_as_timestamp())
    else {
        return Ok(None);
    };
    let Some(zone) = zone.try_as_str().flatten() else { return Ok(None) };
    let Ok(tz) = zone.parse::<Tz>() else { return Ok(None) };
    let range = match zone_of_time {
        _ if unit != unit_of_value => None,
        Some(_) => at_local_time(value, tz, unit),
        // A local time in a zone without summer time.
        None if is_utc(zone) || zone.starts_with(['+', '-']) => {
            local(value, tz, unit).and_then(|local| Some((local, local.checked_add(1)?)))
        }
        None => None,
    };
    let Some((first, end)) = range else { return Ok(None) };
    let bounds = [first, end].map(|value| timestamp(value, unit, zone_of_time.clone()));
    // `plain AT TIME ZONE 'UTC' AT TIME ZONE 'Europe/Berlin'`: both at once, or the optimizer gives `plain AT TIME ZONE 'UTC'`
    // a name of its own, and the filter is no longer one of a column.
    if let Expr::ScalarFunction(ScalarFunction { func, args }) = time
        && func.inner().is::<InZone>()
    {
        let [first, end] = bounds.each_ref().map(|bound| range_of(args, &Expr::Literal(bound.clone(), None), info));
        if let (Some((time, [first, _])), Some((_, [end, _]))) = (first?, end?) {
            return Ok(Some((time, [first, end])));
        }
    }
    Ok(Some((time.clone(), bounds)))
}

/// The times, from the first up to the second, at which it is `wanted` in `zone`. If the clock was set forward past it, that
/// is none, and both are when that was. `None` if it was set back, so that there are two such times.
fn at_local_time(wanted: i64, zone: Tz, unit: TimeUnit) -> Option<(i64, i64)> {
    match zone.offset_from_local_datetime(&datetime(wanted, unit)?) {
        MappedLocalTime::Single(offset) => {
            let time = wanted.checked_sub(ticks(offset.fix().local_minus_utc(), unit))?;
            Some((time, time.checked_add(1)?))
        }
        MappedLocalTime::Ambiguous(..) => None,
        MappedLocalTime::None => {
            // No zone is further from UTC, and none has changed its clock twice in that time.
            let days = 2 * ticks(86_400, unit);
            let (mut before, mut after) = (wanted.checked_sub(days)?, wanted.checked_add(days)?);
            while after - before > 1 {
                let middle = before + (after - before) / 2;
                *(if local(middle, zone, unit)? < wanted { &mut before } else { &mut after }) = middle;
            }
            Some((after, after))
        }
    }
}

/// The local time in `zone` at `time`, both in `unit` since 1970.
fn local(time: i64, zone: Tz, unit: TimeUnit) -> Option<i64> {
    let offset = zone.offset_from_utc_datetime(&datetime(time, unit)?).fix().local_minus_utc();
    time.checked_add(ticks(offset, unit))
}

fn per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

fn ticks(seconds: i32, unit: TimeUnit) -> i64 {
    i64::from(seconds) * per_second(unit)
}

fn datetime(value: i64, unit: TimeUnit) -> Option<NaiveDateTime> {
    let per_second = per_second(unit);
    let nanos = value.rem_euclid(per_second) * (1_000_000_000 / per_second);
    Some(DateTime::from_timestamp(value.div_euclid(per_second), u32::try_from(nanos).ok()?)?.naive_utc())
}

fn timestamp(value: i64, unit: TimeUnit, zone: Option<Arc<str>>) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), zone),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), zone),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), zone),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), zone),
    }
}

fn is_utc(zone: &str) -> bool {
    matches!(zone, UTC | "Etc/UTC" | "+00:00" | "Z")
}

/// Makes times without a zone UTC where a query compares them with times of a zone.
#[derive(Debug)]
pub(super) struct UtcWithoutZone;

impl AnalyzerRule for UtcWithoutZone {
    fn name(&self) -> &'static str {
        "timelake_utc_without_zone"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DfResult<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(scan) = &plan {
                schema.merge(&DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?);
            }
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                Ok(utc_without_zone(expr, &schema)?.update_data(|expr| name.restore(expr)))
            })
        })
        .data()
    }
}

/// `expr`, on rows of `schema`, with the times without a zone that it compares with times of one in UTC.
pub(super) fn utc_without_zone(expr: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    expr.transform_up(|mut expr| {
        let changed = match &mut expr {
            Expr::BinaryExpr(e) if is_comparison(e.op) => compare(vec![&mut *e.left, &mut *e.right], schema),
            Expr::Between(e) => compare(vec![&mut *e.expr, &mut *e.low, &mut *e.high], schema),
            Expr::InList(e) => compare(std::iter::once(&mut *e.expr).chain(&mut e.list).collect(), schema),
            _ => false,
        };
        Ok(if changed { Transformed::yes(expr) } else { Transformed::no(expr) })
    })
}

/// What a side of a comparison is.
enum Side {
    InZone(TimeUnit, Arc<str>),
    WithoutZone,
    Text,
    Other,
}

impl Side {
    fn of(expr: &Expr, schema: &DFSchema) -> Self {
        match expr.get_type(schema) {
            Ok(DataType::Timestamp(unit, Some(zone))) => Self::InZone(unit, zone),
            Ok(DataType::Timestamp(_, None)) => Self::WithoutZone,
            Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => Self::Text,
            _ => Self::Other,
        }
    }
}

/// Makes what is compared times of the same kind. A column stays as it is if the other sides are constants, so that files
/// are still skipped by it. Returns whether anything changed.
fn compare(exprs: Vec<&mut Expr>, schema: &DFSchema) -> bool {
    let mut sides: Vec<(&mut Expr, Side)> = exprs
        .into_iter()
        .map(|expr| {
            let side = Side::of(expr, schema);
            (expr, side)
        })
        .collect();
    let zones = || {
        sides
            .iter()
            .filter_map(|(e, side)| if let Side::InZone(unit, zone) = side { Some((e, unit, zone)) } else { None })
    };
    let Some(unit) = zones().map(|(_, unit, _)| *unit).max() else { return false };
    let constants = zones().all(|(expr, ..)| expr.column_refs().is_empty());
    let utc = zones().all(|(.., zone)| is_utc(zone));
    if constants && sides.iter().any(|(_, side)| matches!(side, Side::WithoutZone)) {
        for (expr, side) in &mut sides {
            if matches!(side, Side::InZone(..)) {
                let args = vec![lit(UTC), std::mem::take(*expr)];
                **expr = Expr::ScalarFunction(ScalarFunction::new_udf(in_zone().into(), args));
            }
        }
        return true;
    }
    if utc {
        return false;
    }
    let mut changed = false;
    for (expr, side) in &mut sides {
        if matches!(side, Side::WithoutZone | Side::Text) {
            **expr = cast(std::mem::take(*expr), DataType::Timestamp(unit, Some(UTC.into())));
            changed = true;
        }
    }
    changed
}

#[cfg(test)]
mod tests;
