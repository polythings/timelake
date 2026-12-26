//! `time_bucket` and what goes with it on the clock of a time zone (spec 48):
//! - `time_bucket(width, time [, origin])` is DataFusion's `date_bin`;
//! - `time_bucket(width, time, zone [, day_start])`, the form with a zone after `DuckDB`'s: when the bucket of `time`
//!   starts, for days that start `day_start` minutes (or an interval) after midnight on the zone's clock;
//! - `local_date(time, zone [, day_start])`: the date of the day that `time` is in;
//! - `time_buckets(width, start, end, zone [, day_start])`: the starts of all buckets of a range, as a list.
//!
//! The zone and the start of the day can be columns, such as those of a table of sites.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, Int64Array, ListBuilder, StringArray, TimestampMicrosecondBuilder,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Int64Type, IntervalMonthDayNanoType, IntervalUnit, TimeUnit};
use datafusion::common::{ScalarValue, exec_datafusion_err, plan_err};
use datafusion::error::Result as DfResult;
use datafusion::functions::datetime::date_bin;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use timelake_format::rows::UTC;

use super::clock::{ClockBuckets, DayStart, Width, Zone};
use super::gapfill::{MAX_BUCKETS, too_many};
use super::limits::max_time_buckets;
use super::rollup::unalias;
use super::time;

const INTERVAL: DataType = DataType::Interval(IntervalUnit::MonthDayNano);
const TIME_BUCKET: &str = "time_bucket";
const LOCAL_DATE: &str = "local_date";

/// The functions of this module.
pub(super) fn udfs() -> [ScalarUDF; 3] {
    let signature = || Signature::user_defined(Volatility::Immutable);
    [
        ScalarUDF::from(TimeBucket { signature: signature() }),
        ScalarUDF::from(LocalDate { signature: signature() }),
        ScalarUDF::from(TimeBucketList { signature: signature() }),
    ]
}

fn is_text(t: &DataType) -> bool {
    match t {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Dictionary(_, value) => is_text(value),
        _ => false,
    }
}

/// The type a time argument is read as.
fn time_type(t: &DataType, usage: &str) -> DfResult<DataType> {
    match t {
        DataType::Timestamp(..) => Ok(t.clone()),
        DataType::Date32 | DataType::Date64 => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
        t if is_text(t) || t.is_null() => Ok(utc()),
        _ => plan_err!("{usage}, not {t} for the time"),
    }
}

fn utc() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
}

fn width_type(t: &DataType, usage: &str) -> DfResult<DataType> {
    match t {
        DataType::Interval(_) => Ok(INTERVAL),
        t if is_text(t) => Ok(INTERVAL),
        _ => plan_err!("{usage}, not {t} for the width"),
    }
}

/// The types of a zone and, if there is one, the start of the day.
fn clock_types(types: &[DataType], usage: &str) -> DfResult<Vec<DataType>> {
    let (zone, day_start) = match types {
        [zone] => (zone, None),
        [zone, day_start] => (zone, Some(day_start)),
        _ => return plan_err!("{usage}"),
    };
    if !is_text(zone) && !zone.is_null() {
        return plan_err!("{usage}, not {zone} for the zone");
    }
    let day_start = day_start.map(|t| match t {
        t if t.is_integer() || t.is_null() => Ok(DataType::Int64),
        DataType::Interval(_) => Ok(INTERVAL),
        _ => plan_err!("{usage}. The day's start is a number of minutes after midnight or an interval, not {t}"),
    });
    std::iter::once(Ok(DataType::Utf8)).chain(day_start).collect()
}

fn unknown(zone: &str) -> String {
    format!("unknown time zone '{zone}': use a name of the IANA database, such as 'America/Chicago'")
}

/// A column of arguments, or one value for all rows.
struct Column {
    values: ArrayRef,
    is_scalar: bool,
}

impl Column {
    fn of(value: &ColumnarValue) -> DfResult<Self> {
        Ok(match value {
            ColumnarValue::Array(values) => Self { values: values.clone(), is_scalar: false },
            ColumnarValue::Scalar(value) => Self { values: value.to_array()?, is_scalar: true },
        })
    }

    fn row(&self, row: usize) -> usize {
        if self.is_scalar { 0 } else { row }
    }
}

/// The clocks of the rows of a batch: their zones and starts of the day, and the last bucket that each was asked for.
struct Clocks {
    width: Width,
    zones: StringArray,
    zone: Column,
    /// In minutes.
    day_start: Option<Column>,
    known: Vec<(ClockBuckets, Bucket)>,
    by_name: HashMap<(String, i64), usize>,
    last: Option<(usize, i64, usize)>,
}

impl Clocks {
    fn new(width: Width, args: &[ColumnarValue]) -> DfResult<Self> {
        let zone = Column::of(&args[0])?;
        let zones = cast(&zone.values, &DataType::Utf8)?.as_string::<i32>().clone();
        let day_start = args.get(1).map(Column::of).transpose()?.map(|starts| minutes(&starts)).transpose()?;
        Ok(Self { width, zones, zone, day_start, known: vec![], by_name: HashMap::new(), last: None })
    }

    /// The clock of a row, as its index; `None` if its zone or start is null.
    fn of(&mut self, row: usize) -> DfResult<Option<usize>> {
        let zone_row = self.zone.row(row);
        let minutes = match &self.day_start {
            Some(column) if column.values.is_null(column.row(row)) => return Ok(None),
            Some(column) => column.values.as_primitive::<Int64Type>().value(column.row(row)),
            None => 0,
        };
        if self.zones.is_null(zone_row) {
            return Ok(None);
        }
        let name = self.zones.value(zone_row);
        if let Some((same, start, index)) = self.last
            && start == minutes
            && (same == zone_row || self.zones.value(same) == name)
        {
            return Ok(Some(index));
        }
        let index = if let Some(&index) = self.by_name.get(&(name.to_string(), minutes)) {
            index
        } else {
            let zone = Zone::named(name).ok_or_else(|| exec_datafusion_err!("{}", unknown(name)))?;
            let day_start = DayStart::of_minutes(minutes).map_err(|e| exec_datafusion_err!("{e}"))?;
            self.known.push((ClockBuckets { zone, width: self.width, day_start }, Bucket::default()));
            self.by_name.insert((name.to_string(), minutes), self.known.len() - 1);
            self.known.len() - 1
        };
        self.last = Some((zone_row, minutes, index));
        Ok(Some(index))
    }

    /// The bucket of `t` on the clock of a row.
    fn bucket(&mut self, row: usize, t: i64) -> DfResult<Option<&Bucket>> {
        let Some(index) = self.of(row)? else { return Ok(None) };
        let (clock, last) = &mut self.known[index];
        if !last.range.contains(&t) {
            let bucket = clock.bucket(t).and_then(|range| Some(Bucket { date: clock.date(range.start)?, range }));
            *last = bucket.ok_or_else(|| exec_datafusion_err!("{OUTSIDE}"))?;
        }
        Ok(Some(last))
    }
}

/// A bucket: its time, and the date on which its day starts.
#[derive(Clone, Default)]
struct Bucket {
    range: Range<i64>,
    date: i32,
}

const OUTSIDE: &str = "a time with a time zone is in the years -9999 to 9999";

/// The starts of days in minutes, from minutes or intervals.
fn minutes(column: &Column) -> DfResult<Column> {
    if *column.values.data_type() != INTERVAL {
        return Ok(Column { values: cast(&column.values, &DataType::Int64)?, is_scalar: column.is_scalar });
    }
    let intervals = column.values.as_primitive::<IntervalMonthDayNanoType>();
    let minutes = intervals.iter().map(|interval| {
        let Some(interval) = interval else { return Ok(None) };
        let micros = time::interval_micros(&ScalarValue::IntervalMonthDayNano(Some(interval)));
        let start = micros.ok_or_else(|| "a day starts less than 24 hours after midnight".into());
        let start = start.and_then(DayStart::of_micros).map_err(|e: String| exec_datafusion_err!("{e}"))?;
        Ok(Some(start.minutes()))
    });
    Ok(Column { values: Arc::new(minutes.collect::<DfResult<Int64Array>>()?), is_scalar: column.is_scalar })
}

/// The width of a call's buckets, which is the same for all rows.
fn width_of(value: &ColumnarValue) -> DfResult<Width> {
    let ColumnarValue::Scalar(width) = value else {
        return plan_err!("with a time zone, the width is a constant");
    };
    Width::of(width).or_else(|e| plan_err!("{e}"))
}

/// How many units of a timestamp are a second.
fn per_second(unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// The times of a column in microseconds, rounded down.
fn micros_of(times: &ArrayRef) -> DfResult<Int64Array> {
    let DataType::Timestamp(unit, _) = times.data_type() else {
        return plan_err!("a timestamp is needed, not {}", times.data_type());
    };
    let (from, to) = (per_second(*unit), per_second(TimeUnit::Microsecond));
    let units = cast(times, &DataType::Int64)?;
    let units = units.as_primitive::<Int64Type>();
    if from == to {
        return Ok(units.clone());
    }
    Ok(units.try_unary(|t| scaled(t, from, to))?)
}

fn scaled(t: i64, from: i128, to: i128) -> Result<i64, arrow::error::ArrowError> {
    i64::try_from((i128::from(t) * to).div_euclid(from))
        .map_err(|_| arrow::error::ArrowError::ComputeError(OUTSIDE.into()))
}

/// What `f` makes of the bucket of each row's time: `None` for a null time, zone, or start.
fn by_row<T>(
    args: &ScalarFunctionArgs,
    width: Width,
    first: usize,
    f: impl Fn(&Bucket) -> T,
) -> DfResult<Vec<Option<T>>> {
    let time = Column::of(&args.args[first])?;
    let times = micros_of(&time.values)?;
    let mut clocks = Clocks::new(width, &args.args[first + 1..])?;
    let bucket = |row: usize| {
        let at = time.row(row);
        if times.is_null(at) { Ok(None) } else { Ok(clocks.bucket(row, times.value(at))?.map(&f)) }
    };
    (0..rows_of(args)).map(bucket).collect()
}

/// How many rows to compute: one if all arguments are constants.
fn rows_of(args: &ScalarFunctionArgs) -> usize {
    let scalar = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
    if scalar { args.number_rows.min(1) } else { args.number_rows }
}

/// `values`, as a constant if all arguments are.
fn result(args: &ScalarFunctionArgs, values: ArrayRef) -> DfResult<ColumnarValue> {
    let scalar = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) && values.len() == 1;
    Ok(if scalar {
        ColumnarValue::Scalar(ScalarValue::try_from_array(&values, 0)?)
    } else {
        ColumnarValue::Array(values)
    })
}

/// The origin that a constant third argument of `time_bucket` is: a string that isn't the name of a zone. `None` for a
/// zone.
fn origin(third: &ScalarValue) -> DfResult<Option<ScalarValue>> {
    let Some(Some(text)) = third.try_as_str() else { return Ok(None) };
    if Zone::named(text).is_some() {
        return Ok(None);
    }
    let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
    ScalarValue::from(text).cast_to(&nanos).map(Some).or_else(|_| {
        plan_err!(
            "'{text}' is neither a time zone of the IANA database, such as 'America/Chicago', nor a time that a bucket \
             starts at, such as '2026-01-05'"
        )
    })
}

/// Whether arguments of these types are a width, a time, and an optional origin, as `date_bin` takes them.
fn is_date_bin(types: &[DataType]) -> bool {
    types.len() < 3
        || types.len() == 3 && matches!(types[2], DataType::Timestamp(..) | DataType::Date32 | DataType::Date64)
}

/// `time_bucket(width, time [, origin])` and `time_bucket(width, time, zone [, day_start])`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TimeBucket {
    signature: Signature,
}

const TIME_BUCKET_USAGE: &str =
    "time_bucket takes a width, a time, and either an origin, or a time zone and the start of the day";

impl ScalarUDFImpl for TimeBucket {
    fn name(&self) -> &str {
        TIME_BUCKET
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        if is_date_bin(types) {
            let fields: Vec<_> = types.iter().map(|t| Arc::new(Field::new("f", t.clone(), true))).collect();
            let fields = fields_with_udf(&fields, date_bin().as_ref())?;
            return Ok(fields.iter().map(|f| f.data_type().clone()).collect());
        }
        let first = [width_type(&types[0], TIME_BUCKET_USAGE)?, time_type(&types[1], TIME_BUCKET_USAGE)?];
        Ok(first.into_iter().chain(clock_types(&types[2..], TIME_BUCKET_USAGE)?).collect())
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        if is_date_bin(types) { date_bin().return_type(types) } else { Ok(types[1].clone()) }
    }

    fn simplify(&self, mut args: Vec<Expr>, info: &SimplifyContext) -> DfResult<ExprSimplifyResult> {
        let is_origin = match args.get(2) {
            None => true,
            Some(Expr::Literal(third, _)) if args.len() == 3 => match origin(third)? {
                Some(origin) => {
                    args[2] = Expr::Literal(origin, None);
                    true
                }
                None => matches!(third.data_type(), DataType::Timestamp(..)),
            },
            Some(third) => matches!(info.get_data_type(third)?, DataType::Timestamp(..)),
        };
        Ok(if is_origin {
            ExprSimplifyResult::Simplified(date_bin().call(args))
        } else {
            ExprSimplifyResult::Original(args)
        })
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let types: Vec<_> = args.args.iter().map(ColumnarValue::data_type).collect();
        if let (3, Some(ColumnarValue::Scalar(third))) = (types.len(), args.args.get(2))
            && let Some(origin) = origin(third)?
        {
            args.arg_fields[2] = Arc::new(Field::new("origin", origin.data_type(), true));
            args.args[2] = ColumnarValue::Scalar(origin);
            return date_bin().invoke_with_args(args);
        }
        if is_date_bin(&types) {
            return date_bin().invoke_with_args(args);
        }
        let DataType::Timestamp(unit, zone) = args.return_type().clone() else {
            return plan_err!("{TIME_BUCKET_USAGE}");
        };
        let starts: Int64Array = by_row(&args, width_of(&args.args[0])?, 1, |b| b.range.start)?.into();
        let (from, to) = (per_second(TimeUnit::Microsecond), per_second(unit));
        let starts = if from == to { starts } else { starts.try_unary(|t| scaled(t, from, to))? };
        result(&args, cast(&starts, &DataType::Timestamp(unit, zone))?)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> DfResult<SortProperties> {
        // In order of the time, on one clock.
        let constant = |p: &ExprProperties| p.sort_properties == SortProperties::Singleton;
        Ok(match inputs {
            [width, time, rest @ ..] if constant(width) && rest.iter().all(constant) => time.sort_properties,
            _ => SortProperties::Unordered,
        })
    }
}

/// `local_date(time, zone [, day_start])`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct LocalDate {
    signature: Signature,
}

const LOCAL_DATE_USAGE: &str = "local_date takes a time, a time zone, and the start of the day";

impl ScalarUDFImpl for LocalDate {
    fn name(&self) -> &str {
        LOCAL_DATE
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let [time, clock @ ..] = types else { return plan_err!("{LOCAL_DATE_USAGE}") };
        let time = time_type(time, LOCAL_DATE_USAGE)?;
        Ok(std::iter::once(time).chain(clock_types(clock, LOCAL_DATE_USAGE)?).collect())
    }

    fn return_type(&self, _types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Date32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let dates: Date32Array = by_row(&args, Width::DAY, 0, |b| b.date)?.into();
        result(&args, Arc::new(dates))
    }
}

/// `time_buckets(width, start, end, zone [, day_start])` as a list.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TimeBucketList {
    signature: Signature,
}

const LIST_USAGE: &str = "time_buckets takes a width, a start, an end, a time zone, and the start of the day";

impl ScalarUDFImpl for TimeBucketList {
    fn name(&self) -> &'static str {
        "time_buckets"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let [width, start, end, clock @ ..] = types else { return plan_err!("{LIST_USAGE}") };
        for time in [start, end] {
            time_type(time, LIST_USAGE)?;
        }
        let first = [width_type(width, LIST_USAGE)?, utc(), utc()];
        Ok(first.into_iter().chain(clock_types(clock, LIST_USAGE)?).collect())
    }

    fn return_type(&self, _types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::new_list(utc(), true))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (start, end) = (Column::of(&args.args[1])?, Column::of(&args.args[2])?);
        let (starts, ends) = (micros_of(&start.values)?, micros_of(&end.values)?);
        let mut clocks = Clocks::new(width_of(&args.args[0])?, &args.args[3..])?;
        let max = max_time_buckets(&args.config_options);
        let mut lists = ListBuilder::new(TimestampMicrosecondBuilder::new().with_timezone(UTC));
        for row in 0..rows_of(&args) {
            let (from, to) = (start.row(row), end.row(row));
            let clock = if starts.is_null(from) || ends.is_null(to) { None } else { clocks.of(row)? };
            if let Some(index) = clock {
                let (clock, _) = &clocks.known[index];
                lists.values().append_slice(&starts_of(clock, starts.value(from), ends.value(to), max)?);
            }
            lists.append(clock.is_some());
        }
        result(&args, Arc::new(lists.finish()))
    }
}

/// The starts of the buckets on `clock` from the one that `from` is in to the last before `to`, or an error if they are
/// more than `max` or a guard against a wrong unit.
pub(super) fn starts_of(clock: &ClockBuckets, from: i64, to: i64, max: Option<u64>) -> DfResult<Vec<i64>> {
    let max = max.unwrap_or(MAX_BUCKETS);
    let starts = clock.starts(from, to, usize::try_from(max).unwrap_or(usize::MAX));
    let starts = starts.ok_or_else(|| exec_datafusion_err!("{OUTSIDE}"))?;
    if u64::try_from(starts.len()).is_ok_and(|n| n > max) {
        Err(too_many(&format!("over {max}"), max).into())
    } else {
        Ok(starts)
    }
}

/// The widest rollup whose buckets a row's clock doesn't cut, for a query that joins readings with their zones: the
/// width of one of `rollups`, in microseconds, or 0 if there is none, or the zone or start isn't valid (so that the raw
/// rows' own error says so, if a reading has it). A null zone or start fits all: its bucket is null.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FittingRollup {
    signature: Signature,
    width: Width,
    rollups: Vec<(i64, Range<i64>)>,
}

/// A call of [`FittingRollup`]: `rollups` are their widths, the widest first, each with the time that its buckets span.
pub(super) fn fitting_rollup(width: Width, rollups: Vec<(i64, Range<i64>)>, clock: Vec<Expr>) -> Expr {
    let signature = Signature::user_defined(Volatility::Immutable);
    ScalarUDF::from(FittingRollup { signature, width, rollups }).call(clock)
}

impl ScalarUDFImpl for FittingRollup {
    fn name(&self) -> &'static str {
        "fitting_rollup"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        clock_types(types, "fitting_rollup takes a time zone and the start of the day")
    }

    fn return_type(&self, _types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let widest = self.rollups.first().map_or(0, |(width, _)| *width);
        let Ok(mut clocks) = Clocks::new(self.width, &args.args) else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(0))));
        };
        let mut fits: HashMap<usize, i64> = HashMap::new();
        let widths = (0..rows_of(&args)).map(|row| match clocks.of(row) {
            Err(_) => 0,
            Ok(None) => widest,
            Ok(Some(index)) => *fits.entry(index).or_insert_with(|| {
                let (clock, _) = &clocks.known[index];
                self.rollups.iter().find(|(width, within)| clock.fit(*width, within)).map_or(0, |(width, _)| *width)
            }),
        });
        let widths = Int64Array::from_iter_values(widths);
        result(&args, Arc::new(widths))
    }
}

/// A call of `time_bucket` or `local_date` with a time zone, in a query's plan.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct ClockCall<'a> {
    pub(super) width: Width,
    pub(super) time: &'a Expr,
    /// The zone and, if it is given, the start of the day.
    pub(super) clock: &'a [Expr],
}

impl<'a> ClockCall<'a> {
    pub(super) fn of(e: &'a Expr) -> Option<Self> {
        let Expr::ScalarFunction(f) = unalias(e) else { return None };
        match (f.func.name(), f.args.as_slice()) {
            (LOCAL_DATE, [time, clock @ ..]) => Some(Self { width: Width::DAY, time, clock }),
            (TIME_BUCKET, [Expr::Literal(width, _), time, clock @ ..]) => {
                Some(Self { width: Width::of(width).ok()?, time, clock }).filter(|c| match c.clock {
                    [Expr::Literal(zone, _)] => is_text(&zone.data_type()),
                    clock => !clock.is_empty(),
                })
            }
            _ => None,
        }
    }
}

/// The buckets on a clock whose zone and start of the day are constants; `None` if they aren't, or not valid.
pub(super) fn constant(width: Width, clock: &[Expr]) -> Option<ClockBuckets> {
    let value = |e: &Expr| if let Expr::Literal(v, _) = e { Some(ColumnarValue::from(v.clone())) } else { None };
    let clock = clock.iter().map(value).collect::<Option<Vec<_>>>()?;
    let mut clocks = Clocks::new(width, &clock).ok()?;
    let index = clocks.of(0).ok()??;
    Some(clocks.known.swap_remove(index).0)
}

/// The starts of the buckets of `width` in `range`, for `time_buckets` with a constant `clock`: a zone and the start of
/// the day.
pub(super) fn starts_on_clock(
    width: &ScalarValue,
    range: Range<i64>,
    clock: &[ScalarValue],
    max: Option<u64>,
) -> DfResult<Vec<i64>> {
    clock_types(&clock.iter().map(ScalarValue::data_type).collect::<Vec<_>>(), LIST_USAGE)?;
    let clock: Vec<_> = clock.iter().cloned().map(ColumnarValue::Scalar).collect();
    let mut clocks = Clocks::new(Width::of(width).or_else(|e| plan_err!("{e}"))?, &clock)?;
    match clocks.of(0)? {
        Some(index) => starts_of(&clocks.known[index].0, range.start, range.end, max),
        None => Ok(vec![]),
    }
}
