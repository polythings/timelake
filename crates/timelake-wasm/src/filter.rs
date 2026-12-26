//! Exact row filters: the time range and the series values.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_arith::boolean::{and_kleene, or_kleene};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, RecordBatch, Scalar, StringArray,
};
use arrow_cast::cast;
use arrow_ord::cmp::{eq, gt_eq, lt};
use arrow_schema::{DataType, TimeUnit};
use arrow_select::filter::filter_record_batch;
use serde_json::Value as Json;

use crate::error::Result;
use crate::spec::QuerySpec;

/// A time column as microseconds since the epoch, whatever unit it is stored in.
pub(crate) fn micros(col: &ArrayRef) -> Result<Int64Array> {
    let col = match col.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) | DataType::Int64 => col,
        DataType::Timestamp(..) => &cast(col, &DataType::Timestamp(TimeUnit::Microsecond, None))?,
        _ => col,
    };
    Ok(cast(col, &DataType::Int64)?.as_primitive::<Int64Type>().clone())
}

/// `v` as a one-row array of the type it naturally has in JSON.
fn json_array(v: &Json) -> Option<ArrayRef> {
    Some(match v {
        Json::Number(n) => match n.as_i64() {
            Some(i) => Arc::new(Int64Array::from(vec![i])),
            None => Arc::new(Float64Array::from(vec![n.as_f64()?])),
        },
        Json::String(s) => Arc::new(StringArray::from(vec![s.as_str()])),
        Json::Bool(b) => Arc::new(BooleanArray::from(vec![*b])),
        Json::Null | Json::Array(_) | Json::Object(_) => return None,
    })
}

/// `v` as a scalar of type `ty`, or `None` when `ty` can't hold it exactly (`1.5` or `2^40` for
/// an `int` column): such a value matches no row.
fn exact_scalar(v: &Json, ty: &DataType) -> Result<Option<Scalar<ArrayRef>>> {
    if let DataType::Decimal128(precision, scale) = ty {
        // Not by casts: a `double` has other digits after them, and a text with fewer decimals than the column isn't
        // the same text.
        let Some(value) = written(v).and_then(|text| exact_decimal(&text, *precision, *scale)) else {
            return Ok(None);
        };
        let value = Decimal128Array::from(vec![value]).with_precision_and_scale(*precision, *scale)?;
        return Ok(Some(Scalar::new(Arc::new(value))));
    }
    let Some(value) = json_array(v) else { return Ok(None) };
    // Casting is lossy (it truncates floats, and an impossible cast gives null); a value is exact
    // when it survives the round trip unchanged.
    let converted = cast(&value, ty)?;
    if converted.is_null(0) {
        return Ok(None);
    }
    let same = eq(&cast(&converted, value.data_type())?, &value)?;
    Ok((same.is_valid(0) && same.value(0)).then(|| Scalar::new(converted)))
}

/// A number or a text as it was written. For a number, these are the fewest digits that are read as the same `double`, as
/// JavaScript prints it.
fn written(v: &Json) -> Option<Cow<'_, str>> {
    match v {
        Json::Number(n) if n.is_f64() => n.as_f64().map(|n| n.to_string().into()),
        Json::Number(n) => Some(n.to_string().into()),
        Json::String(s) => Some(s.into()),
        Json::Null | Json::Bool(_) | Json::Array(_) | Json::Object(_) => None,
    }
}

/// The number in `text`, such as `-12.50` or `1e3`, as a decimal of this type has it: its digits without the point.
/// `None` if there is none, or if it has more digits than the type, on either side of the point.
fn exact_decimal(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let (number, exponent) = match text.trim().split_once(['e', 'E']) {
        Some((number, exponent)) => (number, exponent.parse::<i32>().ok()?),
        None => (text.trim(), 0),
    };
    let (sign, number) = match number.strip_prefix('-') {
        Some(number) => (-1, number),
        None => (1, number.strip_prefix('+').unwrap_or(number)),
    };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let all = format!("{whole}{fraction}");
    if all.is_empty() || !all.bytes().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    let digits = all.trim_end_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    // `digits` times 10 to this power is the value without the point. Below 0, the type lacks some of them.
    let zeros = i32::try_from(all.len() - digits.len()).ok()?;
    let power = i32::from(scale)
        .checked_add(exponent)?
        .checked_add(zeros)?
        .checked_sub_unsigned(fraction.len().try_into().ok()?)?;
    let power = 10_i128.checked_pow(u32::try_from(power).ok()?)?;
    let value = digits.parse::<i128>().ok()?.checked_mul(power)?;
    (value < 10_i128.checked_pow(precision.into())?).then_some(sign * value)
}

/// Rows of `col` equal to any of `values`.
fn eq_any(col: &ArrayRef, values: &[Json]) -> Result<BooleanArray> {
    let mut mask = BooleanArray::from(vec![false; col.len()]);
    for v in values {
        if let Some(scalar) = exact_scalar(v, col.data_type())? {
            mask = or_kleene(&mask, &eq(col, &scalar)?)?;
        }
    }
    Ok(mask)
}

/// Keeps the rows in the query's time range whose series columns match its values.
pub(crate) fn filter(batch: &RecordBatch, spec: &QuerySpec) -> Result<RecordBatch> {
    let mut mask: Option<BooleanArray> = None;
    let mut and = |m: BooleanArray| -> Result<()> {
        mask = Some(match mask.take() {
            None => m,
            Some(acc) => and_kleene(&acc, &m)?,
        });
        Ok(())
    };
    // A file without a filtered column (written before the column was added) holds nulls there,
    // which match no value and no time range.
    let none = || BooleanArray::from(vec![false; batch.num_rows()]);
    if let Some(tc) = &spec.time_column
        && (spec.from.is_some() || spec.to.is_some())
    {
        match batch.column_by_name(tc) {
            Some(time) => {
                let time = micros(time)?;
                if let Some(from) = spec.from {
                    and(gt_eq(&time, &Int64Array::new_scalar(from))?)?;
                }
                if let Some(to) = spec.to {
                    and(lt(&time, &Int64Array::new_scalar(to))?)?;
                }
            }
            None => and(none())?,
        }
    }
    for (name, values) in &spec.series {
        if values.is_empty() {
            continue;
        }
        match batch.column_by_name(name) {
            Some(col) => and(eq_any(col, values)?)?,
            None => and(none())?,
        }
    }
    match mask {
        None => Ok(batch.clone()),
        Some(mask) => Ok(filter_record_batch(batch, &mask)?),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, TimestampMicrosecondArray};
    use arrow_schema::{Field, Schema};
    use serde_json::json;

    use super::*;

    fn batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("time", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("tag", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("speed", DataType::Float64, true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![10, 20, 30, 40, 50]).with_timezone("UTC")),
                Arc::new(Int32Array::from(vec![Some(0), Some(1), Some(2), None, Some(1)])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("7"), Some("b"), None])),
                Arc::new(Float64Array::from(vec![0.5, 1.5, 2.0, 3.0, 4.0])),
            ],
        )
        .unwrap()
    }

    /// Times of the rows matching `spec`.
    fn times(spec: serde_json::Value) -> Vec<i64> {
        let spec: QuerySpec = serde_json::from_value(spec).unwrap();
        let out = filter(&batch(), &spec).unwrap();
        micros(out.column_by_name("time").unwrap()).unwrap().values().to_vec()
    }

    #[test]
    fn time_range_is_half_open() {
        assert_eq!(times(json!({ "timeColumn": "time", "from": 20, "to": 40 })), [20, 30]);
        assert_eq!(times(json!({ "timeColumn": "time", "from": 45 })), [50]);
        assert_eq!(times(json!({ "timeColumn": "time", "to": 11 })), [10]);
        assert_eq!(times(json!({ "from": 20 })), [10, 20, 30, 40, 50], "no time column, no time filter");
    }

    #[test]
    fn series_values_combine_with_time() {
        assert_eq!(times(json!({ "series": { "tag": [1] } })), [20, 50]);
        assert_eq!(times(json!({ "series": { "tag": [0, 2] } })), [10, 30]);
        assert_eq!(times(json!({ "series": { "tag": [1] }, "timeColumn": "time", "to": 30 })), [20]);
        assert_eq!(times(json!({ "series": { "tag": [1], "name": ["b"] } })), [20]);
        assert_eq!(times(json!({ "series": { "tag": [] } })), [10, 20, 30, 40, 50]);
    }

    /// A batch without a filtered column (a file older than the column) has no matching rows.
    #[test]
    fn a_missing_filter_column_matches_nothing() {
        assert_eq!(times(json!({ "series": { "added_later": [1] } })), Vec::<i64>::new());
        assert_eq!(times(json!({ "series": { "added_later": [] } })), [10, 20, 30, 40, 50]);
        let spec: QuerySpec = serde_json::from_value(json!({ "timeColumn": "t2", "from": 0 })).unwrap();
        assert_eq!(filter(&batch(), &spec).unwrap().num_rows(), 0);
    }

    #[test]
    fn values_a_column_cannot_hold_match_nothing() {
        // Values an int column can't hold exactly match nothing: they aren't truncated or wrapped.
        assert_eq!(times(json!({ "series": { "tag": [1.5] } })), Vec::<i64>::new());
        assert_eq!(times(json!({ "series": { "tag": [4_294_967_297_i64] } })), Vec::<i64>::new());
        assert_eq!(times(json!({ "series": { "tag": [-2_147_483_649_i64] } })), Vec::<i64>::new());
        assert_eq!(times(json!({ "series": { "tag": ["x"] } })), Vec::<i64>::new());
        assert_eq!(times(json!({ "series": { "tag": [null] } })), Vec::<i64>::new());
        // Exact conversions still match.
        assert_eq!(times(json!({ "series": { "tag": [2.0] } })), [30]);
        assert_eq!(times(json!({ "series": { "tag": ["2"] } })), [30]);
        assert_eq!(times(json!({ "series": { "name": [7] } })), [30]);
        assert_eq!(times(json!({ "series": { "speed": [1.5, 2] } })), [20, 30]);
    }

    /// Whether the value `row` of a decimal column, without its point, is found by `asked`.
    fn finds(ty: (u8, i8), row: i128, asked: &Json) -> bool {
        let col = Decimal128Array::from(vec![row]).with_precision_and_scale(ty.0, ty.1).unwrap();
        eq_any(&(Arc::new(col) as ArrayRef), std::slice::from_ref(asked)).unwrap().value(0)
    }

    /// A number is compared with a decimal by the digits that it was written with, however many the column has.
    #[test]
    fn a_decimal_is_found_by_its_digits() {
        for (ty, row, asked) in [
            ((10, 2), 123_456_789, json!(1_234_567.89)),
            ((10, 2), 70, json!(0.7)),
            ((10, 2), 70, json!("0.7")),
            ((10, 2), 70, json!("0.70")),
            ((10, 2), 70, json!(".700")),
            ((10, 2), -70, json!(-0.7)),
            ((10, 2), -70, json!("-0.7")),
            ((10, 2), 700, json!(7)),
            ((10, 2), 700, json!("+7")),
            ((10, 2), 700_000, json!("7e3")),
            ((10, 2), 70, json!("70E-2")),
            ((10, 2), 0, json!(0)),
            ((10, 2), 0, json!(-0.0)),
            ((10, 2), 0, json!("0.000")),
            ((10, 2), 9_999_999_999, json!(99_999_999.99)),
            ((18, 4), 1_234_567_890_121_230, json!(123_456_789_012.123)),
            ((18, 4), 987_654_321_098_765_000, json!(98_765_432_109_876.5)),
            ((38, 9), 98_765_432_109_877_000, json!(98_765_432.109_877)),
            ((38, 9), 123_456_789_012_500_000_000, json!(123_456_789_012.5)),
            ((38, 9), 123_456_789_012_500_000_000, json!("123456789012.5")),
            ((38, 0), 10_i128.pow(38) - 1, json!("9".repeat(38))),
            ((38, 0), 10_i128.pow(30), json!(1e30)),
            // More than an `i64` holds.
            ((20, 0), 18_446_744_073_709_551_615, json!(u64::MAX)),
        ] {
            assert!(finds(ty, row, &asked), "{row} in {ty:?} by {asked}");
        }
    }

    /// Nothing is rounded: a number that the column can't have matches no row, and neither does what isn't a number.
    #[test]
    fn a_decimal_is_not_found_by_another_number() {
        for (ty, row, asked) in [
            ((10, 2), 100, json!(1.005)),
            ((10, 2), 100, json!("1.001")),
            ((10, 2), 100, json!(1.01)),
            ((10, 2), 100, json!(-1)),
            ((10, 2), 0, json!(0.001)),
            ((10, 2), 0, json!(1e-300)),
            ((10, 2), 0, json!("1e-400")),
            ((10, 2), 0, json!(1e300)),
            ((10, 2), 0, json!("1e99999999999")),
            ((10, 2), 0, json!(100_000_000)),
            ((38, 0), 0, json!("1".repeat(39))),
            ((10, 2), 0, json!("")),
            ((10, 2), 0, json!(".")),
            ((10, 2), 0, json!("-")),
            ((10, 2), 0, json!("e5")),
            ((10, 2), 0, json!("0x0")),
            ((10, 2), 0, json!("--0")),
            ((10, 2), 0, json!("0.0.0")),
            ((10, 2), 0, json!(false)),
            ((10, 2), 0, json!(null)),
        ] {
            assert!(!finds(ty, row, &asked), "{row} in {ty:?} by {asked}");
        }
    }
}
