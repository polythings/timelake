//! The text of a CSV file as the types of a table's columns: exactly, or not at all.

use std::sync::Arc;

use timelake::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Int64Array, StringArray};
use timelake::arrow::compute::{CastOptions, cast, cast_with_options};
use timelake::arrow::datatypes::{DataType, Date32Type, Float32Type, Float64Type, TimeUnit, TimestampMicrosecondType};
use timelake::arrow::error::ArrowError;

/// The microseconds in a day.
const DAY: i64 = 86_400_000_000;

/// The value in this row isn't one of the column's type, or would change as one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Misfit(pub(crate) usize);

/// `text` as type `to`, or the first value that can't be kept in it. For other types than those of numbers, times, and
/// booleans, it stays text.
pub(crate) fn parse(text: &StringArray, to: &DataType) -> Result<Result<ArrayRef, Misfit>, ArrowError> {
    use DataType::{Boolean, Date32, Decimal128, Float32, Float64, Int32, Int64, Timestamp};
    if !matches!(to, Boolean | Date32 | Decimal128(..) | Float32 | Float64 | Int32 | Int64 | Timestamp(..)) {
        return Ok(Ok(Arc::new(text.clone())));
    }
    let out = match to {
        Decimal128(precision, scale) => decimals(text, *precision, *scale)?,
        Int32 | Int64 => integers(text, to)?,
        _ => cast_or_null(text, to)?,
    };
    let unread = (0..text.len()).find(|&row| text.is_valid(row) && out.is_null(row));
    let misfit = if unread.is_some() { unread } else { changed(text, &out)? };
    Ok(misfit.map_or(Ok(out), |row| Err(Misfit(row))))
}

fn cast_or_null(values: &dyn Array, to: &DataType) -> Result<ArrayRef, ArrowError> {
    cast_with_options(values, to, &CastOptions { safe: true, ..CastOptions::default() })
}

/// Whole numbers, also in another notation, such as `1.0` and `2e3`. Anything else is null.
fn integers(text: &StringArray, to: &DataType) -> Result<ArrayRef, ArrowError> {
    let plain = cast_or_null(text, to)?;
    if plain.null_count() == text.null_count() {
        return Ok(plain);
    }
    let any = text.iter().map(|value| value.and_then(|v| i64::try_from(scaled(v, 0)?).ok())).collect::<Int64Array>();
    cast_or_null(&any, to)
}

/// Decimals with all of their digits. A number that has more of them is null.
fn decimals(text: &StringArray, precision: u8, scale: i8) -> Result<ArrayRef, ArrowError> {
    let limit = 10_i128.pow(precision.into());
    let fits = |number: &i128| (-limit < *number) && (*number < limit);
    let numbers = text.iter().map(|value| value.and_then(|v| scaled(v, scale.into())).filter(fits));
    Ok(Arc::new(numbers.collect::<Decimal128Array>().with_precision_and_scale(precision, scale)?))
}

/// `number` times ten to the power of `scale`. None if that isn't a whole number, or `number` isn't one in digits.
fn scaled(number: &str, scale: i64) -> Option<i128> {
    let (digits, exponent) = match number.split_once(['e', 'E']) {
        Some((digits, exponent)) => (digits, exponent.parse::<i64>().ok()?),
        None => (number, 0),
    };
    let unsigned = digits.strip_prefix(['+', '-']).unwrap_or(digits);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    // Zeros at the end only move the point, so they are added once another digit follows.
    let (mut value, mut zeros) = (0_i128, 0_u32);
    for byte in whole.bytes().chain(fraction.bytes()) {
        match byte {
            b'0' => zeros += u32::from(value != 0),
            b'1'..=b'9' => {
                value = value.checked_mul(10_i128.checked_pow(zeros + 1)?)?.checked_add(i128::from(byte - b'0'))?;
                zeros = 0;
            }
            _ => return None,
        }
    }
    if value == 0 {
        return Some(0);
    }
    let power = exponent.checked_add(scale)?.checked_add(i64::from(zeros))? - i64::try_from(fraction.len()).ok()?;
    let value = value.checked_mul(10_i128.checked_pow(u32::try_from(power).ok()?)?)?;
    Some(if digits.starts_with('-') { -value } else { value })
}

/// The first row whose value in `text` is rounded or cut off in `parsed`.
fn changed(text: &StringArray, parsed: &ArrayRef) -> Result<Option<usize>, ArrowError> {
    let first = |is_changed: &dyn Fn(usize, &str) -> bool| {
        text.iter().enumerate().position(|(row, value)| value.is_some_and(|value| is_changed(row, value)))
    };
    Ok(match parsed.data_type() {
        DataType::Float64 => {
            let numbers = parsed.as_primitive::<Float64Type>();
            first(&|row, text| is_changed_float(text, numbers.value(row), f64::MANTISSA_DIGITS))
        }
        DataType::Float32 => {
            let numbers = parsed.as_primitive::<Float32Type>();
            first(&|row, text| is_changed_float(text, numbers.value(row).into(), f32::MANTISSA_DIGITS))
        }
        DataType::Timestamp(unit, _) => {
            let digits = match unit {
                TimeUnit::Second => 0,
                TimeUnit::Millisecond => 3,
                TimeUnit::Microsecond => 6,
                TimeUnit::Nanosecond => 9,
            };
            first(&|_, text| has_finer_time(text, digits))
        }
        DataType::Date32 if text.iter().flatten().any(|value| value.len() > "2026-01-05".len()) => {
            let days = parsed.as_primitive::<Date32Type>();
            let times = cast_or_null(text, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            let times = times.as_primitive::<TimestampMicrosecondType>();
            first(&|row, text| {
                times.is_null(row) || times.value(row) != i64::from(days.value(row)) * DAY || has_finer_time(text, 6)
            })
        }
        _ => None,
    })
}

/// Whether `number`, with `bits` of precision, isn't what `text` says. A fraction is the nearest number, as everywhere.
/// A whole number can be an id, so it has to be exact, and one that is too large doesn't become infinite.
fn is_changed_float(text: &str, number: f64, bits: u32) -> bool {
    if number.is_infinite() {
        return text.bytes().any(|b| b.is_ascii_digit());
    }
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if number.abs() < f64::from(bits).exp2() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    // Rust writes out every digit of a float.
    format!("{:.0}", number.abs()) != digits.trim_start_matches('0')
}

/// Whether a time has a fraction of a second with more than `digits` digits, not counting zeros at its end.
fn has_finer_time(time: &str, digits: usize) -> bool {
    let Some((_, fraction)) = time.split_once('.') else { return false };
    let end = fraction.find(|c: char| !c.is_ascii_digit()).unwrap_or(fraction.len());
    fraction[..end].trim_end_matches('0').len() > digits
}

/// Whether a number begins with a zero that it loses as a number: `0012` or `-01.5`, not `0.5`.
pub(crate) fn begins_with_zero(value: &str) -> bool {
    let digits = value.strip_prefix(['+', '-']).unwrap_or(value).as_bytes();
    matches!(digits, [b'0', next, ..] if next.is_ascii_digit())
}

/// Whether type `to`, which was only guessed, writes `value` as it is in the file, apart from the digits of a fraction.
/// It can be a text that just looks like a number, such as an id with zeros at its start.
pub(crate) fn is_plain(value: &str, to: &DataType) -> bool {
    match to {
        DataType::Int64 => {
            let digits = value.strip_prefix('-').unwrap_or(value);
            digits.bytes().all(|b| b.is_ascii_digit()) && !begins_with_zero(value)
        }
        DataType::Float64 => !value.starts_with('+') && !begins_with_zero(value),
        DataType::Boolean => ["true", "false"].iter().any(|b| value.eq_ignore_ascii_case(b)),
        _ => true,
    }
}

/// Any kind of text column as the usual one.
pub(crate) fn strings(column: &ArrayRef) -> Result<StringArray, ArrowError> {
    Ok(cast(column, &DataType::Utf8)?.as_string::<i32>().clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    const MICROS: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

    /// What `value` is as type `to`, written as text again, or None if it doesn't fit.
    fn parsed(value: &str, to: &DataType) -> Option<String> {
        let text = StringArray::from(vec![Some("1"), None, Some(value)]);
        // The first value fits every type of numbers.
        let text = if to.is_numeric() { text } else { text.slice(1, 2) };
        match parse(&text, to).unwrap() {
            Ok(out) => {
                assert!(out.is_null(out.len() - 2), "an empty field stays null");
                Some(strings(&out).unwrap().value(out.len() - 1).to_owned())
            }
            Err(misfit) => {
                assert_eq!(misfit, Misfit(text.len() - 1), "{value}");
                None
            }
        }
    }

    #[test]
    fn values_that_a_type_keeps() {
        let decimal = DataType::Decimal128(10, 2);
        for (value, to, expected) in [
            ("7", DataType::Int64, "7"),
            ("-9223372036854775808", DataType::Int64, "-9223372036854775808"),
            ("1.0", DataType::Int64, "1"),
            ("2.5e1", DataType::Int32, "25"),
            ("-1200.000", DataType::Int64, "-1200"),
            ("0.0", DataType::Int32, "0"),
            ("1200.5", DataType::Float64, "1200.5"),
            ("0.1", DataType::Float32, "0.1"),
            ("9007199254740992", DataType::Float64, "9007199254740992.0"),
            ("9007199254740994", DataType::Float64, "9007199254740994.0"),
            ("16777216", DataType::Float32, "16777216.0"),
            ("NaN", DataType::Float64, "NaN"),
            ("-inf", DataType::Float64, "-inf"),
            ("1.230", decimal.clone(), "1.23"),
            ("125e-2", decimal.clone(), "1.25"),
            ("-99999999.99", decimal.clone(), "-99999999.99"),
            ("1e3", decimal, "1000.00"),
            ("2026-01-05T00:00:00.1234560Z", MICROS, "2026-01-05T00:00:00.123456"),
            ("2026-01-05 02:00:00+02:00", MICROS, "2026-01-05T00:00:00"),
            ("2026-01-05", MICROS, "2026-01-05T00:00:00"),
            ("2026-01-05", DataType::Date32, "2026-01-05"),
            ("2026-01-05T00:00:00.000Z", DataType::Date32, "2026-01-05"),
            ("True", DataType::Boolean, "true"),
            ("0012", DataType::Utf8, "0012"),
        ] {
            assert_eq!(parsed(value, &to).as_deref(), Some(expected), "{value} as {to}");
        }
    }

    #[test]
    fn values_that_a_type_would_change() {
        for (value, to) in [
            ("1.5", DataType::Int64),
            ("a", DataType::Int64),
            ("9223372036854775808", DataType::Int64),
            ("2147483648", DataType::Int32),
            ("1e10", DataType::Int32),
            (".", DataType::Int64),
            ("NaN", DataType::Decimal128(10, 2)),
            ("1e99", DataType::Decimal128(10, 2)),
            ("9007199254740993", DataType::Float64),
            ("12345678901234567890123", DataType::Float64),
            ("16777217", DataType::Float32),
            ("1e999", DataType::Float64),
            ("1.239", DataType::Decimal128(10, 2)),
            ("1e-3", DataType::Decimal128(10, 2)),
            ("123456789.5", DataType::Decimal128(10, 2)),
            ("2026-01-05T00:00:00.1234567Z", MICROS),
            ("2026-01-05T00:00:00.1234560001Z", MICROS),
            ("2026-01-05T13:00:00Z", DataType::Date32),
            ("2026-01-05T00:00:00.0000001Z", DataType::Date32),
            ("2026-01-05T00:00:00+02:00", DataType::Date32),
            ("1767571200", MICROS),
            ("maybe", DataType::Boolean),
        ] {
            assert_eq!(parsed(value, &to), None, "{value} as {to}");
        }
    }

    #[test]
    fn guessed_types_take_what_they_were_guessed_from() {
        for (value, to) in [("12", DataType::Int64), ("-3", DataType::Int64), ("0", DataType::Int64)] {
            assert!(is_plain(value, &to), "{value} as {to}");
        }
        for value in ["1.5", "0.5", "-0.5", "1e5", "NaN", "12"] {
            assert!(is_plain(value, &DataType::Float64), "{value}");
        }
        for value in ["0012", "-07", "+7", "1.0", "1e5"] {
            assert!(!is_plain(value, &DataType::Int64), "{value}");
        }
        for (value, to) in [("007.5", DataType::Float64), ("+1.5", DataType::Float64), ("yes", DataType::Boolean)] {
            assert!(!is_plain(value, &to), "{value} as {to}");
        }
    }
}
