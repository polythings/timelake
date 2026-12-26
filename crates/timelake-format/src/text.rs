//! Text as the values of a table's columns: exactly, or not at all. For the rows of an append whose columns came as
//! text, and for CSV files.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float32Type, Float64Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, Decimal128Array, Int64Array};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, TimeUnit};

/// The microseconds in a day.
const DAY: i64 = 86_400_000_000;

/// The text in this row isn't a value of the column's type, or would change as one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Misfit(pub usize);

/// Whether text is read as type `to`: numbers, times, dates, and booleans.
pub fn is_read_as(to: &DataType) -> bool {
    use DataType::{Boolean, Date32, Decimal128, Float32, Float64, Int32, Int64, Timestamp};
    matches!(to, Boolean | Date32 | Decimal128(..) | Float32 | Float64 | Int32 | Int64 | Timestamp(..))
}

/// The values of a text column, whichever of Arrow's three kinds it has.
pub fn values(text: &dyn Array) -> Result<Box<dyn Iterator<Item = Option<&str>> + '_>, ArrowError> {
    Ok(match text.data_type() {
        DataType::Utf8 => Box::new(text.as_string::<i32>().iter()),
        DataType::LargeUtf8 => Box::new(text.as_string::<i64>().iter()),
        DataType::Utf8View => Box::new(text.as_string_view().iter()),
        other => return Err(ArrowError::InvalidArgumentError(format!("{other} isn't text"))),
    })
}

/// `text` as type `to` ([`is_read_as`]), or the first value that isn't kept in it: a number that isn't one or has more
/// digits, a time finer than the column's, or a date with a time. Fractions become the nearest `float` or `double`.
///
/// ```
/// use std::sync::Arc;
///
/// use arrow_array::{ArrayRef, StringArray};
/// use arrow_schema::DataType;
/// use timelake_format::text::{Misfit, parse};
///
/// let prices: ArrayRef = Arc::new(StringArray::from(vec!["1.5", "1.239"]));
/// assert!(parse(&prices, &DataType::Decimal128(10, 3))?.is_ok());
/// assert_eq!(parse(&prices, &DataType::Decimal128(10, 2))?.unwrap_err(), Misfit(1));
/// # Ok::<(), arrow_schema::ArrowError>(())
/// ```
pub fn parse(text: &dyn Array, to: &DataType) -> Result<Result<ArrayRef, Misfit>, ArrowError> {
    let out = match to {
        DataType::Decimal128(precision, scale) => decimals(text, *precision, *scale)?,
        DataType::Int32 | DataType::Int64 => integers(text, to)?,
        to if is_read_as(to) => cast_or_null(text, to)?,
        _ => return Err(ArrowError::InvalidArgumentError(format!("text isn't read as {to}"))),
    };
    let unread = (0..text.len()).find(|&row| text.is_valid(row) && out.is_null(row));
    let misfit = if unread.is_some() { unread } else { changed(text, &out)? };
    Ok(misfit.map_or(Ok(out), |row| Err(Misfit(row))))
}

fn cast_or_null(values: &dyn Array, to: &DataType) -> Result<ArrayRef, ArrowError> {
    cast_with_options(values, to, &CastOptions { safe: true, ..CastOptions::default() })
}

/// Whole numbers, also in another notation, such as `1.0` and `2e3`. Anything else is null.
fn integers(text: &dyn Array, to: &DataType) -> Result<ArrayRef, ArrowError> {
    let plain = cast_or_null(text, to)?;
    if plain.null_count() == text.null_count() {
        return Ok(plain);
    }
    let any = values(text)?.map(|value| value.and_then(|v| i64::try_from(scaled(v, 0)?).ok())).collect::<Int64Array>();
    cast_or_null(&any, to)
}

/// Decimals with all of their digits. A number that has more of them is null.
fn decimals(text: &dyn Array, precision: u8, scale: i8) -> Result<ArrayRef, ArrowError> {
    let limit = 10_i128.pow(precision.into());
    let fits = |number: &i128| (-limit < *number) && (*number < limit);
    let numbers = values(text)?.map(|value| value.and_then(|v| scaled(v, scale.into())).filter(fits));
    Ok(Arc::new(numbers.collect::<Decimal128Array>().with_precision_and_scale(precision, scale)?))
}

/// `number` times ten to the power of `scale`. None if that isn't a whole number, or `number` isn't one in digits.
pub fn scaled(number: &str, scale: i64) -> Option<i128> {
    let number = Number::parse(number)?;
    let power = number.power(scale)?;
    // 19 digits fit into 64 bits. Nearly every number has fewer, and is read several times as fast as with 128 bits.
    let value = if number.len() <= 19 { moved_u64(number.digits(), power)? } else { moved(number.digits(), power)? };
    Some(if number.negative { -value } else { value })
}

/// `number` times ten to the power of `scale`, rounded half away from zero to a whole number, and whether it was one
/// already. None if `number` isn't one in digits, or is too large.
///
/// ```
/// use timelake_format::text::rounded;
///
/// assert_eq!(rounded("2.675", 2), Some((268, false)));
/// assert_eq!(rounded("-2.675", 2), Some((-268, false)));
/// assert_eq!(rounded("2.6749", 2), Some((267, false)));
/// assert_eq!(rounded("2.50", 1), Some((25, true)));
/// assert_eq!(rounded("NaN", 2), None);
/// ```
pub fn rounded(number: &str, scale: i64) -> Option<(i128, bool)> {
    if let Some(value) = scaled(number, scale) {
        return Some((value, true));
    }
    let number = Number::parse(number)?;
    // With no digits to drop, it's too large, or isn't a number.
    let dropped = u64::try_from(number.power(scale)?.checked_neg()?).ok().filter(|dropped| *dropped > 0)?;
    if !number.digits().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    let length = u64::try_from(number.len()).ok()?;
    let Some(kept) = length.checked_sub(dropped).and_then(|kept| usize::try_from(kept).ok()) else {
        return Some((0, false));
    };
    let is_up = number.digits().nth(kept).is_some_and(|digit| digit >= b'5');
    let value = moved(number.digits().take(kept), 0)?.checked_add(is_up.into())?;
    Some((if number.negative { -value } else { value }, false))
}

/// The parts of a number's text. Whether they have digits only isn't checked.
struct Number<'t> {
    negative: bool,
    whole: &'t str,
    fraction: &'t str,
    exponent: i64,
}

impl<'t> Number<'t> {
    fn parse(number: &'t str) -> Option<Self> {
        let number = number.trim_ascii();
        let (digits, exponent) = match number.split_once(['e', 'E']) {
            Some((digits, exponent)) => (digits, exponent.parse::<i64>().ok()?),
            None => (number, 0),
        };
        let unsigned = digits.strip_prefix(['+', '-']).unwrap_or(digits);
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let is_empty = whole.is_empty() && fraction.is_empty();
        (!is_empty).then(|| Self { negative: digits.starts_with('-'), whole, fraction, exponent })
    }

    fn len(&self) -> usize {
        self.whole.len() + self.fraction.len()
    }

    fn digits(&self) -> impl Iterator<Item = u8> + 't {
        self.whole.bytes().chain(self.fraction.bytes())
    }

    /// The power of ten that the digits, as one whole number, are multiplied by to be this one times `10^scale`.
    fn power(&self, scale: i64) -> Option<i64> {
        self.exponent.checked_add(scale)?.checked_sub(i64::try_from(self.fraction.len()).ok()?)
    }
}

/// The number that `digits` make, times ten to the power of `power`, if it's a whole one. For at most 19 digits.
fn moved_u64(mut digits: impl Iterator<Item = u8>, power: i64) -> Option<i128> {
    let value = digits.try_fold(0_u64, |value, d| d.is_ascii_digit().then(|| value * 10 + u64::from(d - b'0')))?;
    if value == 0 {
        return Some(0);
    }
    let shift = u32::try_from(power.unsigned_abs()).ok()?;
    if power < 0 {
        let unit = 10_u64.checked_pow(shift)?;
        return value.is_multiple_of(unit).then(|| i128::from(value / unit));
    }
    match 10_u64.checked_pow(shift).and_then(|unit| value.checked_mul(unit)) {
        Some(value) => Some(value.into()),
        None => i128::from(value).checked_mul(10_i128.checked_pow(shift)?),
    }
}

/// [`moved_u64`] for any number of digits.
fn moved(digits: impl Iterator<Item = u8>, power: i64) -> Option<i128> {
    // Zeros at the end only move the point, so they are added once another digit follows.
    let (mut value, mut zeros) = (0_i128, 0_u32);
    for digit in digits {
        match digit {
            b'0' => zeros += u32::from(value != 0),
            b'1'..=b'9' => {
                value = value.checked_mul(10_i128.checked_pow(zeros + 1)?)?.checked_add(i128::from(digit - b'0'))?;
                zeros = 0;
            }
            _ => return None,
        }
    }
    if value == 0 {
        return Some(0);
    }
    let power = u32::try_from(power.checked_add(i64::from(zeros))?).ok()?;
    value.checked_mul(10_i128.checked_pow(power)?)
}

/// The first row whose value in `text` is rounded or cut off in `parsed`.
fn changed(text: &dyn Array, parsed: &ArrayRef) -> Result<Option<usize>, ArrowError> {
    let mut rows = values(text)?.enumerate();
    let mut first = |is_changed: &dyn Fn(usize, &str) -> bool| {
        rows.position(|(row, value)| value.is_some_and(|value| is_changed(row, value)))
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
        DataType::Date32 if values(text)?.flatten().any(|value| value.len() > "2026-01-05".len()) => {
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
/// So is a whole number with a point or an exponent, which is how programs write a float: the one after 123456784 is
/// "123456790.0" for many of them. Only digits can be an id, so they have to be exact, and what is too large doesn't
/// become infinite.
fn is_changed_float(text: &str, number: f64, bits: u32) -> bool {
    if number.is_infinite() {
        return text.bytes().any(|b| b.is_ascii_digit());
    }
    let text = text.trim_ascii();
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

#[cfg(test)]
mod tests {
    use arrow_array::{LargeStringArray, StringArray, StringViewArray};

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
                let out = cast_or_null(&out, &DataType::Utf8).unwrap();
                Some(out.as_string::<i32>().value(out.len() - 1).to_owned())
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
            ("1e3", decimal.clone(), "1000.00"),
            (" 48 ", decimal, "48.00"),
            (" 48", DataType::Int64, "48"),
            ("48.5 ", DataType::Float64, "48.5"),
            ("2026-01-05T00:00:00.1234560Z", MICROS, "2026-01-05T00:00:00.123456"),
            ("2026-01-05 02:00:00+02:00", MICROS, "2026-01-05T00:00:00"),
            ("2026-01-05", MICROS, "2026-01-05T00:00:00"),
            ("2026-01-05", DataType::Date32, "2026-01-05"),
            ("2026-01-05T00:00:00.000Z", DataType::Date32, "2026-01-05"),
            ("True", DataType::Boolean, "true"),
            ("0012", DataType::Int64, "12"),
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
            (" 9007199254740993", DataType::Float64),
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
    fn numbers_with_few_and_with_many_digits_are_read_alike() {
        for number in
            ["0", "0.00", "7", "1.5", "1.500", "1200", "1767571200000", "9999999999999999999", "12e3", "5e-1", "1a"]
        {
            for scale in [-20, -3, 0, 1, 3, 19, 30] {
                let long = format!("00000000000000000000{number}");
                assert_eq!(scaled(number, scale), scaled(&long, scale), "{number} times ten to the power of {scale}");
            }
        }
        assert_eq!(scaled("1767571200000.5", 3), Some(1_767_571_200_000_500));
        assert_eq!(scaled("9999999999999999999", 1), Some(99_999_999_999_999_999_990));
        assert_eq!(scaled("1", i64::MIN), None);
    }

    #[test]
    fn every_kind_of_text() {
        let numbers = ["12", "1.5", "7"];
        let kinds: [ArrayRef; 3] = [
            Arc::new(StringArray::from(numbers.to_vec())),
            Arc::new(LargeStringArray::from(numbers.to_vec())),
            Arc::new(StringViewArray::from(numbers.to_vec())),
        ];
        for text in kinds {
            let halves = parse(&text, &DataType::Float64).unwrap().unwrap();
            assert_eq!(halves.as_primitive::<Float64Type>().values(), &[12.0, 1.5, 7.0], "{}", text.data_type());
            assert_eq!(parse(&text, &DataType::Int64).unwrap(), Err(Misfit(1)), "{}", text.data_type());
        }
        assert!(parse(&Int64Array::from(vec![1]), &DataType::Int64).is_err());
        assert!(parse(&StringArray::from(vec!["a"]), &DataType::Utf8).is_err());
    }
}
