//! What the text of a CSV file looks like: whether it is only a number by its looks, and as what it is guessed.

use timelake::arrow::array::{ArrayRef, AsArray, StringArray};
use timelake::arrow::compute::cast;
use timelake::arrow::datatypes::DataType;
use timelake::arrow::error::ArrowError;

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
