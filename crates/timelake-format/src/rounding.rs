//! Rounding numbers to a decimal column's number of decimals (setting `round-decimals`).
//!
//! One rule for every number, however it arrives: half away from zero, on its decimal text. For a `double` or a `float`
//! that is the shortest text that reads back as the same number, which is what programs print: 2.675 becomes 2.68, though
//! the `double` is a little less than that. The engine, the WASM writer, the command line, and the ingestion all round
//! here.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef, Decimal128Array, RecordBatch};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};

use crate::Contract;
use crate::error::{WriteError, WriteResult};
use crate::text::{self, Misfit};

/// A column with the values of a table's decimal column.
#[derive(Clone, Debug)]
pub struct Rounded {
    /// The decimals.
    pub column: ArrayRef,
    /// How many of them aren't exactly the number that was given.
    pub changed: u64,
}

/// Whether a table with `contract` rounds the numbers of its column `name`, which has the type `to`. The series key is
/// never rounded, since that could make one series of two.
pub fn is_rounded(contract: &Contract, name: &str, to: &DataType) -> bool {
    contract.round_decimals && matches!(to, DataType::Decimal128(..)) && !contract.series_key.iter().any(|k| k == name)
}

/// The numbers of `column`, or their texts, as decimals of type `to`. `None` if `column` has nothing to round, such as
/// whole numbers and decimals that have no more digits after the point. [`Misfit`] is the first value that is no decimal
/// of that type, rounded or not: one that isn't a number, is infinite, or is too large.
///
/// ```
/// use std::sync::Arc;
///
/// use arrow_array::{Array, ArrayRef, Decimal128Array, Float64Array};
/// use arrow_schema::DataType;
/// use timelake_format::rounding::round;
///
/// let to = DataType::Decimal128(10, 2);
/// let values: ArrayRef = Arc::new(Float64Array::from(vec![2.675, -2.675, 21.5]));
/// let rounded = round(&values, &to)?.expect("all fit").expect("doubles");
/// let expected: ArrayRef = Arc::new(Decimal128Array::from(vec![268, -268, 2150]).with_precision_and_scale(10, 2)?);
/// assert_eq!(&rounded.column, &expected);
/// assert_eq!(rounded.changed, 2);
///
/// let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::NAN]));
/// assert_eq!(round(&values, &to)?.unwrap_err().0, 1);
/// # Ok::<(), arrow_schema::ArrowError>(())
/// ```
pub fn round(column: &ArrayRef, to: &DataType) -> Result<Result<Option<Rounded>, Misfit>, ArrowError> {
    let DataType::Decimal128(precision, scale) = *to else { return Ok(Ok(None)) };
    let decimals = i32::from(scale);
    let units: Box<dyn Iterator<Item = Option<Units>> + '_> = match column.data_type() {
        DataType::Dictionary(_, values) => return round(&cast(column, values)?, to),
        DataType::Float16 => return round(&cast(column, &DataType::Float32)?, to),
        DataType::Float32 => {
            Box::new(column.as_primitive::<Float32Type>().iter().map(move |v| v.map(|v| of_f32(v, decimals))))
        }
        DataType::Float64 => {
            Box::new(column.as_primitive::<Float64Type>().iter().map(move |v| v.map(|v| of_f64(v, decimals))))
        }
        DataType::Decimal128(_, given) if *given > scale => {
            let digits = u32::from(given.abs_diff(scale));
            let values = column.as_primitive::<Decimal128Type>().iter();
            Box::new(values.map(move |v| v.map(|v| Some(without_digits(v, digits)))))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            Box::new(text::values(column)?.map(move |v| v.map(|v| text::rounded(v, scale.into()))))
        }
        _ => return Ok(Ok(None)),
    };
    let limit = 10_i128.pow(precision.into()).unsigned_abs();
    let mut changed = 0;
    let mut out = Vec::with_capacity(column.len());
    for (row, value) in units.enumerate() {
        out.push(match value {
            None => None,
            Some(Some((number, is_exact))) if number.unsigned_abs() < limit => {
                changed += u64::from(!is_exact);
                Some(number)
            }
            Some(_) => return Ok(Err(Misfit(row))),
        });
    }
    let column = Arc::new(Decimal128Array::from(out).with_precision_and_scale(precision, scale)?);
    Ok(Ok(Some(Rounded { column, changed })))
}

/// `batches` for a table with this `schema` and `contract`, with the numbers for its decimal columns rounded, and how
/// many that changed. Without `round-decimals`, they stay as they are. So do decimals inside of structs, lists, and maps.
pub fn round_batches<'b>(
    batches: &'b [RecordBatch],
    schema: &SchemaRef,
    contract: &Contract,
) -> WriteResult<(Cow<'b, [RecordBatch]>, u64)> {
    if !contract.round_decimals {
        return Ok((Cow::Borrowed(batches), 0));
    }
    let mut changed = 0;
    let rounded = batches.iter().map(|batch| {
        let (batch, n) = round_batch(batch, schema, contract)?;
        changed += n;
        Ok(batch)
    });
    let rounded = rounded.collect::<WriteResult<Vec<_>>>()?;
    Ok((Cow::Owned(rounded), changed))
}

/// [`round_batches`] for one batch.
pub fn round_batch(batch: &RecordBatch, schema: &SchemaRef, contract: &Contract) -> WriteResult<(RecordBatch, u64)> {
    let given = batch.schema();
    let (mut fields, mut columns) = (given.fields().to_vec(), batch.columns().to_vec());
    let mut changed = 0;
    for (field, column) in fields.iter_mut().zip(&mut columns) {
        let name = field.name().clone();
        let Ok(to) = schema.field_with_name(&name).map(Field::data_type) else { continue };
        if !is_rounded(contract, &name, to) {
            continue;
        }
        let rounded = round(column, to)?.map_err(|Misfit(row)| {
            let text = cast(&column.slice(row, 1), &DataType::Utf8);
            let value = text.as_ref().map_or("a value", |text| text.as_string::<i32>().value(0));
            WriteError::invalid(format!("column {name:?}: {value} can't be rounded to {to}, the table's type"))
        });
        if let Some(rounded) = rounded? {
            changed += rounded.changed;
            *field = Arc::new(Field::new(name, rounded.column.data_type().clone(), field.is_nullable()));
            *column = rounded.column;
        }
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, given.metadata().clone()));
    Ok((RecordBatch::try_new(schema, columns)?, changed))
}

/// A number in units of the last decimal, and whether it is exactly the one that was given. `None` if that wasn't finite,
/// or has too many digits for 128 bits.
type Units = Option<(i128, bool)>;

fn of_f64(value: f64, decimals: i32) -> Units {
    by_arithmetic(value, decimals, f64::EPSILON, |back| back.to_bits() == value.to_bits())
        .or_else(|| text::rounded(&format!("{value:e}"), decimals.into()))
}

fn of_f32(value: f32, decimals: i32) -> Units {
    #[expect(clippy::cast_possible_truncation, reason = "compared as a `float`, which the value is")]
    let is_same = |back: f64| (back as f32).to_bits() == value.to_bits();
    by_arithmetic(value.into(), decimals, f32::EPSILON.into(), is_same)
        .or_else(|| text::rounded(&format!("{value:e}"), decimals.into()))
}

/// The powers of ten that a `double` holds exactly.
const EXACT_POWERS: std::ops::RangeInclusive<i32> = 0..=22;

/// Below this, a `double` holds whole numbers and their halves exactly.
const EXACT_HALVES: f64 = 1e15;

/// What rounding the text of `value` gives, without making the text, which takes several times as long. `None` near the
/// middle between two results, where only the text tells: it is up to half an `epsilon` (relative) away from the value,
/// and the product here is, too.
fn by_arithmetic(value: f64, decimals: i32, epsilon: f64, is_same: impl Fn(f64) -> bool) -> Units {
    let unit = EXACT_POWERS.contains(&decimals).then(|| 10_f64.powi(decimals))?;
    let units = value * unit;
    let from_middle = (units.abs().fract() - 0.5).abs();
    // Neither is true of NaN.
    if units.abs() < EXACT_HALVES && from_middle > units.abs() * 2.0 * epsilon {
        let number = units.round();
        #[expect(clippy::cast_possible_truncation, reason = "a whole number that is small enough")]
        return Some((number as i128, is_same(number / unit)));
    }
    None
}

/// `number` without its last `digits`, rounded half away from zero, and whether they were all zeros.
fn without_digits(number: i128, digits: u32) -> (i128, bool) {
    let Some(unit) = 10_i128.checked_pow(digits) else { return (0, number == 0) };
    let (whole, rest) = (number / unit, number % unit);
    let is_up = rest.unsigned_abs() >= unit.unsigned_abs() / 2;
    (if is_up { whole + number.signum() } else { whole }, rest == 0)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::{Float32Array, Float64Array, Int64Array, StringArray};

    use super::*;

    /// The cases that the engine, the TypeScript writer, and the ingestion have to round alike: a number, the decimals of
    /// a column of 18 digits, and the value there, or nothing if there can't be one.
    fn cases() -> Vec<(String, i8, Option<String>)> {
        let cases = include_str!("../../../fixtures/rounding.csv").lines().skip(1);
        let case = |line: &str| {
            let [number, scale, rounded] = line.split(',').collect::<Vec<_>>()[..] else { panic!("{line}") };
            (number.to_string(), scale.parse().unwrap(), Some(rounded.to_string()).filter(|r| !r.is_empty()))
        };
        cases.map(case).collect()
    }

    #[test]
    fn numbers_and_their_texts_round_alike() {
        for (number, scale, expected) in cases() {
            let to = DataType::Decimal128(18, scale);
            let double: ArrayRef = Arc::new(Float64Array::from(vec![number.parse::<f64>().unwrap()]));
            let text: ArrayRef = Arc::new(StringArray::from(vec![number.as_str()]));
            for column in [double, text] {
                let rounded = round(&column, &to).unwrap().ok().map(|rounded| {
                    let column = rounded.unwrap().column;
                    column.as_primitive::<Decimal128Type>().value_as_string(0)
                });
                assert_eq!(rounded, expected, "{number} {scale} {}", column.data_type());
            }
        }
    }

    /// The fast way gives what the text does, on numbers near the middle, too.
    #[test]
    fn arithmetic_rounds_as_the_text_does() {
        let mut seed = 1_u64;
        let mut random = || {
            // An xorshift generator (Marsaglia, 2003): the same numbers in every run.
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..100_000 {
            let decimals = i32::try_from(random() % 7).unwrap();
            let digits = i32::try_from(random() % 12).unwrap();
            #[expect(clippy::cast_precision_loss, reason = "any number will do")]
            let mut whole = |below: u64| (random() % below) as f64;
            let number = whole(1_000_000_000_000) / 10_f64.powi(digits);
            // Halves of the last decimal, and the numbers next to them.
            let half = (whole(1_000_000_000) + 0.5) / 10_f64.powi(decimals);
            for value in [number, half, half.next_up(), half.next_down(), f64::from_bits(random())] {
                let by_text = text::rounded(&format!("{value:e}"), decimals.into());
                assert_eq!(of_f64(value, decimals), by_text, "{value:e} {decimals}");
                assert_eq!(of_f64(-value, decimals), by_text.map(|(n, exact)| (-n, exact)), "-{value:e} {decimals}");
                #[expect(clippy::cast_possible_truncation, reason = "any `float` will do")]
                let float = value as f32;
                let by_text = text::rounded(&format!("{float:e}"), decimals.into());
                assert_eq!(of_f32(float, decimals), by_text, "{float:e} {decimals}");
            }
        }
    }

    fn rounding(series_key: &str) -> Contract {
        let properties = [(crate::property::ROUND_DECIMALS, "true"), (crate::property::SERIES_KEY, series_key)];
        Contract::from_properties(&HashMap::from(properties.map(|(k, v)| (k.to_string(), v.to_string())))).unwrap()
    }

    #[test]
    fn only_decimal_columns_change() {
        let decimal = |p, s| DataType::Decimal128(p, s);
        let table = Arc::new(Schema::new(vec![
            Field::new("key", decimal(9, 1), true),
            Field::new("price", decimal(9, 1), true),
            Field::new("finer", decimal(9, 1), true),
            Field::new("whole", decimal(9, 1), true),
            Field::new("value", DataType::Float64, true),
        ]));
        let doubles = || Arc::new(Float64Array::from(vec![Some(1.25), None, Some(-1.04)])) as ArrayRef;
        let tenths = |units: Vec<Option<i128>>| {
            Arc::new(Decimal128Array::from(units).with_precision_and_scale(9, 1).unwrap()) as ArrayRef
        };
        let finer = Decimal128Array::from(vec![1_250, 1_249, -1_250]).with_precision_and_scale(9, 3).unwrap();
        let whole: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let given = RecordBatch::try_from_iter_with_nullable([
            ("key", doubles(), true),
            ("price", doubles(), true),
            ("finer", Arc::new(finer) as ArrayRef, true),
            ("whole", whole.clone(), true),
            ("value", doubles(), true),
        ])
        .unwrap();
        let (rounded, changed) = round_batch(&given, &table, &rounding("key")).unwrap();
        assert_eq!(rounded.column(0), &doubles(), "the series key");
        assert_eq!(rounded.column(1), &tenths(vec![Some(13), None, Some(-10)]));
        assert_eq!(rounded.column(2), &tenths(vec![Some(13), Some(12), Some(-13)]));
        assert_eq!((rounded.column(3), rounded.column(4)), (&whole, &doubles()));
        assert_eq!(changed, 5);

        let off = Contract::from_properties(&HashMap::new()).unwrap();
        let batches = [given];
        let (same, changed) = round_batches(&batches, &table, &off).unwrap();
        assert_eq!((&*same, changed), (&batches[..], 0));
    }

    #[test]
    fn an_error_names_the_value() {
        let table = Arc::new(Schema::new(vec![Field::new("price", DataType::Decimal128(4, 2), true)]));
        for (value, text) in [(f64::NAN, "NaN"), (f64::INFINITY, "inf"), (99.995, "99.995")] {
            let given: ArrayRef = Arc::new(Float64Array::from(vec![1.0, value]));
            let given = RecordBatch::try_from_iter_with_nullable([("price", given, true)]).unwrap();
            let error = round_batch(&given, &table, &rounding("")).unwrap_err().to_string();
            let expected = format!("column \"price\": {text} can't be rounded to Decimal128(4, 2), the table's type");
            assert!(error.contains(&expected), "{error}");
        }
    }

    #[test]
    fn a_float_rounds_by_its_own_text() {
        // As a `double`, the first `float` is a little more than 0.15, and the second a little less than 1.05.
        let given: ArrayRef = Arc::new(Float32Array::from(vec![0.15, 1.05, 0.1]));
        let rounded = round(&given, &DataType::Decimal128(5, 1)).unwrap().unwrap().unwrap();
        assert_eq!(rounded.column.as_primitive::<Decimal128Type>().values()[..], [2, 11, 1]);
        assert_eq!(rounded.changed, 2);
    }
}
