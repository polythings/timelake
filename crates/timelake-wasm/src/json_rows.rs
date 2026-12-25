//! The rows of an append from JavaScript objects, which arrive as JSON.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use arrow_select::zip::zip;
use timelake_format::error::{WriteError, WriteResult};
use timelake_format::text;

/// JSON rows decoded into one batch at a time.
const BATCH_ROWS: usize = 8 * 1024;

/// Rows from newline-delimited JSON objects, for a table with this `schema`. Whole numbers, decimals,
/// times, and dates stay the text that JSON has, since aligning the rows with the table reads that
/// exactly or errs. A time that is a number is in milliseconds, as in JavaScript. Every column is
/// nullable here (the table's own nullability is checked when the rows are aligned), and the insertion
/// time is left to the writer.
pub(crate) fn rows_from_json(json: &str, schema: &SchemaRef) -> WriteResult<Vec<RecordBatch>> {
    let fields = schema.fields().iter().map(|f| Field::new(f.name(), decoded(f.data_type(), DataType::Utf8), true));
    let unfit = |e: ArrowError| WriteError::invalid(format!("rows don't fit the table: {e}"));
    // Strict: a column the table doesn't have is an error, not silently dropped.
    let mut decoder = arrow_json::ReaderBuilder::new(Arc::new(Schema::new(fields.collect::<Vec<_>>())))
        .with_strict_mode(true)
        .with_coerce_primitive(true)
        .with_batch_size(BATCH_ROWS)
        .build_decoder()
        .map_err(unfit)?;
    let (mut rest, mut out) = (json.as_bytes(), vec![]);
    loop {
        let read = decoder.decode(rest).map_err(unfit)?;
        rest = &rest[read..];
        if let Some(batch) = decoder.flush().map_err(unfit)? {
            out.push(with_times(&batch, schema)?);
        }
        if read == 0 {
            return Ok(out);
        }
    }
}

/// The type a column of type `to` is decoded as, with `times` for a timestamp.
fn decoded(to: &DataType, times: DataType) -> DataType {
    // Inside of a list, a struct, or a map, times have no more than milliseconds.
    let inside = |field: &FieldRef| {
        let times = DataType::Timestamp(TimeUnit::Millisecond, None);
        Arc::new(field.as_ref().clone().with_data_type(decoded(field.data_type(), times)))
    };
    match to {
        DataType::Int32 | DataType::Int64 | DataType::Decimal128(..) | DataType::Date32 => DataType::Utf8,
        DataType::Timestamp(..) => times,
        DataType::List(element) => DataType::List(inside(element)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(inside).collect()),
        DataType::Map(entry, sorted) => DataType::Map(inside(entry), *sorted),
        other => other.clone(),
    }
}

/// `batch` with the numbers among its times as times.
fn with_times(batch: &RecordBatch, schema: &SchemaRef) -> WriteResult<RecordBatch> {
    let columns = batch.columns().iter().zip(schema.fields()).map(|(column, field)| match field.data_type() {
        DataType::Timestamp(..) => from_millis(column),
        _ => Ok(column.clone()),
    });
    let columns = columns.collect::<Result<Vec<_>, _>>()?;
    let fields = schema.fields().iter().zip(&columns).map(|(f, c)| Field::new(f.name(), c.data_type().clone(), true));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields.collect::<Vec<_>>())), columns)?)
}

/// The text of times, in which numbers are milliseconds since the epoch: as times if they all are, else as the text
/// of times.
fn from_millis(column: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let micros = column.as_string::<i32>().iter().map(|v| v.and_then(|v| i64::try_from(text::scaled(v, 3)?).ok()));
    let micros = micros.collect::<Int64Array>();
    if micros.null_count() == micros.len() {
        return Ok(column.clone());
    }
    let is_number = arrow_arith::boolean::is_not_null(&micros)?;
    let times: ArrayRef = Arc::new(TimestampMicrosecondArray::new(micros.values().clone(), micros.nulls().cloned()));
    if micros.null_count() == column.null_count() {
        return Ok(times);
    }
    zip(&is_number, &cast(&times, &DataType::Utf8)?, column)
}

#[cfg(test)]
mod tests {
    use timelake_format::rows::align_batch;

    use super::*;

    const MICROS: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

    /// What an append of rows with these values in the column `v`, of type `to`, stores.
    fn stored(to: &DataType, values: &[&str]) -> Result<Vec<String>, String> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", to.clone(), true)]));
        let json = values.iter().map(|value| format!("{{\"v\":{value}}}")).collect::<Vec<_>>().join("\n");
        let rows = rows_from_json(&json, &schema).map_err(|e| e.to_string())?;
        let rows = align_batch(&rows[0], &schema).map_err(|e| e.to_string())?;
        let shown = cast(rows.column(0), &DataType::Utf8).unwrap();
        Ok(shown.as_string::<i32>().iter().map(|v| v.unwrap_or("null").to_owned()).collect())
    }

    #[test]
    fn values_are_stored_as_they_are() {
        let decimal = DataType::Decimal128(10, 2);
        for (to, value, expected) in [
            (DataType::Int64, "9007199254740993", "9007199254740993"),
            (DataType::Int64, "1e3", "1000"),
            (DataType::Int32, "\"12\"", "12"),
            (decimal.clone(), "1.5", "1.50"),
            (decimal, "\"99999999.99\"", "99999999.99"),
            (DataType::Float64, "0.1", "0.1"),
            (DataType::Float32, "0.1", "0.1"),
            (DataType::Boolean, "true", "true"),
            (DataType::Date32, "\"2026-01-05\"", "2026-01-05"),
            (DataType::Date32, "\"2026-01-05T00:00:00.000Z\"", "2026-01-05"),
            (MICROS, "\"2026-01-05T13:00:00.123456Z\"", "2026-01-05T13:00:00.123456"),
            (MICROS, "1767571200000", "2026-01-05T00:00:00"),
            (MICROS, "1767571200000.5", "2026-01-05T00:00:00.000500"),
            (DataType::Utf8, "\"a\"", "a"),
            (DataType::Utf8, "5", "5"),
        ] {
            assert_eq!(stored(&to, &[value, "null"]), Ok(vec![expected.into(), "null".into()]), "{value} as {to}");
        }
        let mixed = stored(&MICROS, &["1000", "\"1970-01-01T00:00:02.000003Z\"", "null", "-1"]);
        assert_eq!(
            mixed.unwrap(),
            ["1970-01-01T00:00:01", "1970-01-01T00:00:02.000003", "null", "1969-12-31T23:59:59.999"]
        );
    }

    #[test]
    fn a_value_that_would_change_is_an_error() {
        for (to, value) in [
            (DataType::Int64, "1.7"),
            (DataType::Int32, "3000000000"),
            (DataType::Decimal128(10, 2), "1.239"),
            (DataType::Decimal128(10, 2), "\"1.239\""),
            (DataType::Date32, "\"2026-01-05T13:00:00Z\""),
            (MICROS, "\"2026-01-05T13:00:00.1234567Z\""),
            (MICROS, "0.0001"),
        ] {
            let error = stored(&to, &["null", value]).unwrap_err();
            assert!(error.contains("column \"v\"") && error.contains("can't be stored"), "{value} as {to}: {error}");
        }
        assert!(stored(&DataType::Boolean, &["\"true\""]).is_err());
    }

    /// Whole numbers in a list are exact, too, and times in one are milliseconds.
    #[test]
    fn values_inside_of_a_list() {
        let list = |of| DataType::List(Arc::new(Field::new("element", of, true)));
        assert_eq!(stored(&list(DataType::Int64), &["[1, 9007199254740993]"]).unwrap(), ["[1, 9007199254740993]"]);
        assert!(stored(&list(DataType::Int64), &["[1.7]"]).is_err());
        for time in ["1000", "\"1970-01-01T00:00:01Z\""] {
            assert_eq!(stored(&list(MICROS), &[&format!("[{time}]")]).unwrap(), ["[1970-01-01T00:00:01]"]);
        }
    }
}
