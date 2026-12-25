//! The rows of an append from JavaScript objects, which arrive as JSON.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, MapArray, RecordBatch, StructArray, TimestampMicrosecondArray,
};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_json::ReaderBuilder;
use arrow_json::reader::Decoder;
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Schema, SchemaRef};
use arrow_select::nullif::nullif;
use arrow_select::zip::zip;
use timelake_format::error::{WriteError, WriteResult};
use timelake_format::rows::convert;
use timelake_format::text;

/// JSON rows decoded into one batch at a time.
const BATCH_ROWS: usize = 8 * 1024;

/// Rows from newline-delimited JSON objects, for a table with this `schema`. Whole numbers, decimals,
/// times, and dates stay the text that JSON has, since aligning the rows with the table reads that
/// exactly or errs. A time that is a number is in milliseconds, as in JavaScript; a number in quotes is
/// none. Every column is nullable here (the table's own nullability is checked when the rows are
/// aligned), and the insertion time is left to the writer.
pub(crate) fn rows_from_json(json: &str, schema: &SchemaRef) -> WriteResult<Vec<RecordBatch>> {
    let nullable = |field: &FieldRef| Arc::new(field.as_ref().clone().with_nullable(true));
    let fields: Vec<FieldRef> = schema.fields().iter().map(nullable).collect();
    let unfit = |e: ArrowError| WriteError::invalid(format!("rows don't fit the table: {e}"));
    let as_text = fields.iter().map(decoded).collect();
    // Strict: a column the table doesn't have is an error, not silently dropped.
    let mut decoder = decoder(as_text).with_strict_mode(true).build_decoder().map_err(unfit)?;
    let (mut rest, mut out) = (json, vec![]);
    loop {
        let (read, batch) = decode(&mut decoder, rest).map_err(unfit)?;
        let (rows, others) = rest.split_at(read);
        rest = others;
        if let Some(batch) = batch {
            out.push(with_times(&batch, &fields, rows)?);
        }
        if read == 0 {
            return Ok(out);
        }
    }
}

fn decoder(fields: Vec<FieldRef>) -> ReaderBuilder {
    ReaderBuilder::new(Arc::new(Schema::new(fields))).with_coerce_primitive(true).with_batch_size(BATCH_ROWS)
}

/// The next batch, and how many bytes it is.
fn decode(decoder: &mut Decoder, json: &str) -> Result<(usize, Option<RecordBatch>), ArrowError> {
    let read = decoder.decode(json.as_bytes())?;
    Ok((read, decoder.flush()?))
}

/// The field that `to` is decoded as.
fn decoded(to: &FieldRef) -> FieldRef {
    let as_type = match to.data_type() {
        DataType::Int32 | DataType::Int64 | DataType::Decimal128(..) | DataType::Date32 | DataType::Timestamp(..) => {
            DataType::Utf8
        }
        DataType::List(element) => DataType::List(decoded(element)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(decoded).collect()),
        DataType::Map(entry, sorted) => DataType::Map(decoded(entry), *sorted),
        other => other.clone(),
    };
    typed(to, &as_type)
}

fn typed(field: &FieldRef, as_type: &DataType) -> FieldRef {
    Arc::new(field.as_ref().clone().with_data_type(as_type.clone()))
}

/// `batch`, whose columns become the `fields`, with the numbers among its times as times. `rows` is the JSON that it
/// was decoded from.
fn with_times(batch: &RecordBatch, fields: &[FieldRef], rows: &str) -> WriteResult<RecordBatch> {
    let (fields, columns) = each_from_millis(batch.columns(), fields, None)?;
    check_quotes(rows, &fields)?;
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

type Columns = (Vec<FieldRef>, Vec<ArrayRef>);

/// Each of the `columns` as [`from_millis`] gives it, and its field. `name` is the table's column that they are in, if
/// they aren't columns of it themselves.
fn each_from_millis(columns: &[ArrayRef], to: &[FieldRef], name: Option<&str>) -> WriteResult<Columns> {
    let columns = columns.iter().zip(to).map(|(column, to)| {
        let column = from_millis(column, to, name.unwrap_or(to.name()))?;
        Ok((typed(to, column.data_type()), column))
    });
    columns.collect()
}

/// `column`, which becomes `to`, with the text of its times as times where numbers are among them: those are
/// milliseconds since the epoch. An error is about the table's column `name`.
fn from_millis(column: &ArrayRef, to: &FieldRef, name: &str) -> WriteResult<ArrayRef> {
    let nulls = || column.nulls().cloned();
    Ok(match to.data_type() {
        DataType::Timestamp(..) => {
            let micros = column.as_string::<i32>().iter().map(|v| v.and_then(micros_of)).collect::<Int64Array>();
            if micros.null_count() == micros.len() {
                return Ok(column.clone());
            }
            let is_number = arrow_arith::boolean::is_not_null(&micros)?;
            let times = TimestampMicrosecondArray::new(micros.values().clone(), micros.nulls().cloned());
            // Strict, as nanoseconds end in the year 2262.
            let strict = CastOptions { safe: false, ..CastOptions::default() };
            let times = cast_with_options(&times, to.data_type(), &strict)
                .map_err(|e| WriteError::invalid(format!("column {name:?}: {e}")))?;
            if micros.null_count() == column.null_count() {
                return Ok(times);
            }
            let to = Field::new(name, to.data_type().clone(), true);
            zip(&is_number, &times, &convert(&nullif(column, &is_number)?, &to)?)?
        }
        DataType::List(element) => {
            let list = column.as_list::<i32>();
            let values = from_millis(list.values(), element, name)?;
            Arc::new(ListArray::try_new(typed(element, values.data_type()), list.offsets().clone(), values, nulls())?)
        }
        DataType::Struct(fields) => {
            let (fields, columns) = each_from_millis(column.as_struct().columns(), fields, Some(name))?;
            Arc::new(StructArray::try_new_with_length(fields.into(), columns, nulls(), column.len())?)
        }
        DataType::Map(entry, sorted) => {
            let map = column.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let entries = from_millis(&entries, entry, name)?;
            let entry = typed(entry, entries.data_type());
            Arc::new(MapArray::try_new(entry, map.offsets().clone(), entries.as_struct().clone(), nulls(), *sorted)?)
        }
        _ => column.clone(),
    })
}

/// The microseconds of a number of milliseconds.
fn micros_of(millis: &str) -> Option<i64> {
    i64::try_from(text::scaled(millis, 3)?).ok()
}

/// An error if a time in `rows` is a number in quotes: as text, it is the same as one without them. `fields` have a
/// time where numbers were found.
fn check_quotes(rows: &str, fields: &[FieldRef]) -> WriteResult<()> {
    let times: Vec<_> = fields.iter().filter(|field| decoded(field) != **field).cloned().collect();
    let is_number = |text: &str| {
        let value = text.split('"').next().unwrap_or_default();
        value.starts_with(|c: char| c.is_ascii_digit() || " +-.\\".contains(c))
            && (value.contains('\\') || micros_of(value).is_some())
    };
    // Most rows have no such value in any column.
    if times.is_empty() || !rows.match_indices('"').any(|(at, quote)| is_number(&rows[at + quote.len()..])) {
        return Ok(());
    }
    // Decoded as a time, it isn't one.
    let checked = decoder(times).build_decoder().and_then(|mut decoder| decode(&mut decoder, rows));
    checked.map(drop).map_err(|e| {
        WriteError::invalid(format!("rows don't fit the table: {e} (a time as a number of milliseconds has no quotes)"))
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::types::TimestampMicrosecondType;
    use arrow_cast::display::{ArrayFormatter, FormatOptions};
    use arrow_schema::{Field, TimeUnit};
    use timelake_format::rows::{UTC, align_batch};

    use super::*;

    const MICROS: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

    /// What an append of rows with these values in the column `v`, of type `to`, stores.
    fn stored(to: &DataType, values: &[&str]) -> Result<Vec<String>, String> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", to.clone(), true)]));
        let json = values.iter().map(|value| format!("{{\"v\":{value}}}")).collect::<Vec<_>>().join("\n");
        let rows = rows_from_json(&json, &schema).map_err(|e| e.to_string())?;
        let rows = align_batch(&rows[0], &schema).map_err(|e| e.to_string())?;
        let options = FormatOptions::new().with_null("null");
        let shown = ArrayFormatter::try_new(rows.column(0), &options).unwrap();
        Ok((0..rows.num_rows()).map(|row| shown.value(row).to_string()).collect())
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
        // What such a number counts isn't known: seconds as text are common, too.
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()));
        let others = ["1000", "null", "\"1970-01-01T00:00:02Z\""];
        assert_eq!(stored(&utc, &others).unwrap(), ["1970-01-01T00:00:01Z", "null", "1970-01-01T00:00:02Z"]);
        for value in ["\"1767571200\"", "\"2026\"", "\" 1767571200000 \"", "\"\\t1e3\"", "\"-0.5\"", "\"\\u0031\""] {
            for to in [&MICROS, &utc] {
                assert!(stored(to, &[value]).unwrap_err().contains("'v'"), "{value}");
                let error = stored(to, &[others[0], others[1], others[2], value]).unwrap_err();
                assert!(error.contains("'v'") && error.contains("no quotes"), "{value}: {error}");
            }
        }
    }

    /// A column inside of a struct, and text, may have what a time with the same name may not.
    #[test]
    fn a_number_in_quotes_is_only_refused_for_the_time() {
        let v = |of| Field::new("v", of, true);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Struct(vec![v(DataType::Utf8)].into()), true),
            v(MICROS),
        ]));
        let row = r#"{"s":{"v":"5"},"v":1000}"#;
        let several = [row, r#"{"s":{"v":"\"v\":\"5\""},"v":null}"#, row].join("\n");
        assert_eq!(rows_from_json(&several, &schema).unwrap()[0].num_rows(), 3);
        assert!(rows_from_json(&format!("{several}\n{}", r#"{"v":"5"}"#), &schema).is_err());

        // Nor is a text or a key that looks like the time.
        let text = |name: &str| Field::new(name, DataType::Utf8, true);
        let schema = Arc::new(Schema::new(vec![text("note"), text("a\"time"), Field::new("time", MICROS, true)]));
        for row in [r#"{"note":"\"time\":\"1\"","time":5}"#, r#"{"a\"time":"1","time":5}"#, r#"{"note":"\\","time":5}"#]
        {
            assert_eq!(rows_from_json(row, &schema).unwrap()[0].num_rows(), 1, "{row}");
            let quoted = row.replace(":5}", ":\"5\"}");
            assert!(rows_from_json(&format!("{row}\n{quoted}"), &schema).is_err(), "{quoted}");
        }
    }

    /// Inside of a list, a struct, or a map, a value is as exact, and a number for a time is milliseconds, too.
    #[test]
    fn values_inside_of_others() {
        let field = |name, of| Arc::new(Field::new(name, of, true));
        let list = |of| DataType::List(field("element", of));
        assert_eq!(stored(&list(DataType::Int64), &["[1, 9007199254740993]"]).unwrap(), ["[1, 9007199254740993]"]);
        assert!(stored(&list(DataType::Int64), &["[1.7]"]).is_err());

        let entries = [Arc::new(Field::new("key", DataType::Utf8, false)), field("value", MICROS)];
        let entries = Arc::new(Field::new("entries", DataType::Struct(entries.into_iter().collect()), false));
        for (to, before, after) in [
            (list(MICROS), "[", "]"),
            (list(list(MICROS)), "[null, [], [null, ", "]]"),
            (DataType::Struct([field("t", MICROS), field("n", DataType::Int64)].into_iter().collect()), "{\"t\":", "}"),
            (DataType::Map(entries, false), "{\"a\":", "}"),
        ] {
            let of = |value: &str| format!("{before}{value}{after}");
            let iso = of("\"1970-01-01T00:00:01.000001Z\"");
            let stored = |values: &[&str]| stored(&to, values);
            let exact = stored(&["null", &iso]).unwrap();
            assert!(exact[1].contains("1970-01-01T00:00:01.000001"), "{exact:?}");
            assert_eq!(stored(&[&of("1000.001"), "null", &iso]).unwrap(), [&exact[1], "null", &exact[1]]);
            for others in [&[][..], &["null", &of("1000")]] {
                let too_exact = of("\"1970-01-01T00:00:01.0000001Z\"");
                let error = stored(&[others, &[&too_exact]].concat()).unwrap_err();
                assert!(error.contains("column \"v\"") && error.contains("01.0000001Z"), "{error}");
            }
            assert!(stored(&[&of("\"1000\"")]).is_err());
            assert!(stored(&["null", &of("1000"), &of("\"1000\"")]).is_err());
        }
    }

    /// The largest time has no text, but it can be beside one that is text.
    #[test]
    fn times_as_far_as_they_go() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", MICROS, true)]));
        let rows = "{\"v\":9223372036854775.807}\n{\"v\":\"1970-01-01T00:00:00.000001Z\"}";
        let rows = align_batch(&rows_from_json(rows, &schema).unwrap()[0], &schema).unwrap();
        assert_eq!(rows.column(0).as_primitive::<TimestampMicrosecondType>().values(), &[i64::MAX, 1]);
        assert!(stored(&MICROS, &["9223372036854775.808"]).is_err());
        // Nanoseconds end in 2262.
        let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
        assert_eq!(stored(&nanos, &["1000", "null"]).unwrap(), ["1970-01-01T00:00:01", "null"]);
        assert!(stored(&nanos, &["1000", "9007199254740991"]).unwrap_err().contains("column \"v\""));
    }
}
