//! Which series each row is of, and its time. A series is named by the values of its key as JSON, and so is a
//! group of series, by those of the columns that they have in common.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use timelake::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use timelake::arrow::compute::{cast, concat_batches, interleave_record_batch};
use timelake::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, SchemaRef, TimeUnit};
use timelake::arrow::error::ArrowError;
use timelake::arrow::json::ReaderBuilder;
use timelake::arrow::row::{RowConverter, SortField};

use crate::decode::json_lines;

/// The name of the only series of a table without a series key.
const ONLY: &str = "{}";

/// The rows of several batches, counted through.
#[derive(Debug, Default)]
pub(super) struct Located {
    /// The series of each row, as a position in `names`.
    pub series: Vec<usize>,
    /// The series, each as a JSON object of the series key's columns: `{"site":"a","device":"b"}`.
    pub names: Vec<Arc<str>>,
    /// The time of each row (µs).
    pub times: Vec<Option<i64>>,
}

impl Located {
    /// The rows of `batches`, which have one schema: `keys` are the columns of the series key, and
    /// `time` is that of the time.
    pub(super) fn new(batches: &[RecordBatch], keys: &[usize], time: usize) -> Result<Self, ArrowError> {
        let mut times = vec![];
        for batch in batches {
            let micros = cast(batch.column(time), &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())))?;
            times.extend(cast(&micros, &DataType::Int64)?.as_primitive::<Int64Type>().iter());
        }
        let (series, names) = named(batches, keys)?;
        Ok(Self { series, names, times })
    }
}

/// For each row of `batches`, the position of its name among those that are returned with it. The names are made
/// of the columns `keys`.
pub(super) fn named(batches: &[RecordBatch], keys: &[usize]) -> Result<(Vec<usize>, Vec<Arc<str>>), ArrowError> {
    let count = batches.iter().map(RecordBatch::num_rows).sum();
    if count == 0 {
        return Ok((vec![], vec![]));
    }
    if keys.is_empty() {
        return Ok((vec![0; count], vec![ONLY.into()]));
    }
    let batches = batches.iter().map(|rows| widened(&rows.project(keys)?)).collect::<Result<Vec<_>, _>>()?;
    let fields = batches[0].schema_ref().fields().iter().map(|f| SortField::new(f.data_type().clone()));
    let converter = RowConverter::new(fields.collect())?;
    let (mut known, mut of_rows, mut firsts) = (HashMap::new(), Vec::with_capacity(count), vec![]);
    for (b, batch) in batches.iter().enumerate() {
        for (r, key) in converter.convert_columns(batch.columns())?.iter().enumerate() {
            let position = known.get(key.as_ref()).copied().unwrap_or_else(|| {
                known.insert(Box::<[u8]>::from(key.as_ref()), firsts.len());
                firsts.push((b, r));
                firsts.len() - 1
            });
            of_rows.push(position);
        }
    }
    // Each name is written out once, not with every row.
    Ok((of_rows, names(&interleave_record_batch(&batches.iter().collect::<Vec<_>>(), &firsts)?)?))
}

/// The widest type that Iceberg lets a column of the type `data_type` become. Names and events have the
/// values in it, so they stay the same when another engine widens a column of the series key.
pub(super) fn widest(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Int32 => DataType::Int64,
        DataType::Float32 => DataType::Float64,
        DataType::Decimal128(_, scale) => DataType::Decimal128(38, *scale),
        other => other.clone(),
    }
}

fn widened(rows: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let fields = rows.schema_ref().fields().iter();
    let fields = fields.map(|f| Field::new(f.name(), widest(f.data_type()), true)).collect::<Vec<_>>();
    let columns = rows.columns().iter().zip(&fields).map(|(column, field)| cast(column, field.data_type()));
    let columns = columns.collect::<Result<_, _>>()?;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
}

/// The values that `names` are made of, in the columns of `keys`, which have their widest types. A column that a name
/// doesn't have is null.
pub(super) fn values_of<'a>(
    names: impl IntoIterator<Item = &'a str>,
    keys: &SchemaRef,
) -> Result<Vec<ArrayRef>, ArrowError> {
    if keys.fields().is_empty() {
        return Ok(vec![]);
    }
    let mut decoder = ReaderBuilder::new(keys.clone()).build_decoder()?;
    let (mut lines, mut count) = (String::new(), 0);
    for name in names {
        lines.push_str(name);
        lines.push('\n');
        count += 1;
    }
    let mut rest = lines.as_bytes();
    let mut parts = vec![];
    while !rest.is_empty() {
        let read = decoder.decode(rest)?;
        rest = &rest[read..];
        parts.extend(decoder.flush()?);
    }
    let rows = concat_batches(keys, &parts)?;
    if rows.num_rows() != count {
        return Err(ArrowError::JsonError(format!("{} rows for {count} names of series", rows.num_rows())));
    }
    Ok(rows.columns().to_vec())
}

/// The columns of each of `rows` that have a number which JSON doesn't have: NaN, or an infinite one.
pub(super) fn without_numbers(rows: &RecordBatch) -> Result<BTreeMap<usize, Vec<usize>>, ArrowError> {
    let mut without_numbers: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (position, column) in rows.columns().iter().enumerate().filter(|(_, column)| column.data_type().is_floating()) {
        for (row, value) in cast(column, &DataType::Float64)?.as_primitive::<Float64Type>().iter().enumerate() {
            if value.is_some_and(|value| !value.is_finite()) {
                without_numbers.entry(row).or_default().push(position);
            }
        }
    }
    Ok(without_numbers)
}

/// A name for each of `rows`. NaN and infinite numbers are strings in it. JSON has no numbers for them, so they would be
/// missing, and the series would have the name of the one whose values are null.
fn names(rows: &RecordBatch) -> Result<Vec<Arc<str>>, ArrowError> {
    let mut names: Vec<Arc<str>> = json_lines(rows)?.lines().map(Arc::from).collect();
    for (row, positions) in without_numbers(rows)? {
        let mut columns = rows.slice(row, 1).columns().to_vec();
        for position in positions {
            columns[position] = cast(&columns[position], &DataType::Utf8)?;
        }
        let schema = rows.schema();
        let columns = schema.fields().iter().map(|field| field.name()).zip(columns);
        names[row] = json_lines(&RecordBatch::try_from_iter(columns)?)?.trim_end().into();
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{
        BinaryArray, Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array, StringArray, UInt64Array,
    };
    use timelake::arrow::compute::take;
    use timelake::arrow::datatypes::FieldRef;

    use super::*;

    #[test]
    fn rows_of_one_series_are_found_across_batches() {
        let schema = timelake::parse_schema("time:timestamptz, site:string, device:long").unwrap();
        let batch = |times: &[i64], sites: &[Option<&str>], devices: &[i64]| {
            let columns: Vec<ArrayRef> = vec![
                cast(&Int64Array::from(times.to_vec()), schema.field(0).data_type()).unwrap(),
                Arc::new(StringArray::from(sites.to_vec())),
                Arc::new(Int64Array::from(devices.to_vec())),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let batches = [batch(&[5, 6, 7], &[Some("a"), None, Some("a")], &[1, 1, 2]), batch(&[8], &[Some("a")], &[1])];
        let located = Located::new(&batches, &[1, 2], 0).unwrap();
        assert_eq!(located.series, [0, 1, 2, 0]);
        let names: Vec<&str> = located.names.iter().map(AsRef::as_ref).collect();
        assert_eq!(names, [r#"{"site":"a","device":1}"#, r#"{"device":1}"#, r#"{"site":"a","device":2}"#]);
        assert_eq!(located.times, [Some(5), Some(6), Some(7), Some(8)]);

        let one = Located::new(&batches, &[], 0).unwrap();
        assert_eq!((one.series, one.names.len()), (vec![0; 4], 1));
        assert_eq!(Located::new(&[batch(&[], &[], &[])], &[1], 0).unwrap().names.first(), None);
    }

    #[test]
    fn values_that_json_has_no_numbers_for_are_series_of_their_own() {
        let schema = timelake::parse_schema("time:timestamptz, site:string, channel:double").unwrap();
        let channels = [Some(1.5), None, Some(f64::NAN), Some(f64::INFINITY), Some(f64::NEG_INFINITY), Some(1e300)];
        let columns: Vec<ArrayRef> = vec![
            cast(&Int64Array::from(vec![1; 6]), schema.field(0).data_type()).unwrap(),
            Arc::new(StringArray::from(vec!["a"; 6])),
            Arc::new(Float64Array::from(channels.to_vec())),
        ];
        let located = Located::new(&[RecordBatch::try_new(schema, columns).unwrap()], &[1, 2], 0).unwrap();
        let channels: Vec<_> = located.names.iter().map(|name| name.strip_prefix(r#"{"site":"a""#).unwrap()).collect();
        let all = [r#","channel":1.5}"#, "}", r#","channel":"NaN"}"#, r#","channel":"inf"}"#, r#","channel":"-inf"}"#];
        assert_eq!(channels[..5], all);
        assert_eq!(located.names.len(), 6);
    }

    /// The state has only the names, and an event has the values as the table has them.
    #[test]
    fn the_values_of_a_name_are_those_it_was_made_of() {
        let text = "a:string, b:boolean, i:int, l:long, f:float, d:double, day:date, t:timestamp, tz:timestamptz, \
                    clock:time, u:uuid, x:binary, n:decimal(9,2)";
        let schema = timelake::parse_schema(text).unwrap();
        let column = |field: &FieldRef| -> ArrayRef {
            let texts = |values: [Option<&str>; 4]| -> ArrayRef { Arc::new(StringArray::from(values.to_vec())) };
            let of = match field.name().as_str() {
                "a" => texts([Some("x\"\n\u{e9}"), Some(""), None, Some("{}")]),
                "b" => texts([Some("true"), Some("false"), None, Some("true")]),
                "i" | "l" => texts([Some("-7"), Some("0"), None, Some("2147483647")]),
                "f" => texts([Some("0.1"), Some("NaN"), None, Some("-inf")]),
                "d" => texts([Some("0.30000000000000004"), Some("inf"), None, Some("1e300")]),
                "day" => texts([Some("2026-01-31"), Some("1969-12-31"), None, Some("2026-01-01")]),
                "t" => texts([Some("2026-01-31T01:02:03.000004"), Some("1969-12-31T23:59:59"), None, None]),
                "tz" => texts([Some("2026-01-31T01:02:03.000004Z"), Some("1969-12-31T23:59:59Z"), None, None]),
                "clock" => texts([Some("01:02:03.000004"), Some("00:00:00"), None, None]),
                "n" => texts([Some("1234567.89"), Some("-0.01"), None, Some("0")]),
                _ => {
                    let bytes = [Some([7_u8; 16]), Some([0; 16]), None, Some([255; 16])];
                    let bytes: BinaryArray = bytes.iter().map(|b| b.as_ref().map(<[u8; 16]>::as_slice)).collect();
                    Arc::new(bytes)
                }
            };
            cast(&of, field.data_type()).unwrap()
        };
        let columns: Vec<ArrayRef> = schema.fields().iter().map(column).collect();
        for (position, (field, column)) in schema.fields().iter().zip(&columns).enumerate() {
            let rows = RecordBatch::try_new(schema.clone(), columns.clone()).unwrap();
            let (of_rows, names) = named(&[rows], &[position]).unwrap();
            assert_eq!(of_rows.len(), 4);
            let wide = Field::new(field.name(), widest(field.data_type()), true);
            let keys = Arc::new(Schema::new(vec![wide.clone(), Field::new("other", DataType::Utf8, true)]));
            let values = values_of(names.iter().map(AsRef::as_ref), &keys).unwrap();
            let first = |name| of_rows.iter().position(|of_row| *of_row == name).unwrap() as u64;
            let firsts = UInt64Array::from_iter_values((0..names.len()).map(first));
            let expected = take(&cast(column, wide.data_type()).unwrap(), &firsts, None).unwrap();
            assert_eq!(&values[0], &expected, "{field}");
            assert_eq!(values[1].null_count(), names.len());
        }
    }

    #[test]
    fn a_wider_type_leaves_a_series_its_name() {
        let narrow: [ArrayRef; 3] = [
            Arc::new(Float32Array::from(vec![Some(0.1), None, Some(f32::NAN)])),
            Arc::new(Int32Array::from(vec![7; 3])),
            Arc::new(Decimal128Array::from(vec![15; 3]).with_precision_and_scale(4, 1).unwrap()),
        ];
        let wide = [DataType::Float64, DataType::Int64, DataType::Decimal128(20, 1)];
        let wide = narrow.iter().zip(wide).map(|(column, wide)| cast(column, &wide).unwrap());
        let [narrow, wide] = [narrow.to_vec(), wide.collect()].map(|columns| {
            let columns: Vec<ArrayRef> = columns;
            let rows = RecordBatch::try_from_iter(["a", "b", "c"].into_iter().zip(columns)).unwrap();
            named(&[rows], &[0, 1, 2]).unwrap().1
        });
        assert_eq!(narrow, wide);
        assert_eq!(narrow.iter().collect::<std::collections::BTreeSet<_>>().len(), 3);
    }
}
