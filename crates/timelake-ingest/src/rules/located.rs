//! Which series each row is of, and its time.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use timelake::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use timelake::arrow::compute::{cast, interleave_record_batch};
use timelake::arrow::datatypes::{DataType, Float64Type, Int64Type, TimeUnit};
use timelake::arrow::error::ArrowError;
use timelake::arrow::row::{RowConverter, SortField};

use crate::decode::json_lines;

/// The name of the only series of a table without a series key.
const ONLY: &str = "{}";

/// The rows of several batches, counted through.
#[derive(Debug, Default)]
pub(super) struct Located {
    /// The series of each row, as a position in `names` and in each of `keys`.
    pub series: Vec<usize>,
    /// The series, each as a JSON object of the series key's columns: `{"site":"a","device":"b"}`.
    pub names: Vec<Arc<str>>,
    /// The values of the series key's columns.
    pub keys: Vec<ArrayRef>,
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
        if times.is_empty() {
            return Ok(Self::default());
        }
        if keys.is_empty() {
            return Ok(Self { series: vec![0; times.len()], names: vec![ONLY.into()], keys: vec![], times });
        }
        let batches = batches.iter().map(|b| b.project(keys)).collect::<Result<Vec<_>, _>>()?;
        let fields = batches[0].schema_ref().fields().iter().map(|f| SortField::new(f.data_type().clone()));
        let converter = RowConverter::new(fields.collect())?;
        let (mut known, mut series, mut firsts) = (HashMap::new(), Vec::with_capacity(times.len()), vec![]);
        for (b, batch) in batches.iter().enumerate() {
            for (r, key) in converter.convert_columns(batch.columns())?.iter().enumerate() {
                let position = known.get(key.as_ref()).copied().unwrap_or_else(|| {
                    known.insert(Box::<[u8]>::from(key.as_ref()), firsts.len());
                    firsts.push((b, r));
                    firsts.len() - 1
                });
                series.push(position);
            }
        }
        // Each series is written out once, not with every row.
        let rows = interleave_record_batch(&batches.iter().collect::<Vec<_>>(), &firsts)?;
        Ok(Self { series, names: names(&rows)?, keys: rows.columns().to_vec(), times })
    }
}

/// A name for each of `rows`. It stays the same if a column gets a wider type: a `float` has the digits of a `double`.
///
/// NaN and infinite numbers are strings in it. JSON has no numbers for them, so they would be missing, and the series
/// would have the name of the one whose values are null.
fn names(rows: &RecordBatch) -> Result<Vec<Arc<str>>, ArrowError> {
    let wide = rows.columns().iter().map(|column| match column.data_type() {
        DataType::Float32 => cast(column, &DataType::Float64),
        _ => Ok(column.clone()),
    });
    let schema = rows.schema();
    let columns = schema.fields().iter().map(|field| field.name()).zip(wide.collect::<Result<Vec<_>, _>>()?);
    let rows = &RecordBatch::try_from_iter(columns)?;
    let mut names: Vec<Arc<str>> = json_lines(rows)?.lines().map(Arc::from).collect();
    let mut without_numbers: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (position, column) in rows.columns().iter().enumerate().filter(|(_, column)| column.data_type().is_floating()) {
        for (row, value) in cast(column, &DataType::Float64)?.as_primitive::<Float64Type>().iter().enumerate() {
            if value.is_some_and(|value| !value.is_finite()) {
                without_numbers.entry(row).or_default().push(position);
            }
        }
    }
    for (row, positions) in without_numbers {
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
    use timelake::arrow::array::{Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array, StringArray};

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
        assert_eq!((located.times, located.keys[1].len()), (vec![Some(5), Some(6), Some(7), Some(8)], 3));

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
            names(&RecordBatch::try_from_iter(["a", "b", "c"].into_iter().zip(columns)).unwrap()).unwrap()
        });
        assert_eq!(narrow, wide);
        assert_eq!(narrow.iter().collect::<std::collections::BTreeSet<_>>().len(), 3);
    }
}
