//! Which series each row is of, and its time.

use std::collections::HashMap;
use std::sync::Arc;

use timelake::arrow::array::{ArrayRef, AsArray, RecordBatch};
use timelake::arrow::compute::{cast, interleave_record_batch};
use timelake::arrow::datatypes::{DataType, Int64Type, TimeUnit};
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
        let names = json_lines(&rows)?.lines().map(Arc::from).collect();
        Ok(Self { series, names, keys: rows.columns().to_vec(), times })
    }
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{Array, Int64Array, StringArray};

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
}
