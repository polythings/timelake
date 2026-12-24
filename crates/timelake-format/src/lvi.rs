//! The last-value index's file: the newest row of every series, as one small Parquet file per
//! snapshot (`timelake.last-value-index` in its summary), so `DuckDB` can read it too.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, RecordBatchOptions};
use arrow_cast::cast;
use arrow_ord::cmp::gt_eq;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::error::WriteResult;
use crate::file::ZSTD_LEVEL;
use crate::rows::align_batch;

/// The index as a Parquet file.
pub fn encode(batch: &RecordBatch) -> WriteResult<Vec<u8>> {
    let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(ZSTD_LEVEL)?)).build();
    let mut buf = vec![];
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))?;
    w.write(batch)?;
    w.close()?;
    Ok(buf)
}

/// An index file, its rows with the columns of the table's `schema` ([`fit`]).
pub fn decode(bytes: Bytes, schema: &SchemaRef) -> WriteResult<RecordBatch> {
    let batches = ParquetRecordBatchReaderBuilder::try_new(bytes)?
        .build()?
        .map(|b| fit(&b?, schema))
        .collect::<WriteResult<Vec<_>>>()?;
    Ok(concat_batches(schema, &batches)?)
}

/// The rows of an index with the columns of the table's `schema`, which another program may have
/// changed since they were written. As in Iceberg, a column is known by its field id: one that was
/// renamed keeps its values, one that was dropped is left out, and a new one is null. Names count
/// only if none of the columns has an id.
pub fn fit(rows: &RecordBatch, schema: &SchemaRef) -> WriteResult<RecordBatch> {
    if rows.schema_ref() == schema {
        return Ok(rows.clone());
    }
    let id = |f: &Field| f.metadata().get(PARQUET_FIELD_ID_META_KEY).cloned();
    let by_id = rows.schema_ref().fields().iter().any(|f| id(f).is_some());
    let (mut fields, mut columns) = (vec![], vec![]);
    for (field, column) in rows.schema_ref().fields().iter().zip(rows.columns()) {
        let same = |now: &&FieldRef| match id(field) {
            Some(then) => Some(then) == id(now),
            // Among columns with ids, one without is none of the table's.
            None => !by_id && field.name() == now.name(),
        };
        if let Some(now) = schema.fields().iter().find(same) {
            fields.push(field.as_ref().clone().with_name(now.name()));
            columns.push(column.clone());
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
    align_batch(&RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?, schema)
}

/// The rows of `index` whose `time_column` is at or after `cutoff` (µs since the epoch): what
/// retention leaves of it.
pub fn retain_since(index: &RecordBatch, time_column: &str, cutoff: i64) -> WriteResult<RecordBatch> {
    let times = cast(index.column(index.schema().index_of(time_column)?), &DataType::Int64)?;
    let keep = gt_eq(&times, &Int64Array::new_scalar(cutoff))?;
    Ok(filter_record_batch(index, &keep)?)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::{Array, Float64Array};

    use super::*;

    fn field(id: i32, name: &str, data_type: DataType) -> Field {
        let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
        Field::new(name, data_type, true).with_metadata(id)
    }

    /// A column that was dropped and added again under its name is another column.
    #[test]
    fn columns_are_known_by_their_field_id() {
        let long = |id, name| field(id, name, DataType::Int64);
        let written = Arc::new(Schema::new(vec![long(1, "a"), long(2, "b"), long(3, "c"), long(4, "d")]));
        let column = |v: i64| Arc::new(Int64Array::from(vec![v])) as arrow_array::ArrayRef;
        let rows = RecordBatch::try_new(written, vec![column(1), column(2), column(3), column(4)]).unwrap();
        // `a` and `b` changed names, `c` is another column, and `d` has a wider type.
        let wide = field(4, "d", DataType::Float64);
        let now = Arc::new(Schema::new(vec![long(2, "a"), long(1, "b"), long(5, "c"), wide]));
        let read = decode(Bytes::from(encode(&rows).unwrap()), &now).unwrap();
        assert_eq!(read, fit(&rows, &now).unwrap());
        assert_eq!(read.schema(), now);
        assert_eq!((read.column(0), read.column(1)), (&column(2), &column(1)));
        assert_eq!(read.column(2).null_count(), 1);
        assert_eq!(read.column(3).as_any().downcast_ref::<Float64Array>().unwrap().value(0), 4.0);
    }

    #[test]
    fn indexes_round_trip_into_the_table_schema() {
        let file = Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, true)]));
        let batch = RecordBatch::try_new(file, vec![Arc::new(Float64Array::from(vec![1.5]))]).unwrap();
        let table = Arc::new(Schema::new(vec![
            Field::new("t", DataType::Int64, true),
            Field::new("v", DataType::Float64, true),
        ]));
        let read = decode(Bytes::from(encode(&batch).unwrap()), &table).unwrap();
        assert_eq!(read.schema(), table);
        assert_eq!(read.column(0).null_count(), 1);
        assert_eq!(read.column(1).as_any().downcast_ref::<Float64Array>().unwrap().value(0), 1.5);
    }

    #[test]
    fn retention_keeps_series_seen_since_the_cutoff() {
        use arrow_array::TimestampMicrosecondArray;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            false,
        )]));
        let times = TimestampMicrosecondArray::from(vec![1, 5, 9]);
        let index = RecordBatch::try_new(schema, vec![Arc::new(times)]).unwrap();
        assert_eq!(retain_since(&index, "t", 5).unwrap().num_rows(), 2);
    }
}
