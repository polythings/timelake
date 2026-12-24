//! Sorting the rows of a data file that isn't in the order of the key, for compaction (spec 19). It does no I/O: the
//! caller feeds batches as it reads them.
//!
//! A file can have many times its size in Arrow's format, and a sort needs the rows three times: as they came, in one
//! piece, and in their new order. So [`RunSorter`] sorts runs of bounded size, keeps each compressed, and merges them.
//! It holds about as many bytes as the file has, and one run in Arrow's format.
//!
//! Most files that have to be checked turn out to be in order, such as those from before a column was renamed.
//! [`OrderCheck`] tells from the key columns alone, and such a file is then read as a stream.

use arrow_array::{ArrayRef, RecordBatch};
use arrow_row::{OwnedRow, RowConverter, SortField};
use arrow_schema::{ArrowError, SchemaRef};
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};

use crate::error::WriteResult;
use crate::merge::{Merge, MergeOptions, Step};
use crate::rows::{ASCENDING, stable_sort};

/// Rows of this many bytes in Arrow's format, or fewer, stay as they are instead of being compressed.
const KEEP_BYTES: usize = 8 << 20;
/// Rows per batch of the result, and per batch read back from a run.
const BATCH_ROWS: usize = 1024;
/// Rows per page of a run. The merge holds a page of each column of each run.
const PAGE_ROWS: usize = 4 * 1024;

/// Sorts rows in runs (see the module documentation).
#[derive(Debug)]
pub struct RunSorter {
    schema: SchemaRef,
    order: Vec<String>,
    run_bytes: usize,
    /// The rows of the run that is being filled, and their size.
    batches: Vec<RecordBatch>,
    bytes: usize,
    /// The runs so far: sorted rows in a Parquet file each.
    runs: Vec<Bytes>,
}

impl RunSorter {
    /// For rows with columns `schema`, to be sorted by the columns `order` in runs of about `run_bytes` in Arrow's
    /// format. Rows that are equal in these columns keep the order in which they come.
    pub fn new(schema: SchemaRef, order: Vec<String>, run_bytes: usize) -> Self {
        Self { schema, order, run_bytes, batches: vec![], bytes: 0, runs: vec![] }
    }

    /// Adds rows. Returns whether the run is full: then [`Self::end_run`] has to be called before the next rows. It takes
    /// a while, so an async caller does that elsewhere.
    pub fn push(&mut self, batch: RecordBatch) -> bool {
        self.bytes += batch.get_array_memory_size();
        self.batches.push(batch);
        self.bytes >= self.run_bytes
    }

    /// Sorts the rows of the run and compresses them.
    pub fn end_run(&mut self) -> WriteResult<()> {
        let rows = self.sorted()?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
            // A dictionary would be held as well, for each column of each run.
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::None)
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_max_row_group_row_count(None)
            .build();
        let mut writer = ArrowWriter::try_new(vec![], self.schema.clone(), Some(properties))?;
        writer.write(&rows)?;
        self.runs.push(writer.into_inner()?.into());
        Ok(())
    }

    /// The rows of the run, sorted. The run is empty then.
    fn sorted(&mut self) -> WriteResult<RecordBatch> {
        self.bytes = 0;
        let rows = concat_batches(&self.schema, &std::mem::take(&mut self.batches))?;
        stable_sort(&rows, &self.order)
    }

    /// All rows, sorted.
    pub fn finish(mut self) -> WriteResult<SortedRows> {
        if self.runs.is_empty() && self.bytes <= KEEP_BYTES {
            let rows = self.sorted()?;
            let batches = (0..rows.num_rows()).step_by(BATCH_ROWS);
            let batches: Vec<_> =
                batches.map(|from| Ok(rows.slice(from, BATCH_ROWS.min(rows.num_rows() - from)))).collect();
            return Ok(SortedRows(Box::new(batches.into_iter())));
        }
        if !self.batches.is_empty() {
            self.end_run()?;
        }
        Ok(SortedRows(Box::new(MergedRuns::new(self.schema, &self.order, self.runs)?)))
    }

    /// The bytes that the runs so far take.
    #[cfg(test)]
    fn held(&self) -> usize {
        self.runs.iter().map(Bytes::len).sum()
    }
}

type Batches = Box<dyn Iterator<Item = WriteResult<RecordBatch>> + Send>;

/// The rows of a [`RunSorter`] in order, in batches that are made on demand.
pub struct SortedRows(Batches);

impl std::fmt::Debug for SortedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SortedRows").finish_non_exhaustive()
    }
}

impl Iterator for SortedRows {
    type Item = WriteResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }
}

/// A merge of runs.
struct MergedRuns {
    schema: SchemaRef,
    merge: Merge,
    runs: Vec<Box<dyn Iterator<Item = Result<RecordBatch, ArrowError>> + Send>>,
}

impl MergedRuns {
    fn new(schema: SchemaRef, order: &[String], files: Vec<Bytes>) -> WriteResult<Self> {
        let keys: Vec<&str> = order.iter().map(String::as_str).collect();
        let merge =
            Merge::new(schema.clone(), &keys, MergeOptions { inputs: files.len(), unique: 0, batch_rows: BATCH_ROWS })?;
        let mut runs: Vec<Box<dyn Iterator<Item = _> + Send>> = vec![];
        for file in files {
            runs.push(Box::new(ParquetRecordBatchReaderBuilder::try_new(file)?.with_batch_size(BATCH_ROWS).build()?));
        }
        Ok(Self { schema, merge, runs })
    }

    fn step(&mut self) -> WriteResult<Option<RecordBatch>> {
        loop {
            match self.merge.step()? {
                Step::Need(i) => {
                    let batch = self.runs[i].next().transpose()?;
                    // The reader adds metadata to the schema.
                    let batch = batch.map(|b| RecordBatch::try_new(self.schema.clone(), b.columns().to_vec()));
                    self.merge.push(i, batch.transpose()?)?;
                }
                Step::Output(batch) => return Ok(Some(batch)),
                Step::Done => return Ok(None),
            }
        }
    }
}

impl Iterator for MergedRuns {
    type Item = WriteResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.step().transpose()
    }
}

/// Whether rows that come in batches are in the order that a [`Merge`] needs.
#[derive(Debug)]
pub struct OrderCheck {
    converter: RowConverter,
    /// The last row so far.
    last: Option<OwnedRow>,
}

impl OrderCheck {
    /// For rows of the columns in `keys`, to be in the order of the first, then the second, and so on.
    pub fn new(keys: &SchemaRef) -> Result<Self, ArrowError> {
        let field = |f: &arrow_schema::FieldRef| SortField::new_with_options(f.data_type().clone(), ASCENDING);
        Ok(Self { converter: RowConverter::new(keys.fields().iter().map(field).collect())?, last: None })
    }

    /// Whether the next rows, with these columns, go on in order.
    pub fn goes_on(&mut self, keys: &[ArrayRef]) -> Result<bool, ArrowError> {
        let rows = self.converter.convert_columns(keys)?;
        let mut last = self.last.as_ref().map(OwnedRow::row);
        for row in &rows {
            if last.is_some_and(|last| last > row) {
                return Ok(false);
            }
            last = Some(row);
        }
        self.last = last.map(|row| row.owned());
        Ok(true)
    }
}

/// The columns named `names` of the file with `metadata`, for an [`OrderCheck`]. The file may lack some.
pub fn key_columns(metadata: &ArrowReaderMetadata, names: &[String]) -> ProjectionMask {
    let columns = names.iter().filter_map(|name| metadata.schema().index_of(name).ok());
    ProjectionMask::roots(metadata.parquet_schema(), columns)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{Float64Array, Int32Array, Int64Array, StringArray, StructArray};
    use arrow_schema::{DataType, Field, Fields, Schema};

    use super::*;

    /// Rows of every kind of column that a table can have in several forms: with field ids, nulls, NaN, and nested.
    fn rows(n: i32) -> RecordBatch {
        let id = |id: i32| HashMap::from([("PARQUET:field_id".to_string(), id.to_string())]);
        let mixed = |i: i32| i.wrapping_mul(1_103_515_245).wrapping_add(12_345) >> 8;
        let inner = Fields::from(vec![Field::new("a", DataType::Int32, true).with_metadata(id(5))]);
        let schema = Schema::new(vec![
            Field::new("device", DataType::Int32, true).with_metadata(id(1)),
            Field::new("time", DataType::Int64, false).with_metadata(id(2)),
            Field::new("value", DataType::Float64, true).with_metadata(id(3)),
            Field::new("state", DataType::Struct(inner.clone()), true).with_metadata(id(4)),
            Field::new("text", DataType::Utf8, true).with_metadata(id(6)),
        ]);
        let device: Int32Array = (0..n).map(|i| (mixed(i) % 7 != 0).then(|| mixed(i) % 7)).collect();
        // Few times, so that many rows are equal in both columns of the key.
        let time = Int64Array::from_iter_values((0..n).map(|i| i64::from(mixed(i + 1) % 50)));
        let value: Float64Array = (0..n).map(|i| Some(if i % 9 == 0 { f64::NAN } else { f64::from(i) })).collect();
        let state: Int32Array = (0..n).map(Some).collect();
        let text: StringArray = (0..n).map(|i| (i % 5 != 0).then(|| format!("row {i}"))).collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(device),
            Arc::new(time),
            Arc::new(value),
            Arc::new(StructArray::new(inner, vec![Arc::new(state)], None)),
            Arc::new(text),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    fn order() -> Vec<String> {
        vec!["device".into(), "time".into()]
    }

    /// `rows` sorted in runs of `run_bytes`, and how many runs that took.
    fn in_runs(rows: &RecordBatch, run_bytes: usize) -> (RecordBatch, usize) {
        let mut sorter = RunSorter::new(rows.schema(), order(), run_bytes);
        let mut runs = 0;
        for from in (0..rows.num_rows()).step_by(700) {
            // As a reader gives them: each batch with memory of its own.
            let batch = rows.slice(from, 700.min(rows.num_rows() - from));
            let batch = concat_batches(&rows.schema(), [&batch, &batch.slice(0, 0)]).unwrap();
            if sorter.push(batch) {
                sorter.end_run().unwrap();
                runs += 1;
            }
        }
        let sorted: Vec<_> = sorter.finish().unwrap().map(Result::unwrap).collect();
        assert!(sorted.iter().all(|b| b.num_rows() <= BATCH_ROWS && b.schema() == rows.schema()));
        (concat_batches(&rows.schema(), &sorted).unwrap(), runs)
    }

    /// The result is that of one stable sort, down to the order of equal rows, however many runs it takes.
    #[test]
    fn runs_give_what_one_sort_gives() {
        for n in [0, 1, 5_000] {
            let rows = rows(n);
            let sorted = stable_sort(&rows, &order()).unwrap();
            for (run_bytes, many) in [(usize::MAX, false), (1 << 16, true), (1, true)] {
                let (found, runs) = in_runs(&rows, run_bytes);
                assert_eq!(runs > 1, many && n > 1000, "{n} rows, runs of {run_bytes} bytes");
                // NaN isn't equal to itself, and formatted it is.
                assert_eq!(format!("{found:?}"), format!("{sorted:?}"), "{n} rows, runs of {run_bytes} bytes");
            }
        }
    }

    /// What the sorter holds between two runs is compressed.
    #[test]
    fn a_run_is_held_compressed() {
        let rows = rows(100_000);
        let mut sorter = RunSorter::new(rows.schema(), order(), 1);
        assert!(sorter.push(rows.clone()));
        sorter.end_run().unwrap();
        assert!(sorter.batches.is_empty() && sorter.bytes == 0);
        assert!(sorter.held() * 2 < rows.get_array_memory_size(), "{} bytes", sorter.held());
    }

    #[test]
    fn the_order_is_checked_across_batches() {
        let sorted = stable_sort(&rows(3_000), &order()).unwrap().project(&[0, 1]).unwrap();
        let in_order = |batches: &[RecordBatch]| {
            let mut check = OrderCheck::new(&sorted.schema()).unwrap();
            batches.iter().all(|b| check.goes_on(b.columns()).unwrap())
        };
        let (first, second) = (sorted.slice(0, 1_000), sorted.slice(1_000, 2_000));
        let empty = sorted.slice(0, 0);
        assert!(in_order(std::slice::from_ref(&sorted)) && in_order(&[first.clone(), empty.clone(), second.clone()]));
        assert!(in_order(&[]) && in_order(&[sorted.slice(5, 1), sorted.slice(5, 1)]), "equal rows are in order");
        assert!(!in_order(&[second, empty, first]));
        assert!(!in_order(&[rows(3_000).project(&[0, 1]).unwrap()]));
    }
}
