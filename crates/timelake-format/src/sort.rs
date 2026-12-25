//! Sorting the rows of a data file that isn't in the order of the key, for compaction (spec 19). It does no I/O: the
//! caller feeds batches as it reads them.
//!
//! A file can have many times its size in Arrow's format. If there is no room for that, [`RunSorter`] sorts runs of
//! bounded size, compresses each, and merges them ([`Hold`]). It counts what it holds ([`RunSorter::held`]). Compressed
//! runs are mostly one to two times as large as the file, and the merge has a window of the rows of each in Arrow's
//! format ([`crate::windows`]). The run that is being filled or sorted comes on top.
//!
//! Most files that have to be checked turn out to be in order, such as those from before a column was renamed.
//! [`OrderCheck`] tells from the key columns alone, and such a file is then read as a stream.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_row::{OwnedRow, RowConverter, SortField};
use arrow_schema::{ArrowError, SchemaRef};
use arrow_select::concat::concat;
use arrow_select::take::take;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::{ArrowSchemaConverter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;

use crate::error::WriteResult;
use crate::file::encode_column;
#[cfg(not(target_arch = "wasm32"))]
use crate::file::panicked;
use crate::maintain::MAX_MERGE_INPUTS;
use crate::merge::{Merge, MergeOptions, Step};
use crate::rows::{ASCENDING, columns, stable_sort_indices};
use crate::windows::{Reading, RowGroupReader, WindowSize, Windows};

/// How sorted rows are held until they are merged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    /// In Arrow's format, sorted at once. It costs no more time than sorting takes.
    Rows,
    /// In compressed runs, but for files with few rows.
    Compressed,
}

/// How runs are made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Runs {
    /// About how many bytes the rows of a compressed run take in Arrow's format.
    pub bytes: usize,
    /// Rows per batch of a run, and of the result. The merge holds a batch of each run.
    pub batch_rows: usize,
    /// How many bytes the readers of a compressed run may hold ([`Reading::open`]).
    pub open: usize,
}

/// Rows of this many bytes in Arrow's format, or fewer, can stay as they are instead of being compressed.
const KEEP_BYTES: usize = 8 << 20;
/// What the footer of a run may take without its buffer growing.
const FOOTER_BYTES: usize = 32 << 10;

/// Sorts rows in runs (see the module documentation).
#[derive(Debug)]
pub struct RunSorter {
    schema: SchemaRef,
    order: Vec<String>,
    hold: Hold,
    how: Runs,
    room: usize,
    /// The rows of the run that is being filled, and their size.
    batches: Vec<RecordBatch>,
    bytes: usize,
    runs: Vec<SortedRun>,
}

impl RunSorter {
    /// For rows with columns `schema`, to be sorted by the columns `order` in runs that are made as `how` says. Rows
    /// that are equal in these columns keep the order in which they come. The result may hold `room` bytes.
    pub fn new(schema: SchemaRef, order: Vec<String>, hold: Hold, how: Runs, room: usize) -> Self {
        Self { schema, order, hold, how, room, batches: vec![], bytes: 0, runs: vec![] }
    }

    /// Adds rows. If the run is full, it returns it: the caller sorts it, which takes a while, and gives it back to
    /// [`Self::add`]. Runs have to come back in the order in which they were full.
    pub fn push(&mut self, batch: RecordBatch) -> Option<UnsortedRun> {
        self.bytes += batch.get_array_memory_size();
        self.batches.push(batch);
        let full = match self.hold {
            // Runs would only have to be merged. Sorted, the rows take what they take before.
            Hold::Rows => self.bytes > self.room,
            Hold::Compressed => self.bytes >= self.how.bytes,
        };
        full.then(|| self.take())
    }

    /// Adds a run. Returns whether all runs so far fit in the room: if not, there is no use in going on.
    pub fn add(&mut self, run: SortedRun) -> bool {
        self.runs.push(run);
        self.held() <= self.room
    }

    fn take(&mut self) -> UnsortedRun {
        UnsortedRun {
            schema: self.schema.clone(),
            order: self.order.clone(),
            hold: self.hold,
            how: self.how,
            batches: std::mem::take(&mut self.batches),
            bytes: std::mem::take(&mut self.bytes),
        }
    }

    /// The bytes that the runs so far hold, and that their merge will.
    pub fn held(&self) -> usize {
        self.runs.iter().map(SortedRun::held).sum()
    }

    /// All rows, sorted, or `None` if they hold more than there is room for.
    pub fn finish(mut self) -> WriteResult<Option<SortedRows>> {
        let mut last = self.take();
        // Every file of a merge can have that much.
        if self.runs.is_empty() && last.bytes <= KEEP_BYTES.min(self.room / MAX_MERGE_INPUTS) {
            last.hold = Hold::Rows;
        }
        if !last.batches.is_empty() {
            self.add(last.sort()?);
        }
        let held = self.held();
        if held > self.room {
            return Ok(None);
        }
        let mut runs: Vec<_> = self.runs.into_iter().map(|run| run.rows(&self.schema, self.how.batch_rows)).collect();
        let rows: Box<dyn Iterator<Item = _> + Send> = match runs.pop() {
            Some(only) if runs.is_empty() => Box::new(only),
            last => {
                runs.extend(last);
                Box::new(MergedRuns::new(&self.schema, &self.order, runs, self.how.batch_rows)?)
            }
        };
        Ok(Some(SortedRows { held, rows }))
    }
}

/// The rows of a run, as they came ([`RunSorter::push`]).
#[derive(Debug)]
pub struct UnsortedRun {
    schema: SchemaRef,
    order: Vec<String>,
    hold: Hold,
    how: Runs,
    batches: Vec<RecordBatch>,
    bytes: usize,
}

impl UnsortedRun {
    /// Sorts the rows.
    pub fn sort(self) -> WriteResult<SortedRun> {
        let order = self.order()?;
        match self.hold {
            Hold::Rows => self.reorder(&order),
            Hold::Compressed => self.compress(&order),
        }
    }

    /// The rows in this `order`.
    fn reorder(self, order: &UInt32Array) -> WriteResult<SortedRun> {
        let rows = RecordBatchOptions::new().with_row_count(Some(order.len()));
        // Of each column, only one is there twice at a time.
        let mut parts: Vec<_> = self.batches.into_iter().map(|batch| batch.columns().to_vec().into_iter()).collect();
        let column = |_| {
            let parts: Vec<ArrayRef> = parts.iter_mut().filter_map(Iterator::next).collect();
            take(&together(&parts)?, order, None)
        };
        let columns = (0..self.schema.fields().len()).map(column).collect::<Result<_, ArrowError>>()?;
        Ok(SortedRun::Rows(RecordBatch::try_new_with_options(self.schema, columns, &rows)?))
    }

    /// The rows in this `order` as a Parquet file with one row group.
    fn compress(self, order: &UInt32Array) -> WriteResult<SortedRun> {
        let Runs { batch_rows, open, .. } = self.how;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
            // It would be decoded again for each window.
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::None)
            .set_write_batch_size(batch_rows)
            .set_data_page_row_count_limit(batch_rows)
            .build();
        let properties = Arc::new(properties);
        let parquet_schema = ArrowSchemaConverter::new().convert(&self.schema)?;
        let columns = columns_at_once(self.schema.fields().len(), |i| {
            let parts: Vec<ArrayRef> = self.batches.iter().map(|batch| batch.column(i).clone()).collect();
            let column = together(&parts)?;
            let places = (0..order.len()).step_by(batch_rows);
            let places = places.map(|first| order.slice(first, batch_rows.min(order.len() - first)));
            let sorted = places.map(|places| Ok(take(&column, &places, None)?));
            encode_column(&properties, &self.schema.fields()[i], sorted)
        })?;
        drop(self.batches);
        let chunks: Vec<_> = columns.into_iter().flatten().collect();
        // Room for all of it from the start: a buffer that grows leaves holes in WebAssembly's memory.
        let size: u64 = chunks.iter().map(|chunk| chunk.close().bytes_written).sum();
        let file = Vec::with_capacity(usize::try_from(size + size / 16).unwrap_or(0) + FOOTER_BYTES);
        let mut file = SerializedFileWriter::new(file, parquet_schema.root_schema_ptr(), properties)?;
        let mut group = file.next_row_group()?;
        for chunk in chunks {
            chunk.append_to_row_group(&mut group)?;
        }
        group.close()?;
        let file = Bytes::from(file.into_inner()?.into_boxed_slice());
        let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
        let metadata = ArrowReaderMetadata::load(&file, options.with_schema(self.schema.clone()))?;
        let window = WindowSize { rows: batch_rows, bytes: usize::MAX };
        let how = Reading { window, open, at_once: 2 };
        Ok(SortedRun::File { file, windows: Windows::new(metadata, &ProjectionMask::all(), &self.schema, how) })
    }

    /// The places of the rows in order.
    fn order(&self) -> WriteResult<UInt32Array> {
        let keys = self.batches.iter().map(|batch| columns(batch, &self.order)).collect::<WriteResult<Vec<_>>>()?;
        let key = |i: usize| together(&keys.iter().map(|batch| batch[i].clone()).collect::<Vec<_>>());
        let keys = if keys.is_empty() { 0..0 } else { 0..self.order.len() };
        let keys = keys.map(key).collect::<Result<Vec<_>, _>>()?;
        stable_sort_indices(&keys, self.batches.iter().map(RecordBatch::num_rows).sum())
    }
}

/// The parts of a column as one array.
fn together(parts: &[ArrayRef]) -> Result<ArrayRef, ArrowError> {
    match parts {
        [part] => Ok(part.clone()),
        parts => concat(&parts.iter().map(ArrayRef::as_ref).collect::<Vec<_>>()),
    }
}

/// What `encode` gives for each of `n` columns, on as many threads as there are cores.
#[cfg(not(target_arch = "wasm32"))]
fn columns_at_once<T: Send>(
    n: usize,
    encode: impl Fn(usize) -> Result<T, ParquetError> + Sync,
) -> Result<Vec<T>, ParquetError> {
    let threads = std::thread::available_parallelism().map_or(1, usize::from).min(n);
    let encode = &encode;
    let mut lanes = std::thread::scope(|scope| {
        let lane = |first| move || (first..n).step_by(threads).map(encode).collect::<Result<Vec<T>, ParquetError>>();
        let lanes: Vec<_> = (0..threads).map(|first| scope.spawn(lane(first))).collect();
        let encoded = lanes.into_iter().map(|lane| lane.join().map_err(|_| panicked())?);
        encoded.collect::<Result<Vec<_>, _>>()
    })?
    .into_iter()
    .map(Vec::into_iter)
    .collect::<Vec<_>>();
    Ok((0..n).filter_map(|i| lanes[i % threads].next()).collect())
}

/// What `encode` gives for each of `n` columns.
#[cfg(target_arch = "wasm32")]
fn columns_at_once<T>(n: usize, encode: impl Fn(usize) -> Result<T, ParquetError>) -> Result<Vec<T>, ParquetError> {
    (0..n).map(encode).collect()
}

/// The rows of a run in order ([`UnsortedRun::sort`]), as [`Hold`] says.
#[derive(Debug)]
pub enum SortedRun {
    /// In Arrow's format.
    Rows(RecordBatch),
    /// A Parquet file with one row group.
    File {
        /// The whole file.
        file: Bytes,
        /// How a merge reads it.
        windows: Windows,
    },
}

impl SortedRun {
    /// The bytes that it takes, and those that a merge takes for it.
    fn held(&self) -> usize {
        match self {
            Self::Rows(rows) => rows.get_array_memory_size(),
            Self::File { windows, .. } => windows.memory(),
        }
    }

    /// The rows, in batches of `schema` with up to `batch_rows`.
    fn rows(self, schema: &SchemaRef, batch_rows: usize) -> RunRows {
        match self {
            Self::Rows(rows) => RunRows::Rows { rows, next: 0, batch_rows },
            Self::File { file, windows } => {
                let at = |at: u64| usize::try_from(at).expect("the file is in memory");
                let parts = windows.ranges(0).into_iter().map(|range| file.slice(at(range.start)..at(range.end)));
                RunRows::File(windows.read(0, parts.collect()), schema.clone())
            }
        }
    }
}

/// Reads a run.
enum RunRows {
    Rows { rows: RecordBatch, next: usize, batch_rows: usize },
    File(RowGroupReader, SchemaRef),
}

impl Iterator for RunRows {
    type Item = WriteResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Rows { rows, next, batch_rows } => {
                let batch = rows.slice(*next, (*batch_rows).min(rows.num_rows() - *next));
                *next += batch.num_rows();
                (batch.num_rows() > 0).then_some(Ok(batch))
            }
            // The reader adds metadata to the schema.
            Self::File(rows, schema) => {
                Some(rows.next()?.and_then(|batch| Ok(RecordBatch::try_new(schema.clone(), batch.columns().to_vec())?)))
            }
        }
    }
}

/// The rows of a [`RunSorter`] in order, in batches that are made on demand.
pub struct SortedRows {
    /// The bytes that they take until they are read.
    pub held: usize,
    rows: Box<dyn Iterator<Item = WriteResult<RecordBatch>> + Send>,
}

impl std::fmt::Debug for SortedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SortedRows").field("held", &self.held).finish_non_exhaustive()
    }
}

impl Iterator for SortedRows {
    type Item = WriteResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.rows.next()
    }
}

/// A merge of runs.
struct MergedRuns {
    merge: Merge,
    runs: Vec<RunRows>,
}

impl MergedRuns {
    fn new(schema: &SchemaRef, order: &[String], runs: Vec<RunRows>, batch_rows: usize) -> WriteResult<Self> {
        let keys: Vec<&str> = order.iter().map(String::as_str).collect();
        let options = MergeOptions { inputs: runs.len(), unique: 0, batch_rows };
        Ok(Self { merge: Merge::new(schema.clone(), &keys, options)?, runs })
    }

    fn step(&mut self) -> WriteResult<Option<RecordBatch>> {
        loop {
            match self.merge.step()? {
                Step::Need(i) => {
                    self.merge.push(i, self.runs[i].next().transpose()?)?;
                    debug_assert!(self.merge.is_sorted(i), "run {i} isn't sorted");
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
    use arrow_select::concat::concat_batches;

    use super::*;
    use crate::rows::stable_sort;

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

    fn runs_of(bytes: usize, open: usize) -> Runs {
        Runs { bytes, batch_rows: 1024, open }
    }

    fn order() -> Vec<String> {
        vec!["device".into(), "time".into()]
    }

    /// `rows` sorted in runs of `run_bytes`, and how many runs that took.
    fn in_runs(rows: &RecordBatch, hold: Hold, run_bytes: usize) -> (RecordBatch, usize) {
        let how = runs_of(run_bytes, 1 << 20);
        let mut sorter = RunSorter::new(rows.schema(), order(), hold, how, usize::MAX);
        for from in (0..rows.num_rows()).step_by(700) {
            // As a reader gives them: each batch with memory of its own.
            let batch = rows.slice(from, 700.min(rows.num_rows() - from));
            let batch = concat_batches(&rows.schema(), [&batch, &batch.slice(0, 0)]).unwrap();
            if let Some(run) = sorter.push(batch) {
                assert!(sorter.add(run.sort().unwrap()));
            }
        }
        let runs = sorter.runs.len();
        let sorted: Vec<_> = sorter.finish().unwrap().unwrap().map(Result::unwrap).collect();
        assert!(sorted.iter().all(|b| b.num_rows() <= how.batch_rows && b.schema() == rows.schema()));
        (concat_batches(&rows.schema(), &sorted).unwrap(), runs)
    }

    /// The result is that of one stable sort, down to the order of equal rows, however many runs it takes.
    #[test]
    fn runs_give_what_one_sort_gives() {
        for n in [0, 1, 5_000] {
            let rows = rows(n);
            let sorted = stable_sort(&rows, &order()).unwrap();
            for (run_bytes, many) in [(usize::MAX, false), (1 << 16, true), (1, true)] {
                for hold in [Hold::Rows, Hold::Compressed] {
                    let (found, runs) = in_runs(&rows, hold, run_bytes);
                    let many = many && n > 1000 && hold == Hold::Compressed;
                    assert_eq!(runs > 1, many, "{n} rows, {hold:?}, runs of {run_bytes} bytes");
                    // NaN isn't equal to itself, and formatted it is.
                    assert_eq!(format!("{found:?}"), format!("{sorted:?}"), "{n} rows, {hold:?}, {run_bytes} bytes");
                }
            }
        }
    }

    /// What the sorter holds of a run is compressed, and it gives up as soon as the runs don't fit.
    #[test]
    fn a_sorter_holds_no_more_than_it_may() {
        let rows = rows(100_000);
        let size = rows.get_array_memory_size();
        let run = |hold: Hold, room: usize| {
            let mut sorter = RunSorter::new(rows.schema(), order(), hold, runs_of(1, 0), room);
            let full = sorter.push(rows.clone());
            assert_eq!(full.is_some(), hold == Hold::Compressed || size > room, "{hold:?}, room for {room} bytes");
            if full.is_some_and(|run| !sorter.add(run.sort().unwrap())) {
                return None;
            }
            sorter.finish().unwrap().map(|rows| rows.held)
        };
        for hold in [Hold::Compressed, Hold::Rows] {
            let held = run(hold, usize::MAX).unwrap();
            assert_eq!(held * 2 < size, hold == Hold::Compressed, "{held} of {size} bytes");
            assert_eq!((run(hold, held), run(hold, held - 1)), (Some(held), None));
        }
        // Also if it only turns out at the end.
        let all_at_once = |room: usize| {
            let mut sorter = RunSorter::new(rows.schema(), order(), Hold::Compressed, runs_of(usize::MAX, 0), room);
            assert!(sorter.push(rows.clone()).is_none());
            sorter.finish().unwrap().map(|rows| rows.held)
        };
        let held = run(Hold::Compressed, usize::MAX).unwrap();
        assert_eq!((all_at_once(held), all_at_once(held - 1)), (Some(held), None));
    }

    /// Rows that aren't compressed count with the size that they have, and there is room for as many files as a merge
    /// takes.
    #[test]
    fn few_rows_stay_as_they_are() {
        let rows = rows(1_000);
        let size = rows.get_array_memory_size();
        for (room, compressed) in [(size * MAX_MERGE_INPUTS, false), (size * MAX_MERGE_INPUTS - 1, true)] {
            let mut sorter = RunSorter::new(rows.schema(), order(), Hold::Compressed, runs_of(usize::MAX, 0), room);
            assert!(sorter.push(rows.clone()).is_none());
            let sorted = sorter.finish().unwrap().unwrap();
            let held = sorted.held;
            let batches: Vec<_> = sorted.map(Result::unwrap).collect();
            let as_it_is: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
            assert_eq!(held != as_it_is, compressed, "{held} bytes held, {as_it_is} in Arrow's format");
        }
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
