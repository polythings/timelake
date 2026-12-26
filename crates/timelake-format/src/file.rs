//! Writing Timelake data files without I/O, shared by the engine and the WASM writer (spec 13):
//! the Parquet settings for time series, a file writer whose bytes the caller drains and uploads,
//! and the Iceberg statistics of a written file, as iceberg-rust's writer computes them.
//!
//! On native targets a row group's columns are encoded on threads of their own; on WebAssembly,
//! one after another.

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{Array, ArrayRef, Float32Array, Float64Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use lakekit_iceberg::stats::ParquetStats;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowLeafColumn, ArrowRowGroupWriterFactory, compute_leaves,
};
use parquet::basic::{BrotliLevel, Compression, Encoding, GzipLevel, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::{KeyValue, ParquetMetaData, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder, WriterPropertiesPtr};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::{BasicTypeInfo, ColumnPath, SchemaDescriptor, TypePtr};

use crate::error::WriteResult;
use crate::keys::KeyIds;
use crate::value::{CompressionCodec, FloatEncoding, IntegerEncoding};
use crate::{Contract, FormatError};

pub use crate::value::ZSTD_LEVEL;

/// Rows encoded between checks of a row group's size against its byte cap.
const BYTE_CHECK_ROWS: usize = 8 * 1024;

/// Rows below which a batch's columns are encoded on one thread: threads cost more than they save.
#[cfg(not(target_arch = "wasm32"))]
const PARALLEL_MIN_ROWS: usize = 8 * 1024;

/// The Parquet codec for Iceberg's `write.parquet.compression-codec` and `-level`.
/// Measured on TSBS IoT (repeat queries, local disk): ZSTD 3 11.5 ms and 200 MB, ZSTD 1 11.1 ms
/// and 204 MB, LZ4 12.3 ms and 242 MB, Snappy 10.8 ms and 277 MB: decoding isn't the bottleneck,
/// and on object storage bytes are, so ZSTD 3 is the default (`bench/results/PERFORMANCE.md`).
/// Codecs this build lacks (WebAssembly has ZSTD and Snappy) fail when a file is written.
pub fn compression(c: crate::Compression) -> Result<Compression, ParquetError> {
    let level = c.level().unwrap_or_default();
    // Levels are checked against the codec's range, which starts at 0 for gzip and brotli.
    let unsigned = || u32::try_from(level).map_err(|e| ParquetError::External(Box::new(e)));
    Ok(match c.codec() {
        CompressionCodec::Zstd => Compression::ZSTD(ZstdLevel::try_new(level)?),
        CompressionCodec::Lz4 => Compression::LZ4_RAW,
        CompressionCodec::Snappy => Compression::SNAPPY,
        CompressionCodec::Gzip => Compression::GZIP(GzipLevel::try_new(unsigned()?)?),
        CompressionCodec::Brotli => Compression::BROTLI(BrotliLevel::try_new(unsigned()?)?),
        CompressionCodec::Uncompressed => Compression::UNCOMPRESSED,
    })
}

/// Rows per data page when the table doesn't set `data-page-rows`: Parquet's own default.
pub const DATA_PAGE_ROWS: usize = 20_000;

/// Rows per data page in files written from WebAssembly, unless the table sets `data-page-rows`:
/// compaction in a Worker holds a page per column of each file it merges.
pub const WASM_DATA_PAGE_ROWS: usize = 8 * 1024;

/// What data files record as their writer (`created_by`): the engine and the WASM writer write
/// the same bytes.
pub fn created_by() -> String {
    format!("{CREATED_BY}{}", env!("CARGO_PKG_VERSION"))
}

/// What [`created_by`] begins with, in every version of Timelake.
const CREATED_BY: &str = "timelake ";

/// Parquet settings for a table's data files: ZSTD, page statistics and page index (for row-group
/// and page pruning), delta encoding for the time column, the smaller of dictionary and delta encoding for other whole
/// numbers (or one of them, by `integer-encoding`), dictionary encoding for everything else (floats falling back to
/// byte-stream-split, or byte-stream-split only, by `float-encoding`), and the sort order recorded.
/// Pages hold the table's `data-page-rows`, else `default_page_rows`.
/// Errors when the table's compression properties are invalid.
pub fn writer_properties(
    schema: &SchemaRef,
    contract: &Contract,
    default_page_rows: usize,
) -> WriteResult<WriterProperties> {
    let codec = contract.compression.clone().map_err(FormatError::from)?;
    let mut b = WriterProperties::builder()
        .set_compression(compression(codec)?)
        .set_max_row_group_row_count(Some(contract.row_group_rows))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(contract.data_page_rows.unwrap_or(default_page_rows).max(1))
        .set_created_by(created_by());
    for f in schema.fields() {
        let path = ColumnPath::from(f.name().as_str());
        match f.data_type() {
            // A dictionary falls back to byte-stream-split once it outgrows its page.
            DataType::Float32 | DataType::Float64 if contract.float_encoding == FloatEncoding::ByteStreamSplit => {
                b = b
                    .set_column_dictionary_enabled(path.clone(), false)
                    .set_column_encoding(path, Encoding::BYTE_STREAM_SPLIT);
            }
            DataType::Float32 | DataType::Float64 => b = b.set_column_encoding(path, Encoding::BYTE_STREAM_SPLIT),
            DataType::Timestamp(_, _) if Some(f.name()) == contract.time_column.as_ref() => {
                b = b
                    .set_column_dictionary_enabled(path.clone(), false)
                    .set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
            }
            // The rows are sorted by the series key, which repeats: a dictionary is always smaller.
            _ if contract.series_key.contains(f.name()) => {}
            ty if is_integer(ty) && contract.integer_encoding != IntegerEncoding::Dictionary => {
                // With a dictionary as well, [`FileWriter`] encodes the column both ways.
                let both = contract.integer_encoding == IntegerEncoding::DictionaryOrDelta;
                b = b
                    .set_column_dictionary_enabled(path.clone(), both)
                    .set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
            }
            _ => {}
        }
    }
    let keys = contract.sort_columns();
    if !keys.is_empty() {
        b = b.set_sorting_columns(Some(sorting_columns(schema, &keys)?));
        if let Some(ids) = &contract.key_ids {
            // The other field is about the table, not about this file.
            let ids = KeyIds { settings_changed: false, ..ids.clone() };
            let entries = [(SORTED_BY, ids.to_string()), (ONE_ROW_PER_KEY, contract.dedup.to_string())];
            b = b.set_key_value_metadata(Some(entries.map(|(key, value)| KeyValue::new(key.into(), value)).into()));
        }
    }
    Ok(b.build())
}

/// Whether Parquet stores a column of `ty` as whole numbers of 32 or 64 bits, for which it has delta encoding.
fn is_integer(ty: &DataType) -> bool {
    matches!(ty, DataType::Int32 | DataType::Int64 | DataType::Timestamp(..) | DataType::Decimal128(..=18, _))
}

/// `keys`, columns of `schema`, as a footer says that rows are sorted by them. It counts leaf columns: a struct before
/// a key is as many as it has fields.
fn sorting_columns(schema: &SchemaRef, keys: &[String]) -> Result<Vec<SortingColumn>, ParquetError> {
    let leaves = ArrowSchemaConverter::new().convert(schema)?;
    let sorted_by = |key: &String| {
        let is_key = |leaf: &usize| matches!(leaves.column(*leaf).path().parts(), [top] if top == key);
        let leaf = (0..leaves.num_columns()).find(is_key);
        let leaf = leaf.ok_or_else(|| ParquetError::General(format!("no column {key:?} to sort by")))?;
        let column_idx = i32::try_from(leaf).map_err(|_| ParquetError::General("too many columns".into()))?;
        Ok(SortingColumn { column_idx, descending: false, nulls_first: true })
    };
    keys.iter().map(sorted_by).collect()
}

/// The entry of a footer's metadata with the Iceberg field ids of the columns that the rows are sorted by: the series key,
/// the time, and the insertion time if the table has one. It is written as in the table property
/// `timelake.key-field-ids` ([`KeyIds`]). Timelake writes it since the version after 0.7.0. Parquet's own
/// [`SortingColumn`]s can't replace it: 0.7.0 records them too, by top-level instead of leaf column, and also for a file
/// that it merged from files in another order.
const SORTED_BY: &str = "timelake.sorted-by";

/// The entry beside [`SORTED_BY`] that says whether no two rows of the file have the same key: `true` if the table had
/// `timelake.dedup` on when the file was written, else `false`. Another program can switch that off and on again.
const ONE_ROW_PER_KEY: &str = "timelake.one-row-per-key";

fn entry<'a>(footer: &'a ParquetMetaData, key: &str) -> Option<&'a str> {
    footer.file_metadata().key_value_metadata()?.iter().find(|entry| entry.key == key)?.value.as_deref()
}

/// The field ids of the columns that the rows of the file with `footer` are sorted by, if Timelake recorded them.
pub(crate) fn sorted_by_ids(footer: &ParquetMetaData) -> Option<KeyIds> {
    entry(footer, SORTED_BY)?.parse().ok()
}

/// The field ids of the columns that a file of Timelake 0.7.0 or older names as its sorting columns, in its `footer`:
/// those it sorted or merged by. These versions number the columns of the table, not those of the file, which has one for
/// each field of a struct.
pub(crate) fn sorting_ids(footer: &ParquetMetaData) -> Vec<i32> {
    let columns = footer.file_metadata().schema_descr().root_schema().get_fields();
    let id = |sorting: &SortingColumn| {
        let column = columns.get(usize::try_from(sorting.column_idx).ok()?)?.get_basic_info();
        column.has_id().then(|| column.id())
    };
    let sorting = footer.row_groups().first().and_then(|group| group.sorting_columns());
    sorting.into_iter().flatten().map(id).collect::<Option<_>>().unwrap_or_default()
}

/// Whether the file with `footer` says that two of its rows can have the same key. Timelake 0.7.0 and older say nothing.
pub(crate) fn may_have_copies(footer: &ParquetMetaData) -> bool {
    entry(footer, SORTED_BY).is_some() && entry(footer, ONE_ROW_PER_KEY) != Some("true")
}

/// Whether Timelake wrote the file with `footer`. Every version has said so.
pub(crate) fn written_by_timelake(footer: &ParquetMetaData) -> bool {
    footer.file_metadata().created_by().is_some_and(|by| by.starts_with(CREATED_BY))
}

/// Bytes written and not yet taken by the caller.
#[derive(Clone, Debug, Default)]
struct Buffer(Arc<Mutex<Vec<Vec<u8>>>>);

impl Buffer {
    /// The chunks written, in order: kept apart rather than in one growing buffer, which on
    /// WebAssembly leaves memory the allocator can't reuse.
    fn take(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn len(&self) -> usize {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).iter().map(Vec::len).sum()
    }
}

impl Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).push(buf.to_vec());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Encodes one leaf column of a row group.
struct Column {
    writer: ArrowColumnWriter,
    /// Encodes the same values as differences, if the smaller of the two is to be kept.
    delta: Option<ArrowColumnWriter>,
}

impl Column {
    fn write(&mut self, leaf: &ArrowLeafColumn) -> Result<(), ParquetError> {
        self.writer.write(leaf)?;
        self.delta.as_mut().map_or(Ok(()), |delta| delta.write(leaf))
    }

    /// The estimated size in the file.
    fn size(&self) -> usize {
        let size = self.writer.get_estimated_total_bytes();
        self.delta.as_ref().map_or(size, |delta| size.min(delta.get_estimated_total_bytes()))
    }

    fn memory_size(&self) -> usize {
        self.writer.memory_size() + self.delta.as_ref().map_or(0, ArrowColumnWriter::memory_size)
    }

    fn close(self) -> Result<ArrowColumnChunk, ParquetError> {
        let chunk = self.writer.close()?;
        let Some(delta) = self.delta else { return Ok(chunk) };
        let delta = delta.close()?;
        let size = |chunk: &ArrowColumnChunk| chunk.close().metadata.compressed_size();
        Ok(if size(&delta) < size(&chunk) { delta } else { chunk })
    }
}

/// Writes the columns of `props` that have a dictionary and fall back to delta encoding without the dictionary, if there
/// are any: Parquet writes such a column with a dictionary, and [`FileWriter`] keeps the smaller of the two.
struct DeltaWriters {
    factory: ArrowRowGroupWriterFactory,
    /// Whether to encode a leaf column with it.
    leaves: Vec<bool>,
}

impl DeltaWriters {
    fn new(
        schema: &SchemaRef,
        leaves: &SchemaDescriptor,
        props: &WriterProperties,
    ) -> Result<Option<Self>, ParquetError> {
        let both = |path: &ColumnPath| {
            props.dictionary_enabled(path) && props.encoding(path) == Some(Encoding::DELTA_BINARY_PACKED)
        };
        let paths: Vec<_> = leaves.columns().iter().map(|leaf| leaf.path().clone()).collect();
        let leaves_with_both = paths.iter().map(both).collect::<Vec<_>>();
        if !leaves_with_both.contains(&true) {
            return Ok(None);
        }
        let without_dictionary = |b: WriterPropertiesBuilder, path| b.set_column_dictionary_enabled(path, false);
        let props = paths.into_iter().fold(props.clone().into_builder(), without_dictionary).build();
        // Only the factory is used: the chunks go to the other writer's file.
        let writer = SerializedFileWriter::new(std::io::sink(), leaves.root_schema_ptr(), Arc::new(props))?;
        let factory = ArrowRowGroupWriterFactory::new(&writer, schema.clone());
        Ok(Some(Self { factory, leaves: leaves_with_both }))
    }
}

/// Writes one Parquet file from sorted batches. Encoded row groups accumulate as bytes that the
/// caller takes with [`FileWriter::take`] and uploads as parts; memory is the row group being
/// encoded plus what wasn't taken.
pub struct FileWriter {
    schema: SchemaRef,
    writer: SerializedFileWriter<Buffer>,
    buffer: Buffer,
    factory: ArrowRowGroupWriterFactory,
    delta: Option<DeltaWriters>,
    /// The current row group's columns, one per leaf column.
    columns: Option<Vec<Column>>,
    rows_in_group: usize,
    row_group_rows: usize,
    /// Flush a row group once its encoded columns hold this many bytes, before `row_group_rows`.
    max_group_bytes: Option<usize>,
    /// Bytes taken by the caller so far.
    taken: u64,
    /// NaN counts of float columns, by field id.
    nan_counts: BTreeMap<i32, u64>,
    /// Of each column of the schema.
    field_ids: Vec<Option<i32>>,
    parallel: bool,
}

impl std::fmt::Debug for FileWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileWriter")
            .field("rows_in_group", &self.rows_in_group)
            .field("taken", &self.taken)
            .finish_non_exhaustive()
    }
}

impl FileWriter {
    /// A writer of files with columns `schema` (whose fields may carry Iceberg field ids as
    /// `PARQUET:field_id` metadata) and settings `props` (see [`writer_properties`]).
    pub fn new(schema: SchemaRef, props: WriterProperties) -> Result<Self, ParquetError> {
        let mut props = props;
        parquet::arrow::add_encoded_arrow_schema_to_metadata(&schema, &mut props);
        let props: WriterPropertiesPtr = Arc::new(props);
        let parquet_schema = ArrowSchemaConverter::new().with_coerce_types(props.coerce_types()).convert(&schema)?;
        let id = |column: &TypePtr| Some(column.get_basic_info()).filter(|c| c.has_id()).map(BasicTypeInfo::id);
        let field_ids = parquet_schema.root_schema().get_fields().iter().map(id).collect();
        let row_group_rows = props.max_row_group_row_count().unwrap_or(usize::MAX).max(1);
        let buffer = Buffer::default();
        let delta = DeltaWriters::new(&schema, &parquet_schema, &props)?;
        let writer = SerializedFileWriter::new(buffer.clone(), parquet_schema.root_schema_ptr(), props)?;
        let factory = ArrowRowGroupWriterFactory::new(&writer, schema.clone());
        Ok(Self {
            schema,
            writer,
            buffer,
            factory,
            delta,
            columns: None,
            rows_in_group: 0,
            row_group_rows,
            max_group_bytes: None,
            taken: 0,
            nan_counts: BTreeMap::new(),
            field_ids,
            parallel: cfg!(not(target_arch = "wasm32")),
        })
    }

    /// Ends row groups once their encoded columns hold `bytes`, even before the row count, to
    /// bound memory where it is scarce (128 MB in a Cloudflare Worker).
    #[must_use]
    pub fn with_max_row_group_bytes(mut self, bytes: Option<usize>) -> Self {
        self.max_group_bytes = bytes;
        self
    }

    /// Encodes the columns on one thread (as on WebAssembly), for measuring.
    #[must_use]
    pub fn sequential(mut self) -> Self {
        self.parallel = false;
        self
    }

    /// Writes rows that sort after every row written so far.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), ParquetError> {
        if batch.schema().fields() != self.schema.fields() {
            return Err(ParquetError::General("batch schema differs from the file's".into()));
        }
        self.count_nans(batch);
        // With a byte cap, encode in slices small enough to notice when the group is full.
        let step = if self.max_group_bytes.is_some() { BYTE_CHECK_ROWS } else { usize::MAX };
        let mut offset = 0;
        while offset < batch.num_rows() {
            let n = (self.row_group_rows - self.rows_in_group).min(batch.num_rows() - offset).min(step);
            self.encode(&batch.slice(offset, n))?;
            offset += n;
            let full = self.max_group_bytes.is_some_and(|max| self.group_memory() >= max);
            if self.rows_in_group == self.row_group_rows || full {
                self.flush_row_group()?;
            }
        }
        Ok(())
    }

    /// The bytes encoded since the last call, to be uploaded in order.
    pub fn take(&mut self) -> Vec<u8> {
        self.take_chunks().concat()
    }

    /// Like [`FileWriter::take`], as the chunks written (no copy into one buffer).
    pub fn take_chunks(&mut self) -> Vec<Vec<u8>> {
        let chunks = self.buffer.take();
        self.taken += chunks.iter().map(Vec::len).sum::<usize>() as u64;
        chunks
    }

    /// Bytes the file has so far, including the open row group's estimated size.
    pub fn size(&self) -> u64 {
        let open: usize = self.columns.iter().flatten().map(Column::size).sum();
        self.writer.bytes_written() as u64 + open as u64
    }

    fn group_memory(&self) -> usize {
        self.columns.iter().flatten().map(Column::memory_size).sum()
    }

    /// Memory the writer holds: the open row group and bytes not yet taken.
    pub fn memory_size(&self) -> usize {
        self.group_memory() + self.buffer.len()
    }

    /// Finishes the file: the last bytes to upload, and the file's statistics.
    pub fn finish(self) -> Result<(Vec<u8>, FileStats), ParquetError> {
        let (rest, stats) = self.finish_chunks()?;
        Ok((rest.concat(), stats))
    }

    /// Like [`FileWriter::finish`], with the last bytes as the chunks written.
    pub fn finish_chunks(mut self) -> Result<(Vec<Vec<u8>>, FileStats), ParquetError> {
        if self.rows_in_group > 0 {
            self.flush_row_group()?;
        }
        let metadata = self.writer.finish()?;
        let rest = self.take_chunks();
        let stats = FileStats::new(&metadata, self.taken, std::mem::take(&mut self.nan_counts));
        Ok((rest, FileStats { metadata: Arc::new(metadata), ..stats }))
    }

    fn encode(&mut self, batch: &RecordBatch) -> Result<(), ParquetError> {
        if self.columns.is_none() {
            let index = self.writer.flushed_row_groups().len();
            self.columns = Some(self.column_writers(index)?);
        }
        let Some(columns) = self.columns.as_mut() else { return Ok(()) };
        let mut leaves: Vec<ArrowLeafColumn> = Vec::with_capacity(columns.len());
        for (field, array) in self.schema.fields().iter().zip(batch.columns()) {
            leaves.extend(compute_leaves(field, array)?);
        }
        #[cfg(not(target_arch = "wasm32"))]
        if self.parallel && batch.num_rows() >= PARALLEL_MIN_ROWS && columns.len() > 1 {
            std::thread::scope(|s| {
                let handles: Vec<_> =
                    columns.iter_mut().zip(&leaves).map(|(w, leaf)| s.spawn(move || w.write(leaf))).collect();
                handles.into_iter().try_for_each(|h| h.join().unwrap_or_else(|_| Err(panicked())))
            })?;
            self.rows_in_group += batch.num_rows();
            return Ok(());
        }
        for (w, leaf) in columns.iter_mut().zip(&leaves) {
            w.write(leaf)?;
        }
        self.rows_in_group += batch.num_rows();
        Ok(())
    }

    fn column_writers(&self, row_group: usize) -> Result<Vec<Column>, ParquetError> {
        let writers = self.factory.create_column_writers(row_group)?;
        let Some(both) = &self.delta else {
            return Ok(writers.into_iter().map(|writer| Column { writer, delta: None }).collect());
        };
        let deltas = both.factory.create_column_writers(row_group)?.into_iter().zip(&both.leaves);
        let deltas = deltas.map(|(delta, wanted)| wanted.then_some(delta));
        Ok(writers.into_iter().zip(deltas).map(|(writer, delta)| Column { writer, delta }).collect())
    }

    fn flush_row_group(&mut self) -> Result<(), ParquetError> {
        let Some(columns) = self.columns.take() else { return Ok(()) };
        let chunks = self.close_columns(columns)?;
        let mut group = self.writer.next_row_group()?;
        for chunk in chunks {
            chunk.append_to_row_group(&mut group)?;
        }
        group.close()?;
        self.rows_in_group = 0;
        Ok(())
    }

    fn close_columns(&self, columns: Vec<Column>) -> Result<Vec<ArrowColumnChunk>, ParquetError> {
        #[cfg(not(target_arch = "wasm32"))]
        if self.parallel && columns.len() > 1 {
            return std::thread::scope(|s| {
                let handles: Vec<_> = columns.into_iter().map(|w| s.spawn(move || w.close())).collect();
                handles.into_iter().map(|h| h.join().unwrap_or_else(|_| Err(panicked()))).collect()
            });
        }
        columns.into_iter().map(Column::close).collect()
    }

    fn count_nans(&mut self, batch: &RecordBatch) {
        for (i, column) in batch.columns().iter().enumerate() {
            let nans = nan_count(column);
            if let (Some(nans), Some(id)) = (nans, self.field_ids[i]) {
                *self.nan_counts.entry(id).or_default() += nans;
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn panicked() -> ParquetError {
    ParquetError::General("a column encoder panicked".into())
}

/// NaNs in a float column; `None` for other types, nested ones with float fields too.
fn nan_count(column: &ArrayRef) -> Option<u64> {
    let count = |nans: usize| Some(nans as u64);
    match column.data_type() {
        DataType::Float64 => {
            let a = column.as_any().downcast_ref::<Float64Array>()?;
            count(a.iter().filter(|v| v.is_some_and(f64::is_nan)).count())
        }
        DataType::Float32 => {
            let a = column.as_any().downcast_ref::<Float32Array>()?;
            count(a.iter().filter(|v| v.is_some_and(f32::is_nan)).count())
        }
        _ => None,
    }
}

/// What Iceberg records about a data file ([`ParquetStats`], lakekit's: the same values
/// iceberg-rust's writer records, bounds in Iceberg's single-value binary encoding), and its
/// footer.
#[derive(Clone, Debug)]
pub struct FileStats {
    /// Counts, sizes, bounds and row group offsets.
    pub iceberg: ParquetStats,
    /// The footer, for readers that take footers from elsewhere (the head, spec 7).
    pub metadata: Arc<ParquetMetaData>,
}

impl FileStats {
    /// The statistics of a file of `file_size` bytes with footer `metadata`.
    pub fn new(metadata: &ParquetMetaData, file_size: u64, nan_counts: BTreeMap<i32, u64>) -> Self {
        Self { iceberg: ParquetStats::new(metadata, file_size, nan_counts), metadata: Arc::new(metadata.clone()) }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use arrow_array::{Decimal128Array, Int32Array, Int64Array, StringArray, StructArray, TimestampMicrosecondArray};
    use arrow_schema::{Field, Schema, TimeUnit};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    fn field(name: &str, ty: DataType, id: i32) -> Field {
        Field::new(name, ty, true).with_metadata(HashMap::from([("PARQUET:field_id".to_string(), id.to_string())]))
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            field("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), 1),
            field("device", DataType::Int32, 2),
            field("value", DataType::Float64, 3),
            field("name", DataType::Utf8, 4),
        ]))
    }

    fn batch(from: i64, n: i64) -> RecordBatch {
        let time = TimestampMicrosecondArray::from_iter_values(from..from + n).with_timezone("UTC");
        let device = Int32Array::from_iter_values((from..from + n).map(|i| i32::try_from(i % 7).unwrap() - 3));
        let value: Float64Array =
            (from..from + n).map(|i| Some(if i % 5 == 0 { f64::NAN } else { i as f64 })).collect();
        let name: StringArray = (from..from + n).map(|i| (i % 3 != 0).then(|| format!("n{}", i % 11))).collect();
        RecordBatch::try_new(schema(), vec![Arc::new(time), Arc::new(device), Arc::new(value), Arc::new(name)]).unwrap()
    }

    fn props(rows: usize) -> WriterProperties {
        let contract = Contract::from_properties(&HashMap::from([
            ("timelake.time-column".to_string(), "time".to_string()),
            ("timelake.row-group-rows".to_string(), rows.to_string()),
        ]))
        .unwrap();
        writer_properties(&schema(), &contract, DATA_PAGE_ROWS).unwrap()
    }

    fn write(parallel: bool, rows: usize) -> (Vec<u8>, FileStats) {
        let mut w = FileWriter::new(schema(), props(rows)).unwrap();
        if !parallel {
            w = w.sequential();
        }
        let mut bytes = vec![];
        for from in [0, 30_000, 60_000] {
            w.write(&batch(from, 30_000)).unwrap();
            bytes.extend(w.take());
        }
        let (rest, stats) = w.finish().unwrap();
        bytes.extend(rest);
        (bytes, stats)
    }

    #[test]
    fn files_read_back_with_their_statistics() {
        let (bytes, stats) = write(true, 40_000);
        assert_eq!((stats.iceberg.record_count, stats.iceberg.file_size), (90_000, bytes.len() as u64));
        assert_eq!(stats.iceberg.split_offsets.len(), 3, "row groups of 40,000 rows");
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap().build().unwrap();
        let rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(rows, 90_000);
        assert_eq!(stats.iceberg.lower_bounds[&1], 0i64.to_le_bytes());
        assert_eq!(stats.iceberg.upper_bounds[&1], 89_999i64.to_le_bytes());
        assert_eq!(
            (stats.iceberg.lower_bounds[&2].as_slice(), stats.iceberg.upper_bounds[&2].as_slice()),
            (&(-3i32).to_le_bytes()[..], &3i32.to_le_bytes()[..])
        );
        assert_eq!(stats.iceberg.nan_counts[&3], 18_000);
        assert_eq!(stats.iceberg.null_counts[&4], 30_000);
        assert_eq!(
            (stats.iceberg.lower_bounds[&4].as_slice(), stats.iceberg.upper_bounds[&4].as_slice()),
            (&b"n0"[..], &b"n9"[..])
        );
        assert_eq!(stats.iceberg.value_counts[&4], 90_000);
    }

    /// NaN is counted in the float columns before and after a nested one, by their own ids.
    #[test]
    fn nan_is_counted_beside_a_nested_column() {
        let sum = field("sum", DataType::Float64, 3);
        let schema = Arc::new(Schema::new(vec![
            field("before", DataType::Float64, 1),
            field("state", DataType::Struct(vec![sum.clone(), field("n", DataType::Int32, 4)].into()), 2),
            field("after", DataType::Float32, 5),
        ]));
        let state = StructArray::from(vec![
            (Arc::new(sum), Arc::new(Float64Array::from(vec![f64::NAN; 3])) as ArrayRef),
            (Arc::new(field("n", DataType::Int32, 4)), Arc::new(Int32Array::from(vec![1, 2, 3]))),
        ]);
        let before = Float64Array::from(vec![f64::NAN, 1.0, -f64::NAN]);
        let after = Float32Array::from(vec![None, Some(f32::NAN), Some(1.0)]);
        let columns: Vec<ArrayRef> = vec![Arc::new(before), Arc::new(state), Arc::new(after)];
        let mut writer = FileWriter::new(schema.clone(), WriterProperties::default()).unwrap();
        writer.write(&RecordBatch::try_new(schema, columns).unwrap()).unwrap();
        let (_, stats) = writer.finish().unwrap();
        assert_eq!(stats.iceberg.nan_counts, BTreeMap::from([(1, 2), (5, 1)]));
    }

    /// The footer of a file that a table with `contract` gets, written with `change`d properties.
    fn footer(
        schema: &SchemaRef,
        contract: &Contract,
        change: impl FnOnce(WriterPropertiesBuilder) -> WriterPropertiesBuilder,
    ) -> Arc<ParquetMetaData> {
        let props = change(writer_properties(schema, contract, DATA_PAGE_ROWS).unwrap().into_builder()).build();
        let mut writer = FileWriter::new(schema.clone(), props).unwrap();
        let rows = schema.fields().iter().map(|f| arrow_array::new_null_array(f.data_type(), 1)).collect();
        writer.write(&RecordBatch::try_new(schema.clone(), rows).unwrap()).unwrap();
        let file = bytes::Bytes::from(writer.finish().unwrap().0);
        ParquetRecordBatchReaderBuilder::try_new(file).unwrap().metadata().clone()
    }

    /// A table that keeps each row once, with a struct before the key columns, whose ids are 4 and 6, and the sort order 1
    /// by them.
    fn keyed() -> (SchemaRef, Contract) {
        let state = DataType::Struct(vec![field("a", DataType::Int32, 2), field("b", DataType::Int32, 3)].into());
        let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let fields = vec![field("state", state, 1), field("device", DataType::Int32, 4), field("time", time, 6)];
        let properties = [("timelake.time-column", "time"), ("timelake.series-key", "device")];
        let names = Contract::from_properties(&properties.map(|(k, v)| (k.to_string(), v.to_string())).into()).unwrap();
        let key_ids = Some(r#"{"series-key":[4],"time-column":6}"#.parse().unwrap());
        (Arc::new(Schema::new(fields)), Contract { key_ids, key_sort_orders: vec![1], dedup: true, ..names })
    }

    /// Parquet counts leaf columns, so the fields of a struct before the key columns move them. The field ids stay.
    #[test]
    fn a_file_says_what_its_rows_are_sorted_by() {
        let (schema, contract) = keyed();
        let ids = Some(r#"{"series-key":[4],"time-column":6,"ingest-time-column":7}"#.parse::<KeyIds>().unwrap());
        // The table's metadata also says whether its settings have changed. That is no matter of the file.
        let changed = ids.clone().map(|ids| KeyIds { settings_changed: true, ..ids });
        for (key_ids, recorded) in [(contract.key_ids.clone(), contract.key_ids.clone()), (changed, ids), (None, None)]
        {
            let contract = Contract { key_ids, ..contract.clone() };
            let footer = footer(&schema, &contract, |b| b);
            assert_eq!(sorted_by_ids(&footer), recorded);
            let sorting = footer.row_group(0).sorting_columns().unwrap();
            assert_eq!(sorting.iter().map(|c| c.column_idx).collect::<Vec<_>>(), [2, 3]);
        }
    }

    /// Which files count as sorted by the key, and as free of copies: by the sort order that the manifest names, by who
    /// wrote the file, and by what its footer says.
    #[test]
    fn a_footer_tells_whether_the_order_of_the_key_holds() {
        let (schema, contract) = keyed();
        let moved = Contract { key_names_moved: true, ..contract.clone() };
        let without_dedup = Contract { dedup: false, ..contract.clone() };
        let other =
            Contract { key_ids: Some(r#"{"series-key":[3],"time-column":6}"#.parse().unwrap()), ..moved.clone() };
        // The insertion time that the setting names has become another column.
        let arrived = |id: i32| {
            let ids = contract.key_ids.clone().map(|ids| KeyIds { ingest_time_column: Some(id), ..ids });
            Contract { key_ids: ids, ..contract.clone() }
        };
        let (before, after) = (arrived(7), arrived(8));
        let ours = footer(&schema, &contract, |b| b);
        let with_copies = footer(&schema, &without_dedup, |b| b);
        let once_before = footer(&schema, &before, |b| b);
        let copies_before = footer(&schema, &Contract { dedup: false, ..before.clone() }, |b| b);
        // 0.7.0 says less, and numbers the columns otherwise. The struct is the first column.
        let old = |by: &[i32]| {
            let by = by.iter().map(|&column_idx| SortingColumn { column_idx, descending: false, nulls_first: true });
            footer(&schema, &contract, |b| {
                b.set_created_by("timelake 0.7.0".into())
                    .set_key_value_metadata(None)
                    .set_sorting_columns(Some(by.collect()))
            })
        };
        let (by_old, by_other, by_time) = (old(&[1, 2]), old(&[0, 2]), old(&[2]));
        // Another program that copies the entries of a file that it read.
        let by_spark = footer(&schema, &contract, |b| b.set_created_by("parquet-mr version 1.16.0".into()));
        let unsigned = footer(&schema, &contract, |b| b.set_created_by(String::new()));
        for (what, contract, footer, sorted, once) in [
            ("ours", &contract, &ours, true, true),
            ("ours, names moved", &moved, &ours, true, true),
            ("ours, by another column", &other, &ours, false, false),
            ("written without dedup", &contract, &with_copies, true, false),
            ("without dedup, by its insertion time", &before, &copies_before, true, false),
            ("without dedup, by another insertion time", &after, &copies_before, false, false),
            ("without dedup, by one that was unset", &contract, &copies_before, false, false),
            ("each reading once, by another insertion time", &after, &once_before, true, true),
            ("0.7.0's", &contract, &by_old, true, true),
            ("0.7.0's, names moved", &moved, &by_old, false, false),
            ("0.7.0's, with another series key", &contract, &by_other, false, false),
            ("0.7.0's, without a series key", &contract, &by_time, false, false),
            ("Spark's", &contract, &by_spark, false, false),
            ("nobody's", &contract, &unsigned, false, false),
        ] {
            assert_eq!(contract.in_key_order(Some(1), footer), sorted, "{what}");
            assert_eq!(contract.in_key_order_once(Some(1), footer), once, "{what}");
            for order in [None, Some(2)] {
                assert!(!contract.in_key_order(order, footer) && !contract.in_key_order_once(order, footer), "{what}");
            }
        }
    }

    /// Parallel and sequential encoding write the same bytes.
    #[test]
    fn parallel_encoding_writes_the_same_file() {
        assert_eq!(write(true, 40_000).0, write(false, 40_000).0);
    }

    /// Wide decimals, stored as fixed-length bytes, get minimal bounds too.
    #[test]
    fn fixed_length_decimal_bounds_are_minimal() {
        let schema = Arc::new(Schema::new(vec![field("d", DataType::Decimal128(38, 2), 1)]));
        let values = Decimal128Array::from(vec![-129, 5, 1 << 40]).with_precision_and_scale(38, 2).unwrap();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
        let contract = Contract::from_properties(&HashMap::new()).unwrap();
        let mut w =
            FileWriter::new(schema.clone(), writer_properties(&schema, &contract, DATA_PAGE_ROWS).unwrap()).unwrap();
        w.write(&batch).unwrap();
        let (_, stats) = w.finish().unwrap();
        assert_eq!(stats.iceberg.lower_bounds[&1], [0xff, 0x7f]);
        assert_eq!(stats.iceberg.upper_bounds[&1], [0x01, 0, 0, 0, 0, 0]);
    }

    /// Every level the format accepts, and only those, is one Parquet writes.
    #[test]
    fn compression_levels_are_parquets() {
        use crate::value::Choice;
        for &codec in CompressionCodec::ALL {
            let Some(levels) = codec.levels() else { continue };
            for level in (levels.start() - 1)..=(levels.end() + 1) {
                let ours = crate::Compression::new(codec, Some(level));
                let parquet = match codec {
                    CompressionCodec::Zstd => ZstdLevel::try_new(level).is_ok(),
                    CompressionCodec::Gzip => u32::try_from(level).is_ok_and(|l| GzipLevel::try_new(l).is_ok()),
                    _ => u32::try_from(level).is_ok_and(|l| BrotliLevel::try_new(l).is_ok()),
                };
                assert_eq!(ours.is_ok(), parquet, "{codec} {level}");
                if let Ok(c) = ours {
                    compression(c).unwrap();
                }
            }
        }
        assert_eq!(
            compression(crate::Compression::default()).unwrap(),
            Compression::ZSTD(ZstdLevel::try_new(ZSTD_LEVEL).unwrap())
        );
    }

    /// A table whose compression properties can't be written with fails writes with why.
    #[test]
    fn invalid_compression_fails_writes() {
        let schema = Arc::new(Schema::new(vec![field("v", DataType::Float64, 1)]));
        let properties = HashMap::from([(crate::property::COMPRESSION_CODEC.to_string(), "lzo".to_string())]);
        let contract = Contract::from_properties(&properties).unwrap();
        let err = writer_properties(&schema, &contract, DATA_PAGE_ROWS).unwrap_err().to_string();
        assert!(err.starts_with("write.parquet.compression-codec \"lzo\""), "{err}");
    }

    /// Floats get a dictionary falling back to byte-stream-split, or byte-stream-split alone.
    #[test]
    fn float_encodings() {
        let schema = Arc::new(Schema::new(vec![field("v", DataType::Float64, 1)]));
        let path = ColumnPath::from("v");
        for (value, dictionary) in [(None, true), (Some("byte-stream-split"), false)] {
            let properties: HashMap<String, String> =
                value.map(|v| (crate::property::FLOAT_ENCODING.to_string(), v.to_string())).into_iter().collect();
            let contract = Contract::from_properties(&properties).unwrap();
            let props = writer_properties(&schema, &contract, DATA_PAGE_ROWS).unwrap();
            assert_eq!(props.dictionary_enabled(&path), dictionary, "{value:?}");
            assert_eq!(props.encoding(&path), Some(Encoding::BYTE_STREAM_SPLIT), "{value:?}");
        }
    }

    /// Whole numbers in the same order: a counter, which is smaller as differences, and few values that repeat, smaller
    /// with a dictionary. The series key always has a dictionary.
    #[test]
    fn integer_encodings() {
        const ROWS: i64 = 100_000;
        let types = [
            DataType::Int32,
            DataType::Int64,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Decimal128(18, 3),
        ];
        let mut fields = vec![field("series", DataType::Int64, 1)];
        let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..ROWS))];
        for (id, ty) in (2..).step_by(2).zip(&types) {
            let counter = Int64Array::from_iter_values((0..ROWS).map(|i| i * 1000 + i % 3));
            let repeats = Int64Array::from_iter_values(
                (0..ROWS).map(|i| [0, 1 << 30, 7, 1 << 29][usize::try_from(i * i / 7 % 4).unwrap()]),
            );
            for (id, name, values) in [(id, "counter", counter), (id + 1, "repeats", repeats)] {
                fields.push(field(&format!("{name} {ty}"), ty.clone(), id));
                columns.push(match ty {
                    DataType::Decimal128(p, s) => {
                        let values = Decimal128Array::from_iter_values(values.values().iter().map(|&v| v.into()));
                        Arc::new(values.with_precision_and_scale(*p, *s).unwrap())
                    }
                    ty => arrow_cast::cast(&values, ty).unwrap(),
                });
            }
        }
        let schema = Arc::new(Schema::new(fields));
        let rows = RecordBatch::try_new(schema.clone(), columns).unwrap();
        for encoding in [None, Some("dictionary"), Some("delta")] {
            let key = Some((crate::property::SERIES_KEY.to_string(), "series".to_string()));
            let encoding_property = encoding.map(|v| (crate::property::INTEGER_ENCODING.to_string(), v.to_string()));
            let contract = Contract::from_properties(&key.into_iter().chain(encoding_property).collect()).unwrap();
            let file = |parallel| {
                let props = writer_properties(&schema, &contract, DATA_PAGE_ROWS).unwrap();
                let mut writer = FileWriter::new(schema.clone(), props).unwrap();
                writer.parallel = parallel;
                writer.write(&rows).unwrap();
                bytes::Bytes::from(writer.finish().unwrap().0)
            };
            assert_eq!(file(true), file(false), "{encoding:?}");
            let reader = ParquetRecordBatchReaderBuilder::try_new(file(true)).unwrap().with_batch_size(rows.num_rows());
            for column in reader.metadata().row_group(0).columns() {
                let name = column.column_path().string();
                let delta = match encoding {
                    _ if name == "series" => false,
                    None => name.starts_with("counter"),
                    Some(encoding) => encoding == "delta",
                };
                let encodings: Vec<_> = column.encodings().collect();
                assert_eq!(
                    encodings.contains(&Encoding::DELTA_BINARY_PACKED),
                    delta,
                    "{encoding:?} {name}: {encodings:?}"
                );
                assert_eq!(column.dictionary_page_offset().is_none(), delta, "{encoding:?} {name}");
            }
            assert_eq!(reader.build().unwrap().next().unwrap().unwrap(), rows, "{encoding:?}");
        }
    }
}
