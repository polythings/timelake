//! The files that a compaction of the shared write path reads.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::basic::{Compression, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};

use crate::error::WriteResult;
use crate::footer;
use crate::rows::align_batch;
use crate::sort::{Hold, OrderCheck, RunSorter, Runs, SortedRows, key_columns};
use crate::store::Host;
use crate::table::TableState;
use crate::windows::{Reading, RowGroupReader, WindowSize, Windows};

/// How an input that isn't in order is sorted: in smaller runs than in the engine, which are compressed more, since a
/// Worker has 128 MB.
fn runs() -> Runs {
    Runs { bytes: 16 << 20, batch_rows: 1024, codec: Compression::ZSTD(ZstdLevel::default()), open: 0 }
}
/// What is decoded of an input at once: a page of the files written from WebAssembly. There is no room for readers of
/// each input that stay open. The merge can still have a window while it gets the next.
const WINDOW: Reading =
    Reading { window: WindowSize { rows: crate::file::WASM_DATA_PAGE_ROWS, bytes: 2 << 20 }, open: 0, at_once: 2 };

/// One input of a compaction. It fetches a row group at a time, with one request unless other columns are between
/// those that it reads, and decodes it in [`Windows`].
pub(super) struct Input {
    path: String,
    pub(super) size: u64,
    metadata: ArrowReaderMetadata,
    windows: Windows,
    /// All rows of the file, if they had to be sorted.
    pub(super) sorted: Option<SortedRows>,
    /// The row group being read, and the next one.
    rows: Option<RowGroupReader>,
    next_group: usize,
}

impl Input {
    /// The file at `path` of `size` bytes, of which `columns` are read.
    pub(super) fn new(path: String, size: u64, metadata: ArrowReaderMetadata, columns: &ProjectionMask) -> Self {
        let windows = Windows::new(metadata.clone(), columns, WINDOW);
        Self { path, size, metadata, windows, sorted: None, rows: None, next_group: 0 }
    }

    pub(super) fn footer(&self) -> &ParquetMetaData {
        self.metadata.metadata()
    }

    /// The bytes that a merge holds of the file if its rows are in order ([`Windows::memory`]).
    pub(super) fn memory(&self) -> usize {
        self.windows.memory()
    }

    /// About how much all rows take in Arrow's format, if the footer tells.
    pub(super) fn all_rows(&self) -> Option<usize> {
        self.windows.all_rows()
    }

    /// About how much a row takes in Arrow's format.
    pub(super) fn row_bytes(&self) -> usize {
        self.windows.row_bytes()
    }

    /// The next batch in the order of the key, aligned to the table's `schema`; `None` at the end.
    pub(super) async fn next<H: Host>(&mut self, host: &H, schema: &SchemaRef) -> WriteResult<Option<RecordBatch>> {
        match &mut self.sorted {
            Some(rows) => rows.next().transpose(),
            None => self.next_in_file(host, schema).await,
        }
    }

    /// Reads all rows and sorts them by the columns `order`. `None` if they take more than `room` bytes, held like this.
    pub(super) async fn sort<H: Host>(
        &self,
        host: &H,
        table: &TableState,
        order: &[String],
        (room, hold): (usize, Hold),
    ) -> WriteResult<Option<SortedRows>> {
        let mut rows = self.again(self.windows.clone());
        let mut sorter = RunSorter::new(table.schema.clone(), order.to_vec(), hold, runs(), room);
        while let Some(batch) = rows.next_in_file(host, &table.schema).await? {
            if let Some(run) = sorter.push(batch)
                && !sorter.add(run.sort()?)
            {
                return Ok(None);
            }
        }
        sorter.finish()
    }

    /// Whether the rows are in the order of the key: reads its columns. If they take more than `room` bytes, it doesn't
    /// try, and says no.
    pub(super) async fn is_in_order<H: Host>(
        &self,
        host: &H,
        table: &TableState,
        (order, room): (&[String], usize),
    ) -> WriteResult<bool> {
        let indices = order.iter().map(|name| table.schema.index_of(name)).collect::<Result<Vec<_>, _>>()?;
        let schema = Arc::new(table.schema.project(&indices)?);
        let columns = key_columns(&self.metadata, order);
        let mut keys = self.again(Windows::new(self.metadata.clone(), &columns, WINDOW));
        if keys.memory() > room {
            return Ok(false);
        }
        let mut check = OrderCheck::new(&schema)?;
        while let Some(batch) = keys.next_in_file(host, &schema).await? {
            if !check.goes_on(batch.columns())? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The file from the start, read in these windows.
    fn again(&self, windows: Windows) -> Self {
        let (path, metadata) = (self.path.clone(), self.metadata.clone());
        Self { path, size: self.size, metadata, windows, sorted: None, rows: None, next_group: 0 }
    }

    /// The next batch as the file has it, aligned to `schema`; `None` at the end.
    async fn next_in_file<H: Host>(&mut self, host: &H, schema: &SchemaRef) -> WriteResult<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.rows.as_mut().and_then(Iterator::next) {
                return Ok(Some(align_batch(&batch?, schema)?));
            }
            // Before the next one is fetched.
            self.rows = None;
            if self.next_group == self.windows.row_groups() {
                return Ok(None);
            }
            let mut bytes = vec![];
            for range in self.windows.ranges(self.next_group) {
                bytes.push(host.get_range(&self.path, range.start, range.end - range.start).await?.into());
            }
            self.rows = Some(self.windows.read(self.next_group, bytes));
            self.next_group += 1;
        }
    }
}

/// Reads the footer of the file at `path` of `size` bytes (one request for typical files).
pub(super) async fn read_footer<H: Host>(host: &H, path: &str, size: u64) -> WriteResult<Arc<ParquetMetaData>> {
    let mut want = footer::PREFETCH.min(size);
    loop {
        let tail = Bytes::from(host.get_range(path, size - want, want).await?);
        let mut reader = ParquetMetaDataReader::new()
            .with_column_index_policy(PageIndexPolicy::Skip)
            .with_offset_index_policy(PageIndexPolicy::Optional);
        match reader.try_parse_sized(&tail, size) {
            Ok(()) => return Ok(Arc::new(reader.finish()?)),
            Err(ParquetError::NeedMoreData(n)) if (n as u64) > want && (n as u64) <= size => want = n as u64,
            Err(e) => return Err(e.into()),
        }
    }
}
