//! Appends for the shared write path (the WASM writer): rows are prepared as the engine prepares
//! them ([`crate::rows`]), written with the shared Parquet writer ([`crate::file`]) and committed
//! with the engine's protocol ([`crate::commit`]).

use std::collections::{HashMap, HashSet};

use arrow_array::RecordBatch;

use crate::AutoMaintainBy;
use crate::batch_ids::{self, BatchId, Named};
use crate::commit::{Change, CommitInfo, commit};
use crate::error::{WriteError, WriteResult};
use crate::file::{FileStats, FileWriter, writer_properties};
use crate::footer;
use crate::iceberg::{DataFile, partition_values};
use crate::layout::{data_file_uri, partition_dir};
use crate::maintain::{Appended, MaintainOptions, MaintainReport, Maintains, PastCommit, maintain_this};
use crate::rounding::round_batches;
use crate::rows::{latest_of_sorted, newest_time, sort_and_split};
use crate::store::{Host, Upload, uuid_v4, uuid_v7};
use crate::table::TableState;

/// Bytes sent per part of a multipart upload: S3 and R2 take parts of 5 MiB or more, and R2 wants
/// every part but the last to be the same size.
pub const PART_BYTES: usize = 8 << 20;

/// Options for [`append`].
#[derive(Clone, Debug, Default)]
pub struct AppendOptions {
    /// Idempotency key: appending the same batch id twice commits once, as long as the table knows the id
    /// (`batch-id-retention`).
    pub batch_id: Option<String>,
    /// The ids of several batches, appended as one. They are committed with the rows, all or none. If the table
    /// knows them all, nothing is written; if it knows some of them only, that is a
    /// [`WriteError::BatchesKnown`], and nothing is written either.
    pub batch_ids: Vec<BatchId>,
    /// Extra snapshot summary properties.
    pub properties: HashMap<String, String>,
    /// Override the table's `auto-maintain`.
    pub maintain: Option<bool>,
    /// Cap on the bytes inline compaction reads after this append (see
    /// [`MaintainOptions::max_bytes`]).
    pub max_compact_bytes: Option<u64>,
}

/// What [`append`] did.
#[derive(Debug, Default)]
pub struct AppendReport {
    /// Rows committed (after in-append dedup); 0 for a duplicate batch.
    pub rows: usize,
    /// Data files committed.
    pub files: usize,
    /// Bytes of data files committed.
    pub bytes: u64,
    /// Values that were rounded to the decimals of their column, with the setting `round-decimals`. Those of rows that
    /// a later one in the append replaces count, too.
    pub rounded: u64,
    /// The commit.
    pub commit: CommitInfo,
    /// Inline maintenance after the commit: `None` if it didn't run or had nothing to do. An
    /// error here means the append is committed but maintenance failed: don't retry the append.
    pub maintenance: Option<WriteResult<MaintainReport>>,
}

/// Appends `batches` to `table` as one commit; returns the new version.
pub async fn append<H: Host>(
    host: &H,
    table: TableState,
    batches: &[RecordBatch],
    opts: &AppendOptions,
) -> WriteResult<(TableState, AppendReport)> {
    let now_us = host.now_ms().saturating_mul(1000);
    let (batches, rounded) = round_batches(batches, &table.schema, &table.contract)?;
    let partitions = sort_and_split(&table.schema, &table.contract, &batches, now_us)?;
    let rows: usize = partitions.iter().flat_map(|(_, b)| b).map(RecordBatch::num_rows).sum();
    let touched: HashSet<Option<i32>> = partitions.iter().map(|(p, _)| *p).collect();
    let latest = latest_of_sorted(&table.schema, &table.contract, &partitions)?;
    let newest = newest_time(&table.contract, latest.as_ref())?;
    let batch_id = opts.batch_id.iter().map(|id| id.as_str().into());
    let batch_ids = batch_ids::distinct(batch_id.chain(opts.batch_ids.iter().cloned()));
    let Named { properties: named, file: ids_file } = Named::new(&batch_ids, &table.location, uuid_v4(host))?;
    let ids_file = ids_file.filter(|_| rows > 0);
    let mut files = vec![];
    let mut footers = vec![];
    let write_rows = async {
        for (partition, batches) in &partitions {
            for (file, footer) in write_files(host, &table, *partition, batches).await? {
                footers.push((file.path.clone(), footer));
                files.push(file);
            }
        }
        Ok::<_, WriteError>(())
    };
    let write_ids = async {
        match &ids_file {
            Some((uri, bytes)) => host.put(uri, bytes.clone()).await,
            None => Ok(()),
        }
    };
    let (rows_written, ids_written) = futures_util::future::join(write_rows, write_ids).await;
    let mut paths: Vec<String> = files.iter().map(|f: &DataFile| f.path.clone()).collect();
    paths.extend(ids_file.map(|(uri, _)| uri));
    if let Err(e) = rows_written.and(ids_written.map_err(WriteError::from)) {
        let _ = host.delete(&paths).await;
        return Err(e);
    }
    if files.is_empty() {
        let info = CommitInfo { version: table.version, ..CommitInfo::default() };
        return Ok((table, AppendReport { commit: info, ..AppendReport::default() }));
    }
    let (n_files, bytes) = (files.len(), files.iter().map(|f| f.file_size).sum());
    let mut props = opts.properties.clone();
    props.extend(named);
    let maintains = opts.maintain.unwrap_or(table.contract.auto_maintain);
    if maintains && table.contract.auto_maintain_by == AutoMaintainBy::OneAppend {
        props.extend(Maintains::Files.summary(newest));
    }
    let committed = commit(host, table, &Change::Append { files, latest, batch_ids }, &props).await;
    if !matches!(&committed, Ok((_, info)) if !info.duplicate)
        && !matches!(committed, Err(WriteError::CommitUnknown(_)))
    {
        // Nothing references the data files.
        let _ = host.delete(&paths).await;
    }
    let (mut table, info) = committed?;
    if info.duplicate {
        return Ok((table, AppendReport { commit: info, ..AppendReport::default() }));
    }
    table.footers.extend(footers);
    table.write_pointers(host).await;
    let mut report = AppendReport { rows, files: n_files, bytes, rounded, commit: info, maintenance: None };
    if !maintains {
        return Ok((table, report));
    }
    // With a commit that landed though its answer was lost, the current snapshot can be another writer's. If its own has
    // expired since, it counts as number 0, before all listed ones: what they made due is another append's turn.
    let snapshots = table.metadata.snapshots();
    let own = snapshots.iter().find(|s| s.snapshot_id == report.commit.snapshot_id).map_or(0, |s| s.sequence_number);
    let commits = snapshots.iter().map(|s| PastCommit::new(s.sequence_number, s.timestamp_ms, &s.summary));
    let appended = Appended::new(own, touched);
    let mut maintain_opts = MaintainOptions::inline(&table.contract, commits, appended, host.now_ms());
    maintain_opts.max_bytes = opts.max_compact_bytes;
    // Boxed, or the future of every append has its size.
    match Box::pin(maintain_this(host, table.clone(), &maintain_opts)).await {
        Ok((maintained, done)) => {
            report.maintenance = (!done.is_noop()).then_some(Ok(done));
            Ok((maintained, report))
        }
        Err(e) => {
            report.maintenance = Some(Err(e));
            Ok((table, report))
        }
    }
}

/// Writes the sorted rows of one partition as data files of the table's target size, each with its
/// encoded footer (for the head).
pub async fn write_files<H: Host>(
    host: &H,
    table: &TableState,
    partition: Option<i32>,
    batches: &[RecordBatch],
) -> WriteResult<Vec<(DataFile, Vec<u8>)>> {
    let mut writer = PartitionFiles::new(host, table, partition)?;
    for rows in batches {
        if let Err(e) = writer.write(rows).await {
            writer.abort().await;
            return Err(e);
        }
    }
    writer.finish().await
}

/// Writes sorted batches of one partition into files of the target size, uploading as they grow.
/// After a failed [`write`](Self::write), [`abort`](Self::abort) removes what was written.
pub struct PartitionFiles<'a, H: Host> {
    host: &'a H,
    table: &'a TableState,
    partition: Option<i32>,
    open: Option<OpenFile<H::Upload>>,
    done: Vec<(DataFile, Vec<u8>)>,
}

impl<H: Host> std::fmt::Debug for PartitionFiles<'_, H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionFiles").field("partition", &self.partition).finish_non_exhaustive()
    }
}

struct OpenFile<U> {
    uri: String,
    writer: FileWriter,
    /// Encoded bytes not sent yet, as the writer's chunks.
    pending: Pending,
    upload: Option<U>,
}

/// Bytes waiting to be uploaded, kept as chunks and copied into parts of exactly `PART_BYTES`:
/// parts of one size reuse the memory the previous part freed.
#[derive(Default)]
struct Pending {
    chunks: std::collections::VecDeque<Vec<u8>>,
    len: usize,
}

impl Pending {
    fn extend(&mut self, chunks: Vec<Vec<u8>>) {
        for c in chunks {
            self.len += c.len();
            self.chunks.push_back(c);
        }
    }

    /// The first `n` bytes (or all, if fewer) as one buffer.
    fn take(&mut self, n: usize) -> Vec<u8> {
        let n = n.min(self.len);
        let mut part = Vec::with_capacity(n);
        while part.len() < n {
            let Some(mut chunk) = self.chunks.pop_front() else { break };
            let want = n - part.len();
            if chunk.len() > want {
                let rest = chunk.split_off(want);
                self.chunks.push_front(rest);
            }
            part.extend_from_slice(&chunk);
        }
        self.len -= part.len();
        part
    }
}

impl<'a, H: Host> PartitionFiles<'a, H> {
    /// A writer of `partition`'s files for `table`.
    pub fn new(host: &'a H, table: &'a TableState, partition: Option<i32>) -> WriteResult<Self> {
        Ok(Self { host, table, partition, open: None, done: vec![] })
    }

    /// Writes rows that sort after every row written so far.
    pub async fn write(&mut self, batch: &RecordBatch) -> WriteResult<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let file = if let Some(f) = self.open.take() {
            f
        } else {
            let page_rows = self.host.data_page_rows();
            let props = writer_properties(&self.table.schema, &self.table.contract, page_rows)?;
            OpenFile {
                uri: data_file_uri(
                    &partition_dir(&self.table.location, &self.table.contract, self.partition),
                    uuid_v7(self.host, self.host),
                ),
                writer: FileWriter::new(self.table.schema.clone(), props)?
                    .with_max_row_group_bytes(self.host.max_row_group_bytes()),
                pending: Pending::default(),
                upload: None,
            }
        };
        // Kept in `open` until closed, so `abort` finds its upload if anything below fails.
        let file = self.open.insert(file);
        file.writer.write(batch)?;
        file.pending.extend(file.writer.take_chunks());
        // Parts of exactly PART_BYTES: R2 requires every part but the last to have the same size.
        while file.pending.len >= PART_BYTES {
            if file.upload.is_none() {
                file.upload = Some(self.host.upload(&file.uri).await?);
            }
            if let Some(upload) = &mut file.upload {
                upload.put_part(file.pending.take(PART_BYTES)).await?;
            }
        }
        if file.writer.size() >= self.table.contract.target_file_size
            && let Some(file) = self.open.take()
        {
            self.close(file).await?;
        }
        Ok(())
    }

    /// Writes out `file`. If that fails, nothing of it is left: its upload is aborted, or the
    /// object it may have written is deleted.
    async fn close(&mut self, file: OpenFile<H::Upload>) -> WriteResult<()> {
        let OpenFile { uri, writer, mut pending, upload } = file;
        let finished = writer.finish_chunks();
        let stats = if let Some(mut u) = upload {
            let sent = async {
                let (rest, stats) = finished?;
                pending.extend(rest);
                // Full parts first: R2 takes a last part no larger than the others.
                while pending.len > 0 {
                    u.put_part(pending.take(PART_BYTES)).await?;
                }
                Ok(stats)
            }
            .await;
            match sent {
                Ok(stats) => {
                    if let Err(e) = u.complete().await {
                        let _ = self.host.delete(std::slice::from_ref(&uri)).await;
                        return Err(e.into());
                    }
                    stats
                }
                Err(e) => {
                    u.abort().await;
                    return Err(e);
                }
            }
        } else {
            let (rest, stats) = finished?;
            pending.extend(rest);
            let all = pending.len;
            if let Err(e) = self.host.put(&uri, pending.take(all)).await {
                let _ = self.host.delete(std::slice::from_ref(&uri)).await;
                return Err(e.into());
            }
            stats
        };
        let footer = footer::encode(&stats.metadata)?;
        self.done.push((data_file(self.table, uri, self.partition, &stats), footer));
        Ok(())
    }

    /// Closes the last file; returns the files written with their footers. If that fails, the
    /// files are deleted.
    pub async fn finish(mut self) -> WriteResult<Vec<(DataFile, Vec<u8>)>> {
        if let Some(file) = self.open.take()
            && let Err(e) = self.close(file).await
        {
            self.abort().await;
            return Err(e);
        }
        Ok(self.done)
    }

    /// After a failed write: aborts the open file's upload and deletes the files already written.
    /// Best effort: what can't be removed is left for orphan cleanup.
    pub async fn abort(self) {
        if let Some(OpenFile { upload: Some(u), .. }) = self.open {
            u.abort().await;
        }
        let paths: Vec<String> = self.done.into_iter().map(|(f, _)| f.path).collect();
        if !paths.is_empty() {
            let _ = self.host.delete(&paths).await;
        }
    }
}

/// The Iceberg entry of a written file.
pub fn data_file(table: &TableState, uri: String, partition: Option<i32>, stats: &FileStats) -> DataFile {
    DataFile {
        sort_order_id: table.contract.written_sort_order(),
        ..stats.iceberg.data_file(uri, partition_values(table.contract.chunk, partition))
    }
}
