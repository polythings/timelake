//! Maintenance for the shared write path (the WASM writer): retention, compaction by streaming
//! merge (spec 19), and snapshot expiry with file cleanup, planned as the engine's `maintain`
//! plans them ([`plan`]). Compaction reads each input a window of pages at a time through ranged
//! reads, so memory is a window per input and the row group being written; a cap on the bytes one
//! run rewrites keeps a run within a request's CPU time. Rollups are left to the engine.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};

use crate::append::PartitionFiles;
use crate::bounds::{self, Bound};
use crate::commit::{Change, MAX_ATTEMPTS, backoff_millis, commit, find, publish, reload, still_there};
use crate::error::{WriteError, WriteResult};
use crate::footer;
use crate::iceberg::{DataFile, Entry, ManifestFile, read_manifest, read_manifest_list, time_partition};
use crate::layout::{expired_files_prefix, hint_uri, in_store, metadata_uri, table_location};
use crate::merge::{Merge, MergeOptions, Step};
use crate::metadata::{SnapshotRef, TimelakeMetadata};
use crate::name::TableName;
use crate::rows::align_batch;
use crate::sort::{OrderCheck, RunSorter, SortedRows, key_columns};
use crate::store::{Host, uuid_v4};
use crate::table::TableState;
use crate::{property, summary};

mod expired;
mod pieces;
mod plan;

pub use expired::*;
pub use pieces::*;
pub use plan::*;

/// Rows per batch read from an input, and per batch the merge hands the writer: the WebAssembly
/// writer's, small because a merge holds a batch per input (measured: 1,024 and 8,192 rows peak at
/// 77 MiB merging 24 files of 50,000 TSBS rows, against 97 MiB with the engine's 4,096 and 65,536,
/// for 15% more time).
const READ_BATCH_ROWS: usize = 1024;
const MERGED_BATCH_ROWS: usize = 8 * 1024;
/// How much of an input that isn't in order is sorted at once, in bytes of Arrow's format: less than in the engine, for
/// the same reason.
const RUN_BYTES: usize = 16 << 20;
/// Compressed bytes of an input read per window (the pages covering a window's rows).
const WINDOW_BYTES: u64 = 128 << 10;
/// How many footers planning reads at once.
const FOOTERS_AT_ONCE: usize = 16;

/// Runs maintenance: retention, then compaction, then snapshot expiry. Returns the new version.
///
/// Rollups aren't refreshed (`opts.rollups` is the engine's). What they lack of the partitions that retention drops is
/// lost to them, and counted in [`MaintainReport::rollup_rows_skipped`].
pub async fn maintain<H: Host>(
    host: &H,
    table: TableState,
    opts: &MaintainOptions,
) -> WriteResult<(TableState, MaintainReport)> {
    let started = host.now_ms();
    let mut report = MaintainReport::default();
    let mut table = table;
    if opts.retention {
        table = retention(host, table, &mut report).await?;
    }
    if opts.compact {
        table = compact(host, table, opts, &mut report).await?;
    }
    if opts.expire {
        table = expire(host, table, &mut report).await?;
    }
    report.duration = Duration::from_millis(u64::try_from(host.now_ms().saturating_sub(started)).unwrap_or(0));
    Ok((table, report))
}

/// Drops whole time partitions entirely older than the retention period.
async fn retention<H: Host>(host: &H, mut table: TableState, report: &mut MaintainReport) -> WriteResult<TableState> {
    let looked = past_retention(host, &mut table).await;
    if looked.as_ref().is_ok_and(|(_, removed)| removed.is_empty()) {
        return Ok(table);
    }
    // By the newest version's retention: `table` may be from before a longer one was set.
    let (mut newest, mut plans) = (reload(host, &table).await?, 1);
    if let Err(e) = looked
        && newest.version == table.version
    {
        // Otherwise, another process may have expired `table`, and the list of its files with it.
        return Err(e);
    }
    loop {
        let (plan, removed) = past_retention(host, &mut newest).await?;
        if removed.is_empty() {
            // Not the newest version: this run committed nothing on it.
            return Ok(table);
        }
        let RetentionPlan { kept_from, dropped_before, partitions, .. } = plan;
        let files_dropped = removed.len();
        let change = Change::Delete { removed, lvi_cutoff: Some(kept_from), dropped_before };
        match commit(host, newest.clone(), &change, &HashMap::<String, String>::new()).await {
            Ok((table, _)) => {
                report.partitions_dropped += partitions;
                report.files_dropped += files_dropped;
                report.rollup_rows_skipped += rows_rollups_lack(host, &table, change.removed()).await;
                return Ok(table);
            }
            Err(e) => newest = after_lost_race(host, &newest, Some(change.removed()), plans, e).await?,
        }
        plans += 1;
    }
}

/// The newest version of `table`, to plan a step again that failed with `error`, because another process has removed
/// some of its `files` from the table since. The error itself if that isn't why, or if it was plan [`MAX_PLANS`].
/// `files` is `None` if the list of them can't be read any more: then there has to be a newer version. If the table was
/// dropped, the error says that instead, whether or not there is another one with its name.
async fn after_lost_race<H: Host>(
    host: &H,
    table: &TableState,
    files: Option<&[Entry]>,
    plan: usize,
    error: WriteError,
) -> WriteResult<TableState> {
    if plan >= MAX_PLANS || matches!(error, WriteError::CommitUnknown(_)) {
        return Err(error);
    }
    let mut newest = match reload(host, table).await {
        Ok(newest) => newest,
        Err(dropped @ (WriteError::NotFound(_) | WriteError::Conflict(_))) => return Err(dropped),
        Err(_) => return Err(error),
    };
    let Ok(live) = newest.live_files(host).await else { return Err(error) };
    let live: HashSet<&str> = live.iter().map(|e| e.file.path.as_str()).collect();
    let gone = files.map(|files| files.iter().any(|e| !live.contains(e.file.path.as_str())));
    if gone.unwrap_or(newest.version > table.version) { Ok(newest) } else { Err(error) }
}

/// What the retention of `table` drops now, and those files.
async fn past_retention<H: Host>(host: &H, table: &mut TableState) -> WriteResult<(RetentionPlan, Vec<Entry>)> {
    let now_micros = host.now_ms().saturating_mul(1000);
    let time_id = time_field_id(table);
    let files = table.live_files(host).await?.to_vec();
    let planned: Vec<_> = files.iter().map(|e| plan_file(e, time_id)).collect();
    let plan = retention_plan(&table.contract, now_micros, None, &planned).unwrap_or_default();
    let removed = plan.files.iter().map(|&i| files[i].clone()).collect();
    Ok((plan, removed))
}

/// The rows of `dropped` that the rollups of `table` don't have, counted for each: this writer doesn't refresh them,
/// and the engine finds the rows gone. A rollup that can't be read isn't counted, and neither is a table that isn't one
/// of this table's rollups any more.
async fn rows_rollups_lack<H: Host>(host: &H, table: &TableState, dropped: &[Entry]) -> u64 {
    let warehouse = table.location.rsplitn(3, '/').nth(2).unwrap_or_default();
    let mut rows = 0u64;
    for name in table.contract.rollups.iter().filter_map(|n| n.parse::<TableName>().ok()) {
        let Ok(rollup) = TableState::load(host, &table_location(warehouse, &name)).await else { continue };
        let source =
            rollup.metadata.properties().get(property::ROLLUP_SOURCE).and_then(|s| s.parse::<TableName>().ok());
        if source.is_none_or(|source| table_location(warehouse, &source) != table.location) {
            continue;
        }
        let summary = rollup.metadata.summary();
        let reflected = summary.get(summary::ROLLUP_SOURCE_SEQUENCE).and_then(|s| s.parse::<i64>().ok()).unwrap_or(-1);
        let lacking = dropped.iter().filter(|e| e.sequence_number > reflected);
        rows = lacking.fold(rows, |n, e| n.saturating_add(e.file.record_count));
    }
    rows
}

/// Rewrites groups of small (or unsorted) files into sorted files of the target size, removing
/// duplicate `(series, time)` rows (latest write wins) when dedup is on. Returns the new version, or
/// `table` if there was nothing to rewrite, or nothing any more.
async fn compact<H: Host>(
    host: &H,
    table: TableState,
    opts: &MaintainOptions,
    report: &mut MaintainReport,
) -> WriteResult<TableState> {
    // `given` is the version to go on with while `base` is a newer one of others: the one given, or the one this run
    // committed.
    let (mut base, mut given, mut plans) = (table, None, 1);
    let mut partitions = HashSet::new();
    let mut read_footers = false;
    loop {
        // Also in a table whose columns never changed, another writer may have left a file that doesn't
        // match. The merge finds it, and the group stays; the rest of it is planned with the footers.
        // They also tell the order of files if a name of a key column has moved.
        read_footers |= !base.columns()?.never_changed() || (base.contract.key_names_moved && !opts.tiered);
        let mut attempt = Attempt { files: None, partitions: partitions.clone(), report: report.clone() };
        let (merged, matched) = match attempt.run(host, &mut base, opts, read_footers).await {
            Ok(result) => result,
            Err(e) => {
                let files = match attempt.files {
                    Some(files) => Some(files),
                    // Planning failed: perhaps on a footer, of any live file, or on the list of them.
                    None => base.live_files(host).await.ok().map(<[Entry]>::to_vec),
                };
                let newest = after_lost_race(host, &base, files.as_deref(), plans, e).await?;
                given.get_or_insert(std::mem::replace(&mut base, newest));
                // The limit is for all plans together.
                report.bytes_rewritten = attempt.report.bytes_rewritten;
                plans += 1;
                continue;
            }
        };
        (*report, partitions) = (attempt.report, attempt.partitions);
        if let Some(merged) = merged {
            (base, given) = (merged, None);
        }
        if matched || read_footers {
            return Ok(given.unwrap_or(base));
        }
        if opts.max_bytes.is_some() && report.bytes_rewritten > 0 {
            // A plan always has one group, which can be larger than what is left for this run.
            report.more_to_compact = true;
            return Ok(given.unwrap_or(base));
        }
        read_footers = true;
    }
}

/// One plan of [`compact`] and what came of it, which counts once it is committed.
struct Attempt {
    /// The files to merge, once they are planned.
    files: Option<Vec<Entry>>,
    partitions: HashSet<Option<i32>>,
    report: MaintainReport,
}

impl Attempt {
    /// Plans and merges. Returns the version it committed, if any, and whether all planned files
    /// could be matched with the table's columns.
    async fn run<H: Host>(
        &mut self,
        host: &H,
        base: &mut TableState,
        opts: &MaintainOptions,
        read_footers: bool,
    ) -> WriteResult<(Option<TableState>, bool)> {
        let lost = self.report.bytes_rewritten;
        let left = opts.max_bytes.map(|max| max.saturating_sub(lost));
        let opts = MaintainOptions { max_bytes: left, ..opts.clone() };
        self.report.files_too_large.clear();
        let (plan, unmatched) = plan_compaction(host, base, &opts, read_footers).await?;
        (self.report.more_to_compact, self.report.files_unmatched) = (plan.more_to_compact, unmatched);
        let live = base.live_files(host).await?;
        let files: Vec<_> = plan.groups.iter().flat_map(|g| &g.files).map(|&i| live[i].clone()).collect();
        let bytes: u64 = files.iter().map(|e| e.file.file_size).sum();
        self.files = Some(files);
        if lost > 0 && left.is_some_and(|left| bytes > left) {
            // A plan always has one group, which can be larger than what the lost ones left of the limit.
            self.report.more_to_compact = true;
            return Ok((None, true));
        }
        // On the heap: the futures of all callers would have its size.
        let memory = opts.sort_memory(&base.contract);
        let (merged, unmatched) = Box::pin(merge_groups(host, base.clone(), plan.groups, memory, self)).await?;
        self.report.partitions_compacted = self.partitions.len();
        let matched = unmatched.is_empty();
        self.report.files_unmatched.extend(unmatched);
        Ok((merged, matched))
    }
}

/// What merges put in place of what.
#[derive(Default)]
struct Merged {
    removed: Vec<Entry>,
    added: Vec<DataFile>,
    sequence_numbers: Vec<i64>,
    /// The paths of the added files, each with its footer.
    footers: Vec<(String, Vec<u8>)>,
}

impl Merged {
    /// Puts the files `out`, each with its footer, in place of `files`. These are a run in commit order, and the new files
    /// take the run's place in that order.
    fn add(&mut self, files: &[Entry], out: Vec<(DataFile, Vec<u8>)>) {
        let sequence_number = files.iter().map(|f| f.sequence_number).max().unwrap_or_default();
        self.removed.extend_from_slice(files);
        for (file, footer) in out {
            self.footers.push((file.path.clone(), footer));
            self.sequence_numbers.push(sequence_number);
            self.added.push(file);
        }
    }
}

/// Merges the files of each group and commits the result, if there is any. A merge may hold `sort_memory` bytes of sorted
/// rows. Also returns the paths of files whose columns can't be matched with the table's: their groups stay as they are.
async fn merge_groups<H: Host>(
    host: &H,
    mut table: TableState,
    groups: Vec<MergeGroup>,
    sort_memory: usize,
    attempt: &mut Attempt,
) -> WriteResult<(Option<TableState>, Vec<String>)> {
    let files = table.live_files(host).await?.to_vec();
    let (mut merged, mut outcome, mut unmatched) = (Merged::default(), Ok(()), vec![]);
    let report = &mut attempt.report;
    for group in groups {
        let files: Vec<Entry> = group.files.iter().map(|&i| files[i].clone()).collect();
        let before = merged.removed.len();
        match rewrite(host, &table, (group.partition, &files), sort_memory, &mut merged, report).await {
            Ok(paths) => unmatched.extend(paths),
            Err(e) => {
                // At most, but the limit of a run may count too much, not too little.
                let bytes = files.iter().map(|e| e.file.file_size).sum();
                report.bytes_rewritten = report.bytes_rewritten.saturating_add(bytes);
                outcome = Err(e);
                break;
            }
        }
        if merged.removed.len() > before {
            attempt.partitions.insert(group.partition);
        }
    }
    let Merged { removed, added, sequence_numbers, footers } = merged;
    if outcome.is_ok() && removed.is_empty() {
        return Ok((None, unmatched));
    }
    report.files_written += added.len();
    let paths: Vec<String> = footers.iter().map(|(p, _)| p.clone()).collect();
    let committed = match outcome {
        Ok(()) => {
            let change = Change::Replace { removed, added, sequence_numbers };
            commit(host, table, &change, &HashMap::<String, String>::new()).await
        }
        Err(e) => Err(e),
    };
    match committed {
        Ok((mut table, _)) => {
            table.footers.extend(footers);
            let _ = table.write_head(host).await;
            Ok((Some(table), unmatched))
        }
        Err(e) => {
            // Unreferenced, unless the commit's outcome is unknown: a failed cleanup only wastes space.
            if !matches!(e, WriteError::CommitUnknown(_)) {
                let _ = host.delete(&paths).await;
            }
            Err(e)
        }
    }
}

/// The time column's field id in the table's schema.
fn time_field_id(table: &TableState) -> Option<i32> {
    let time = table.contract.time_column.as_ref()?;
    let field = table.schema.field_with_name(time).ok()?;
    field.metadata().get(crate::metadata::FIELD_ID_KEY)?.parse().ok()
}

/// Which live files to merge ([`compaction_plan`]), and, if `read_footers`, the ones that stay
/// because their columns don't match the table's; groups index [`TableState::live_files`].
async fn plan_compaction<H: Host>(
    host: &H,
    table: &mut TableState,
    opts: &MaintainOptions,
    read_footers: bool,
) -> WriteResult<(CompactionPlan, Vec<String>)> {
    table.live_files(host).await?;
    let table = &*table;
    let files = table.files.as_deref().unwrap_or_default();
    let (contract, time_id, columns) = (&table.contract, time_field_id(table), table.columns()?);
    let mut planned: Vec<PlanFile<'_>> = files
        .iter()
        .map(|e| PlanFile { sorted: opts.takes_for_sorted(contract, e.file.sort_order_id), ..plan_file(e, time_id) })
        .collect();
    let now_micros = host.now_ms().saturating_mul(1000);
    let mut footers = Footers::default();
    let unlimited = MaintainOptions { max_bytes: None, ..opts.clone() };
    loop {
        let plan = compaction_plan(contract, &planned, opts, now_micros);
        let all = || compaction_plan(contract, &planned, &unlimited, now_micros);
        let new = if read_footers { footers.to_read(&plan, all) } else { vec![] };
        let mut changed = false;
        for part in new.chunks(FOOTERS_AT_ONCE) {
            let read = part.iter().map(|&i| async move { input_footer(host, table, &files[i]).await });
            for (&i, footer) in part.iter().zip(futures_util::future::try_join_all(read).await?) {
                let found = columns.for_rewrite(&footer)?;
                let footer = found.as_ref().map(|(metadata, _)| metadata.metadata().as_ref());
                let file = planned[i].with_footer(contract, opts, files[i].file.sort_order_id, footer);
                changed |= file != planned[i];
                planned[i] = file;
            }
        }
        if !changed {
            let unmatched = planned.iter().filter(|f| !f.matches).map(|f| f.path.to_string()).collect();
            return Ok((plan, unmatched));
        }
    }
}

/// The footer of a live file: from this process if it wrote the file.
async fn input_footer<H: Host>(host: &H, table: &TableState, e: &Entry) -> WriteResult<Arc<ParquetMetaData>> {
    match table.footers.get(&e.file.path) {
        Some(bytes) => Ok(Arc::new(footer::decode(&Bytes::copy_from_slice(bytes), PageIndexPolicy::Skip)?)),
        None => read_footer(host, &e.file.path, e.file.file_size).await,
    }
}

/// A live file as planning sees it, before anything looked at its columns and its order; `time_id` is the time column's
/// field id.
fn plan_file(e: &Entry, time_id: Option<i32>) -> PlanFile<'_> {
    // Every timestamp bound is a long in Iceberg's encoding, whatever its unit.
    let time = |bound: Option<&Vec<u8>>| match bounds::decode(&crate::IcebergType::Timestamptz, bound?) {
        Some(Bound::Int(t)) => Some(t),
        _ => None,
    };
    PlanFile {
        path: &e.file.path,
        partition: time_partition(&e.file),
        size: e.file.file_size,
        sequence_number: e.sequence_number,
        sorted: true,
        oldest_time: time_id.and_then(|id| time(e.file.lower_bounds.get(&id))),
        newest_time: time_id.and_then(|id| time(e.file.upper_bounds.get(&id))),
        matches: true,
    }
}

/// Merges the files of a partition (oldest commit first) into sorted, deduplicated new files, in as many [`Pieces`] as
/// `sort_memory` takes. Returns the paths of files whose columns can't be matched with the table's: with one of them,
/// all stay as they are.
async fn rewrite<H: Host>(
    host: &H,
    table: &TableState,
    (partition, files): (Option<i32>, &[Entry]),
    sort_memory: usize,
    merged: &mut Merged,
    report: &mut MaintainReport,
) -> WriteResult<Vec<String>> {
    let c = &table.contract;
    let order = c.write_order();
    let (mut inputs, mut unmatched) = (Vec::with_capacity(files.len()), vec![]);
    let columns = table.columns()?;
    for e in files {
        let footer = input_footer(host, table, e).await?;
        match columns.for_rewrite(&footer)? {
            Some((metadata, columns)) => {
                inputs.push(Input::new(e.file.path.clone(), e.file.file_size, metadata, columns));
            }
            None => unmatched.push(e.file.path.clone()),
        }
    }
    if !unmatched.is_empty() {
        return Ok(unmatched);
    }
    let mut pieces = Vec::with_capacity(files.len());
    for (e, input) in files.iter().zip(&inputs) {
        let known_sorted = c.in_key_order(e.file.sort_order_id, input.footer());
        let to_sort = !order.is_empty() && !known_sorted && !input.is_in_order(host, table, &order).await?;
        let (sequence_number, size) = (e.sequence_number, e.file.file_size);
        pieces.push(PieceFile { sequence_number, size, to_sort, known_sorted });
    }
    let mut pieces = Pieces::new(c, pieces, sort_memory);
    loop {
        match pieces.next_step() {
            PieceStep::Sort { file, room } => {
                inputs[..pieces.done()].iter_mut().for_each(|input| input.sorted = None);
                let rows = inputs[file].sort(host, table, &order, room).await?;
                pieces.sorted(rows.as_ref().map(|rows| rows.held));
                inputs[file].sorted = rows;
            }
            PieceStep::Merge(piece) => {
                let out = PartitionFiles::new(host, table, partition)?;
                merged.add(&files[piece.clone()], merge(host, table, &mut inputs[piece], out, report).await?);
            }
            PieceStep::Done => break,
        }
    }
    report.files_too_large.extend(pieces.too_large().iter().map(|&i| files[i].file.path.clone()));
    report.more_to_compact |= pieces.more_to_compact();
    Ok(vec![])
}

/// Merges the rows of `inputs` (oldest commit first) and writes them to `out`. Returns the new files, each with its
/// footer.
async fn merge<H: Host>(
    host: &H,
    table: &TableState,
    inputs: &mut [Input],
    mut out: PartitionFiles<'_, H>,
    report: &mut MaintainReport,
) -> WriteResult<Vec<(DataFile, Vec<u8>)>> {
    let c = &table.contract;
    let order = c.write_order();
    let unique = if c.dedup { c.sort_columns().len() } else { 0 };
    let keys: Vec<&str> = order.iter().map(String::as_str).collect();
    let options = MergeOptions { inputs: inputs.len(), unique, batch_rows: MERGED_BATCH_ROWS };
    let mut merge = Merge::new(table.schema.clone(), &keys, options)?;
    let merged = async {
        loop {
            match merge.step()? {
                Step::Need(i) => {
                    let batch = inputs[i].next(host, &table.schema).await?;
                    merge.push(i, batch)?;
                }
                Step::Output(batch) => out.write(&batch).await?,
                Step::Done => return Ok(()),
            }
        }
    }
    .await;
    if let Err(e) = merged {
        out.abort().await;
        return Err(e);
    }
    let (rows_in, rows_out, _) = merge.stats();
    report.merged(inputs.len(), inputs.iter().map(|input| input.size).sum(), rows_in, rows_out);
    out.finish().await
}

/// One input of a compaction, read a window of rows at a time: with an offset index (Timelake
/// writes one), only the pages covering the window, one request per column; without, a row group.
struct Input {
    path: String,
    size: u64,
    metadata: ArrowReaderMetadata,
    /// The columns to read: those the table has.
    columns: ProjectionMask,
    /// All rows of the file, if they had to be sorted.
    sorted: Option<SortedRows>,
    /// The row group being read, and its next row.
    group: usize,
    row: usize,
    /// Dictionary pages of the current row group, fetched once for all its windows.
    dictionaries: Vec<(u64, Bytes)>,
    batches: Batches,
}

impl Input {
    fn new(path: String, size: u64, metadata: ArrowReaderMetadata, columns: ProjectionMask) -> Self {
        let batches: Batches = Box::new(std::iter::empty());
        Self { path, size, metadata, columns, sorted: None, group: 0, row: 0, dictionaries: vec![], batches }
    }

    fn footer(&self) -> &ParquetMetaData {
        self.metadata.metadata()
    }

    /// The next batch in the order of the key, aligned to the table's `schema`; `None` at the end.
    async fn next<H: Host>(&mut self, host: &H, schema: &SchemaRef) -> WriteResult<Option<RecordBatch>> {
        match &mut self.sorted {
            Some(rows) => rows.next().transpose(),
            None => self.next_in_file(host, schema).await,
        }
    }

    /// The rows from the start, with these columns.
    fn again(&self, columns: ProjectionMask) -> Self {
        Self::new(self.path.clone(), self.size, self.metadata.clone(), columns)
    }

    /// Reads all rows and sorts them by the columns `order`. `None` if they take more than `room` bytes.
    async fn sort<H: Host>(
        &self,
        host: &H,
        table: &TableState,
        order: &[String],
        room: usize,
    ) -> WriteResult<Option<SortedRows>> {
        let mut rows = self.again(self.columns.clone());
        let mut sorter = RunSorter::new(table.schema.clone(), order.to_vec(), RUN_BYTES, room);
        while let Some(batch) = rows.next_in_file(host, &table.schema).await? {
            if let Some(run) = sorter.push(batch)
                && !sorter.add(run.sort()?)
            {
                return Ok(None);
            }
        }
        sorter.finish()
    }

    /// Whether the rows are in the order of the key: reads its columns.
    async fn is_in_order<H: Host>(&self, host: &H, table: &TableState, order: &[String]) -> WriteResult<bool> {
        let indices = order.iter().map(|name| table.schema.index_of(name)).collect::<Result<Vec<_>, _>>()?;
        let schema = Arc::new(table.schema.project(&indices)?);
        let mut keys = self.again(key_columns(&self.metadata, order));
        let mut check = OrderCheck::new(&schema)?;
        while let Some(batch) = keys.next_in_file(host, &schema).await? {
            if !check.goes_on(batch.columns())? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The next batch as the file has it, aligned to `schema`; `None` at the end.
    async fn next_in_file<H: Host>(&mut self, host: &H, schema: &SchemaRef) -> WriteResult<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.batches.next() {
                return Ok(Some(align_batch(&batch?, schema)?));
            }
            let groups = self.footer().num_row_groups();
            if self.group >= groups {
                return Ok(None);
            }
            let rows = usize::try_from(self.footer().row_group(self.group).num_rows()).unwrap_or(0);
            if self.row >= rows {
                (self.group, self.row) = (self.group + 1, 0);
                self.dictionaries.clear();
                continue;
            }
            if self.footer().offset_index().is_none() {
                self.batches = self.read_row_group(host).await?;
                self.row = rows;
                continue;
            }
            let end = (self.row + self.window_rows()).min(rows);
            self.batches = self.read_window(host, self.row, end).await?;
            self.row = end;
        }
    }

    /// Rows per window: about `WINDOW_BYTES` of the row group's compressed data.
    fn window_rows(&self) -> usize {
        let g = self.footer().row_group(self.group);
        let (rows, bytes) = (g.num_rows().unsigned_abs(), g.compressed_size().unsigned_abs().max(1));
        usize::try_from(rows.saturating_mul(WINDOW_BYTES) / bytes).unwrap_or(usize::MAX).max(READ_BATCH_ROWS)
    }

    /// Rows `start..end` of the current row group, from the pages that cover them.
    async fn read_window<H: Host>(&mut self, host: &H, start: usize, end: usize) -> WriteResult<Batches> {
        let group = self.footer().row_group(self.group);
        let rows = group.num_rows().unsigned_abs();
        let Some(index) = self.footer().offset_index().and_then(|i| i.get(self.group)) else {
            return Err(crate::error::WriteError::Corrupt("offset index without the row group".into()));
        };
        let (mut ranges, mut dictionaries) = (vec![], vec![]);
        for (_, (column, offsets)) in
            group.columns().iter().zip(index).enumerate().filter(|(i, _)| self.columns.leaf_included(*i))
        {
            let pages = offsets.page_locations();
            let covering: Vec<_> = pages
                .iter()
                .enumerate()
                .filter(|(i, p)| {
                    let next = pages.get(i + 1).map_or(rows, |n| n.first_row_index.unsigned_abs());
                    p.first_row_index.unsigned_abs() < end as u64 && next > start as u64
                })
                .map(|(_, p)| p)
                .collect();
            if let (Some(first), Some(last)) = (covering.first(), covering.last()) {
                let from = first.offset.unsigned_abs();
                ranges.push((
                    from,
                    last.offset.unsigned_abs() + u64::from(last.compressed_page_size.unsigned_abs()) - from,
                ));
            }
            let chunk_start = column.byte_range().0;
            if self.dictionaries.is_empty()
                && let Some(first) = pages.first()
                && first.offset.unsigned_abs() > chunk_start
            {
                dictionaries.push((chunk_start, first.offset.unsigned_abs() - chunk_start));
            }
        }
        let path = self.path.as_str();
        let fetch = |(from, len): (u64, u64)| async move {
            Ok::<_, crate::error::WriteError>((from, Bytes::from(host.get_range(path, from, len).await?)))
        };
        let (pages, new_dictionaries) = futures_util::future::join(
            futures_util::future::try_join_all(ranges.into_iter().map(fetch)),
            futures_util::future::try_join_all(dictionaries.into_iter().map(fetch)),
        )
        .await;
        self.dictionaries.extend(new_dictionaries?);
        let mut parts = pages?;
        parts.extend(self.dictionaries.iter().cloned());
        let reader = Sparse { parts, file_len: self.size };
        let selection = RowSelection::from(vec![RowSelector::skip(start), RowSelector::select(end - start)]);
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, self.metadata.clone())
            .with_projection(self.columns.clone())
            .with_row_groups(vec![self.group])
            .with_row_selection(selection)
            .with_batch_size(READ_BATCH_ROWS)
            .build()?;
        Ok(Box::new(reader))
    }

    /// The batches of the current row group, read with one ranged request.
    async fn read_row_group<H: Host>(&self, host: &H) -> WriteResult<Batches> {
        let columns = self.footer().row_group(self.group).columns().iter().enumerate();
        let ranges = columns.filter(|(i, _)| self.columns.leaf_included(*i)).map(|(_, column)| column.byte_range());
        let (start, end) = ranges.fold((u64::MAX, 0), |(s, e), (off, len)| (s.min(off), e.max(off + len)));
        if start >= end {
            return Ok(Box::new(std::iter::empty()));
        }
        let bytes = Bytes::from(host.get_range(&self.path, start, end - start).await?);
        let reader = Sparse { parts: vec![(start, bytes)], file_len: self.size };
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, self.metadata.clone())
            .with_projection(self.columns.clone())
            .with_row_groups(vec![self.group])
            .with_batch_size(READ_BATCH_ROWS)
            .build()?;
        // Decoded a batch at a time as the merge asks.
        Ok(Box::new(reader))
    }
}

/// Byte ranges of a file that were fetched, as a Parquet chunk reader: reads must fall in one.
struct Sparse {
    parts: Vec<(u64, Bytes)>,
    file_len: u64,
}

impl Length for Sparse {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for Sparse {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> Result<Self::T, ParquetError> {
        let (offset, bytes) = self.part(start, 0)?;
        let from = usize::try_from(start - offset).unwrap_or(0);
        Ok(bytes::Buf::reader(bytes.slice(from..)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes, ParquetError> {
        let (offset, bytes) = self.part(start, length)?;
        let from = usize::try_from(start - offset).unwrap_or(0);
        Ok(bytes.slice(from..from + length))
    }
}

impl Sparse {
    fn part(&self, start: u64, length: usize) -> Result<(u64, &Bytes), ParquetError> {
        self.parts
            .iter()
            .find(|(offset, bytes)| *offset <= start && start + length as u64 <= *offset + bytes.len() as u64)
            .map(|(offset, bytes)| (*offset, bytes))
            .ok_or_else(|| ParquetError::General(format!("bytes {start}+{length} were not fetched")))
    }
}

/// Batches decoded on demand.
type Batches = Box<dyn Iterator<Item = Result<RecordBatch, arrow_schema::ArrowError>>>;

/// Reads the footer of the file at `path` of `size` bytes (one request for typical files).
async fn read_footer<H: Host>(host: &H, path: &str, size: u64) -> WriteResult<Arc<ParquetMetaData>> {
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

/// Expires old snapshots and deletes the files only they referenced. What it deletes, now or in a
/// later run, is on a list before the version without the snapshots is published ([`RunLists`]).
async fn expire<H: Host>(host: &H, table: TableState, report: &mut MaintainReport) -> WriteResult<TableState> {
    let mut table = table;
    let lists = RunLists::new(&table.location, &table.id().table_uuid);
    let mut run = ExpiryRun { lists, manifests: Manifests::default() };
    // Built again on the newer version when another writer publishes first, as a commit is.
    for attempt in 1..=MAX_ATTEMPTS {
        if attempt > 1 {
            host.sleep_ms(backoff_millis(attempt, host.random_u64())).await;
            table = reload(host, &table).await?;
        }
        match publish_expiry(host, &table, &mut run).await? {
            Expiry::Nothing => {
                clean_up(host, &table, false, run, report).await?;
                return Ok(table);
            }
            Expiry::Lost => {}
            Expiry::Published { table, snapshots, outside } => {
                report.snapshots_expired += snapshots;
                report.objects_waiting += run.lists.waiting();
                report.objects_outside += outside;
                let _ = host.put(&hint_uri(&table.location), table.version.to_string().into_bytes()).await;
                let _ = table.write_head(host).await;
                clean_up(host, &table, true, run, report).await?;
                return Ok(*table);
            }
        }
    }
    Err(WriteError::Conflict(format!("{}: gave up after {MAX_ATTEMPTS} attempts", table.location)))
}

/// What an expiry run keeps over its attempts to publish.
struct ExpiryRun {
    lists: RunLists,
    manifests: Manifests,
}

/// What one attempt at expiry did.
enum Expiry {
    /// No snapshot is due.
    Nothing,
    /// Another writer published this version first.
    Lost,
    /// The new version, how many snapshots it expired, and how many of their files aren't in the
    /// table's store.
    Published { table: Box<TableState>, snapshots: usize, outside: usize },
}

/// Publishes `table` without the snapshots due to expire ([`expired_snapshots`]), after writing
/// down the files only those use.
async fn publish_expiry<H: Host>(host: &H, table: &TableState, run: &mut ExpiryRun) -> WriteResult<Expiry> {
    let snapshots = table.metadata.snapshot_list();
    let times: Vec<SnapshotTime> =
        snapshots.iter().map(|s| SnapshotTime { id: s.id, timestamp_ms: s.timestamp_ms }).collect();
    let (current, referenced) = (table.metadata.current_snapshot_id(), table.metadata.referenced_snapshots());
    let now_ms = host.now_ms();
    let ids = run.lists.snapshots(expired_snapshots(&table.contract, &times, current, &referenced, now_ms));
    if ids.is_empty() {
        return Ok(Expiry::Nothing);
    }
    // Of an outdated version, the snapshots due and what they use are not the table's any more.
    if !still_there(host, &table.id(), &metadata_uri(&table.location, table.version)).await {
        return Ok(Expiry::Lost);
    }
    let split = split_expired(&table.contract, &ids, &replaced_at(table.metadata.snapshot_log()), now_ms);
    let (expired, remaining): (Vec<_>, Vec<_>) = snapshots.into_iter().partition(|s| ids.contains(&s.id));
    // What the kept snapshots use, read in full before anything changes: a file left out would be
    // deleted.
    let kept = run.manifests.reachable(host, &remaining, Missing::Error).await?;
    let (due, waiting): (Vec<_>, Vec<_>) = expired.into_iter().partition(|s| split.due.contains(&s.id));
    let mut outside = 0;
    let mut ours = |files: HashSet<String>| -> HashSet<String> {
        let (ours, others): (HashSet<_>, HashSet<_>) = files.into_iter().partition(|f| in_store(&table.location, f));
        outside += others.len();
        ours
    };
    let waiting = &run.manifests.reachable(host, &waiting, Missing::Skip).await? - &kept;
    let due = &(&run.manifests.reachable(host, &due, Missing::Skip).await? - &kept) - &waiting;
    let (due, waiting) = (ours(due), ours(waiting));
    // Reading all that can take a while, and lists are due some time after they are written.
    let (written_ms, unique) = (host.now_ms(), || uuid_v4(host));
    for (uri, bytes) in run.lists.add([due, waiting], split.delete_after_ms, written_ms, unique)? {
        host.put(&uri, bytes).await?;
    }
    let previous = metadata_uri(&table.location, table.version);
    let mut metadata = table.metadata.without_snapshots(&ids, &previous, host.now_ms())?;
    // The snapshots to expire may be all that shows a rollback.
    let rolled_back = table.metadata.rolled_back(&table.contract.rolled_back);
    if rolled_back != table.contract.rolled_back {
        metadata = metadata.with_property(property::ROLLED_BACK, &rolled_back.to_string())?;
    }
    // Loaded first: metadata this Timelake can't load is never committed.
    let next = TableState::from_metadata(&table.location, table.version + 1, metadata)?;
    if !publish(host, table, &next).await? {
        return Ok(Expiry::Lost);
    }
    // Expiry keeps the current snapshot: its files, index and footers stay.
    let (files, last_values, footers) = (table.files.clone(), table.last_values.clone(), table.footers.clone());
    let table = Box::new(TableState { files, last_values, footers, ..next });
    Ok(Expiry::Published { table, snapshots: ids.len(), outside })
}

/// Deletes what no snapshot uses any more: the files this run took out of use, those on the lists
/// of other runs that are due, and, if this run `published` `table`, old metadata files. What the
/// newest version uses stays ([`in_use`]). If this run published nothing, only its lists go
/// ([`RunLists::superseded`]). Something that can't be deleted doesn't keep the rest from going, up
/// to [`MAX_FAILED_LISTS`]; the first error is returned at the end.
async fn clean_up<H: Host>(
    host: &H,
    table: &TableState,
    published: bool,
    run: ExpiryRun,
    report: &mut MaintainReport,
) -> WriteResult<()> {
    let mut failed = FirstError::default();
    let lists = failed.note(waiting_lists(host, table).await);
    let ExpiryRun { lists: mut run, mut manifests } = run;
    if !published {
        failed.note(host.delete(&std::mem::take(&mut run).superseded()).await.map_err(WriteError::from));
        if lists.is_empty() {
            return failed.into_result();
        }
    }
    // An error leaves everything: nothing is deleted unchecked, and a later run finds the lists.
    let (mut in_use, versions) = in_use(host, table, published, &mut manifests).await?;
    let (due, done) = run.published(&mut in_use);
    let listed = Listed { host, table, in_use };
    failed.note(listed.delete(due, &done, report).await);
    let mut failures = 0;
    for uri in lists {
        let result = listed.delete_waiting(uri, report).await;
        failures += usize::from(result.is_err());
        failed.note(result);
        if failures == MAX_FAILED_LISTS {
            break;
        }
    }
    if published {
        report.objects_deleted += prune_metadata_files(host, table, &versions, &mut failed).await;
    }
    failed.into_result()
}

/// Deletes files of `table` that are on lists.
struct Listed<'a, H> {
    host: &'a H,
    table: &'a TableState,
    in_use: InUse,
}

impl<H: Host> Listed<'_, H> {
    /// Deletes those of `files` that aren't in use, then the `lists` that have them. A run cut
    /// short before that leaves the lists for the next one.
    async fn delete(&self, files: Vec<String>, lists: &[String], report: &mut MaintainReport) -> WriteResult<()> {
        let checked = self.in_use.check(files, |uri| in_store(&self.table.location, uri));
        report.objects_kept += checked.kept;
        report.objects_outside += checked.outside;
        self.delete_each(&checked.unused, report).await?;
        if checked.done {
            self.host.delete(lists).await?;
        }
        Ok(())
    }

    /// Deletes `files`. The store may stop at the first that fails, so the files of a request that fails are sent again
    /// in halves: one that can't be deleted keeps none of the others, and costs about two requests for each time that
    /// the list can be halved. A run gives up after [`MAX_FAILED_LISTS`] such files.
    async fn delete_each(&self, files: &[String], report: &mut MaintainReport) -> WriteResult<()> {
        let (mut waiting, mut failures, mut failed) = (vec![files], 0, FirstError::default());
        while failures < MAX_FAILED_LISTS
            && let Some(files) = waiting.pop()
        {
            match self.host.delete(files).await {
                Ok(()) => report.objects_deleted += files.len(),
                Err(_) if files.len() > 1 => {
                    let (first, second) = files.split_at(files.len() / 2);
                    waiting.extend([second, first]);
                }
                Err(e) => {
                    failures += 1;
                    failed.note::<()>(Err(e));
                }
            }
        }
        Ok(failed.into_result()?)
    }

    /// Works through the list at `uri`, which another run left. A writer with an outdated version
    /// can have listed files that are in use. A list of another table stays.
    async fn delete_waiting(&self, uri: String, report: &mut MaintainReport) -> WriteResult<()> {
        // Another run took it, or it is there no more.
        let Some(bytes) = self.host.get(&uri).await? else { return Ok(()) };
        let list = ExpiredFiles::from_json(&uri, &bytes)?;
        if list.table_uuid != self.table.id().table_uuid {
            // This run can't tell what of it is in use.
            return Ok(());
        }
        self.delete(list.files, &[uri], report).await
    }
}

/// Deletes the metadata files that [`Pruning`] says, of the versions `listed`, from `table`, which
/// this run committed. Each request goes out right after a look at the version committed: a drop deletes
/// that too, and one by Timelake 0.7.0 leaves the names to the next table. What stays leads up to the
/// newest version: a file that can't be read or deleted keeps those above it. The error is noted in `failed`.
/// Returns how many were deleted.
async fn prune_metadata_files<H: Host>(
    host: &H,
    table: &TableState,
    listed: &BTreeSet<u64>,
    failed: &mut FirstError<WriteError>,
) -> usize {
    let (id, uri) = (table.id(), |version| metadata_uri(&table.location, version));
    let mut pruning = Pruning::new(listed, table.version, table.metadata.metadata_log_len());
    let (id, read) = (&id, async |version| host.get(&uri(version)).await);
    let mut files = stream::iter(pruning.to_read().map(read)).buffered(METADATA_READS);
    while let Some(file) = files.next().await {
        let more = match file {
            Ok(file) => pruning.read(file.map(|file| Owner::of(&id.table_uuid, &file))),
            Err(e) => {
                failed.note::<()>(Err(e.into()));
                pruning.failed()
            }
        };
        if !more {
            break;
        }
    }
    let pruned: Vec<String> = pruning.finish().into_iter().map(uri).collect();
    let mut deleted = 0;
    for files in pruned.chunks(PRUNED_AT_ONCE) {
        let done = match host.get(&uri(table.version)).await {
            Ok(file) if file.as_ref().is_none_or(|file| id.is(file) != Some(true)) => break,
            Ok(_) => host.delete(files).await,
            Err(e) => Err(e),
        };
        if let Err(e) = done {
            failed.note::<()>(Err(e.into()));
            break;
        }
        deleted += files.len();
    }
    deleted
}

/// The newest version of the table `table` is a version of, and every version listed. An error if
/// the table was dropped or replaced, or if it can't be told.
async fn newest<H: Host>(host: &H, table: TableState) -> WriteResult<(TableState, BTreeSet<u64>)> {
    let (newest, listed) = find(host, &table).await?;
    if newest == table.id() {
        return Ok((table, listed));
    }
    let loaded = TableState::load_version(host, &table.location, newest.version).await?;
    if loaded.id() != newest {
        return Err(WriteError::Conflict(format!("{}: another table took its place just now", table.location)));
    }
    Ok((loaded, listed))
}

/// Every object the snapshots of `table` and of the newest version use, and the versions listed.
/// Asked right before deleting: `table` may have been outdated when this run committed
/// it (`published`). An error if it can't be told: then nothing may be deleted.
///
/// A file that isn't in the answer doesn't come into use between this and its deletion:
/// - A commit's snapshot has files of the version it is built on, which are in the answer, and
///   files written for that commit, which no list names: they weren't in a snapshot yet. Nor does
///   one name those of a commit repeated because it first landed beside the table (#256): nothing
///   is published on top of that. (By 0.7.0 and older it is, and their expiry can delete them.)
/// - A rollback, a branch or a tag takes a snapshot the metadata has, and the answer covers every
///   one of those, not only the current. An expired snapshot isn't among them. A writer that still
///   has it finds the next version taken, and builds its change again on one without it.
async fn in_use<H: Host>(
    host: &H,
    table: &TableState,
    published: bool,
    manifests: &mut Manifests,
) -> WriteResult<(InUse, BTreeSet<u64>)> {
    let (mut last, mut error) = (0, None);
    for _ in 0..MAX_ATTEMPTS {
        let (newest, listed) = newest(host, table.clone()).await?;
        match manifests.reachable(host, &newest.metadata.snapshot_list(), Missing::Error).await {
            Ok(used) => {
                let mut in_use = InUse { newest: used, ..InUse::default() };
                if published && newest.version != table.version {
                    let own = table.metadata.snapshot_list();
                    in_use.committed = manifests.reachable(host, &own, Missing::Skip).await?;
                }
                return Ok((in_use, listed));
            }
            // Another run expired those snapshots meanwhile: a newer version doesn't have them.
            Err(e @ WriteError::NotFound(_)) if newest.version > last => (last, error) = (newest.version, Some(e)),
            Err(e) => return Err(e),
        }
    }
    let gave_up = || WriteError::Conflict(format!("{}: gave up after {MAX_ATTEMPTS} attempts", table.location));
    Err(error.unwrap_or_else(gave_up))
}

/// The lists of files earlier expiries left for running queries ([`ExpiredFiles`]) whose time has
/// come. Asked for before [`in_use`], so the answer is newer than every list.
async fn waiting_lists<H: Host>(host: &H, table: &TableState) -> WriteResult<Vec<String>> {
    let listed = host.list(&expired_files_prefix(&table.location)).await?.into_iter().map(|o| o.uri);
    Ok(due_lists(listed, host.now_ms(), host.random_u64()))
}

/// The manifest lists and manifests an expiry run has read. They never change, so each is read
/// once: an attempt after a lost race is quick, and the check before deleting reads only those of
/// snapshots committed since.
#[derive(Default)]
struct Manifests {
    /// The manifests of a manifest list.
    lists: HashMap<String, Vec<ManifestFile>>,
    /// The data files of a manifest.
    files: HashMap<String, Vec<String>>,
}

impl Manifests {
    /// Every object (manifest lists, manifests, data files, last-value indexes) `snapshots` use. A
    /// manifest list or manifest that isn't there is skipped or an error, as `missing` says.
    async fn reachable<H: Host>(
        &mut self,
        host: &H,
        snapshots: &[SnapshotRef],
        missing: Missing,
    ) -> WriteResult<HashSet<String>> {
        let absent =
            |snapshot: i64, uri: &str| missing.check(snapshot, uri).map_err(|e| WriteError::NotFound(e.to_string()));
        let mut out = HashSet::new();
        for s in snapshots {
            out.insert(s.manifest_list.clone());
            out.extend(s.last_value_index.clone());
            if !self.lists.contains_key(&s.manifest_list) {
                let Some(bytes) = host.get(&s.manifest_list).await? else {
                    absent(s.id, &s.manifest_list)?;
                    continue;
                };
                self.lists.insert(s.manifest_list.clone(), read_manifest_list(&bytes)?);
            }
            for m in &self.lists[&s.manifest_list] {
                if !out.insert(m.path.clone()) {
                    continue;
                }
                if !self.files.contains_key(&m.path) {
                    let Some(bytes) = host.get(&m.path).await? else {
                        absent(s.id, &m.path)?;
                        continue;
                    };
                    self.files.insert(m.path.clone(), live_files(m, &bytes)?);
                }
                out.extend(self.files[&m.path].iter().cloned());
            }
        }
        Ok(out)
    }
}

/// The data files manifest `m` has. Entries marked deleted only record a removal.
fn live_files(m: &ManifestFile, bytes: &[u8]) -> WriteResult<Vec<String>> {
    let entries = read_manifest(m, bytes)?.into_iter();
    Ok(entries.filter(|e| e.status != crate::iceberg::Status::Deleted).map(|e| e.file.path.clone()).collect())
}
