//! Maintenance for the shared write path (the WASM writer): retention, compaction by streaming
//! merge (spec 19), and snapshot expiry with file cleanup, planned as the engine's `maintain`
//! plans them ([`plan`]). Compaction reads each input a window of pages at a time through ranged
//! reads, so memory is a window per input and the row group being written; a cap on the bytes one
//! run rewrites keeps a run within a request's CPU time. Rollups are left to the engine.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};

use crate::append::PartitionFiles;
use crate::batch_ids::{Committed, IdFiles, Leaving, Limits, Lost, NextRecord, Sources};
use crate::bounds::{self, Bound};
use crate::changed_rows::{ChangedRows, OldRows, changed_times};
use crate::commit::{
    Attempts, Change, MAX_ATTEMPTS, OUTDATED_RETENTION, Published, commit, find, publish, reload, still_there,
};
use crate::error::{WriteError, WriteResult};
use crate::footer;
use crate::iceberg::{
    DataFile, Entry, ManifestFile, Status, is_deletes, read_manifest, read_manifest_list, time_partition,
};
use crate::layout::{batch_ids_prefix, expired_files_prefix, in_store, metadata_uri, table_location};
use crate::merge::{Merge, MergeOptions, Step};
use crate::metadata::{Snapshot, SnapshotRef, TimelakeMetadata};
use crate::name::TableName;
use crate::rows::{align_batch, stable_sort};
use crate::store::{Host, uuid_v4};
use crate::table::{TableState, commits, live};
use crate::times::after;
use crate::{Chunk, property, summary};

mod expired;
mod plan;
mod times;
mod turn;

pub use expired::*;
pub use plan::*;
pub use turn::*;

/// Rows per batch read from an input, and per batch the merge hands the writer: the WebAssembly
/// writer's, small because a merge holds a batch per input (measured: 1,024 and 8,192 rows peak at
/// 77 MiB merging 24 files of 50,000 TSBS rows, against 97 MiB with the engine's 4,096 and 65,536,
/// for 15% more time).
const READ_BATCH_ROWS: usize = 1024;
const MERGED_BATCH_ROWS: usize = 8 * 1024;
/// Compressed bytes of an input read per window (the pages covering a window's rows).
const WINDOW_BYTES: u64 = 128 << 10;
/// How many manifest lists or manifests expiry reads at once. Of a table with 10,000 files, a manifest can have 3 MiB.
const MANIFESTS_AT_ONCE: usize = 8;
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
    let (table, times_put_in_order) = Box::pin(times::put_in_order(host, table)).await?;
    let lost = if opts.expire { replace_lost_ids(host, &table).await? } else { 0 };
    let (table, mut report) = Box::pin(maintain_this(host, table, opts)).await?;
    (report.batch_id_files_lost, report.times_put_in_order) = (lost, times_put_in_order);
    report.duration = since(host, started);
    Ok((table, report))
}

/// Like [`maintain`], after an append: without a look at files that nothing but another program deletes, or at the
/// table's times, which the append has put in order.
pub(crate) async fn maintain_this<H: Host>(
    host: &H,
    table: TableState,
    opts: &MaintainOptions,
) -> WriteResult<(TableState, MaintainReport)> {
    let started = host.now_ms();
    let mut report = MaintainReport::default();
    let mut table = table;
    // Boxed, or the future of every caller has the size of the largest.
    if opts.retention {
        table = Box::pin(retention(host, table, opts, &mut report)).await?;
    }
    if opts.compact {
        table = Box::pin(compact(host, table, opts, &mut report)).await?;
    }
    if opts.expire {
        table = Box::pin(expire(host, table, &mut report)).await?;
    }
    report.duration = since(host, started);
    Ok((table, report))
}

fn since<H: Host>(host: &H, started_ms: i64) -> Duration {
    Duration::from_millis(u64::try_from(host.now_ms().saturating_sub(started_ms)).unwrap_or(0))
}

/// Drops whole time partitions entirely older than the retention period.
async fn retention<H: Host>(
    host: &H,
    mut table: TableState,
    opts: &MaintainOptions,
    report: &mut MaintainReport,
) -> WriteResult<TableState> {
    let looked = past_retention(host, &mut table).await;
    if let Ok((_, removed)) = &looked {
        let time_id = time_field_id(&table);
        let expired: Vec<_> = removed.iter().map(|e| plan_file(e, time_id)).collect();
        let own = opts.turns.as_ref().is_none_or(|turns| turns.retention(&table.contract, &expired));
        if removed.is_empty() || !own {
            return Ok(table);
        }
    }
    // By the newest version's retention: `table` may be from before a longer one was set.
    let (mut newest, mut plans) = (reload(host, &table).await?, 1);
    let mut attempts = Attempts::new(host, &newest);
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
        let rows_dropped = removed.iter().map(|e| e.file.record_count).sum::<u64>();
        let change = Change::Delete { removed, lvi_cutoff: Some(kept_from), dropped_before };
        match commit(host, newest.clone(), &change, &HashMap::<String, String>::new()).await {
            Ok((mut table, _)) => {
                table.write_pointers(host).await;
                report.partitions_dropped += partitions;
                report.files_dropped += files_dropped;
                report.rows_dropped = report.rows_dropped.saturating_add(rows_dropped);
                report.rollup_rows_skipped += rows_rollups_lack(host, &table, change.removed()).await;
                return Ok(table);
            }
            // Others committed first, with rows that are as old. That is an attempt like any other, which the time
            // limits and not the number of plans, or writers that send old rows all the time could end every run.
            Err(WriteError::Conflict(why)) if why == OUTDATED_RETENTION => {
                newest = attempts.lost(host, &newest).await?;
            }
            Err(e) => {
                newest = after_lost_race(host, &newest, Some(change.removed()), plans, e).await?;
                plans += 1;
            }
        }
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
        let merge = Box::pin(merge_groups(host, base.clone(), plan.groups, &mut self.partitions, &mut self.report));
        let (merged, unmatched) = merge.await?;
        self.report.partitions_compacted = self.partitions.len();
        let matched = unmatched.is_empty();
        self.report.files_unmatched.extend(unmatched);
        Ok((merged, matched))
    }
}

/// Merges the files of each group and commits the result, if there is any. Also returns the paths of files whose
/// columns can't be matched with the table's: their groups stay as they are.
async fn merge_groups<H: Host>(
    host: &H,
    mut table: TableState,
    groups: Vec<MergeGroup>,
    partitions: &mut HashSet<Option<i32>>,
    report: &mut MaintainReport,
) -> WriteResult<(Option<TableState>, Vec<String>)> {
    let files = table.live_files(host).await?.to_vec();
    let (mut removed, mut added, mut sequence_numbers, mut written) = (vec![], vec![], vec![], vec![]);
    let (mut outcome, mut unmatched) = (Ok(()), vec![]);
    for group in groups {
        let files: Vec<Entry> = group.files.iter().map(|&i| files[i].clone()).collect();
        // The files are a run in commit order; the new files take the run's place in that order.
        let sequence_number = files.iter().map(|f| f.sequence_number).max().unwrap_or_default();
        match rewrite(host, &table, group.partition, &files, report).await {
            Ok(Rewrite::Unmatched(paths)) => unmatched.extend(paths),
            Ok(Rewrite::Done(out)) => {
                partitions.insert(group.partition);
                for (file, footer) in out {
                    written.push((file.path.clone(), footer));
                    sequence_numbers.push(sequence_number);
                    added.push(file);
                }
                removed.extend(files);
            }
            Err(e) => {
                // At most, but the limit of a run may count too much, not too little.
                let bytes = files.iter().map(|e| e.file.file_size).sum();
                report.bytes_rewritten = report.bytes_rewritten.saturating_add(bytes);
                outcome = Err(e);
                break;
            }
        }
    }
    if outcome.is_ok() && removed.is_empty() {
        return Ok((None, unmatched));
    }
    report.files_written += added.len();
    let paths: Vec<String> = written.iter().map(|(p, _)| p.clone()).collect();
    let committed = match outcome {
        Ok(()) => {
            let change = Change::Replace { removed, added, sequence_numbers };
            let more = report.more_to_compact.then(|| (summary::MORE_TO_COMPACT.to_string(), "true".to_string()));
            commit(host, table, &change, &more.into_iter().collect::<HashMap<_, _>>()).await
        }
        Err(e) => Err(e),
    };
    match committed {
        Ok((mut table, _)) => {
            table.footers.extend(written);
            table.write_pointers(host).await;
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
pub(crate) fn time_field_id(table: &TableState) -> Option<i32> {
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
    let mut checked = HashSet::new();
    loop {
        let plan = compaction_plan(contract, &planned, opts, now_micros);
        let new = if read_footers { plan.unchecked(&mut checked) } else { vec![] };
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

/// The oldest and the newest time in a file, as its entry records them; `time_id` is the time column's field id.
fn time_bounds(file: &DataFile, time_id: Option<i32>) -> (Option<i64>, Option<i64>) {
    // Every timestamp bound is a long in Iceberg's encoding, whatever its unit.
    let time = |bounds: &BTreeMap<i32, Vec<u8>>| match bounds::decode(
        &crate::IcebergType::Timestamptz,
        bounds.get(&time_id?)?,
    ) {
        Some(Bound::Int(t)) => Some(t),
        _ => None,
    };
    (time(&file.lower_bounds), time(&file.upper_bounds))
}

/// A live file as planning sees it, before anything looked at its columns and its order; `time_id` is the time column's
/// field id.
pub(crate) fn plan_file(e: &Entry, time_id: Option<i32>) -> PlanFile<'_> {
    let (oldest_time, newest_time) = time_bounds(&e.file, time_id);
    PlanFile {
        path: &e.file.path,
        partition: time_partition(&e.file),
        size: e.file.file_size,
        sequence_number: e.sequence_number,
        added_by: e.file_sequence_number,
        sorted: true,
        oldest_time,
        newest_time,
        matches: true,
    }
}

/// What became of a group of files.
enum Rewrite {
    /// The new files, each with its footer.
    Done(Vec<(DataFile, Vec<u8>)>),
    /// Nothing was written: the columns of these files can't be matched with the table's.
    Unmatched(Vec<String>),
}

/// Merges the rows of `files` (oldest commit first) into sorted, deduplicated new files.
async fn rewrite<H: Host>(
    host: &H,
    table: &TableState,
    partition: Option<i32>,
    files: &[Entry],
    report: &mut MaintainReport,
) -> WriteResult<Rewrite> {
    let c = &table.contract;
    let order = c.write_order();
    let unique = if c.dedup { c.sort_columns().len() } else { 0 };
    let (mut inputs, mut unmatched) = (Vec::with_capacity(files.len()), vec![]);
    let columns = table.columns()?;
    for e in files {
        let footer = input_footer(host, table, e).await?;
        let Some((metadata, columns)) = columns.for_rewrite(&footer)? else {
            unmatched.push(e.file.path.clone());
            continue;
        };
        let sorted = order.is_empty() || c.in_key_order(e.file.sort_order_id, metadata.metadata());
        inputs.push(Input::new(e.file.path.clone(), e.file.file_size, metadata, columns, sorted));
    }
    if !unmatched.is_empty() {
        return Ok(Rewrite::Unmatched(unmatched));
    }
    let keys: Vec<&str> = order.iter().map(String::as_str).collect();
    let options = MergeOptions { inputs: files.len(), unique, batch_rows: MERGED_BATCH_ROWS };
    let mut merge = Merge::new(table.schema.clone(), &keys, options)?;
    let mut out = PartitionFiles::new(host, table, partition)?;
    let merged = async {
        loop {
            match merge.step()? {
                Step::Need(i) => {
                    let batch = inputs[i].next(host, table, &order).await?;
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
    report.merged(files.len(), files.iter().map(|e| e.file.file_size).sum(), rows_in, rows_out);
    Ok(Rewrite::Done(out.finish().await?))
}

/// One input of a compaction, read a window of rows at a time: with an offset index (Timelake
/// writes one), only the pages covering the window, one request per column; without, a row group.
struct Input {
    path: String,
    size: u64,
    metadata: ArrowReaderMetadata,
    /// The columns to read: those the table has.
    columns: ProjectionMask,
    /// Sorted in the table's order (else read whole and sorted first).
    sorted: bool,
    /// The row group being read, and its next row.
    group: usize,
    row: usize,
    /// Dictionary pages of the current row group, fetched once for all its windows.
    dictionaries: Vec<(u64, Bytes)>,
    batches: Batches,
}

impl Input {
    fn new(path: String, size: u64, metadata: ArrowReaderMetadata, columns: ProjectionMask, sorted: bool) -> Self {
        let batches: Batches = Box::new(std::iter::empty());
        Self { path, size, metadata, columns, sorted, group: 0, row: 0, dictionaries: vec![], batches }
    }

    fn footer(&self) -> &ParquetMetaData {
        self.metadata.metadata()
    }

    /// The next batch, aligned to the table schema; `None` at the end.
    async fn next<H: Host>(
        &mut self,
        host: &H,
        table: &TableState,
        order: &[String],
    ) -> WriteResult<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.batches.next() {
                return Ok(Some(align_batch(&batch?, &table.schema)?));
            }
            let groups = self.footer().num_row_groups();
            if self.group >= groups {
                return Ok(None);
            }
            if !self.sorted {
                // Another engine's file: read it whole and sort it on its own.
                let all = self.read_row_groups(host, 0..groups).await?;
                let aligned = all.map(|b| align_batch(&b?, &table.schema)).collect::<WriteResult<Vec<_>>>()?;
                let sorted = stable_sort(&concat_batches(&table.schema, &aligned)?, order)?;
                let n = sorted.num_rows();
                let slices: Vec<_> =
                    (0..n).step_by(READ_BATCH_ROWS).map(|i| sorted.slice(i, READ_BATCH_ROWS.min(n - i))).collect();
                self.batches = Box::new(slices.into_iter().map(Ok));
                self.group = groups;
                continue;
            }
            let rows = usize::try_from(self.footer().row_group(self.group).num_rows()).unwrap_or(0);
            if self.row >= rows {
                (self.group, self.row) = (self.group + 1, 0);
                self.dictionaries.clear();
                continue;
            }
            if !self.has_places_of_pages() {
                self.batches = self.read_row_groups(host, self.group..self.group + 1).await?;
                self.row = rows;
                continue;
            }
            let end = (self.row + self.window_rows()).min(rows);
            self.batches = self.read_window(host, self.row, end).await?;
            self.row = end;
        }
    }

    /// Whether the footer says where the pages of each column to read are, in the current row group.
    fn has_places_of_pages(&self) -> bool {
        let index = self.footer().page_index_for_row_group(self.group);
        let mut columns = 0..self.footer().row_group(self.group).num_columns();
        columns.all(|i| !self.columns.leaf_included(i) || index.offset_index(i).is_some())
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
        let index = self.footer().page_index_for_row_group(self.group);
        let (mut ranges, mut dictionaries) = (vec![], vec![]);
        for (i, column) in group.columns().iter().enumerate().filter(|(i, _)| self.columns.leaf_included(*i)) {
            let Some(pages) = index.page_locations(i) else {
                return Err(crate::error::WriteError::Corrupt("offset index without one of the columns".into()));
            };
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

    /// The batches of row groups `groups`, read with one ranged request.
    async fn read_row_groups<H: Host>(&self, host: &H, groups: std::ops::Range<usize>) -> WriteResult<Batches> {
        let ranges = groups.clone().flat_map(|g| {
            self.footer().row_group(g).columns().iter().map(parquet::file::metadata::ColumnChunkMetaData::byte_range)
        });
        let (start, end) = ranges.fold((u64::MAX, 0), |(s, e), (off, len)| (s.min(off), e.max(off + len)));
        if start >= end {
            return Ok(Box::new(std::iter::empty()));
        }
        let bytes = Bytes::from(host.get_range(&self.path, start, end - start).await?);
        let reader = Sparse { parts: vec![(start, bytes)], file_len: self.size };
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, self.metadata.clone())
            .with_projection(self.columns.clone())
            .with_row_groups(groups.collect())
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
    let manifests = Manifests { times: FileTimes::of(&table), ..Manifests::default() };
    let mut run = ExpiryRun { lists, manifests };
    // Built again on the newer version when another writer publishes first, as a commit is.
    let mut attempts = Attempts::new(host, &table);
    loop {
        match publish_expiry(host, &table, &mut run).await? {
            Expiry::Nothing => {
                clean_up(host, &table, false, run, report).await?;
                return Ok(table);
            }
            Expiry::Lost => table = attempts.lost(host, &table).await?,
            Expiry::Published { mut table, snapshots, outside } => {
                report.snapshots_expired += snapshots;
                report.objects_waiting += run.lists.waiting();
                report.objects_outside += outside;
                table.write_pointers(host).await;
                clean_up(host, &table, true, run, report).await?;
                return Ok(*table);
            }
        }
    }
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
    let time =
        |s: &SnapshotRef| SnapshotTime { id: s.id, sequence_number: s.sequence_number, timestamp_ms: s.timestamp_ms };
    let times: Vec<SnapshotTime> = snapshots.iter().map(time).collect();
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
    let mut batch_ids = table.batch_ids.clone();
    let record = next_record(host, table, &ids, &mut batch_ids).await?;
    let mut replaced =
        Replaced { due, waiting, delete_after_ms: split.delete_after_ms, written: record.uri().map(str::to_string) };
    replaced.record(batch_id_record(table).filter(|_| record.replaces()));
    // Reading all that can take a while, and lists are due some time after they are written.
    for (uri, bytes) in run.lists.add(replaced, host.now_ms(), || uuid_v4(host))? {
        host.put(&uri, bytes).await?;
    }
    let previous = metadata_uri(&table.location, table.version);
    let at = after(table.metadata.last_updated_ms(), host.now_ms());
    let mut metadata = table.metadata.without_snapshots(&ids, &previous, at)?;
    if record.replaces() {
        metadata = metadata.with_property(property::BATCH_ID_RECORD, record.uri())?;
    }
    if let NextRecord::New { uri, record } = record {
        host.put(&uri, record.encode()?).await?;
        batch_ids.wrote(&uri, record);
    }
    // The snapshots to expire may be all that shows a rollback.
    let rolled_back = table.metadata.rolled_back(&table.contract.rolled_back);
    if rolled_back != table.contract.rolled_back {
        metadata = metadata.with_property(property::ROLLED_BACK, Some(&rolled_back.to_string()))?;
    }
    // Or that another program changed rows.
    let (known, history) = (table.contract.changed_rows.as_ref(), table.metadata.past_commits());
    let ids: HashSet<i64> = ids.into_iter().collect();
    let times = run.manifests.changed_times(table, ChangedRows::needed(&history, &ids));
    if let Some(changed) = ChangedRows::updated(known, &history, &ids, &times) {
        metadata = metadata.with_property(property::CHANGED_ROWS, Some(&changed.to_string()))?;
    }
    // Loaded first: metadata this Timelake can't load is never committed.
    let next = TableState::from_metadata(&table.location, table.version + 1, metadata)?;
    // Without a snapshot of its own, one that was refused and is in the table all the same does no harm: what it expired
    // isn't due any more.
    if !matches!(publish(host, table, &next).await?, Published::Yes) {
        return Ok(Expiry::Lost);
    }
    // Expiry keeps the current snapshot.
    let table = Box::new(TableState { batch_ids, ..next.with_rows_of(table) });
    Ok(Expiry::Published { table, snapshots: ids.len(), outside })
}

/// Writes an empty file in place of each file of batch ids that `table` names and somebody deleted. No append with a
/// batch id goes through before, since nobody can tell which batches those had. Returns how many there were.
///
/// Expiry deletes such files too, once it has published a version without them. So this looks at the newest version
/// after it has written, and deletes what that doesn't name. An expiry that publishes later deletes the others.
async fn replace_lost_ids<H: Host>(host: &H, table: &TableState) -> WriteResult<usize> {
    let summaries = |snapshots: Vec<Snapshot>| snapshots.into_iter().map(|s| s.summary).collect::<Vec<_>>();
    let lost = |table: &TableState, listed: &[String]| {
        let listed = listed.iter().map(String::as_str);
        Lost::of(&summaries(table.metadata.snapshots()), &table.metadata.properties(), listed)
    };
    if lost(table, &[]).is_empty() {
        return Ok(0);
    }
    let listed = host.list(&batch_ids_prefix(&table.location)).await?;
    let lost = lost(table, &listed.into_iter().map(|file| file.uri).collect::<Vec<_>>());
    if lost.is_empty() {
        return Ok(0);
    }
    for uri in lost.files() {
        host.put(uri, Lost::replacement()?).await?;
    }
    let newest = reload(host, table).await?;
    let (lost, unused) = lost.split(&summaries(newest.metadata.snapshots()), &newest.metadata.properties());
    if !unused.is_empty() {
        host.delete(&unused).await?;
    }
    Ok(lost.len())
}

/// Where the record of batch ids of `table` is.
fn batch_id_record(table: &TableState) -> Option<String> {
    table.metadata.properties().remove(property::BATCH_ID_RECORD)
}

/// The record of batch ids of `table` once the snapshots `expired` are gone. `read` has the files read
/// before.
async fn next_record<H: Host>(
    host: &H,
    table: &TableState,
    expired: &[i64],
    read: &mut IdFiles,
) -> WriteResult<NextRecord> {
    let (history, properties) = (table.metadata.ancestors(), table.metadata.properties());
    let sources = Sources::of(commits(&history), &properties, &table.contract.rolled_back);
    let of = |s: &Snapshot| Committed { sequence_number: s.sequence_number, timestamp_ms: s.timestamp_ms };
    let leaving = history.iter().map(|s| (s.snapshot_id, of(s), &s.summary));
    let leaving = Leaving::of(leaving, |id| expired.contains(&id));
    let current = batch_id_record(table);
    let Some(limits) = Limits::of(&table.contract, host.now_ms()) else {
        return Ok(if current.is_some() { NextRecord::Gone } else { NextRecord::Same });
    };
    // A file that isn't there was deleted by another program, or the table went on, and this version is never published.
    let mut record = match current {
        Some(uri) => read.read_record(host, &uri).await?.unwrap_or_default(),
        None => Arc::default(),
    };
    let mut record = std::mem::take(Arc::make_mut(&mut record));
    if !record.drop_rolled_back(&sources) && leaving.is_empty() {
        return Ok(NextRecord::Same);
    }
    let uris: Vec<&str> = leaving.files.iter().map(|(uri, _)| *uri).collect();
    let files: Vec<_> = read.read(host, &uris).await?.into_iter().map(Option::unwrap_or_default).collect();
    record.add(&leaving, &files);
    Ok(NextRecord::new(record, limits, &table.location, uuid_v4(host)))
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
/// newest version: a file that can't be read or deleted keeps those above it. The ones below still go, unlike after
/// a manifest that can't be read, since no other file depends on them. The error is noted in `failed`. Returns how
/// many were deleted.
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
            Ok(mut used) => {
                used.extend(batch_id_record(&newest));
                let mut in_use = InUse { newest: used, ..InUse::default() };
                if published && newest.version != table.version {
                    let own = table.metadata.snapshot_list();
                    in_use.committed = manifests.reachable(host, &own, Missing::Skip).await?;
                    in_use.committed.extend(batch_id_record(table));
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
    /// What a manifest has.
    files: HashMap<String, ManifestFiles>,
    times: FileTimes,
}

/// What a manifest says of data files.
struct ManifestFiles {
    /// Those it has.
    live: Vec<String>,
    /// The start of the partition of each of those, with the file's sequence number.
    partitions: Vec<(i64, i64)>,
    /// The time of the rows in each file that the manifest's own commit added or removed, `None` if it isn't known, and
    /// the file's sequence number.
    changed: Vec<(Option<Range<i64>>, i64)>,
}

impl ManifestFiles {
    /// Reads manifest `m`. Entries marked deleted only record a removal.
    fn read(m: &ManifestFile, bytes: &[u8], times: &FileTimes) -> WriteResult<Self> {
        let entries = read_manifest(m, bytes)?;
        let changed = entries.iter().filter(|e| e.status != Status::Existing);
        Ok(Self {
            live: live(&entries).map(|e| e.file.path.clone()).collect(),
            partitions: live(&entries)
                .filter_map(|e| Some((times.partition(m, &e.file)?.start, e.sequence_number)))
                .collect(),
            changed: changed.map(|e| (times.rows(m, &e.file), e.sequence_number)).collect(),
        })
    }
}

/// Finds out the time (µs since the epoch) that a table's files have rows of.
#[derive(Default)]
struct FileTimes {
    time_id: Option<i32>,
    chunk: Option<Chunk>,
    /// The partition spec that `chunk` stands for.
    spec: Option<i32>,
    /// Whether the partition of every file is [that of its rows' times](crate::contract::Contract::partitions_tell_times).
    all_told: bool,
}

impl FileTimes {
    fn of(table: &TableState) -> Self {
        let spec = table.metadata.partition_spec_json().ok().map(|(id, _)| id);
        let all_told = table.contract.partitions_tell_times();
        Self { time_id: time_field_id(table), chunk: table.contract.chunk, spec, all_told }
    }

    /// The time of the partition that `file`, one of manifest `m`, is in.
    fn partition(&self, m: &ManifestFile, file: &DataFile) -> Option<Range<i64>> {
        let (chunk, value) = (self.chunk?, time_partition(file).filter(|_| Some(m.partition_spec_id) == self.spec)?);
        let times = chunk.start_micros(value).ok()?..chunk.end_micros(value).ok()?;
        let (oldest, newest) = time_bounds(file, self.time_id);
        let has_all = || oldest.is_some_and(|t| times.start <= t) && newest.is_some_and(|t| t < times.end);
        (self.all_told || has_all()).then_some(times)
    }

    /// The time of the rows in `file`, one of manifest `m`. A file with deletes applies to the rows of its partition.
    fn rows(&self, m: &ManifestFile, file: &DataFile) -> Option<Range<i64>> {
        match time_bounds(file, self.time_id) {
            (Some(oldest), Some(newest)) if !is_deletes(file.content) => Some(oldest..newest.saturating_add(1)),
            _ => self.partition(m, file),
        }
    }
}

impl Manifests {
    /// Every object (manifest lists, manifests, data files, last-value indexes, batch ids) `snapshots` use. A
    /// manifest list or manifest that isn't there is skipped or an error, as `missing` says.
    async fn reachable<H: Host>(
        &mut self,
        host: &H,
        snapshots: &[SnapshotRef],
        missing: Missing,
    ) -> WriteResult<HashSet<String>> {
        let read = async |snapshot: i64, uri: &str| match host.get(uri).await? {
            Some(bytes) => Ok(Some(bytes)),
            None => missing.check(snapshot, uri).map(|()| None).map_err(|e| WriteError::NotFound(e.to_string())),
        };
        let mut out = HashSet::new();
        let new = snapshots.iter().filter(|s| !self.lists.contains_key(&s.manifest_list));
        let mut lists =
            stream::iter(new.map(async |s| (s, read(s.id, &s.manifest_list).await))).buffered(MANIFESTS_AT_ONCE);
        let mut read_lists = vec![];
        while let Some((s, bytes)) = lists.next().await {
            if let Some(bytes) = bytes? {
                read_lists.push((s.manifest_list.clone(), read_manifest_list(&bytes)?));
            }
        }
        drop(lists);
        self.lists.extend(read_lists);
        // Each manifest once, with the first of the snapshots that have it.
        let mut manifests = vec![];
        for s in snapshots {
            out.insert(s.manifest_list.clone());
            out.extend(s.last_value_index.clone());
            out.extend(s.summary.get(summary::BATCH_IDS).cloned());
            for m in self.lists.get(&s.manifest_list).into_iter().flatten() {
                if out.insert(m.path.clone()) {
                    manifests.push((s.id, m));
                }
            }
        }
        let new = manifests.iter().filter(|(_, m)| !self.files.contains_key(&m.path));
        let mut bytes =
            stream::iter(new.map(async |&(id, m)| (m, read(id, &m.path).await))).buffered(MANIFESTS_AT_ONCE);
        let mut read_files = vec![];
        while let Some((m, bytes)) = bytes.next().await {
            if let Some(bytes) = bytes? {
                read_files.push((m.path.clone(), ManifestFiles::read(m, &bytes, &self.times)?));
            }
        }
        drop(bytes);
        self.files.extend(read_files);
        let files = manifests.iter().filter_map(|(_, m)| self.files.get(&m.path));
        out.extend(files.flat_map(|files| files.live.iter().cloned()));
        Ok(out)
    }

    /// The time of the rows that each of `snapshots` changed, by the manifests [`Self::reachable`] has read. One it
    /// can't be told for is left out.
    fn changed_times(&self, table: &TableState, snapshots: Vec<(i64, OldRows)>) -> HashMap<i64, Vec<Range<i64>>> {
        let uris: HashMap<i64, String> =
            table.metadata.snapshot_list().into_iter().map(|s| (s.id, s.manifest_list)).collect();
        let times = |(id, rows)| {
            let manifests = self.lists.get(uris.get(&id)?)?;
            let of = |m: &ManifestFile| Some((m.added_snapshot_id == id, self.files.get(&m.path)?));
            let files = manifests.iter().map(of).collect::<Option<Vec<_>>>()?;
            let own = files.iter().filter(|(own, _)| *own).flat_map(|(_, f)| f.changed.iter().cloned());
            let left = files.iter().flat_map(|(_, f)| f.partitions.iter().copied());
            Some((id, changed_times(rows, own, left)?))
        };
        snapshots.into_iter().filter_map(times).collect()
    }
}
