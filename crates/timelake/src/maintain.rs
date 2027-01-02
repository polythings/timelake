//! Maintenance: retention, compaction with dedup, and snapshot expiry with file cleanup. This
//! replaces the "custom Glue jobs" (spec 20): appends run it inline as thresholds are crossed,
//! or [`Table::maintain`] runs it as one stateless command.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::spec::{DataFile, ManifestStatus, SnapshotRef, TableMetadata};
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use timelake_format::batch_ids::NextRecord;
use timelake_format::columns::TableColumns;
use timelake_format::commit::{MAX_ATTEMPTS, OUTDATED_RETENTION};
use timelake_format::layout::{expired_files_prefix, metadata_uri};
pub use timelake_format::maintain::{Appended, MaintainOptions, MaintainReport, MaintainSteps, UnfinishedRollup};
use timelake_format::maintain::{
    CompactionPlan, ExpiredFiles, FirstError, InUse, MAX_FAILED_LISTS, MAX_MERGE_INPUTS, MAX_PLANS, METADATA_READS,
    Missing, PRUNED_AT_ONCE, PlanFile, Pruning, Replaced, RetentionPlan, RunLists, SnapshotTime,
    compaction_plan as plan, due_lists, expired_snapshots, replaced_at, retention_plan, split_expired,
};
use timelake_format::merge::{Merge, MergeOptions, Step};
use timelake_format::rows::{align_batch, stable_sort};
use tokio::sync::{Semaphore, mpsc};

use crate::TableName;
use crate::commit::{
    BaseFile, Change, Next, back_off, batch_ids, commit, find, look, publish_retrying, rebase, rows_writable,
};
use crate::error::{Error, Result};
use crate::rollup::{
    FirstRecord, RollupRefresh, begin_record, lacking, record_of_changes, refresh_all, rolled_back, rolled_back_with,
    rows_rollups_lack, unfinished,
};
use crate::storage::{ParquetFile, Uploads};
use crate::summary;
use crate::table::{LiveEntry, Table};
use crate::times;
use crate::upgrade::{build_index, lacks_index};
use crate::write::{PartitionWriter, file_partition, row_groups, writer_properties};

/// Rows per batch when reading a data file back for compaction. Batches of 1,024 to 16,384 rows
/// measured the same time and memory on a server (spec 19); the WebAssembly writer reads smaller
/// ones for its memory limit.
const READ_BATCH_ROWS: usize = 4 * 1024;
/// Batches each input of a compaction reads ahead of the merge (decoding overlaps merging).
const READ_AHEAD: usize = 1;
/// Rows per batch the merge hands the writer.
pub(crate) const MERGED_BATCH_ROWS: usize = 64 * 1024;
/// Groups compaction rewrites at once, at most: each holds the row group it is writing.
pub(crate) const CONCURRENT_REWRITES: usize = 4;
/// How many manifest lists or manifests expiry reads at once.
const CONCURRENT_METADATA_READS: usize = 16;

impl Table {
    /// Runs maintenance on the table's newest version, whichever this one is: refreshing rollups, then
    /// retention, then compaction, then the last-value index if there is none, then snapshot expiry and file cleanup.
    /// Before that, and whatever `opts` says, it repairs a table that other engines refuse because its times go back
    /// ([`MaintainReport::times_put_in_order`]).
    /// Returns the new table version. If another process replaces files that a step works on, the step starts again with
    /// what is left, and fails after [`MAX_PLANS`] times ([`Error::Conflict`]).
    ///
    /// If a rollup can't be refreshed, the rest is done, and the error is [`Error::RollupNotRefreshed`]
    /// with the report. Retention then keeps the partitions with rows that the rollup lacks.
    pub async fn maintain(&self, opts: MaintainOptions) -> Result<(Table, MaintainReport)> {
        let started = Instant::now();
        let newest = rebase(self, None).await?;
        let (table, times_put_in_order) = times::repair(&newest).await?;
        let batch_id_files_lost = if opts.expire { batch_ids::replace_lost(&table).await? } else { 0 };
        let report = MaintainReport { batch_id_files_lost, times_put_in_order, ..MaintainReport::default() };
        match table.run(opts, started, report).await {
            Ok((table, mut report)) => {
                report.rollups_unfinished = unfinished(&table).await;
                report.duration = started.elapsed();
                Ok((table, report))
            }
            Err(Error::RollupNotRefreshed { message, mut report, cause }) => {
                report.rollups_unfinished = unfinished(&table).await;
                report.duration = started.elapsed();
                Err(Error::RollupNotRefreshed { message, report, cause })
            }
            Err(e) => Err(e),
        }
    }

    /// Like [`Table::maintain`], on this version, for one that was just committed: without a look at files that nothing
    /// but another program deletes, or at the table's times, which the commit has put in order.
    pub(crate) async fn maintain_this(&self, opts: MaintainOptions) -> Result<(Table, MaintainReport)> {
        self.run(opts, Instant::now(), MaintainReport::default()).await
    }

    /// All steps of a run that began at `started` and has done what `report` says.
    async fn run(
        &self,
        opts: MaintainOptions,
        started: Instant,
        mut report: MaintainReport,
    ) -> Result<(Table, MaintainReport)> {
        let (mut table, mut behind) = (self.clone(), Behind::default());
        // Boxed, or the future of every caller has their size.
        let rows = Box::pin(maintain_rows(&mut table, &opts, &mut report, &mut behind)).await;
        // Also after an error, such as a key that can't be told: the snapshots would pile up until
        // it is solved.
        let expired = if opts.expire { Box::pin(expire(&table, &mut report)).await } else { Ok(table) };
        let done = rows.and(expired);
        report.duration = started.elapsed();
        match behind.error(self.name(), &report, done.as_ref().err()) {
            Some(error) => Err(error),
            None => Ok((done?, report)),
        }
    }
}

/// The steps that change rows: refreshing rollups, then retention, then compaction. `table` is the
/// newest version they made, also after an error. A rollup that can't be refreshed doesn't stop the
/// others: it is in `behind`.
async fn maintain_rows(
    table: &mut Table,
    opts: &MaintainOptions,
    report: &mut MaintainReport,
    behind: &mut Behind,
) -> Result<()> {
    // Before retention, so that the rollups have the rows it drops. And before compaction, which puts rows that a
    // rollup has into one file with new ones, so that the refresh would compute the buckets of all of them again.
    let (mut newest, expired) = if opts.retention { expiring(table, opts).await? } else { (table.clone(), vec![]) };
    let refreshed = refresh_all(&newest, opts, &expired).await;
    (report.rollups_refreshed, report.rollup_rows) = (refreshed.rollups, refreshed.rows);
    report.rollup_rows_by_series = refreshed.by_series;
    report.rollup_rows_skipped += refreshed.skipped;
    report.rows_lost += refreshed.lost;
    report.more_to_refresh = refreshed.more;
    behind.failed = refreshed.failed;
    if let Some(FirstRecord { table: recorded, refilled }) = refreshed.recorded {
        (newest, *table) = (recorded.clone(), recorded);
        report.partitions_taken_for_dropped = refilled;
    }
    // Always before retention: after a longer one was set, it can drop partitions older than those an earlier release
    // did, and its record would hide those. So retention waits if this fails. Else, the next run looks again.
    let refreshed = opts.rollups == RollupRefresh::Always || report.rollups_refreshed > 0;
    if !expired.is_empty() || (refreshed && behind.failed.is_empty()) {
        match begin_record(&newest).await {
            Ok(Some(recorded)) => {
                (*table, report.partitions_taken_for_dropped) = (recorded.table, recorded.refilled);
            }
            Ok(None) => {}
            Err(e) => behind.unlooked = (!expired.is_empty()).then_some(e),
        }
    }
    if !expired.is_empty() && behind.unlooked.is_none() {
        (*table, behind.held) = retention(table, opts.rollups, report).await?;
    }
    if opts.compact {
        // Boxed, or the future of every caller has its size.
        *table = Box::pin(compact(table, opts, report)).await?;
    }
    // After compaction, so that it reads fewer files. An index that queries wouldn't read isn't built.
    if opts.index && table.contract().index_counts() {
        *table = Box::pin(add_index(table, report)).await?;
    }
    Ok(())
}

/// Builds the last-value index if the table has none, and returns the version that has one.
async fn add_index(table: &Table, report: &mut MaintainReport) -> Result<Table> {
    if !lacks_index(table).await? {
        return Ok(table.clone());
    }
    let (table, bytes) = build_index(table).await?;
    (report.index_built, report.index_bytes_read) = (true, bytes);
    Ok(table)
}

/// What the retention of `table` drops now, up to `keep_from`, and those files.
async fn past_retention(table: &Table, keep_from: Option<i64>) -> Result<(RetentionPlan, Vec<LiveEntry>)> {
    let files = table.files().await?;
    let time_id = table.time_field_id();
    let planned: Vec<_> = files.iter().map(|e| plan_file(e, time_id)).collect();
    let now = chrono::Utc::now().timestamp_micros();
    let plan = retention_plan(table.contract(), now, keep_from, &planned).unwrap_or_default();
    let expired = plan.files.iter().map(|&i| files[i].clone()).collect();
    Ok((plan, expired))
}

/// The files past the retention of `table`, and the version they are of: if there are any, the newest one, since
/// `table` may be from before a longer retention was set. None if it is another append's turn to drop them.
async fn expiring(table: &Table, opts: &MaintainOptions) -> Result<(Table, Vec<LiveEntry>)> {
    let expired = past_retention(table, None).await?.1;
    let time_id = table.time_field_id();
    let planned: Vec<_> = expired.iter().map(|e| plan_file(e, time_id)).collect();
    let own = opts.turns.as_ref().is_none_or(|turns| turns.retention(table.contract(), &planned));
    if expired.is_empty() || !own {
        return Ok((table.clone(), vec![]));
    }
    let newest = rebase(table, None).await?;
    let expired = past_retention(&newest, None).await?.1;
    Ok((newest, expired))
}

/// Drops the time partitions that are entirely older than the retention period. If a rollup that maintenance refreshes
/// (`mode`) still lacks rows of them, because its refresh failed or they came since, those of its first such bucket
/// and later stay. Returns the new version, or `table` if there was nothing to drop.
async fn retention(
    table: &Table,
    mode: RollupRefresh,
    report: &mut MaintainReport,
) -> Result<(Table, Option<HeldBack>)> {
    // The refresh can have taken a while: the retention can have changed, and rows can have arrived.
    let (mut newest, mut plans, mut attempts) = (rebase(table, None).await?, 1, 1);
    let started = Instant::now();
    loop {
        let (_, expired) = past_retention(&newest, None).await?;
        let lacking = if expired.is_empty() { None } else { lacking(&newest, mode, &expired).await };
        let (plan, removed) = past_retention(&newest, lacking.as_ref().map(|l| l.from)).await?;
        let held = lacking.map(|l| HeldBack { rollup: l.rollup, partitions: labels(&newest, &expired, &removed) });
        let RetentionPlan { kept_from, dropped_before, partitions, .. } = plan;
        if removed.is_empty() {
            return Ok((table.clone(), held));
        }
        let change = Change::Delete { removed: removed.clone(), lvi_cutoff: Some(kept_from), dropped_before };
        match commit(&newest, change, HashMap::new(), Uploads::default()).await {
            Ok((table, _)) => {
                report.partitions_dropped += partitions;
                report.files_dropped += removed.len();
                report.rows_dropped += removed.iter().map(|f| f.data_file.record_count()).sum::<u64>();
                report.rollup_rows_skipped += rows_rollups_lack(&table, &removed).await;
                return Ok((table, held));
            }
            // Others committed first, with rows that are as old. That is an attempt like any other, which the time
            // limits and not the number of plans, or writers that send old rows all the time could end every run.
            Err(Error::Conflict(why))
                if why == OUTDATED_RETENTION && started.elapsed() < newest.contract().commit_timeout =>
            {
                attempts += 1;
                back_off(attempts).await;
                newest = rebase(&newest, None).await?;
            }
            Err(e) => {
                newest = after_lost_race(&newest, Some(&removed), plans, e).await?;
                plans += 1;
            }
        }
    }
}

/// The newest version of `table`, to plan a step again that failed with `error`, because another process has removed
/// some of its `files` from the table since. The error itself if that isn't why, or if it was plan [`MAX_PLANS`].
/// `files` is `None` if the list of them can't be read any more: then there has to be a newer version. If the table was
/// dropped, the error says that instead, whether or not there is another one with its name.
async fn after_lost_race(table: &Table, files: Option<&[LiveEntry]>, plan: usize, error: Error) -> Result<Table> {
    if plan >= MAX_PLANS || matches!(error, Error::CommitUnknown(_)) {
        return Err(error);
    }
    let newest = match rebase(table, None).await {
        Ok(newest) => newest,
        Err(dropped @ (Error::NotFound(_) | Error::Conflict(_))) => return Err(dropped),
        Err(_) => return Err(error),
    };
    let Ok(live) = newest.files().await else { return Err(error) };
    let live: HashSet<&str> = live.iter().map(|f| f.data_file.file_path()).collect();
    let lost = files.map_or(newest.version() > table.version(), |files| {
        files.iter().any(|f| !live.contains(f.data_file.file_path()))
    });
    if lost { Ok(newest) } else { Err(error) }
}

/// The names of the partitions that `expired` files are in and `removed` ones aren't, oldest first.
fn labels(table: &Table, expired: &[LiveEntry], removed: &[LiveEntry]) -> Vec<String> {
    let of = |files: &[LiveEntry]| files.iter().filter_map(|f| table.partition_of(f)).collect::<BTreeSet<_>>();
    let label = |p: &i32| table.contract().chunk.map_or_else(|| p.to_string(), |chunk| chunk.label(*p));
    of(expired).difference(&of(removed)).map(label).collect()
}

/// Partitions past the retention that stay, for a rollup that lacks rows of them.
struct HeldBack {
    rollup: TableName,
    /// Their names, oldest first.
    partitions: Vec<String>,
}

/// The rollups that a run couldn't refresh, and the partitions that stay.
#[derive(Default)]
struct Behind {
    /// Which, and why.
    failed: Vec<(TableName, Error)>,
    held: Option<HeldBack>,
    /// Why nothing tells what an earlier release dropped. All partitions stay then.
    unlooked: Option<Error>,
}

impl Behind {
    /// The error of a run on table `raw` that did what `report` says and failed with `then` after the refreshes: which
    /// rollups weren't refreshed, why, what stays, and what can be done. `None` if all were, and nothing stays.
    fn error(self, raw: &TableName, report: &MaintainReport, then: Option<&Error>) -> Option<Error> {
        let Self { failed, held, unlooked } = self;
        let failures = failed.iter().map(|(name, e)| format!("rollup {name} was not refreshed: {e}"));
        let waits = unlooked.as_ref().map(|e| {
            format!(
                "{raw} keeps its partitions past the retention until the next run: which ones an earlier release dropped \
                 has to be recorded first, and that failed: {e}"
            )
        });
        let mut message = failures.chain(waits).collect::<Vec<_>>().join("; ");
        if let Some(HeldBack { rollup, partitions }) = held.filter(|h| failed.iter().any(|(name, _)| *name == h.rollup))
        {
            let partitions = match partitions.as_slice() {
                [first, .., last] => format!("{} partitions past its retention ({first} to {last})", partitions.len()),
                [one] => format!("partition {one} past its retention"),
                [] => "all partitions past its retention".to_string(),
            };
            let _ = write!(
                message,
                ". {raw} keeps {partitions}, and more as time goes on, since {rollup} lacks rows of them. If no refresh \
                 works, drop the rollup and create it again, which computes it from the rows {raw} still has, or run \
                 `timelake maintain --no-rollups`, which drops the partitions, and the rollup never has those rows"
            );
        }
        if let Some(then) = then {
            let _ = write!(message, ". The rest of the run failed too: {then}");
        }
        let cause = failed.into_iter().map(|(_, e)| e).chain(unlooked).next()?;
        Some(Error::RollupNotRefreshed { message, report: Box::new(report.clone()), cause: Box::new(cause) })
    }
}

/// Rewrites partitions with many small (or unsorted) files into sorted files of the target size,
/// removing duplicate `(series_key, time)` rows (latest write wins) when dedup is on. Returns the new
/// version, or `table` if there was nothing to rewrite, or nothing any more.
async fn compact(table: &Table, opts: &MaintainOptions, report: &mut MaintainReport) -> Result<Table> {
    // `table` is the version to go on with: the one given, or the one this run commits. `base` may be a newer one of
    // others.
    let (mut table, mut base, mut plans) = (table.clone(), table.clone(), 1);
    let mut partitions = HashSet::new();
    let mut read_footers = false;
    loop {
        rows_writable(&base)?;
        // Also in a table whose columns never changed, another writer may have left a file that doesn't
        // match. The merge finds it, and the group stays; the rest of it is planned with the footers.
        read_footers |= needs_footers(&base, opts);
        let mut attempt = Attempt { files: None, partitions: partitions.clone(), report: report.clone() };
        let (merged, matched) = match attempt.run(&base, opts, read_footers).await {
            Ok(result) => result,
            Err(e) => {
                let files = match attempt.files {
                    Some(files) => Some(files.into()),
                    // Planning failed: perhaps on a footer, of any live file, or on the list of them.
                    None => base.files().await.ok(),
                };
                base = after_lost_race(&base, files.as_ref().map(|files| files.as_slice()), plans, e).await?;
                // The limit is for all plans together.
                report.bytes_rewritten = attempt.report.bytes_rewritten;
                plans += 1;
                continue;
            }
        };
        (*report, partitions) = (attempt.report, attempt.partitions);
        if let Some(merged) = merged {
            (table, base) = (merged.clone(), merged);
        }
        if matched || read_footers {
            return Ok(table);
        }
        if opts.max_bytes.is_some() && report.bytes_rewritten > 0 {
            // A plan always has one group, which can be larger than what is left for this run.
            report.more_to_compact = true;
            return Ok(table);
        }
        read_footers = true;
    }
}

/// One plan of [`compact`] and what came of it, which counts once it is committed.
struct Attempt {
    /// The files to merge, once they are planned.
    files: Option<Vec<LiveEntry>>,
    partitions: HashSet<Option<i32>>,
    report: MaintainReport,
}

impl Attempt {
    /// Plans and merges. Returns the version it committed, if any, and whether all planned files
    /// could be matched with the table's columns.
    async fn run(&mut self, base: &Table, opts: &MaintainOptions, read_footers: bool) -> Result<(Option<Table>, bool)> {
        let lost = self.report.bytes_rewritten;
        let left = opts.max_bytes.map(|max| max.saturating_sub(lost));
        let opts = MaintainOptions { max_bytes: left, ..opts.clone() };
        let plan = compaction_plan(base, &opts, read_footers).await?;
        let files: Vec<_> = plan.groups.iter().flat_map(|(_, files)| files.clone()).collect();
        let bytes: u64 = files.iter().map(|f| f.data_file.file_size_in_bytes()).sum();
        self.files = Some(files);
        (self.report.more_to_compact, self.report.files_unmatched) = (plan.more_to_compact, plan.files_unmatched);
        if lost > 0 && left.is_some_and(|left| bytes > left) {
            // A plan always has one group, which can be larger than what the lost ones left of the limit.
            self.report.more_to_compact = true;
            return Ok((None, true));
        }
        let (merged, unmatched) = merge_groups(base, plan.groups, &mut self.partitions, &mut self.report).await?;
        self.report.partitions_compacted = self.partitions.len();
        let matched = unmatched.is_empty();
        self.report.files_unmatched.extend(unmatched);
        Ok((merged, matched))
    }
}

/// Merges the files of each group and commits the result, if there is any. Also returns the paths of files whose
/// columns can't be matched with the table's: their groups stay as they are.
async fn merge_groups(
    table: &Table,
    groups: Vec<(Option<i32>, Vec<LiveEntry>)>,
    partitions: &mut HashSet<Option<i32>>,
    report: &mut MaintainReport,
) -> Result<(Option<Table>, Vec<String>)> {
    let uploads = Uploads::default();
    let results = rewrite_groups(table, &groups, &uploads).await?;
    let (mut removed, mut added, mut sequence_numbers) = (vec![], vec![], vec![]);
    let (mut outcome, mut unmatched) = (Ok(()), vec![]);
    for ((partition, files), result) in groups.into_iter().zip(results) {
        let bytes = files.iter().map(|e| e.data_file.file_size_in_bytes()).sum();
        let rewritten = match result {
            Ok(Rewrite::Done(rewritten)) => rewritten,
            Ok(Rewrite::Unmatched(paths)) => {
                unmatched.extend(paths);
                continue;
            }
            Err(e) => {
                // At most, but the limit of a run may count too much, not too little.
                report.bytes_rewritten = report.bytes_rewritten.saturating_add(bytes);
                outcome = outcome.and(Err(e));
                continue;
            }
        };
        partitions.insert(partition);
        report.merged(files.len(), bytes, rewritten.rows_in, rewritten.rows_out);
        // The files are a run in commit order (older first, so "later row wins" means "latest write
        // wins"); the new files take the run's place in that order.
        let sequence_number = files.iter().map(|f| f.sequence_number).max().unwrap_or_default();
        sequence_numbers.extend(std::iter::repeat_n(sequence_number, rewritten.files.len()));
        added.extend(rewritten.files);
        removed.extend(files);
    }
    if outcome.is_ok() && removed.is_empty() {
        return Ok((None, unmatched));
    }
    report.files_written += added.len();
    let paths: Vec<String> = added.iter().map(|f| f.file_path().to_string()).collect();
    let committed = match outcome {
        Ok(()) => {
            let more = report.more_to_compact.then(|| (summary::MORE_TO_COMPACT.to_string(), "true".to_string()));
            commit(table, Change::Replace { removed, added, sequence_numbers }, more.into_iter().collect(), uploads)
                .await
        }
        Err(e) => {
            uploads.abort().await;
            Err(e)
        }
    };
    if committed.as_ref().is_err_and(|e| !matches!(e, Error::CommitUnknown(_))) {
        // Unreferenced: a failed cleanup only wastes space, and the original error matters more.
        let _ = table.lake().storage().delete_many(paths).await;
    }
    Ok((Some(committed?.0), unmatched))
}

/// Rewrites each group of files of a partition, uploads queued in `uploads`. Groups are rewritten
/// at once while they read no more files together than one merge may: the memory one merge is
/// allowed. Every rewrite runs to its end, so one that fails doesn't drop the others halfway with
/// their uploads open.
async fn rewrite_groups(
    table: &Table,
    groups: &[(Option<i32>, Vec<LiveEntry>)],
    uploads: &Uploads,
) -> Result<Vec<Result<Rewrite>>> {
    let props = writer_properties(table)?;
    let inputs = Semaphore::new(MAX_MERGE_INPUTS);
    // The futures are created up front so the returned future stays `Send`.
    let rewrites: Vec<_> = groups
        .iter()
        .map(|(partition, files)| {
            let (inputs, writer) = (&inputs, PartitionWriter::new(table, *partition, &props, uploads));
            async move {
                let n = u32::try_from(files.len().min(MAX_MERGE_INPUTS)).unwrap_or(u32::MAX);
                let _permits = inputs.acquire_many(n).await.expect("the semaphore is never closed");
                rewrite_partition(table, files, writer).await
            }
        })
        .collect();
    Ok(futures::stream::iter(rewrites).buffered(CONCURRENT_REWRITES).collect().await)
}

/// Merges the rows of `files` (oldest commit first), files of one partition, into sorted,
/// deduplicated new files that `writer` writes, as streams (spec 19): memory is a few batches per
/// file and the row group being written, however large the partition.
async fn rewrite_partition(table: &Table, files: &[LiveEntry], mut writer: PartitionWriter<'_>) -> Result<Rewrite> {
    let contract = table.contract();
    let order = contract.write_order();
    let unique = if contract.dedup { contract.sort_columns().len() } else { 0 };
    let columns = table.columns();
    // The futures are created up front so the returned future stays `Send`.
    let opened: Vec<_> = files.iter().map(|e| open(table, &columns, &e.data_file)).collect();
    let opened = futures::future::try_join_all(opened).await?;
    let unmatched = files.iter().zip(&opened).filter(|(_, opened)| opened.is_none());
    let unmatched: Vec<_> = unmatched.map(|(e, _)| e.data_file.file_path().to_string()).collect();
    if !unmatched.is_empty() {
        return Ok(Rewrite::Unmatched(unmatched));
    }
    let mut inputs: Vec<_> = files
        .iter()
        .zip(opened.into_iter().flatten())
        .map(|(e, opened)| {
            let sorted = contract.in_key_order(e.data_file.sort_order_id(), opened.metadata());
            read_ahead(table.schema(), opened, (!sorted && !order.is_empty()).then(|| order.clone()))
        })
        .collect();
    let keys: Vec<&str> = order.iter().map(String::as_str).collect();
    let options = MergeOptions { inputs: files.len(), unique, batch_rows: MERGED_BATCH_ROWS };
    let mut merge = Merge::new(table.schema(), &keys, options)?;
    let merged = async {
        loop {
            match merge.step()? {
                Step::Need(i) => {
                    let batch = inputs[i].recv().await.transpose()?;
                    merge.push(i, batch)?;
                }
                Step::Output(batch) => writer.write(&batch).await?,
                Step::Done => return Ok::<_, Error>(()),
            }
        }
    }
    .await;
    if let Err(e) = merged {
        writer.abort().await;
        return Err(e);
    }
    let (rows_in, rows_out, _) = merge.stats();
    Ok(Rewrite::Done(Rewritten { files: writer.finish().await?, rows_in, rows_out }))
}

/// What became of a group of files.
enum Rewrite {
    Done(Rewritten),
    /// Nothing was written: the columns of these files can't be matched with the table's.
    Unmatched(Vec<String>),
}

/// What rewriting a group of files wrote, and the rows it merged.
struct Rewritten {
    files: Vec<DataFile>,
    rows_in: u64,
    rows_out: u64,
}

/// What compaction merges: groups of live files, each a run in commit order
/// (`timelake_format::maintain::compaction_plan`).
pub(crate) struct Compaction {
    /// Each group's partition and files.
    pub groups: Vec<(Option<i32>, Vec<LiveEntry>)>,
    /// A later run has more to merge.
    pub more_to_compact: bool,
    /// The files that stay because their columns don't match the table's.
    pub files_unmatched: Vec<String>,
}

/// Whether compaction needs the footers to tell which files can be rewritten, or which are in the order of the key.
pub(crate) fn needs_footers(table: &Table, opts: &MaintainOptions) -> bool {
    !table.columns().never_changed() || (table.contract().key_names_moved && !opts.tiered)
}

/// Which files of which partitions to rewrite. If `read_footers`, only files whose columns match the
/// table's.
pub(crate) async fn compaction_plan(table: &Table, opts: &MaintainOptions, read_footers: bool) -> Result<Compaction> {
    let files = table.files().await?;
    let (time_id, columns) = (table.time_field_id(), table.columns());
    let mut planned: Vec<PlanFile<'_>> = files
        .iter()
        .map(|e| PlanFile {
            sorted: opts.takes_for_sorted(table.contract(), e.data_file.sort_order_id()),
            ..plan_file(e, time_id)
        })
        .collect();
    let now = chrono::Utc::now().timestamp_micros();
    let mut checked = HashSet::new();
    let CompactionPlan { groups, more_to_compact } = loop {
        let plan = plan(table.contract(), &planned, opts, now);
        let new = if read_footers { plan.unchecked(&mut checked) } else { vec![] };
        let mut changed = false;
        // The futures are created up front so the returned future stays `Send`.
        let checks: Vec<_> = new.iter().map(|&i| open(table, &columns, &files[i].data_file)).collect();
        let mut checks = futures::stream::iter(checks).buffered(CONCURRENT_METADATA_READS).enumerate();
        while let Some((n, opened)) = checks.next().await {
            let (i, opened) = (new[n], opened?);
            let footer = opened.as_ref().map(|file| file.metadata().as_ref());
            let file = planned[i].with_footer(table.contract(), opts, files[i].data_file.sort_order_id(), footer);
            changed |= file != planned[i];
            planned[i] = file;
        }
        if !changed {
            break plan;
        }
    };
    let files_unmatched = planned.iter().filter(|f| !f.matches).map(|f| f.path.to_string()).collect();
    let groups = groups.into_iter().map(|g| (g.partition, g.files.iter().map(|&i| files[i].clone()).collect()));
    Ok(Compaction { groups: groups.collect(), more_to_compact, files_unmatched })
}

/// Reads a data file's footer, to read its rows with the table's `columns`: `None` if they can't be
/// matched with the file's for certain.
pub(crate) async fn open(
    table: &Table,
    columns: &TableColumns,
    file: &DataFile,
) -> Result<Option<ParquetRecordBatchStreamBuilder<ParquetFile>>> {
    let mut reader = table.lake().storage().parquet_file(file.file_path(), file.file_size_in_bytes())?;
    let loaded = ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::new()).await?;
    let found = columns.for_rewrite(loaded.metadata())?;
    Ok(found.map(|(metadata, mask)| {
        ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata).with_projection(mask)
    }))
}

/// A live file as planning sees it, before anything looked at its columns and its order; `time_id` is the time column's
/// field id.
pub(crate) fn plan_file(e: &LiveEntry, time_id: Option<i32>) -> PlanFile<'_> {
    let f = &e.data_file;
    let (oldest_time, newest_time) = time_id.map_or((None, None), |id| e.time_bounds(id));
    PlanFile {
        path: f.file_path(),
        partition: file_partition(f),
        size: f.file_size_in_bytes(),
        sequence_number: e.sequence_number,
        added_by: e.file_sequence_number,
        sorted: true,
        oldest_time,
        newest_time,
        matches: true,
    }
}

/// Reads a data file in a task of its own, a few batches ahead of the merge, aligned to the table
/// `schema`. A file that isn't in the order of the key is read whole and sorted by `sort` first.
pub(crate) fn read_ahead(
    schema: SchemaRef,
    file: ParquetRecordBatchStreamBuilder<ParquetFile>,
    sort: Option<Vec<String>>,
) -> mpsc::Receiver<Result<RecordBatch>> {
    let (tx, rx) = mpsc::channel(READ_AHEAD);
    tokio::spawn(async move {
        let mut stream = match file.with_batch_size(READ_BATCH_ROWS).build() {
            Ok(s) => s.map(|b| Ok::<_, Error>(align_batch(&b?, &schema)?)).boxed(),
            Err(e) => {
                let _ = tx.send(Err(e.into())).await;
                return;
            }
        };
        if let Some(order) = sort {
            let sorted = async {
                let batches: Vec<RecordBatch> = stream.try_collect().await?;
                // A whole file's sort is CPU work: off the async workers.
                let schema = Arc::clone(&schema);
                let sort = move || Ok::<_, Error>(stable_sort(&concat_batches(&schema, &batches)?, &order)?);
                tokio::task::spawn_blocking(sort).await.map_err(std::io::Error::other)?
            };
            stream = match sorted.await {
                Ok(b) => futures::stream::iter(row_groups(b, READ_BATCH_ROWS).map(Ok).collect::<Vec<_>>()).boxed(),
                Err(e) => futures::stream::iter([Err(e)]).boxed(),
            };
        }
        while let Some(batch) = stream.next().await {
            // The merge stopped (an error elsewhere): stop reading.
            if tx.send(batch).await.is_err() {
                return;
            }
        }
    });
    rx
}

/// Expires old snapshots and deletes the files only they referenced. What it deletes, now or in a
/// later run, is on a list before the version without the snapshots is published ([`RunLists`]).
async fn expire(table: &Table, report: &mut MaintainReport) -> Result<Table> {
    let lists = Arc::new(Mutex::new(RunLists::new(table.location(), &table.id().table_uuid)));
    // Built again on the newer version when another writer publishes first.
    let published = publish_retrying(table, |base| {
        let lists = Arc::clone(&lists);
        Box::pin(async move { without_expired(base, &lists).await })
    })
    .await;
    let lists = std::mem::take(&mut *lock(&lists));
    let (newest, expired) = published?;
    let own = expired.is_some();
    let kept = expired.map(|e| {
        report.snapshots_expired += e.snapshots;
        report.objects_waiting += lists.waiting();
        report.objects_outside += e.outside;
        e.kept
    });
    clean_up(&newest, kept, lists, report).await?;
    // With nothing to expire, the newest version is another writer's: an append would report it as its own.
    Ok(if own { newest } else { table.clone() })
}

/// What an expiry run knows after it published a version.
struct Expired {
    /// How many snapshots went.
    snapshots: usize,
    /// How many of their files aren't in the table's store.
    outside: usize,
    /// What the kept snapshots use.
    kept: HashSet<String>,
}

/// The next version of `base` without the snapshots due to expire ([`expired_snapshots`]), if any,
/// after writing down the files only those use.
async fn without_expired(base: &Table, lists: &Mutex<RunLists>) -> Result<Option<Next<Expired>>> {
    let snapshots: Vec<SnapshotRef> = base.metadata().snapshots().cloned().collect();
    let time = |s: &SnapshotRef| SnapshotTime {
        id: s.snapshot_id(),
        sequence_number: s.sequence_number(),
        timestamp_ms: s.timestamp_ms(),
    };
    let times: Vec<SnapshotTime> = snapshots.iter().map(time).collect();
    let (current, referenced) = (base.metadata().current_snapshot_id(), referenced_snapshots(base.metadata())?);
    let now_ms = chrono::Utc::now().timestamp_millis();
    let ids = lock(lists).snapshots(expired_snapshots(base.contract(), &times, current, &referenced, now_ms));
    if ids.is_empty() {
        return Ok(None);
    }
    let replaced = replaced_at(base.metadata().history().iter().map(|l| (l.snapshot_id, l.timestamp_ms())));
    let split = split_expired(base.contract(), &ids, &replaced, now_ms);
    let (expired, remaining): (Vec<SnapshotRef>, Vec<SnapshotRef>) =
        snapshots.into_iter().partition(|s| ids.contains(&s.snapshot_id()));
    // What the kept snapshots use, read in full before anything changes: a file left out would be
    // deleted.
    let mut kept = reachable(base, &remaining, Missing::Error).await?;
    let (due, waiting): (Vec<_>, Vec<_>) = expired.into_iter().partition(|s| split.due.contains(&s.snapshot_id()));
    let storage = base.lake().storage();
    let mut outside = 0;
    let mut in_store = |files: HashSet<String>| -> HashSet<String> {
        let (ours, others): (HashSet<_>, HashSet<_>) = files.into_iter().partition(|f| storage.path(f).is_ok());
        outside += others.len();
        ours
    };
    let waiting = &reachable(base, &waiting, Missing::Skip).await? - &kept;
    let due = &(&reachable(base, &due, Missing::Skip).await? - &kept) - &waiting;
    let (due, waiting) = (in_store(due), in_store(waiting));
    let record = batch_ids::after_expiry(base, &ids, now_ms).await?;
    let changes = record_of_changes(base, base.metadata().current_snapshot(), &ids).await?;
    kept.extend(if record.replaces() {
        record.uri().map(str::to_string)
    } else {
        batch_ids::record_uri(base).cloned()
    });
    let replaced = Replaced { due, waiting, delete_after_ms: split.delete_after_ms, written: None };
    write_down(base, lists, replaced, &record).await?;
    // The snapshots to expire may be all that shows a rollback, or that another program changed rows.
    let mut properties = rolled_back(base, base.metadata().current_snapshot_id());
    properties.extend(changes);
    let next = base.next_metadata().remove_snapshots(&ids).set_properties(properties)?;
    let metadata = batch_ids::point_to(&record, next)?.build()?.metadata;
    // Expiry keeps the current snapshot, so its files stay the same.
    Ok(Some((metadata, base.known_files().cloned(), Expired { snapshots: ids.len(), outside, kept })))
}

/// Writes the lists of what an expiry of `base` takes out of use, which is `replaced` and the table's record of batch
/// ids, and then the `record` that comes in place of that one.
async fn write_down(base: &Table, lists: &Mutex<RunLists>, mut replaced: Replaced, record: &NextRecord) -> Result<()> {
    replaced.written = record.uri().map(str::to_string);
    replaced.record(batch_ids::record_uri(base).cloned().filter(|_| record.replaces()));
    // Finding all that can take a while, and lists are due some time after they are written.
    let (written_ms, unique) = (chrono::Utc::now().timestamp_millis(), || uuid::Uuid::new_v4().to_string());
    let new = lock(lists).add(replaced, written_ms, unique)?;
    for (uri, bytes) in new {
        base.lake().storage().write(&uri, bytes.into()).await?;
    }
    batch_ids::write(base, record).await
}

/// `next`, a version that another program made of `base`, with what Timelake's own expiry and rollback leave in the
/// table, if the program removed snapshots or went back to an earlier one: the ids of the batches, the state of the
/// ingestions, which snapshots are out of the history, and which rows the expired ones changed.
///
/// Of the files that are out of use, only those are listed for a later expiry that the program doesn't know. The others
/// are for the program to delete, or to keep.
pub(crate) async fn with_own_records(base: &Table, next: TableMetadata) -> Result<TableMetadata> {
    let (before, now) = (base.metadata(), &next);
    let gone: Vec<&SnapshotRef> =
        before.snapshots().filter(|s| now.snapshot_by_id(s.snapshot_id()).is_none()).collect();
    // The newest snapshot of `base` that is in the history from now on.
    let history = std::iter::successors(now.current_snapshot(), |s| {
        let parent = s.parent_snapshot_id()?;
        before.snapshot_by_id(parent).or_else(|| now.snapshot_by_id(parent))
    });
    let from = history.take(now.snapshots().count() + 1).find_map(|s| before.snapshot_by_id(s.snapshot_id()));
    let went_back = from.map(|s| s.snapshot_id()) != before.current_snapshot_id();
    if gone.is_empty() && !went_back {
        return Ok(next);
    }
    let new: Vec<&SnapshotRef> = now.snapshots().filter(|s| before.snapshot_by_id(s.snapshot_id()).is_none()).collect();
    let rolled_back = rolled_back_with(base, &new, now.current_snapshot_id());
    let mut builder = times::unwritten(now).set_properties(rolled_back)?;
    if let Some(from) = from.filter(|_| went_back) {
        builder = batch_ids::roll_back_state(base, builder, from)?;
    }
    if !gone.is_empty() {
        let ids: Vec<i64> = gone.iter().map(|s| s.snapshot_id()).collect();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let record = batch_ids::after_expiry(base, &ids, now_ms).await?;
        let kept: HashSet<&String> = now.snapshots().flat_map(own_files).collect();
        let waiting = gone.into_iter().flat_map(own_files).filter(|f| !kept.contains(f)).cloned().collect();
        let replaced = replaced_at(before.history().iter().map(|l| (l.snapshot_id, l.timestamp_ms())));
        let delete_after_ms = split_expired(base.contract(), &ids, &replaced, now_ms).delete_after_ms;
        let lists = Mutex::new(RunLists::new(base.location(), &base.id().table_uuid));
        let replaced = Replaced { waiting, delete_after_ms, ..Replaced::default() };
        write_down(base, &lists, replaced, &record).await?;
        builder = batch_ids::point_to(&record, builder)?.set_properties(record_of_changes(base, from, &ids).await?)?;
    }
    Ok(builder.build()?.metadata)
}

/// The files of a snapshot that only its summary names, in properties of Timelake's own.
fn own_files(snapshot: &SnapshotRef) -> impl Iterator<Item = &String> {
    let summary = &snapshot.summary().additional_properties;
    [summary::LAST_VALUE_INDEX, summary::BATCH_IDS].into_iter().filter_map(|name| summary.get(name))
}

/// Deletes what no snapshot uses any more: the files this run took out of use (`run`), those on the
/// lists of other runs that are due, and, if this run published `table`, whose snapshots use
/// `published`, old metadata files. What the newest version uses stays ([`in_use`]). If this run
/// published nothing, only its lists go ([`RunLists::superseded`]). Something that can't be deleted
/// doesn't keep the rest from going, up to [`MAX_FAILED_LISTS`]; the first error is returned at the
/// end.
async fn clean_up(
    table: &Table,
    published: Option<HashSet<String>>,
    mut run: RunLists,
    report: &mut MaintainReport,
) -> Result<()> {
    let mut failed = FirstError::default();
    let lists = failed.note(waiting_lists(table).await);
    let prune = published.is_some();
    if !prune {
        failed.note(table.lake().storage().delete_many(std::mem::take(&mut run).superseded()).await);
        if lists.is_empty() {
            return failed.into_result();
        }
    }
    // An error leaves everything: nothing is deleted unchecked, and a later run finds the lists.
    let (mut in_use, listed) = in_use(table, published).await?;
    let (due, done) = run.published(&mut in_use);
    failed.note(delete_listed(table, due, &done, &in_use, report).await);
    let mut failures = 0;
    for uri in lists {
        let result = delete_waiting(table, uri, &in_use, report).await;
        failures += usize::from(result.is_err());
        failed.note(result);
        if failures == MAX_FAILED_LISTS {
            break;
        }
    }
    if prune {
        report.objects_deleted += prune_metadata_files(table, &listed, &mut failed).await;
    }
    failed.into_result()
}

/// Deletes those of `files` that aren't `in_use`, then the `lists` that have them. A run cut short
/// before that leaves the lists for the next one.
async fn delete_listed(
    table: &Table,
    files: Vec<String>,
    lists: &[String],
    in_use: &InUse,
    report: &mut MaintainReport,
) -> Result<()> {
    let storage = table.lake().storage();
    let checked = in_use.check(files, |uri| storage.path(uri).is_ok());
    report.objects_kept += checked.kept;
    report.objects_outside += checked.outside;
    report.objects_deleted += storage.delete_many(checked.unused).await?;
    if checked.done {
        storage.delete_many(lists.to_vec()).await?;
    }
    Ok(())
}

/// Deletes the metadata files that [`Pruning`] says, of the versions `listed`, from `table`, which this run
/// committed. Each request goes out right after a look at the version committed: a drop deletes that too,
/// and one by Timelake 0.7.0 leaves the names to the next table. What stays leads up to the newest version: a
/// file that can't be read or deleted keeps those above it. The ones below still go, unlike after a manifest that
/// can't be read, since no other file depends on them. The error is noted in `failed`. Returns how many were deleted.
async fn prune_metadata_files(table: &Table, listed: &BTreeSet<u64>, failed: &mut FirstError<Error>) -> usize {
    let storage = table.lake().storage();
    let uri = |version| metadata_uri(table.location(), version);
    let mut pruning = Pruning::new(listed, table.version(), table.metadata().metadata_log().len());
    let owner = async |version| table.owner_of(&uri(version)).await;
    let mut owners = stream::iter(pruning.to_read().map(owner)).buffered(METADATA_READS);
    while let Some(owner) = owners.next().await {
        let more = match owner {
            Ok(owner) => pruning.read(owner),
            Err(e) => {
                failed.note::<()>(Err(e));
                pruning.failed()
            }
        };
        if !more {
            break;
        }
    }
    let pruned: Vec<String> = pruning.finish().into_iter().map(uri).collect();
    let mut deleted = 0;
    for files in pruned.chunks(PRUNED_AT_ONCE.min(storage.deletes_at_once())) {
        let done = match look(table).await {
            Ok(BaseFile::Gone) => break,
            Ok(BaseFile::There(_)) => storage.delete_once(files).await,
            Err(e) => Err(e),
        };
        if let Err(e) = done {
            failed.note::<()>(Err(e));
            break;
        }
        deleted += files.len();
    }
    deleted
}

/// The newest version of the table `table` is a version of, and every version listed. An error if
/// the table was dropped or replaced, or if it can't be told.
async fn newest(table: &Table) -> Result<(Table, BTreeSet<u64>)> {
    let (newest, listed) = find(table).await?;
    if newest == table.id() {
        return Ok((table.clone(), listed));
    }
    let loaded = table.lake().load_version(table.name(), newest.version).await?;
    if loaded.id() != newest {
        return Err(Error::Conflict(format!("{}: another table took its place just now", table.name())));
    }
    Ok((loaded, listed))
}

/// Every object the snapshots of `table` and of the newest version use, and the versions listed.
/// Asked right before deleting: `table` may have been outdated when this run committed
/// it. `committed`: what the snapshots of `table` use, if this run committed it. An error if it
/// can't be told: then nothing may be deleted.
///
/// A file that isn't in the answer doesn't come into use between this and its deletion:
/// - A commit's snapshot has files of the version it is built on, which are in the answer, and
///   files written for that commit, which no list names: they weren't in a snapshot yet. Nor does
///   one name those of a commit repeated because it first landed beside the table (#256): nothing
///   is published on top of that. (By 0.7.0 and older it is, and their expiry can delete them.)
/// - A rollback, a branch or a tag takes a snapshot the metadata has, and the answer covers every
///   one of those, not only the current. An expired snapshot isn't among them. A writer that still
///   has it finds the next version taken, and builds its change again on one without it.
async fn in_use(table: &Table, committed: Option<HashSet<String>>) -> Result<(InUse, BTreeSet<u64>)> {
    let (mut last, mut error) = (0, None);
    for _ in 0..MAX_ATTEMPTS {
        let (newest, listed) = newest(table).await?;
        if newest.version() == table.version()
            && let Some(newest) = committed
        {
            return Ok((InUse { newest, ..InUse::default() }, listed));
        }
        let snapshots: Vec<SnapshotRef> = newest.metadata().snapshots().cloned().collect();
        match reachable(&newest, &snapshots, Missing::Error).await {
            Ok(mut used) => {
                used.extend(batch_ids::record_uri(&newest).cloned());
                return Ok((InUse { newest: used, committed: committed.unwrap_or_default() }, listed));
            }
            // Another run expired those snapshots meanwhile: a newer version doesn't have them.
            Err(e @ Error::NotFound(_)) if newest.version() > last => (last, error) = (newest.version(), Some(e)),
            Err(e) => return Err(e),
        }
    }
    Err(error.unwrap_or_else(|| Error::Conflict(format!("{}: gave up after {MAX_ATTEMPTS} attempts", table.name()))))
}

/// The lists of files earlier expiries left for running queries ([`ExpiredFiles`]) whose time has
/// come. Asked for before [`in_use`], so the answer is newer than every list.
async fn waiting_lists(table: &Table) -> Result<Vec<String>> {
    let listed = table.lake().storage().list_prefix_all(&expired_files_prefix(table.location())).await?;
    let listed = listed.into_iter().map(|o| o.uri);
    Ok(due_lists(listed, chrono::Utc::now().timestamp_millis(), rand::random()))
}

/// Works through the list at `uri`, which another run left. A writer with an outdated version can
/// have listed files that are `in_use`. A list of another table stays.
async fn delete_waiting(table: &Table, uri: String, in_use: &InUse, report: &mut MaintainReport) -> Result<()> {
    // Another run took it, or it is there no more.
    let Some(bytes) = table.lake().storage().read_opt(&uri).await? else { return Ok(()) };
    let list = ExpiredFiles::from_json(&uri, &bytes)?;
    if list.table_uuid != table.id().table_uuid {
        // This run can't tell what of it is in use.
        return Ok(());
    }
    delete_listed(table, list.files, &[uri], in_use, report).await
}

/// The snapshots a branch or tag points at, read from the metadata as written (iceberg-rust has
/// no accessor for every ref).
fn referenced_snapshots(metadata: &TableMetadata) -> Result<HashSet<i64>> {
    let json = serde_json::to_value(metadata)?;
    let Some(serde_json::Value::Object(refs)) = json.get("refs") else { return Ok(HashSet::new()) };
    Ok(refs.values().filter_map(|r| r.get("snapshot-id")?.as_i64()).collect())
}

/// Every object (manifest lists, manifests, data files, last-value indexes) `snapshots` use. A
/// manifest list or manifest that isn't there is skipped or an error, as `missing` says.
async fn reachable(table: &Table, snapshots: &[SnapshotRef], missing: Missing) -> Result<HashSet<String>> {
    let lake = table.lake();
    let mut out = HashSet::new();
    for s in snapshots {
        out.insert(s.manifest_list().to_string());
        out.extend(own_files(s).cloned());
    }
    let version = table.metadata().format_version();
    let absent = |snapshot: i64, uri: &str| -> Result<()> {
        missing.check(snapshot, uri).map_err(|e| Error::NotFound(format!("{}: {e}", table.name())))
    };
    let lists = snapshots.iter().map(|s| async move {
        match lake.manifest_list(s.manifest_list(), version).await {
            Ok(list) => Ok(Some((s.snapshot_id(), list))),
            Err(e) if is_not_found(&e) => absent(s.snapshot_id(), s.manifest_list()).map(|()| None),
            Err(e) => Err(e),
        }
    });
    let lists: Vec<_> = futures::stream::iter(lists.collect::<Vec<_>>())
        .buffered(CONCURRENT_METADATA_READS)
        .try_collect::<Vec<_>>()
        .await?;
    let mut manifests = HashMap::new();
    for (snapshot, list) in lists.iter().flatten() {
        for manifest in list.iter() {
            out.insert(manifest.manifest_path.clone());
            manifests.entry(manifest.manifest_path.as_str()).or_insert((*snapshot, manifest));
        }
    }
    let loads: Vec<_> = manifests
        .into_values()
        .map(|(snapshot, m)| async move {
            match lake.manifest(m).await {
                Ok(entries) => Ok(Some(entries)),
                Err(e) if is_not_found(&e) => absent(snapshot, &m.manifest_path).map(|()| None),
                Err(e) => Err(e),
            }
        })
        .collect();
    let entries: Vec<_> = futures::stream::iter(loads).buffered(CONCURRENT_METADATA_READS).try_collect().await?;
    // Entries marked deleted only record a removal; the file itself is unreferenced.
    for e in entries.iter().flatten().flat_map(|es| es.iter()).filter(|e| e.status != ManifestStatus::Deleted) {
        out.insert(e.data_file.file_path().to_string());
    }
    Ok(out)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether `e` says an object isn't there, also as the cause of an error of the libraries that read files.
pub(crate) fn is_not_found(e: &Error) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = match e {
        Error::ObjectStore(e) => Some(e),
        Error::Parquet(e) => Some(e),
        Error::DataFusion(e) => Some(e),
        _ => None,
    };
    while let Some(e) = cause {
        if let Some(e) = e.downcast_ref::<Error>() {
            return is_not_found(e);
        }
        if matches!(e.downcast_ref(), Some(object_store::Error::NotFound { .. })) {
            return true;
        }
        cause = e.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use arrow::array::Float64Array;

    use super::*;
    use crate::append::AppendOptions;
    use timelake_format::maintain::MAX_FOREIGN_VERSIONS;
    use timelake_format::rows::sort_and_split;

    use crate::testing::commits::{devices, drop_without_a_marker, make_lists_due, recreate_with};
    use crate::testing::{Cut, FaultyStore, Op, T0, batch, faulty_lake, no_maintenance, opts, reopen, schema};
    use crate::{Lake, Session};

    /// A compaction whose new file fails to upload leaves no multipart upload open.
    #[tokio::test]
    async fn a_failed_compaction_aborts_its_upload() {
        let (lake, store) = crate::testing::faulty_lake_multipart();
        let mut o = opts();
        o.properties.insert(crate::property::ROW_GROUP_ROWS.into(), "100".into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..2 {
            let rows: Vec<(i64, i32, f64)> = (0..2000).map(|j: i32| (T0 + i, j, f64::from(j).sin())).collect();
            t = t.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
        }
        let before = store.paths().await;
        store.fail(crate::testing::Op::PutPart, "/data/");
        assert!(t.maintain(MaintainOptions::default()).await.is_err());
        assert_eq!(store.open_uploads(), 0);
        assert_eq!(store.paths().await, before);
    }

    /// The table can move on between the listing a run starts with and its commit, far enough that
    /// the commit lands where a version was deleted (#256). What the newest version uses is looked
    /// up again before anything is deleted.
    #[tokio::test]
    async fn an_expiry_on_an_outdated_version_keeps_files_in_use() {
        const DAY: i64 = 86_400_000_000;
        let (lake, store) = faulty_lake();
        let mut o = opts();
        for (property, value) in [
            (crate::property::MIN_SNAPSHOTS, "1"),
            (crate::property::MAX_SNAPSHOTS, "2"),
            (crate::property::EXPIRED_FILE_RETENTION, "off"),
        ] {
            o.properties.insert(property.into(), value.into());
        }
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let (mut outdated, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let mut busy = reopen(&store).table("iot.r").await.unwrap();
        for i in 0..30 {
            busy = busy.append(&[batch(&[(T0 + DAY + i, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        }
        let mut report = MaintainReport::default();
        expire(&busy, &mut report).await.unwrap();

        // The outdated writer replaces the file of the first append, and commits often enough that
        // only expired snapshots of its branch use that file. Its commits may be refused: then
        // there is nothing it could delete.
        for i in 1..5 {
            if let Ok((next, _)) = outdated.append(&[batch(&[(T0 + i, 1, 2.0)])], no_maintenance()).await {
                outdated = next;
            }
            if i == 2
                && let Ok(next) = compact(&outdated, &MaintainOptions::default(), &mut report).await
            {
                outdated = next;
            }
        }
        let _ = expire(&outdated, &mut report).await;
        crate::flush().await;
        let count = "SELECT count(*) AS n FROM iot.r WHERE value = 1";
        let answer = crate::testing::answer(&Session::new(reopen(&store)), count).await.unwrap();
        assert!(answer.contains("| 31 |"), "{answer}");
    }

    async fn values_of_device_1(lake: &Lake) -> Vec<f64> {
        let batches = Session::new(lake.clone()).sql("SELECT value FROM iot.r WHERE device = 1").await.unwrap();
        let batches = batches.collect().await.unwrap();
        batches
            .iter()
            .flat_map(|b| b.column(0).as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec())
            .collect()
    }

    /// Inline maintenance rewrites a partition whole once newer data has moved past it, even when
    /// the append didn't touch it; with `compact-cold-after = off` it leaves it to the size tiers.
    #[tokio::test]
    async fn cold_partitions_are_rewritten_whole() {
        const DAY: i64 = 86_400_000_000;
        for (setting, files_on_day_one) in [(None, 1), (Some("off"), 3)] {
            let (lake, _store) = faulty_lake();
            let mut o = opts();
            if let Some(v) = setting {
                o.properties.insert(crate::property::COMPACT_COLD_AFTER.into(), v.into());
            }
            let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            for i in 0..3 {
                t = t.append(&[batch(&[(T0 + i, 1, 1.0)])], AppendOptions::default()).await.unwrap().0;
            }
            assert_eq!(t.files().await.unwrap().len(), 3, "below compact-min-files: no tier merge");
            // Two days later: day one is cold, untouched by this append.
            let (t, _) = t.append(&[batch(&[(T0 + 2 * DAY, 1, 2.0)])], AppendOptions::default()).await.unwrap();
            let files = t.files().await.unwrap();
            let first = files.iter().map(|f| file_partition(&f.data_file)).min().unwrap();
            let on_day_one = files.iter().filter(|f| file_partition(&f.data_file) == first).count();
            assert_eq!(on_day_one, files_on_day_one, "{setting:?}");
        }
    }

    /// Late rows for a day that was merged wait in files of their own, while queries count rows that came twice once. The
    /// day is rewritten for them by `maintain`, or by an append each time with `compact-late-percent = off`.
    #[tokio::test]
    async fn late_rows_wait_beside_a_merged_day() {
        const DAY: i64 = 86_400_000_000;
        for (setting, files_on_day_one) in [(None, 3), (Some("off"), 1)] {
            let (lake, _store) = faulty_lake();
            let mut o = opts();
            if let Some(v) = setting {
                o.properties.insert(crate::property::COMPACT_LATE_PERCENT.into(), v.into());
            }
            let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            let day: Vec<_> =
                (0..20_000).map(|i| (T0 + i, 1, f64::from(i32::try_from(i * i % 9_973).unwrap()))).collect();
            t = t.append(&[batch(&day)], AppendOptions::default()).await.unwrap().0;
            t = t.append(&[batch(&[(T0 + 2 * DAY, 1, 2.0)])], AppendOptions::default()).await.unwrap().0;
            // A new value for a reading that is there, and a reading that isn't.
            for late in [(T0, 1, -1.0), (T0 + 30_000, 1, -2.0)] {
                t = t.append(&[batch(&[late])], AppendOptions::default()).await.unwrap().0;
            }
            let on_day_one = |files: &[crate::LiveEntry]| {
                let first = files.iter().map(|f| file_partition(&f.data_file)).min().unwrap();
                files.iter().filter(|f| file_partition(&f.data_file) == first).count()
            };
            assert_eq!(on_day_one(&t.files().await.unwrap()), files_on_day_one, "{setting:?}");
            for merged in [false, true] {
                if merged {
                    t = t.maintain(MaintainOptions::default()).await.unwrap().0;
                    assert_eq!(on_day_one(&t.files().await.unwrap()), 1, "{setting:?}");
                }
                let values = values_of_device_1(&lake).await;
                assert_eq!(values.len(), 20_002, "{setting:?}, merged: {merged}");
                assert_eq!(values.iter().filter(|v| **v < 0.0).sum::<f64>(), -3.0, "{setting:?}, merged: {merged}");
            }
        }
    }

    /// Tiered compaction merges files of a similar size. When a file of another size lies between
    /// them in commit order and rewrites a key, its newer value must still win.
    #[tokio::test]
    async fn compaction_keeps_the_latest_write_when_it_skips_a_file() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        // A bigger file (another size tier) with a newer value for device 1.
        let mut rows = vec![(T0, 1, 2.0)];
        rows.extend((1..200_000u32).map(|i| (T0 + i64::from(i), 2, f64::from(i.wrapping_mul(2_654_435_761)) / 3.0)));
        let (t, _) = t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0 + 1, 3, 3.0)])], no_maintenance()).await.unwrap();

        let tiered = MaintainOptions { tiered: true, expire: false, retention: false, ..MaintainOptions::default() };
        let (t, _) = t.maintain(tiered).await.unwrap();
        assert_eq!(values_of_device_1(&lake).await, [2.0]);
        let (t, _) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
        assert_eq!(t.files().await.unwrap().len(), 1);
        assert_eq!(values_of_device_1(&lake).await, [2.0]);
    }

    /// Compaction streams sorted files and sorts an unsorted one (another engine's, repeating a
    /// key) on its own first; the merged file is sorted, and the latest write of each key wins.
    #[tokio::test]
    async fn compaction_merges_sorted_and_unsorted_files() {
        use crate::testing::append_unsorted;

        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) =
            t.append(&[batch(&[(T0, 1, 1.0), (T0 + 2, 1, 1.0), (T0, 2, 1.0)])], no_maintenance()).await.unwrap();
        let day = sort_and_split(&t.schema(), t.contract(), &[batch(&[(T0, 1, 0.0)])], 0).unwrap()[0].0;
        let t = append_unsorted(&t, day, batch(&[(T0 + 2, 1, 2.0), (T0 + 1, 1, 2.0), (T0 + 2, 1, 3.0)])).await;
        let (t, _) = t.append(&[batch(&[(T0 + 1, 1, 4.0), (T0 + 3, 2, 4.0)])], no_maintenance()).await.unwrap();

        let (t, report) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
        assert_eq!((report.files_rewritten, report.files_written), (3, 1));
        assert_eq!((report.rows_rewritten, report.duplicates_removed), (8, 3));
        assert_eq!(t.files().await.unwrap().len(), 1);
        // The unsorted file's rows carry insertion time 0, so at T0 + 2 the first append's row is
        // the latest write; at T0 + 1 the last append's is.
        assert_eq!(values_of_device_1(&lake).await, [1.0, 4.0, 1.0]);
        let sql = "SELECT device, time FROM iot.r";
        let rows = Session::new(lake.clone()).sql(sql).await.unwrap().collect().await.unwrap();
        let devices: Vec<i32> = rows
            .iter()
            .flat_map(|b| b.column(0).as_any().downcast_ref::<arrow::array::Int32Array>().unwrap().values().to_vec())
            .collect();
        assert_eq!(devices, [1, 1, 1, 2, 2], "the merged file is sorted by series, then time");
    }
    fn compact_only() -> MaintainOptions {
        MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() }
    }

    /// `n` more files of a row each, from `T0 + from`.
    async fn small_files(t: &Table, from: i64, n: i64) -> Table {
        let mut t = t.clone();
        for i in from..from + n {
            t = t.append(&[batch(&[(T0 + i, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        t
    }

    /// Compaction planned against an old version still commits after an append: the files it
    /// replaces are all still there.
    #[tokio::test]
    async fn compaction_rebases_over_a_concurrent_append() {
        let (lake, store) = faulty_lake();
        let stale = small_files(&lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0, 2).await;
        let latest = small_files(&stale, 2, 1).await;
        let (after, report) = stale.maintain_this(compact_only()).await.unwrap();
        assert_eq!(report.files_rewritten, 2);
        assert_eq!(after.version(), latest.version() + 1);
        assert_eq!(after.files().await.unwrap().len(), 2);
        assert!(rows_with(&store, 1.0).await.contains("| 3 "));
    }

    /// A compaction whose files another one has replaced deletes what it wrote, and goes on with what is left, also if
    /// the files are gone from the store, and so is the list of them that it hasn't read (`unread`). If nothing is
    /// left, it changes nothing and returns the version it was given.
    #[tokio::test]
    async fn a_compaction_leaves_files_to_the_one_that_came_first() {
        for (kept, more, unread) in [
            ("1h", 0, false),
            ("1h", 2, false),
            ("off", 0, false),
            ("off", 2, false),
            ("off", 0, true),
            ("off", 2, true),
        ] {
            let (lake, store) = faulty_lake();
            let mut o = short_log();
            o.properties.insert(crate::property::EXPIRED_FILE_RETENTION.into(), kept.into());
            let mut t = small_files(&lake.create_table("iot.r", &schema(), o).await.unwrap(), 0, 4).await;
            if unread {
                t = reopen(&store).load_from(t.name(), t.version()).await.unwrap();
            }
            let inputs: Vec<_> = store.paths().await.into_iter().filter(|p| p.contains("/data/")).collect();
            let first = reopen(&store).table("iot.r").await.unwrap();
            let (first, report) = first.maintain(MaintainOptions::default()).await.unwrap();
            let left = store.paths().await.into_iter().filter(|p| inputs.contains(p)).count();
            assert_eq!((report.files_rewritten, left), (4, if kept == "off" { 0 } else { 4 }));
            let newest = small_files(&first, 4, more).await;
            let before = store.paths().await;

            let (after, report) = t.maintain_this(compact_only()).await.unwrap();
            crate::flush().await;
            if more == 0 {
                assert_eq!((after.version(), report.is_noop(), report.partitions_compacted), (t.version(), true, 0));
                assert_eq!(store.paths().await, before, "nothing of the lost run stays");
            } else {
                assert_eq!((after.version(), report.files_rewritten), (newest.version() + 1, 3), "{report:?}");
                assert_eq!((report.partitions_compacted, report.files_written, report.rows_rewritten), (1, 1, 6));
            }
            let count = rows_with(&store, 1.0).await;
            assert!(count.contains(&format!("| {} ", 4 + more)), "{count}");
        }
    }

    /// Maintains `t`, while another process is faster `lost` times: it merges the files of the plan, and adds two.
    async fn lose(
        store: &Arc<FaultyStore>,
        t: &Table,
        opts: MaintainOptions,
        lost: usize,
    ) -> Result<(Table, MaintainReport)> {
        let (t, mut held) = (t.clone(), store.hold(Op::Put, "/data/"));
        let run = tokio::spawn(async move { t.maintain_this(opts).await });
        for plan in 1..=lost {
            held.arrived().await;
            let other = reopen(store).table("iot.r").await.unwrap();
            let (other, report) = other.maintain(compact_only()).await.unwrap();
            assert!(report.files_rewritten > 1, "plan {plan}: {report:?}");
            small_files(&other, 10 * i64::try_from(plan).unwrap(), 2).await;
            if plan == lost {
                break;
            }
            std::mem::replace(&mut held, store.hold(Op::Put, "/data/")).release();
        }
        held.release();
        run.await.unwrap()
    }

    /// Others that replace the files of every plan end the run, after a few of them.
    #[tokio::test]
    async fn a_compaction_that_loses_every_race_gives_up() {
        let (lake, store) = faulty_lake();
        let t = small_files(&lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0, 2).await;
        let error = lose(&store, &t, compact_only(), MAX_PLANS).await.unwrap_err();
        assert!(matches!(&error, Error::Conflict(m) if m.contains("no longer in the table")), "{error}");
    }

    /// A table that is dropped while a run plans again ends the run, and the error says so. If another table has the
    /// name by then, the run doesn't go on there. Nothing of the run stays, and it deletes nothing that is there now.
    #[tokio::test]
    async fn a_table_dropped_while_a_run_plans_again_ends_it() {
        for (again, op) in [(false, Op::Get), (false, Op::Put), (true, Op::Get), (true, Op::Put)] {
            let (lake, store) = faulty_lake();
            let t = small_files(&lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0, 2).await;
            let mut first = store.hold(Op::Put, "/data/");
            let run = tokio::spawn(async move { t.maintain_this(MaintainOptions::default()).await });
            first.arrived().await;
            let other = reopen(&store).table("iot.r").await.unwrap();
            small_files(&other.maintain(compact_only()).await.unwrap().0, 10, 2).await;
            crate::flush().await;
            // It plans again, and reads the files that are there now, or has read them and writes.
            let mut second = store.hold(op, "/data/");
            first.release();
            second.arrived().await;
            if again {
                recreate_with(&store, opts(), 3).await;
            } else {
                reopen(&store).drop_table("iot.r").await.unwrap();
            }
            crate::flush().await;
            let before = store.paths().await;
            second.release();
            let error = run.await.unwrap().unwrap_err().to_string();
            crate::flush().await;
            let case = format!("again: {again}, at {op:?}: {error}");
            assert!(error.contains("the table was dropped"), "{case}");
            assert_eq!(error.contains("created again"), again, "{case}");
            assert_eq!(store.paths().await, before, "{case}");
            if again {
                assert_eq!(devices(&store).await, [200, 201, 202], "{case}");
            }
        }
    }

    /// Retention goes by the newest version's settings. If that is another table's by now, it leaves its rows alone.
    #[tokio::test]
    async fn retention_leaves_the_next_table_alone() {
        let (lake, store) = faulty_lake();
        let retaining = || {
            let mut o = opts();
            o.properties.insert(crate::property::RETENTION.into(), "30d".into());
            o
        };
        let t = small_files(&lake.create_table("iot.r", &schema(), retaining()).await.unwrap(), 0, 2).await;
        recreate_with(&store, retaining(), 3).await;
        let before = store.paths().await;
        let error = t.maintain_this(MaintainOptions::default()).await.unwrap_err().to_string();
        crate::flush().await;
        assert!(error.contains("the table was dropped and created again"), "{error}");
        assert_eq!(store.paths().await, before);
        assert_eq!(devices(&store).await, [200, 201, 202]);
    }

    /// What a run read for plans that it lost counts for its limit, so it ends there and leaves the rest to the next
    /// one.
    #[tokio::test]
    async fn the_limit_of_a_run_is_for_all_its_plans() {
        // The first plan has 2 files, and each later one 3: what the other process made of the last ones, and its new
        // ones.
        for (files, lost, read) in [(2, 1, 2), (4, 1, 2), (6, 2, 5), (100, 2, 8)] {
            let (lake, store) = faulty_lake();
            let t = small_files(&lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0, 2).await;
            let size = t.files().await.unwrap()[0].data_file.file_size_in_bytes();
            let limited = MaintainOptions { max_bytes: Some(files * size + size / 2), ..compact_only() };
            let (after, report) = lose(&store, &t, limited, lost).await.unwrap();
            let case = format!("at most {files} files, lost {lost}: {report:?}");
            assert_eq!(report.bytes_rewritten.div_ceil(size + size / 8), read, "{case}");
            if files == 100 {
                assert_eq!((report.files_rewritten, report.more_to_compact), (3, false), "{case}");
            } else {
                assert_eq!(
                    (after.version(), report.is_noop(), report.more_to_compact),
                    (t.version(), true, true),
                    "{case}"
                );
            }
        }
    }

    /// Two runs that drop the same partitions: the later one finds them gone, and counts nothing.
    #[tokio::test]
    async fn retention_leaves_partitions_to_the_run_that_came_first() {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(crate::property::RETENTION.into(), "30d".into());
        let t = small_files(&lake.create_table("iot.r", &schema(), o).await.unwrap(), 0, 2).await;
        let rows = t.files().await.unwrap().iter().map(|f| f.data_file.record_count()).sum();
        let options = || MaintainOptions { expire: false, ..MaintainOptions::default() };
        let mut held = store.hold(Op::Put, &metadata_uri("", t.version() + 1));
        let version = t.version();
        let run = tokio::spawn(async move { t.maintain_this(options()).await });
        held.arrived().await;
        let (_, first) = reopen(&store).table("iot.r").await.unwrap().maintain(options()).await.unwrap();
        assert_eq!((first.partitions_dropped, first.files_dropped, first.rows_dropped), (1, 2, rows));
        held.release();
        let (after, report) = run.await.unwrap().unwrap();
        assert_eq!((report.is_noop(), after.version()), (true, version), "{report:?}");
    }

    const DAY: i64 = 24 * 3_600_000_000;

    /// A table that keeps 7 days and has one row each of device 1, 20 days old, and of device 2, and the start of today.
    async fn keeps_a_week(lake: &Lake) -> (Table, i64) {
        let today = chrono::Utc::now().timestamp_micros().div_euclid(DAY) * DAY;
        let mut o = opts();
        o.properties.insert(crate::property::RETENTION.into(), "7d".into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let rows = batch(&[(today - 20 * DAY, 1, 1.0), (today, 2, 1.0)]);
        (t.append(&[rows], no_maintenance()).await.unwrap().0, today)
    }

    /// The devices that have rows, by the last-value index and by the files.
    async fn devices_by_index_and_files(t: &Table) -> [usize; 2] {
        let s = Session::new(t.lake().clone());
        let mut counts = [0; 2];
        for (count, on) in counts.iter_mut().zip([true, false]) {
            s.sql(&format!("SET timelake.last_value_index_queries = {on}")).await.unwrap().collect().await.unwrap();
            let found = s.sql_with_stats("SELECT DISTINCT device FROM iot.r").await.unwrap();
            assert_eq!(found.stats.scan.files == 0, on);
            *count = found.batches.iter().map(RecordBatch::num_rows).sum();
        }
        counts
    }

    /// If others append a row meanwhile that is as old as those that a retention drops, it goes, too. Otherwise the
    /// last-value index would lack its series, which has no other row.
    #[tokio::test]
    async fn retention_drops_old_rows_that_come_meanwhile() {
        let (lake, store) = faulty_lake();
        let (t, today) = keeps_a_week(&lake).await;
        let mut held = store.hold(Op::Put, &metadata_uri("", t.version() + 1));
        let options = MaintainOptions { compact: false, ..MaintainOptions::default() };
        let run = tokio::spawn(async move { t.maintain_this(options).await });
        held.arrived().await;
        let other = reopen(&store).table("iot.r").await.unwrap();
        other.append(&[batch(&[(today - 19 * DAY, 3, 1.0)])], no_maintenance()).await.unwrap();
        held.release();
        let (t, report) = run.await.unwrap().unwrap();
        assert_eq!((report.rows_dropped, report.index_built), (2, false));
        assert!(t.index_has_every_series());
        assert_eq!(devices_by_index_and_files(&t).await, [1, 1]);
    }

    /// A writer that commits such a row before each attempt doesn't end the run, which goes on with what comes after the
    /// retention.
    #[tokio::test]
    async fn retention_goes_on_while_old_rows_keep_coming() {
        let lost = MAX_PLANS as u64 + 4;
        let (lake, store) = faulty_lake();
        let (t, today) = keeps_a_week(&lake).await;
        let (first, rows) = (t.version() + 1, t.files().await.unwrap().len());
        let hold = |attempt: u64| store.hold(Op::Put, &metadata_uri("", first + attempt));
        let mut held = hold(0);
        let run = tokio::spawn(async move { t.maintain_this(MaintainOptions::default()).await });
        for attempt in 0..lost {
            held.arrived().await;
            let other = reopen(&store).table("iot.r").await.unwrap();
            let device = 10 + i32::try_from(attempt).unwrap();
            other.append(&[batch(&[(today - 19 * DAY, device, 1.0)])], no_maintenance()).await.unwrap();
            std::mem::replace(&mut held, hold(attempt + 1)).release();
        }
        held.arrived().await;
        held.release();
        let (t, report) = run.await.unwrap().unwrap();
        assert_eq!((report.rows_dropped, report.index_built, rows), (1 + lost, false, 2));
        assert_eq!(devices_by_index_and_files(&t).await, [1, 1]);
    }

    /// Retention keeps the index, whatever it leaves: the partition that the limit is in, rows of it that come late with
    /// every run, and rows that came too late after the last one.
    #[tokio::test]
    async fn retention_never_has_the_index_built_again() {
        let (lake, _store) = faulty_lake();
        let (mut t, today) = keeps_a_week(&lake).await;
        for device in 10..14 {
            let late = [(today - 7 * DAY, device, 1.0), (today - 9 * DAY, device + 10, 1.0)];
            t = t.append(&[batch(&late)], no_maintenance()).await.unwrap().0;
            let options = MaintainOptions { compact: false, ..MaintainOptions::default() };
            let report;
            (t, report) = t.maintain(options).await.unwrap();
            assert_eq!((report.partitions_dropped > 0, report.index_built, report.index_bytes_read), (true, false, 0));
            let series = usize::try_from(device - 8).unwrap();
            assert_eq!(devices_by_index_and_files(&t).await, [series; 2]);
        }
    }

    /// Retention that finds nothing to drop on the newest version returns the version it was given: an append reports
    /// it as its own.
    #[tokio::test]
    async fn retention_that_was_made_longer_returns_the_version_it_was_given() {
        let (lake, _store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(crate::property::RETENTION.into(), "30d".into());
        let t = small_files(&lake.create_table("iot.r", &schema(), o).await.unwrap(), 0, 1).await;
        t.set_properties(&[("retention", None)]).await.unwrap();
        let options = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
        let (after, report) = t.maintain_this(options).await.unwrap();
        assert_eq!((report.is_noop(), after.version()), (true, t.version()), "{report:?}");
    }

    fn expire_only() -> MaintainOptions {
        MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() }
    }

    /// A table that keeps one snapshot when expiry runs, and the files of the others for
    /// `expired_file_retention`, after `appends`.
    async fn expiring(lake: &Lake, expired_file_retention: &str, appends: i64) -> Table {
        let mut o = opts();
        o.properties.insert(crate::property::MIN_SNAPSHOTS.into(), "1".into());
        o.properties.insert(crate::property::MAX_SNAPSHOTS.into(), "1".into());
        o.properties.insert(crate::property::EXPIRED_FILE_RETENTION.into(), expired_file_retention.into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..appends {
            t = t.append(&[batch(&[(T0 + i, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        t
    }

    /// Without knowing which rows are duplicates, nothing is rewritten. Snapshots still expire, and
    /// the files on the lists of earlier runs go.
    #[tokio::test]
    async fn snapshots_expire_although_the_key_is_unknown() {
        let (lake, _store) = faulty_lake();
        let t = expiring(&lake, "1h", 3).await;
        let changed = [(crate::property::SERIES_KEY.to_string(), "value".to_string())];
        let mut t = crate::testing::write_properties(&t, &changed, &[]).await.unwrap();
        for waiting in [true, false] {
            let why = t.maintain(MaintainOptions::default()).await.unwrap_err().to_string();
            assert!(why.contains("timelake.series-key names \"value\""), "{why}");
            t = lake.table("iot.r").await.unwrap();
            assert_eq!(t.metadata().snapshots().count(), 1);
            assert_eq!(!leftovers(&lake).await.is_empty(), waiting);
            assert_eq!(t.files().await.unwrap().len(), 3, "nothing is compacted");
            make_lists_due(&lake, t.location()).await;
        }
        let back = [(crate::property::SERIES_KEY.to_string(), "device".to_string())];
        crate::testing::write_properties(&t, &back, &[]).await.unwrap();
        let rows = "SELECT count(*) AS rows FROM iot.r";
        let rows = crate::testing::answer(&Session::new(lake), rows).await.unwrap();
        assert!(rows.contains("| 3 "), "{rows}");
    }

    /// What of `iot.r` nothing uses: neither a snapshot nor a reader looking for the newest version.
    async fn leftovers(lake: &Lake) -> Vec<String> {
        let t = lake.table("iot.r").await.unwrap();
        let snapshots: Vec<SnapshotRef> = t.metadata().snapshots().cloned().collect();
        let used = reachable(&t, &snapshots, Missing::Error).await.unwrap();
        let known = |uri: &String| {
            timelake_format::layout::metadata_version(uri).is_some()
                || uri.ends_with("/version-hint.text")
                || uri.ends_with("/timelake-head")
        };
        let objects = lake.storage().list(t.location()).await.unwrap().into_iter().map(|o| o.uri);
        objects.filter(|uri| !known(uri) && !used.contains(uri)).collect()
    }

    /// Commits a version of `t` in which its snapshots were made two hours earlier.
    async fn age_snapshots(t: &Table) {
        let mut metadata = serde_json::to_value(t.metadata()).unwrap();
        for list in ["snapshots", "snapshot-log"] {
            for entry in metadata[list].as_array_mut().unwrap() {
                entry["timestamp-ms"] = (entry["timestamp-ms"].as_i64().unwrap() - 2 * 3_600_000).into();
            }
        }
        let next = serde_json::to_vec(&metadata).unwrap();
        t.lake().storage().write(&metadata_uri(t.location(), t.version() + 1), next.into()).await.unwrap();
    }

    /// The versions of `iot.r` whose metadata file is there.
    async fn metadata_versions(store: &crate::testing::FaultyStore) -> Vec<u64> {
        let paths = store.paths().await.into_iter().filter(|path| path.contains("/iot/r/"));
        let mut versions: Vec<u64> =
            paths.filter_map(|path| timelake_format::layout::metadata_version(&path)).collect();
        versions.sort_unstable();
        versions
    }

    /// An expiry can fail, or be cut short, at any request, also when the request took effect and
    /// only its answer was lost (an unknown commit among them). What the table uses stays, and later
    /// runs delete everything else. The files of some snapshots are due in that run, those of others
    /// wait, and metadata files are old enough to go.
    #[tokio::test]
    async fn an_expiry_cut_short_anywhere_leaves_nothing_behind() {
        let (lake, saved) = faulty_lake();
        let t = expiring(&lake, "1h", 3).await;
        let log = ("write.metadata.previous-versions-max", Some("2"));
        let t = t.set_properties(&[log]).await.unwrap();
        let (t, _) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
        crate::flush().await;
        age_snapshots(&t).await;
        let mut t = reopen(&saved).table("iot.r").await.unwrap();
        for i in 10..12 {
            t = t.append(&[batch(&[(T0 + i, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        for (takes_effect, stays_down) in [(false, false), (true, false), (false, true), (true, true)] {
            for request in 1.. {
                let case = format!("request {request}, takes effect: {takes_effect}, stays down: {stays_down}");
                let store = saved.fork();
                let t = reopen(&store).table("iot.r").await.unwrap();
                store.cut(Some(Cut { request, takes_effect, stays_down }));
                let result = t.maintain(expire_only()).await;
                crate::flush().await;
                let made = store.requests();
                store.cut(None);
                let rows = "SELECT count(*) AS rows FROM iot.r";
                let count = crate::testing::answer(&Session::new(reopen(&store)), rows).await.unwrap();
                assert!(count.contains("| 5 "), "{case}: {count}");
                if made < request {
                    let report = result.unwrap().1;
                    assert!(report.objects_deleted > 0 && report.objects_waiting > 0, "due and waiting: {report:?}");
                    assert!(request > 15, "{made} requests");
                    assert_eq!(metadata_versions(&store).await.len(), 4);
                    break;
                }
                // Those left lead up to the newest version.
                let there = metadata_versions(&store).await;
                assert!(there.len() >= 4 && there.windows(2).all(|two| two[0] + 1 == two[1]), "{case}: {there:?}");
                // One to commit if that failed, one for its lists.
                for _ in 0..2 {
                    make_lists_due(&reopen(&store), t.location()).await;
                    let t = reopen(&store).table("iot.r").await.unwrap();
                    t.maintain(expire_only()).await.unwrap_or_else(|e| panic!("{case}: {e}"));
                    crate::flush().await;
                }
                assert_eq!(leftovers(&reopen(&store)).await, Vec::<String>::new(), "{case}");
                let count = crate::testing::answer(&Session::new(reopen(&store)), rows).await.unwrap();
                assert!(count.contains("| 5 "), "{case}: {count}");
            }
        }
    }

    /// A table with a metadata log of 2 entries that expires all but its newest snapshot, so that
    /// expiry at version V deletes the metadata files below V - 3.
    fn short_log() -> crate::TableOptions {
        let mut o = opts();
        o.properties.insert(crate::property::MIN_SNAPSHOTS.into(), "1".into());
        o.properties.insert(crate::property::MAX_SNAPSHOTS.into(), "1".into());
        o.properties.insert(crate::property::EXPIRED_FILE_RETENTION.into(), "off".into());
        o.properties.insert("write.metadata.previous-versions-max".into(), "2".into());
        o
    }

    /// Creates `iot.r` as [`short_log`] says, with one append of `value` per version after the first.
    async fn table_of(lake: &Lake, value: f64, appends: i64) -> Table {
        let mut t = lake.create_table("iot.r", &schema(), short_log()).await.unwrap();
        for i in 0..appends {
            t = t.append(&[batch(&[(T0 + i, 1, value)])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        t
    }

    async fn rows_with(store: &Arc<crate::testing::FaultyStore>, value: f64) -> String {
        let sql = format!("SELECT count(*) AS rows FROM iot.r WHERE value = {value}");
        crate::testing::answer(&Session::new(reopen(store)), &sql).await.unwrap_or_else(|e| e.to_string())
    }

    /// An append whose inline expiry comes too late, since another writer's took the same snapshots,
    /// reports the version it made itself, and not the other writer's.
    #[tokio::test]
    async fn an_append_reports_its_own_version_when_another_expires_first() {
        let (lake, store) = faulty_lake();
        let mut o = short_log();
        o.properties.insert(crate::property::COMPACT_MIN_FILES.into(), "1000".into());
        o.properties.insert(crate::property::AUTO_MAINTAIN_BY.into(), "every-append".into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..20 {
            t = t.append(&[batch(&[(T0 + i, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        let (one, other) = (reopen(&store).table("iot.r").await.unwrap(), reopen(&store).table("iot.r").await.unwrap());
        let made = t.version() + 1;
        let mut held = store.hold(Op::Put, &metadata_uri("", made + 1));
        let append = async move { one.append(&[batch(&[(T0 + 30, 1, 1.0)])], crate::AppendOptions::default()).await };
        let append = tokio::spawn(append);
        held.arrived().await;
        let (other, result) =
            other.append(&[batch(&[(T0 + 31, 1, 1.0)])], crate::AppendOptions::default()).await.unwrap();
        assert_eq!((result.commit.version, other.version()), (made + 1, made + 2), "an append and an expiry");
        held.release();
        let (one, result) = append.await.unwrap().unwrap();
        assert_eq!((result.commit.version, one.version()), (made, made), "{result:?}");
    }

    /// The bytes of a list of `files` of `t` whose time has come.
    fn due_list(t: &Table, files: Vec<String>) -> Vec<u8> {
        ExpiredFiles { table_uuid: t.id().table_uuid, delete_after_ms: 1, files }.to_json().unwrap()
    }

    /// #293: an expiry is held at each of its requests in turn while the table is dropped and created
    /// again, with fewer and with more versions than the old one. The new table keeps all its files
    /// and rows. Without a marker, that isn't so if the request held is the one that deletes metadata
    /// files: nothing can call that back.
    #[tokio::test]
    async fn an_expiry_deletes_nothing_of_a_table_created_meanwhile() {
        let (lake, saved) = faulty_lake();
        table_of(&lake, 1.0, 6).await;
        let made = {
            let store = saved.fork();
            let old = reopen(&store).table("iot.r").await.unwrap();
            store.cut(None);
            old.maintain(expire_only()).await.unwrap();
            store.requests()
        };
        for (appends, marked) in [0, 3, 12].into_iter().flat_map(|n| [(n, true), (n, false)]) {
            let mut too_late = 0;
            for request in 1.. {
                if request > made {
                    assert!(made > 15 && too_late > 0, "{made} requests, {too_late} of them delete metadata");
                    break;
                }
                let store = saved.fork();
                let old = reopen(&store).table("iot.r").await.unwrap();
                let mut held = store.hold_request(request);
                let expiry = tokio::spawn(async move { old.maintain(expire_only()).await.map(|(_, report)| report) });
                let (op, path) = held.arrived().await;
                if marked {
                    reopen(&store).drop_table("iot.r").await.unwrap();
                } else {
                    drop_without_a_marker(&reopen(&store)).await;
                }
                let new = table_of(&reopen(&store), 2.0, appends).await;
                let before = new.lake().storage().list(new.location()).await.unwrap();
                held.release();
                let _ = expiry.await.unwrap();
                crate::flush().await;
                if op == Op::Delete && timelake_format::layout::metadata_version(&path).is_some() {
                    too_late += 1;
                    if !marked {
                        continue;
                    }
                }
                let case = format!("{appends} appends, marked: {marked}, held at request {request}: {op:?} {path}");
                let count = rows_with(&store, 2.0).await;
                assert!(count.contains(&format!("| {appends} ")), "{case}: {count}");
                for o in before {
                    assert!(new.lake().storage().exists(&o.uri).await.unwrap(), "{case}: {}", o.uri);
                }
            }
        }
    }

    /// Runs an expiry of a table of 6 appends, and an append by another writer right after the commit. Returns the
    /// store and the expiry's result. No request to read `unreadable` gets through, and after the append no request
    /// to read a manifest, if `then`.
    async fn expiry_with_unreadable(
        saved: &Arc<FaultyStore>,
        unreadable: Option<&str>,
        then: bool,
    ) -> (Arc<FaultyStore>, Result<MaintainReport>) {
        let store = saved.fork();
        let old = reopen(&store).table("iot.r").await.unwrap();
        if let Some(path) = unreadable {
            store.fail(Op::Get, path);
        }
        let committed = metadata_uri("", old.version() + 1);
        let mut held = store.hold(Op::List, "iot/r/metadata");
        let mut expiry = tokio::spawn(async move { old.maintain(expire_only()).await.map(|(_, report)| report) });
        loop {
            tokio::select! {
                result = &mut expiry => return (store, result.unwrap()),
                _ = held.arrived() => {
                    let there = store.paths().await.iter().any(|path| path.ends_with(&committed));
                    if there {
                        let newest = reopen(&store).table("iot.r").await.unwrap();
                        newest.append(&[batch(&[(T0 + 6, 1, 1.0)])], no_maintenance()).await.unwrap();
                        crate::flush().await;
                        if then {
                            store.fail(Op::Get, ".avro");
                        }
                    }
                    let next = if there { None } else { Some(store.hold(Op::List, "iot/r/metadata")) };
                    held.release();
                    let Some(next) = next else { return (store, expiry.await.unwrap()) };
                    held = next;
                }
            }
        }
    }

    /// A manifest list or manifest that can't be read ends an expiry before it deletes anything, though it reads
    /// several at a time: those of its own version before it commits, and, if another writer has committed since,
    /// those of the newest version after.
    #[tokio::test]
    async fn an_expiry_that_fails_to_read_deletes_nothing() {
        let (lake, saved) = faulty_lake();
        table_of(&lake, 1.0, 6).await;
        let (store, result) = expiry_with_unreadable(&saved, None, false).await;
        assert!(result.unwrap().objects_deleted > 0 && !store.deleted().is_empty());
        let there = saved.paths().await;
        let manifests: Vec<_> = there.iter().filter(|path| path.contains(".avro")).collect();
        assert!(manifests.len() > 5, "{manifests:?}");
        for path in &manifests {
            let (store, result) = expiry_with_unreadable(&saved, Some(path), false).await;
            assert!(result.is_err(), "{path}: {result:?}");
            assert_eq!(store.deleted(), Vec::<String>::new(), "{path}");
        }
        let (store, result) = expiry_with_unreadable(&saved, None, true).await;
        assert!(result.is_err(), "{result:?}");
        assert_eq!(store.deleted(), Vec::<String>::new());
        let committed = store.paths().await.into_iter().any(|path| path.ends_with(&metadata_uri("", 9)));
        assert!(committed, "it failed after its commit");
    }

    /// Writes the metadata file of version `from` as those of the versions `to`.
    async fn copy_version(t: &Table, from: u64, to: std::ops::RangeInclusive<u64>) {
        let file = t.lake().storage().read(&metadata_uri(t.location(), from)).await.unwrap();
        for version in to {
            t.lake().storage().write(&metadata_uri(t.location(), version), file.clone()).await.unwrap();
        }
    }

    /// Each request to delete metadata files goes out only while the table is there: one that was dropped
    /// without a marker and created again during the first keeps the files the second would name. On S3 a
    /// request deletes 250, and where each file takes its own, they go one after the other. So it is on a
    /// store that gives no `ETag`s.
    #[tokio::test]
    async fn a_drop_between_two_deletes_ends_the_pruning() {
        for (base, at_once, e_tags) in [("s3://test", 250, true), ("s3://test", 250, false), ("gs://test", 1, true)] {
            let store = Arc::new(crate::testing::FaultyStore::default());
            if !e_tags {
                store.forget_e_tags();
            }
            let open = || {
                let storage = crate::storage::Storage::from_store(store.clone(), base);
                Lake::with_storage(storage, &format!("{base}/wh"))
            };
            let t = table_of(&open(), 1.0, 3).await;
            // As if it had 600 versions.
            copy_version(&t, 3, 5..=599).await;
            copy_version(&t, 4, 600..=600).await;
            let old = open().table("iot.r").await.unwrap();
            assert_eq!(old.version(), 600);
            let mut held = store.hold(Op::Delete, &metadata_uri("", at_once));
            let expiry = tokio::spawn(async move { old.maintain(expire_only()).await.map(|(_, report)| report) });
            held.arrived().await;
            let lake = open();
            // The oldest go first: a process on an old version finds the way to the newest.
            for version in at_once + 1..=600 {
                let uri = metadata_uri(&format!("{base}/wh/iot/r"), version);
                assert!(lake.storage().exists(&uri).await.unwrap(), "{base}, v{version}");
            }
            drop_without_a_marker(&lake).await;
            let new = table_of(&lake, 2.0, 3).await;
            let next = at_once + 1..=at_once + 10;
            copy_version(&new, 4, next.clone()).await;
            held.release();
            expiry.await.unwrap().unwrap();
            for version in next {
                let uri = metadata_uri(new.location(), version);
                assert!(lake.storage().exists(&uri).await.unwrap(), "{base}, v{version}, ETags: {e_tags}");
            }
        }
    }

    /// #313: a metadata file that can't be read or deleted, whatever the reason, keeps those above
    /// it, so what stays leads up to the newest version. Those below it go. The run reports the
    /// error and has done everything else, and once the file can be, the rest goes too.
    #[tokio::test]
    async fn a_metadata_file_that_cannot_go_keeps_those_above_it() {
        for op in [Op::Get, Op::Delete] {
            let (lake, store) = faulty_lake();
            table_of(&lake, 1.0, 11).await;
            let bad = reopen(&store).table("iot.r").await.unwrap();
            store.fail(op, "/v5.metadata.json");
            let error = bad.maintain(expire_only()).await.unwrap_err();
            assert!(error.to_string().contains("/v5.metadata.json"), "{op:?}: {error}");
            crate::flush().await;
            assert_eq!(metadata_versions(&store).await, (5..=13).collect::<Vec<_>>(), "{op:?}");
            let count = rows_with(&store, 1.0).await;
            assert!(count.contains("| 11 "), "{op:?}: {count}");
            store.heal();
            let t = reopen(&store).table("iot.r").await.unwrap();
            let t = t.append(&[batch(&[(T0 + 20, 1, 1.0)])], no_maintenance()).await.unwrap().0;
            t.maintain(expire_only()).await.unwrap();
            crate::flush().await;
            assert_eq!(metadata_versions(&store).await, (12..=15).collect::<Vec<_>>(), "{op:?}");
        }
    }

    /// The same while the table is dropped and created again. The drop can't delete the file either. What
    /// stays of the old table is below the marker, nothing of the new one goes, and once the file can be
    /// deleted, the new one's expiry deletes the rest.
    #[tokio::test]
    async fn a_metadata_file_that_cannot_go_while_the_table_is_created_again() {
        for op in [Op::Get, Op::Delete] {
            let (lake, store) = faulty_lake();
            assert_eq!(table_of(&lake, 1.0, 11).await.version(), 12);
            let old = reopen(&store).table("iot.r").await.unwrap();
            store.fail(op, "/v5.metadata.json");
            let mut held = store.hold(Op::Delete, "/v3.metadata.json");
            let expiry = tokio::spawn(async move { old.maintain(expire_only()).await.map(|(_, report)| report) });
            held.arrived().await;
            let dropped = reopen(&store).drop_table("iot.r").await;
            assert_eq!(dropped.is_err(), op == Op::Delete, "{dropped:?}");
            // The drop deletes in groups of ten, and ends with the one that has the file: v3 to v12, as the
            // expiry has deleted those before. The marker is v14.
            let left = if op == Op::Delete { vec![5, 13, 14] } else { vec![14] };
            let new = table_of(&reopen(&store), 2.0, 4).await;
            let with =
                |versions: std::ops::RangeInclusive<u64>| left.iter().copied().chain(versions).collect::<Vec<_>>();
            assert_eq!(metadata_versions(&store).await, with(15..=19), "{op:?}");
            let before = new.lake().storage().list(new.location()).await.unwrap();
            held.release();
            let error = expiry.await.unwrap().unwrap_err();
            assert!(error.to_string().contains("/v5.metadata.json"), "{op:?}: {error}");
            crate::flush().await;
            for o in before {
                assert!(new.lake().storage().exists(&o.uri).await.unwrap(), "{op:?}: {}", o.uri);
            }

            let expired = reopen(&store).table("iot.r").await.unwrap().maintain(expire_only()).await;
            crate::flush().await;
            assert_eq!(expired.is_err(), op == Op::Delete, "{expired:?}");
            let kept = if op == Op::Delete { with(15..=20) } else { with(17..=20) };
            assert_eq!(metadata_versions(&store).await, kept, "{op:?}");
            store.heal();
            let t = reopen(&store).table("iot.r").await.unwrap();
            let t = t.append(&[batch(&[(T0 + 20, 1, 2.0)])], no_maintenance()).await.unwrap().0;
            t.maintain(expire_only()).await.unwrap();
            crate::flush().await;
            assert_eq!(metadata_versions(&store).await, [14, 19, 20, 21, 22], "{op:?}");
            let count = rows_with(&store, 2.0).await;
            assert!(count.contains("| 5 "), "{op:?}: {count}");
        }
    }

    /// Expiry reads the start of each metadata file it deletes, and the whole of one that doesn't
    /// say whose it is there. A store without `ETag`s makes no difference. It reads a number of
    /// other tables' files and leaves the rest of them, and deletes its own above them.
    #[tokio::test]
    async fn every_metadata_file_is_read_before_it_is_deleted() {
        for e_tags in [true, false] {
            let (lake, store) = faulty_lake();
            let other = lake.create_table("iot.other", &schema(), opts()).await.unwrap();
            let t = table_of(&lake, 1.0, 3).await;
            copy_version(&t, 3, 5..=399).await;
            copy_version(&t, 4, 400..=400).await;
            // One with its keys in another order, as the shared writer writes them.
            let uri = |version| metadata_uri(t.location(), version);
            let sorted: std::collections::BTreeMap<String, serde_json::Value> =
                serde_json::from_slice(&lake.storage().read(&uri(3)).await.unwrap()).unwrap();
            let sorted = serde_json::to_vec(&sorted).unwrap();
            assert_eq!(timelake_format::commit::table_uuid_in(&sorted[..1024]), None);
            lake.storage().write(&uri(390), sorted.into()).await.unwrap();
            let foreign = lake.storage().read(&metadata_uri(other.location(), 1)).await.unwrap();
            for version in 1..=250 {
                lake.storage().write(&uri(version), foreign.clone()).await.unwrap();
            }
            if !e_tags {
                store.forget_e_tags();
            }
            let t = reopen(&store).table("iot.r").await.unwrap();
            let before = store.read().len();
            t.maintain(expire_only()).await.unwrap();
            let versions = |paths: Vec<String>| -> Vec<u64> {
                paths.iter().filter_map(|path| timelake_format::layout::metadata_version(path)).collect()
            };
            let paths = store.paths().await.into_iter().filter(|path| path.contains("/iot/r/"));
            let mut there = versions(paths.collect());
            there.sort_unstable();
            assert_eq!(there, (1..=250).chain(398..=401).collect::<Vec<_>>(), "ETags: {e_tags}");
            let read = versions(store.read()[before..].to_vec());
            assert!((251..398).all(|v| read.contains(&v)), "{read:?}");
            assert_eq!(read.iter().filter(|&&v| v == 390).count(), 2, "its start, then all of it");
            let others = read.iter().filter(|&&v| v <= 250).count();
            assert!((100..=MAX_FOREIGN_VERSIONS + METADATA_READS).contains(&others), "{others} of the other table");
        }
    }

    /// The snapshots of a listed version are gone when another run expired them since: a newer
    /// version doesn't have them. But a run doesn't look for ever.
    #[tokio::test]
    async fn the_check_looks_again_when_the_newest_version_moved_on() {
        for (listings, deletes) in [(vec![6, 6], true), ([vec![6], (6..20).collect()].concat(), false)] {
            let (lake, store) = faulty_lake();
            let t = expiring(&lake, "off", 20).await;
            let expired = t.maintain(expire_only()).await.unwrap().1;
            assert!(expired.snapshots_expired == 19 && expired.objects_deleted > 19, "{expired:?}");
            crate::flush().await;
            let unused = format!("{}/data/unused.parquet", t.location());
            lake.storage().write(&unused, vec![0u8].into()).await.unwrap();
            let list = due_list(&t, vec![unused.clone()]);
            let uri = timelake_format::layout::expired_files_uri(t.location(), 1, "u");
            lake.storage().write(&uri, list.into()).await.unwrap();

            let lake = reopen(&store);
            let v2 = lake.storage().read(&metadata_uri(t.location(), 2)).await.unwrap();
            let (name, location) = (t.name().clone(), t.location().to_string());
            let outdated = Table::new(lake, name, location, 2, serde_json::from_slice(&v2).unwrap()).unwrap();
            store.list_as_at(listings);
            let mut report = MaintainReport::default();
            let result = clean_up(&outdated, None, RunLists::default(), &mut report).await;
            assert_eq!(result.is_ok(), deletes, "{result:?}");
            assert_eq!(report.objects_deleted, usize::from(deletes));
            assert_eq!(t.lake().storage().exists(&unused).await.unwrap(), !deletes);
        }
    }

    /// An expiry looks for the files of a snapshot whose manifest list an earlier one deleted, while a query of the same
    /// process waits for that list. The list counts as absent all the same, whoever of the two began to read it.
    #[tokio::test]
    async fn an_expiry_that_reads_a_deleted_list_together_with_a_query() {
        for expiry_first in [true, false] {
            let (lake, store) = faulty_lake();
            let t = expiring(&lake, "off", 2).await;
            let snapshot = t.metadata().snapshots().next().unwrap().clone();
            let list = snapshot.manifest_list().to_string();
            lake.storage().delete_many(vec![list.clone()]).await.unwrap();
            crate::flush().await;

            let t = reopen(&store).table("iot.r").await.unwrap();
            let mut held = store.hold(Op::Get, list.rsplit('/').next().unwrap());
            let snapshots = [snapshot];
            let reachable = reachable(&t, &snapshots, Missing::Skip);
            let read = t.lake().manifest_list(&list, t.metadata().format_version());
            let both_wait = async {
                held.arrived().await;
                while t.lake().caches().loading.manifest_lists.waiting(&list) < 2 {
                    tokio::task::yield_now().await;
                }
                held.release();
            };
            let (found, read) = if expiry_first {
                let (found, read, ()) = tokio::join!(biased; reachable, read, both_wait);
                (found, read)
            } else {
                let (read, found, ()) = tokio::join!(biased; read, reachable, both_wait);
                (found, read)
            };
            assert!(read.is_err_and(|e| is_not_found(&e)), "the expiry first: {expiry_first}");
            assert!(found.unwrap().contains(&list), "the expiry first: {expiry_first}");
        }
    }

    /// A file on a due list that only the version this run published uses stays, and so does the
    /// list, which may be the only thing that knows it. The next run deletes both.
    #[tokio::test]
    async fn a_list_stays_while_the_version_just_published_uses_its_files() {
        let (lake, store) = faulty_lake();
        let published = expiring(&lake, "off", 3).await;
        let snapshots: Vec<SnapshotRef> = published.metadata().snapshots().cloned().collect();
        let used = reachable(&published, &snapshots, Missing::Error).await.unwrap();
        let replaced: Vec<String> =
            published.files().await.unwrap().iter().map(|e| e.data_file.file_path().to_string()).collect();
        // Another writer went on from there, compacted, and expired that version's snapshots.
        let other = reopen(&store).table("iot.r").await.unwrap();
        other.maintain(MaintainOptions::default()).await.unwrap();
        crate::flush().await;
        for file in &replaced {
            lake.storage().write(file, vec![0u8].into()).await.unwrap();
        }
        let list = due_list(&published, replaced.clone());
        let uri = timelake_format::layout::expired_files_uri(published.location(), 1, "u");
        lake.storage().write(&uri, list.into()).await.unwrap();

        let mut report = MaintainReport::default();
        clean_up(&published, Some(used), RunLists::default(), &mut report).await.unwrap();
        assert_eq!(report.objects_kept, replaced.len(), "{report:?}");
        for uri in replaced.iter().chain([&uri]) {
            assert!(lake.storage().exists(uri).await.unwrap(), "{uri}");
        }
        reopen(&store).table("iot.r").await.unwrap().maintain(expire_only()).await.unwrap();
        for uri in replaced.iter().chain([&uri]) {
            assert!(!lake.storage().exists(uri).await.unwrap(), "{uri}");
        }
    }
    /// Of two expiries that find the same snapshots, one publishes, and only its list is left.
    #[tokio::test]
    async fn an_expiry_that_loses_the_race_takes_its_lists_back() {
        let (lake, store) = faulty_lake();
        let t = expiring(&lake, "1h", 3).await;
        let (a, b) = (reopen(&store).table("iot.r").await.unwrap(), reopen(&store).table("iot.r").await.unwrap());
        store.set_latency(std::time::Duration::from_millis(1));
        let (a, b) = tokio::join!(a.maintain(expire_only()), b.maintain(expire_only()));
        crate::flush().await;
        let reports = [a.unwrap().1, b.unwrap().1];
        let mut expired = reports.each_ref().map(|r| (r.snapshots_expired, r.objects_waiting > 0));
        expired.sort_unstable();
        assert_eq!(expired, [(0, false), (2, true)], "{reports:?}");
        let list = |p: &String| p.contains("/timelake-expired-");
        assert_eq!(store.paths().await.iter().filter(|p| list(p)).count(), 1);
        assert_eq!(store.deleted().iter().filter(|p| list(p)).count(), 1, "the loser had written one");
        make_lists_due(&lake, t.location()).await;
        reopen(&store).table("iot.r").await.unwrap().maintain(expire_only()).await.unwrap();
        assert_eq!(leftovers(&reopen(&store)).await, Vec::<String>::new());
    }

    /// A writer that may not delete tries a few lists, not all there are.
    #[tokio::test]
    async fn a_run_stops_after_a_few_lists_it_cannot_delete() {
        let (lake, store) = faulty_lake();
        let t = expiring(&lake, "1h", 1).await;
        for i in 0..10 {
            let files = vec![format!("{}/data/unused-{i}.parquet", t.location())];
            let list = due_list(&t, files);
            let uri = timelake_format::layout::expired_files_uri(t.location(), 1, i);
            lake.storage().write(&uri, list.into()).await.unwrap();
        }
        store.fail(Op::Delete, "/data/");
        t.maintain(expire_only()).await.unwrap_err();
        let tried: HashSet<String> = store.deleted().into_iter().filter(|p| p.contains("/unused-")).collect();
        assert_eq!(tried.len(), MAX_FAILED_LISTS, "{tried:?}");
        store.heal();
        let report = t.maintain(expire_only()).await.unwrap().1;
        assert_eq!(report.objects_deleted, 10);
    }
}
