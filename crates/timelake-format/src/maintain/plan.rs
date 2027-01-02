//! What maintenance does, decided without I/O for both writers (spec 20): its options and report,
//! which files compaction merges, which partitions retention drops, which snapshots expire, which
//! metadata files go, and what an expiry must not lose. The engine (`timelake::maintain`) and the
//! shared writer ([`super::maintain`]) read files and commit around these.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::hash::BuildHasher;
use std::time::Duration;

use parquet::file::metadata::ParquetMetaData;
use serde::{Serialize, Serializer};

use super::turn::{Appended, PastCommit, Turns, expiry_is_due, quiet_commits};
use crate::commit::{Dropped, is_table};
use crate::{AutoMaintainBy, Contract, duration_micros};

/// Files smaller than this fraction of the target size count as small (worth compacting).
const SMALL_FILE_NUMERATOR: u64 = 3;
const SMALL_FILE_DENOMINATOR: u64 = 4;
/// Tiered compaction groups small files by size: tier `n` holds files of
/// `TIER_BASE × TIER_GROWTH^n` bytes and up (64 KiB, 256 KiB, 1 MiB, …). The idea is Apache
/// Cassandra's size-tiered compaction strategy.
const TIER_BASE_SHIFT: u32 = 16;
const TIER_GROWTH: u64 = 4;
/// A partition whose files total at most this many target sizes is rewritten whole.
const REWRITE_WHOLE_PARTITION_TARGETS: u64 = 2;
/// The most files one merge reads at once: a merge holds a window of each, so this bounds its
/// memory (a row group per input in the engine, a window of pages in WebAssembly, where 24 inputs
/// kept a Worker within 128 MB). A larger group is merged in parts, which later runs merge again.
pub const MAX_MERGE_INPUTS: usize = 24;
/// How often a run plans retention or compaction, if other processes replace files it works on each time. Every plan of
/// a compaction costs a rewrite; a run after that one starts with fewer files.
pub const MAX_PLANS: usize = 4;
/// Inline maintenance expires snapshots in batches of about this many, not after every commit.
pub(super) const EXPIRE_BATCH: usize = 20;

/// Which rollups a maintenance run brings up to date (spec 27). Only the engine refreshes rollups:
/// the WebAssembly writer leaves them to it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RollupRefresh {
    /// Every rollup (`timelake maintain`).
    #[default]
    Always,
    /// Those whose last refresh is older than their `timelake.rollup-refresh-interval` (inline
    /// maintenance after an append).
    Due,
    /// None.
    Never,
}

/// Options of a maintenance run. The default does everything, rewriting each partition into
/// sorted files of the target size.
#[derive(Clone, Debug)]
pub struct MaintainOptions {
    /// Merge small or unsorted files.
    pub compact: bool,
    /// Drop partitions older than the table's retention.
    pub retention: bool,
    /// Expire old snapshots and delete the files only they used.
    pub expire: bool,
    /// Compact a partition once it has this many small files (default: 2, i.e. whenever useful).
    pub min_small_files: usize,
    /// Only consider these partitions (`None`: all).
    pub partitions: Option<HashSet<Option<i32>>>,
    /// Size-tiered mode (inline maintenance): merge groups of similarly sized small files instead
    /// of rewriting whole partitions, so write amplification stays logarithmic while micro-batches
    /// stream in.
    pub tiered: bool,
    /// In tiered mode, partitions whose end is this much older than the newest data in the table, and
    /// than now, are rewritten whole once they have two small files, touched by the append or not: data
    /// stops arriving there, and one sorted, duplicate-free file reads fastest.
    pub cold_after: Option<Duration>,
    /// What to do with files that came to a cold partition after it was merged (`None`: merge them into it each time).
    pub late: Option<LateFiles>,
    /// Stop compacting once the files this run read reach this many bytes (at least one group is
    /// compacted); the next run continues. Merges that were lost to another process count too, and after one of them the
    /// run only merges what still fits.
    pub max_bytes: Option<u64>,
    /// Stop refreshing rollups after about this many values (rows × columns) of the table, for all rollups together;
    /// the next run continues. Buckets that were computed for nothing, since another process committed first, count too.
    pub max_values: Option<u64>,
    /// Stop refreshing rollups after about this time, for all of them together, once the step that is on its way is done
    /// (the engine only); the next run continues. At least one step is taken if there is one to take.
    pub max_refresh_time: Option<Duration>,
    /// Which of the table's rollups to bring up to date, after compaction.
    pub rollups: RollupRefresh,
    /// Build the last-value index if the table has none (the engine only): another engine has committed, or a program
    /// that removes orphan files has deleted it. It reads the key and time of every row, so an append doesn't.
    pub index: bool,
    /// Do only what is the turn of the appends that this run follows, as the setting `auto-maintain-by` says (`None`: all
    /// that is due).
    pub turns: Option<Turns>,
}

/// How files that come to a cold partition are merged: with each other in size tiers, and into its largest file when it
/// is worth it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LateFiles {
    /// They go into the largest file once they have this share of its size, in percent.
    pub percent: u64,
    /// Or once no file has come for this long (ms).
    pub wait_ms: i64,
    /// The last commit that long ago, or before as many others that it counts as such. So does one that has expired.
    pub settled: i64,
}

impl LateFiles {
    fn new(contract: &Contract, percent: u64, wait: Duration, commits: &[PastCommit], now_ms: i64) -> Self {
        let wait_ms = i64::try_from(wait.as_millis()).unwrap_or(i64::MAX);
        let before = now_ms.saturating_sub(wait_ms);
        let settled = commits.iter().filter(|c| c.timestamp_ms <= before).map(|c| c.sequence_number).max();
        let expired = commits.iter().map(|c| c.sequence_number).min().map_or(i64::MIN, |first| first.saturating_sub(1));
        let newest = commits.iter().map(|c| c.sequence_number).max();
        let by_number = newest.map_or(i64::MIN, |newest| newest.saturating_sub(quiet_commits(contract)));
        Self { percent, wait_ms, settled: settled.unwrap_or(i64::MIN).max(expired).max(by_number) }
    }
}

impl Default for MaintainOptions {
    fn default() -> Self {
        Self {
            compact: true,
            retention: true,
            expire: true,
            min_small_files: 2,
            partitions: None,
            tiered: false,
            cold_after: None,
            late: None,
            max_bytes: None,
            max_values: None,
            max_refresh_time: None,
            rollups: RollupRefresh::Always,
            index: true,
            turns: None,
        }
    }
}

/// The steps of a maintenance run, each on unless turned off: what `timelake maintain --no-…`,
/// Python's `Table.maintain(…)` and the JavaScript writer's `maintain({…})` choose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaintainSteps {
    /// Merge small or unsorted files.
    pub compact: bool,
    /// Drop partitions older than the table's retention.
    pub retention: bool,
    /// Refresh every rollup (the engine only).
    pub rollups: bool,
    /// Expire old snapshots.
    pub expire: bool,
    /// Build the last-value index if the table has none (the engine only).
    pub index: bool,
}

impl Default for MaintainSteps {
    fn default() -> Self {
        Self { compact: true, retention: true, rollups: true, expire: true, index: true }
    }
}

impl From<MaintainSteps> for MaintainOptions {
    fn from(steps: MaintainSteps) -> Self {
        Self {
            compact: steps.compact,
            retention: steps.retention,
            expire: steps.expire,
            rollups: if steps.rollups { RollupRefresh::Always } else { RollupRefresh::Never },
            index: steps.index,
            ..Self::default()
        }
    }
}

impl MaintainOptions {
    /// What maintenance runs inline after the appends in `appended`, on a table with these `commits`: size tiers of the
    /// partitions that they wrote to and cold ones, retention, rollups that are due, and expiry in batches. If one
    /// append does it for all (`auto-maintain-by`), what is the turn of these ones.
    pub fn inline(
        contract: &Contract,
        commits: impl IntoIterator<Item = PastCommit>,
        appended: Appended,
        now_ms: i64,
    ) -> Self {
        let commits: Vec<_> = commits.into_iter().collect();
        let partitions = appended.partitions();
        let late = contract.compact_late_percent.zip(contract.compact_cold_after);
        let late = late.map(|(percent, wait)| LateFiles::new(contract, percent, wait, &commits, now_ms));
        let (expire, turns) = match contract.auto_maintain_by {
            AutoMaintainBy::EveryAppend => {
                (expiry_is_due(contract, commits.iter().map(|c| c.timestamp_ms), now_ms), None)
            }
            AutoMaintainBy::OneAppend => {
                let turns = Turns::new(commits, appended);
                (turns.expiry(contract), Some(turns))
            }
        };
        Self {
            compact: true,
            retention: contract.retention.is_some(),
            expire,
            min_small_files: contract.compact_min_files,
            partitions: Some(partitions),
            tiered: true,
            cold_after: contract.compact_cold_after,
            late,
            max_bytes: None,
            max_values: contract.inline_maintenance_values,
            max_refresh_time: None,
            rollups: RollupRefresh::Due,
            index: false,
            turns,
        }
    }
}

impl MaintainOptions {
    /// Whether planning takes a file that names `sort_order` for one in the order of the key before it has read the
    /// footer, and also after that in tiered mode.
    ///
    /// An append takes every file for one, and rewrites none for its order alone: that could be all files of the table.
    /// Timelake 0.7.0 names the table's default order in each file, which another program can have changed, and doesn't
    /// say which columns it sorted by if names have moved. `timelake maintain` rewrites such files once. If a name of a
    /// key column has moved, only the footer tells. When any file is merged, its footer decides whether it's sorted first.
    #[must_use]
    pub fn takes_for_sorted(&self, contract: &Contract, sort_order: Option<i32>) -> bool {
        self.tiered || (contract.names_key_order(sort_order) && !contract.key_names_moved)
    }
}

/// What a maintenance run did. Serialized with its `duration` as `seconds`, for Python and
/// JavaScript.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct MaintainReport {
    /// Partitions compacted.
    pub partitions_compacted: usize,
    /// Data files replaced by compaction.
    pub files_rewritten: usize,
    /// Data files compaction wrote.
    pub files_written: usize,
    /// Rows read by compaction.
    pub rows_rewritten: u64,
    /// Bytes of the files compaction read, also for merges that were lost to another process.
    pub bytes_rewritten: u64,
    /// Duplicate `(series, time)` rows compaction removed.
    pub duplicates_removed: u64,
    /// Compaction left files a later run merges: it stopped at `max_bytes`, or merged a group of
    /// more than [`MAX_MERGE_INPUTS`] files in parts.
    pub more_to_compact: bool,
    /// The data files that compaction would have merged but left alone, because their columns can't
    /// be matched with the table's for certain. Later runs leave them alone too.
    pub files_unmatched: Vec<String>,
    /// Partitions dropped by retention.
    pub partitions_dropped: usize,
    /// Data files dropped by retention.
    pub files_dropped: usize,
    /// Rows in them, with those of a series and time that a later row had replaced.
    pub rows_dropped: u64,
    /// The partitions that count as dropped by retention although nothing says so. Their buckets in the rollups stay as
    /// they are, and queries on the raw table read its rows. Either rows arrived for them after Timelake 0.7.0 or older
    /// dropped them, by what the rollups count. Or the snapshots that show who removed rows have expired: then these are
    /// the last one that can have been dropped, and the earlier ones that are there or that rows are known to have been
    /// deleted from. Only the run that records them names them.
    pub partitions_taken_for_dropped: Vec<String>,
    /// Rollups that took new rows.
    pub rollups_refreshed: usize,
    /// Rows appended to them.
    pub rollup_rows: u64,
    /// Those of them that were computed only for the series that changed. The others are from buckets that were computed
    /// for all series: many of them changed, nothing told which did, or `rollup-refresh-by` says so.
    pub rollup_rows_by_series: u64,
    /// Rows computed for rollups in vain: another process finished the same refresh first.
    pub rows_lost: u64,
    /// A rollup still lacks rows that a later run gives it: this one stopped at `max_values` or `max_refresh_time`.
    pub more_to_refresh: bool,
    /// The rollups of the table that don't have all of their buckets yet, since the first computation of them hasn't ended.
    /// If the table is a rollup itself and its raw table doesn't list it, this one. Only a run by itself looks for them,
    /// not the maintenance after an append.
    pub rollups_unfinished: Vec<UnfinishedRollup>,
    /// Rows rollups will never have, counted for each rollup: retention dropped them, or the rest of their bucket,
    /// before a refresh saw them. Counted by file, so rows that they do have count too once compaction merged both.
    pub rollup_rows_skipped: u64,
    /// Whether the last-value index was built from the data, since the table had none.
    pub index_built: bool,
    /// Bytes of data files read for it.
    pub index_bytes_read: u64,
    /// Snapshots expired.
    pub snapshots_expired: usize,
    /// Objects deleted after expiry (data files, manifests, metadata files).
    pub objects_deleted: usize,
    /// Objects only the expired snapshots used that stay for running queries: a later run deletes
    /// them (`timelake.expired-file-retention`).
    pub objects_waiting: usize,
    /// Objects due for deletion that the newest version still uses, so they stayed: listed by an
    /// expiry that was cut short or gave up before it published, or by a writer with an outdated
    /// version of the table.
    pub objects_kept: usize,
    /// Files no snapshot uses any more that aren't in the table's store, so they stayed: another
    /// engine had added them from elsewhere.
    pub objects_outside: usize,
    /// Files with batch ids that another program had deleted, now replaced by empty ones. The batches that were in them
    /// count as new. Only a run by itself looks for them, not the maintenance after an append.
    pub batch_id_files_lost: usize,
    /// Whether other engines refused the table because its [times went back](crate::times), and this run wrote a
    /// version that they read. An append does so by itself, and its maintenance doesn't report it.
    pub times_put_in_order: bool,
    /// Time taken.
    #[serde(rename = "seconds", serialize_with = "seconds")]
    pub duration: Duration,
}

/// A rollup whose creation hasn't ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UnfinishedRollup {
    /// Its name.
    pub rollup: String,
    /// What it lacks, and how to go on.
    pub reason: String,
}

fn seconds<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_f64(d.as_secs_f64())
}

impl MaintainReport {
    /// Whether there is nothing to report: nothing changed, and no rollup left rows out for good.
    pub fn is_noop(&self) -> bool {
        self.files_rewritten == 0
            && self.files_dropped == 0
            && self.snapshots_expired == 0
            && self.objects_deleted == 0
            && self.objects_kept == 0
            && self.objects_outside == 0
            && self.batch_id_files_lost == 0
            && !self.times_put_in_order
            && self.partitions_taken_for_dropped.is_empty()
            && self.rollups_refreshed == 0
            && self.rollup_rows_skipped == 0
            && self.rows_lost == 0
            && !self.more_to_refresh
            && self.rollups_unfinished.is_empty()
            && !self.index_built
    }

    /// Counts a merge of `files` files of `bytes` bytes that read `rows_in` rows and wrote
    /// `rows_out`.
    pub fn merged(&mut self, files: usize, bytes: u64, rows_in: u64, rows_out: u64) {
        self.files_rewritten = self.files_rewritten.saturating_add(files);
        self.bytes_rewritten = self.bytes_rewritten.saturating_add(bytes);
        self.rows_rewritten = self.rows_rewritten.saturating_add(rows_in);
        self.duplicates_removed = self.duplicates_removed.saturating_add(rows_in.saturating_sub(rows_out));
    }
}

/// A live data file, as compaction planning sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlanFile<'a> {
    /// Its URI.
    pub path: &'a str,
    /// Its time partition.
    pub partition: Option<i32>,
    /// Its size in bytes.
    pub size: u64,
    /// Its data sequence number: the order its rows were committed in.
    pub sequence_number: i64,
    /// The sequence number of the commit that added it: a later one if a merge did.
    pub added_by: i64,
    /// Whether its rows are in the order of the key, each key once if the table deduplicates
    /// ([`Contract::in_key_order`]), or are taken for it ([`MaintainOptions::takes_for_sorted`]).
    pub sorted: bool,
    /// The lower bound of its time column (µs since the epoch), if recorded.
    pub oldest_time: Option<i64>,
    /// The upper bound of its time column (µs since the epoch), if recorded.
    pub newest_time: Option<i64>,
    /// Whether its columns match the table's ([`crate::columns::TableColumns::for_rewrite`]). A
    /// file for which they don't stays, and nothing is merged across it.
    pub matches: bool,
}

impl PlanFile<'_> {
    /// Whether it has rows from before `kept_from`, which a retention plan says that no file has that stays
    /// ([`RetentionPlan::kept_from`]): then it isn't one of the files that the plan was made for.
    fn is_past(&self, contract: &Contract, kept_from: i64) -> bool {
        let end = contract.chunk.zip(self.partition).and_then(|(chunk, p)| chunk.end_micros(p).ok());
        let expired = end.is_some_and(|end| end <= kept_from) && self.newest_time.is_none_or(|t| t < kept_from);
        expired || self.oldest_time.is_some_and(|t| t < kept_from)
    }

    /// The file once its `footer` was read: `None` if its columns don't match the table's.
    #[must_use]
    pub fn with_footer(
        self,
        contract: &Contract,
        opts: &MaintainOptions,
        sort_order: Option<i32>,
        footer: Option<&ParquetMetaData>,
    ) -> Self {
        let sorted = |footer| {
            let once = contract.in_key_order_once(sort_order, footer);
            once || (!contract.dedup && contract.in_key_order(sort_order, footer))
        };
        let sorted = if opts.tiered { self.sorted } else { footer.is_some_and(sorted) };
        Self { matches: footer.is_some(), sorted, ..self }
    }
}

/// Files to merge into new ones: a run of one partition's files next to each other in commit
/// order (a file committed between two merged files may rewrite a key they hold, and must stay
/// newer than the merged file).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeGroup {
    /// The partition.
    pub partition: Option<i32>,
    /// Indexes into the planned files, oldest commit first.
    pub files: Vec<usize>,
}

/// What a compaction run merges.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompactionPlan {
    /// The merges, each at most [`MAX_MERGE_INPUTS`] files.
    pub groups: Vec<MergeGroup>,
    /// A later run has more to merge (see [`MaintainReport::more_to_compact`]).
    pub more_to_compact: bool,
}

impl CompactionPlan {
    /// The planned files that aren't in `checked` yet, which then has them.
    pub fn unchecked(&self, checked: &mut HashSet<usize>) -> Vec<usize> {
        self.groups.iter().flat_map(|g| &g.files).copied().filter(|&i| checked.insert(i)).collect()
    }
}

/// Which of `files` (a table's live files) to merge, in a table with `contract`.
///
/// A partition with at least two small files (`min_small_files` in tiered mode) is compacted, and in full mode also
/// one with any file not in the order of the key. In tiered mode, runs of small files of one size tier are
/// merged; otherwise a partition holding an unsorted file or at most twice the target size is
/// rewritten whole, and a larger one has its runs of small files merged. A file whose columns don't
/// match the table's splits its partition: the files before and after it are looked at on their own.
///
/// Files past the retention at `now_micros` are left as they are. They are about to be dropped, or
/// stay for a rollup that lacks rows of them: the files show which, as long as those rows aren't
/// merged with older ones. A partition can have such files beside others with later rows: as with
/// files that don't match, nothing is merged across them.
pub fn compaction_plan(
    contract: &Contract,
    files: &[PlanFile<'_>],
    opts: &MaintainOptions,
    now_micros: i64,
) -> CompactionPlan {
    let cold = cold_partitions(contract, files, opts, now_micros);
    let expired = retention_plan(contract, now_micros, None, files);
    let expired: HashSet<usize> = expired.unwrap_or_default().files.into_iter().collect();
    let mut groups: Vec<MergeGroup> = vec![];
    for (partition, mut in_order) in to_plan(files, opts, &cold) {
        in_order.sort_by_key(|&i| (files[i].sequence_number, files[i].path));
        let before = groups.len();
        let tiered = opts.tiered && !cold.contains_key(&partition);
        let min_files = if cold.contains_key(&partition) { 2 } else { opts.min_small_files.max(2) };
        let due = Due { contract, files, opts, partition, min_files, cold: cold.get(&partition).copied() };
        // Of a key in a file that stays, one before it has an older row, and one after it a newer one.
        for run in in_order.split(|i| !files[*i].matches || expired.contains(i)) {
            let picked = if tiered {
                size_tiers(contract, files, run, min_files)
            } else {
                whole_or_small_runs(contract, files, run, min_files)
            };
            let picked = picked.into_iter().flat_map(|group| due.of(group));
            groups.extend(picked.map(|files| MergeGroup { partition, files }));
        }
        let mut left = vec![];
        for group in &mut groups[before..] {
            let all = group.files.clone();
            leave_cut_commit(files, &in_order, &mut group.files);
            // No other group takes them: the next run would form the same ones. Those of one commit can be merged.
            let commits =
                all[group.files.len()..].chunk_by(|&a, &b| files[a].sequence_number == files[b].sequence_number);
            left.extend(commits.filter(|c| c.len() >= min_files).map(|c| MergeGroup { partition, files: c.to_vec() }));
        }
        groups.extend(left);
    }
    limit(contract, files, groups, opts.max_bytes)
}

/// The files of the partitions that a run with `opts` looks at. If it does what is an append's turn, these are also ones
/// that others wrote to lately, since that can be to do what they left.
fn to_plan(
    files: &[PlanFile<'_>],
    opts: &MaintainOptions,
    cold: &HashMap<Option<i32>, i64>,
) -> BTreeMap<Option<i32>, Vec<usize>> {
    let from = opts.turns.as_ref().and_then(Turns::recent);
    let recent = files.iter().filter(|f| from.is_some_and(|from| f.added_by >= from));
    let recent: HashSet<Option<i32>> = recent.map(|f| f.partition).collect();
    let given = |partition| opts.partitions.as_ref().is_none_or(|given| given.contains(partition));
    let mut by_partition: BTreeMap<Option<i32>, Vec<usize>> = BTreeMap::new();
    for (i, f) in files.iter().enumerate() {
        if given(&f.partition) || cold.contains_key(&f.partition) || recent.contains(&f.partition) {
            by_partition.entry(f.partition).or_default().push(i);
        }
    }
    by_partition
}

/// Which files of a partition it is the turn of the run's appends to merge ([`Turns`]).
struct Due<'a> {
    contract: &'a Contract,
    files: &'a [PlanFile<'a>],
    opts: &'a MaintainOptions,
    partition: Option<i32>,
    /// How many small files it takes for a merge.
    min_files: usize,
    /// If the partition is cold, the time that had to come for that, and that rows had to be from.
    cold: Option<i64>,
}

impl Due<'_> {
    /// The parts of `group`, a run of files in commit order, to merge. All of it, unless one append does this for all.
    ///
    /// Each `min_files` small files are the turn of the append that added the last of them. So appends that merge at the
    /// same time take other files. Parts next to each other are merged as one, and the last part has the files that
    /// aren't enough for another. The files of a cold partition are merged as a whole, once it is worth it.
    fn of(&self, group: Vec<usize>) -> Vec<Vec<usize>> {
        if let Some(from) = self.cold {
            return self.of_cold(group, from);
        }
        let Some(turns) = &self.opts.turns else { return vec![group] };
        let written = self.written();
        let mut merged: Vec<Vec<usize>> = vec![];
        let mut joins = false;
        for part in self.parts(&group) {
            let takes = turns.merge(self.ready(part), None, written);
            match merged.last_mut() {
                Some(last) if takes && joins => last.extend(part),
                _ if takes => merged.push(part.to_vec()),
                _ => {}
            }
            joins = takes;
        }
        merged
    }

    /// [`Due::of`] in a partition that is cold since the time `from`.
    ///
    /// Each rewrite of the partition costs as much as all of its rows, however few are new. So they wait, in files that
    /// are merged with each other, until they have a share of the largest file's size, or no more come.
    fn of_cold(&self, group: Vec<usize>, from: i64) -> Vec<Vec<usize>> {
        let merges = |ready: i64| {
            self.opts.turns.as_ref().is_none_or(|turns| {
                let since = turns.cold_since(self.files, from);
                since.is_some_and(|since| turns.merge(ready.max(self.ready(&group)), Some(since), self.written()))
            })
        };
        let unsorted = group.iter().any(|&i| is_unsorted(self.contract, &self.files[i]));
        let Some(late) = self.opts.late.filter(|_| !unsorted) else {
            return if merges(i64::MIN) { vec![group] } else { vec![] };
        };
        let enough = self.enough(&group, late.percent);
        // Not both: each would be another append's turn.
        let due = enough.map_or_else(|| self.is_quiet(&group, late, merges), merges);
        if due || enough.is_some() {
            return if due { vec![group] } else { vec![] };
        }
        let min_files = self.opts.min_small_files.max(2);
        let tiers = size_tiers(self.contract, self.files, &group, min_files);
        let among_themselves = Due { min_files, cold: None, ..*self };
        tiers.into_iter().flat_map(|tier| among_themselves.of(tier)).collect()
    }

    /// The commit with which the files of `group` other than its largest one had `percent` of that one's size. `None` if
    /// they don't yet, or if the partition has more rows than are rewritten at once: no file has to take the others then.
    fn enough(&self, group: &[usize], percent: u64) -> Option<i64> {
        let of_partition = self.files.iter().filter(|f| f.partition == self.partition);
        let total = of_partition.fold(0u64, |t, f| t.saturating_add(f.size));
        if total > REWRITE_WHOLE_PARTITION_TARGETS.saturating_mul(self.contract.target_file_size) {
            return None;
        }
        let largest = *group.iter().max_by_key(|&&i| self.files[i].size)?;
        let mut others: Vec<_> = group.iter().filter(|&&i| i != largest).map(|&i| &self.files[i]).collect();
        others.sort_unstable_by_key(|f| f.added_by);
        let needed = self.files[largest].size.saturating_mul(percent);
        let mut size = 0u64;
        let last = others.into_iter().find(|f| {
            size = size.saturating_add(f.size);
            size.saturating_mul(100) >= needed
        });
        last.map(|f| f.added_by.max(self.files[largest].added_by))
    }

    /// Whether no file has come to the partition for so long that its files are merged, however few are new, and whether
    /// it is the turn of the run's appends. `merges` tells the turn if files are due since a given commit.
    fn is_quiet(&self, group: &[usize], late: LateFiles, merges: impl Fn(i64) -> bool) -> bool {
        let Some(last) = group.iter().map(|&i| self.files[i].added_by).max() else { return false };
        match &self.opts.turns {
            Some(turns) => turns.quiet(self.contract, last, late.wait_ms).unwrap_or_else(|| merges(last)),
            None => last <= late.settled,
        }
    }

    /// Whether the run's appends wrote to the partition.
    fn written(&self) -> bool {
        self.opts.partitions.as_ref().is_none_or(|given| given.contains(&self.partition))
    }

    /// The commit that added the last of the first `min_files` small files in `part`, or of all if there are fewer. If
    /// none is small, the one that added the last file.
    fn ready(&self, part: &[usize]) -> i64 {
        let files = || part.iter().map(|&i| &self.files[i]);
        let small = files().filter(|f| is_small(self.contract, f)).take(self.min_files);
        small.map(|f| f.added_by).max().or_else(|| files().map(|f| f.added_by).max()).unwrap_or(i64::MIN)
    }

    /// `group` in parts of `min_files`, cut between commits. The last one has the rest.
    fn parts<'g>(&self, group: &'g [usize]) -> Vec<&'g [usize]> {
        let (mut parts, mut start) = (vec![], 0);
        for end in self.min_files..=group.len().saturating_sub(self.min_files) {
            let commit = |i: usize| self.files[group[i]].sequence_number;
            if end - start >= self.min_files && commit(end - 1) != commit(end) {
                parts.push(&group[start..end]);
                start = end;
            }
        }
        parts.push(&group[start..]);
        parts
    }
}

/// Takes the files of the newest commit out of `group` if it has older files too, but not all files
/// of that commit in the partition (`in_order`: its files in commit order). The merged file takes
/// the place of the newest file in it. If a file of the same commit is left beside it, nothing tells
/// which of the two has the later write of a key: the merged file may have an older one.
fn leave_cut_commit(files: &[PlanFile<'_>], in_order: &[usize], group: &mut Vec<usize>) {
    let commit = |i: &usize| files[*i].sequence_number;
    while let (Some(oldest), Some(newest)) = (group.first().map(commit), group.last().map(commit)) {
        let of_newest = |run: &[usize]| run.iter().filter(|i| commit(i) == newest).count();
        if oldest == newest || of_newest(group) == of_newest(in_order) {
            return;
        }
        group.retain(|i| commit(i) != newest);
    }
}

/// Whether a file has to be rewritten to be in the order of the key. If the metadata has no sort order by the key, no file
/// can say that it is sorted. A rewritten one couldn't either, and would be rewritten by each run.
fn is_unsorted(contract: &Contract, f: &PlanFile<'_>) -> bool {
    !contract.key_sort_orders.is_empty() && !f.sorted
}

/// Whether a file is small enough to be worth compacting.
fn is_small(contract: &Contract, f: &PlanFile<'_>) -> bool {
    f.size < contract.target_file_size / SMALL_FILE_DENOMINATOR * SMALL_FILE_NUMERATOR
}

/// Tiered mode: runs (in commit order) of at least `min_files` small files of one size tier.
fn size_tiers(contract: &Contract, files: &[PlanFile<'_>], run: &[usize], min_files: usize) -> Vec<Vec<usize>> {
    let tier = |&i: &usize| {
        let f = &files[i];
        is_small(contract, f).then(|| (f.size >> TIER_BASE_SHIFT).max(1).ilog(TIER_GROWTH))
    };
    run.chunk_by(|a, b| tier(a) == tier(b))
        .filter(|r| tier(&r[0]).is_some() && r.len() >= min_files)
        .map(<[usize]>::to_vec)
        .collect()
}

/// Full mode: the whole partition when it holds an unsorted file or at most
/// [`REWRITE_WHOLE_PARTITION_TARGETS`] target sizes, else its runs of small files.
fn whole_or_small_runs(
    contract: &Contract,
    files: &[PlanFile<'_>],
    run: &[usize],
    min_files: usize,
) -> Vec<Vec<usize>> {
    let small = |i: &usize| is_small(contract, &files[*i]);
    let n_small = run.iter().filter(|i| small(i)).count();
    let unsorted = run.iter().any(|&i| is_unsorted(contract, &files[i]));
    if n_small < min_files && !(unsorted && min_files <= 2) {
        return vec![];
    }
    let total = run.iter().fold(0u64, |t, &i| t.saturating_add(files[i].size));
    if total <= REWRITE_WHOLE_PARTITION_TARGETS.saturating_mul(contract.target_file_size) || unsorted {
        return vec![run.to_vec()];
    }
    run.chunk_by(|a, b| small(a) == small(b)).filter(|r| small(&r[0]) && r.len() >= 2).map(<[usize]>::to_vec).collect()
}

/// In tiered mode, the partitions whose end is `cold_after` or more before the newest time in the table (the files'
/// upper bounds), and before `now_micros`: data has moved on from them. Each with the time that had to come for that.
///
/// A row from the future, of a device with a wrong clock, says nothing about the partitions that still get rows. If they
/// were cold, each append would rewrite its partition whole.
fn cold_partitions(
    contract: &Contract,
    files: &[PlanFile<'_>],
    opts: &MaintainOptions,
    now_micros: i64,
) -> HashMap<Option<i32>, i64> {
    let (true, Some(cold_after), Some(chunk)) = (opts.tiered, opts.cold_after, contract.chunk) else {
        return HashMap::new();
    };
    let Some(newest) = files.iter().filter_map(|f| f.newest_time).max() else { return HashMap::new() };
    let newest = newest.min(now_micros);
    let from = |p: i32| Some(chunk.end_micros(p).ok()?.saturating_add(duration_micros(cold_after)));
    let partitions: HashSet<i32> = files.iter().filter_map(|f| f.partition).collect();
    let cold = partitions.into_iter().filter_map(|p| Some((Some(p), from(p).filter(|from| *from <= newest)?)));
    cold.collect()
}

/// Splits groups larger than a merge takes into balanced parts, consecutive in commit order, and
/// keeps the groups that fit in `max_bytes` (at least one). A part that would come out as it is goes:
/// each run with a limit would begin with it again, and never get to the others.
fn limit(
    contract: &Contract,
    files: &[PlanFile<'_>],
    groups: Vec<MergeGroup>,
    max_bytes: Option<u64>,
) -> CompactionPlan {
    let gains = |part: &[usize]| {
        part.iter().any(|&i| is_unsorted(contract, &files[i]))
            || part.iter().filter(|&&i| is_small(contract, &files[i])).count() >= 2
    };
    let mut split = false;
    let mut out: Vec<MergeGroup> = vec![];
    for g in groups {
        split |= g.files.len() > MAX_MERGE_INPUTS;
        let parts = merge_parts(files, &g.files).into_iter().filter(|part| gains(part));
        out.extend(parts.map(|files| MergeGroup { partition: g.partition, files }));
    }
    let mut stopped = false;
    if let Some(max) = max_bytes {
        let mut total = 0u64;
        let keep = out
            .iter()
            .take_while(|g| {
                let first = total == 0;
                total = g.files.iter().fold(total, |t, &i| t.saturating_add(files[i].size));
                first || total <= max
            })
            .count();
        stopped = keep < out.len();
        out.truncate(keep);
    }
    CompactionPlan { more_to_compact: !out.is_empty() && (split || stopped), groups: out }
}

/// `group` (in commit order) in balanced parts of at most [`MAX_MERGE_INPUTS`] files, cut between
/// commits, for the reason that [`leave_cut_commit`] gives. Of a commit with more files than a merge
/// takes (another engine's), one part is merged; the next run goes on.
fn merge_parts(files: &[PlanFile<'_>], group: &[usize]) -> Vec<Vec<usize>> {
    if group.len() <= MAX_MERGE_INPUTS {
        return vec![group.to_vec()];
    }
    let size = group.len().div_ceil(group.len().div_ceil(MAX_MERGE_INPUTS));
    let mut parts: Vec<Vec<usize>> = vec![];
    for commit in group.chunk_by(|&a, &b| files[a].sequence_number == files[b].sequence_number) {
        let commit = &commit[..commit.len().min(MAX_MERGE_INPUTS)];
        match parts.last_mut() {
            Some(part) if part.len() + commit.len() <= size => part.extend(commit),
            _ => parts.push(commit.to_vec()),
        }
    }
    parts
}

/// What retention drops: nothing, by default.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RetentionPlan {
    /// No row older than this stays (µs since the epoch): the start of the oldest partition kept, or the oldest row of
    /// a file that stays though its partition is older. A series whose newest row is older leaves the last-value index.
    pub kept_from: i64,
    /// Up to where rows were dropped (µs since the epoch), as the end of a partition, for
    /// [`Change::Delete`](crate::commit::Change); `None` if there is nothing to drop.
    pub dropped_before: Option<i64>,
    /// Indexes of the files to drop: those whose partition ended by the start of the oldest one kept, and that have no
    /// row from later. One that doesn't record its times goes by its partition.
    pub files: Vec<usize>,
    /// How many partitions go with them: those that no other file is in.
    pub partitions: usize,
}

/// What retention drops at `now_micros` of `files`, or `None` if the table keeps its data (no
/// retention, or no time partitions). The partition that `keep_from` is in stays, and so do all
/// later ones: a series whose newest row is dropped must not have older ones left. (A file with rows
/// of a later time than its partition can have some. The index then keeps the newest row, though it
/// is dropped: better than to miss the series.)
pub fn retention_plan(
    contract: &Contract,
    now_micros: i64,
    keep_from: Option<i64>,
    files: &[PlanFile<'_>],
) -> Option<RetentionPlan> {
    let (Some(kept_from), Some(chunk)) = (contract.kept_from(now_micros), contract.chunk) else { return None };
    let start = |t: i64| chunk.value(t).and_then(|partition| chunk.start_micros(partition));
    let kept_from = keep_from.map_or(kept_from, |t| kept_from.min(start(t).unwrap_or(t)));
    // A partition can hold rows of another time: 0.7.0 went by the name of the time column, which another program can
    // have given to another column.
    let end = |f: &PlanFile<'_>| f.partition.and_then(|p| chunk.end_micros(p).ok());
    let expired = |f: &PlanFile<'_>| {
        end(f).is_some_and(|end| end <= kept_from) && f.newest_time.is_none_or(|newest| newest < kept_from)
    };
    let (dropped, kept): (Vec<_>, Vec<_>) = (0..files.len()).partition(|&i| expired(&files[i]));
    // Rows can also be from after their partition: up to the end of the one they belong in.
    let last = |f: &PlanFile<'_>| f.newest_time.and_then(|t| chunk.end_micros(chunk.value(t).ok()?).ok()).max(end(f));
    let partitions = |of: &[usize]| of.iter().map(|&i| files[i].partition).collect::<BTreeSet<_>>();
    Some(RetentionPlan {
        kept_from: kept.iter().filter_map(|&i| files[i].oldest_time).fold(kept_from, i64::min),
        dropped_before: dropped.iter().filter_map(|&i| last(&files[i])).max(),
        partitions: partitions(&dropped).difference(&partitions(&kept)).count(),
        files: dropped,
    })
}

/// Whether others have added rows to the table that a retention which keeps rows from `kept_from` on, and drops the files
/// `removed`, would leave there, since it was planned without them. `files` are those of the table now. The last-value
/// index would lack a series that has no other rows, so the retention has to be planned again.
pub fn retention_is_outdated<'a>(
    contract: &Contract,
    kept_from: i64,
    removed: impl IntoIterator<Item = &'a str>,
    files: impl IntoIterator<Item = PlanFile<'a>>,
) -> bool {
    let removed: HashSet<&str> = removed.into_iter().collect();
    files.into_iter().any(|file| file.is_past(contract, kept_from) && !removed.contains(file.path))
}

/// A snapshot, as expiry sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotTime {
    /// Its id.
    pub id: i64,
    /// Its sequence number. Snapshots can have the same time, as those that a catalog commits together.
    pub sequence_number: i64,
    /// When it was made (ms since the epoch).
    pub timestamp_ms: i64,
}

/// The ids of the snapshots to expire, newest first: past the newest `min_snapshots`, and either
/// older than the snapshot retention or beyond `max_snapshots`. The `current` snapshot, and any a
/// branch or tag points at (`referenced`, another engine's among them), always stay.
pub fn expired_snapshots<S: BuildHasher>(
    contract: &Contract,
    snapshots: &[SnapshotTime],
    current: Option<i64>,
    referenced: &HashSet<i64, S>,
    now_ms: i64,
) -> Vec<i64> {
    let c = contract;
    if c.keep_snapshots_until.is_some_and(|until| now_ms < until) {
        return vec![];
    }
    let mut newest_first = snapshots.to_vec();
    newest_first.sort_by_key(|s| std::cmp::Reverse((s.sequence_number, s.timestamp_ms)));
    let cutoff = c.snapshot_cutoff_ms(now_ms);
    newest_first
        .iter()
        .enumerate()
        .filter(|(i, s)| {
            Some(s.id) != current
                && !referenced.contains(&s.id)
                && *i >= c.min_snapshots
                && (s.timestamp_ms < cutoff || *i >= c.max_snapshots)
        })
        .map(|(_, s)| s.id)
        .collect()
}

/// What expiry does with a manifest list or manifest that isn't there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Missing {
    /// Already deleted by an earlier, interrupted expiry: nothing more to find (the expired
    /// snapshots).
    Skip,
    /// A snapshot that is kept can't be read: an error, so that nothing is deleted.
    Error,
}

impl Missing {
    /// `Ok` to go on without `uri`, which `snapshot` uses, or the error.
    pub fn check(self, snapshot: i64, uri: &str) -> Result<(), MissingObject> {
        match self {
            Self::Skip => Ok(()),
            Self::Error => Err(MissingObject { snapshot, uri: uri.to_string() }),
        }
    }
}

/// A manifest list or manifest a kept snapshot uses is missing, so expiry deletes nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MissingObject {
    /// The snapshot.
    pub snapshot: i64,
    /// The missing object.
    pub uri: String,
}

impl fmt::Display for MissingObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { snapshot, uri } = self;
        write!(
            f,
            "{uri}, used by snapshot {snapshot}, is missing, so expiry deletes nothing; roll back past the snapshot or \
             restore the file"
        )
    }
}

/// Whose a metadata file is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner {
    /// The table's.
    Table,
    /// Another table's, or it can't be read.
    Other,
    /// It is the marker of a table dropped before ([`Dropped`]).
    Marker,
    /// The same, and that table's files are kept.
    KeepingMarker,
}

impl Owner {
    /// Whose `metadata`, the content of a metadata file, is, for the table with `table_uuid`.
    pub fn of(table_uuid: &str, metadata: &[u8]) -> Self {
        match is_table(table_uuid, metadata) {
            Some(true) => Self::Table,
            _ => match Dropped::read(metadata) {
                Some(marker) if marker.files_kept => Self::KeepingMarker,
                Some(_) => Self::Marker,
                None => Self::Other,
            },
        }
    }
}

/// Which metadata files expiry deletes: of the versions older than the table's metadata log, those that are
/// the table's, and those that are dead.
///
/// Commits rely on this rule, in every writer (#256): the versions in a table's metadata log still
/// have their files, and so has the one before the newest, so a commit can't take the place of one.
/// One that takes the place of a deleted version is older than the log, of this version and of all
/// after it, and the writer can tell from the newest version's log that it is on an outdated branch.
/// Deleting a version that is in the log would break that.
///
/// The numbers say nothing about whose the files are where a table was dropped without a marker, as by
/// Timelake 0.7.0: the next one under its name counts from 1 again (#293), and writers of both can go on
/// side by side. So a writer reads each file before it deletes it, and leaves those of other tables. It
/// does so:
/// - Newest first, until [`MAX_FOREIGN_VERSIONS`] weren't its table's. The newest ones were in the
///   table's log until now, so they are its own, and are deleted however many others are below.
/// - Down to a marker ([`Dropped`]). It stays: it says that the numbers up to its own are used up. The files
///   below it are of no table that is there, whoever wrote them and whenever, so all of them can go. If it says that
///   the files of the table are kept, all of them stay.
/// - Deleting the oldest first, so that those left still lead up to the newest version. A process
///   that sits on an old one goes from each to the next. So a file that can't be read keeps those above it.
#[derive(Clone, Debug)]
pub struct Pruning {
    /// The versions older than the log whose files weren't read yet, the newest last.
    left: Vec<u64>,
    /// Those to delete, the newest first.
    pruned: Vec<u64>,
    /// How many files read weren't the table's.
    others: usize,
}

impl Pruning {
    /// For a table at `version` whose metadata log has `log_len` entries, with the versions `listed`.
    pub fn new(listed: &BTreeSet<u64>, version: u64, log_len: usize) -> Self {
        let keep_from = version.saturating_sub(u64::try_from(log_len).unwrap_or(u64::MAX).saturating_add(1));
        Self { left: listed.range(..keep_from).copied().collect(), pruned: vec![], others: 0 }
    }

    /// The versions whose files to read, in this order.
    pub fn to_read(&self) -> impl Iterator<Item = u64> + use<> {
        self.left.clone().into_iter().rev()
    }

    /// Takes whose the next file read is, `None` if it is gone. Returns whether to read on.
    pub fn read(&mut self, owner: Option<Owner>) -> bool {
        let Some(version) = self.left.pop() else { return false };
        match owner {
            Some(Owner::Table) => self.pruned.push(version),
            Some(Owner::Marker) => self.pruned.extend(std::mem::take(&mut self.left).into_iter().rev()),
            Some(Owner::KeepingMarker) => self.left.clear(),
            Some(Owner::Other) | None => self.others += 1,
        }
        self.reads_on()
    }

    /// The next file couldn't be read. Returns whether to read on.
    pub fn failed(&mut self) -> bool {
        self.left.pop();
        self.pruned.clear();
        self.others += 1;
        self.reads_on()
    }

    fn reads_on(&self) -> bool {
        !self.left.is_empty() && self.others < MAX_FOREIGN_VERSIONS
    }

    /// The versions whose metadata files to delete, in this order.
    pub fn finish(self) -> Vec<u64> {
        self.pruned.into_iter().rev().collect()
    }
}

/// How many metadata files of other tables one expiry reads. They stay, so the next one reads them
/// again.
pub const MAX_FOREIGN_VERSIONS: usize = 100;

/// How many metadata files a writer reads at a time, to see whose they are.
pub const METADATA_READS: usize = 32;

/// How many metadata files a writer deletes with one request. Before each it looks whether the
/// version it committed is still there: if not, the names may be another table's by now.
pub const PRUNED_AT_ONCE: usize = 250;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::super::turn::Maintains;
    use super::*;
    use crate::{Chunk, property, summary};

    const MB: u64 = 1 << 20;
    const DAY: i64 = 86_400_000_000;

    fn contract(props: &[(&str, &str)]) -> Contract {
        let mut p: HashMap<String, String> = [
            (property::TIME_COLUMN, "time"),
            (property::SERIES_KEY, "device"),
            (property::CHUNK, "day"),
            (property::TARGET_FILE_SIZE, "100000000"),
        ]
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
        p.extend(props.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())));
        Contract { key_sort_orders: vec![1], ..Contract::from_properties(&p).unwrap() }
    }

    fn file(path: &'static str, partition: i32, size: u64, sequence_number: i64) -> PlanFile<'static> {
        PlanFile {
            path,
            partition: Some(partition),
            size,
            sequence_number,
            added_by: sequence_number,
            sorted: true,
            oldest_time: Chunk::Day.start_micros(partition).ok(),
            newest_time: Chunk::Day.start_micros(partition).ok(),
            matches: true,
        }
    }

    fn groups(plan: &CompactionPlan) -> Vec<Vec<usize>> {
        plan.groups.iter().map(|g| g.files.clone()).collect()
    }

    /// The parts of a merge that one append does each: cut between commits, so that no file of a commit is left beside a
    /// merge with the others. Those next to each other are one merge, but not across one that is another append's.
    #[test]
    fn a_merge_is_cut_into_parts_for_several_appends() {
        let c = contract(&[]);
        let of = |numbers: &[i64]| numbers.iter().map(|n| file("f", 1, MB, *n)).collect::<Vec<_>>();
        let parts = |numbers: &[i64], opts: MaintainOptions| {
            let files = of(numbers);
            let due = Due { contract: &c, files: &files, opts: &opts, partition: Some(1), min_files: 2, cold: None };
            let group: Vec<usize> = (0..files.len()).collect();
            (due.parts(&group).into_iter().map(<[usize]>::to_vec).collect::<Vec<_>>(), due.of(group))
        };
        let (cut, all) = parts(&[1, 2, 2, 3, 4, 5, 6, 7], MaintainOptions::default());
        assert_eq!(cut, [vec![0, 1, 2], vec![3, 4], vec![5, 6, 7]]);
        assert_eq!(all, [(0..8).collect::<Vec<_>>()], "without turns, it is one merge");

        // The first two parts have waited for 48 appends and more, so everyone does them. The third is another's turn.
        let summary = HashMap::from([(summary::MAINTAINS.to_string(), "all".to_string())]);
        let commits = (1..=60).map(|n| PastCommit::new(n, n, &summary));
        let turns = Turns::new(commits, Appended::new(60, [Some(1)].into()));
        let opts = MaintainOptions { turns: Some(turns), ..MaintainOptions::default() };
        let (cut, own) = parts(&[8, 9, 10, 11, 39, 40, 59, 60], opts);
        assert_eq!(cut, [vec![0, 1], vec![2, 3], vec![4, 5], vec![6, 7]]);
        assert_eq!(own, [vec![0, 1, 2, 3], vec![6, 7]]);
    }

    /// Rows can still come after data has moved on, also as many as fill a file that isn't small. The append that brings
    /// them merges it with the others, and the next one leaves that to it.
    #[test]
    fn a_large_file_makes_a_merge_of_a_cold_partition_due() {
        let c = contract(&[]);
        let files = [file("a", 1, 90 * MB, 1), file("b", 1, 90 * MB, 5), file("c", 2, MB, 2)];
        let summary = HashMap::from([(summary::MAINTAINS.to_string(), "all".to_string())]);
        // The partition is cold from the time of the second commit.
        let from = Chunk::Day.start_micros(2).unwrap();
        for (own, merged) in [(5, vec![vec![0, 1]]), (6, vec![])] {
            let commits = (1..=own).map(|n| PastCommit::new(n, from / 1000 + n - 2, &summary));
            let turns = Turns::new(commits, Appended::new(own, [Some(1)].into()));
            let opts = MaintainOptions { turns: Some(turns), ..MaintainOptions::default() };
            let (partition, cold) = (Some(1), Some(from));
            let due = Due { contract: &c, files: &files, opts: &opts, partition, min_files: 2, cold };
            assert_eq!(due.of(vec![0, 1]), merged, "append {own}");
        }
    }

    /// Partitions past the retention are left alone, by a full run and by one after an append, also if they are cold.
    /// The one that the retention ends in isn't past it.
    #[test]
    fn compaction_leaves_partitions_past_the_retention() {
        let now = 100 * DAY + DAY / 2;
        let files: Vec<_> = (0..4).flat_map(|i| [60, 69, 70, 99].map(|day| file("f", day, MB, 1 + i))).collect();
        let inline = MaintainOptions { partitions: Some([Some(60), Some(99)].into()), ..MaintainOptions::default() };
        for (retention, opts, want) in [
            (Some("30d"), MaintainOptions::default(), vec![70, 99]),
            (Some("30d"), inline.clone(), vec![99]),
            (Some("90d"), MaintainOptions::default(), vec![60, 69, 70, 99]),
            (None, MaintainOptions::default(), vec![60, 69, 70, 99]),
        ] {
            let c = contract(&retention.map(|r| (property::RETENTION, r)).into_iter().collect::<Vec<_>>());
            let plan = compaction_plan(&c, &files, &opts, now);
            let partitions: Vec<_> = plan.groups.iter().filter_map(|g| g.partition).collect();
            assert_eq!((partitions, plan.more_to_compact), (want, false), "{retention:?}");
        }
    }

    #[test]
    fn full_compaction_rewrites_small_partitions_whole_and_runs_of_small_files_otherwise() {
        let c = contract(&[]);
        let opts = MaintainOptions::default();
        // In commit order: 0, 2, 1. A single small file is left alone.
        let files = [file("a", 1, MB, 1), file("b", 1, MB, 3), file("c", 1, MB, 2), file("d", 2, MB, 1)];
        let plan = compaction_plan(&c, &files, &opts, 0);
        assert_eq!(groups(&plan), [vec![0, 2, 1]]);
        assert!(!plan.more_to_compact);

        // Over twice the target: only the runs of small files, never across a large one.
        let big = 90 * MB;
        let files = [
            file("a", 1, MB, 1),
            file("b", 1, MB, 2),
            file("c", 1, big, 3),
            file("d", 1, MB, 4),
            file("e", 1, big, 5),
            file("f", 1, big, 6),
        ];
        assert_eq!(groups(&compaction_plan(&c, &files, &opts, 0)), [vec![0, 1]]);
        // An unsorted file rewrites the whole partition.
        let mut unsorted = files;
        unsorted[4].sorted = false;
        assert_eq!(groups(&compaction_plan(&c, &unsorted, &opts, 0)), [vec![0, 1, 2, 3, 4, 5]]);
        // Not if none can be told to be sorted.
        let c = Contract { key_sort_orders: vec![], ..c };
        assert_eq!(groups(&compaction_plan(&c, &unsorted, &opts, 0)), [vec![0, 1]]);
    }

    /// A partition can have files past the retention beside others with later rows. While they wait for a rollup, the
    /// others aren't merged across them.
    #[test]
    fn nothing_is_merged_across_a_file_past_the_retention() {
        let c = contract(&[(property::RETENTION, "30d")]);
        let now = 100 * DAY + DAY / 2;
        let mut files = [1, 2, 3, 4, 5].map(|sequence_number| file("f", 60, MB, sequence_number));
        for later in [0, 1, 3, 4] {
            files[later].newest_time = Some(80 * DAY);
        }
        let tiered = MaintainOptions { tiered: true, ..MaintainOptions::default() };
        for opts in [MaintainOptions::default(), tiered] {
            assert_eq!(groups(&compaction_plan(&c, &files, &opts, now)), [vec![0, 1], vec![3, 4]]);
        }
    }

    /// A key the file holds may have been written before or after it.
    #[test]
    fn nothing_is_merged_across_a_file_that_stays() {
        let c = contract(&[]);
        let mut files = ["a", "b", "c", "d", "e"].map(|path| file(path, 1, MB, 0));
        for (file, sequence_number) in files.iter_mut().zip(1..) {
            file.sequence_number = sequence_number;
        }
        let tiered = MaintainOptions { tiered: true, ..MaintainOptions::default() };
        for opts in [MaintainOptions::default(), tiered] {
            files[2].matches = false;
            assert_eq!(groups(&compaction_plan(&c, &files, &opts, 0)), [vec![0, 1], vec![3, 4]]);
            // One file is left on each side: nothing to merge, also if the one that stays is unsorted.
            (files[2].matches, files[1].matches, files[3].matches) = (true, false, false);
            files[1].sorted = false;
            assert_eq!(compaction_plan(&c, &files, &opts, 0), CompactionPlan::default());
            (files[1].matches, files[3].matches) = (true, true);
            files[1].sorted = true;
        }
    }

    #[test]
    fn tiered_compaction_merges_runs_of_one_size_tier() {
        let c = contract(&[]);
        let opts = MaintainOptions { tiered: true, min_small_files: 3, ..MaintainOptions::default() };
        let tiny = 1000;
        let files = [
            file("a", 1, tiny, 1),
            file("b", 1, tiny, 2),
            file("c", 1, tiny, 3),
            file("d", 1, 4 * MB, 4),
            file("e", 1, tiny, 5),
            file("f", 1, tiny, 6),
        ];
        assert_eq!(groups(&compaction_plan(&c, &files, &opts, 0)), [vec![0, 1, 2]]);
    }

    #[test]
    fn cold_partitions_are_rewritten_whole_once_data_moves_on() {
        let c = contract(&[]);
        let day = |d: i64| i32::try_from(d).unwrap();
        let mut opts = MaintainOptions {
            tiered: true,
            min_small_files: 8,
            cold_after: Some(Duration::from_secs(3600)),
            partitions: Some([Some(day(3))].into()),
            ..MaintainOptions::default()
        };
        let mut files = vec![file("a", day(1), 1000, 1), file("b", day(1), 1000, 2), file("c", day(3), 1000, 3)];
        files[2].newest_time = Some(3 * DAY + 1);
        // Day 1 is over for an hour. A backfill of old rows is merged at any later time.
        let cold = 2 * DAY + 3600 * 1_000_000;
        for now in [cold, 3 * DAY + 1, 20_000 * DAY] {
            assert_eq!(groups(&compaction_plan(&c, &files, &opts, now)), [vec![0, 1]], "{now}");
        }
        // With a row from 100 years ahead, day 1 isn't over before that. Neither is it with a clock that is behind.
        for newest in [3 * DAY + 1, 36_500 * DAY] {
            files[2].newest_time = Some(newest);
            assert_eq!(compaction_plan(&c, &files, &opts, cold - 1).groups, [], "{newest}");
            assert_eq!(groups(&compaction_plan(&c, &files, &opts, cold)), [vec![0, 1]], "{newest}");
        }
        // The clock alone doesn't make it cold: the next rows of a backfill can be of the same day.
        files[2].newest_time = Some(cold - 1);
        assert_eq!(compaction_plan(&c, &files, &opts, 20_000 * DAY).groups, []);
        files[2].newest_time = Some(cold);
        opts.cold_after = None;
        assert_eq!(compaction_plan(&c, &files, &opts, 20_000 * DAY).groups, []);
    }

    /// Files that come after a day was merged don't rewrite it each time: they wait until they are worth it, and are merged
    /// with each other meanwhile.
    #[test]
    fn late_files_wait_beside_the_file_of_a_cold_partition() {
        const NONE: [Vec<usize>; 0] = [];
        let c = contract(&[]);
        let paths: Vec<String> = (0..12).map(|i| format!("f{i:02}")).collect();
        // The day's file, `n` late ones of `size`, and a file of today.
        let files = |n: usize, size: u64| -> Vec<PlanFile<'_>> {
            let sizes = std::iter::once(60 * MB).chain(std::iter::repeat_n(size, n));
            let day = (1i64..)
                .zip(sizes)
                .zip(&paths)
                .map(|((commit, size), path)| PlanFile { path, ..file("", 1, size, commit) });
            day.chain([file("today", 3, MB, 50)]).collect()
        };
        let options = |late| MaintainOptions {
            tiered: true,
            min_small_files: 4,
            cold_after: Some(Duration::from_secs(3600)),
            late,
            ..MaintainOptions::default()
        };
        let late = LateFiles { percent: 10, wait_ms: 3_600_000, settled: 0 };
        let planned = |files: &[PlanFile<'_>], late| groups(&compaction_plan(&c, files, &options(late), 10 * DAY));
        let whole = |n: usize| vec![(0..=n).collect::<Vec<_>>()];

        assert_eq!(planned(&files(1, MB), None), [vec![0, 1]], "without the setting, each late file rewrites the day");
        assert_eq!(planned(&files(3, MB), Some(late)), NONE, "too few for a merge, and too small for the day");
        assert_eq!(planned(&files(4, MB), Some(late)), [vec![1, 2, 3, 4]], "a merge of the late files only");
        assert_eq!(planned(&files(2, 4 * MB), Some(late)), whole(2), "a tenth of the day's file");
        assert_eq!(planned(&files(1, 5 * MB), Some(late)), NONE);
        let quiet = |settled| Some(LateFiles { settled, ..late });
        assert_eq!(planned(&files(2, MB), quiet(2)), NONE, "the last one, of commit 3, came lately");
        assert_eq!(planned(&files(2, MB), quiet(3)), whole(2), "no file has come for long enough");
        let mut unsorted = files(1, MB);
        unsorted[1].sorted = false;
        let c = Contract { key_sort_orders: vec![1], ..contract(&[]) };
        assert_eq!(groups(&compaction_plan(&c, &unsorted, &options(Some(late)), 10 * DAY)), whole(1));
    }

    /// One append merges late files into the day when they have the share, or when none has come for long enough.
    #[test]
    fn one_append_merges_late_files_into_a_cold_partition() {
        let summary = HashMap::from([(summary::MAINTAINS.to_string(), "all".to_string())]);
        let day = Chunk::Day.start_micros(4).unwrap() / 1000;
        let who = |size: u64, every_ms: i64| {
            let files = [file("day", 1, 60 * MB, 1), file("late", 1, size, 2), file("today", 3, MB, 3)];
            let commits: Vec<_> = (1..=20).map(|n| PastCommit::new(n, day + n * every_ms, &summary)).collect();
            let merges = |own: i64| {
                let commits = commits.iter().filter(|c| c.sequence_number <= own).copied();
                let now = day + own * every_ms;
                let opts = MaintainOptions::inline(&contract(&[]), commits, Appended::new(own, [Some(3)].into()), now);
                !compaction_plan(&contract(&[]), &files, &opts, now * 1000).groups.is_empty()
            };
            (3..=20).filter(|&own| merges(own)).collect::<Vec<_>>()
        };
        assert_eq!(who(20 * MB, 1000), [3, 19], "the append that says that the day is over, and then the 17th one");
        assert_eq!(who(MB, 1000), [0; 0], "too small, and the last file came seconds ago");
        assert_eq!(who(MB, 6 * 60_000)[0], 12, "an hour after the late file");
    }

    /// Eight processes append at the same time, some of them late rows. In half of the histories, some end before their maintenance. No two that run
    /// at the same time rewrite the day, and once no more late rows come, one of them does. Meanwhile few files wait.
    #[test]
    fn late_files_are_merged_by_one_of_several_writers() {
        let mut state = 1_u64;
        let mut random = |n: u64| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % n
        };
        let day = Chunk::Day.start_micros(4).unwrap() / 1000;
        let said = |late| Maintains::All.summary(Chunk::Day.start_micros(if late { 1 } else { 3 }).ok());
        let (on_time, late) = (said(false).collect::<HashMap<_, _>>(), said(true).collect::<HashMap<_, _>>());
        let (mut rewrites, mut together, mut merges, mut twice, mut most) = (0, 0, 0, 0, 0);
        for history in 0..60 {
            let dies = history % 2 == 1;
            let max = 64 + random(100);
            let c =
                contract(&[(property::MAX_SNAPSHOTS, &max.to_string()), (property::AUTO_MAINTAIN_BY, "one-append")]);
            let case = format!("history {history}, {max} snapshots");
            // From one late append in 40 to all, of up to 1 MB, and appends each 50 ms to each 2 minutes.
            let (share, size, every_ms) =
                (1 + random(40), 1 + random(MB), [50, 1000, 20_000, 120_000][usize::try_from(random(4)).unwrap()]);
            let mut files = vec![file("day", 1, 50 * MB, 1)];
            let mut commits = vec![PastCommit::new(1, day, &on_time)];
            let (mut n, mut waiting) = (1_i64, 0);
            for round in 0..120 {
                let (first, now) = (n + 1, day + 1000 + round * every_ms);
                for _ in 0..8 {
                    n += 1;
                    let is_late = round < 80 && random(40) < share;
                    let added = if is_late { file("late", 1, size, n) } else { file("today", 3, 2 * MB, n) };
                    files.push(added);
                    commits.push(PastCommit::new(n, now, if is_late { &late } else { &on_time }));
                }
                let mut merged: Vec<Vec<usize>> = vec![];
                for own in first..=n {
                    let partition = files.iter().find(|f| f.added_by == own).unwrap().partition;
                    let appended = Appended::new(own, [partition].into());
                    // It ended before.
                    if dies && random(10) == 0 {
                        continue;
                    }
                    let opts = MaintainOptions::inline(&c, commits.iter().copied(), appended, now);
                    merged.extend(groups(&compaction_plan(&c, &files, &opts, now * 1000)));
                }
                let of_day: Vec<_> = merged.iter().filter(|m| m.contains(&0)).collect();
                // If three whose turn it was ended, it is everyone's.
                assert!(dies || of_day.len() <= 1, "{case}, round {round}: {} rewrite the day", of_day.len());
                together += usize::from(of_day.len() > 1);
                rewrites += of_day.len();
                let (mut taken, mut kept) = (HashSet::new(), HashSet::new());
                merged.retain(|group| files[group[0]].partition == Some(1));
                for group in merged {
                    merges += 1;
                    // Small files that were left for long are everyone's turn. The first commit counts.
                    if !group.iter().all(|i| taken.insert(*i)) {
                        twice += 1;
                        continue;
                    }
                    n += 1;
                    commits.push(PastCommit {
                        newest_time: None,
                        maintains: None,
                        ..PastCommit::new(n, now, &on_time)
                    });
                    let size = group.iter().map(|&i| files[i].size).sum();
                    let newest = group.iter().map(|&i| files[i].sequence_number).max().unwrap();
                    files[group[0]] = PlanFile { added_by: n, ..file("merged", 1, size, newest) };
                    kept.insert(group[0]);
                }
                // Today's files don't matter here, other than the newest one's time.
                let last = files.len() - 1;
                let mut i = 0;
                files.retain(|f| {
                    i += 1;
                    (kept.contains(&(i - 1)) || !taken.contains(&(i - 1))) && (f.partition == Some(1) || i > last)
                });
                files.sort_by_key(|f| (f.partition, f.sequence_number, std::cmp::Reverse(f.size)));
                if !files.iter().any(|f| f.partition == Some(3)) {
                    files.push(file("today", 3, 2 * MB, n));
                }
                let listed = usize::try_from(max).unwrap();
                if commits.len() >= listed + EXPIRE_BATCH {
                    commits.drain(..commits.len() - listed);
                }
                waiting = files.iter().filter(|f| f.partition == Some(1) && is_small(&c, f)).count();
                most = most.max(waiting);
            }
            // A day of more than two target sizes isn't rewritten: only small files next to each other are merged there.
            let day: Vec<_> = files.iter().filter(|f| f.partition == Some(1)).collect();
            let small_day = day.iter().map(|f| f.size).sum::<u64>() <= 2 * c.target_file_size;
            let done =
                if small_day { waiting <= 1 } else { !day.windows(2).any(|f| f.iter().all(|f| is_small(&c, f))) };
            assert!(done, "{case}: {waiting} left, {share} of 40 late, {size} bytes, every {every_ms} ms");
        }
        let counts = format!("{rewrites} rewrites, {together} at once, {merges} merges, {twice} twice, {most} files");
        assert!(rewrites > 100 && together * 100 < rewrites && twice * 100 < merges && most < 60, "{counts}");
    }

    /// The merged file takes the place of the newest one in it: a file of the same commit that stays beside it can have
    /// newer rows of the older files' keys.
    #[test]
    fn older_files_are_merged_with_all_files_of_a_commit_or_none() {
        let c = contract(&[]);
        let paths: Vec<String> = (0..26).map(|i| format!("f{i:02}")).collect();
        let commits = |of: &dyn Fn(usize) -> i64, size: &dyn Fn(usize) -> u64, n: usize| -> Vec<PlanFile<'_>> {
            (0..n).map(|i| PlanFile { path: &paths[i], ..file("", 1, size(i), of(i)) }).collect()
        };
        let small = |_| MB;
        let tiered = |min_small_files| MaintainOptions { tiered: true, min_small_files, ..MaintainOptions::default() };
        let full = MaintainOptions::default();
        let planned = |files: &[PlanFile<'_>], opts: &MaintainOptions| {
            let plan = compaction_plan(&c, files, opts, 0);
            (groups(&plan), plan.more_to_compact)
        };

        // The last commit has two files, the second of them in another size tier, or too large to be merged.
        for last in [60 * MB, 20 * MB] {
            let files = commits(&|i| [1, 2, 3, 3][i], &|i| if i == 3 { last } else { MB }, 4);
            assert_eq!(planned(&files, &tiered(2)), (vec![vec![0, 1]], false));
        }
        // It has one that can't be matched with the table's columns.
        let mut files = commits(&|i| [1, 2, 3, 3, 3, 4][i], &small, 6);
        files[3].matches = false;
        for opts in [&tiered(2), &full] {
            assert_eq!(
                planned(&files, opts),
                (vec![vec![0, 1], vec![4, 5]], false),
                "a newer commit can take the rest"
            );
        }
        files[1].sequence_number = 3;
        assert_eq!(
            planned(&files, &full),
            (vec![vec![4, 5], vec![1, 2]], false),
            "one file is left, and those of the commit are merged with each other"
        );

        // It has one that is past the retention and waits for a rollup, while the others have later rows.
        let (now, day) = (100 * DAY + DAY / 2, contract(&[(property::RETENTION, "30d")]));
        let mut files = commits(&|i| [1, 2, 3, 3][i], &small, 4);
        for later in [0, 1, 2] {
            files[later].newest_time = Some(80 * DAY);
        }
        for opts in [&tiered(2), &full] {
            assert_eq!(groups(&compaction_plan(&day, &files, opts, now)), [vec![0, 1]]);
        }

        // More files than a merge takes: 12 commits of one file and one of 14, or a commit of all of them.
        let files = commits(&|i| i64::try_from(i.min(12)).unwrap(), &small, 26);
        assert_eq!(planned(&files, &full), (vec![(0..12).collect(), (12..26).collect()], true));
        let files = commits(&|_| 1, &small, 26);
        assert_eq!(planned(&files, &full), (vec![(0..24).collect()], true));
        // A part of one file isn't written again.
        let files = commits(&|i| i64::from(i > 0), &small, 25);
        assert_eq!(planned(&files, &full), (vec![(1..25).collect()], true));
    }

    #[test]
    fn large_groups_are_merged_in_parts_and_runs_stop_at_max_bytes() {
        let c = contract(&[]);
        let paths: Vec<String> = (0..50).map(|i| format!("f{i:02}")).collect();
        let files: Vec<PlanFile<'_>> = paths
            .iter()
            .zip(0..)
            .map(|(p, i)| PlanFile {
                path: p,
                partition: Some(1),
                size: MB,
                sequence_number: i,
                added_by: i,
                sorted: true,
                oldest_time: None,
                newest_time: None,
                matches: true,
            })
            .collect();
        let plan = compaction_plan(&c, &files, &MaintainOptions::default(), 0);
        let sizes: Vec<usize> = plan.groups.iter().map(|g| g.files.len()).collect();
        assert_eq!(sizes, [17, 17, 16], "balanced parts of at most {MAX_MERGE_INPUTS}");
        assert_eq!(plan.groups.iter().flat_map(|g| g.files.clone()).collect::<Vec<_>>(), (0..50).collect::<Vec<_>>());
        assert!(plan.more_to_compact);

        let capped = MaintainOptions { max_bytes: Some(20 * MB), ..MaintainOptions::default() };
        let plan = compaction_plan(&c, &files[..20], &capped, 0);
        assert_eq!((plan.groups.len(), plan.more_to_compact), (1, false));
        let capped = MaintainOptions { max_bytes: Some(MB), ..MaintainOptions::default() };
        let plan = compaction_plan(&c, &files, &capped, 0);
        assert_eq!((plan.groups.len(), plan.more_to_compact), (1, true), "at least one group");
    }

    /// Large files of another engine's sort order are rewritten in parts. A part without one would come out as it is, so
    /// each run with a limit would start with it again, and never get to the others.
    #[test]
    fn parts_that_gain_nothing_are_left_out() {
        let c = contract(&[]);
        let paths: Vec<String> = (0..30).map(|i| format!("f{i:02}")).collect();
        let mut files: Vec<PlanFile<'_>> =
            paths.iter().zip(1..).map(|(path, i)| PlanFile { path, ..file("", 1, 100 * MB, i) }).collect();
        files[20].sorted = false;
        for max_bytes in [None, Some(200 * MB)] {
            let opts = MaintainOptions { max_bytes, ..MaintainOptions::default() };
            let plan = compaction_plan(&c, &files, &opts, 0);
            assert_eq!((groups(&plan), plan.more_to_compact), (vec![(15..30).collect()], true));
        }
        files[20].sorted = true;
        assert_eq!(compaction_plan(&c, &files, &MaintainOptions::default(), 0), CompactionPlan::default());
        // Without a sort order by the key, a merged file can't be told to be sorted either.
        let c = Contract { key_sort_orders: vec![], ..c };
        for f in &mut files {
            f.sorted = false;
        }
        assert_eq!(compaction_plan(&c, &files, &MaintainOptions::default(), 0), CompactionPlan::default());
    }

    #[test]
    fn retention_drops_partitions_that_ended_before_the_cutoff() {
        let c = contract(&[(property::RETENTION, "2d")]);
        // The cutoff is within day 8, which stays, with the series last seen in it.
        let now = 10 * DAY + DAY / 2;
        let mut files = [6, 8, 6, 5, 5].map(|day| file("f", day, MB, 1));
        files[4].partition = None;
        let plan = retention_plan(&c, now, None, &files).unwrap();
        assert_eq!((plan.kept_from, plan.files, plan.partitions), (5 * DAY, vec![0, 2, 3], 2));
        files[4].oldest_time = None;
        assert_eq!(retention_plan(&c, now, None, &files).unwrap().kept_from, 8 * DAY);
        // Nothing was in day 7, so a row for it that arrives later finds a bucket that lost none.
        assert_eq!(plan.dropped_before, Some(7 * DAY));
        assert_eq!(retention_plan(&c, now, None, &files[1..2]).unwrap().dropped_before, None);
        assert_eq!(retention_plan(&contract(&[]), now, None, &files), None);
    }

    /// A file whose rows are from another time than its partition goes when both are past the retention.
    #[test]
    fn retention_keeps_files_with_rows_from_after_the_cutoff() {
        let c = contract(&[(property::RETENTION, "2d")]);
        let now = 10 * DAY + DAY / 2;
        let of = |day, oldest, newest| PlanFile { oldest_time: oldest, newest_time: newest, ..file("f", day, MB, 1) };
        for (files, kept_from, dropped, dropped_before, partitions, case) in [
            (vec![of(3, Some(8 * DAY), Some(9 * DAY))], 8 * DAY, vec![], None, 0, "recent rows"),
            (vec![of(3, Some(4 * DAY), Some(8 * DAY))], 4 * DAY, vec![], None, 0, "old rows and a recent one"),
            (vec![of(3, Some(4 * DAY), Some(8 * DAY - 1))], 8 * DAY, vec![0], Some(8 * DAY), 1, "rows after their day"),
            (vec![of(3, Some(DAY), Some(DAY))], 8 * DAY, vec![0], Some(4 * DAY), 1, "rows before their day"),
            (vec![of(3, None, None)], 8 * DAY, vec![0], Some(4 * DAY), 1, "no times recorded"),
            (vec![of(9, Some(DAY), Some(DAY))], DAY, vec![], None, 0, "old rows in a recent day"),
            (vec![file("f", 3, MB, 1), of(3, None, Some(9 * DAY))], 8 * DAY, vec![0], Some(4 * DAY), 0, "one of two"),
        ] {
            let plan = retention_plan(&c, now, None, &files).unwrap();
            assert_eq!((plan.kept_from, plan.files), (kept_from, dropped), "{case}");
            assert_eq!((plan.dropped_before, plan.partitions), (dropped_before, partitions), "{case}");
        }
    }

    /// Partitions from `keep_from` on stay, whole, and what the plan says of the time before is about the others.
    #[test]
    fn retention_keeps_what_it_is_told_to() {
        let c = contract(&[(property::RETENTION, "2d")]);
        let now = 10 * DAY + DAY / 2;
        let files = [4, 5, 6, 8].map(|day| file("f", day, MB, 1));
        let plan = |keep_from| retention_plan(&c, now, Some(keep_from), &files).unwrap();
        for keep_from in [6 * DAY, 6 * DAY + 1, 7 * DAY - 1] {
            let plan = plan(keep_from);
            assert_eq!((plan.kept_from, plan.dropped_before), (6 * DAY, Some(6 * DAY)), "{keep_from}");
            assert_eq!((plan.files, plan.partitions), (vec![0, 1], 2), "{keep_from}");
        }
        assert_eq!(plan(20 * DAY).kept_from, 8 * DAY, "not longer than the retention says");
        assert_eq!((plan(i64::MIN).files, plan(i64::MIN).dropped_before), (vec![], None));
    }

    #[test]
    fn expiry_keeps_the_newest_the_current_and_referenced_snapshots() {
        let c = contract(&[(property::MIN_SNAPSHOTS, "2"), (property::MAX_SNAPSHOTS, "4")]);
        let now = 10_000_000;
        let snapshots: Vec<SnapshotTime> =
            (1..=6).map(|id| SnapshotTime { id, sequence_number: id, timestamp_ms: now - 1000 * (7 - id) }).collect();
        // All within the retention (1 hour): only those past max_snapshots go.
        assert_eq!(expired_snapshots(&c, &snapshots, Some(6), &HashSet::<i64>::new(), now), [2, 1]);
        assert_eq!(expired_snapshots(&c, &snapshots, Some(6), &HashSet::from([1]), now), [2]);
        // Older than the retention: all past min_snapshots, but not the current one.
        let later = now + 3_600_000 * 2;
        assert_eq!(expired_snapshots(&c, &snapshots, Some(3), &HashSet::<i64>::new(), later), [4, 2, 1]);
        let kept = contract(&[(property::KEEP_SNAPSHOTS_UNTIL, &(later + 1).to_string())]);
        assert_eq!(expired_snapshots(&kept, &snapshots, Some(6), &HashSet::<i64>::new(), later), Vec::<i64>::new());
    }

    /// Those of a TypeScript writer up to 0.7.0 whose clock was behind have the time of the change before them, and those
    /// that a catalog commits together have one, too.
    #[test]
    fn of_snapshots_with_the_same_time_expiry_keeps_the_last_ones() {
        let c = contract(&[(property::MIN_SNAPSHOTS, "2"), (property::MAX_SNAPSHOTS, "4")]);
        let made = 10_000_000;
        let snapshots: Vec<SnapshotTime> =
            (1..=6).map(|id| SnapshotTime { id, sequence_number: id, timestamp_ms: made }).collect();
        for order in [snapshots.clone(), snapshots.into_iter().rev().collect()] {
            let expired = |now| expired_snapshots(&c, &order, Some(6), &HashSet::<i64>::new(), now);
            assert_eq!(expired(made - 7_200_000), [2, 1], "the clock is two hours behind");
            assert_eq!(expired(made + 7_200_000), [4, 3, 2, 1]);
        }
    }

    /// Only versions older than the metadata log go, whatever its length: commits rely on it (see
    /// [`Pruning`]). A log of `n` entries at version `v` holds versions `v - n` to `v - 1`.
    #[test]
    fn old_metadata_files_beyond_the_log_are_pruned() {
        let pruned = |version: u64, log_len: usize| {
            pruned(Pruning::new(&(1..=version).collect(), version, log_len), |_| Some(Owner::Table))
        };
        assert_eq!(pruned(6, 2), [1, 2], "the log holds 4 and 5; the one before it stays too");
        for version in 1..40 {
            for log_len in 0..45 {
                let gone = pruned(version, usize::try_from(log_len).unwrap());
                let oldest_in_log = version - (version - 1).min(log_len);
                assert!(gone.iter().all(|&v| v < oldest_in_log), "v{version}, a log of {log_len}: {gone:?}");
                assert_eq!(gone, (1..version.saturating_sub(log_len + 1)).collect::<Vec<_>>());
            }
        }
        let listed = BTreeSet::from([1, 2, 5, 7, 8, 9, 10, 11, 12]);
        assert_eq!(Pruning::new(&listed, 12, 1).to_read().collect::<Vec<_>>(), [9, 8, 7, 5, 2, 1]);
    }

    /// What is deleted if `owner` says whose the file of each version is.
    fn pruned(mut pruning: Pruning, owner: impl Fn(u64) -> Option<Owner>) -> Vec<u64> {
        for version in pruning.to_read() {
            if !pruning.read(owner(version)) {
                break;
            }
        }
        pruning.finish()
    }

    /// Below the marker of a dropped table, the numbers are dead. The marker says so, and stays.
    #[test]
    fn metadata_files_are_pruned_by_whose_they_are() {
        let pruning = Pruning::new(&(1..=30).collect(), 30, 2);
        let of = |v| match v {
            20 => Some(Owner::Marker),
            21.. => Some(Owner::Table),
            _ => Some(Owner::Other),
        };
        let expected: Vec<u64> = (1..=19).chain(21..=26).collect();
        assert_eq!(pruned(pruning.clone(), of), expected);
        // Those of a table that was dropped without its files stay, whatever is below it.
        let kept = |v| if v == 20 { Some(Owner::KeepingMarker) } else { of(v) };
        assert_eq!(pruned(pruning.clone(), kept), (21..=26).collect::<Vec<_>>());
        assert_eq!(
            pruned(pruning.clone(), |v| if v == 10 { Some(Owner::Marker) } else { kept(v) }),
            (21..=26).collect::<Vec<_>>()
        );
        // Once the next table is dropped with its files, they go, too.
        assert_eq!(pruned(pruning.clone(), |v| if v == 10 { Some(Owner::KeepingMarker) } else { of(v) }), expected);
        // An older marker goes.
        assert_eq!(pruned(pruning.clone(), |v| if v == 10 { Some(Owner::Marker) } else { of(v) }), expected);
        // Without one, what isn't the table's stays, or is gone already.
        assert_eq!(pruned(pruning.clone(), |v| (v < 26).then_some(Owner::Table)), (1..=25).collect::<Vec<_>>());
        assert_eq!(pruned(pruning, |v| of(v).filter(|&owner| owner != Owner::Marker)), (21..=26).collect::<Vec<_>>());
        // After a limit, the rest waits for the next expiry.
        let pruning = Pruning::new(&(1..=500).collect(), 500, 0);
        let few = pruned(pruning, |v| Some(if (100..=450).contains(&v) { Owner::Other } else { Owner::Table }));
        assert_eq!(few, (451..=498).collect::<Vec<_>>());
    }

    /// A file that can't be read keeps those above it, and those below go: also the ones below a marker.
    #[test]
    fn a_metadata_file_that_cannot_be_read_keeps_those_above_it() {
        let pruned = |failing: u64| {
            let mut pruning = Pruning::new(&(1..=30).collect(), 30, 2);
            for version in pruning.to_read() {
                let owner = if version == 20 { Owner::Marker } else { Owner::Table };
                if !if version == failing { pruning.failed() } else { pruning.read(Some(owner)) } {
                    break;
                }
            }
            pruning.finish()
        };
        assert_eq!(pruned(24), (1..=19).chain(21..=23).collect::<Vec<_>>());
        assert_eq!(pruned(21), (1..=19).collect::<Vec<_>>());
        // Those below the marker aren't read.
        assert_eq!(pruned(5), (1..=19).chain(21..=26).collect::<Vec<_>>());
    }

    #[test]
    fn a_metadata_file_says_whose_it_is() {
        let table = br#"{"table-uuid": "aaaa"}"#;
        assert_eq!(Owner::of("AAAA", table), Owner::Table);
        assert_eq!(Owner::of("bbbb", table), Owner::Other);
        assert_eq!(Owner::of("aaaa", b"?"), Owner::Other);
        let marker = Dropped::new(Some("aaaa".into()), 1);
        assert_eq!(Owner::of("aaaa", marker.to_json().as_bytes()), Owner::Marker);
        assert_eq!(Owner::of("aaaa", marker.keeping_files().to_json().as_bytes()), Owner::KeepingMarker);
    }

    #[test]
    fn missing_objects_are_skipped_only_for_expired_snapshots() {
        assert_eq!(Missing::Skip.check(1, "m.avro"), Ok(()));
        let err = Missing::Error.check(1, "m.avro").unwrap_err();
        assert!(err.to_string().starts_with("m.avro, used by snapshot 1, is missing"), "{err}");
    }

    #[test]
    fn inline_maintenance_expires_in_batches() {
        let c = contract(&[(property::MAX_SNAPSHOTS, "10"), (property::MIN_SNAPSHOTS, "2")]);
        let now = 1_000_000_000;
        let every = Contract { auto_maintain_by: AutoMaintainBy::EveryAppend, ..c.clone() };
        // `n` commits, of which the first ones are `old`, up to the append that the maintenance is for.
        let inline = |c: &Contract, n: i64, old: i64| {
            let of = [(summary::MAINTAINS.to_string(), "all".to_string())].into();
            let commits = (1..=n).map(|i| PastCommit::new(i, if i <= old { 0 } else { now }, &of));
            MaintainOptions::inline(c, commits, Appended::new(n, HashSet::new()), now)
        };
        for c in [&c, &every] {
            assert!(!inline(c, 29, 0).expire && inline(c, 30, 0).expire && !inline(c, 21, 20).expire);
            let old = inline(c, 22, 21);
            assert!(old.expire && old.tiered && old.rollups == RollupRefresh::Due);
        }
        // The append that made it due does it, and others if that one doesn't.
        let expire = |c| (30..=81).filter(|&n| inline(c, n, 0).expire).collect::<Vec<_>>();
        assert_eq!(expire(&c), [30, 46, 62, 78, 79, 80, 81]);
        assert_eq!(expire(&every), (30..=81).collect::<Vec<_>>());
    }

    #[test]
    fn steps_turn_off_what_callers_skip() {
        let o = MaintainOptions::from(MaintainSteps { rollups: false, expire: false, ..MaintainSteps::default() });
        assert!(o.compact && o.retention && !o.expire && o.rollups == RollupRefresh::Never);
    }

    #[test]
    fn reports_serialize_their_duration_in_seconds() {
        let r = MaintainReport { duration: Duration::from_millis(1500), ..MaintainReport::default() };
        let json = serde_json::to_value(&r).unwrap();
        assert_eq!(json["seconds"], 1.5);
        assert_eq!(json["more_to_compact"], false);
    }
}
