//! What maintenance does, decided without I/O for both writers (spec 20): its options and report,
//! which files compaction merges, which partitions retention drops, which snapshots expire, which
//! metadata files go, and what an expiry must not lose. The engine (`timelake::maintain`) and the
//! shared writer ([`super::maintain`]) read files and commit around these.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::hash::BuildHasher;
use std::time::Duration;

use parquet::file::metadata::ParquetMetaData;
use serde::{Serialize, Serializer};

use crate::commit::{Dropped, is_table};
use crate::{Contract, duration_micros};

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
/// The most files one merge reads at once, which limits how many requests and footers it takes before it starts. What it
/// holds of their rows is up to `compact-memory`. A larger group is merged in parts, which later runs merge again.
pub const MAX_MERGE_INPUTS: usize = 24;
/// How often a run plans retention or compaction, if other processes replace files it works on each time. Every plan of
/// a compaction costs a rewrite; a run after that one starts with fewer files.
pub const MAX_PLANS: usize = 4;
/// Inline maintenance expires snapshots in batches of about this many, not after every commit.
const EXPIRE_BATCH: usize = 20;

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
    /// In tiered mode, partitions whose end is this much older than the newest data in the table
    /// are rewritten whole once they have two small files, touched by the append or not: data
    /// stops arriving there, and one sorted, duplicate-free file reads fastest.
    pub cold_after: Option<Duration>,
    /// Stop compacting once the files this run read reach this many bytes (at least one group is
    /// compacted); the next run continues. Merges that were lost to another process count too, and after one of them the
    /// run only merges what still fits.
    pub max_bytes: Option<u64>,
    /// How many bytes a merge may hold of its files in memory ([`crate::maintain::Pieces`]).
    /// `None`: as the table's `compact-memory` says.
    pub memory: Option<u64>,
    /// Which of the table's rollups to bring up to date, after compaction.
    pub rollups: RollupRefresh,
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
            max_bytes: None,
            memory: None,
            rollups: RollupRefresh::Always,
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
}

impl Default for MaintainSteps {
    fn default() -> Self {
        Self { compact: true, retention: true, rollups: true, expire: true }
    }
}

impl From<MaintainSteps> for MaintainOptions {
    fn from(steps: MaintainSteps) -> Self {
        Self {
            compact: steps.compact,
            retention: steps.retention,
            expire: steps.expire,
            rollups: if steps.rollups { RollupRefresh::Always } else { RollupRefresh::Never },
            ..Self::default()
        }
    }
}

impl MaintainOptions {
    /// What maintenance runs inline after an append that touched `partitions`, on a table whose
    /// snapshots were made at `snapshot_times` (ms since the epoch): size tiers of those partitions
    /// and cold ones, retention, rollups that are due, and expiry in batches.
    pub fn inline(
        contract: &Contract,
        snapshot_times: impl IntoIterator<Item = i64>,
        partitions: HashSet<Option<i32>>,
        now_ms: i64,
    ) -> Self {
        let (n, oldest) = snapshot_times.into_iter().fold((0, i64::MAX), |(n, oldest), t| (n + 1, oldest.min(t)));
        let c = contract;
        Self {
            compact: true,
            retention: c.retention.is_some(),
            expire: n >= c.max_snapshots.saturating_add(EXPIRE_BATCH)
                || (n >= c.min_snapshots.saturating_add(EXPIRE_BATCH) && oldest < c.snapshot_cutoff_ms(now_ms)),
            min_small_files: c.compact_min_files,
            partitions: Some(partitions),
            tiered: true,
            cold_after: c.compact_cold_after,
            max_bytes: None,
            memory: None,
            rollups: RollupRefresh::Due,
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
    /// `true`: there is more to merge. This run stopped at `max_bytes`, or merged a group in parts, because it has more than
    /// [`MAX_MERGE_INPUTS`] files or takes more than `compact-memory`. `false`: usually nothing, but another
    /// run can find something, since how large the new files are is only known after the merge (#442).
    pub more_to_compact: bool,
    /// The data files that compaction would have merged but left alone, because their columns can't
    /// be matched with the table's for certain. Later runs leave them alone too.
    pub files_unmatched: Vec<String>,
    /// The files compaction left alone because merging them takes more memory than `compact-memory`: one that has to be
    /// sorted takes more on its own, or no two of them fit.
    pub files_too_large: Vec<String>,
    /// Partitions dropped by retention.
    pub partitions_dropped: usize,
    /// Data files dropped by retention.
    pub files_dropped: usize,
    /// Rows in them, with those of a series and time that a later row had replaced.
    pub rows_dropped: u64,
    /// The partitions that count as dropped although they are there: Timelake 0.7.0 or older dropped them without a
    /// record, by what the rollups count, and rows arrived for them later. Their buckets in the rollups stay as they
    /// are, and queries on the raw table read its rows. Only the run that begins the record names them.
    pub partitions_taken_for_dropped: Vec<String>,
    /// Rollups that took new rows.
    pub rollups_refreshed: usize,
    /// Rows appended to them.
    pub rollup_rows: u64,
    /// Rows rollups will never have, counted for each rollup: retention dropped them, or the rest of their bucket,
    /// before a refresh saw them. Counted by file, so rows that they do have count too once compaction merged both.
    pub rollup_rows_skipped: u64,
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
    /// Time taken.
    #[serde(rename = "seconds", serialize_with = "seconds")]
    pub duration: Duration,
}

fn seconds<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_f64(d.as_secs_f64())
}

impl MaintainReport {
    /// Whether there is nothing to report: nothing changed, no rollup left rows out for good, and no merge took too much
    /// memory.
    pub fn is_noop(&self) -> bool {
        self.files_rewritten == 0
            && self.files_dropped == 0
            && self.snapshots_expired == 0
            && self.objects_deleted == 0
            && self.objects_kept == 0
            && self.objects_outside == 0
            && self.partitions_taken_for_dropped.is_empty()
            && self.files_too_large.is_empty()
            && self.rollups_refreshed == 0
            && self.rollup_rows_skipped == 0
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
    fn files(&self) -> impl Iterator<Item = usize> {
        self.groups.iter().flat_map(|g| &g.files).copied()
    }
}

/// Which footers a plan needs. They can show that a file is in the order of the key, or that its columns don't match,
/// and then the next plan has others.
#[derive(Debug, Default)]
pub struct Footers {
    read: HashSet<usize>,
    rounds: u32,
}

impl Footers {
    /// The files whose footers to read before `plan` can be trusted: none if they all were. `all` makes the plan without
    /// a limit. A run with one ([`MaintainOptions::max_bytes`]) reads those of its plan first, then of 2 groups, 4, 8, and
    /// so on. Otherwise, a table with a sorted file in each of many partitions would be planned anew, and wait for a
    /// footer, for each of them.
    pub fn to_read(&mut self, plan: &CompactionPlan, all: impl FnOnce() -> CompactionPlan) -> Vec<usize> {
        if plan.files().all(|i| self.read.contains(&i)) {
            return vec![];
        }
        let mut ahead = if self.rounds == 0 { CompactionPlan::default() } else { all() };
        ahead.groups.truncate(1_usize.checked_shl(self.rounds).unwrap_or(usize::MAX));
        self.rounds += 1;
        plan.files().chain(ahead.files()).filter(|&i| self.read.insert(i)).collect()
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
    let cold = cold_partitions(contract, files, opts);
    let expired = retention_plan(contract, now_micros, None, files);
    let expired: HashSet<usize> = expired.unwrap_or_default().files.into_iter().collect();
    let mut by_partition: BTreeMap<Option<i32>, Vec<usize>> = BTreeMap::new();
    for (i, f) in files.iter().enumerate() {
        if opts.partitions.as_ref().is_none_or(|ps| ps.contains(&f.partition)) || cold.contains(&f.partition) {
            by_partition.entry(f.partition).or_default().push(i);
        }
    }
    let mut groups: Vec<MergeGroup> = vec![];
    for (partition, mut in_order) in by_partition {
        in_order.sort_by_key(|&i| (files[i].sequence_number, files[i].path));
        let before = groups.len();
        let tiered = opts.tiered && !cold.contains(&partition);
        let min_files = if cold.contains(&partition) { 2 } else { opts.min_small_files.max(2) };
        let sorts = |run: &[usize]| !tiered && min_files <= 2 && run.iter().any(|&i| is_unsorted(contract, &files[i]));
        // Of a key in a file that stays, one before it has an older row, and one after it a newer one.
        for run in in_order.split(|i| !files[*i].matches || expired.contains(i)) {
            let picked = if tiered {
                size_tiers(contract, files, run, min_files)
            } else {
                whole_or_small_runs(contract, files, run, min_files, sorts(run))
            };
            groups.extend(picked.into_iter().map(|files| MergeGroup { partition, files }));
        }
        let mut left = vec![];
        for group in &mut groups[before..] {
            let all = group.files.clone();
            leave_cut_commit(files, &in_order, &mut group.files);
            // No other group takes them: the next run would form the same ones. Those of one commit can be merged, and an
            // unsorted one can be sorted on its own.
            let commits =
                all[group.files.len()..].chunk_by(|&a, &b| files[a].sequence_number == files[b].sequence_number);
            let commits = commits.filter(|c| c.len() >= min_files || sorts(c));
            left.extend(commits.map(|c| MergeGroup { partition, files: c.to_vec() }));
        }
        groups.extend(left);
    }
    limit(contract, files, groups, opts.max_bytes)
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

/// Whether a file of `size` bytes is small enough to be worth compacting.
pub(super) fn is_small(contract: &Contract, size: u64) -> bool {
    size < contract.target_file_size / SMALL_FILE_DENOMINATOR * SMALL_FILE_NUMERATOR
}

/// Tiered mode: runs (in commit order) of at least `min_files` small files of one size tier.
fn size_tiers(contract: &Contract, files: &[PlanFile<'_>], run: &[usize], min_files: usize) -> Vec<Vec<usize>> {
    let tier = |&i: &usize| {
        let f = &files[i];
        is_small(contract, f.size).then(|| (f.size >> TIER_BASE_SHIFT).max(1).ilog(TIER_GROWTH))
    };
    run.chunk_by(|a, b| tier(a) == tier(b))
        .filter(|r| tier(&r[0]).is_some() && r.len() >= min_files)
        .map(<[usize]>::to_vec)
        .collect()
}

/// Full mode: the whole partition when it holds an unsorted file (it `sorts`) or at most
/// [`REWRITE_WHOLE_PARTITION_TARGETS`] target sizes, else its runs of small files.
fn whole_or_small_runs(
    contract: &Contract,
    files: &[PlanFile<'_>],
    run: &[usize],
    min_files: usize,
    sorts: bool,
) -> Vec<Vec<usize>> {
    let small = |i: &usize| is_small(contract, files[*i].size);
    let n_small = run.iter().filter(|i| small(i)).count();
    if n_small < min_files && !sorts {
        return vec![];
    }
    let unsorted = run.iter().any(|&i| is_unsorted(contract, &files[i]));
    let total = run.iter().fold(0u64, |t, &i| t.saturating_add(files[i].size));
    if total <= REWRITE_WHOLE_PARTITION_TARGETS.saturating_mul(contract.target_file_size) || unsorted {
        return vec![run.to_vec()];
    }
    run.chunk_by(|a, b| small(a) == small(b)).filter(|r| small(&r[0]) && r.len() >= 2).map(<[usize]>::to_vec).collect()
}

/// In tiered mode, the partitions whose end is `cold_after` or more before the newest time in the
/// table (the files' upper bounds): data has moved on from them.
fn cold_partitions(contract: &Contract, files: &[PlanFile<'_>], opts: &MaintainOptions) -> HashSet<Option<i32>> {
    let (true, Some(cold_after), Some(chunk)) = (opts.tiered, opts.cold_after, contract.chunk) else {
        return HashSet::new();
    };
    let Some(newest) = files.iter().filter_map(|f| f.newest_time).max() else { return HashSet::new() };
    let cutoff = newest.saturating_sub(duration_micros(cold_after));
    let ended = |p: i32| chunk.end_micros(p).is_ok_and(|end| end <= cutoff);
    files.iter().filter_map(|f| f.partition).filter(|&p| ended(p)).map(Some).collect()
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
    let unsorted = |i: usize| is_unsorted(contract, &files[i]);
    let small = |i: usize| is_small(contract, files[i].size);
    let gains = |part: &[usize]| part.iter().any(|&i| unsorted(i)) || part.iter().filter(|&&i| small(i)).count() >= 2;
    let mut split = false;
    let mut out: Vec<MergeGroup> = vec![];
    for g in groups {
        split |= g.files.len() > MAX_MERGE_INPUTS;
        let parts = merge_parts(files, &g.files, |i| unsorted(i) || small(i));
        let parts = parts.into_iter().filter(|part| gains(part));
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
/// takes (another engine's, or what became of a large merge), one part of the files that are `worth` it is merged; the
/// next run goes on.
fn merge_parts(files: &[PlanFile<'_>], group: &[usize], worth: impl Fn(usize) -> bool) -> Vec<Vec<usize>> {
    if group.len() <= MAX_MERGE_INPUTS {
        return vec![group.to_vec()];
    }
    let size = group.len().div_ceil(group.len().div_ceil(MAX_MERGE_INPUTS));
    let mut parts: Vec<Vec<usize>> = vec![];
    for commit in group.chunk_by(|&a, &b| files[a].sequence_number == files[b].sequence_number) {
        if commit.len() > MAX_MERGE_INPUTS {
            // The rest of the commit stays beside this part, so it has no older files, and the next commit begins another.
            parts.push(commit.iter().copied().filter(|&i| worth(i)).take(MAX_MERGE_INPUTS).collect());
            parts.push(vec![]);
            continue;
        }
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

/// A snapshot, as expiry sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotTime {
    /// Its id.
    pub id: i64,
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
    newest_first.sort_by_key(|s| std::cmp::Reverse(s.timestamp_ms));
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
}

impl Owner {
    /// Whose `metadata`, the content of a metadata file, is, for the table with `table_uuid`.
    pub fn of(table_uuid: &str, metadata: &[u8]) -> Self {
        match is_table(table_uuid, metadata) {
            Some(true) => Self::Table,
            _ if Dropped::read(metadata).is_some() => Self::Marker,
            _ => Self::Other,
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
///   below it are of no table that is there, whoever wrote them and whenever, so all of them can go.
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

    use super::*;
    use crate::{Chunk, property};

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
            sorted: true,
            oldest_time: Chunk::Day.start_micros(partition).ok(),
            newest_time: Chunk::Day.start_micros(partition).ok(),
            matches: true,
        }
    }

    fn groups(plan: &CompactionPlan) -> Vec<Vec<usize>> {
        plan.groups.iter().map(|g| g.files.clone()).collect()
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
        assert_eq!(groups(&compaction_plan(&c, &files, &opts, 0)), [vec![0, 1]]);
        opts.cold_after = None;
        assert_eq!(compaction_plan(&c, &files, &opts, 0).groups, []);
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
        for last in [80 * MB, 20 * MB] {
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

    /// The newest commit has a file that stays, since its columns don't match, and an unsorted one. Older files can't be
    /// merged with that one, but it can be sorted on its own.
    #[test]
    fn an_unsorted_file_beside_one_that_stays_is_sorted() {
        let c = contract(&[]);
        let whole = |path, commit| file(path, 1, 200 * MB, commit);
        let unsorted = PlanFile { sorted: false, ..file("c", 1, MB, 2) };
        let unmatched = PlanFile { matches: false, ..file("d", 1, MB, 2) };
        let files = [whole("a", 1), whole("b", 1), unsorted, unmatched, whole("e", 3)];
        assert_eq!(groups(&compaction_plan(&c, &files, &MaintainOptions::default(), 0)), [vec![2]]);
        // Not if a run is to wait for more small files, nor beside an append.
        for (min_small_files, tiered) in [(3, false), (2, true)] {
            let opts = MaintainOptions { min_small_files, tiered, ..MaintainOptions::default() };
            assert_eq!(compaction_plan(&c, &files, &opts, 0), CompactionPlan::default());
        }
    }

    /// A run with a limit reads the footers of many files that turn out to be in order in a few rounds, and not many more
    /// than it needs if the files have to be merged.
    #[test]
    fn a_run_with_a_limit_reads_footers_ahead() {
        let c = contract(&[]);
        let limited = MaintainOptions { max_bytes: Some(MB), ..MaintainOptions::default() };
        let paths: Vec<String> = (0..1000).map(|i| format!("f{i:03}")).collect();
        for (sorted_until, rounds, read) in [(1000, 11, 1000), (100, 8, 128), (0, 1, 1)] {
            let of = |(path, i)| PlanFile { path, sorted: false, ..file("", i, MB, i64::from(i)) };
            let mut files: Vec<PlanFile<'_>> = paths.iter().map(String::as_str).zip(0..).map(of).collect();
            let mut footers = Footers::default();
            let mut asked = vec![];
            let plan = loop {
                let plan = compaction_plan(&c, &files, &limited, 0);
                let new = footers.to_read(&plan, || compaction_plan(&c, &files, &MaintainOptions::default(), 0));
                if new.is_empty() {
                    break plan;
                }
                asked.push(new.len());
                new.iter().filter(|&&i| i < sorted_until).for_each(|&i| files[i].sorted = true);
            };
            assert_eq!(groups(&plan), if sorted_until < 1000 { vec![vec![sorted_until]] } else { vec![] });
            assert!(asked.len() <= rounds && asked.iter().sum::<usize>() <= read, "{sorted_until}: {asked:?}");
        }
    }

    /// Of a commit with more files than a merge takes, those are merged that gain something, wherever they are: the first
    /// ones can all be sorted and large, after a run that merged others, or if the target size has changed.
    #[test]
    fn the_last_files_of_a_large_commit_are_merged_too() {
        let c = contract(&[]);
        let paths: Vec<String> = (0..30).map(|i| format!("f{i:02}")).collect();
        let large = |(path, i)| PlanFile { path, ..file("", 1, 100 * MB, if i < 2 { i } else { 2 }) };
        let mut files: Vec<PlanFile<'_>> = paths.iter().map(String::as_str).zip(0..).map(large).collect();
        let planned = |files: &[PlanFile<'_>]| groups(&compaction_plan(&c, files, &MaintainOptions::default(), 0));
        files[28].sorted = false;
        assert_eq!(planned(&files), [[28]]);
        (files[27].size, files[29].size) = (MB, MB);
        assert_eq!(planned(&files), [[27, 28, 29]], "none of them with an older file");
        files[0].sorted = false;
        assert_eq!(planned(&files), [vec![0, 1], vec![27, 28, 29]]);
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
            (1..=6).map(|id| SnapshotTime { id, timestamp_ms: now - 1000 * (7 - id) }).collect();
        // All within the retention (1 hour): only those past max_snapshots go.
        assert_eq!(expired_snapshots(&c, &snapshots, Some(6), &HashSet::<i64>::new(), now), [2, 1]);
        assert_eq!(expired_snapshots(&c, &snapshots, Some(6), &HashSet::from([1]), now), [2]);
        // Older than the retention: all past min_snapshots, but not the current one.
        let later = now + 3_600_000 * 2;
        assert_eq!(expired_snapshots(&c, &snapshots, Some(3), &HashSet::<i64>::new(), later), [4, 2, 1]);
        let kept = contract(&[(property::KEEP_SNAPSHOTS_UNTIL, &(later + 1).to_string())]);
        assert_eq!(expired_snapshots(&kept, &snapshots, Some(6), &HashSet::<i64>::new(), later), Vec::<i64>::new());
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
        assert_eq!(Owner::of("aaaa", Dropped::new(Some("aaaa".into()), 1).to_json().as_bytes()), Owner::Marker);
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
        let times = |n: usize| (0..n).map(|_| now);
        assert!(!MaintainOptions::inline(&c, times(29), HashSet::new(), now).expire);
        assert!(MaintainOptions::inline(&c, times(30), HashSet::new(), now).expire);
        let old = MaintainOptions::inline(&c, (0..22).map(|_| 0), HashSet::new(), now);
        assert!(old.expire && old.tiered && old.rollups == RollupRefresh::Due);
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
