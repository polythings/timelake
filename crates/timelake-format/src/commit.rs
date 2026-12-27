//! Commits (spec 2). The protocol both writers follow is defined here once, without I/O: what a
//! change records in the snapshot summary, what happens to the last-value index, which manifests
//! are carried over or rewritten, how a conditional metadata PUT is judged, and how long a writer
//! waits between attempts. The engine (`timelake::commit`, with iceberg-rust's types) and
//! [`commit`] below (over a [`Host`]) each do their own I/O around it.
//!
//! [`commit`] uploads every file of a snapshot (manifests, manifest list, last-value index) at
//! once, then writes `vN+1.metadata.json` only if absent, and lists the metadata files to make sure
//! that the version is the table's ([`NewVersion`]). When another writer got there first, it loads
//! the table again and tries on top of it. The version hint and the head are written after the
//! commit, both at once ([`TableState::write_pointers`]), and the writer waits for them (the engine
//! writes them in the background); a failure there is ignored, as readers don't rely on them.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::{self, Display};
use std::hash::BuildHasher;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arrow_array::RecordBatch;
use lakekit_core::StoreError;

use crate::batch_ids::BatchId;
use crate::error::{WriteError, WriteResult};
use crate::iceberg::{
    DataFile, Entry, ManifestContext, ManifestFile, ManifestWrite, Status, manifest_file, read_manifest_list,
    write_manifest, write_manifest_list,
};
use crate::ingest_state::IngestState;
use crate::layout::{
    last_value_index_uri, manifest_list_uri, manifest_uri, metadata_prefix, metadata_uri, metadata_version,
};
use crate::lvi;
use crate::metadata::{NewSnapshot, TimelakeMetadata};
use crate::rows::merge_latest;
use crate::store::{Host, Store, uuid_v4};
use crate::table::{TableState, live};
use crate::{Contract, property, summary};

mod dropped;
mod kept;
mod put;
mod verify;
mod versions;

pub use dropped::Dropped;
use kept::Kept;
pub use put::{MAX_SENDS, Put, Sends};
pub use verify::{COMMITTED_AND_KEPT, Check, Doubt, NewVersion, Outcome, Step, Verdict, other_table};
pub use versions::{Newest, VersionId, is_table, newest_version, same_table, table_uuid_in};

/// Above this many manifests, an append merges the existing ones into one, keeping scan planning
/// to a handful of reads no matter how many commits a table has seen.
pub const MERGE_MANIFESTS_AT: usize = 8;
/// How often something is tried again that another process can have changed meanwhile.
pub const MAX_ATTEMPTS: usize = 10;
/// Wait before attempt `n`: between these milliseconds, times `n`, but at most ten times.
const BACKOFF_MILLIS: (u64, u64) = (5, 50);

/// How long to wait before attempt `attempt` (from 2), given a `random` number: a random number of
/// milliseconds between 5 and 50, times `attempt` (at most 10), so writers that lost the same race don't meet
/// again.
pub fn backoff_millis(attempt: usize, random: u64) -> u64 {
    let (lo, hi) = BACKOFF_MILLIS;
    (lo + random % (hi - lo)) * u64::try_from(attempt.min(10)).unwrap_or(10)
}

/// The text of the error of a writer of `table` that gave up after it had `waited`, as `setting` says.
pub fn others_first(table: impl Display, waited: Duration, setting: &str) -> String {
    let waited = waited.as_secs_f64();
    format!("{table}: nothing was committed, as other writers kept committing first for {waited:.1} s ({setting})")
}

/// How long a run of maintenance goes on once another writer has committed first: all its steps together, from the
/// first time. `I` is a point in time of the writer.
#[derive(Debug)]
pub struct Patience<I> {
    limit: Option<Duration>,
    first_lost: OnceLock<I>,
}

impl<I: Copy> Patience<I> {
    /// `None` leaves each commit the table's `commit-timeout`.
    pub fn new(limit: Option<Duration>) -> Self {
        Self { limit, first_lost: OnceLock::new() }
    }

    /// Whether a commit that has just been lost, `now`, is the last one. `since` tells how long ago a time is.
    pub fn is_over(&self, now: I, since: impl Fn(I) -> Duration) -> bool {
        self.limit.is_some_and(|limit| since(*self.first_lost.get_or_init(|| now)) >= limit)
    }

    /// How long one commit goes on at most, on a table with this `commit-timeout`, and the setting that says so.
    pub fn of_a_commit(&self, commit_timeout: Duration) -> (Duration, &'static str) {
        match self.limit {
            Some(limit) if limit < commit_timeout => (limit, "inline-commit-timeout"),
            _ => (commit_timeout, "commit-timeout"),
        }
    }
}

/// What a commit changes. `D` is the writer's data file type, `E` its manifest entry type.
#[derive(Clone, Debug)]
pub enum Change<D, E> {
    /// New data files, and the newest row per series among them (for the last-value index).
    Append {
        /// The files.
        files: Vec<D>,
        /// Newest row per series in them; `None` drops the index (it can't be kept correct).
        latest: Option<RecordBatch>,
        /// The batches that the rows are, each once. If the table has them already, nothing is committed.
        batch_ids: Vec<BatchId>,
    },
    /// Remove files and add files with the same rows (compaction). Each added file keeps the data
    /// sequence number in `sequence_numbers` (the newest of the files it replaces), so files
    /// committed in between still order after the rows it holds.
    Replace {
        /// Files removed.
        removed: Vec<E>,
        /// Files added.
        added: Vec<D>,
        /// Data sequence number of each added file.
        sequence_numbers: Vec<i64>,
    },
    /// Remove files (retention). The last-value index drops series whose newest row is older
    /// than `lvi_cutoff` (µs since the epoch).
    Delete {
        /// Files removed.
        removed: Vec<E>,
        /// Series whose newest row is older leave the last-value index. With `None`, the table has no index
        /// afterwards, unless no file is removed: nothing says which rows are the newest of those left.
        lvi_cutoff: Option<i64>,
        /// Retention dropped the partitions that ended by this time (µs since the epoch): recorded in the table's
        /// properties by the same commit ([`Change::property`]).
        dropped_before: Option<i64>,
    },
    /// Replace files with files that hold other rows: buckets of a rollup that were computed again.
    Overwrite {
        /// Files added.
        added: Vec<D>,
        /// Files removed.
        removed: Vec<E>,
        /// The newest row per series of the whole table afterwards. With `None`, it has no last-value index.
        latest: Option<RecordBatch>,
    },
    /// Set the last-value index of a table that has none (`timelake upgrade`); data is unchanged.
    Index {
        /// The newest row per series of the whole table.
        latest: RecordBatch,
    },
}

pub use crate::metadata::Operation;

/// What a commit does with the last-value index (the newest row per series).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum IndexAction<'a> {
    /// Record the base snapshot's index, if it has one: the newest rows are unchanged.
    Keep,
    /// Record none: an index can't be kept correct.
    Drop,
    /// Merge the base snapshot's index (if any) with these rows and write the result.
    Extend(&'a RecordBatch),
    /// Keep the rows of the base snapshot's index at or after this time (µs) and write them.
    Trim(i64),
    /// Write these rows as the index.
    Set(&'a RecordBatch),
}

impl<D, E> Change<D, E> {
    /// The files added.
    pub fn added(&self) -> &[D] {
        match self {
            Self::Append { files, .. } => files,
            Self::Replace { added, .. } | Self::Overwrite { added, .. } => added,
            Self::Delete { .. } | Self::Index { .. } => &[],
        }
    }

    /// The files removed.
    pub fn removed(&self) -> &[E] {
        match self {
            Self::Append { .. } | Self::Index { .. } => &[],
            Self::Replace { removed, .. } | Self::Overwrite { removed, .. } | Self::Delete { removed, .. } => removed,
        }
    }

    /// The data sequence number the `i`th added file keeps, if not the commit's own.
    pub fn data_sequence(&self, i: usize) -> Option<i64> {
        match self {
            Self::Replace { sequence_numbers, .. } => sequence_numbers.get(i).copied(),
            _ => None,
        }
    }

    /// The snapshot's operation.
    pub fn operation(&self) -> Operation {
        match self {
            Self::Append { .. } => Operation::Append,
            Self::Replace { .. } | Self::Index { .. } => Operation::Replace,
            Self::Delete { .. } => Operation::Delete,
            Self::Overwrite { .. } => Operation::Overwrite,
        }
    }

    /// The batches it adds. Only appends have some.
    pub fn batch_ids(&self) -> &[BatchId] {
        match self {
            Self::Append { batch_ids, .. } => batch_ids,
            _ => &[],
        }
    }

    /// The table property a commit on a table with `contract` sets along with its snapshot: up to where retention has
    /// dropped partitions, unless it had already dropped later ones.
    pub fn property(&self, contract: &Contract) -> Option<(String, String)> {
        let Self::Delete { dropped_before: Some(end), .. } = self else { return None };
        // Partitions end at full hours.
        let new = contract.dropped_before.is_none_or(|before| before < *end);
        new.then(|| (property::DROPPED_BEFORE.to_string(), end.div_euclid(1000).to_string()))
    }

    /// What the commit does with the last-value index, given the base snapshot's summary and
    /// whether the table has a time column: extended on append (only an index that covers every
    /// row), kept on compaction, trimmed to the retention cutoff on delete (or dropped without
    /// one), and set by [`Change::Index`].
    pub fn index_action(&self, base_summary: Option<&HashMap<String, String>>, time_column: bool) -> IndexAction<'_> {
        let has_index = base_summary.is_some_and(|base| base.contains_key(summary::LAST_VALUE_INDEX));
        match self {
            Self::Append { latest: Some(latest), .. } => {
                let empty = total(base_summary, summary::TOTAL_RECORDS) == Some(0);
                if has_index || empty { IndexAction::Extend(latest) } else { IndexAction::Drop }
            }
            Self::Append { latest: None, .. } | Self::Overwrite { latest: None, .. } => IndexAction::Drop,
            Self::Delete { lvi_cutoff: Some(cutoff), .. } if has_index && time_column => IndexAction::Trim(*cutoff),
            Self::Delete { removed, lvi_cutoff: None, .. } if !removed.is_empty() => IndexAction::Drop,
            Self::Replace { .. } | Self::Delete { .. } => IndexAction::Keep,
            Self::Overwrite { latest: Some(latest), .. } | Self::Index { latest } => IndexAction::Set(latest),
        }
    }

    /// Whether this append had to leave out the last-value index, since the file of the one `before` was gone.
    pub fn lost_index(&self, before: Option<&str>, after: Option<&str>) -> bool {
        matches!(self, Self::Append { latest: Some(_), .. }) && before.is_some() && after.is_none()
    }
}

/// Files, rows and bytes of a set of data files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileTotals {
    /// Files.
    pub files: u64,
    /// Rows.
    pub rows: u64,
    /// Bytes.
    pub bytes: u64,
}

impl FileTotals {
    /// The totals of files given as `(rows, bytes)`.
    pub fn of(files: impl IntoIterator<Item = (u64, u64)>) -> Self {
        files.into_iter().fold(Self::default(), |t, (rows, bytes)| Self {
            files: t.files.saturating_add(1),
            rows: t.rows.saturating_add(rows),
            bytes: t.bytes.saturating_add(bytes),
        })
    }
}

/// Whether a summary property is state of the table, not of the commit that set it: every later
/// commit has it too, compaction included, until one sets a new value.
pub fn is_carried(key: &str) -> bool {
    [summary::ROLLUP_SOURCE_SNAPSHOT, summary::ROLLUP_SOURCE_SEQUENCE, summary::ROLLUP_FIELD_IDS].contains(&key)
        || key.starts_with(summary::INGEST_STATE)
}

/// The counters of a manifest, as its entry in the manifest list has them. One that isn't there is 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ManifestCounts {
    /// Files that the manifest adds, and their rows.
    pub added: (i64, i64),
    /// Files that it carries over, and their rows.
    pub existing: (i64, i64),
    /// Files that it removes.
    pub deleted_files: i64,
}

impl ManifestCounts {
    /// How many rows the manifest's live files have. `None` if the counters don't say it for certain: no files at all, or
    /// files without rows.
    fn rows(self) -> Option<u64> {
        let rows_of =
            |(files, rows): (i64, i64)| if (files > 0) == (rows > 0) { u64::try_from(rows).ok() } else { None };
        let says_files = self.added.0 > 0 || self.existing.0 > 0 || self.deleted_files > 0;
        if says_files { rows_of(self.added)?.checked_add(rows_of(self.existing)?) } else { None }
    }
}

impl From<&ManifestFile> for ManifestCounts {
    fn from(m: &ManifestFile) -> Self {
        Self {
            added: (m.added_files.into(), m.added_rows),
            existing: (m.existing_files.into(), m.existing_rows),
            deleted_files: m.deleted_files.into(),
        }
    }
}

/// Whether the rows have to be counted ([`count_rows`]) because a snapshot's `summary` doesn't say that there are any.
///
/// Iceberg makes `total-records` optional. Its libraries go on without it after a snapshot that lacks it, or count on
/// from 0, as Timelake 0.7.0 does. So 0 doesn't tell that a table is empty.
pub fn rows_uncounted<S: BuildHasher>(summary: &HashMap<String, String, S>) -> bool {
    total(Some(summary), summary::TOTAL_RECORDS).is_none_or(|rows| rows == 0)
}

/// Sets the `total-records` of a snapshot's `summary` to the rows that its manifest list has `counts` of, or removes it
/// if one of them doesn't say how many.
pub fn count_rows<S: BuildHasher>(
    summary: &mut HashMap<String, String, S>,
    counts: impl IntoIterator<Item = ManifestCounts>,
) {
    let rows = counts.into_iter().try_fold(0_u64, |rows, counts| rows.checked_add(counts.rows()?));
    match rows {
        Some(rows) => summary.insert(summary::TOTAL_RECORDS.into(), rows.to_string()),
        None => summary.remove(summary::TOTAL_RECORDS),
    };
}

/// What a commit adds a snapshot to.
#[derive(Clone, Copy, Debug)]
pub struct BaseSnapshot<'a, S> {
    /// The summary of the table's current snapshot, if it has one.
    pub summary: Option<&'a HashMap<String, String, S>>,
    /// The sequence number after which all commits so far went by field ids ([`by_field_id_after`]).
    pub by_field_id_after: i64,
}

/// What a snapshot of a table's history tells [`by_field_id_after`].
#[derive(Clone, Copy, Debug)]
pub struct PastSnapshot {
    by_field_id_after: Option<i64>,
    append: bool,
    sequence_number: i64,
}

impl PastSnapshot {
    /// From a snapshot's `summary`, its `operation` in Iceberg's terms, and its sequence number.
    pub fn new<S: BuildHasher>(summary: &HashMap<String, String, S>, operation: &str, sequence_number: i64) -> Self {
        let by_field_id_after = summary.get(summary::BY_FIELD_ID_AFTER).and_then(|after| after.parse().ok());
        Self { by_field_id_after, append: operation == Operation::Append.as_str(), sequence_number }
    }
}

/// The sequence number after which all commits went by field ids or left the rows alone that were there
/// ([`summary::BY_FIELD_ID_AFTER`]). `history` has the current snapshot and those that led to it, newest first, and
/// `last` is the table's last sequence number. An append that doesn't say it rewrote nothing: the one before it tells,
/// if that is still there. If not, it was expired, or the history began again: `CREATE OR REPLACE TABLE` in Spark
/// leaves a table without a current snapshot, and the next one has no parent, but the sequence numbers go on.
pub fn by_field_id_after(history: impl IntoIterator<Item = PastSnapshot>, last: i64) -> i64 {
    let mut oldest = last;
    for snapshot in history {
        if let Some(after) = snapshot.by_field_id_after {
            return after;
        }
        if !snapshot.append {
            return snapshot.sequence_number;
        }
        oldest = if snapshot.sequence_number > 1 { snapshot.sequence_number } else { 0 };
    }
    oldest
}

/// The new snapshot's summary: the caller's `props`, the table's state ([`is_carried`]) as the base
/// snapshot's summary has it where `props` don't, since when commits go by field ids, the last-value index's
/// location, and Iceberg's counters for the files `added` and `removed`.
pub fn snapshot_summary<S: BuildHasher, T: BuildHasher>(
    props: &HashMap<String, String, S>,
    base: &BaseSnapshot<'_, T>,
    index: Option<&str>,
    added: FileTotals,
    removed: FileTotals,
) -> HashMap<String, String> {
    let BaseSnapshot { summary: base_summary, by_field_id_after } = *base;
    let state = base_summary.into_iter().flatten().filter(|(k, _)| is_carried(k));
    let mut out: HashMap<String, String> =
        state.map(|(k, v)| (k.clone(), v.clone())).chain(props.iter().map(|(k, v)| (k.clone(), v.clone()))).collect();
    out.insert(summary::BY_FIELD_ID_AFTER.into(), by_field_id_after.to_string());
    if let Some(location) = index {
        out.insert(summary::LAST_VALUE_INDEX.into(), location.to_string());
    }
    out.extend(counters(base_summary, added, removed));
    out
}

/// The total `key` of a table, given its newest snapshot's summary: 0 before the first one, and `None` if that doesn't
/// say it.
fn total<S: BuildHasher>(base: Option<&HashMap<String, String, S>>, key: &str) -> Option<u64> {
    base.map_or(Some(0), |base| base.get(key)?.parse().ok())
}

/// Iceberg's standard snapshot summary counters: what changed (when anything did) and the totals, without those that the
/// `base` doesn't say.
fn counters<S: BuildHasher>(
    base: Option<&HashMap<String, String, S>>,
    added: FileTotals,
    removed: FileTotals,
) -> BTreeMap<String, String> {
    let next = |k: &str, add: u64, remove: u64| Some(total(base, k)?.saturating_add(add).saturating_sub(remove));
    let mut out = BTreeMap::new();
    for (k, v) in [
        (summary::ADDED_DATA_FILES, added.files),
        (summary::ADDED_RECORDS, added.rows),
        (summary::ADDED_FILES_SIZE, added.bytes),
        (summary::DELETED_DATA_FILES, removed.files),
        (summary::DELETED_RECORDS, removed.rows),
        (summary::REMOVED_FILES_SIZE, removed.bytes),
    ] {
        if v != 0 {
            out.insert(k.to_string(), v.to_string());
        }
    }
    for (k, v) in [
        (summary::TOTAL_DATA_FILES, next(summary::TOTAL_DATA_FILES, added.files, removed.files)),
        (summary::TOTAL_RECORDS, next(summary::TOTAL_RECORDS, added.rows, removed.rows)),
        (summary::TOTAL_FILES_SIZE, next(summary::TOTAL_FILES_SIZE, added.bytes, removed.bytes)),
        (summary::TOTAL_DELETE_FILES, Some(0)),
        (summary::TOTAL_POSITION_DELETES, Some(0)),
        (summary::TOTAL_EQUALITY_DELETES, Some(0)),
    ] {
        out.extend(v.map(|v| (k.to_string(), v.to_string())));
    }
    out
}

/// A manifest entry, as a commit's manifest plan needs it.
pub trait ManifestEntry {
    /// The data file's URI.
    fn path(&self) -> &str;
    /// Whether the entry only records a removal (the file isn't live).
    fn is_deleted(&self) -> bool;
}

impl ManifestEntry for Entry {
    fn path(&self) -> &str {
        &self.file.path
    }

    fn is_deleted(&self) -> bool {
        self.status == Status::Deleted
    }
}

/// What a commit does with the base snapshot's manifests, besides writing one of the files it
/// adds (listed first).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestPlan {
    /// Carry every one over unchanged.
    Carry,
    /// Read them and [`rewrite_manifests`]: with `merge`, all into one; without, the ones holding
    /// removed files.
    Rewrite {
        /// Merge every manifest (there are too many).
        merge: bool,
    },
}

/// The plan for a commit that removes `removed` files, on a base snapshot of `base` manifests,
/// writing `new` manifests of its own: removals rewrite the manifests holding the files, and an
/// append merges every manifest once there are more than [`MERGE_MANIFESTS_AT`].
pub fn manifest_plan(removed: usize, base: usize, new: usize) -> ManifestPlan {
    let merge = removed == 0 && base.saturating_add(new) > MERGE_MANIFESTS_AT;
    if removed == 0 && !merge { ManifestPlan::Carry } else { ManifestPlan::Rewrite { merge } }
}

/// The base snapshot's manifests after [`ManifestPlan::Rewrite`]: those carried over unchanged (by
/// index), and the live entries of the others, kept (written as existing) or removed (written as
/// deleted by the new snapshot).
#[derive(Debug)]
pub struct Rewritten<'a, E> {
    /// Indexes of the manifests carried over.
    pub carried: Vec<usize>,
    /// Entries that stay.
    pub kept: Vec<&'a E>,
    /// Entries of the files removed.
    pub removed: Vec<&'a E>,
}

/// Some of the files a commit removes are no longer in the table: another writer removed them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotInTable {
    /// Files not found.
    pub missing: usize,
    /// Files to remove.
    pub of: usize,
}

impl fmt::Display for NotInTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { missing, of } = self;
        write!(f, "{missing} of {of} files to remove are no longer in the table (concurrent maintenance?)")
    }
}

/// Splits the entries of the base snapshot's `manifests` (in manifest-list order) for a commit
/// that removes the files in `removed`: a manifest without any is carried over unless `merge`.
pub fn rewrite_manifests<'a, E: ManifestEntry + 'a, S: BuildHasher>(
    manifests: impl IntoIterator<Item = &'a [E]>,
    removed: &HashSet<&str, S>,
    merge: bool,
) -> Result<Rewritten<'a, E>, NotInTable> {
    let mut out = Rewritten { carried: vec![], kept: vec![], removed: vec![] };
    for (i, entries) in manifests.into_iter().enumerate() {
        let live = entries.iter().filter(|e| !e.is_deleted());
        if !merge && !live.clone().any(|e| removed.contains(e.path())) {
            out.carried.push(i);
            continue;
        }
        for e in live {
            if removed.contains(e.path()) { out.removed.push(e) } else { out.kept.push(e) }
        }
    }
    if out.removed.len() != removed.len() {
        return Err(NotInTable { missing: removed.len().saturating_sub(out.removed.len()), of: removed.len() });
    }
    Ok(out)
}

/// What to tell a user about [`CommitInfo::index_deleted`].
pub const INDEX_DELETED: &str = "another program had deleted the table's last-value index, so queries for the newest \
     rows read the data files until `timelake maintain` has built one";

/// How a commit went.
#[derive(Clone, Debug, Default)]
pub struct CommitInfo {
    /// The new snapshot (for a duplicate, the current one; 0 if nothing was committed).
    pub snapshot_id: i64,
    /// The table version after the commit.
    pub version: u64,
    /// Attempts it took: more than one means other writers committed concurrently.
    pub attempts: usize,
    /// Time from the first attempt to the commit.
    pub duration: Duration,
    /// True if the batch id was already committed and nothing was written.
    pub duplicate: bool,
    /// Another program had deleted the table's last-value index, so the new version of an append has none. Queries for
    /// the newest rows read the data files then, until maintenance or an upgrade has built one. Later appends don't
    /// report it again.
    pub index_deleted: bool,
}

// The shared write path's commit.

/// Commits `change` on top of the newest version, retrying on conflicts. `props` go into the
/// snapshot summary. The caller then writes the hint and the head ([`TableState::write_pointers`]),
/// which can have the footers of the files that it added.
pub async fn commit<H: Host, S: BuildHasher>(
    host: &H,
    base: TableState,
    change: &Change<DataFile, Entry>,
    props: &HashMap<String, String, S>,
) -> WriteResult<(TableState, CommitInfo)> {
    commit_within(host, base, change, props, &Patience::new(None)).await
}

/// [`commit`], as a step of a run of maintenance that has this `patience`.
pub(crate) async fn commit_within<H: Host, S: BuildHasher>(
    host: &H,
    base: TableState,
    change: &Change<DataFile, Entry>,
    props: &HashMap<String, String, S>,
    patience: &Patience<i64>,
) -> WriteResult<(TableState, CommitInfo)> {
    let mut written = vec![];
    let attempts = Attempts::new(host, &base, patience);
    // On the heap, or the future of every append and every merge has its size.
    let result = Box::pin(commit_written(host, base, (change, props), attempts, &mut written)).await;
    // Of a commit that is in the table, the manifests stay that its last attempt has used.
    let unused = match &result {
        Err(WriteError::CommitUnknown(_)) => return result,
        Err(_) => written,
        Ok((table, _)) => {
            // If they can't be read, the files stay, which only takes space.
            let Ok(used) = table.manifests(host).await else { return result };
            written.into_iter().filter(|uri| !used.iter().any(|manifest| manifest.path == *uri)).collect()
        }
    };
    delete_unused(host, &unused).await;
    result
}

/// Deletes metadata files that no version of the table uses. A failure only wastes space.
async fn delete_unused<H: Host>(host: &H, uris: &[String]) {
    if !uris.is_empty() {
        let _ = host.delete(uris).await;
    }
}

/// [`commit`], with the URIs of the metadata files in `written` that are left: those that the next version of the table
/// uses, and those that an attempt kept for the next one.
async fn commit_written<H: Host, S: BuildHasher>(
    host: &H,
    base: TableState,
    (change, props): (&Change<DataFile, Entry>, &HashMap<String, String, S>),
    mut attempts: Attempts<'_>,
    written: &mut Vec<String>,
) -> WriteResult<(TableState, CommitInfo)> {
    let (mut base, mut kept, mut looked) = (base, Kept::default(), false);
    loop {
        // A second guard against rows that are written twice. `after_refusal` finds such a commit first, so no test gets
        // here.
        if let Some(snapshot_id) = kept.committed_in(&base.metadata) {
            return Ok(attempts.found(host, base, snapshot_id, written));
        }
        let known = match base.known_batches(host, change.batch_ids()).await {
            // A file that says it went with a version that expired.
            Err(e @ WriteError::BatchIdsLost(_)) => {
                let newest = attempts.lost(host, &base).await?;
                if newest.version == base.version {
                    return Err(e);
                }
                base = newest;
                continue;
            }
            known => known?,
        };
        // What a writer knows can be from long ago: another one may have dropped the table since, or have taken batches out
        // of it with a rollback.
        if known.any() && !std::mem::replace(&mut looked, true) && find(host, &base).await?.0.version > base.version {
            base = reload(host, &base).await?;
            continue;
        }
        if known.is_duplicate()? {
            let info = attempts.ended(host, &base, base.metadata.current_snapshot_id().unwrap_or_default(), true);
            return Ok((base, info));
        }
        // Now that the newest version doesn't have it, the attempt before is known to have failed. Its files are deleted
        // beside this one, which takes longer.
        let unused: Vec<String> = written.extract_if(.., |uri| !kept.has(uri)).collect();
        let attempt = attempt_commit(host, &mut base, change, props, (&mut kept, written));
        let (ended, ()) = futures_util::future::join(attempt, delete_unused(host, &unused)).await;
        base = match ended? {
            Attempt::Committed(table, snapshot_id) => {
                let index_deleted =
                    change.lost_index(base.last_value_index().as_deref(), table.last_value_index().as_deref());
                let info = CommitInfo { index_deleted, ..attempts.ended(host, &table, snapshot_id, false) };
                return Ok((*table, info));
            }
            Attempt::Lost(None) => attempts.lost(host, &base).await?,
            Attempt::Lost(Some(new)) => match after_refusal(host, &base, new, &mut attempts).await? {
                Refusal::Lost(newest) => newest,
                Refusal::Committed(newest, snapshot_id) => {
                    return Ok(attempts.found(host, newest, snapshot_id, written));
                }
            },
        };
    }
}

/// The attempts to commit one change, as many as the table's `commit-timeout` allows, or the patience of the run that it
/// is a step of.
pub(crate) struct Attempts<'a> {
    started_ms: i64,
    patience: &'a Patience<i64>,
    limit: Duration,
    /// The setting that `limit` is from.
    setting: &'static str,
    made: usize,
}

impl<'a> Attempts<'a> {
    pub(crate) fn new<H: Host>(host: &H, table: &TableState, patience: &'a Patience<i64>) -> Self {
        let (limit, setting) = patience.of_a_commit(table.contract.commit_timeout);
        Self { started_ms: host.now_ms(), patience, limit, setting, made: 1 }
    }

    /// How the commit went that made `table` the newest version, or found that it is in it.
    fn ended<H: Host>(&self, host: &H, table: &TableState, snapshot_id: i64, duplicate: bool) -> CommitInfo {
        let duration = self.elapsed(host);
        CommitInfo {
            snapshot_id,
            version: table.version,
            attempts: self.made,
            duration,
            duplicate,
            index_deleted: false,
        }
    }

    /// The commit was made by an attempt that seemed to be lost: it is in `newest`, or its snapshot has expired there.
    /// The table uses what the attempt has written, and only its files say which of it.
    fn found<H: Host>(
        &self,
        host: &H,
        newest: TableState,
        snapshot_id: i64,
        written: &mut Vec<String>,
    ) -> (TableState, CommitInfo) {
        written.clear();
        let info = self.ended(host, &newest, snapshot_id, false);
        (newest, info)
    }

    fn elapsed<H: Host>(&self, host: &H) -> Duration {
        since(host, self.started_ms)
    }

    /// Another writer committed the version after `base` first: the newest version, to try again on after a wait, or an
    /// error if the time is up.
    pub(crate) async fn lost<H: Host>(&mut self, host: &H, base: &TableState) -> WriteResult<TableState> {
        let waited = self.elapsed(host);
        if self.patience.is_over(host.now_ms(), |then| since(host, then)) || waited >= self.limit {
            return Err(WriteError::Conflict(others_first(&base.location, waited, self.setting)));
        }
        self.made += 1;
        host.sleep_ms(backoff_millis(self.made, host.random_u64())).await;
        reload(host, base).await
    }
}

/// How long ago `then` was, a time of `host` in ms.
pub(crate) fn since<H: Host>(host: &H, then: i64) -> Duration {
    Duration::from_millis(u64::try_from(host.now_ms().saturating_sub(then)).unwrap_or(0))
}

/// The newest version of the table `base` is a version of. An error if the table was dropped, or
/// if another one is there: its schema and settings may differ.
pub(crate) async fn reload<S: Store>(host: &S, base: &TableState) -> WriteResult<TableState> {
    let mut table = TableState::load(host, &base.location).await?;
    // Nothing newer, though `base` wasn't there: the head can be of a table that was dropped without a marker, and
    // have the number of the newest version. Every load would take it again, so it gets the head of the version that is
    // there. If the next table was created just now and is further already, its own newer head stays.
    if table.id() == base.id()
        && let Ok(mut there) = TableState::load_version(host, &base.location, base.version).await
        && there.id().table_uuid != base.id().table_uuid
    {
        let _ = there.write_head(host).await;
        table = there;
    }
    let newest = table.id();
    if newest.table_uuid != base.id().table_uuid {
        return Err(replaced(base, Some(&newest)));
    }
    // What the others have changed since is less than what an older head may lack.
    table.goes_on_from(base);
    Ok(table)
}

/// The error of a writer that finds another table's version as the `newest` one.
fn replaced(base: &TableState, newest: Option<&VersionId>) -> WriteError {
    WriteError::Conflict(format!("{}: {}", base.location, other_table(&base.location, &base.id(), newest)))
}

/// The error where the marker of the table at `location` is.
pub(crate) fn dropped(location: &str) -> WriteError {
    WriteError::NotFound(format!("{location}: the table was dropped"))
}

/// Whether the metadata file of version `base` is still there to commit on top of. If not, expiry
/// deleted it, and newer versions exist, or the table was dropped. This only saves commits that
/// would fail: a failed read says nothing, and [`publish`] checks again.
pub(crate) async fn still_there<H: Host>(host: &H, base: &VersionId, uri: &str) -> bool {
    host.get(uri).await.map_or(true, |found| found.is_some_and(|file| base.is(&file) != Some(false)))
}

/// Returns `e`, from building the next version on `base`, unless it only says that the table has gone on: a
/// file that `base` uses expired. The metadata file of `base` can still be there, if its delete hasn't arrived yet, or
/// failed, or with settings that keep metadata files longer than snapshots.
async fn has_expired<S: Store>(host: &S, base: &TableState, e: WriteError) -> WriteResult<()> {
    let expired = matches!(e, WriteError::NotFound(_)) && reload(host, base).await?.version > base.version;
    if expired { Ok(()) } else { Err(e) }
}

/// The last-value index of `base`. Also `None` if its file is gone though `base` is the newest version: Iceberg's
/// metadata doesn't name the file, so a program that removes orphan files takes it (#555). If the table has gone on, the
/// file expired with `base`, and that stays an error, for [`has_expired`].
async fn last_values<S: Store>(host: &S, base: &mut TableState) -> WriteResult<Option<RecordBatch>> {
    match base.last_values(host).await {
        Err(WriteError::NotFound(_)) if reload(host, base).await?.version <= base.version => Ok(None),
        read => read,
    }
}

/// The newest version of the table `base` is a version of, and every version listed. An error if the table
/// was dropped or replaced, or if it can't be told.
pub(crate) async fn find<S: Store>(host: &S, base: &TableState) -> WriteResult<(VersionId, BTreeSet<u64>)> {
    let mut check = Check::find(base.id());
    let Outcome { verdict, newest } = settle(host, base, &mut check).await?;
    match (verdict, newest) {
        (Verdict::Outdated, Some(newest)) => Ok((newest, check.into_listed())),
        (Verdict::Unknown(doubt), _) => {
            let what = "can't tell which version is the table's newest";
            Err(WriteError::Conflict(format!("{}: {what}: {doubt}", base.location)))
        }
        (Verdict::Dropped, _) => Err(dropped(&base.location)),
        (_, newest) => Err(replaced(base, newest.as_ref())),
    }
}

/// How publishing a version went.
pub(crate) enum Published {
    /// It is the table's.
    Yes,
    /// Another writer published one of its number first.
    Lost,
    /// Another writer's file is there under its name. Nearly always, that means the same. But if the write was doubled on
    /// the way, the version can have landed and expired before that. The newest version, which the next attempt loads,
    /// tells ([`after_refusal`]).
    Refused(NewVersion),
}

/// Publishes `next`, built on `base`, unless a version with its number is there. The version counts only once a
/// [`Check`] after the put confirms it. An outcome that can't be told is [`WriteError::CommitUnknown`]: nothing that
/// `next` references may be deleted then.
pub(crate) async fn publish<H: Host>(host: &H, base: &TableState, next: &TableState) -> WriteResult<Published> {
    let uri = metadata_uri(&next.location, next.version);
    let bytes = next.metadata.to_json().into_bytes();
    let unknown = |e: String| WriteError::CommitUnknown(format!("{uri}: {e}"));
    let (put, failure) = put_version(host, &uri, next.version, &bytes).await;
    let snapshot = next.metadata.current_snapshot_id().filter(|id| !base.metadata.has_snapshot(*id));
    let new = NewVersion {
        id: next.id(),
        snapshot: snapshot.map(|id| (id, base.metadata.next_sequence_number())),
        manifest_list: snapshot.and_then(|_| next.metadata.manifest_list()),
    };
    if put == Put::Refused {
        return Ok(Published::Refused(new));
    }
    let landed = put == Put::Landed;
    let mut check = Check::new(base.id(), new, put);
    let outcome = settle(host, base, &mut check).await.map_err(|e| unknown(e.to_string()))?;
    let verdict = outcome.verdict;
    if landed && matches!(verdict, Verdict::Outdated | Verdict::Replaced | Verdict::Dropped) {
        // Nobody reads it, unless the table's files were deleted by hand: then nothing newer is there.
        let removed = remove_own(host, &uri, &bytes).await;
        if verdict != Verdict::Outdated {
            removed.map_err(|e| unknown(format!("the table was dropped, and removing this version failed: {e}")))?;
        }
    }
    Ok(if is_committed(base, &uri, &outcome, failure)? { Published::Yes } else { Published::Lost })
}

/// Whether the version at `uri`, built on `base`, is one of the table's, by the `outcome` of its check. `failure` is what
/// the store answered when it was sent.
fn is_committed(base: &TableState, uri: &str, outcome: &Outcome, failure: Option<StoreError>) -> WriteResult<bool> {
    let newest = outcome.newest.as_ref();
    match &outcome.verdict {
        Verdict::Committed => Ok(true),
        Verdict::Outdated => Ok(false),
        Verdict::Replaced => Err(replaced(base, newest)),
        Verdict::Dropped => Err(dropped(&base.location)),
        Verdict::Kept => Err(WriteError::CommitUnknown(format!("{uri}: {COMMITTED_AND_KEPT}"))),
        Verdict::Unknown(doubt) => {
            let failure = failure.map_or_default(|e| format!(" ({e})"));
            let other =
                newest.map_or_default(|newest| format!(". {}", other_table(&base.location, &base.id(), Some(newest))));
            let doubt = format!("can't tell whether the version is one of the table's: {doubt}{failure}{other}");
            Err(WriteError::CommitUnknown(format!("{uri}: {doubt}")))
        }
    }
}

/// What became of a version that another writer's file [refused](Published::Refused), with the newest version.
enum Refusal {
    /// It was never the table's.
    Lost(TableState),
    /// It was the table's all the same, with the snapshot of this id. The newest version doesn't list that any more if it
    /// has expired: then the version after the refused one told.
    Committed(TableState, i64),
}

/// What became of version `new`, built on `base`, after another writer's file [refused](Published::Refused) it, by the
/// newest version. An error if it was lost and the time for more attempts is up, or if nothing shows what became of it.
async fn after_refusal<H: Host>(
    host: &H,
    base: &TableState,
    new: NewVersion,
    attempts: &mut Attempts<'_>,
) -> WriteResult<Refusal> {
    let (uri, snapshot) = (metadata_uri(&base.location, new.id.version), new.snapshot);
    let unknown = |e: WriteError| WriteError::CommitUnknown(format!("{uri}: {e}"));
    let (newest, failed) = match attempts.lost(host, base).await {
        Ok(newest) => (Ok(newest), None),
        Err(e) => (reload(host, base).await, Some(e)),
    };
    let mut check = match &newest {
        Ok(newest) => Check::refused(base.id(), new, newest.version, &newest.metadata),
        Err(_) => Check::new(base.id(), new, Put::Refused),
    };
    let outcome = settle(host, base, &mut check).await.map_err(unknown)?;
    match (is_committed(base, &uri, &outcome, None)?, failed) {
        // Every version that a commit makes has a snapshot of its own.
        (true, _) => Ok(Refusal::Committed(newest.map_err(unknown)?, snapshot.map_or(0, |(id, _)| id))),
        (false, Some(e)) => Err(e),
        (false, None) => Ok(Refusal::Lost(newest.map_err(unknown)?)),
    }
}

/// Sends version `version`, the file `bytes` at `uri`, until the outcome is clear, as [`Sends`] says,
/// and returns what failed, if anything did.
async fn put_version<H: Host>(host: &H, uri: &str, version: u64, bytes: &[u8]) -> (Put, Option<StoreError>) {
    let (mut sends, mut failure) = (Sends::new(put::MAX_SENDS_SHARED), None);
    loop {
        let answer = host.put_if_absent(uri, bytes.to_vec()).await;
        let put = sends.answered(answer.as_ref().ok().copied());
        failure = answer.err().or(failure);
        if let Some(put) = put {
            return (put, failure);
        }
        let found = host.get(uri).await;
        if let Some(put) = sends.read_back(&found.as_ref().map(Option::as_deref), bytes, version) {
            return (put, failure.or(found.err()));
        }
        host.sleep_ms(sends.wait_millis(host.random_u64())).await;
    }
}

/// Does what `check` asks for, until it is settled.
async fn settle<S: Store>(host: &S, base: &TableState, check: &mut Check) -> WriteResult<Outcome> {
    let (prefix, id) = (metadata_prefix(&base.location), base.id());
    let base_uri = metadata_uri(&base.location, base.version);
    loop {
        match check.next() {
            Step::List => {
                let (listed, before) = futures_util::future::join(host.list(&prefix), host.get(&base_uri)).await;
                let there = before.is_ok_and(|file| file.is_some_and(|file| id.is(&file) == Some(true)));
                check.listed(listed?.into_iter().filter_map(|o| Some((metadata_version(&o.uri)?, o.size))), there);
            }
            Step::Read(version) => {
                check.read(host.get(&metadata_uri(&base.location, version)).await?.as_deref());
            }
            Step::Done(outcome) => return Ok(outcome),
        }
    }
}

/// Deletes `uri` if it still holds the `bytes` this writer put there. An error if the file may still be there.
async fn remove_own<H: Host>(host: &H, uri: &str, bytes: &[u8]) -> WriteResult<()> {
    let there = async || Ok::<_, WriteError>(host.get(uri).await?.is_some_and(|found| found == bytes));
    if there().await? {
        // Sent again, it could delete what another writer has put there since. The file tells whether it worked.
        let deleted = host.delete(&[uri.to_string()]).await;
        if deleted.is_err() && there().await? {
            return Ok(deleted?);
        }
    }
    Ok(())
}

/// How an attempt to commit ended.
enum Attempt {
    /// With this version, which has the snapshot of this id.
    Committed(Box<TableState>, i64),
    /// Another writer committed the version first. If its file [refused](Published::Refused) this one, the newest version
    /// has to show that.
    Lost(Option<NewVersion>),
}

/// One attempt: writes the snapshot's files and publishes it. The files that it has written go to `written`, but for
/// those that only the version it committed uses.
async fn attempt_commit<H: Host, S: BuildHasher>(
    host: &H,
    base: &mut TableState,
    change: &Change<DataFile, Entry>,
    props: &HashMap<String, String, S>,
    (kept, written): (&mut Kept, &mut Vec<String>),
) -> WriteResult<Attempt> {
    let snapshot_id = kept.snapshot_id(host, &base.metadata);
    let sequence_number = base.metadata.next_sequence_number();
    let mut uploads: Vec<(String, Vec<u8>)> = vec![];
    let result = async {
        let (id, uri, confirmed) = (base.id(), metadata_uri(&base.location, base.version), base.confirmed);
        // A version from a head is compared with the file, which can be another table's.
        let look = async || {
            if confirmed { host.exists(&uri).await.unwrap_or(true) } else { still_there(host, &id, &uri).await }
        };
        let prepare = prepare_snapshot(host, base, change, props, kept, &mut uploads);
        let (there, prepared) = futures_util::future::join(look(), prepare).await;
        let (next, index) = match prepared {
            // An idle writer's version may have expired long ago.
            _ if !there => return Ok(Err(None)),
            Ok(prepared) => prepared,
            Err(e) => {
                has_expired(host, base, e).await?;
                return Ok(Err(None));
            }
        };
        Ok::<_, WriteError>(match publish(host, base, &next).await? {
            Published::Yes => Ok((next, index)),
            Published::Lost => Err(None),
            Published::Refused(new) => Err(Some(new)),
        })
    }
    .await;
    let (mut table, index) = match result {
        Ok(Ok(published)) => published,
        failed => {
            written.extend(uploads.into_iter().map(|(uri, _)| uri));
            return failed.map(|lost| Attempt::Lost(lost.err().flatten()));
        }
    };
    written.extend(uploads.into_iter().map(|(uri, _)| uri).filter(|uri| kept.has(uri)));

    // The head needs them. It goes without if they can't be read.
    let max_bytes = if table.contract.head_format.is_some() { table.contract.head_read_bytes } else { 0 };
    let _ = base.find_files(host, max_bytes).await;
    table.files = base.files.as_ref().map(|files| {
        let removed: HashSet<&str> = change.removed().iter().map(|e| e.file.path.as_str()).collect();
        let mut next: Vec<Entry> = change
            .added()
            .iter()
            .enumerate()
            .map(|(i, f)| Entry {
                status: Status::Added,
                snapshot_id,
                sequence_number: change.data_sequence(i).unwrap_or(sequence_number),
                file_sequence_number: sequence_number,
                file: Arc::new(f.clone()),
            })
            .collect();
        next.extend(files.iter().filter(|e| !removed.contains(e.file.path.as_str())).cloned());
        next
    });
    table.last_values = match index {
        NewIndex { written: Some(batch), .. } => Some(batch),
        NewIndex { location: Some(_), .. } => base.last_values.clone(),
        NewIndex { location: None, .. } => None,
    };
    table.batch_ids = std::mem::take(&mut base.batch_ids);
    let live: HashSet<&str> = table.files.iter().flatten().map(|e| e.file.path.as_str()).collect();
    table.footers = base.footers.clone();
    table.footers.retain(|path, _| live.contains(path.as_str()));
    Ok(Attempt::Committed(Box::new(table), snapshot_id))
}

/// Uploads the files of the new snapshot (recorded in `uploads` first), and makes the metadata of
/// the version that adds it.
async fn prepare_snapshot<H: Host, S: BuildHasher>(
    host: &H,
    base: &mut TableState,
    change: &Change<DataFile, Entry>,
    props: &HashMap<String, String, S>,
    kept: &mut Kept,
    uploads: &mut Vec<(String, Vec<u8>)>,
) -> WriteResult<(TableState, NewIndex)> {
    let sequence_number = base.metadata.next_sequence_number();
    let snapshot_id = kept.snapshot_id(host, &base.metadata);
    let mut keep = kept.clone();
    let manifests = write_manifests(host, base, change, &mut keep, uploads).await?;
    let mut base_summary = base.summary(host).await?;
    if let Some(summary) = &mut base_summary {
        base.ingest_state().add_to(summary);
    }
    let action = change.index_action(base_summary.as_ref(), base.contract.time_column.is_some());
    let index = new_index(host, base, action, snapshot_id, uploads).await?;
    let list_uri = manifest_list_uri(&base.location, snapshot_id, uuid_v4(host));
    let list = write_manifest_list(&manifests, snapshot_id, base.metadata.current_snapshot_id(), sequence_number)?;
    // As a reader gets them, with their sequence numbers.
    let manifests = read_manifest_list(&list)?;
    uploads.push((list_uri.clone(), list));
    let puts = uploads.iter().map(|(uri, bytes)| host.put(uri, bytes.clone()));
    futures_util::future::try_join_all(puts).await?;
    // Not before they are there.
    *kept = keep;

    let added = FileTotals::of(change.added().iter().map(|f| (f.record_count, f.file_size)));
    let removed = FileTotals::of(change.removed().iter().map(|e| (e.file.record_count, e.file.file_size)));
    let by_field_id_after = base.metadata.by_field_id_after();
    let current = BaseSnapshot { summary: base_summary.as_ref(), by_field_id_after };
    let summary = snapshot_summary(props, &current, index.location.as_deref(), added, removed);
    let state = IngestState::in_summary(&summary).property(sequence_number)?;
    // Snapshot and metadata logs must stay in time order, so a writer whose clock is behind the
    // last one's dates its commit at the table's last update.
    let now = host.now_ms().max(base.metadata.last_updated_ms());
    let snapshot = NewSnapshot {
        snapshot_id,
        sequence_number,
        timestamp_ms: now,
        manifest_list: list_uri,
        operation: change.operation().as_str().into(),
        summary,
    };
    let previous = metadata_uri(&base.location, base.version);
    let mut metadata = base.metadata.with_snapshot(&snapshot, &previous, now)?;
    // On a table with rollups, the first record of what retention dropped is the engine's: it has to say what an
    // earlier release dropped too, which this writer doesn't look for.
    let first_of_engine = base.contract.dropped_before.is_none() && !base.contract.rollups.is_empty();
    if let Some((key, value)) = change.property(&base.contract).filter(|_| !first_of_engine) {
        metadata = metadata.with_property(&key, Some(&value))?;
    }
    if state.is_some() || base.metadata.properties().contains_key(property::INGEST_STATE) {
        metadata = metadata.with_property(property::INGEST_STATE, state.as_deref())?;
    }
    // Loaded first: metadata this Timelake can't load is never committed.
    let table = TableState::from_metadata(&base.location, base.version + 1, metadata)?;
    Ok((TableState { manifest_list: manifests.into(), ..table }, index))
}

/// Writes a manifest of the added files, then carries the base snapshot's manifests over or
/// rewrites them, as [`manifest_plan`] says. `base` knows its files if it has to read them all for that. What an earlier
/// attempt has `kept` isn't read or written again.
async fn write_manifests<H: Host>(
    host: &H,
    base: &mut TableState,
    change: &Change<DataFile, Entry>,
    kept: &mut Kept,
    uploads: &mut Vec<(String, Vec<u8>)>,
) -> WriteResult<Vec<ManifestFile>> {
    let metadata = &base.metadata;
    let snapshot_id = kept.snapshot_id(host, metadata);
    let schema_json = metadata.schema_json()?.to_string();
    let (spec_id, spec_fields) = metadata.partition_spec_json()?;
    let spec_fields_json = spec_fields.to_string();
    let partition_type = metadata.partition_type()?;
    let ctx = ManifestContext {
        schema_json: &schema_json,
        schema_id: metadata.schema_id(),
        spec_fields_json: &spec_fields_json,
        spec_id,
        partition_type: &partition_type,
    };
    let mut write = |kind: &str, entries: &[ManifestWrite]| -> WriteResult<ManifestFile> {
        let uri = manifest_uri(&base.location, uuid_v4(host), kind);
        let bytes = write_manifest(&ctx, entries)?;
        let mf = manifest_file(&uri, &bytes, spec_id, snapshot_id, entries, &partition_type);
        uploads.push((uri, bytes));
        Ok(mf)
    };
    let mut new: Vec<ManifestFile> = kept.added().cloned().into_iter().collect();
    let added = change.added();
    if new.is_empty() && !added.is_empty() {
        let entries: Vec<ManifestWrite> = added
            .iter()
            .enumerate()
            .map(|(i, f)| ManifestWrite {
                status: Status::Added,
                snapshot_id: Some(snapshot_id),
                sequence_number: change.data_sequence(i),
                file_sequence_number: None,
                file: Arc::new(f.clone()),
            })
            .collect();
        new.push(write("added", &entries)?);
        kept.add(new[0].clone());
    }

    let current = base.manifests(host).await?.to_vec();
    let partitioned = current.iter().try_for_each(|m| base.contract.check_manifest_partitioning(m.partition_spec_id));
    partitioned.map_err(|e| WriteError::invalid(format!("{}: {e}", base.location)))?;
    let removed: HashSet<&str> = change.removed().iter().map(|e| e.file.path.as_str()).collect();
    let ManifestPlan::Rewrite { merge } = manifest_plan(removed.len(), current.len(), new.len()) else {
        new.extend(current);
        return Ok(new);
    };
    if let Some(manifests) = kept.rewritten(&current, merge, new.len()) {
        new.extend(manifests);
        return Ok(new);
    }
    let (others, unread): (Vec<_>, Vec<_>) = current.into_iter().partition(|m| kept.is_other(m));
    let loaded = futures_util::future::try_join_all(unread.iter().map(|m| TableState::manifest(host, m))).await?;
    if others.is_empty() {
        base.files.get_or_insert_with(|| live(loaded.iter().flatten()).cloned().collect());
    }
    let rewritten = rewrite_manifests(loaded.iter().map(Vec::as_slice), &removed, merge)
        .map_err(|e| WriteError::Conflict(format!("{}: {e}", base.location)))?;
    let entry = |e: &Entry, status: Status, snapshot: i64| ManifestWrite {
        status,
        snapshot_id: Some(snapshot),
        sequence_number: Some(e.sequence_number),
        file_sequence_number: Some(e.file_sequence_number),
        file: Arc::clone(&e.file),
    };
    let mut by = vec![];
    if !rewritten.kept.is_empty() {
        let stay: Vec<_> = rewritten.kept.iter().map(|e| entry(e, Status::Existing, e.snapshot_id)).collect();
        by.push(write("merged", &stay)?);
    }
    if !rewritten.removed.is_empty() {
        let deleted: Vec<_> = rewritten.removed.iter().map(|e| entry(e, Status::Deleted, snapshot_id)).collect();
        by.push(write("deleted", &deleted)?);
    }
    let carried: HashSet<usize> = rewritten.carried.into_iter().collect();
    let (carried, replaced): (Vec<_>, Vec<_>) = unread.into_iter().enumerate().partition(|(i, _)| carried.contains(i));
    new.extend(by.iter().cloned());
    kept.rewrite(replaced.into_iter().map(|(_, m)| m.path).collect(), by);
    kept.others(carried.iter().map(|(_, m)| m.path.clone()));
    new.extend(carried.into_iter().map(|(_, m)| m).chain(others));
    Ok(new)
}

/// The new snapshot's last-value index: where it is, and its rows if this commit wrote it.
struct NewIndex {
    location: Option<String>,
    written: Option<RecordBatch>,
}

/// The last-value index of the new snapshot.
async fn new_index<H: Host>(
    host: &H,
    base: &mut TableState,
    action: IndexAction<'_>,
    snapshot_id: i64,
    uploads: &mut Vec<(String, Vec<u8>)>,
) -> WriteResult<NewIndex> {
    let time_column = base.contract.time_column.clone();
    let index = match action {
        IndexAction::Keep => return Ok(NewIndex { location: base.last_value_index(), written: None }),
        IndexAction::Drop => None,
        IndexAction::Extend(latest) => match last_values(host, base).await? {
            Some(before) => merge_latest(&base.schema, &base.contract, &[before, latest.clone()])?,
            // Without the one before, the new one would lack the series that aren't in this append.
            None if base.last_value_index().is_some() => None,
            None => merge_latest(&base.schema, &base.contract, std::slice::from_ref(latest))?,
        },
        IndexAction::Trim(cutoff) => match (last_values(host, base).await?, &time_column) {
            (Some(index), Some(time)) => Some(lvi::retain_since(&index, time, cutoff)?),
            _ => None,
        },
        IndexAction::Set(latest) => Some(latest.clone()),
    };
    let Some(index) = index else { return Ok(NewIndex { location: None, written: None }) };
    let uri = last_value_index_uri(&base.location, snapshot_id, uuid_v4(host));
    uploads.push((uri.clone(), lvi::encode(&index)?));
    Ok(NewIndex { location: Some(uri), written: Some(index) })
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestChange = Change<(u64, u64), TestEntry>;

    #[derive(Debug)]
    struct TestEntry(&'static str, bool);

    impl ManifestEntry for TestEntry {
        fn path(&self) -> &str {
            self.0
        }

        fn is_deleted(&self) -> bool {
            self.1
        }
    }

    fn summary(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
    }

    fn batch() -> RecordBatch {
        RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()))
    }

    #[test]
    fn the_index_is_extended_kept_trimmed_set_or_dropped() {
        let latest = batch();
        let with_index = summary(&[(summary::LAST_VALUE_INDEX, "lvi"), (summary::TOTAL_RECORDS, "5")]);
        let without = summary(&[(summary::TOTAL_RECORDS, "5")]);
        let empty = summary(&[(summary::TOTAL_RECORDS, "0")]);
        let append = |latest: Option<RecordBatch>| TestChange::Append { files: vec![], latest, batch_ids: vec![] };
        let delete = |lvi_cutoff| TestChange::Delete { removed: vec![], lvi_cutoff, dropped_before: None };
        let replace = TestChange::Replace { removed: vec![], added: vec![], sequence_numbers: vec![] };

        assert_eq!(append(Some(latest.clone())).index_action(Some(&with_index), true), IndexAction::Extend(&latest));
        // An index that doesn't cover the rows already there isn't started by an append.
        assert_eq!(append(Some(latest.clone())).index_action(Some(&without), true), IndexAction::Drop);
        for unknown in
            [summary(&[]), summary(&[(summary::TOTAL_RECORDS, "-1")]), summary(&[(summary::TOTAL_RECORDS, "")])]
        {
            assert_eq!(append(Some(latest.clone())).index_action(Some(&unknown), true), IndexAction::Drop);
        }
        for empty in [None, Some(&empty)] {
            assert_eq!(append(Some(latest.clone())).index_action(empty, true), IndexAction::Extend(&latest));
        }
        assert_eq!(append(None).index_action(Some(&with_index), true), IndexAction::Drop);
        // Compaction keeps the newest row per series.
        assert_eq!(replace.index_action(Some(&with_index), true), IndexAction::Keep);
        assert_eq!(delete(Some(7)).index_action(Some(&with_index), true), IndexAction::Trim(7));
        assert_eq!(delete(Some(7)).index_action(Some(&without), true), IndexAction::Keep);
        assert_eq!(delete(Some(7)).index_action(Some(&with_index), false), IndexAction::Keep);
        assert_eq!(delete(None).index_action(Some(&with_index), true), IndexAction::Keep);
        let without_cutoff =
            TestChange::Delete { removed: vec![TestEntry("a", true)], lvi_cutoff: None, dropped_before: None };
        assert_eq!(without_cutoff.index_action(Some(&with_index), true), IndexAction::Drop);
        let index = TestChange::Index { latest: latest.clone() };
        assert_eq!(index.index_action(Some(&without), true), IndexAction::Set(&latest));
        assert_eq!(index.operation(), Operation::Replace);
    }

    #[test]
    fn only_appends_are_checked_for_their_batch_id() {
        let batch_ids = vec![BatchId::from("b1")];
        assert_eq!(TestChange::Append { files: vec![], latest: None, batch_ids }.batch_ids(), [BatchId::from("b1")]);
        let delete = TestChange::Delete { removed: vec![], lvi_cutoff: None, dropped_before: None };
        assert_eq!(delete.batch_ids().len(), 0);
    }

    #[test]
    fn what_retention_dropped_is_recorded_and_never_moves_back() {
        let hour = 3_600_000_000;
        let delete = |dropped_before| TestChange::Delete { removed: vec![], lvi_cutoff: None, dropped_before };
        let recorded = |hours: Option<i64>| Contract {
            dropped_before: hours.map(|h| h * hour),
            ..Contract::from_properties(&HashMap::new()).unwrap()
        };
        let property = Some((property::DROPPED_BEFORE.to_string(), "7200000".to_string()));
        for (before, dropped, expected) in [
            (None, Some(2 * hour), &property),
            (Some(1), Some(2 * hour), &property),
            (Some(2), Some(2 * hour), &None),
            (Some(3), Some(2 * hour), &None),
            (Some(1), None, &None),
        ] {
            assert_eq!(&delete(dropped).property(&recorded(before)), expected, "{before:?}, then {dropped:?}");
        }
        assert_eq!(
            TestChange::Append { files: vec![], latest: None, batch_ids: vec![] }.property(&recorded(None)),
            None
        );
    }

    #[test]
    fn summaries_carry_totals_rollup_sources_and_the_index() {
        let before = summary(&[
            (summary::TOTAL_RECORDS, "10"),
            (summary::TOTAL_DATA_FILES, "2"),
            (summary::TOTAL_FILES_SIZE, "100"),
            (summary::ROLLUP_SOURCE_SNAPSHOT, "7"),
            (summary::ROLLUP_FIELD_IDS, "{}"),
            (summary::LAST_VALUE_INDEX, "old"),
            (summary::BATCH_ID, "b0"),
        ]);
        let props = summary(&[(summary::BATCH_ID, "b1")]);
        let added = FileTotals::of([(3, 30)]);
        let removed = FileTotals::of([(4, 40), (1, 10)]);
        let base = |summary| BaseSnapshot { summary: Some(summary), by_field_id_after: 7 };
        let s = snapshot_summary(&props, &base(&before), Some("new"), added, removed);
        let get = |k: &str| s.get(k).map(String::as_str);
        assert_eq!(get(summary::BATCH_ID), Some("b1"));
        assert_eq!(get(summary::ROLLUP_SOURCE_SNAPSHOT), Some("7"));
        assert_eq!(get(summary::ROLLUP_FIELD_IDS), Some("{}"));
        assert_eq!(get(summary::BY_FIELD_ID_AFTER), Some("7"));
        assert_eq!(get(summary::LAST_VALUE_INDEX), Some("new"));
        assert_eq!((get(summary::ADDED_RECORDS), get(summary::DELETED_DATA_FILES)), (Some("3"), Some("2")));
        assert_eq!(get(summary::TOTAL_RECORDS), Some("8"));
        assert_eq!(get(summary::TOTAL_DATA_FILES), Some("1"));
        assert_eq!(get(summary::TOTAL_FILES_SIZE), Some("80"));
        assert_eq!(get(summary::TOTAL_DELETE_FILES), Some("0"));

        // An ingestion's state is the table's, until a commit sets a new value.
        let offset = "timelake.ingest.offset";
        let (at_5, at_6) = (summary(&[(offset, "5"), ("timelake.ingest.epoch", "1")]), summary(&[(offset, "6")]));
        let s = snapshot_summary(&at_6, &base(&at_5), None, FileTotals::default(), FileTotals::default());
        assert_eq!((s[offset].as_str(), s["timelake.ingest.epoch"].as_str()), ("6", "1"));

        // Nothing added or removed: no change counters, and totals saturate rather than wrap.
        let nothing = BaseSnapshot::<std::hash::RandomState> { summary: None, by_field_id_after: 0 };
        let s = snapshot_summary(&props, &nothing, None, FileTotals::default(), FileTotals::of([(5, 5)]));
        assert_eq!((s.get(summary::ADDED_RECORDS), s.get(summary::LAST_VALUE_INDEX)), (None, None));
        assert_eq!(s.get(summary::TOTAL_RECORDS).map(String::as_str), Some("0"));

        // A total that the base doesn't say isn't made up.
        let unsure = summary(&[(summary::TOTAL_DATA_FILES, "2"), (summary::TOTAL_FILES_SIZE, "-1")]);
        let s = snapshot_summary(&props, &base(&unsure), None, added, removed);
        let get = |k: &str| s.get(k).map(String::as_str);
        assert_eq!((get(summary::TOTAL_DATA_FILES), get(summary::ADDED_RECORDS)), (Some("1"), Some("3")));
        assert_eq!((get(summary::TOTAL_RECORDS), get(summary::TOTAL_FILES_SIZE)), (None, None));
    }

    #[test]
    fn rows_are_counted_from_a_manifest_list_if_it_says_them_for_certain() {
        let counts = |added, existing, deleted_files| ManifestCounts { added, existing, deleted_files };
        for (list, rows) in [
            (vec![], Some("0")),
            (vec![counts((0, 0), (0, 0), 3)], Some("0")),
            (vec![counts((2, 7), (0, 0), 0), counts((1, 1), (3, 4), 5)], Some("12")),
            // Counters that aren't there read as 0.
            (vec![counts((0, 0), (0, 0), 0)], None),
            (vec![counts((2, 7), (0, 0), 0), counts((1, 0), (0, 0), 0)], None),
            (vec![counts((2, 7), (3, 0), 0)], None),
            (vec![counts((2, -7), (0, 0), 0)], None),
            (vec![counts((0, 7), (0, 0), 1)], None),
        ] {
            let mut s = summary(&[(summary::TOTAL_RECORDS, "0")]);
            count_rows(&mut s, list.clone());
            assert_eq!(s.get(summary::TOTAL_RECORDS).map(String::as_str), rows, "{list:?}");
        }
        for (total, uncounted) in [("0", true), ("-1", true), ("many", true), ("1", false)] {
            assert_eq!(rows_uncounted(&summary(&[(summary::TOTAL_RECORDS, total)])), uncounted, "{total}");
        }
        assert!(rows_uncounted(&summary(&[])));
    }

    /// Commits say after which one all of them went by field ids. One that doesn't starts that anew, unless it is an
    /// append, which leaves older rows alone.
    #[test]
    fn a_table_tells_since_when_its_commits_go_by_field_ids() {
        let past = |&(sequence_number, operation, after): &(i64, &str, Option<&str>)| {
            let said: Vec<_> = after.iter().map(|after| (summary::BY_FIELD_ID_AFTER, *after)).collect();
            PastSnapshot::new(&summary(&said), operation, sequence_number)
        };
        let last = |history: &[(i64, _, _)]| history.last().map_or(0, |snapshot| snapshot.0);
        let after = |history: &[_]| by_field_id_after(history.iter().rev().map(past), last(history));
        let (ours, theirs) = ((1, "append", Some("0")), (1, "append", None));
        for (history, expected) in [
            (vec![], 0),
            (vec![ours], 0),
            (vec![theirs], 0),
            (vec![theirs, (2, "append", None)], 0),
            (vec![ours, (2, "replace", None)], 2),
            (vec![ours, (2, "overwrite", None), (3, "append", None), (4, "append", None)], 2),
            (vec![ours, (2, "delete", None), (3, "append", Some("2")), (4, "append", None)], 2),
            (vec![ours, (2, "append", None), (3, "replace", Some("0"))], 0),
            (vec![ours, (2, "append", Some("?"))], 0),
            (vec![ours, (2, "replace", Some("?"))], 2),
            // The one before was expired, or the history began again.
            (vec![(3, "append", None)], 3),
            (vec![(3, "append", None), (4, "append", None)], 3),
        ] {
            assert_eq!(after(&history), expected, "{history:?}");
        }
        assert_eq!(by_field_id_after([], 5), 5, "replaced by a table without a snapshot");
    }

    #[test]
    fn appends_merge_manifests_past_the_limit_and_removals_rewrite_theirs() {
        assert_eq!(manifest_plan(0, MERGE_MANIFESTS_AT - 1, 1), ManifestPlan::Carry);
        assert_eq!(manifest_plan(0, MERGE_MANIFESTS_AT, 1), ManifestPlan::Rewrite { merge: true });
        assert_eq!(manifest_plan(2, 1, 0), ManifestPlan::Rewrite { merge: false });

        let manifests =
            [vec![TestEntry("a", false), TestEntry("gone", true)], vec![TestEntry("b", false), TestEntry("c", false)]];
        let slices = || manifests.iter().map(Vec::as_slice);
        let removed: HashSet<&str> = ["c"].into();
        let r = rewrite_manifests(slices(), &removed, false).unwrap();
        assert_eq!(r.carried, [0]);
        assert_eq!(r.kept.iter().map(|e| e.0).collect::<Vec<_>>(), ["b"]);
        assert_eq!(r.removed.iter().map(|e| e.0).collect::<Vec<_>>(), ["c"]);

        let r = rewrite_manifests(slices(), &HashSet::new(), true).unwrap();
        assert!(r.carried.is_empty() && r.removed.is_empty());
        assert_eq!(r.kept.iter().map(|e| e.0).collect::<Vec<_>>(), ["a", "b", "c"], "deleted entries are dropped");

        // A file another writer removed already is a conflict.
        let removed: HashSet<&str> = ["c", "gone"].into();
        assert_eq!(rewrite_manifests(slices(), &removed, false).unwrap_err(), NotInTable { missing: 1, of: 2 });
    }

    #[test]
    fn backoff_grows_with_the_attempt() {
        assert_eq!(backoff_millis(2, 0), 10);
        assert_eq!(backoff_millis(3, 44), 147);
        assert_eq!(backoff_millis(usize::MAX, 44), 490, "up to the tenth");
    }
}
