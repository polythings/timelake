//! Commits (spec 2). The protocol both writers follow is defined here once, without I/O: what a
//! change records in the snapshot summary, what happens to the last-value index, which manifests
//! are carried over or rewritten, how a conditional metadata PUT is judged, and how long a writer
//! waits between attempts. The engine (`timelake::commit`, with iceberg-rust's types) and
//! [`commit`] below (over a [`Host`]) each do their own I/O around it.
//!
//! [`commit`] uploads every file of a snapshot (manifests, manifest list, last-value index) at
//! once, then writes `vN+1.metadata.json` only if absent, and lists the metadata files to make sure
//! that the version is the table's ([`NewVersion`]). When another writer got there first, it loads
//! the table again and tries on top of it. It writes the version hint after the commit and waits
//! for it (the engine writes it in the background); a failure there is ignored, as readers don't
//! rely on it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use lakekit_core::StoreError;

use crate::error::{WriteError, WriteResult};
use crate::iceberg::{
    DataFile, Entry, ManifestContext, ManifestFile, ManifestWrite, Status, manifest_file, write_manifest,
    write_manifest_list,
};
use crate::layout::{
    hint_uri, last_value_index_uri, manifest_list_uri, manifest_uri, metadata_prefix, metadata_uri, metadata_version,
};
use crate::lvi;
use crate::metadata::{NewSnapshot, TimelakeMetadata};
use crate::rows::merge_latest;
use crate::store::{Host, Store, uuid_v4};
use crate::table::TableState;
use crate::{Contract, property, summary};

mod put;
mod verify;
mod versions;

pub use put::{MAX_SENDS, Put, Sends};
pub use verify::{Check, Doubt, NewVersion, Outcome, Step, Verdict};
pub use versions::{Newest, VersionId, is_table, newest_version, same_table, table_uuid_in};

/// Above this many manifests, an append merges the existing ones into one, keeping scan planning
/// to a handful of reads no matter how many commits a table has seen.
pub const MERGE_MANIFESTS_AT: usize = 8;
/// Attempts before a commit that keeps losing the race gives up with a conflict.
pub const MAX_ATTEMPTS: usize = 10;
/// Wait before attempt `n`: between these milliseconds, times `n`.
const BACKOFF_MILLIS: (u64, u64) = (5, 50);

/// How long to wait before attempt `attempt` (from 2), given a `random` number: a random number of
/// milliseconds between 5 and 50, times `attempt`, so writers that lost the same race don't meet
/// again.
pub fn backoff_millis(attempt: usize, random: u64) -> u64 {
    let (lo, hi) = BACKOFF_MILLIS;
    (lo + random % (hi - lo)).saturating_mul(u64::try_from(attempt).unwrap_or(u64::MAX))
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
        /// Series whose newest row is older leave the last-value index.
        lvi_cutoff: Option<i64>,
        /// Retention dropped the partitions that ended by this time (µs since the epoch): recorded in the table's
        /// properties by the same commit ([`Change::property`]).
        dropped_before: Option<i64>,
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
            Self::Replace { added, .. } => added,
            Self::Delete { .. } | Self::Index { .. } => &[],
        }
    }

    /// The files removed.
    pub fn removed(&self) -> &[E] {
        match self {
            Self::Append { .. } | Self::Index { .. } => &[],
            Self::Replace { removed, .. } | Self::Delete { removed, .. } => removed,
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
        }
    }

    /// The batch id to look for in the table's history (the current snapshot and its ancestors):
    /// an append whose id is there is a duplicate and commits nothing. Only appends have one.
    pub fn batch_id<'p, S: BuildHasher>(&self, props: &'p HashMap<String, String, S>) -> Option<&'p str> {
        match self {
            Self::Append { .. } => props.get(summary::BATCH_ID).map(String::as_str),
            _ => None,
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
    /// row), kept on compaction, trimmed to the retention cutoff on delete, and set by
    /// [`Change::Index`].
    pub fn index_action(&self, base_summary: Option<&HashMap<String, String>>, time_column: bool) -> IndexAction<'_> {
        let has_index = base_summary.is_some_and(|base| base.contains_key(summary::LAST_VALUE_INDEX));
        match self {
            Self::Append { latest: Some(latest), .. } => {
                let empty = total(base_summary, summary::TOTAL_RECORDS) == Some(0);
                if has_index || empty { IndexAction::Extend(latest) } else { IndexAction::Drop }
            }
            Self::Append { latest: None, .. } => IndexAction::Drop,
            Self::Delete { lvi_cutoff: Some(cutoff), .. } if has_index && time_column => IndexAction::Trim(*cutoff),
            Self::Replace { .. } | Self::Delete { .. } => IndexAction::Keep,
            Self::Index { latest } => IndexAction::Set(latest),
        }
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

/// The new snapshot's summary: the caller's `props`, the rollup source carried over from the base
/// snapshot's summary until a refresh records a newer one, the last-value index's location, and
/// Iceberg's counters for the files `added` and `removed`.
pub fn snapshot_summary<S: BuildHasher, T: BuildHasher>(
    props: &HashMap<String, String, S>,
    base: Option<&HashMap<String, String, T>>,
    index: Option<&str>,
    added: FileTotals,
    removed: FileTotals,
) -> HashMap<String, String> {
    let mut out: HashMap<String, String> = props.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    for key in [summary::ROLLUP_SOURCE_SNAPSHOT, summary::ROLLUP_SOURCE_SEQUENCE] {
        if let (false, Some(v)) = (out.contains_key(key), base.and_then(|base| base.get(key))) {
            out.insert(key.into(), v.clone());
        }
    }
    if let Some(location) = index {
        out.insert(summary::LAST_VALUE_INDEX.into(), location.to_string());
    }
    out.extend(counters(base, added, removed));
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
}

// The shared write path's commit.

/// Commits `change` on top of the newest version, retrying on conflicts. `props` go into the
/// snapshot summary.
pub async fn commit<H: Host, S: BuildHasher>(
    host: &H,
    base: TableState,
    change: &Change<DataFile, Entry>,
    props: &HashMap<String, String, S>,
) -> WriteResult<(TableState, CommitInfo)> {
    let started = host.now_ms();
    let elapsed = || Duration::from_millis(u64::try_from(host.now_ms().saturating_sub(started)).unwrap_or(0));
    let mut base = base;
    for attempt in 1..=MAX_ATTEMPTS {
        if attempt > 1 {
            host.sleep_ms(backoff_millis(attempt, host.random_u64())).await;
            base = reload(host, &base).await?;
        }
        if let Some(id) = change.batch_id(props)
            && base.metadata.history_has_batch(id)
        {
            let info = CommitInfo {
                snapshot_id: base.metadata.current_snapshot_id().unwrap_or_default(),
                version: base.version,
                attempts: attempt,
                duration: elapsed(),
                duplicate: true,
            };
            return Ok((base, info));
        }
        if let Some((table, snapshot_id)) = attempt_commit(host, &mut base, change, props).await? {
            let info = CommitInfo {
                snapshot_id,
                version: table.version,
                attempts: attempt,
                duration: elapsed(),
                duplicate: false,
            };
            return Ok((table, info));
        }
    }
    Err(gave_up(&base))
}

/// The newest version of the table `base` is a version of. An error if the table was dropped, or
/// replaced: the schema and settings of the one there now may differ.
pub(crate) async fn reload<H: Host>(host: &H, base: &TableState) -> WriteResult<TableState> {
    let (mut table, mut newest) = (TableState::load(host, &base.location).await?, None);
    for _ in 0..MAX_ATTEMPTS {
        if is_next(host, base, &table, newest.as_ref()).await? {
            return Ok(table);
        }
        // The table is hidden by a file that a dropped one left, or it isn't there any more.
        let (there, outcome) = match find(host, base, true).await? {
            Found::There { newest, outcome, .. } => (newest, outcome),
            Found::Gone(e) => return Err(e),
        };
        remove_leftovers(host, base, &outcome).await;
        table = TableState::load_version(host, &base.location, there.version).await?;
        newest = Some(there);
    }
    Err(gave_up(base))
}

fn gave_up(base: &TableState) -> WriteError {
    WriteError::Conflict(format!("{}: gave up after {MAX_ATTEMPTS} attempts", base.location))
}

/// What [`find`] found.
pub(crate) enum Found {
    /// The table's newest version, and the files above it.
    There {
        newest: VersionId,
        outcome: Outcome,
        /// Every version listed.
        listed: BTreeSet<u64>,
    },
    /// The table was dropped, or replaced, as this error says.
    Gone(WriteError),
}

/// Finds the newest version of the table `base` is a version of, where a file that a writer of a
/// dropped table left hides it from a load. An error if it can't be told. `known`: the writer had
/// `base` as a version of the table. One from a head may be of a dropped table even if its file is
/// there: a writer with Timelake 0.7.0 goes on with such a table, and writes both.
pub(crate) async fn find<S: Store>(host: &S, base: &TableState, known: bool) -> WriteResult<Found> {
    let mut check = Check::find(base.id());
    let outcome = settle(host, base, known, &mut check).await?;
    match (outcome.verdict, outcome.newest.clone()) {
        (Verdict::Outdated, Some(newest)) => Ok(Found::There { newest, outcome, listed: check.into_listed() }),
        (Verdict::Unknown(doubt), _) => {
            let what = "can't tell which version is the table's newest";
            Err(WriteError::Conflict(format!("{}: {what}: {doubt}", base.location)))
        }
        (Verdict::Dropped, _) => Ok(Found::Gone(dropped(base))),
        _ => Ok(Found::Gone(replaced(base))),
    }
}

/// Whether `table`, loaded since `base`, is a version of the same table to go on from. Another writer
/// of a dropped table may have left a file with its `table-uuid`, right after the newest version of
/// the one created in its place. So it has to be `newest`, which a [`Check`] found, or the version
/// before it is the table's too, once this one is loaded.
async fn is_next<S: Store>(
    host: &S,
    base: &TableState,
    table: &TableState,
    newest: Option<&VersionId>,
) -> WriteResult<bool> {
    let (id, base) = (table.id(), base.id());
    if id.table_uuid != base.table_uuid {
        return Ok(false);
    }
    if newest == Some(&id) || id == base || id.version == 1 {
        return Ok(true);
    }
    let before = host.get(&metadata_uri(&table.location, id.version - 1)).await?;
    Ok(before.is_some_and(|file| is_table(&id.table_uuid, &file) == Some(true)))
}

/// The error of a writer whose table was dropped and created again.
fn replaced(base: &TableState) -> WriteError {
    WriteError::Conflict(format!(
        "{}: the table was dropped and created again since version {} was loaded; load it again",
        base.location, base.version
    ))
}

fn dropped(base: &TableState) -> WriteError {
    WriteError::NotFound(format!("{}: the table was dropped", base.location))
}

/// Whether the metadata file of version `base` is still there to commit on top of. If not, expiry
/// deleted it, and newer versions exist, or the table was dropped. This only saves commits that
/// would fail: a failed read says nothing, and [`publish`] checks again.
pub(crate) async fn still_there<H: Host>(host: &H, base: &VersionId, uri: &str) -> bool {
    host.get(uri).await.map_or(true, |found| found.is_some_and(|file| base.is(&file) != Some(false)))
}

/// Whether `e`, from building the next version on `base`, only says that the table has gone on: a file that
/// `base` uses expired. The metadata file of `base` can still be there, if its delete hasn't arrived yet, or
/// failed, or with settings that keep metadata files longer than snapshots.
async fn has_expired<H: Host>(host: &H, base: &TableState, e: &WriteError) -> bool {
    matches!(e, WriteError::NotFound(_))
        && match find(host, base, true).await {
            Ok(Found::There { newest, .. }) => newest.version > base.version,
            Ok(Found::Gone(_)) => true,
            Err(_) => false,
        }
}

/// Publishes `next`, built on `base`, unless a version with its number is there; `false` if the
/// writer lost the race. The version counts only once a [`Check`] after the put confirms it. An
/// outcome that can't be told is [`WriteError::CommitUnknown`]: nothing that `next` references may
/// be deleted then.
pub(crate) async fn publish<H: Host>(host: &H, base: &TableState, next: &TableState) -> WriteResult<bool> {
    let uri = metadata_uri(&next.location, next.version);
    let bytes = next.metadata.to_json().into_bytes();
    let unknown = |e: String| WriteError::CommitUnknown(format!("{uri}: {e}"));
    let (put, failure) = put_version(host, &uri, next.version, &bytes).await;
    let snapshot = next.metadata.current_snapshot_id().filter(|id| !base.metadata.has_snapshot(*id));
    let new = NewVersion { id: next.id(), snapshot: snapshot.map(|id| (id, base.metadata.next_sequence_number())) };
    let (landed, refused) = (put == Put::Landed, put == Put::Refused);
    let mut check = Check::new(base.id(), new, put);
    let outcome = match settle(host, base, true, &mut check).await {
        Err(_) if refused => return Ok(false),
        outcome => outcome.map_err(|e| unknown(e.to_string()))?,
    };
    let verdict = outcome.verdict;
    if landed && matches!(verdict, Verdict::Outdated | Verdict::Replaced | Verdict::Dropped) {
        // Beside the table, or hiding the one created in its place. Left there, it is only safe
        // where newer versions exist.
        let removed = remove_own(host, &uri, &bytes).await;
        if verdict != Verdict::Outdated {
            removed.map_err(|e| unknown(format!("the table was dropped, and removing this version failed: {e}")))?;
        }
    }
    remove_leftovers(host, base, &outcome).await;
    match verdict {
        Verdict::Committed => Ok(true),
        Verdict::Outdated => Ok(false),
        Verdict::Replaced => Err(replaced(base)),
        Verdict::Dropped => Err(dropped(base)),
        // Only which version to go on from.
        Verdict::Unknown(_) if refused => Ok(false),
        Verdict::Unknown(doubt) => {
            let failure = failure.map_or_default(|e| format!(" ({e})"));
            Err(unknown(format!("can't tell whether the version is one of the table's: {doubt}{failure}")))
        }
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
async fn settle<S: Store>(host: &S, base: &TableState, known: bool, check: &mut Check) -> WriteResult<Outcome> {
    let (prefix, id) = (metadata_prefix(&base.location), base.id());
    let base_uri = metadata_uri(&base.location, base.version);
    loop {
        match check.next() {
            Step::List => {
                let (listed, before) = futures_util::future::join(host.list(&prefix), host.get(&base_uri)).await;
                let there = before.is_ok_and(|file| file.is_some_and(|file| id.is(&file) == Some(true)));
                check.listed(listed?.into_iter().filter_map(|o| metadata_version(&o.uri)), known && there);
            }
            Step::Read(version) => {
                check.read(host.get(&metadata_uri(&base.location, version)).await?.as_deref());
            }
            Step::Done(outcome) => return Ok(outcome),
        }
    }
}

/// Deletes the metadata files that writers of dropped tables left above the newest version of
/// `base`'s table, as [`Outcome::above`] says. One that can't be read or deleted now stays: the next
/// commit finds it again.
async fn remove_leftovers<H: Host>(host: &H, base: &TableState, outcome: &Outcome) {
    let Some(newest) = &outcome.newest else { return };
    let read = async |version| host.get(&metadata_uri(&base.location, version)).await;
    for &version in &outcome.above {
        match read(version).await.map(|file| file.and_then(|file| is_table(&newest.table_uuid, &file))) {
            Ok(Some(false)) => {}
            Ok(None) => continue,
            Ok(Some(true)) | Err(_) => return,
        }
        if !matches!(read(newest.version).await, Ok(Some(file)) if newest.is(&file) == Some(true)) {
            return;
        }
        let _ = host.delete(&[metadata_uri(&base.location, version)]).await;
    }
}

/// Deletes `uri` if it still holds the `bytes` this writer put there.
async fn remove_own<H: Host>(host: &H, uri: &str, bytes: &[u8]) -> WriteResult<()> {
    if host.get(uri).await?.is_some_and(|found| found == bytes) {
        host.delete(&[uri.to_string()]).await?;
    }
    Ok(())
}

/// One attempt: writes the snapshot's files and publishes it. `None` if another writer committed
/// this version first (this attempt's files are deleted). With an unknown outcome ([`publish`]),
/// nothing is deleted.
async fn attempt_commit<H: Host, S: BuildHasher>(
    host: &H,
    base: &mut TableState,
    change: &Change<DataFile, Entry>,
    props: &HashMap<String, String, S>,
) -> WriteResult<Option<(TableState, i64)>> {
    let snapshot_id = loop {
        let id = i64::try_from(host.random_u64() >> 1).unwrap_or(1).max(1);
        if !base.metadata.has_snapshot(id) {
            break id;
        }
    };
    let sequence_number = base.metadata.next_sequence_number();
    let mut uploads: Vec<(String, Vec<u8>)> = vec![];
    let result = async {
        let (id, uri) = (base.id(), metadata_uri(&base.location, base.version));
        let prepare = prepare_snapshot(host, base, change, props, snapshot_id, &mut uploads);
        let (there, prepared) = futures_util::future::join(still_there(host, &id, &uri), prepare).await;
        // First: files this attempt couldn't read may have gone with the version. Its uploads are
        // only the attempt's own files.
        if !there {
            return Ok(None);
        }
        let (next, index) = match prepared {
            Ok(prepared) => prepared,
            Err(e) if has_expired(host, base, &e).await => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok::<_, WriteError>(publish(host, base, &next).await?.then_some((next, index)))
    }
    .await;
    let Ok(Some((mut table, index))) = result else {
        if !matches!(result, Err(WriteError::CommitUnknown(_))) {
            let written: Vec<String> = uploads.into_iter().map(|(uri, _)| uri).collect();
            let _ = host.delete(&written).await;
        }
        return result.map(|_| None);
    };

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
    let live: HashSet<&str> = table.files.iter().flatten().map(|e| e.file.path.as_str()).collect();
    table.footers = base.footers.clone();
    table.footers.retain(|path, _| live.contains(path.as_str()));
    let _ = host.put(&hint_uri(&table.location), table.version.to_string().into_bytes()).await;
    Ok(Some((table, snapshot_id)))
}

/// Uploads the files of the new snapshot (recorded in `uploads` first), and makes the metadata of
/// the version that adds it.
async fn prepare_snapshot<H: Host, S: BuildHasher>(
    host: &H,
    base: &mut TableState,
    change: &Change<DataFile, Entry>,
    props: &HashMap<String, String, S>,
    snapshot_id: i64,
    uploads: &mut Vec<(String, Vec<u8>)>,
) -> WriteResult<(TableState, NewIndex)> {
    let sequence_number = base.metadata.next_sequence_number();
    let manifests = write_manifests(host, base, change, snapshot_id, uploads).await?;
    let base_summary = base.summary(host).await?;
    let action = change.index_action(base_summary.as_ref(), base.contract.time_column.is_some());
    let index = new_index(host, base, action, snapshot_id, uploads).await?;
    let list_uri = manifest_list_uri(&base.location, snapshot_id, uuid_v4(host));
    let list = write_manifest_list(&manifests, snapshot_id, base.metadata.current_snapshot_id(), sequence_number)?;
    uploads.push((list_uri.clone(), list));
    let puts = uploads.iter().map(|(uri, bytes)| host.put(uri, bytes.clone()));
    futures_util::future::try_join_all(puts).await?;

    let added = FileTotals::of(change.added().iter().map(|f| (f.record_count, f.file_size)));
    let removed = FileTotals::of(change.removed().iter().map(|e| (e.file.record_count, e.file.file_size)));
    let summary = snapshot_summary(props, base_summary.as_ref(), index.location.as_deref(), added, removed);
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
        metadata = metadata.with_property(&key, &value)?;
    }
    // Loaded first: metadata this Timelake can't load is never committed.
    Ok((TableState::from_metadata(&base.location, base.version + 1, metadata)?, index))
}

/// Writes a manifest of the added files, then carries the base snapshot's manifests over or
/// rewrites them, as [`manifest_plan`] says.
async fn write_manifests<H: Host>(
    host: &H,
    base: &TableState,
    change: &Change<DataFile, Entry>,
    snapshot_id: i64,
    uploads: &mut Vec<(String, Vec<u8>)>,
) -> WriteResult<Vec<ManifestFile>> {
    let metadata = &base.metadata;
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
    let mut new = vec![];
    let added = change.added();
    if !added.is_empty() {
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
    }

    let current = base.manifests(host).await?;
    let removed: HashSet<&str> = change.removed().iter().map(|e| e.file.path.as_str()).collect();
    let ManifestPlan::Rewrite { merge } = manifest_plan(removed.len(), current.len(), new.len()) else {
        new.extend(current);
        return Ok(new);
    };
    let loaded = futures_util::future::try_join_all(current.iter().map(|m| TableState::manifest(host, m))).await?;
    let rewritten = rewrite_manifests(loaded.iter().map(Vec::as_slice), &removed, merge)
        .map_err(|e| WriteError::Conflict(format!("{}: {e}", base.location)))?;
    let entry = |e: &Entry, status: Status, snapshot: i64| ManifestWrite {
        status,
        snapshot_id: Some(snapshot),
        sequence_number: Some(e.sequence_number),
        file_sequence_number: Some(e.file_sequence_number),
        file: Arc::clone(&e.file),
    };
    if !rewritten.kept.is_empty() {
        let kept: Vec<_> = rewritten.kept.iter().map(|e| entry(e, Status::Existing, e.snapshot_id)).collect();
        new.push(write("merged", &kept)?);
    }
    if !rewritten.removed.is_empty() {
        let deleted: Vec<_> = rewritten.removed.iter().map(|e| entry(e, Status::Deleted, snapshot_id)).collect();
        new.push(write("deleted", &deleted)?);
    }
    new.extend(rewritten.carried.iter().map(|&i| current[i].clone()));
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
        IndexAction::Extend(latest) => {
            let mut parts: Vec<RecordBatch> = base.last_values(host).await?.into_iter().collect();
            parts.push(latest.clone());
            merge_latest(&base.schema, &base.contract, &parts)?
        }
        IndexAction::Trim(cutoff) => match (base.last_values(host).await?, &time_column) {
            (Some(index), Some(time)) => Some(lvi::retain_since(&index, time, cutoff)?),
            _ => return Ok(NewIndex { location: base.last_value_index(), written: None }),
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
        let append = |latest: Option<RecordBatch>| TestChange::Append { files: vec![], latest };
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
        let index = TestChange::Index { latest: latest.clone() };
        assert_eq!(index.index_action(Some(&without), true), IndexAction::Set(&latest));
        assert_eq!(index.operation(), Operation::Replace);
    }

    #[test]
    fn only_appends_are_checked_for_their_batch_id() {
        let props = summary(&[(summary::BATCH_ID, "b1")]);
        assert_eq!(TestChange::Append { files: vec![], latest: None }.batch_id(&props), Some("b1"));
        let delete = TestChange::Delete { removed: vec![], lvi_cutoff: None, dropped_before: None };
        assert_eq!(delete.batch_id(&props), None);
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
        assert_eq!(TestChange::Append { files: vec![], latest: None }.property(&recorded(None)), None);
    }

    #[test]
    fn summaries_carry_totals_rollup_sources_and_the_index() {
        let base = summary(&[
            (summary::TOTAL_RECORDS, "10"),
            (summary::TOTAL_DATA_FILES, "2"),
            (summary::TOTAL_FILES_SIZE, "100"),
            (summary::ROLLUP_SOURCE_SNAPSHOT, "7"),
            (summary::LAST_VALUE_INDEX, "old"),
            (summary::BATCH_ID, "b0"),
        ]);
        let props = summary(&[(summary::BATCH_ID, "b1")]);
        let added = FileTotals::of([(3, 30)]);
        let removed = FileTotals::of([(4, 40), (1, 10)]);
        let s = snapshot_summary(&props, Some(&base), Some("new"), added, removed);
        let get = |k: &str| s.get(k).map(String::as_str);
        assert_eq!(get(summary::BATCH_ID), Some("b1"));
        assert_eq!(get(summary::ROLLUP_SOURCE_SNAPSHOT), Some("7"));
        assert_eq!(get(summary::LAST_VALUE_INDEX), Some("new"));
        assert_eq!((get(summary::ADDED_RECORDS), get(summary::DELETED_DATA_FILES)), (Some("3"), Some("2")));
        assert_eq!(get(summary::TOTAL_RECORDS), Some("8"));
        assert_eq!(get(summary::TOTAL_DATA_FILES), Some("1"));
        assert_eq!(get(summary::TOTAL_FILES_SIZE), Some("80"));
        assert_eq!(get(summary::TOTAL_DELETE_FILES), Some("0"));

        // Nothing added or removed: no change counters, and totals saturate rather than wrap.
        let s = snapshot_summary(
            &props,
            None::<&HashMap<String, String>>,
            None,
            FileTotals::default(),
            FileTotals::of([(5, 5)]),
        );
        assert_eq!((s.get(summary::ADDED_RECORDS), s.get(summary::LAST_VALUE_INDEX)), (None, None));
        assert_eq!(s.get(summary::TOTAL_RECORDS).map(String::as_str), Some("0"));

        // A total that the base doesn't say isn't made up.
        let base = summary(&[(summary::TOTAL_DATA_FILES, "2"), (summary::TOTAL_FILES_SIZE, "-1")]);
        let s = snapshot_summary(&props, Some(&base), None, added, removed);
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
        assert_eq!(backoff_millis(usize::MAX, u64::MAX), u64::MAX);
    }
}
