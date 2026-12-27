//! Timelake's own Iceberg commit layer (D13, spec 2), built on iceberg-rust's public spec types.
//!
//! iceberg-rust's transactions only fast-append, while compaction and retention need "replace" and
//! "delete" snapshots, and frequent appends need manifest merging so that planning a scan doesn't
//! fetch one manifest per commit. So this module writes manifests, manifest lists,
//! snapshots and table metadata directly, then commits through the object-store catalog with
//! optimistic retries. The protocol's rules (summaries, the last-value index, which manifests are
//! rewritten, retries, judging a conditional PUT) are `timelake_format::commit`'s, shared with the
//! WebAssembly writer; this module does the engine's I/O, caching and concurrency around them.
//!
//! A commit takes three round trips. Every new file (data, manifests, manifest list, last-value
//! index) is encoded locally and uploaded at once, then the new metadata is written with
//! put-if-absent. A third confirms it: a listing of the metadata files, since the name of a version
//! expiry deleted can be taken too ([`verify`]). The version hint and the head are updated in the
//! background.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use bytes::Bytes;
use iceberg::spec::{
    DataFile, ManifestFile, ManifestListWriter, ManifestStatus, ManifestWriter, ManifestWriterBuilder, Operation,
    Snapshot, SnapshotRef, Summary, TableMetadata, UNASSIGNED_SEQUENCE_NUMBER,
};

use futures::future::BoxFuture;

use timelake_format::batch_ids::{BatchId, Known};
pub use timelake_format::commit::CommitInfo;
use timelake_format::commit::{
    BaseSnapshot, FileTotals, IndexAction, MAX_ATTEMPTS, ManifestEntry, ManifestPlan, Patience, VersionId,
    backoff_millis, manifest_plan, others_first, rewrite_manifests, snapshot_summary,
};
use timelake_format::ingest_state::IngestState;
use timelake_format::layout::{manifest_list_uri, manifest_uri, metadata_uri};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};

use crate::TableName;
use crate::cache::MetadataFile;
use crate::error::{Error, Result};
use crate::rollup::Reflects;
use crate::storage::{ETag, Uploads};
use crate::table::{LiveEntry, Table};
use crate::{head, lvi, pointers, summary};

pub(crate) mod batch_ids;
#[cfg(test)]
mod contention;
#[cfg(test)]
mod crash;
mod joint;
mod put;
pub(crate) mod queue;
mod verify;
pub(crate) mod wanted;

pub(crate) use joint::{APPENDS, Append, Appended, append};
pub(crate) use put::{PutResult, put_version};
pub(crate) use verify::{BaseFile, dropped, find, has_expired, look, remove_own};
use verify::{Confirmed, confirm, look_ahead, replaced, unless_deleted};
pub(crate) use wanted::Wanted;

/// What a commit changes, with iceberg-rust's data files and the engine's manifest entries.
pub(crate) type Change = timelake_format::commit::Change<DataFile, LiveEntry>;

impl ManifestEntry for LiveEntry {
    fn path(&self) -> &str {
        self.data_file.file_path()
    }

    fn is_deleted(&self) -> bool {
        self.status == ManifestStatus::Deleted
    }
}

/// Iceberg-rust's name for the operation.
fn operation(change: &Change) -> Operation {
    match change.operation() {
        timelake_format::commit::Operation::Append => Operation::Append,
        timelake_format::commit::Operation::Replace => Operation::Replace,
        timelake_format::commit::Operation::Delete => Operation::Delete,
        timelake_format::commit::Operation::Overwrite => Operation::Overwrite,
    }
}

/// Commits `change` on top of the latest version, rebasing and retrying when another writer
/// commits first. `props` go into the snapshot summary. `data` holds the uploads of the files
/// `change` adds: they are sent with the first attempt's metadata, or dropped if nothing commits.
pub(crate) async fn commit(
    table: &Table,
    change: Change,
    props: HashMap<String, String>,
    data: Uploads,
) -> Result<(Table, CommitInfo)> {
    let result = Box::pin(commit_if_it_holds(table, &change, &props, &data)).await;
    data.abort().await;
    result?.committed()
}

/// Whether a newer version than the one that a change was made for has something that the change doesn't respect.
pub(crate) type IsOutdated<'a> = &'a (dyn Fn(Table) -> BoxFuture<'a, Result<bool>> + Sync);

/// [`commit`] of files that are in the store and were made for the rows of `table`. If it comes to be tried on a version
/// that `is_outdated` rejects, nothing is committed.
pub(crate) async fn commit_unless(
    table: &Table,
    change: &Change,
    props: &HashMap<String, String>,
    is_outdated: IsOutdated<'_>,
) -> Result<Outcome> {
    let (mut attempts, data) = (Attempts::new(table), Uploads::default());
    let bytes = change.added().iter().map(DataFile::file_size_in_bytes).sum();
    let (_turn, base) = queue::take(table, bytes, &data, &mut attempts, queue::Wait::Turn).await?;
    commit_unless_outdated(table, base, attempts, change, props, &data, Some(is_outdated)).await
}

/// How a commit ended.
pub(crate) enum Outcome {
    Committed(Table, CommitInfo),
    /// Not at all: this is the newest version, and the change isn't right on top of it.
    Outdated(Table),
}

impl Outcome {
    /// For a commit that has to be made, whatever is in the table.
    fn committed(self) -> Result<(Table, CommitInfo)> {
        match self {
            Self::Committed(table, info) => Ok((table, info)),
            Self::Outdated(newest) => {
                Err(Error::Conflict(format!("{}: others have changed what this change was made from", newest.name())))
            }
        }
    }
}

/// Commits `latest`, the newest row of every series in `table`, as its last-value index. If another writer commits
/// first, this is tried again only while the rows are the same, as they are after a compaction. `wanted` is the request
/// that goes on when the caller tries with other rows.
pub(crate) async fn commit_index(table: &Table, latest: RecordBatch, wanted: &Wanted) -> Result<Outcome> {
    // It takes no turn: after a wait, the rows would be others, and the index of no use.
    let attempts = Attempts { wanted: wanted.clone(), ..Attempts::new(table) };
    let change = Change::Index { latest };
    commit_with(table, table.clone(), attempts, &change, &HashMap::new(), &Uploads::default()).await
}

/// The current snapshot and those that led to it, newest first: not the ones that a rollback left behind.
pub(crate) fn history(table: &Table) -> impl Iterator<Item = &SnapshotRef> {
    history_of(table, table.metadata().current_snapshot())
}

/// `snapshot`, one of `table`, and those that led to it, newest first.
pub(crate) fn history_of<'a>(
    table: &'a Table,
    snapshot: Option<&'a SnapshotRef>,
) -> impl Iterator<Item = &'a SnapshotRef> {
    std::iter::successors(snapshot, |s| {
        s.parent_snapshot_id().and_then(|parent| table.metadata().snapshot_by_id(parent))
    })
}

/// The operations that led from `before` to `now`, a newer version. `None` if they can't be told, or if the table went
/// back to a snapshot before that one.
pub(crate) fn operations_since(before: &Table, now: &Table) -> Option<Vec<Operation>> {
    let mut since = vec![];
    for snapshot in history(now) {
        if Some(snapshot.snapshot_id()) == before.metadata().current_snapshot_id() {
            return Some(since);
        }
        since.push(snapshot.summary().operation.clone());
    }
    None
}

/// Whether `now` has the rows of `before`, an earlier version.
fn same_rows(before: &Table, now: &Table) -> bool {
    operations_since(before, now).is_some_and(|since| since.iter().all(|o| *o == Operation::Replace))
}

/// Whether `change` with `props`, which was made from `before`, is right on top of `now`, a newer version, too. One that
/// says what its table has afterwards, the newest rows or what a rollup reflects, needs the same rows, as they are after
/// a compaction, and the files that it removes. A refresh needs the record that it began at, too.
async fn holds(change: &Change, props: &HashMap<String, String>, before: &Table, now: &Table) -> Result<bool> {
    let refreshes = props.contains_key(summary::ROLLUP_SOURCE_SNAPSHOT);
    if !refreshes && !matches!(change, Change::Index { .. } | Change::Overwrite { .. }) {
        return Ok(true);
    }
    if !same_rows(before, now) || refreshes && !Reflects::same(before, now) {
        return Ok(false);
    }
    if change.removed().is_empty() {
        return Ok(true);
    }
    let files = now.files().await?;
    let there: HashSet<&str> = files.iter().map(|f| f.data_file.file_path()).collect();
    Ok(change.removed().iter().all(|f| there.contains(f.data_file.file_path())))
}

/// [`commit`], for a `change` that the caller can make again if what others commit first takes away what it was made
/// from. It was made from `table`. The caller aborts the uploads in `data`.
pub(crate) async fn commit_if_it_holds(
    table: &Table,
    change: &Change,
    props: &HashMap<String, String>,
    data: &Uploads,
) -> Result<Outcome> {
    let mut attempts = Attempts::new(table);
    let bytes = change.added().iter().map(DataFile::file_size_in_bytes).sum();
    let (_turn, base) = queue::take(table, bytes, data, &mut attempts, queue::Wait::Turn).await?;
    if base.version() != table.version() && !holds(change, props, table, &base).await? {
        return Ok(Outcome::Outdated(base));
    }
    commit_with(table, base, attempts, change, props, data).await
}

/// Commits `change`, which was made from `table`, on top of `base`, or of a newer version if it holds there.
async fn commit_with(
    table: &Table,
    base: Table,
    attempts: Attempts,
    change: &Change,
    props: &HashMap<String, String>,
    data: &Uploads,
) -> Result<Outcome> {
    commit_unless_outdated(table, base, attempts, change, props, data, None).await
}

/// [`commit_with`], with what rejects a newer version than `table` ([`commit_unless`]).
async fn commit_unless_outdated(
    table: &Table,
    mut base: Table,
    mut attempts: Attempts,
    change: &Change,
    props: &HashMap<String, String>,
    data: &Uploads,
    is_outdated: Option<IsOutdated<'_>>,
) -> Result<Outcome> {
    let mut looked = false;
    loop {
        let known = match before_attempt(&base, change.batch_ids()).await {
            Ok(known) => known,
            // A file that says it went with a version that expired.
            Err(e) => {
                let newest = has_expired(&base, e).await?;
                base = attempts.lost(&base, newest).await?;
                continue;
            }
        };
        if known.any()
            && !std::mem::replace(&mut looked, true)
            && let Some(newest) = newer(&base).await?
        {
            base = newest;
            continue;
        }
        if known.is_duplicate()? {
            let snapshot_id = base.metadata().current_snapshot_id().unwrap_or_default();
            let info = CommitInfo {
                snapshot_id,
                version: base.version(),
                attempts: attempts.before + attempts.made,
                duration: attempts.started.elapsed(),
                duplicate: true,
                index_deleted: false,
            };
            return Ok(Outcome::Committed(base, info));
        }
        if let Some(is_outdated) = is_outdated
            && base.version() != table.version()
            && is_outdated(base.clone()).await?
        {
            return Ok(Outcome::Outdated(base));
        }
        let writer = SnapshotWriter::new(&base, change);
        match writer.commit(props, data).await {
            Ok(Attempt::Committed(table)) => {
                let table = *table;
                attempts.wanted.done(&table).await;
                let info = CommitInfo {
                    snapshot_id: writer.snapshot_id,
                    version: table.version(),
                    attempts: attempts.before + attempts.made,
                    duration: attempts.started.elapsed(),
                    duplicate: false,
                    index_deleted: change
                        .lost_index(base.last_value_index().as_deref(), table.last_value_index().as_deref()),
                };
                return Ok(Outcome::Committed(table, info));
            }
            // Another writer committed first: rebase onto it.
            Ok(Attempt::Lost(newest)) => {
                writer.discard().await;
                base = attempts.lost(&base, newest).await?;
                if !holds(change, props, table, &base).await? {
                    return Ok(Outcome::Outdated(base));
                }
            }
            // The metadata may be in the table: what it references stays.
            Err(e @ Error::CommitUnknown(_)) => return Err(e),
            Err(e) => {
                writer.discard().await;
                return Err(e);
            }
        }
    }
}

/// What has to be known of `base` before each attempt to commit rows on it, alone or with those of others: that this
/// version of Timelake may write to it, as another process can have upgraded or changed it since the last attempt, and which
/// of the `batches` it has.
async fn before_attempt(base: &Table, batches: &[BatchId]) -> Result<Known> {
    rows_writable(base)?;
    batch_ids::known(base, batches).await
}

/// The newest version, if there is a newer one than `base`. What a handle knows can be from long ago: another process may
/// have dropped the table since, or have taken batches out of it with a rollback.
async fn newer(base: &Table) -> Result<Option<Table>> {
    let (newest, _) = verify::find(base).await?;
    if newest.version == base.version() { Ok(None) } else { rebase(base, Some(newest)).await.map(Some) }
}

tokio::task_local! {
    /// The patience of the run of maintenance that this task does. All its commits have it in common, also those of a
    /// refresh to a rollup, and of the rollup's own maintenance after that.
    static PATIENCE: Patience<Instant>;
    /// Whether a commit of that run was given up for it.
    static GAVE_UP: Cell<bool>;
}

/// Does `work`, all steps of a run of maintenance. Once another writer has committed first, its commits go on for
/// `limit` together.
pub(crate) async fn with_patience<T>(limit: Option<Duration>, work: impl Future<Output = T>) -> T {
    if limit.is_none() || PATIENCE.try_with(|_| ()).is_ok() {
        return work.await;
    }
    PATIENCE.scope(Patience::new(limit), GAVE_UP.scope(Cell::new(false), work)).await
}

/// Whether the run of maintenance that this task does, if it is one, stops trying: a commit has been lost.
pub(crate) fn patience_is_over() -> bool {
    let over = PATIENCE.try_with(|patience| patience.is_over(Instant::now(), |then| then.elapsed())).unwrap_or(false);
    if over {
        let _ = GAVE_UP.try_with(|gave_up| gave_up.set(true));
    }
    over
}

/// Whether the run of maintenance that this task does has stopped trying. Its other steps would only do work that is
/// lost again.
pub(crate) fn gave_up_maintaining() -> bool {
    GAVE_UP.try_with(Cell::get).unwrap_or(false)
}

/// The attempts to commit one change, as many as the table's `commit-timeout` allows, or the patience of the run that it
/// is a step of.
struct Attempts {
    started: Instant,
    limit: Duration,
    /// The setting that `limit` is from.
    setting: &'static str,
    made: usize,
    /// Those that a commit with others made, before this one had to go on alone.
    before: usize,
    /// How long the commit waited for its turn.
    queued: Duration,
    /// Its request to a catalog that is always first.
    wanted: Wanted,
}

impl Attempts {
    fn new(table: &Table) -> Self {
        let limit = table.contract().commit_timeout;
        let (limit, setting) = PATIENCE
            .try_with(|patience| patience.of_a_commit(limit))
            .unwrap_or_else(|_| Patience::<Instant>::new(None).of_a_commit(limit));
        Self {
            started: Instant::now(),
            limit,
            setting,
            made: 1,
            before: 0,
            queued: Duration::ZERO,
            wanted: Wanted::default(),
        }
    }

    /// Another writer committed the version after `base` first: the newest version (`newest`, if a check found one, or a
    /// newer one), to try again on after a wait, or an error if the time is up.
    async fn lost(&mut self, base: &Table, newest: Option<VersionId>) -> Result<Table> {
        if patience_is_over() || self.started.elapsed() >= self.limit {
            return Err(self.gave_up(base.name()));
        }
        self.made += 1;
        tokio::join!(back_off(self.made), self.wanted.ask(base));
        rebase(base, newest).await
    }

    /// The error of a commit to the table `name` whose time is up.
    fn gave_up(&self, name: &TableName) -> Error {
        let (why, queued) = (others_first(name, self.started.elapsed(), self.setting), self.queued.as_secs_f64());
        Error::Conflict(if queued < 1.0 {
            why
        } else {
            format!("{why}, {queued:.1} s of it behind other commits of this process")
        })
    }
}

/// The newest version of the table `base` is a version of (`newest`, if a check found one, or a newer
/// one), to try a commit on again. An error if the table was dropped, or if another one is there: its
/// schema and settings may differ.
pub(crate) async fn rebase(base: &Table, newest: Option<VersionId>) -> Result<Table> {
    let (lake, name, asked) = (base.lake(), base.name(), std::time::Instant::now());
    let mut table = match newest {
        Some(newest) => lake.load_from(name, newest.version).await?,
        None => lake.load(name).await?,
    };
    // Nothing newer, though `base` wasn't there: the head can be of a table that was dropped without a marker, and
    // have the number of the newest version. Every load would take it again, so it gets the head of the version that is
    // there. If the next table was created just now and is further already, its own newer head stays.
    if table.id() == base.id()
        && let Ok(there) = lake.load_version(name, base.version()).await
        && !there.same_table(base)
    {
        lake.forget(name);
        let _ = Box::pin(head::write(&there)).await;
        table = there;
    }
    if !table.same_table(base) {
        return Err(replaced(base, Some(&table.id())));
    }
    lake.remember(&table, asked);
    Ok(table)
}

/// Waits before attempt `attempt` (from 2), as [`backoff_millis`] says.
pub(crate) async fn back_off(attempt: usize) {
    tokio::time::sleep(Duration::from_millis(backoff_millis(attempt, random()))).await;
}

/// A number at random. In a test with a seed, the seed decides it.
fn random() -> u64 {
    #[cfg(test)]
    if let Some(number) = crate::testing::random() {
        return number;
    }
    rand::random()
}

pub(crate) fn gave_up(name: &TableName) -> Error {
    Error::Conflict(format!("{name}: gave up after {MAX_ATTEMPTS} attempts"))
}

/// A change built on one version: the next version's metadata, its live files if known, and what
/// the caller needs afterwards.
pub(crate) type Next<T> = (TableMetadata, Option<Arc<Vec<LiveEntry>>>, T);

/// Publishes the change `build` makes of the latest version (no new snapshot: settings, refs,
/// expiry), building it again on the newer version each time another writer publishes first, with
/// the same limits as a commit. Returns the new version and what `build` passed on, or, when
/// `build` has nothing to change, the version it looked at.
pub(crate) async fn publish_retrying<T>(
    table: &Table,
    build: impl for<'a> FnMut(&'a Table) -> BoxFuture<'a, Result<Option<Next<T>>>>,
) -> Result<(Table, Option<T>)> {
    publish_with(table, Attempts::new(table), build).await
}

/// [`publish_retrying`] for a catalog: it asks nobody to wait.
pub(crate) async fn publish_for_clients<T>(
    table: &Table,
    build: impl for<'a> FnMut(&'a Table) -> BoxFuture<'a, Result<Option<Next<T>>>>,
) -> Result<(Table, Option<T>)> {
    publish_with(table, Attempts { wanted: Wanted::never(), ..Attempts::new(table) }, build).await
}

async fn publish_with<T>(
    table: &Table,
    mut attempts: Attempts,
    // A boxed future rather than an async closure, so the caller's future stays `Send`.
    mut build: impl for<'a> FnMut(&'a Table) -> BoxFuture<'a, Result<Option<Next<T>>>>,
) -> Result<(Table, Option<T>)> {
    let mut base = table.clone();
    loop {
        let built = build(&base).await;
        if matches!(built, Ok(None)) {
            return Ok((base, None));
        }
        // First: files `build` couldn't read may have gone with the version.
        let newest = match (look_ahead(&base).await, built) {
            (BaseFile::There(_), Err(e)) => has_expired(&base, e).await?,
            (BaseFile::There(e_tag), Ok(Some((metadata, files, then)))) => {
                match publish(&base, &e_tag, metadata, files).await? {
                    Published::Committed(published) => {
                        attempts.wanted.done(&published).await;
                        return Ok((*published, Some(then)));
                    }
                    Published::Lost(found) => found,
                }
            }
            (BaseFile::Gone, _) | (_, Ok(None)) => None,
        };
        base = attempts.lost(&base, newest).await?;
    }
}

/// Refuses to write to a table of a newer format than this Timelake knows: it could break what
/// the newer format relies on.
pub(crate) fn writable(table: &Table) -> Result<()> {
    table.contract().check_writable().map_err(|e| Error::invalid(format!("{}: {e}", table.name())))
}

/// Refuses to write rows, or to rewrite them, if [`writable`] does, if Timelake can't tell which columns make two rows
/// duplicates, or if the table is partitioned in another way than its settings say. The table's properties can still
/// change: the way out.
pub(crate) fn rows_writable(table: &Table) -> Result<()> {
    writable(table)?;
    let (contract, spec) = (table.contract(), table.metadata().default_partition_spec_id());
    let writable = contract.check_keys().and_then(|()| contract.check_partitioning(spec));
    writable.map_err(|e| Error::invalid(format!("{}: {e}", table.name())))
}

/// How publishing a version went.
enum Published {
    Committed(Box<Table>),
    /// Another writer committed this version first; with the newest version, if that is known.
    Lost(Option<VersionId>),
}

/// Commits new table metadata as version N+1. `files` are the new version's live files, if known
/// without reading its manifests; `base_tag` is the `ETag` of `base`'s metadata file.
///
/// A conditional PUT that failed may have landed all the same ([`put_version`]). One that landed may
/// have taken the name of a deleted version. [`confirm`] judges both.
/// Until then nothing is cached, and the hint and the head stay as they are. If it can't tell, the
/// error is [`Error::CommitUnknown`], and callers must not delete what the metadata references.
async fn publish(
    base: &Table,
    base_tag: &ETag,
    metadata: TableMetadata,
    files: Option<Arc<Vec<LiveEntry>>>,
) -> Result<Published> {
    writable(base)?;
    let version = base.version() + 1;
    let uri = metadata_uri(base.location(), version);
    let bytes = Bytes::from(serde_json::to_vec(&metadata)?);
    // Built first: metadata this Timelake can't load is never committed.
    let mut table =
        Table::new(base.lake().clone(), base.name().clone(), base.location().to_string(), version, metadata)?;
    let asked = std::time::Instant::now();
    let sent = put_version(base.lake().storage(), &uri, version, &bytes).await;
    table = table.read_from(sent.e_tag.clone());
    let newest = match confirm(base, base_tag, &table, &bytes, sent).await {
        Ok(Confirmed::Committed { newest }) => newest,
        Ok(Confirmed::Lost { newest }) => return Ok(Published::Lost(newest)),
        Err(e) => {
            // From `base`, a load could come to the version just put, though it isn't the table's.
            base.lake().forget(base.name());
            return Err(e);
        }
    };
    if let Some(files) = files {
        table = table.with_files(files);
    }
    base.lake().remember(&table, asked);
    // Where newer versions exist, their writers update both, and this one may have expired.
    if newest == version {
        written(&table, pointers::update(&table)).await;
    }
    Ok(Published::Committed(Box::new(table)))
}

/// Waits for `writes` after a commit that made `table`, if its lake leaves nothing to the background
/// ([`crate::storage::BACKGROUND_WRITES_OPTION`]). A store that doesn't answer holds the commit up no longer than
/// another writer may; the writes then go on.
pub(crate) async fn written<const N: usize>(table: &Table, writes: [JoinHandle<()>; N]) {
    if !table.lake().storage().background_writes() {
        let _ = timeout(table.contract().commit_timeout, futures::future::join_all(writes)).await;
    }
}

enum Attempt {
    Committed(Box<Table>),
    /// Another writer committed this version first; with the newest version, if that is known.
    Lost(Option<VersionId>),
}

/// One commit attempt: writes the files of a new snapshot on top of `base` and publishes it.
/// Every file is recorded before it is written, so [`SnapshotWriter::discard`] can remove what
/// an attempt that didn't commit left behind.
struct SnapshotWriter<'a> {
    base: &'a Table,
    change: &'a Change,
    snapshot_id: i64,
    sequence_number: i64,
    written: Mutex<Vec<String>>,
    /// Files of this attempt, encoded and waiting to be sent.
    uploads: Uploads,
}

/// Manifests of the new snapshot.
struct Manifests {
    /// Written by this attempt, listed first.
    new: Vec<ManifestFile>,
    /// Unchanged from the base snapshot.
    carried: Vec<ManifestFile>,
    /// Entries of each manifest written, for the cache.
    entries: Vec<(String, Vec<LiveEntry>)>,
}

/// A new version whose files are uploaded, ready to publish.
struct Prepared {
    metadata: TableMetadata,
    manifest_list: (String, Vec<ManifestFile>),
    /// Entries of each manifest written, for the cache.
    manifests: Vec<(String, Vec<LiveEntry>)>,
    index: LastValueIndex,
}

/// Whether an attempt can send the metadata of its version.
enum Ready {
    /// Its files are uploaded, and the base is still there, with this `ETag`.
    Yes(ETag, Box<Prepared>),
    /// Another writer has committed first; with the newest version, if that is known.
    Lost(Option<VersionId>),
}

/// The last-value index of the new snapshot.
struct LastValueIndex {
    /// Location to record in the summary.
    location: Option<String>,
    /// The index, if this attempt wrote a new one (at `location`).
    written: Option<RecordBatch>,
}

impl<'a> SnapshotWriter<'a> {
    fn new(base: &'a Table, change: &'a Change) -> Self {
        let metadata = base.metadata();
        let snapshot_id = loop {
            let id = rand::random_range(1..i64::MAX);
            if metadata.snapshot_by_id(id).is_none() {
                break id;
            }
        };
        let sequence_number = metadata.next_sequence_number();
        Self { base, change, snapshot_id, sequence_number, written: Mutex::default(), uploads: Uploads::default() }
    }

    async fn commit(&self, props: &HashMap<String, String>, data: &Uploads) -> Result<Attempt> {
        match self.ready(props, data).await? {
            Ready::Yes(e_tag, prepared) => self.publish(&e_tag, *prepared).await,
            Ready::Lost(newest) => Ok(Attempt::Lost(newest)),
        }
    }

    /// Everything before the metadata of the new version is sent.
    async fn ready(&self, props: &HashMap<String, String>, data: &Uploads) -> Result<Ready> {
        let (looked, prepared) = futures::join!(look_ahead(self.base), self.prepare(props, data));
        Ok(match (looked, prepared) {
            // Data files that aren't there are an error for every attempt.
            (_, Err(e)) if data.incomplete() => return Err(e),
            // Files this attempt couldn't read may have gone with the version.
            (BaseFile::Gone, _) => Ready::Lost(None),
            (_, Err(e)) => Ready::Lost(has_expired(self.base, e).await?),
            (BaseFile::There(e_tag), Ok(prepared)) => Ready::Yes(e_tag, Box::new(prepared)),
        })
    }

    /// Sends the metadata of the new version. `e_tag` is that of the base's metadata file.
    async fn publish(&self, e_tag: &ETag, prepared: Prepared) -> Result<Attempt> {
        let Prepared { metadata, manifest_list, manifests, index } = prepared;
        let table = match publish(self.base, e_tag, metadata, self.next_files()).await? {
            Published::Committed(table) => table,
            Published::Lost(newest) => return Ok(Attempt::Lost(newest)),
        };

        // Prime the caches with what this commit wrote, so the next commit and inline maintenance
        // don't read it back from object storage.
        let cache = &self.base.lake().caches().metadata;
        for (path, entries) in manifests {
            cache.insert(path, MetadataFile::Manifest(Arc::new(entries)));
        }
        let (list_uri, list) = manifest_list;
        cache.insert(list_uri, MetadataFile::ManifestList(Arc::new(self.with_sequence_numbers(list))));
        if let (Some(location), Some(batch)) = (index.location, index.written) {
            cache.insert(location, MetadataFile::LastValues(batch));
        }
        Ok(Attempt::Committed(table))
    }

    /// Uploads the files of the new snapshot, and makes the metadata of the version that adds it.
    async fn prepare(&self, props: &HashMap<String, String>, data: &Uploads) -> Result<Prepared> {
        let base_summary = batch_ids::base_summary(self.base).await?;
        // Manifests and the last-value index don't depend on each other: prepare them concurrently.
        let (manifests, index) = futures::join!(self.write_manifests(), self.write_index(base_summary.as_ref()));
        let (manifests, index) = (manifests?, index?);

        let list: Vec<ManifestFile> = manifests.new.into_iter().chain(manifests.carried).collect();
        let list_uri = self.write_manifest_list(&list).await?;
        // One round of uploads: the data files (on the first attempt) and this attempt's files.
        // Both run to their end, so neither is dropped halfway with uploads open.
        let (data_sent, sent) = futures::join!(data.send(), self.uploads.send());
        data_sent.and(sent)?;
        let (added, removed) = (self.change.added(), self.change.removed());
        let added = FileTotals::of(added.iter().map(|f| (f.record_count(), f.file_size_in_bytes())));
        let removed =
            FileTotals::of(removed.iter().map(|e| (e.data_file.record_count(), e.data_file.file_size_in_bytes())));
        let metadata = self.base.metadata();
        let by_field_id_after = self.base.by_field_id_after();
        let current = BaseSnapshot { summary: base_summary.as_ref(), by_field_id_after };
        let summary = snapshot_summary(props, &current, index.location.as_deref(), added, removed);
        let snapshot = Snapshot::builder()
            .with_snapshot_id(self.snapshot_id)
            .with_parent_snapshot_id(metadata.current_snapshot_id())
            .with_sequence_number(self.sequence_number)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_manifest_list(list_uri.clone())
            .with_summary(Summary { operation: operation(self.change), additional_properties: summary.clone() })
            .with_schema_id(metadata.current_schema_id())
            .build();
        let property = self.change.property(self.base.contract()).into_iter().collect();
        let metadata = self.base.next_metadata().set_branch_snapshot(snapshot, "main")?.set_properties(property)?;
        let state = IngestState::in_summary(&summary);
        let metadata = batch_ids::store_ingest_state(self.base, metadata, state, self.sequence_number)?;
        let metadata = metadata.build()?.metadata;
        Ok(Prepared { metadata, manifest_list: (list_uri, list), manifests: manifests.entries, index })
    }

    /// Deletes everything this attempt wrote. Leftovers are unreferenced, so a failed cleanup
    /// only wastes space; it is ignored rather than hiding the attempt's own outcome.
    async fn discard(self) {
        self.uploads.abort().await;
        let written = self.written.into_inner().unwrap_or_else(PoisonError::into_inner);
        let _ = self.base.lake().storage().delete_many(written).await;
    }

    /// Records `uri` as written by this attempt (call before writing it).
    fn track(&self, uri: &str) {
        self.written.lock().unwrap_or_else(PoisonError::into_inner).push(uri.to_string());
    }

    /// The `i`th file this commit adds, as its manifest entry.
    fn added_entry(&self, i: usize, file: &DataFile) -> LiveEntry {
        LiveEntry {
            status: ManifestStatus::Added,
            data_file: Arc::new(file.clone()),
            snapshot_id: self.snapshot_id,
            sequence_number: self.change.data_sequence(i).unwrap_or(self.sequence_number),
            file_sequence_number: self.sequence_number,
        }
    }

    /// The new snapshot's live files, when the base's are known without reading manifests.
    fn next_files(&self) -> Option<Arc<Vec<LiveEntry>>> {
        let base = self.base.known_files()?;
        let removed: HashSet<&str> = self.change.removed().iter().map(|e| e.data_file.file_path()).collect();
        let mut files: Vec<LiveEntry> =
            self.change.added().iter().enumerate().map(|(i, f)| self.added_entry(i, f)).collect();
        files.extend(base.iter().filter(|e| !removed.contains(e.data_file.file_path())).cloned());
        Some(Arc::new(files))
    }

    fn manifest_writer(&self, kind: &str) -> (String, ManifestWriter) {
        let uri = manifest_uri(self.base.location(), uuid::Uuid::new_v4(), kind);
        self.track(&uri);
        let metadata = self.base.metadata();
        let writer = ManifestWriterBuilder::new(
            self.base.lake().storage().deferred_output_file(&uri, &self.uploads),
            Some(self.snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v2_data();
        (uri, writer)
    }

    /// Writes a manifest of the added files, then carries the base snapshot's manifests over or
    /// rewrites them, as [`manifest_plan`] says.
    async fn write_manifests(&self) -> Result<Manifests> {
        let mut out = Manifests { new: vec![], carried: vec![], entries: vec![] };
        let added = self.change.added();
        if !added.is_empty() {
            let (uri, mut w) = self.manifest_writer("added");
            let mut entries = Vec::with_capacity(added.len());
            for (i, f) in added.iter().enumerate() {
                w.add_file(f.clone(), self.change.data_sequence(i).unwrap_or(UNASSIGNED_SEQUENCE_NUMBER))?;
                entries.push(self.added_entry(i, f));
            }
            out.new.push(w.write_manifest_file().await?);
            out.entries.push((uri, entries));
        }

        let current = self.base.manifests().await?;
        let contract = self.base.contract();
        let partitioned = current.iter().try_for_each(|m| contract.check_manifest_partitioning(m.partition_spec_id));
        partitioned.map_err(|e| Error::invalid(format!("{}: {e}", self.base.name())))?;
        let removed: HashSet<&str> = self.change.removed().iter().map(ManifestEntry::path).collect();
        let ManifestPlan::Rewrite { merge } = manifest_plan(removed.len(), current.len(), out.new.len()) else {
            out.carried = current.to_vec();
            return Ok(out);
        };
        let lake = self.base.lake();
        let loaded = futures::future::try_join_all(current.iter().map(|m| lake.manifest(m))).await?;
        let rewritten = rewrite_manifests(loaded.iter().map(|m| m.as_slice()), &removed, merge)
            .map_err(|e| Error::Conflict(format!("{}: {e}", self.base.name())))?;
        out.carried = rewritten.carried.iter().map(|&i| current[i].clone()).collect();
        if !rewritten.kept.is_empty() {
            let kept: Vec<LiveEntry> =
                rewritten.kept.iter().map(|e| LiveEntry { status: ManifestStatus::Existing, ..(*e).clone() }).collect();
            let (uri, mut w) = self.manifest_writer("merged");
            for e in &kept {
                let file = e.data_file.as_ref().clone();
                w.add_existing_file(file, e.snapshot_id, e.sequence_number, Some(e.file_sequence_number))?;
            }
            out.new.push(w.write_manifest_file().await?);
            out.entries.push((uri, kept));
        }
        if !rewritten.removed.is_empty() {
            let deleted: Vec<LiveEntry> = rewritten
                .removed
                .iter()
                .map(|e| LiveEntry { status: ManifestStatus::Deleted, snapshot_id: self.snapshot_id, ..(*e).clone() })
                .collect();
            let (uri, mut w) = self.manifest_writer("deleted");
            for e in &deleted {
                w.add_delete_file(e.data_file.as_ref().clone(), e.sequence_number, Some(e.file_sequence_number))?;
            }
            out.new.push(w.write_manifest_file().await?);
            out.entries.push((uri, deleted));
        }
        Ok(out)
    }

    /// The last-value index for the new snapshot, as [`Change::index_action`] says.
    async fn write_index(&self, base_summary: Option<&HashMap<String, String>>) -> Result<LastValueIndex> {
        let base = self.base;
        let time_column = &base.contract().time_column;
        let unchanged = || LastValueIndex { location: base.last_value_index(), written: None };
        let new = match self.change.index_action(base_summary, time_column.is_some()) {
            IndexAction::Keep => return Ok(unchanged()),
            IndexAction::Drop => None,
            // Without the one before, the new one would lack the series that aren't in this append.
            IndexAction::Extend(latest) => unless_deleted(base, lvi::merged(base, latest).await).await?.flatten(),
            IndexAction::Trim(cutoff) => match (base.last_value_index(), time_column) {
                (Some(location), Some(time)) => unless_deleted(base, lvi::read(base, &location).await)
                    .await?
                    .map(|index| timelake_format::lvi::retain_since(&index, time, cutoff))
                    .transpose()?,
                _ => return Ok(unchanged()),
            },
            IndexAction::Set(latest) => Some(latest.clone()),
        };
        let Some(index) = new else { return Ok(LastValueIndex { location: None, written: None }) };
        let location = lvi::new_uri(base, self.snapshot_id);
        self.track(&location);
        let bytes = Bytes::from(timelake_format::lvi::encode(&index)?);
        self.uploads.put(base.lake().storage(), &location, bytes)?;
        Ok(LastValueIndex { location: Some(location), written: Some(index) })
    }

    async fn write_manifest_list(&self, manifests: &[ManifestFile]) -> Result<String> {
        let base = self.base;
        let uri = manifest_list_uri(base.location(), self.snapshot_id, uuid::Uuid::new_v4());
        self.track(&uri);
        let output = base.lake().storage().deferred_output_file(&uri, &self.uploads).writer().await?;
        let parent = base.metadata().current_snapshot_id();
        let mut w = ManifestListWriter::v2(output, self.snapshot_id, parent, self.sequence_number);
        w.add_manifests(manifests.iter().cloned())?;
        w.close().await?;
        Ok(uri)
    }

    /// The manifest list as readers will see it: sequence numbers this commit assigned filled in.
    fn with_sequence_numbers(&self, mut list: Vec<ManifestFile>) -> Vec<ManifestFile> {
        for mf in &mut list {
            if mf.sequence_number == UNASSIGNED_SEQUENCE_NUMBER {
                mf.sequence_number = self.sequence_number;
            }
            if mf.min_sequence_number == UNASSIGNED_SEQUENCE_NUMBER {
                mf.min_sequence_number = self.sequence_number;
            }
        }
        list
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use timelake_format::layout::{hint_uri, metadata_uri, metadata_version};

    use super::*;
    use crate::storage::Storage;
    use crate::testing::{Op, T0, batch, faulty_lake, no_maintenance, opts, reopen, reopen_hint_lookup, schema};
    use crate::{AppendOptions, Error, Lake};

    /// Manifests and the last-value index are written concurrently; if one fails, the files the
    /// other wrote are removed too.
    #[tokio::test]
    async fn failed_index_write_leaves_no_files() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        let before = store.paths().await;

        store.fail(Op::Put, "/lvi-");
        t.append(&[batch(&[(T0 + 1, 1, 2.0)])], no_maintenance()).await.unwrap_err();
        assert_eq!(store.paths().await, before);
    }

    #[tokio::test]
    async fn failed_manifest_write_leaves_no_files() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        let before = store.paths().await;

        store.fail(Op::Put, "-m.avro");
        t.append(&[batch(&[(T0 + 1, 1, 2.0)])], no_maintenance()).await.unwrap_err();
        assert_eq!(store.paths().await, before);
    }

    /// A table of a newer patch format is read and written; of a newer minor (before 1.0), neither.
    #[tokio::test]
    async fn checks_the_table_format() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.new", &schema(), opts()).await.unwrap();
        assert_eq!(t.contract().format_version, timelake_format::FORMAT_VERSION);

        let newer = |patch, minor| {
            let v = timelake_format::FORMAT_VERSION;
            timelake_format::FormatVersion::new(v.major, v.minor + minor, v.patch + patch).to_string()
        };
        let set_format = |t, v| async move {
            crate::testing::write_properties(&t, &[(crate::property::FORMAT_VERSION.into(), v)], &[]).await
        };
        let t = lake.create_table("iot.patch", &schema(), opts()).await.unwrap();
        let t = set_format(t, newer(1, 0)).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();

        // This Timelake doesn't commit a version it can't read.
        let err = set_format(t.clone(), newer(0, 1)).await.map(|_| ()).unwrap_err();
        assert!(matches!(err, Error::Invalid(ref m) if m.contains("upgrade Timelake")), "{err}");
        assert_eq!(lake.table("iot.patch").await.unwrap().version(), t.version());
        // A newer one does.
        let props = [(crate::property::FORMAT_VERSION.to_string(), newer(0, 1))].into();
        let previous = Some(metadata_uri(t.location(), t.version()));
        let metadata = iceberg::spec::TableMetadataBuilder::new_from_metadata(t.metadata().clone(), previous)
            .set_properties(props)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let uri = metadata_uri(t.location(), t.version() + 1);
        lake.storage().write(&uri, serde_json::to_vec(&metadata).unwrap().into()).await.unwrap();
        let err = lake.table("iot.patch").await.map(|_| ()).unwrap_err();
        assert!(matches!(err, Error::Invalid(ref m) if m.contains("newer than this Timelake reads")), "{err}");
    }

    /// The version hint is only a shortcut for readers: failing to update it doesn't fail the commit.
    #[tokio::test]
    async fn commit_survives_failed_hint_update() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        store.fail(Op::Put, "version-hint");
        let (t, r) = t.append(&[batch(&[(T0, 1, 1.0), (T0, 2, 2.0)])], no_maintenance()).await.unwrap();
        assert_eq!((t.version(), r.rows), (2, 2));
        store.heal();
        let reloaded = lake.table("iot.r").await.unwrap();
        assert_eq!(reloaded.version(), 2);
        assert_eq!(reloaded.files().await.unwrap().len(), 1);
    }

    /// Creates a table, appends to it, and changes a setting, each with the hint held up. Returns what was written when
    /// each call came back, and whether that was before the hint was let go.
    async fn returns(background: bool) -> Vec<(bool, String, Option<u64>)> {
        let (_, store) = faulty_lake();
        let mut storage = Storage::from_store(store.clone(), "memory://test");
        if !background {
            storage = storage.without_background_writes();
        }
        let lake = Lake::with_storage(storage, "memory://test/wh");
        let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let mut seen = Vec::new();
        for change in 0..2 {
            crate::flush().await;
            let mut held = store.hold(Op::Put, "version-hint");
            let t = table.clone();
            let mut call = tokio::spawn(async move {
                if change == 0 {
                    return t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap().0;
                }
                t.set_properties(&[("read_dedup", Some("false"))]).await.unwrap()
            });
            held.arrived().await;
            let early = tokio::time::timeout(Duration::from_millis(200), &mut call).await;
            let before = early.is_ok();
            held.release();
            table = match early {
                Ok(done) => done.unwrap(),
                Err(_) => call.await.unwrap(),
            };
            let hint = lake.storage().read(&hint_uri(table.location())).await.unwrap();
            let head = crate::head::stored_version(&table).await.unwrap();
            if background {
                seen.push((before, String::new(), None));
            } else {
                seen.push((before, String::from_utf8(hint.to_vec()).unwrap(), head));
            }
        }
        seen
    }

    /// With `timelake_background_writes=off`, every kind of commit returns after its hint and head are written.
    #[tokio::test]
    async fn a_commit_can_wait_for_its_hint_and_head() {
        assert_eq!(returns(true).await, [(true, String::new(), None), (true, String::new(), None)]);
        assert_eq!(returns(false).await, [(false, "2".to_string(), Some(2)), (false, "3".to_string(), Some(3))]);
    }

    /// The commit is done whatever becomes of the two. A flush says which object is behind, until it is written again.
    #[tokio::test]
    async fn a_flush_reports_what_could_not_be_written() {
        let (_, store) = faulty_lake();
        let storage = Storage::from_store(store.clone(), "memory://test").without_background_writes();
        let lake = Lake::with_storage(storage, "memory://test/flushed");
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let behind = async || {
            let uris = crate::flush().await.failed.into_keys();
            uris.filter(|uri| uri.starts_with(t.location())).collect::<Vec<_>>()
        };
        assert_eq!(behind().await, [""; 0]);
        store.fail(Op::Put, "version-hint");
        let (t2, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        assert_eq!((t2.version(), behind().await), (2, vec![hint_uri(t.location())]));
        assert_eq!(t2.unwritten().into_keys().collect::<Vec<_>>(), [hint_uri(t.location())]);
        store.heal();
        t2.append(&[batch(&[(T0, 2, 1.0)])], no_maintenance()).await.unwrap();
        assert_eq!(behind().await, [""; 0]);
    }

    /// A store that doesn't answer holds a commit up for `commit-timeout` at most, and the write goes on.
    #[tokio::test(start_paused = true)]
    async fn a_commit_does_not_wait_forever_for_its_hint() {
        let (_, store) = faulty_lake();
        let storage = Storage::from_store(store.clone(), "memory://test").without_background_writes();
        // Writes are known by their URI in the whole process, and other tests have tables in `wh`.
        let lake = Lake::with_storage(storage, "memory://test/unanswered");
        let mut o = opts();
        o.properties.insert(crate::property::COMMIT_TIMEOUT.into(), "20s".into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let mut held = store.hold(Op::Put, "version-hint");
        let started = Instant::now();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        assert_eq!((t.version(), started.elapsed().as_secs()), (2, 20));
        assert_eq!(t.unwritten(), [(hint_uri(t.location()), "not finished yet".to_string())].into());
        held.arrived().await;
        held.release();
        crate::flush().await;
        assert_eq!(lake.storage().read(&hint_uri(t.location())).await.unwrap().as_ref(), b"2");
        assert!(t.unwritten().is_empty());
    }

    /// A writer reads the hint only if it isn't as it wrote it.
    #[tokio::test]
    async fn a_writer_does_not_read_its_own_hint() {
        let (lake, store) = faulty_lake();
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let reads = async |table: &crate::Table| {
            let mut read = store.hold(Op::Get, "version-hint");
            let (t, _) = table.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
            let flushed = tokio::spawn(crate::flush());
            let was_read = tokio::time::timeout(Duration::from_millis(100), read.arrived()).await.is_ok();
            read.release();
            flushed.await.unwrap();
            let hint = lake.storage().read(&hint_uri(t.location())).await.unwrap();
            assert_eq!(hint, t.version().to_string());
            (t, was_read)
        };
        for _ in 0..2 {
            let was_read;
            (t, was_read) = reads(&t).await;
            assert!(!was_read);
        }
        // Another process writes it, or deletes it.
        let other = reopen(&store).table("iot.r").await.unwrap();
        other.append(&[batch(&[(T0, 2, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let was_read;
        (t, was_read) = reads(&t).await;
        assert!(was_read);
        lake.storage().delete(&hint_uri(t.location())).await.unwrap();
        assert!(reads(&t).await.1);
    }

    /// Two lake objects commit in turn, so neither finds the hint as it wrote it.
    #[tokio::test]
    async fn writers_in_turn_raise_the_hint() {
        let (lake, store) = faulty_lake();
        lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let lakes = [lake, reopen(&store)];
        for version in 2..10 {
            let writer = &lakes[usize::from(version % 2 == 1)];
            let t = writer.table("iot.r").await.unwrap().refresh().await.unwrap();
            let t = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap().0;
            crate::flush().await;
            assert_eq!(t.version(), version);
            let hint = lakes[0].storage().read(&hint_uri(t.location())).await.unwrap();
            assert_eq!(hint, version.to_string().as_bytes());
        }
    }

    /// The commit doesn't wait for the version hint; it is written in the background.
    #[tokio::test]
    async fn hint_is_updated_in_the_background() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let hint = lake.storage().read(&hint_uri(t.location())).await.unwrap();
        assert_eq!(hint.as_ref(), b"2");
        assert!(store.paths().await.iter().any(|p| p.ends_with("v2.metadata.json")));
    }

    /// The hint of a commit arrives after that of a newer one, which another process made in the meantime.
    #[tokio::test]
    async fn a_late_hint_leaves_a_newer_one() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let mut slow = store.hold(Op::Put, "version-hint");
        t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        slow.arrived().await;
        let other = reopen(&store).table("iot.r").await.unwrap();
        let (newest, _) = other.append(&[batch(&[(T0, 2, 2.0)])], no_maintenance()).await.unwrap();
        let hint = async || String::from_utf8(lake.storage().read(&hint_uri(t.location())).await.unwrap().to_vec());
        while hint().await.unwrap() != newest.version().to_string() {
            tokio::task::yield_now().await;
        }
        slow.release();
        crate::flush().await;
        let lookup = [reopen(&store), reopen_hint_lookup(&store)];
        let seen =
            [lookup[0].table("iot.r").await.unwrap().version(), lookup[1].table("iot.r").await.unwrap().version()];
        assert_eq!((hint().await.unwrap(), seen), ("3".to_string(), [3, 3]));
    }

    /// A rollback goes back in the data, but is a new version. A table after a dropped one goes on from its version, or
    /// begins again: the hint names the newest version in each case.
    #[tokio::test]
    async fn the_hint_follows_a_rollback_and_the_next_table() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        let first = t.metadata().current_snapshot_id().unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 2, 2.0)])], no_maintenance()).await.unwrap();
        let hint_is = async |version: u64| {
            crate::flush().await;
            let hint = lake.storage().read(&hint_uri(t.location())).await.unwrap();
            assert_eq!(hint.as_ref(), version.to_string().as_bytes());
            assert_eq!(reopen_hint_lookup(&store).table("iot.r").await.unwrap().version(), version);
        };
        let back = t.rollback(first).await.unwrap();
        assert!(back.version() > t.version());
        hint_is(back.version()).await;
        assert!(lake.drop_table("iot.r").await.unwrap());
        // By a process that knows nothing of the old one.
        let next = reopen(&store).create_table("iot.r", &schema(), opts()).await.unwrap();
        hint_is(next.version()).await;
    }

    /// A hint that a dropped table left, above every version of this one, isn't taken for a newer one.
    #[tokio::test]
    async fn a_hint_that_was_left_over_is_replaced() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        lake.storage().write(&hint_uri(t.location()), "9".into()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(lake.storage().read(&hint_uri(t.location())).await.unwrap().as_ref(), b"2");
        // Nor one that nobody can read.
        lake.storage().write(&hint_uri(t.location()), "?".into()).await.unwrap();
        t.append(&[batch(&[(T0, 2, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(lake.storage().read(&hint_uri(t.location())).await.unwrap().as_ref(), b"3");
        drop(store);
    }

    /// The same on a store without `ETag`s, where the hint can't be written with a condition.
    #[tokio::test]
    async fn the_hint_is_written_without_e_tags() {
        let (lake, store) = faulty_lake();
        store.forget_e_tags();
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for n in 0..3 {
            t = t.append(&[batch(&[(T0 + n, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        assert_eq!(lake.storage().read(&hint_uri(t.location())).await.unwrap().as_ref(), b"4");
    }

    /// A writer that keeps losing the commit race gives up with a conflict and leaves nothing behind.
    #[tokio::test(start_paused = true)]
    async fn a_commit_that_gives_up_leaves_nothing() {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(crate::property::COMMIT_TIMEOUT.into(), "20s".into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        crate::flush().await;
        let but_versions = async || {
            let paths = store.paths().await;
            paths.into_iter().filter(|path| metadata_version(path).is_none()).collect::<Vec<_>>()
        };
        let before = but_versions().await;

        store.fail(Op::LoseCreate, ".metadata.json");
        let started = tokio::time::Instant::now();
        let err = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap_err();
        assert!(matches!(&err, Error::Conflict(m) if m.contains("kept committing first for 20.")), "{err}");
        assert_eq!(started.elapsed().as_secs(), 20, "far more than ten attempts");
        assert_eq!(but_versions().await, before);
    }

    /// Losing the race more than ten times isn't an error: the append goes in once the others leave a gap, once, and
    /// what its lost attempts wrote is gone.
    #[tokio::test(start_paused = true)]
    async fn an_append_goes_in_after_many_lost_races() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        store.fail(Op::LoseCreate, ".metadata.json");
        let rows = [batch(&[(T0, 1, 1.0)])];
        let others = async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            store.heal();
        };
        let (appended, ()) = tokio::join!(t.append(&rows, no_maintenance()), others);
        let (t, result) = appended.unwrap();
        let lost = u64::try_from(result.commit.attempts).unwrap() - 1;
        assert!(lost > 10, "{lost}");
        assert_eq!(t.version(), 1 + lost + 1, "one version for each race");

        crate::flush().await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(t.metadata().snapshots().count(), 1);
        assert_eq!(t.files().await.unwrap().len(), 1);
        let paths = store.paths().await;
        let left = |part| paths.iter().filter(|path| path.contains(part)).count();
        assert_eq!((left("/data/"), left("snap-")), (1, 1), "{paths:?}");
    }

    /// A commit whose metadata PUT landed but reported a failure (a retry's 412, or a timeout)
    /// is the commit: the batch is in the table once, and nothing it references is deleted.
    #[tokio::test]
    async fn a_metadata_put_that_landed_is_the_commit() {
        for fault in [Op::SendTwice, Op::LandThenFail] {
            let (lake, store) = faulty_lake();
            let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            store.fail(fault, "v2.metadata.json");
            let o = AppendOptions { batch_id: Some("b1".into()), ..no_maintenance() };
            let (t, r) = t.append(&[batch(&[(T0, 1, 1.0), (T0, 2, 2.0)])], o.clone()).await.unwrap();
            assert_eq!((t.version(), r.commit.attempts, r.commit.duplicate), (2, 1, false), "{fault:?}");
            store.heal();
            crate::flush().await;
            let (t, r) =
                reopen(&store).table("iot.r").await.unwrap().append(&[batch(&[(T0, 1, 1.0)])], o).await.unwrap();
            assert!(r.commit.duplicate, "{fault:?}");
            let files = t.files().await.unwrap();
            assert_eq!(files.iter().map(|f| f.data_file.record_count()).sum::<u64>(), 2, "{fault:?}");
            let paths = store.paths().await;
            for f in files.iter() {
                assert!(paths.iter().any(|p| f.data_file.file_path().ends_with(p.as_str())), "{fault:?}");
            }
        }
    }

    /// When it can't be told whether the metadata PUT landed, the commit fails without deleting
    /// anything it wrote: the PUT may still land, and then the version needs its files.
    #[tokio::test]
    async fn an_unknown_commit_outcome_deletes_nothing() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let before = store.paths().await;
        store.fail(Op::Put, "v2.metadata.json");
        let err = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap_err();
        assert!(matches!(err, Error::CommitUnknown(_)), "{err}");
        let after = store.paths().await;
        let new: Vec<_> = after.iter().filter(|p| !before.contains(p)).collect();
        assert!(
            new.iter().any(|p| p.contains("/data/")) && new.iter().any(|p| p.contains("/metadata/snap-")),
            "{new:?}"
        );
    }

    /// Round trips an append waits for, one after another, on a store where each request takes
    /// 100 ms of (paused, simulated) time.
    async fn append_round_trips(maintain: bool) -> u128 {
        const RTT: Duration = Duration::from_millis(100);
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let o = AppendOptions { maintain: Some(maintain), ..Default::default() };
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], o.clone()).await.unwrap();
        store.set_latency(RTT);
        let started = tokio::time::Instant::now();
        t.append(&[batch(&[(T0 + 1, 1, 2.0), (T0 + 1, 2, 3.0)])], o).await.unwrap();
        started.elapsed().as_millis() / RTT.as_millis()
    }

    /// The uploads, the metadata PUT, and the listing that confirms it.
    #[tokio::test(start_paused = true)]
    async fn append_takes_three_round_trips() {
        assert_eq!(append_round_trips(false).await, 3);
        assert_eq!(append_round_trips(true).await, 3);
    }

    /// Snapshot summaries carry Iceberg's running totals.
    #[tokio::test]
    async fn summary_totals() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0), (T0, 2, 2.0)])], no_maintenance()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0 + 1, 1, 3.0)])], no_maintenance()).await.unwrap();
        assert_eq!(t.summary_value(crate::summary::TOTAL_RECORDS), Some("3"));
        assert_eq!(t.summary_value(crate::summary::TOTAL_DATA_FILES), Some("2"));
        assert_eq!(t.summary_value(crate::summary::ADDED_RECORDS), Some("1"));
        assert_eq!(t.summary_value(crate::summary::DELETED_RECORDS), None);
    }
}
