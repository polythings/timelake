//! How a writer finds the live files of the version it has.
//!
//! The table's manifests name them all, so reading them costs more the larger the table is. A writer that found an
//! outdated head knows the files of that version, though, and so does one that lost a race. The snapshots since then
//! say what they changed. If every manifest of that version is still in use, its files are too, and only the manifests
//! added since are read: one for each append. If a commit has merged or rewritten some, the manifests that the
//! snapshots in between added or removed files with are read, each found by the snapshot's manifest list. The counters
//! of the current manifest list have to agree with the result, or all manifests are read.

use std::collections::{HashMap, HashSet, VecDeque};

use lakekit_iceberg::metadata::Snapshot;

use crate::error::{WriteError, WriteResult};
use crate::iceberg::{Entry, ManifestContent, ManifestFile, Status, read_manifest, read_manifest_list};
use crate::store::Store;
use crate::table::TableState;

/// The most manifest lists that are read, of snapshots between an earlier version's and the current one. With more,
/// reading all manifests of the table takes fewer requests: Timelake merges them above
/// [`crate::commit::MERGE_MANIFESTS_AT`].
const MAX_LISTS: usize = 4;

/// The live files of an earlier version of a table.
#[derive(Clone, Debug)]
pub struct EarlierFiles {
    version: u64,
    snapshot_id: Option<i64>,
    files: Vec<Entry>,
}

impl EarlierFiles {
    /// Those of `table`, or of a version before it that it knows them of.
    pub(super) fn of(table: &TableState) -> Option<Self> {
        table.files.clone().map(|files| Self::new(table, files)).or_else(|| table.earlier.clone())
    }

    /// `files`, those of `table`.
    pub(super) fn new(table: &TableState, files: Vec<Entry>) -> Self {
        Self { version: table.version, snapshot_id: table.metadata.current_snapshot_id(), files }
    }
}

/// The files among manifest `entries` that are in the table. The others only record a removal.
pub(crate) fn live<'a>(entries: impl IntoIterator<Item = &'a Entry>) -> impl Iterator<Item = &'a Entry> {
    entries.into_iter().filter(|e| e.status != Status::Deleted)
}

/// How many live files and rows `manifests` have. `None` if a counter makes no sense.
fn counted<'a>(manifests: impl IntoIterator<Item = &'a ManifestFile>) -> Option<(u64, u64)> {
    let number = |v: i64| u64::try_from(v).ok();
    manifests.into_iter().try_fold((0u64, 0u64), |(files, rows), m| {
        let more = number(m.added_files.into())?.checked_add(number(m.existing_files.into())?)?;
        let more_rows = number(m.added_rows)?.checked_add(number(m.existing_rows)?)?;
        Some((files.checked_add(more)?, rows.checked_add(more_rows)?))
    })
}

/// How many files and rows that is.
fn count(files: &[Entry]) -> (u64, u64) {
    let rows = files.iter().fold(0u64, |rows, e| rows.saturating_add(e.file.record_count));
    (u64::try_from(files.len()).unwrap_or(u64::MAX), rows)
}

/// The size of `manifests` in bytes.
fn size<'a>(manifests: impl IntoIterator<Item = &'a ManifestFile>) -> u64 {
    manifests.into_iter().fold(0, |sum, m| sum.saturating_add(u64::try_from(m.length).unwrap_or(u64::MAX)))
}

/// The manifests of a manifest list. One with delete files (row-level deletes another engine wrote) is an error: the
/// shared write path would carry them over as data, or compact deleted rows back in.
async fn read_list<S: Store>(host: &S, location: &str, uri: &str) -> WriteResult<Vec<ManifestFile>> {
    let bytes = host.get(uri).await?.ok_or_else(|| WriteError::NotFound(uri.to_string()))?;
    let manifests = read_manifest_list(&bytes)?;
    if let Some(m) = manifests.iter().find(|m| m.content == ManifestContent::Deletes) {
        return Err(WriteError::invalid(format!(
            "{location}: the table has delete files ({}), which Timelake doesn't apply; compact them away with the engine \
             that wrote them first",
            m.path
        )));
    }
    Ok(manifests)
}

/// The entries of `manifests`, in their order, read at the same time.
async fn read_all<'a, S: Store>(
    host: &S,
    manifests: impl IntoIterator<Item = &'a ManifestFile>,
) -> WriteResult<Vec<Entry>> {
    let read = manifests.into_iter().map(|m| TableState::manifest(host, m));
    Ok(futures_util::future::try_join_all(read).await?.into_iter().flatten().collect())
}

impl TableState {
    /// Finds this version's files from those of `base`, an earlier one, unless it knows them of a later one.
    pub(crate) fn goes_on_from(&mut self, base: &Self) {
        let known = self.earlier.as_ref().map(|earlier| earlier.version);
        if self.files.is_none() && (known.is_none() || known < base.files.as_ref().map(|_| base.version)) {
            self.earlier = EarlierFiles::of(base);
        }
    }

    /// The current snapshot's manifests. A table with delete files is an error.
    pub async fn manifests<S: Store>(&self, host: &S) -> WriteResult<&[ManifestFile]> {
        if let Some(known) = self.manifest_list.get() {
            return Ok(known);
        }
        let list = match self.metadata.manifest_list() {
            Some(uri) => read_list(host, &self.location, &uri).await?,
            None => vec![],
        };
        Ok(self.manifest_list.get_or_init(|| list))
    }

    /// The entries of `manifest`.
    pub async fn manifest<S: Store>(host: &S, manifest: &ManifestFile) -> WriteResult<Vec<Entry>> {
        let bytes = host.get(&manifest.path).await?.ok_or_else(|| WriteError::NotFound(manifest.path.clone()))?;
        Ok(read_manifest(manifest, &bytes)?)
    }

    /// The live files, read from the manifests unless known.
    pub async fn live_files<S: Store>(&mut self, host: &S) -> WriteResult<&[Entry]> {
        self.find_files(host, u64::MAX).await?;
        Ok(self.files.as_deref().unwrap_or_default())
    }

    /// Finds the live files, unless known, with at most `max_bytes` of manifests to read. `false` if it takes more.
    pub(crate) async fn find_files<S: Store>(&mut self, host: &S, max_bytes: u64) -> WriteResult<bool> {
        if self.files.is_none() {
            // What can't be read there may not be needed.
            self.files = self.files_since_earlier(host, max_bytes).await.ok().flatten();
        }
        if self.files.is_none() {
            let manifests = self.manifests(host).await?;
            if size(manifests) > max_bytes {
                return Ok(false);
            }
            let entries = read_all(host, manifests).await?;
            self.files = Some(live(&entries).cloned().collect());
        }
        self.earlier = None;
        Ok(true)
    }

    /// The live files, from those of an earlier version and the changes since. `None` if that isn't known, or if it
    /// takes more than `max_bytes` of manifests.
    async fn files_since_earlier<S: Store>(&self, host: &S, max_bytes: u64) -> WriteResult<Option<Vec<Entry>>> {
        let Some(earlier) = &self.earlier else { return Ok(None) };
        let Some(since) = self.snapshots_since(earlier.snapshot_id) else { return Ok(None) };
        if since.is_empty() {
            return Ok(Some(earlier.files.clone()));
        }
        if max_bytes == 0 {
            return Ok(None);
        }
        let current = self.manifests(host).await?;
        let ids: HashSet<i64> = since.iter().map(|s| s.snapshot_id).collect();
        let (added, carried): (Vec<_>, Vec<_>) = current.iter().partition(|m| ids.contains(&m.added_snapshot_id));
        let files = if counted(carried) == Some(count(&earlier.files)) {
            if size(added.iter().copied()) > max_bytes {
                return Ok(None);
            }
            let entries = read_all(host, added).await?;
            Some(live(&entries).chain(&earlier.files).cloned().collect())
        } else {
            self.replay(host, &since, earlier.files.clone(), max_bytes).await?
        };
        Ok(files.filter(|files| counted(current) == Some(count(files))))
    }

    /// The snapshots after `earlier` up to the current one, oldest first. `None` if the current one isn't built on it,
    /// or if one between them has expired.
    fn snapshots_since(&self, earlier: Option<i64>) -> Option<Vec<Snapshot>> {
        let snapshots = self.metadata.snapshots().into_iter();
        let mut snapshots: HashMap<i64, Snapshot> = snapshots.map(|s| (s.snapshot_id, s)).collect();
        let (mut since, mut id) = (VecDeque::new(), self.metadata.current_snapshot_id());
        while id != earlier {
            let snapshot = snapshots.remove(&id?)?;
            id = snapshot.parent_snapshot_id;
            since.push_front(snapshot);
        }
        Some(since.into())
    }

    /// `files` with what the snapshots `since`, the last of which is the current one, have added and removed.
    async fn replay<S: Store>(
        &self,
        host: &S,
        since: &[Snapshot],
        mut files: Vec<Entry>,
        max_bytes: u64,
    ) -> WriteResult<Option<Vec<Entry>>> {
        let [between @ .., _] = since else { return Ok(Some(files)) };
        if between.len() > MAX_LISTS {
            return Ok(None);
        }
        let read = between.iter().map(async |s| match &s.manifest_list {
            Some(uri) => read_list(host, &self.location, uri).await,
            None => Err(WriteError::NotFound(format!("the manifest list of snapshot {}", s.snapshot_id))),
        });
        let mut lists = futures_util::future::try_join_all(read).await?;
        lists.push(self.manifests(host).await?.to_vec());
        for (snapshot, list) in since.iter().zip(&mut lists) {
            // The others only carry files over.
            list.retain(|m| m.added_snapshot_id == snapshot.snapshot_id && (m.added_files > 0 || m.deleted_files > 0));
        }
        if size(lists.iter().flatten()) > max_bytes {
            return Ok(None);
        }
        let changes = futures_util::future::try_join_all(lists.iter().map(|list| read_all(host, list))).await?;
        for entries in changes {
            let removed: HashSet<&str> =
                entries.iter().filter(|e| e.status == Status::Deleted).map(|e| e.file.path.as_str()).collect();
            let before = files.len();
            files.retain(|e| !removed.contains(e.file.path.as_str()));
            if before - files.len() != removed.len() {
                return Ok(None);
            }
            files.splice(0..0, entries.iter().filter(|e| e.status == Status::Added).cloned());
        }
        Ok(Some(files))
    }
}
