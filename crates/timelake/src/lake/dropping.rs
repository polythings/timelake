//! Creating and dropping tables (spec 3). A drop is a commit: it puts a marker
//! ([`timelake_format::commit::Dropped`]) under the number after the table's last version. The next
//! table under the name goes on above it, so no number is used twice. Both put with put-if-absent,
//! and then list the metadata files as a commit does, before anything else happens: the number may
//! have been free only because expiry had deleted a version.
//!
//! What a drop deletes is listed before it looks for versions above its marker. A file of the next
//! table is only there once that table's first version is, so if there is none above, no such file is
//! among those listed. The head is the exception, since its name is the same for every table: a drop can
//! delete the one that the next table has just written. Readers do without it until the next commit.
//!
//! A directory with a version of a table or a marker is Timelake's, and a drop deletes every file in it. One without
//! either may be another program's: if it has files with names that Timelake doesn't give, no table is created there,
//! and a drop deletes nothing.

use std::sync::Arc;

use bytes::Bytes;
use iceberg::spec::TableMetadata;
use timelake_format::commit::{Dropped, MAX_ATTEMPTS, Put, VersionId};
use timelake_format::layout::{hint_uri, is_timelakes, metadata_uri, metadata_version};

use super::Lake;
use crate::TableName;
use crate::commit::{PutResult, back_off, gave_up, put_version, remove_own};
use crate::error::{Error, Result};
use crate::storage::{ETag, VersionedWrite};
use crate::table::Table;

/// Attempts to replace a hint that others keep changing; they write newer ones.
const HINT_ATTEMPTS: usize = 5;
/// More bytes than a version hint has.
const MAX_HINT_BYTES: u64 = 64;
/// What to do after a drop that failed. A second one drops whatever table has the name then.
const AGAIN: &str = "if there is a table of this name now, make sure that it is the one to drop and not a new one, \
                     and drop it again";

/// What the newest version under a table's name is.
pub(super) enum There {
    Nothing,
    /// The marker of a dropped table, of this version.
    Marker(u64),
    /// This version of a table.
    Table(u64),
}

/// What became of a version that this process put to be the first of a table, or a marker.
enum Placed {
    /// It is the newest version, or a later one is of the same table.
    Newest(ETag),
    /// Another one is.
    Not,
}

impl Lake {
    /// What the newest version at `location` is. Only a file as small as a marker is read.
    pub(super) async fn there(&self, location: &str) -> Result<There> {
        let Some((version, file)) = self.newest_file(location, |_, size| size <= Dropped::MAX_BYTES).await? else {
            return Ok(There::Nothing);
        };
        let dropped = file.is_some_and(|file| Dropped::read(&file).is_some());
        Ok(if dropped { There::Marker(version) } else { There::Table(version) })
    }

    /// The newest version at `location`, and its metadata file if `read` says so of the version and the size of
    /// the file. If others delete it before it is read, there is a newer one.
    async fn newest_file(
        &self,
        location: &str,
        read: impl Fn(u64, u64) -> bool,
    ) -> Result<Option<(u64, Option<Bytes>)>> {
        for _ in 0..MAX_ATTEMPTS {
            let versions = self.listed_versions(location).await?;
            let Some((version, file)) = self.newest_of(location, versions).await? else { return Ok(None) };
            if !read(version, file.size) {
                return Ok(Some((version, None)));
            }
            if let Some(file) = self.storage().read_opt(&metadata_uri(location, version)).await? {
                return Ok(Some((version, Some(file))));
            }
        }
        Err(Error::Conflict(format!("{location}: the metadata files are deleted before they can be read")))
    }

    /// Puts the first version of a new table with `metadata`: version 1, or the one after the marker
    /// of the table dropped before. An error if there is a table.
    pub(super) async fn put_first(&self, name: &TableName, location: &str, metadata: TableMetadata) -> Result<Table> {
        let bytes = Bytes::from(serde_json::to_vec(&metadata)?);
        for attempt in 1..=MAX_ATTEMPTS {
            if attempt > 1 {
                back_off(attempt).await;
            }
            let version = match self.there(location).await? {
                There::Nothing => {
                    let files = self.storage().list(location).await?;
                    if let Some(file) = files.iter().find(|file| is_foreign(location, &file.uri)) {
                        let what = "another program's files are where the table would be, such as";
                        return Err(Error::invalid(format!("{name}: {what} {}", file.uri)));
                    }
                    1
                }
                There::Marker(version) => version + 1,
                There::Table(version) => {
                    // Whoever created it may have stopped before its hint.
                    self.raise_hint(location, version).await?;
                    return Err(Error::AlreadyExists(name.to_string()));
                }
            };
            let table = Table::new(self.clone(), name.clone(), location.to_string(), version, metadata.clone())?;
            if let Placed::Newest(e_tag) = self.place(&table, &bytes).await? {
                return Ok(table.with_files(Arc::default()).read_from(e_tag));
            }
        }
        Err(gave_up(name))
    }

    /// Puts `bytes`, the metadata file of `table`, the first version of a new table, and checks that it is the
    /// newest version.
    async fn place(&self, table: &Table, bytes: &Bytes) -> Result<Placed> {
        let (location, version) = (table.location(), table.version());
        let unknown = |e: String| Error::CommitUnknown(format!("{} v{version}: {e}", table.name()));
        let landed = self.put_marker_or_first(location, version, bytes).await.map_err(|e| unknown(e.to_string()))?;
        let Some(e_tag) = landed else { return Ok(Placed::Not) };
        let newest = self.newest_file(location, |newest, _| newest != version).await;
        let ours = match newest.map_err(|e| unknown(e.to_string()))? {
            Some((newest, None)) => newest == version,
            // Another writer may have committed to the new table already.
            Some((_, Some(file))) => table.owns(&file) == Some(true),
            None => false,
        };
        if ours {
            return Ok(Placed::Newest(e_tag));
        }
        // Left there, it is below the newest version, where nobody reads it.
        let _ = remove_own(self.storage(), &metadata_uri(location, version), bytes).await;
        Ok(Placed::Not)
    }

    /// Puts `bytes` as version `version` if there is none, and returns its `ETag`; `None` if another one is
    /// there. An error if that can't be told: it may still arrive.
    async fn put_marker_or_first(&self, location: &str, version: u64, bytes: &Bytes) -> Result<Option<ETag>> {
        let uri = metadata_uri(location, version);
        match put_version(self.storage(), &uri, version, bytes).await {
            PutResult { put: Put::Landed, e_tag, .. } => Ok(Some(e_tag)),
            PutResult { put: Put::Unsure(None), failure: Some(e), .. } => Err(e),
            _ => Ok(None),
        }
    }

    /// Deletes a table and all its files. Its name can be used again. One marker file stays there
    /// (`metadata/v<N>.metadata.json`, under the number after the table's last version), and the
    /// version hint, which names it. A table that is dropped already has the rest of its files
    /// deleted, if that was cut short. If there is no table, but files of another program, they stay, and this is
    /// an error.
    ///
    /// This drops the table that has the name now. After an error, another process may have created a
    /// new one since: calling it again drops that one.
    pub async fn drop_table<N>(&self, name: N) -> Result<()>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        let name = name.try_into()?;
        // The hint and the head of a commit just made would be written after the drop. This waits for all background
        // writes of the process, also those of other tables. If the store doesn't answer one, that ends with the
        // client's limits, by default 30 seconds for a request and about 3 minutes with its retries. A test that holds
        // one and drops a table waits for itself.
        crate::flush().await;
        self.forget(&name);
        let location = self.table_location(&name);
        match self.mark_dropped(&name, &location).await? {
            There::Nothing => self.clean(&name, &location, None).await?,
            There::Marker(marker) => self.clean(&name, &location, Some(marker)).await?,
            There::Table(_) => {}
        }
        // The table is gone; a stale index entry only makes index-based readers see "not found".
        let _ = self.write_tables_index().await;
        Ok(())
    }

    /// Puts the marker of the table at `location`, and returns what is there then: its marker, or one put by
    /// another process, nothing, or another table, if the one there first was dropped by another process and
    /// created again. That one stays.
    async fn mark_dropped(&self, name: &TableName, location: &str) -> Result<There> {
        let changed = || Error::Conflict(format!("{name}: the table changed while it was dropped; {AGAIN}"));
        let mut first: Option<Option<String>> = None;
        for attempt in 1..=MAX_ATTEMPTS {
            if attempt > 1 {
                back_off(attempt).await;
            }
            let versions = self.listed_versions(location).await?;
            let last = versions.keys().next_back().copied();
            let (Some(last), Some((newest, _))) = (last, self.newest_of(location, versions).await?) else {
                return Ok(There::Nothing);
            };
            let Some(file) = self.storage().read_opt(&metadata_uri(location, newest)).await? else { continue };
            if Dropped::read(&file).is_some() {
                return Ok(There::Marker(newest));
            }
            let table = VersionId::read(newest, &file).map(|id| id.table_uuid);
            match (first.get_or_insert_with(|| table.clone()), &table) {
                (first, table) if first == table => {}
                (Some(_), Some(_)) => return Ok(There::Table(newest)),
                _ => return Err(changed()),
            }
            let marker = last.checked_add(1).ok_or_else(changed)?;
            if self.place_marker(name, location, marker, table).await? {
                return Ok(There::Marker(marker));
            }
        }
        Err(gave_up(name))
    }

    /// Puts the marker of `table` (its `table-uuid`, if known) as version `version`, and checks that no version
    /// of the table is above it. If one is, the number was free because expiry had deleted that version: the
    /// marker is removed, and the drop has to go on from the newest one.
    async fn place_marker(
        &self,
        name: &TableName,
        location: &str,
        version: u64,
        table: Option<String>,
    ) -> Result<bool> {
        let unknown = |e: String| {
            Error::CommitUnknown(format!("{name}: can't tell whether the table was dropped ({e}); {AGAIN}"))
        };
        let marker = Dropped::new(table.clone(), chrono::Utc::now().timestamp_millis());
        let bytes = Bytes::from(marker.to_json());
        if self.put_marker_or_first(location, version, &bytes).await.map_err(|e| unknown(e.to_string()))?.is_none() {
            return Ok(false);
        }
        let newest = self.newest_file(location, |newest, _| newest != version).await;
        let (newest, file) = match newest.map_err(|e| unknown(e.to_string()))? {
            Some((newest, None)) if newest == version => return Ok(true),
            Some((newest, Some(file))) if newest > version => (newest, file),
            _ => return Err(unknown("its marker isn't listed".into())),
        };
        // The marker of another drop, or another table, can be above only if this one was right.
        if Dropped::read(&file).is_some() {
            return Ok(true);
        }
        match (VersionId::read(newest, &file).map(|id| id.table_uuid), table) {
            (Some(newest), Some(table)) if newest == table => {
                remove_own(self.storage(), &metadata_uri(location, version), &bytes).await?;
                Ok(false)
            }
            (Some(_), Some(_)) => Ok(true),
            _ => Err(unknown(format!("version {newest} is there too, and one of them can't be read"))),
        }
    }

    /// Deletes what is left of the tables that were dropped at `location`, whose newest marker is `marker`
    /// (`None`: there is no version). Nothing is deleted if there is a newer version. Without a marker, it is what
    /// Timelake 0.7.0 left of a table; nothing is deleted, and it is an error, if there are other files, too.
    async fn clean(&self, name: &TableName, location: &str, marker: Option<u64>) -> Result<()> {
        let mut files = self.storage().list(location).await?;
        // Listed after the files (see the module's documentation).
        if self.listed_versions(location).await?.keys().next_back() > marker.as_ref() {
            return Ok(());
        }
        if let Some(marker) = marker {
            self.raise_hint(location, marker).await?;
        } else {
            if let Some(file) = files.iter().find(|file| is_foreign(location, &file.uri)) {
                let what = "there is no such table, but files of another program, which stay, such as";
                return Err(Error::invalid(format!("{name}: {what} {}", file.uri)));
            }
            files.retain(|file| is_timelakes(location, &file.uri));
        }
        let hint = hint_uri(location);
        let (mut versions, mut others) = (vec![], vec![]);
        for uri in files.into_iter().map(|file| file.uri) {
            match metadata_version(&uri) {
                Some(version) if Some(version) == marker => {}
                Some(version) => versions.push((version, uri)),
                None if uri == hint => {}
                None => others.push(uri),
            }
        }
        versions.sort();
        // The oldest first. A process that still has one of the versions open takes it for the newest one if
        // it is there, and the next one isn't. That can be so while a group is deleted, and stays so only if this
        // process is killed then.
        let versions: Vec<String> = versions.into_iter().map(|(_, uri)| uri).collect();
        self.storage().delete_in_order(&versions).await?;
        self.storage().delete_many(others).await?;
        Ok(())
    }

    /// Points the version hint at `version`, unless it names a later one.
    pub(super) async fn raise_hint(&self, location: &str, version: u64) -> Result<()> {
        let uri = hint_uri(location);
        for _ in 0..HINT_ATTEMPTS {
            let stored = self.storage().read_prefix_versioned(&uri, MAX_HINT_BYTES).await?;
            if stored.as_ref().and_then(|(hint, _)| super::parse_hint(hint)) >= Some(version) {
                return Ok(());
            }
            let hint = Bytes::from(version.to_string());
            let written = self.storage().write_versioned(&uri, hint, stored.map(|(_, version)| version)).await?;
            if written == VersionedWrite::Written {
                break;
            }
        }
        Ok(())
    }
}

/// Whether the file at `uri` says that the directory `location` is another program's. Names that start with a dot or
/// an underscore don't: those of file managers do, and other programs don't read them as data.
fn is_foreign(location: &str, uri: &str) -> bool {
    let hidden = uri.rsplit('/').next().is_some_and(|name| name.starts_with(['.', '_']));
    !hidden && !is_timelakes(location, uri)
}

#[cfg(test)]
mod tests;
