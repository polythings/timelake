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
//!
//! A drop can also keep the files ([`Lake::drop_table_keeping_files`]). Then it ends with the marker, which says so, and
//! nothing deletes them but a drop that deletes files, of the name as it is or of a later table: the next table under
//! the name has other names for all of its own, expiry stops at such a marker, and passes over the lists of files that
//! the old table left to delete.

use std::sync::Arc;

use bytes::Bytes;
use iceberg::spec::TableMetadata;
use timelake_format::commit::{Dropped, MAX_ATTEMPTS, Put, VersionId};
use timelake_format::layout::{head_uri, hint_uri, is_timelakes, metadata_uri, metadata_version};

use super::Lake;
use crate::TableName;
use crate::commit::{PutResult, back_off, dropped, gave_up, put_version, remove_own};
use crate::error::{Error, Result};
use crate::storage::{ETag, ListedObject, VersionedWrite};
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
    /// The marker of a dropped table, of this version, and that table's `table-uuid`, if known.
    Marker(u64, Option<String>),
    /// This version of a table.
    Table(u64),
}

/// What becomes of the files of a table that is dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Files {
    Deleted,
    Kept,
}

/// What a drop found, once there is a marker.
enum Marked {
    /// There is neither a table nor a marker.
    Nothing,
    /// The table was dropped before, or by another process at the same time, with this marker.
    Before(u64),
    /// This process put the marker, of this version.
    Now(u64),
    /// Another process dropped the table and created another one, which stays, also if that is dropped by now without its
    /// files. The version of the first one's marker, if there is one.
    Replaced(Option<u64>),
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
        let marker = file.and_then(|file| Dropped::read(&file));
        Ok(marker.map_or(There::Table(version), |marker| There::Marker(version, marker.table_uuid)))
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

    /// Puts a marker where there is neither a table nor one yet, which says that the files in the directory are of a
    /// table: another engine is about to write some, and creates the table afterwards. An error if there is a table, or
    /// if there are files of another program already.
    pub(crate) async fn reserve(&self, name: &TableName, location: &str) -> Result<()> {
        for attempt in 1..=MAX_ATTEMPTS {
            if attempt > 1 {
                back_off(attempt).await;
            }
            let version = self.first_version(name, location, None).await?;
            // Nothing but a drop with the files deletes what that engine wrote.
            let marker = Dropped::new(None, chrono::Utc::now().timestamp_millis()).keeping_files();
            let marker = Bytes::from(marker.to_json());
            if version > 1 || self.put_marker_or_first(location, version, &marker).await?.is_some() {
                return Ok(());
            }
        }
        Err(gave_up(name))
    }

    /// The version that the next table at `location` starts with: 1, or the one after the marker of the table dropped
    /// before. An error if there is a table, if the one with the `table-uuid` `new` was there and is dropped, or if
    /// another program's files are where the table would be.
    async fn first_version(&self, name: &TableName, location: &str, new: Option<&str>) -> Result<u64> {
        match self.there(location).await? {
            There::Nothing => {
                let files = self.storage().list(location).await?;
                if let Some(file) = files.iter().find(|file| is_foreign(location, &file.uri)) {
                    let what = "another program's files are where the table would be, such as";
                    return Err(Error::invalid(format!("{name}: {what} {}", file.uri)));
                }
                Ok(1)
            }
            // Who created it asks again, after an answer that got lost.
            There::Marker(_, Some(before)) if new == Some(before.as_str()) => Err(dropped(name)),
            There::Marker(version, _) => Ok(version + 1),
            There::Table(version) => {
                // Whoever created it may have stopped before its hint.
                self.raise_hint(location, version).await?;
                Err(Error::AlreadyExists(name.to_string()))
            }
        }
    }

    /// Puts the first version of a new table with `metadata`: version 1, or the one after the marker
    /// of the table dropped before. An error if there is a table.
    pub(super) async fn put_first(&self, name: &TableName, location: &str, metadata: TableMetadata) -> Result<Table> {
        let bytes = Bytes::from(serde_json::to_vec(&metadata)?);
        let (uuid, is_empty) = (metadata.uuid().to_string(), metadata.current_snapshot_id().is_none());
        for attempt in 1..=MAX_ATTEMPTS {
            if attempt > 1 {
                back_off(attempt).await;
            }
            let version = self.first_version(name, location, Some(&uuid)).await?;
            let table = Table::new(self.clone(), name.clone(), location.to_string(), version, metadata.clone())?;
            if let Placed::Newest(e_tag) = self.place(&table, &bytes).await? {
                let table = table.read_from(e_tag);
                return Ok(if is_empty { table.with_files(Arc::default()) } else { table });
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
        // Others may have used the table already, and dropped it without its files: then this one stays with them. In
        // other cases it is below the newest version, where nobody reads it.
        let marker = self.marker_of(location, &table.metadata().uuid().to_string()).await;
        if marker.is_ok_and(|marker| marker.is_none_or(|(_, marker)| !marker.files_kept)) {
            let _ = remove_own(self.storage(), &metadata_uri(location, version), bytes).await;
        }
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
    /// deleted, if that was cut short, or if they were kept ([`drop_table_keeping_files`]). So are the files kept of
    /// tables that had the name before. If there is no table, but files of another program, they stay, and this is
    /// an error. Returns whether there was a table, or files of one, to delete.
    ///
    /// This drops the table that has the name now. After an error, another process may have created a
    /// new one since: calling it again drops that one. If another process has created one before the files of the
    /// old one were deleted, they stay beside it, and this is an error ([`Error::Conflict`]), also if it can't be told
    /// whether they are still there.
    ///
    /// [`drop_table_keeping_files`]: Self::drop_table_keeping_files
    pub async fn drop_table<N>(&self, name: N) -> Result<bool>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        let name = name.try_into()?;
        let location = self.before_drop(&name).await;
        let dropped = match self.mark_dropped(&name, &location, Files::Deleted).await? {
            Marked::Nothing => self.clean(&name, &location, None).await?,
            Marked::Before(marker) => self.clean(&name, &location, Some(marker)).await?,
            Marked::Now(marker) => {
                self.clean(&name, &location, Some(marker)).await?;
                true
            }
            Marked::Replaced(marker) => {
                let files = self.storage().list(&location).await?;
                self.left_beside_the_next(&name, &location, marker, files).await?;
                true
            }
        };
        // The table is gone; a stale index entry only makes index-based readers see "not found".
        let _ = self.write_tables_index().await;
        Ok(dropped)
    }

    /// Drops a table and leaves its files: those with its data, its metadata, and everything else in its directory. They
    /// take up storage, and whoever can read the bucket can read them, until [`drop_table`](Self::drop_table) deletes
    /// them. A table can be created under the name meanwhile. It has nothing to do with them, and only when it is
    /// dropped with its files, they go too.
    ///
    /// An error if there is no table ([`Error::NotFound`]), also if it was dropped before.
    pub async fn drop_table_keeping_files<N>(&self, name: N) -> Result<()>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        let name = name.try_into()?;
        let location = self.before_drop(&name).await;
        let marked = self.mark_dropped(&name, &location, Files::Kept).await?;
        // Programs that go by the hint would read the old table for as long as its files are there. A drop that was cut
        // short here is finished by the next one.
        if let Marked::Now(marker) | Marked::Before(marker) = marked {
            self.raise_hint(&location, marker).await?;
        }
        let _ = self.write_tables_index().await;
        match marked {
            Marked::Nothing => Err(Error::NotFound(name.to_string())),
            Marked::Before(_) => Err(dropped(&name)),
            Marked::Now(_) | Marked::Replaced(_) => Ok(()),
        }
    }

    /// Makes this process forget the table that it is about to drop. Returns the table's location.
    async fn before_drop(&self, name: &TableName) -> String {
        // The hint and the head of a commit just made would be written after the drop. This waits for all background
        // writes of the process, also those of other tables. If the store doesn't answer one, that ends with the
        // client's limits, by default 30 seconds for a request and about 3 minutes with its retries. A test that holds
        // one and drops a table waits for itself.
        crate::flush().await;
        self.forget(name);
        self.table_location(name)
    }

    /// Puts the marker of the table at `location`, which says what becomes of its files. Where a table was dropped and
    /// its files kept, and they are to be deleted now, another marker goes above that one.
    async fn mark_dropped(&self, name: &TableName, location: &str, files: Files) -> Result<Marked> {
        let changed = || Error::Conflict(format!("{name}: the table changed while it was dropped; {AGAIN}"));
        // The `table-uuid` of the table, if known, and whether it was dropped already.
        let mut first: Option<(Option<String>, bool)> = None;
        for attempt in 1..=MAX_ATTEMPTS {
            if attempt > 1 {
                back_off(attempt).await;
            }
            let versions = self.listed_versions(location).await?;
            let last = versions.keys().next_back().copied();
            let (Some(last), Some((newest, _))) = (last, self.newest_of(location, versions).await?) else {
                return Ok(Marked::Nothing);
            };
            let Some(file) = self.storage().read_opt(&metadata_uri(location, newest)).await? else { continue };
            let marker = Dropped::read(&file);
            let keeps = marker.as_ref().is_some_and(|marker| marker.files_kept);
            if marker.is_some() && !(keeps && files == Files::Deleted) {
                return Ok(Marked::Before(newest));
            }
            let table = match &marker {
                Some(marker) => marker.table_uuid.clone(),
                None => VersionId::read(newest, &file).map(|id| id.table_uuid),
            };
            match (first.get_or_insert_with(|| (table.clone(), marker.is_some())), &table) {
                ((first, _), table) if first == table => {}
                ((Some(first), false), Some(_)) => {
                    let marker = self.marker_of(location, first).await?;
                    return Ok(Marked::Replaced(marker.map(|(version, _)| version)));
                }
                _ => return Err(changed()),
            }
            let version = last.checked_add(1).ok_or_else(changed)?;
            let marker = Dropped::new(table, chrono::Utc::now().timestamp_millis());
            let marker = if files == Files::Kept { marker.keeping_files() } else { marker };
            if self.place_marker(name, location, version, marker).await? {
                return Ok(Marked::Now(version));
            }
        }
        Err(gave_up(name))
    }

    /// The marker of the table with `table_uuid`, if it was dropped at `location`, and its version.
    async fn marker_of(&self, location: &str, table_uuid: &str) -> Result<Option<(u64, Dropped)>> {
        for (version, file) in self.listed_versions(location).await? {
            if file.size <= Dropped::MAX_BYTES
                && let Some(file) = self.storage().read_opt(&metadata_uri(location, version)).await?
                && let Some(marker) = Dropped::read(&file)
                && marker.table_uuid.as_deref() == Some(table_uuid)
            {
                return Ok(Some((version, marker)));
            }
        }
        Ok(None)
    }

    /// Puts `marker` as version `version`, and checks that no version of its table is above it. If one is, the number was
    /// free because expiry had deleted that version: the marker is removed, and the drop has to go on from the newest
    /// one.
    async fn place_marker(&self, name: &TableName, location: &str, version: u64, marker: Dropped) -> Result<bool> {
        let unknown = |e: String| {
            Error::CommitUnknown(format!("{name}: can't tell whether the table was dropped ({e}); {AGAIN}"))
        };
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
        match (VersionId::read(newest, &file).map(|id| id.table_uuid), marker.table_uuid) {
            (Some(newest), Some(table)) if newest == table => {
                remove_own(self.storage(), &metadata_uri(location, version), &bytes).await?;
                Ok(false)
            }
            (Some(_), Some(_)) => Ok(true),
            _ => Err(unknown(format!("version {newest} is there too, and one of them can't be read"))),
        }
    }

    /// Deletes what is left of the tables that were dropped at `location`, whose newest marker is `marker`
    /// (`None`: there is no version). Nothing is deleted if there is a newer version, since files of that table can be
    /// among those listed: see [`left_beside_the_next`](Self::left_beside_the_next). Without a marker, it is what
    /// Timelake 0.7.0 left of a table; nothing is deleted, and it is an error, if there are other files, too. Returns
    /// whether there was anything to delete.
    async fn clean(&self, name: &TableName, location: &str, marker: Option<u64>) -> Result<bool> {
        let mut files = self.storage().list(location).await?;
        // Listed after the files (see the module's documentation).
        let versions = self.listed_versions(location).await?;
        if versions.keys().next_back() > marker.as_ref() {
            files.retain(|file| marker.is_some() || is_timelakes(location, &file.uri));
            return self.left_beside_the_next(name, location, marker, files).await;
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
        let anything = !(versions.is_empty() && others.is_empty());
        versions.sort();
        // The oldest first. A process that still has one of the versions open takes it for the newest one if
        // it is there, and the next one isn't. That can be so while a group is deleted, and stays so only if this
        // process is killed then.
        let versions: Vec<String> = versions.into_iter().map(|(_, uri)| uri).collect();
        self.storage().delete_in_order(&versions).await?;
        self.storage().delete_many(others).await?;
        Ok(anything)
    }

    /// Another process has created the next table above `marker` before this one deleted `listed`, the files at
    /// `location`. Deletes nothing. It is an error if some of the files of the dropped table are still there, and also
    /// if that can't be told: only the versions say by their names which of the two tables they are of. Returns whether
    /// there were any.
    async fn left_beside_the_next(
        &self,
        name: &TableName,
        location: &str,
        marker: Option<u64>,
        listed: Vec<ListedObject>,
    ) -> Result<bool> {
        // The next table replaces these two.
        let shared = [hint_uri(location), head_uri(location)];
        let is_newer = |uri: &str| metadata_version(uri).is_some_and(|version| Some(version) > marker);
        let is_marker = |uri: &str| marker.is_some() && metadata_version(uri) == marker;
        let mut left: Vec<String> = listed.into_iter().map(|file| file.uri).collect();
        // If no version of the next table is among them, no other file of it is.
        let of_both = left.iter().any(|uri| is_newer(uri));
        left.retain(|uri| !shared.contains(uri) && !is_newer(uri) && !is_marker(uri));
        let (old, unclear): (Vec<_>, Vec<_>) =
            left.into_iter().partition(|uri| !of_both || metadata_version(uri).is_some());
        // Another drop may have deleted them since.
        let now = self.storage().list(location).await?;
        if old.iter().any(|uri| now.iter().any(|file| file.uri == *uri)) {
            return Err(beside_the_next(name, "its files are still there"));
        }
        if !unclear.is_empty() {
            return Err(beside_the_next(name, "its files may still be there"));
        }
        Ok(!old.is_empty())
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

/// The table `name` was dropped, and another process created the next one before the files were deleted.
fn beside_the_next(name: &TableName, files: &str) -> Error {
    Error::Conflict(format!(
        "{name}: the table was dropped, but {files}, since another process has created a new table of this name already. \
         Dropping that one deletes them, too"
    ))
}

/// Whether the file at `uri` says that the directory `location` is another program's. Names that start with a dot or
/// an underscore don't: those of file managers do, and other programs don't read them as data.
fn is_foreign(location: &str, uri: &str) -> bool {
    let hidden = uri.rsplit('/').next().is_some_and(|name| name.starts_with(['.', '_']));
    !hidden && !is_timelakes(location, uri)
}

#[cfg(test)]
mod tests;
