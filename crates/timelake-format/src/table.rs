//! A table at one version, as the shared write path sees it: its metadata, schema and contract, and
//! (loaded on demand) its live files and last-value index. Loaded from the head when the head is
//! current, otherwise from the metadata chain. Heads are read and written with
//! [`crate::head::content`], as the engine reads and writes them.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::OnceLock;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;

use crate::batch_ids::{BatchId, IdFiles, Known, Sources};
use crate::columns::{NAME_MAPPING, TableColumns};
use crate::commit::{
    Dropped, ManifestCounts, Newest, VersionId, count_rows, dropped, is_table, newest_version, rows_uncounted,
    same_table, table_uuid_in,
};
use crate::error::{WriteError, WriteResult};
use crate::head::content::{Contents, HeadBuilder, footer_order};
use crate::head::{Header, MAX_HEADER, built_in};
use crate::history::Commit;
use crate::iceberg::{Entry, ManifestFile};
use crate::ingest_state::IngestState;
use crate::layout::{head_uri, hint_uri, metadata_prefix, metadata_uri, metadata_version};
use crate::lvi;
use crate::metadata::{Metadata, Snapshot, TimelakeMetadata};
use crate::store::Store;
use crate::{Contract, summary, times};

mod files;

pub use files::EarlierFiles;
pub(crate) use files::live;

/// A table at one committed version.
#[derive(Clone, Debug)]
pub struct TableState {
    /// The table's root URI.
    pub location: String,
    /// The metadata version (`vN.metadata.json`).
    pub version: u64,
    /// The metadata.
    pub metadata: Metadata,
    /// The current schema as Arrow, with field ids.
    pub schema: SchemaRef,
    /// The Timelake contract.
    pub contract: Contract,
    /// The live files, when known (from the head, or derived by a commit).
    pub files: Option<Vec<Entry>>,
    /// The files of an earlier version, from an outdated head or from before a lost race. With those, fewer manifests
    /// are read for this one's.
    pub earlier: Option<EarlierFiles>,
    /// The current snapshot's manifests, when known.
    pub manifest_list: OnceLock<Vec<ManifestFile>>,
    /// The last-value index, when known (inline in the head, or written by a commit).
    pub last_values: Option<RecordBatch>,
    /// Footers of data files (path → footer bytes), carried from head to head.
    pub footers: BTreeMap<String, Vec<u8>>,
    /// Files of batch ids that this writer has read.
    pub batch_ids: IdFiles,
    /// Whether the version was read from its metadata file or written to it, and not only read from
    /// the head.
    pub confirmed: bool,
    /// Whether other engines refuse this version, since [its times go back](crate::times). [`maintain`](crate::maintain)
    /// then writes one that they read.
    pub others_refuse: bool,
}

impl TableState {
    /// This version, to tell its metadata file from others.
    pub(crate) fn id(&self) -> VersionId {
        let metadata = &self.metadata;
        let uuid = metadata.table_uuid().unwrap_or_default();
        VersionId::new(self.version, uuid, metadata.last_updated_ms(), metadata.current_snapshot_id())
    }

    /// The current version of the table at `location` (its root URI, without a trailing slash).
    pub async fn load<S: Store>(host: &S, location: &str) -> WriteResult<Self> {
        let head = head_uri(location);
        let (head, newest) = futures_util::future::join(host.get(&head), newest_listed(host, location)).await;
        let newest = newest?.ok_or_else(|| WriteError::NotFound(location.to_string()))?;
        let Some(mut head) = head?.and_then(|bytes| decode_head(location, &bytes).ok()) else {
            return Self::load_version(host, location, newest).await;
        };
        if head.version == newest {
            return Ok(head);
        }
        // The head is of a version committed since, or an older one, or of a dropped table.
        let mut table = Self::load_version(host, location, newest).await?;
        if head.version < newest && head.id().table_uuid == table.id().table_uuid {
            table.earlier = head.files.take().map(|files| EarlierFiles::new(&head, files));
        }
        Ok(table)
    }

    /// Version `version` from its metadata file (without the head).
    pub async fn load_version<S: Store>(host: &S, location: &str, version: u64) -> WriteResult<Self> {
        let uri = metadata_uri(location, version);
        let bytes = host.get(&uri).await?.ok_or_else(|| WriteError::NotFound(uri.clone()))?;
        let metadata = Metadata::parse(&bytes).map_err(|e| match e.into() {
            _ if Dropped::read(&bytes).is_some() => dropped(location),
            WriteError::Corrupt(e) => WriteError::Corrupt(format!("{uri}: {e}")),
            e => e,
        })?;
        Self::from_metadata(location, version, metadata)
    }

    /// Version `version` with `metadata`: an error if the shared writer can't write it.
    pub(crate) fn from_metadata(location: &str, version: u64, metadata: Metadata) -> WriteResult<Self> {
        let (metadata, others_refuse) = in_order(metadata)?;
        if metadata.format_version() != 2 {
            return Err(WriteError::invalid("only Iceberg format version 2 tables can be written"));
        }
        let contract = metadata.contract()?;
        let spec = metadata.partition_spec_json()?.0;
        let writable = contract.check_writable().and_then(|()| contract.check_keys());
        let writable = writable.and_then(|()| contract.check_partitioning(spec));
        writable.map_err(|e| WriteError::invalid(format!("{location}: {e}")))?;
        Ok(Self {
            location: location.to_string(),
            version,
            schema: metadata.arrow_schema()?,
            metadata,
            contract,
            files: None,
            earlier: None,
            manifest_list: OnceLock::new(),
            last_values: None,
            footers: BTreeMap::new(),
            batch_ids: IdFiles::default(),
            confirmed: true,
            others_refuse,
        })
    }

    /// This version, with what is known of the rows of `before`: the same snapshot is current in both.
    pub(crate) fn with_rows_of(self, before: &Self) -> Self {
        Self {
            files: before.files.clone(),
            earlier: before.earlier.clone(),
            manifest_list: before.manifest_list.clone(),
            last_values: before.last_values.clone(),
            footers: before.footers.clone(),
            batch_ids: before.batch_ids.clone(),
            ..self
        }
    }

    /// The state that ingestions have in the table ([`crate::ingest_state`]).
    pub fn ingest_state(&self) -> IngestState {
        let history = self.metadata.ancestors();
        IngestState::of(commits(&history), &self.metadata.properties(), &self.contract.rolled_back)
    }

    /// Which of `batches` the table has.
    pub(crate) async fn known_batches<S: Store>(&mut self, host: &S, batches: &[BatchId]) -> WriteResult<Known> {
        let (known, others) = Known::by_number(batches, || self.ingest_state());
        if others.is_empty() {
            return Ok(known);
        }
        let (history, properties) = (self.metadata.ancestors(), self.metadata.properties());
        let sources = Sources::of(commits(&history), &properties, &self.contract.rolled_back);
        Ok(known.and(self.batch_ids.known(host, &sources, &others).await?))
    }

    /// The columns, to find them in data files whatever they were called when a file was written.
    pub fn columns(&self) -> WriteResult<TableColumns> {
        let mapping = self.metadata.properties().remove(NAME_MAPPING);
        Ok(TableColumns::new(&self.schema, &self.metadata.column_history()?, mapping.as_deref()))
    }

    /// The summary of the newest snapshot, `None` before the first one, with a `total-records` that can be relied on: its
    /// own if it says that there are rows, and otherwise that of the manifest list, if that has one.
    pub(crate) async fn summary<S: Store>(&self, host: &S) -> WriteResult<Option<HashMap<String, String>>> {
        let Some(snapshot) = self.metadata.current_snapshot() else { return Ok(None) };
        let mut summary = snapshot.summary;
        if rows_uncounted(&summary) {
            count_rows(&mut summary, self.manifests(host).await?.iter().map(ManifestCounts::from));
        }
        Ok(Some(summary))
    }

    /// The last-value index location recorded in the current snapshot.
    pub fn last_value_index(&self) -> Option<String> {
        self.metadata.summary().get(summary::LAST_VALUE_INDEX).cloned()
    }

    /// The last-value index, read unless known.
    pub async fn last_values<S: Store>(&mut self, host: &S) -> WriteResult<Option<RecordBatch>> {
        if self.last_values.is_none()
            && let Some(uri) = self.last_value_index()
        {
            let bytes = host.get(&uri).await?.ok_or_else(|| WriteError::NotFound(uri.clone()))?;
            self.last_values = Some(lvi::fit(&lvi::decode(Bytes::from(bytes))?, &self.schema)?);
        }
        Ok(self.last_values.clone())
    }

    /// Writes what names this version once it is committed: the version hint, and at the same time the head. Readers
    /// don't rely on them, so a failure is ignored.
    pub(crate) async fn write_pointers<S: Store>(&mut self, host: &S) {
        let (hint, version) = (hint_uri(&self.location), self.version.to_string().into_bytes());
        let _ = futures_util::future::join(host.put(&hint, version), self.write_head(host)).await;
    }

    /// Writes the head of this version unless the stored one is as new. Two writers racing can
    /// leave the older head; readers notice it is behind the listing and skip it. (The engine
    /// replaces a head with a conditional PUT instead, so it never moves back.) One of a dropped
    /// table is replaced whatever its version is. A writer that opened the table without a head of
    /// its version doesn't know the table's files, and reads manifests for them, up to the table's
    /// `head-read-bytes`. If that isn't enough, or fails, a head that it would replace is deleted:
    /// readers then go by the metadata files.
    pub async fn write_head<S: Store>(&mut self, host: &S) -> WriteResult<()> {
        let uri = head_uri(&self.location);
        let Some(codec) = self.contract.head_format.as_deref().and_then(built_in) else {
            // Turned off, or a codec the shared writer doesn't have: leave no stale head behind.
            return Ok(host.delete(&[uri]).await?);
        };
        if self.others_refuse {
            // The head would have the times in order, so nobody would see that the metadata file hasn't.
            return Ok(());
        }
        // Before the look at the stored head, so that another writer has less time to replace it after that.
        let found = self.find_files(host, self.contract.head_read_bytes).await;
        let stored = host.get_range(&uri, 0, MAX_HEADER).await.ok();
        let keep = match stored.as_ref().and_then(|prefix| Header::parse(prefix).map(|h| h.version)) {
            Some(version) => match version.cmp(&self.version) {
                Ordering::Less => false,
                // It can be another table's, which was dropped without a marker (spec 3).
                Ordering::Equal => {
                    let head = host.get(&uri).await?.and_then(|bytes| decode_head(&self.location, &bytes).ok());
                    head.is_some_and(|head| head.id().table_uuid == self.id().table_uuid)
                }
                Ordering::Greater => !self.is_below_a_left_over(host, version).await?,
            },
            None => false,
        };
        if keep {
            return Ok(());
        }
        let Some(files) = &self.files else {
            if stored.is_some() {
                host.delete(&[uri]).await?;
            }
            return found.map(|_| ());
        };
        let budget = self.contract.head_inline_bytes;
        let mut head = HeadBuilder::new(self.version, codec, self.metadata.to_json(), files, budget)?;
        if let Some(index) = &self.last_values {
            head.last_values(index)?;
        }
        // Only the footers this writer has: reading the others would cost a request each.
        for e in footer_order(files) {
            if let Some(footer) = self.footers.get(&e.file.path)
                && !head.footer(&e.file.path, footer)
            {
                break;
            }
        }
        Ok(host.put(&uri, head.finish()?).await?)
    }

    /// Whether the stored head, of `version` above this one, was left by a table that was dropped without a marker, and
    /// is not of a commit after this one.
    ///
    /// Usually that version's metadata file is this table's. If it isn't there, it can have expired: expiry deletes
    /// many versions with one request, in no order that is known, so an older one can still be there. A listing tells,
    /// since no version is newer than this one if the head was left. The file of this version has to be the table's
    /// own, too: if the table was dropped itself, it is gone, or the next one's, and so is the head.
    async fn is_below_a_left_over<S: Store>(&self, host: &S, version: u64) -> WriteResult<bool> {
        if self.has_version(host, version).await? {
            return Ok(false);
        }
        let newest = newest_listed(host, &self.location).await?;
        Ok(newest == Some(self.version) && self.has_version(host, self.version).await?)
    }

    /// Whether the metadata file of `version` is there, and this table's. Its first bytes say it in the files most
    /// writers write, and the whole file in others.
    async fn has_version<S: Store>(&self, host: &S, version: u64) -> WriteResult<bool> {
        const START: u64 = 1024;
        let (uri, table_uuid) = (metadata_uri(&self.location, version), self.id().table_uuid);
        // For a missing file this read is an error, and the other one isn't.
        if let Ok(start) = host.get_range(&uri, 0, START).await
            && let Some(uuid) = table_uuid_in(&start)
        {
            return Ok(uuid.eq_ignore_ascii_case(&table_uuid));
        }
        Ok(host.get(&uri).await?.is_some_and(|file| is_table(&table_uuid, &file) == Some(true)))
    }
}

/// The snapshots `history`, each with its summary.
pub(crate) fn commits(history: &[Snapshot]) -> impl Iterator<Item = (Commit, &HashMap<String, String>)> {
    history
        .iter()
        .map(|s| (Commit { id: s.snapshot_id, parent: s.parent_snapshot_id, sequence: s.sequence_number }, &s.summary))
}

/// The newest version of the table at `location`, by a listing.
async fn newest_listed<S: Store>(host: &S, location: &str) -> WriteResult<Option<u64>> {
    let listed = host.list(&metadata_prefix(location)).await?;
    Ok(match newest_version(&listed.iter().filter_map(|o| metadata_version(&o.uri)).collect()) {
        Newest::None => None,
        Newest::Version(newest) => Some(newest),
        Newest::Unclear { sure, above } => Some(newest_like(host, location, sure, &above).await?),
    })
}

/// The newest of the versions `above` (newest first) that is of the same table as version `sure`, or
/// that one. A marker ([`Dropped`]) is newer than either.
async fn newest_like<S: Store>(host: &S, location: &str, sure: u64, above: &[u64]) -> WriteResult<u64> {
    // Without it, the load is an error.
    let Some(known) = host.get(&metadata_uri(location, sure)).await? else { return Ok(sure) };
    for &version in above {
        // One that can't be read is an error when it is loaded, and not skipped.
        let file = host.get(&metadata_uri(location, version)).await?;
        if file.is_some_and(|file| same_table(&known, &file) != Some(false)) {
            return Ok(version);
        }
    }
    Ok(sure)
}

/// `metadata` with its times in order ([`times`]), which it nearly always has, and whether others refuse it as it was.
fn in_order(metadata: Metadata) -> WriteResult<(Metadata, bool)> {
    if times::is_in_order(metadata.as_json()) {
        return Ok((metadata, false));
    }
    let others_refuse = times::others_refuse(metadata.as_json());
    let mut json = metadata.as_json().clone();
    times::put_in_order(&mut json);
    Ok((Metadata::from_json(json)?, others_refuse))
}

fn decode_head(location: &str, bytes: &[u8]) -> WriteResult<TableState> {
    let head = Contents::decode(bytes, built_in)?;
    let metadata = Metadata::parse(head.metadata_json.as_bytes())?;
    let mut state = TableState::from_metadata(location, head.version, metadata)?;
    state.confirmed = false;
    state.files = Some(head.files);
    if let (Some(_), Some(index)) = (state.last_value_index(), &head.last_values) {
        state.last_values = Some(lvi::fit(index, &state.schema)?);
    }
    state.footers = head.footers.into_iter().collect();
    Ok(state)
}
