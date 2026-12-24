//! A table at one version, as the shared write path sees it: its metadata, schema and contract, and
//! (loaded on demand) its live files and last-value index. Loaded from the head when the head is
//! current, otherwise from the metadata chain. Heads are read and written with
//! [`crate::head::content`], as the engine reads and writes them.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;

use crate::commit::{Found, Newest, VersionId, find, newest_version, same_table};
use crate::error::{WriteError, WriteResult};
use crate::head::content::{Contents, Described, HeadBuilder, Stored, footer_order};
use crate::head::{HEAD_PREFIX, HeadCodec, built_in};
use crate::iceberg::{Entry, ManifestContent, ManifestFile, Status, read_manifest, read_manifest_list};
use crate::layout::{head_uri, hint_uri, metadata_prefix, metadata_uri, metadata_version};
use crate::lvi;
use crate::metadata::{Metadata, TimelakeMetadata};
use crate::rows::align_batch;
use crate::store::Store;
use crate::{Contract, summary};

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
    /// The last-value index, when known (inline in the head, or written by a commit).
    pub last_values: Option<RecordBatch>,
    /// Footers of data files (path → footer bytes), carried from head to head.
    pub footers: BTreeMap<String, Vec<u8>>,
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
        let (head, prefix) = (head_uri(location), metadata_prefix(location));
        let (head, listed) = futures_util::future::join(host.get(&head), host.list(&prefix)).await;
        let versions = listed?.iter().filter_map(|o| metadata_version(&o.uri)).collect();
        let newest = match newest_version(&versions) {
            Newest::None => return Err(WriteError::NotFound(location.to_string())),
            Newest::Version(newest) => newest,
            Newest::Unclear { sure, above } => newest_like(host, location, sure, &above).await?,
        };
        let Some(head) = head?.and_then(|bytes| decode_head(location, &bytes).ok()) else {
            return Self::load_version(host, location, newest).await;
        };
        if head.version == newest {
            // Or of the version of that number of a table that was dropped: the file tells.
            return match host.get(&metadata_uri(location, newest)).await? {
                Some(file) if head.id().is(&file) == Some(false) => Self::read_version(location, newest, &file),
                _ => Ok(head),
            };
        }
        // The head is of a version committed since, or the one before, or of a dropped table. Or the
        // newest file is what a writer of a dropped table left, right after the table's own.
        let table = Self::load_version(host, location, newest).await?;
        if table.id().table_uuid == head.id().table_uuid {
            return Ok(table);
        }
        match find(host, &head).await? {
            Found::There(newest, _) => Self::load_version(host, location, newest.version).await,
            Found::Gone(_) => Ok(table),
        }
    }

    /// Version `version` from its metadata file (without the head).
    pub async fn load_version<S: Store>(host: &S, location: &str, version: u64) -> WriteResult<Self> {
        let uri = metadata_uri(location, version);
        let bytes = host.get(&uri).await?.ok_or(WriteError::NotFound(uri))?;
        Self::read_version(location, version, &bytes)
    }

    /// Version `version` from the content of its metadata file.
    fn read_version(location: &str, version: u64, file: &[u8]) -> WriteResult<Self> {
        let metadata = Metadata::parse(file).map_err(|e| match e.into() {
            WriteError::Corrupt(e) => WriteError::Corrupt(format!("{}: {e}", metadata_uri(location, version))),
            e => e,
        })?;
        Self::from_metadata(location, version, metadata)
    }

    /// Version `version` with `metadata`: an error if the shared writer can't write it.
    pub(crate) fn from_metadata(location: &str, version: u64, metadata: Metadata) -> WriteResult<Self> {
        if metadata.format_version() != 2 {
            return Err(WriteError::invalid("only Iceberg format version 2 tables can be written"));
        }
        let contract = metadata.contract()?;
        contract.check_writable().map_err(|e| WriteError::invalid(format!("{location}: {e}")))?;
        Ok(Self {
            location: location.to_string(),
            version,
            schema: metadata.arrow_schema()?,
            metadata,
            contract,
            files: None,
            last_values: None,
            footers: BTreeMap::new(),
        })
    }

    /// The current snapshot's manifests. A table with delete files (row-level deletes another
    /// engine wrote) is an error: the shared write path would carry them over as data, or
    /// compact deleted rows back in.
    pub async fn manifests<S: Store>(&self, host: &S) -> WriteResult<Vec<ManifestFile>> {
        let Some(list) = self.metadata.manifest_list() else { return Ok(vec![]) };
        let bytes = host.get(&list).await?.ok_or_else(|| WriteError::NotFound(list.clone()))?;
        let manifests = read_manifest_list(&bytes)?;
        if let Some(m) = manifests.iter().find(|m| m.content == ManifestContent::Deletes) {
            return Err(WriteError::invalid(format!(
                "{}: the table has delete files ({}), which Timelake doesn't apply; compact them away with the engine \
                 that wrote them first",
                self.location, m.path
            )));
        }
        Ok(manifests)
    }

    /// The entries of `manifest`.
    pub async fn manifest<S: Store>(host: &S, manifest: &ManifestFile) -> WriteResult<Vec<Entry>> {
        let bytes = host.get(&manifest.path).await?.ok_or_else(|| WriteError::NotFound(manifest.path.clone()))?;
        Ok(read_manifest(manifest, &bytes)?)
    }

    /// The live files, read from the manifests unless known.
    pub async fn live_files<S: Store>(&mut self, host: &S) -> WriteResult<&[Entry]> {
        if self.files.is_none() {
            let mut files = vec![];
            for m in self.manifests(host).await? {
                let entries = Self::manifest(host, &m).await?;
                files.extend(entries.into_iter().filter(|e| e.status != Status::Deleted));
            }
            self.files = Some(files);
        }
        Ok(self.files.as_deref().unwrap_or_default())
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
            self.last_values = Some(lvi::decode(Bytes::from(bytes), &self.schema)?);
        }
        Ok(self.last_values.clone())
    }

    /// Points readers at this version, just committed: writes the version hint and the head, unless
    /// the stored head is of a version as new, or the table was dropped since. A failure is ignored:
    /// readers find a newer version than either names, and the next commit writes both.
    ///
    /// Two writers racing can leave the older head; readers notice it is behind the listing and
    /// skip it. (The engine replaces a head with a conditional PUT instead, so it never moves back.)
    pub async fn point_at<S: Store>(&self, host: &S) {
        let (uri, hint_uri) = (head_uri(&self.location), hint_uri(&self.location));
        let hint = host.put(&hint_uri, self.version.to_string().into_bytes());
        let Some(codec) = self.contract.head_format.as_deref().and_then(built_in) else {
            // Turned off, or a codec the shared writer doesn't have: leave no stale head behind.
            let _ = futures_util::future::join(hint, host.delete(std::slice::from_ref(&uri))).await;
            return;
        };
        match self.place(host, &uri).await {
            Ok(Place::Free) => {
                let head = async {
                    match self.encode_head(codec) {
                        Ok(Some(head)) => host.put(&uri, head).await.is_ok(),
                        Ok(None) | Err(_) => false,
                    }
                };
                let _ = futures_util::future::join(hint, head).await;
            }
            Ok(Place::Taken | Place::Gone) => {}
            Err(_) => drop(hint.await),
        }
    }

    /// Whether this version's head goes in the place of the stored one. One of another table, or
    /// none, says that this table or the other was dropped: this version's metadata file tells which.
    async fn place<S: Store>(&self, host: &S, uri: &str) -> WriteResult<Place> {
        let prefix = host.get_range(uri, 0, HEAD_PREFIX).await.ok();
        let stored = prefix.and_then(|prefix| Stored::read(&prefix, built_in));
        let as_new = stored.as_ref().is_some_and(|stored| stored.version >= self.version);
        let (free, id) = (if as_new { Place::Taken } else { Place::Free }, self.id());
        match stored.and_then(|stored| stored.table_uuid) {
            Some(uuid) if uuid.eq_ignore_ascii_case(&id.table_uuid) => return Ok(free),
            stored => {
                let file = host.get(&metadata_uri(&self.location, self.version)).await?;
                if file.is_none_or(|file| id.is(&file) != Some(true)) {
                    return Ok(Place::Gone);
                }
                if stored.is_some() || !as_new {
                    return Ok(Place::Free);
                }
            }
        }
        // Its first bytes don't say which table it is of.
        let Some(head) = host.get(uri).await? else { return Ok(Place::Free) };
        let other = decode_head(&self.location, &head).is_ok_and(|head| head.id().table_uuid != id.table_uuid);
        Ok(if other { Place::Free } else { Place::Taken })
    }

    /// The head of this version, if its live files are known.
    fn encode_head(&self, codec: &dyn HeadCodec) -> WriteResult<Option<Vec<u8>>> {
        let Some(files) = &self.files else { return Ok(None) };
        let described = Described {
            version: self.version,
            metadata_json: self.metadata.to_json(),
            table_uuid: self.id().table_uuid,
            // The store doesn't give it.
            metadata_e_tag: None,
        };
        let mut head = HeadBuilder::new(described, codec, files, self.contract.head_inline_bytes)?;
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
        Ok(Some(head.finish()?))
    }
}

/// What a writer finds where it is about to store its head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// Nothing, or a head to replace.
    Free,
    /// The head of a version as new.
    Taken,
    /// The table was dropped, or the version has expired.
    Gone,
}

/// The newest of the versions `above` (newest first) that is of the same table as version `sure`, or
/// that one.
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

fn decode_head(location: &str, bytes: &[u8]) -> WriteResult<TableState> {
    let head = Contents::decode(bytes, built_in)?;
    let metadata = Metadata::parse(head.metadata_json.as_bytes())?;
    let mut state = TableState::from_metadata(location, head.version, metadata)?;
    state.files = Some(head.files);
    if let (Some(_), Some(index)) = (state.last_value_index(), &head.last_values) {
        state.last_values = Some(align_batch(index, &state.schema)?);
    }
    state.footers = head.footers.into_iter().collect();
    Ok(state)
}
