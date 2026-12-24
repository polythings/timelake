//! [`Lake`]: a warehouse location, and the object-store-only catalog of its tables.
//!
//! Tables are laid out as a Hadoop catalog (see [`timelake_format::layout`]), so `DuckDB`
//! `iceberg_scan('<table dir>')` and Spark's `HadoopCatalog` can read them. A commit is "create
//! `v<N+1>.metadata.json` if it doesn't exist". Exactly one writer wins; the others get
//! [`Error::Conflict`] and rebase. No database or catalog server is involved. The version hint and
//! the head (see [`crate::head`]) are written after the commit, as shortcuts.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use bytes::Bytes;
use futures::{FutureExt, StreamExt, TryStreamExt};
use iceberg::TableCreation;
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::spec::{
    FormatVersion, Manifest, ManifestEntry, ManifestFile, ManifestList, ManifestStatus, NullOrder, Schema,
    SortDirection, SortField, SortOrder, TableMetadata, TableMetadataBuilder, Transform, UnboundPartitionSpec,
};

use crate::TableName;
use crate::alter::property_key;
use crate::cache::{Caches, MetadataCacheStats, MetadataFile};
use crate::commit::{BaseFile, Found, PutResult, confirm_created, find, look, owns_the_one_before, put_version};
use crate::contract::{Chunk, Contract, TableOptions, format_duration};
use crate::error::{Error, Result};
use crate::head::{self, Codecs, HeadCodec};
use crate::property;
use crate::schema::{UTC, normalize_schema};
use crate::settings::{self, Level};
use crate::storage::{ETag, Listed, Storage, warehouse_url};
use crate::table::{FreshnessCheck, LiveEntry, Table, column_history};
use timelake_format::commit::{Newest as NewestVersion, Put, newest_version, same_table};
use timelake_format::iceberg::{Status, inherit_sequence};
use timelake_format::layout::{
    hint_uri, metadata_prefix, metadata_uri, metadata_version, partition_field_name, table_location, tables_index_uri,
};
use timelake_format::{CompressionCodec, INGEST_TIME_COLUMN};

/// Where a cold load starts.
enum Start {
    /// The head, known to be the newest version.
    Current(Box<Table>),
    /// The head, not yet checked for a newer version.
    Unchecked(Box<Table>),
    /// The metadata of this version (or a newer one), and the head, if there is one.
    Version(u64, Option<Box<Table>>),
    /// The same, by the version hint alone.
    Hinted(u64, Option<Box<Table>>),
}

/// The newest version as a cold load finds it.
enum Newest {
    /// From a listing of the metadata files, with the `ETag` of its own: authoritative. `None`:
    /// there are none.
    Listed(Option<(u64, ETag)>),
    /// From the version hint, which may lag. `None`: there is no hint.
    Hint(Option<u64>),
}

/// The versions whose metadata files are there, with the files' `ETag`s.
pub(crate) type Versions = BTreeMap<u64, ETag>;

/// Whether a version of a table is still its newest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Freshness {
    Newest,
    /// The next version is there.
    Behind,
    /// Its metadata file is gone, or another one is there: newer versions exist, or the table was
    /// dropped.
    Gone,
}

/// How many object-store requests listing runs at once.
const LIST_CONCURRENCY: usize = 16;

/// A warehouse: a root location holding namespaces and tables. Cheap to clone; clones share
/// the storage client and caches. Both are freed with the last clone and the last [`Table`] of it.
#[derive(Clone)]
pub struct Lake {
    inner: Arc<LakeInner>,
}

/// Nothing in it may hold the [`Lake`]: it would never be freed.
struct LakeInner {
    storage: Storage,
    root: String,
    caches: Caches,
    head_codecs: Codecs,
}

impl Lake {
    /// Opens (or initializes) a warehouse. `location` is a URL (`s3://bucket/prefix`, `gs://…`,
    /// `file:///…`) or a local path; `options` are storage options (see [`Storage::open`]).
    pub fn open(location: &str, options: HashMap<String, String>) -> Result<Self> {
        let url = warehouse_url(location)?;
        let storage = Storage::open(&url, options)?;
        Ok(Self::with_storage(storage, url.as_str().trim_end_matches('/')))
    }

    /// A lake rooted at `root` on an already opened store.
    pub(crate) fn with_storage(storage: Storage, root: &str) -> Self {
        Self {
            inner: Arc::new(LakeInner {
                caches: Caches::new(storage.metadata_cache_bytes()),
                storage,
                root: root.to_string(),
                head_codecs: Codecs::default(),
            }),
        }
    }

    /// The object store holding the warehouse.
    pub fn storage(&self) -> &Storage {
        &self.inner.storage
    }

    /// The warehouse root URI.
    pub fn location(&self) -> &str {
        &self.inner.root
    }

    /// How often this process found the table metadata it needed in memory, since the lake was opened.
    pub fn metadata_cache_stats(&self) -> MetadataCacheStats {
        self.inner.caches.metadata.stats()
    }

    pub(crate) fn caches(&self) -> &Caches {
        &self.inner.caches
    }

    /// Adds a codec for head objects (see [`crate::head`]), or replaces the one with the same name.
    /// Tables select it with the `timelake.head-format` property; heads it wrote can then be read.
    pub fn register_head_codec(&self, codec: Arc<dyn HeadCodec>) {
        self.inner.head_codecs.register(codec);
    }

    pub(crate) fn head_codecs(&self) -> &Codecs {
        &self.inner.head_codecs
    }

    /// Where a table lives: `<warehouse>/<namespace>/<table>`.
    pub fn table_location(&self, name: &TableName) -> String {
        table_location(&self.inner.root, name)
    }

    /// Namespaces in the warehouse, sorted.
    pub async fn namespaces(&self) -> Result<Vec<String>> {
        let mut v = if self.storage().can_list() {
            self.storage().list_dirs(&self.inner.root).await?
        } else {
            self.indexed_tables().await?.into_iter().map(|t| t.namespace().to_string()).collect()
        };
        v.sort();
        v.dedup();
        Ok(v)
    }

    /// Tables in a namespace (directories that contain `metadata/version-hint.text`), sorted.
    pub async fn tables(&self, namespace: &str) -> Result<Vec<TableName>> {
        if !self.storage().can_list() {
            return Ok(self.indexed_tables().await?.into_iter().filter(|t| t.namespace() == namespace).collect());
        }
        let dirs = self.storage().list_dirs(&format!("{}/{namespace}", self.inner.root)).await?;
        let checks: Vec<_> = dirs
            .iter()
            // Directories with names a table can't have are not tables.
            .filter_map(|d| TableName::new(namespace, d).ok())
            .map(|name| async move {
                let exists = self.storage().exists(&hint_uri(&self.table_location(&name))).await?;
                Ok::<_, Error>(exists.then_some(name))
            })
            .collect();
        let found: Vec<Option<TableName>> =
            futures::stream::iter(checks).buffered(LIST_CONCURRENCY).try_collect().await?;
        let mut tables: Vec<TableName> = found.into_iter().flatten().collect();
        tables.sort();
        Ok(tables)
    }

    /// Every table in the warehouse, sorted by namespace and name.
    pub async fn all_tables(&self) -> Result<Vec<TableName>> {
        let namespaces = self.namespaces().await?;
        let tables = futures::future::try_join_all(namespaces.iter().map(|ns| self.tables(ns))).await?;
        Ok(tables.into_iter().flatten().collect())
    }

    /// Tables recorded in the warehouse's `timelake-tables.json` index.
    async fn indexed_tables(&self) -> Result<Vec<TableName>> {
        let Some(bytes) = self.storage().read_opt(&self.tables_index_uri()).await? else { return Ok(vec![]) };
        let names: Vec<String> = serde_json::from_slice(&bytes)?;
        Ok(names.iter().map(|n| n.parse()).collect::<Result<_, _>>()?)
    }

    fn tables_index_uri(&self) -> String {
        tables_index_uri(&self.inner.root)
    }

    /// Rewrites `timelake-tables.json`, the table index used by readers that cannot list (HTTPS,
    /// browsers). Called on create and drop; run it explicitly after copying tables around.
    pub async fn write_tables_index(&self) -> Result<Vec<String>> {
        let names: Vec<String> = self.all_tables().await?.iter().map(TableName::to_string).collect();
        self.storage().write(&self.tables_index_uri(), Bytes::from(serde_json::to_vec_pretty(&names)?)).await?;
        Ok(names)
    }

    /// Creates a table from an Arrow schema. Arrow types are normalized to what Iceberg supports
    /// (e.g. any timestamp → microseconds, small ints → int, dictionaries → their value type).
    pub async fn create_table<N>(&self, name: N, schema: &ArrowSchema, opts: TableOptions) -> Result<Table>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        self.create_table_with(&name.try_into()?, schema, opts, HashMap::new()).await
    }

    /// Creates a table with properties Timelake manages itself (`managed`, unchecked), such as a
    /// rollup's definition.
    pub(crate) async fn create_table_with(
        &self,
        name: &TableName,
        schema: &ArrowSchema,
        opts: TableOptions,
        managed: HashMap<String, String>,
    ) -> Result<Table> {
        let name = name.clone();
        let location = self.table_location(&name);
        let storage = self.storage();
        if storage.exists(&hint_uri(&location)).await? {
            return Err(Error::AlreadyExists(name.to_string()));
        }
        let metadata = new_table_metadata(&name, &location, schema, &opts, managed)?;
        let contract = Contract::from_properties(metadata.properties())?;
        self.check_head_format(contract.head_format.as_deref())?;
        contract.compression.map_err(timelake_format::FormatError::from)?;
        let bytes = Bytes::from(serde_json::to_vec(&metadata)?);
        // Beside the tables, where neither a listing nor a drop takes it for one's file.
        let probe = format!("{}/{}/{}.probe", self.inner.root, name.namespace(), uuid::Uuid::now_v7());
        storage.test_conditional_writes(&probe).await?;
        let table = Table::new(self.clone(), name, location, 1, metadata)?.with_files(Arc::default());
        let table = match put_version(storage, &metadata_uri(table.location(), 1), 1, &bytes).await {
            PutResult { put: Put::Landed, e_tag, .. } => table.read_from(e_tag),
            PutResult { put: Put::Unsure(None), failure: Some(e), .. } => return Err(e),
            _ => return Err(Error::AlreadyExists(table.name().to_string())),
        };
        confirm_created(&table, &bytes).await?;
        storage.write(&hint_uri(table.location()), Bytes::from("1")).await?;
        self.remember(&table);
        head::update(&table);
        if storage.can_list() {
            // The index only serves readers that can't list; a stale one is repaired by the next
            // create, drop or `write_tables_index`, so it must not fail the create.
            let _ = self.write_tables_index().await;
        }
        Ok(table)
    }

    /// Errors unless `format` is `None` (no head) or a head codec this lake has.
    pub(crate) fn check_head_format(&self, format: Option<&str>) -> Result<()> {
        match format {
            Some(f) if self.head_codecs().get(f).is_none() => {
                Err(Error::invalid(format!("unknown head format {f:?} (built in: arrow, json, none)")))
            }
            _ => Ok(()),
        }
    }

    /// Loads the current version of a table.
    pub async fn table<N>(&self, name: N) -> Result<Table>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        self.load(&name.try_into()?).await
    }

    /// Loads the current version. A version this process already has is confirmed with two
    /// requests at once ([`freshness`]); otherwise the table comes from its head when that is
    /// current (see [`Lake::start_load`]), or through the metadata chain.
    pub(crate) async fn load(&self, name: &TableName) -> Result<Table> {
        Ok(self.reuse(self.find_newest(name).await?))
    }

    /// [`Lake::load`], for a caller that makes sure first that it is the table it wants. No version
    /// is recorded as seen before that: a file that a dropped table left would be the one that the
    /// next load, or another task's, starts from.
    pub(crate) async fn find_newest(&self, name: &TableName) -> Result<Table> {
        let Some((_, known)) = self.known(name) else { return self.load_cold(name).await };
        // What an earlier check found no longer matters.
        let mut known = known.without_check();
        let freshness = freshness(&mut known).await?;
        if freshness == Freshness::Newest {
            return Ok(known);
        }
        let table = self.load_cold(name).await?;
        // With the known version gone, the table may have been dropped, and this version of it be one
        // that another writer left, right after the newest version of the table there now.
        if freshness == Freshness::Gone && table.same_table(&known) && owns_the_one_before(&table).await? == Some(false)
        {
            return self.load_version(name, table.version() - 1).await;
        }
        self.not_hidden(&known, table).await
    }

    /// `loaded`, unless it is another table's file that hides the newest version of `known`'s: then
    /// that version. An error if it can't be told which table is there.
    async fn not_hidden(&self, known: &Table, loaded: Table) -> Result<Table> {
        if loaded.same_table(known) || !self.storage().can_list() {
            return Ok(loaded);
        }
        match find(known).await? {
            Found::There { newest, .. } => self.load_version(known.name(), newest.version).await,
            Found::Gone(_) => Ok(loaded),
        }
    }

    /// Loads the current version of a table this process doesn't know, or not any more.
    async fn load_cold(&self, name: &TableName) -> Result<Table> {
        let start = self.start_load(name).await?;
        self.finish_load(name, start).await
    }

    /// The rest of a cold load. The caller records the version as seen.
    async fn finish_load(&self, name: &TableName, start: Start) -> Result<Table> {
        match start {
            Start::Current(table) => Ok(*table),
            Start::Unchecked(mut table) => match freshness(&mut table).await? {
                Freshness::Newest => Ok(*table),
                Freshness::Behind => {
                    let loaded = self.load_from(name, table.version() + 1).await?;
                    self.not_hidden(&table, loaded).await
                }
                Freshness::Gone => match self.load_from(name, table.version()).await {
                    // Without a listing nothing newer can be found: the head is the newest there is.
                    Err(Error::NotFound(_)) if !self.storage().can_list() => Ok(*table),
                    loaded => self.not_hidden(&table, loaded?).await,
                },
            },
            Start::Version(version, head) => {
                let loaded = self.load_from(name, version).await?;
                self.not_hidden_from(head, loaded).await
            }
            Start::Hinted(version, head) => {
                let loaded = self.load_hinted(name, version).await?;
                self.not_hidden_from(head, loaded).await
            }
        }
    }

    /// [`Lake::not_hidden`], by the table's head, if it has one.
    async fn not_hidden_from(&self, head: Option<Box<Table>>, loaded: Table) -> Result<Table> {
        match head {
            Some(head) => self.not_hidden(&head, loaded).await,
            None => Ok(loaded),
        }
    }

    /// Like [`Lake::load`], but a version that still needs the check for a newer one is returned
    /// at once: the check runs while the query is planned, and the scan waits for it (and reloads
    /// if the version was outdated).
    async fn load_for_query(&self, name: &TableName) -> Result<Table> {
        if let Some((_, table)) = self.known(name) {
            return Ok(self.reuse(Self::with_freshness_check(table)));
        }
        match self.start_load(name).await? {
            Start::Unchecked(table) => Ok(self.reuse(Self::with_freshness_check(*table))),
            start => Ok(self.reuse(self.finish_load(name, start).await?)),
        }
    }

    /// Records `table` as seen now, and returns it.
    fn reuse(&self, table: Table) -> Table {
        self.remember(&table);
        table
    }

    /// `table` with a check for a newer version, started now.
    fn with_freshness_check(table: Table) -> Table {
        let table = table.without_check();
        let mut checked = table.clone();
        let check: FreshnessCheck = tokio::spawn(async move {
            let confirmed = checked.metadata_file().confirmed;
            let newest = freshness(&mut checked).await? == Freshness::Newest;
            if newest && !confirmed {
                checked.lake().remember(&checked);
            }
            Ok(!newest)
        })
        .map(|r: Result<Result<bool>, _>| match r {
            Ok(r) => r.map_err(Arc::new),
            Err(e) => Err(Arc::new(Error::Io(std::io::Error::other(e)))),
        })
        .boxed()
        .shared();
        table.with_check(check)
    }

    /// The first step of a cold load. The head and the newest version are read at once: a LIST of
    /// `metadata/v` on stores that list by prefix (which also says whether the head is current),
    /// otherwise the version hint. A table without a head (written by another engine or an older
    /// Timelake) loads as fast as before heads existed. Connections for the reads that follow are
    /// opened at the same time (P3).
    async fn start_load(&self, name: &TableName) -> Result<Start> {
        let location = self.table_location(name);
        let hint_uri = hint_uri(&location);
        self.storage().warm_up(&hint_uri);
        let (head, newest) = tokio::join!(head::read(self, name, &location), self.newest_version(&location, &hint_uri));
        match (head?, newest?) {
            // A head ahead of the listing is of a version committed since, or of a table that was
            // dropped: the newest version listed leads to the current one.
            (Some(table), Newest::Listed(Some((newest, e_tag)))) if newest == table.version() => {
                Ok(Start::Current(Box::new(table.listed_as(e_tag))))
            }
            // The hint is ahead: the head is outdated.
            (Some(table), Newest::Hint(hint)) if hint.is_none_or(|hint| hint <= table.version()) => {
                Ok(Start::Unchecked(Box::new(table)))
            }
            (head, Newest::Listed(Some((version, _)))) => Ok(Start::Version(version, head.map(Box::new))),
            (head, Newest::Hint(Some(version))) => Ok(Start::Hinted(version, head.map(Box::new))),
            (_, Newest::Listed(None) | Newest::Hint(None)) => Err(Error::NotFound(name.to_string())),
        }
    }

    /// The newest committed version, listed, or else (on stores that can't list, or with
    /// `timelake_version_lookup=hint`) the version hint.
    async fn newest_version(&self, location: &str, hint_uri: &str) -> Result<Newest> {
        if self.storage().list_on_load()
            && let Some(listed) = self.storage().list_prefix(&metadata_prefix(location)).await?
        {
            return Ok(Newest::Listed(self.newest_of(location, versions(listed)).await?));
        }
        let Some(hint) = self.storage().read_opt(hint_uri).await? else { return Ok(Newest::Hint(None)) };
        let version = std::str::from_utf8(&hint)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(|| Error::invalid(format!("bad version hint at {hint_uri}")))?;
        Ok(Newest::Hint(Some(version)))
    }

    /// Every version whose metadata file is there. An error on stores that can't list.
    pub(crate) async fn listed_versions(&self, location: &str) -> Result<Versions> {
        Ok(versions(self.storage().list_prefix_all(&metadata_prefix(location)).await?))
    }

    /// The newest version of the table among those listed at `location`, as
    /// [`timelake_format::commit::newest_version`] says.
    async fn newest_of(&self, location: &str, mut versions: Versions) -> Result<Option<(u64, ETag)>> {
        let newest = match newest_version(&versions.keys().copied().collect()) {
            NewestVersion::None => return Ok(None),
            NewestVersion::Version(newest) => newest,
            NewestVersion::Unclear { sure, above } => self.newest_like(location, sure, &above).await?,
        };
        Ok(Some((newest, versions.remove(&newest).unwrap_or_default())))
    }

    /// The newest of the versions `above` (newest first) that is of the same table as version `sure`,
    /// or that one.
    async fn newest_like(&self, location: &str, sure: u64, above: &[u64]) -> Result<u64> {
        let read = async |version| self.storage().read_opt(&metadata_uri(location, version)).await;
        // Without it, the load finds it gone, and lists again.
        let Some(known) = read(sure).await? else { return Ok(sure) };
        for &version in above {
            // One that can't be read is an error when it is loaded, and not skipped.
            if read(version).await?.is_some_and(|file| same_table(&known, &file) != Some(false)) {
                return Ok(version);
            }
        }
        Ok(sure)
    }

    /// Loads version `hint`, or a newer one if it exists. A hint may be of a table dropped since,
    /// and a file it left may still be there: without the version before, a listing tells.
    async fn load_hinted(&self, name: &TableName, hint: u64) -> Result<Table> {
        let location = self.table_location(name);
        if hint > 1 && self.storage().can_list() {
            let before = metadata_uri(&location, hint - 1);
            let (loaded, before) = tokio::join!(self.load_from(name, hint), self.storage().check_exists(&before));
            if before? {
                return loaded;
            }
            let newest = self.newest_of(&location, self.listed_versions(&location).await?).await?;
            let Some((newest, _)) = newest else { return Err(Error::NotFound(name.to_string())) };
            return match loaded {
                Ok(table) if table.version() == newest => Ok(table),
                _ => self.load_from(name, newest).await,
            };
        }
        self.load_from(name, hint).await
    }

    /// Loads exactly `version`, which isn't recorded as seen: it needn't be the newest.
    pub(crate) async fn load_version(&self, name: &TableName, version: u64) -> Result<Table> {
        let location = self.table_location(name);
        let file = self.storage().read_tagged(&metadata_uri(&location, version)).await?;
        let (bytes, e_tag) = file.ok_or_else(|| Error::NotFound(format!("{name} metadata v{version}")))?;
        self.read_table(name, &location, version, &bytes, e_tag)
    }

    /// Version `version` from the content of its metadata file.
    fn read_table(&self, name: &TableName, location: &str, version: u64, file: &[u8], e_tag: ETag) -> Result<Table> {
        let metadata: TableMetadata = serde_json::from_slice(file)
            .map_err(|e| Error::invalid(format!("{}: {e}", metadata_uri(location, version))))?;
        Ok(Table::new(self.clone(), name.clone(), location.to_string(), version, metadata)?.read_from(e_tag))
    }

    /// Loads `version`, or a newer one if it exists. It isn't recorded as seen: the file may be one
    /// that a dropped table left.
    pub(crate) async fn load_from(&self, name: &TableName, mut version: u64) -> Result<Table> {
        let location = self.table_location(name);
        let storage = self.storage();
        // The hint and the head are updated after the commit, so they may lag: probe forward while fetching.
        loop {
            let (current, next) = (metadata_uri(&location, version), metadata_uri(&location, version + 1));
            let (current, next) = tokio::join!(storage.read_tagged(&current), storage.check_exists(&next));
            let (current, next) = (current?, next?);
            let missing = || Error::NotFound(format!("{name} metadata v{version}"));
            let (bytes, e_tag) = match current {
                // Expiry deletes the oldest files. With this one gone the next may be gone too, or
                // be one that an outdated writer is about to remove: a listing names the newest.
                None if storage.can_list() => {
                    let newest = self.newest_of(&location, self.listed_versions(&location).await?).await?;
                    version = newest.map(|(v, _)| v).filter(|&v| v != version).ok_or_else(missing)?;
                    continue;
                }
                None if !next => return Err(missing()),
                Some(file) if !next => file,
                _ => {
                    version += 1;
                    continue;
                }
            };
            return self.read_table(name, &location, version, &bytes, e_tag);
        }
    }

    /// Like [`Lake::table`], but for the Timelake reader: reuses a version this process loaded,
    /// checked or committed within the table's `version-check-interval` (or `interval`, a
    /// session's value), and at least within `at_least`. Query planning passes a short `at_least`
    /// after its first lookup, so one query checks each table once. A reused version may still
    /// be checked for freshness (see `Lake::load_for_query`). A check that failed is one only for
    /// `at_least`: the query it was started for returns the error, or checks again itself if its
    /// planning takes longer. The next one checks again.
    pub(crate) async fn table_recent(
        &self,
        name: &TableName,
        interval: Option<Duration>,
        at_least: Duration,
    ) -> Result<Table> {
        let Some((at, table)) = self.known(name) else { return self.first_load(name, interval).await };
        let interval = interval.unwrap_or(table.contract().version_check_interval).max(at_least);
        if at.elapsed() <= if table.check_failed() { at_least } else { interval } {
            return Ok(table);
        }
        self.load_for_query(name).await
    }

    /// Loads a table that this process hasn't seen, once for all the queries that need it at the same time.
    async fn first_load(&self, name: &TableName, interval: Option<Duration>) -> Result<Table> {
        let asked = Instant::now();
        let load = || {
            let (lake, name) = (self.clone(), name.clone());
            async move { lake.load_for_query(&name).await }
        };
        let (started, table) = self.caches().loading.tables.load(name, load).await?;
        // A load that started before the query asked can miss what was committed in between.
        if asked.saturating_duration_since(started) > interval.unwrap_or(table.contract().version_check_interval) {
            return self.load_for_query(name).await;
        }
        Ok(table)
    }

    /// The newest version of `name` this process has loaded or committed, and when.
    pub(crate) fn known(&self, name: &TableName) -> Option<(Instant, Table)> {
        let (at, version) = self.caches().tables.get(name)?;
        Some((at, Table::cached(self.clone(), version)))
    }

    /// Whether this process has seen a version of `name` newer than `version`.
    pub(crate) fn has_newer(&self, name: &TableName, version: u64) -> bool {
        self.caches().tables.get(name).is_some_and(|(_, t)| t.number() > version)
    }

    /// Records a table version as recently seen, unless a newer one of the same table (not of one
    /// dropped since) is already recorded.
    pub(crate) fn remember(&self, table: &Table) {
        let entry = (Instant::now(), table.without_lake());
        self.caches().tables.insert_unless(table.name().clone(), entry, |(_, old)| old.is_newer(table));
    }

    /// Forgets the version of `name` this process has seen, so the next load is a cold one.
    pub(crate) fn forget(&self, name: &TableName) {
        self.caches().tables.remove(name);
        self.caches().loading.tables.forget(name);
    }

    /// Deletes a table and all its files.
    pub async fn drop_table<N>(&self, name: N) -> Result<()>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        let name = name.try_into()?;
        // The hint and the head of a commit just made would be written after the drop.
        crate::flush().await;
        self.forget(&name);
        let uris = self.storage().list(&self.table_location(&name)).await?.into_iter().map(|o| o.uri).collect();
        self.storage().delete_many(uris).await?;
        // The table is gone; a stale index entry only makes index-based readers see "not found".
        let _ = self.write_tables_index().await;
        Ok(())
    }

    pub(crate) async fn manifest_list(&self, uri: &str, version: FormatVersion) -> Result<Arc<Vec<ManifestFile>>> {
        if let Some(MetadataFile::ManifestList(list)) = self.caches().metadata.get(uri) {
            return Ok(list);
        }
        let load = || {
            let (lake, uri) = (self.clone(), uri.to_string());
            async move {
                let bytes = lake.storage().read(&uri).await?;
                let list = ManifestList::parse_with_version(&bytes, version)?.consume_entries();
                let list: Arc<Vec<ManifestFile>> = Arc::new(list.into_iter().collect());
                lake.caches().metadata.insert(uri, MetadataFile::ManifestList(list.clone()));
                Ok(list)
            }
        };
        Ok(self.caches().loading.manifest_lists.load(&uri.to_string(), load).await?.1)
    }

    /// Entries of one manifest with inherited snapshot ids and sequence numbers filled in.
    pub(crate) async fn manifest(&self, mf: &ManifestFile) -> Result<Arc<Vec<LiveEntry>>> {
        if let Some(MetadataFile::Manifest(entries)) = self.caches().metadata.get(&mf.manifest_path) {
            return Ok(entries);
        }
        let load = || {
            let (lake, uri) = (self.clone(), mf.manifest_path.clone());
            let (added_by, sequence) = (mf.added_snapshot_id, mf.sequence_number);
            async move {
                let (entries, _) = Manifest::parse_avro(&lake.storage().read(&uri).await?)?.into_parts();
                let entries = entries.iter().map(|e| live_entry(e, added_by, sequence));
                let entries: Arc<Vec<LiveEntry>> = Arc::new(entries.collect());
                lake.caches().metadata.insert(uri, MetadataFile::Manifest(entries.clone()));
                Ok(entries)
            }
        };
        Ok(self.caches().loading.manifests.load(&mf.manifest_path, load).await?.1)
    }
}

/// An entry of a manifest that snapshot `added_by` added with `sequence`: it inherits what it lacks from these.
fn live_entry(e: &ManifestEntry, added_by: i64, sequence: i64) -> LiveEntry {
    let status = if e.status == ManifestStatus::Added { Status::Added } else { Status::Existing };
    let inherit = |v: Option<i64>| inherit_sequence(status, v, sequence);
    LiveEntry {
        status: e.status,
        data_file: Arc::new(e.data_file.clone()),
        snapshot_id: e.snapshot_id.unwrap_or(added_by),
        sequence_number: inherit(e.sequence_number),
        file_sequence_number: inherit(e.file_sequence_number),
    }
}

impl fmt::Debug for Lake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Lake({})", self.location())
    }
}

/// Whether `table` is still its newest version. That the next one is missing isn't enough: expiry
/// deletes the oldest metadata files, so it may be gone together with this one. A table loaded from
/// its head is compared with its metadata file here, and from then on the file's `ETag` is enough.
async fn freshness(table: &mut Table) -> Result<Freshness> {
    let next = metadata_uri(table.location(), table.version() + 1);
    let (this, next) = tokio::join!(look(table), table.lake().storage().check_exists(&next));
    Ok(match (this?, next?) {
        (BaseFile::Gone, _) => Freshness::Gone,
        (BaseFile::There(_), true) => Freshness::Behind,
        (BaseFile::There(e_tag), false) => {
            *table = table.clone().read_from(e_tag);
            Freshness::Newest
        }
    })
}

/// The versions of the metadata files among `listed`.
fn versions(listed: Vec<Listed>) -> Versions {
    listed.into_iter().filter_map(|o| Some((metadata_version(&o.uri)?, o.e_tag))).collect()
}

/// Metadata of a new table: schema, partitioning and sort order from the options, and the
/// contract as properties.
fn new_table_metadata(
    name: &TableName,
    location: &str,
    schema: &ArrowSchema,
    opts: &TableOptions,
    managed: HashMap<String, String>,
) -> Result<TableMetadata> {
    let mut normalized = normalize_schema(schema, opts.time_column.as_deref())?;
    let ingest_time = opts.time_column.is_some() && opts.ingest_time.unwrap_or(true);
    if ingest_time {
        normalized = with_ingest_time_column(&normalized)?;
    }
    let ice_schema = arrow_schema_to_schema_auto_assign_ids(&normalized)?;
    let mut creation = TableCreation::builder()
        .name(name.name().to_string())
        .location(location.to_string())
        .schema(ice_schema.clone())
        .format_version(FormatVersion::V2)
        .build();
    let mut props: HashMap<String, String> = HashMap::from([
        (property::FORMAT_VERSION.into(), timelake_format::FORMAT_VERSION.to_string()),
        ("write.format.default".into(), "parquet".into()),
        (property::COMPRESSION_CODEC.into(), CompressionCodec::Zstd.to_string()),
        // Keep metadata.json small: it is read by every query.
        (property::METADATA_PREVIOUS_VERSIONS_MAX.into(), "20".into()),
    ]);
    match &opts.time_column {
        Some(time_column) => {
            let layout = time_series_layout(&ice_schema, &normalized, time_column, opts)?;
            creation.partition_spec = Some(layout.partition_spec);
            creation.sort_order = Some(layout.sort_order);
            props.extend(layout.properties);
        }
        None if !opts.series_key.is_empty() => return Err(Error::invalid("series_key requires a time_column")),
        None => {}
    }
    if ingest_time {
        props.insert(property::INGEST_TIME_COLUMN.into(), INGEST_TIME_COLUMN.into());
    }
    if let Some(retention) = opts.retention {
        props.insert(property::RETENTION.into(), format_duration(retention));
    }
    // Settings in any spelling, as `alter` takes them (`retention`, `timelake.read_dedup`).
    let named =
        opts.properties.iter().map(|(k, v)| Ok((property_key(k)?, v.clone()))).collect::<Result<HashMap<_, _>>>()?;
    props.extend(settings::check_properties(&named, Level::Table)?);
    props.extend(managed);
    Contract::from_properties(&props)?; // validate
    creation.properties = props;
    let metadata = TableMetadataBuilder::from_table_creation(creation)?.build()?.metadata;
    let contract = Contract::of_table(metadata.properties(), &column_history(&metadata))?;
    let Some(ids) = &contract.key_ids else { return Ok(metadata) };
    let ids = HashMap::from([(property::KEY_FIELD_IDS.to_string(), ids.to_string())]);
    Ok(TableMetadataBuilder::new_from_metadata(metadata, None).set_properties(ids)?.build()?.metadata)
}

/// `schema` with the insertion-time column (`_ingest_ts`, a timestamp, never null) at the end, or
/// in its place if the schema has it already (an import keeping arrival times).
fn with_ingest_time_column(schema: &ArrowSchema) -> Result<ArrowSchema> {
    let ingest = Field::new(INGEST_TIME_COLUMN, DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())), false);
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    match fields.iter_mut().find(|f| f.name() == INGEST_TIME_COLUMN) {
        Some(f) if matches!(f.data_type(), DataType::Timestamp(_, _)) => *f = ingest,
        Some(f) => {
            return Err(Error::invalid(format!("{INGEST_TIME_COLUMN} must be a timestamp, got {}", f.data_type())));
        }
        None => fields.push(ingest),
    }
    Ok(ArrowSchema::new(fields))
}

/// How a time-series table is laid out: partitioned by time, sorted by `(series_key…, time)`, with
/// its contract in its properties.
struct TimeSeriesLayout {
    partition_spec: UnboundPartitionSpec,
    sort_order: SortOrder,
    properties: Vec<(String, String)>,
}

/// The layout of a time-series table with `schema` (as Iceberg's and as `normalized` Arrow) and
/// `opts`, whose time column is `time_column`.
fn time_series_layout(
    schema: &Schema,
    normalized: &ArrowSchema,
    time_column: &str,
    opts: &TableOptions,
) -> Result<TimeSeriesLayout> {
    let field_id = |column: &str, role: &str| {
        schema
            .field_by_name(column)
            .map(|f| f.id)
            .ok_or_else(|| Error::invalid(format!("{role} column {column:?} is not in the schema")))
    };
    let time_id = field_id(time_column, "time")?;
    match normalized.field_with_name(time_column)?.data_type() {
        DataType::Timestamp(_, _) => {}
        other => return Err(Error::invalid(format!("time column {time_column:?} must be a timestamp, got {other}"))),
    }
    let chunk = opts.chunk.unwrap_or(Chunk::Day);
    let transform: Transform = chunk.transform_name().parse()?;
    let partition_spec = UnboundPartitionSpec::builder()
        .add_partition_field(time_id, partition_field_name(time_column, chunk), transform)?
        .build();
    let mut order = SortOrder::builder();
    order.with_order_id(1);
    for column in &opts.series_key {
        order.with_sort_field(ascending(field_id(column, "series key")?));
    }
    order.with_sort_field(ascending(time_id));
    let sort_order = order.build(schema)?;

    let mut properties = vec![
        (property::TIME_COLUMN.into(), time_column.to_string()),
        (property::CHUNK.into(), chunk.to_string()),
        // Dedup defaults on when rows have an identity (series key + time).
        (property::DEDUP.into(), opts.dedup.unwrap_or(!opts.series_key.is_empty()).to_string()),
    ];
    if !opts.series_key.is_empty() {
        properties.push((property::SERIES_KEY.into(), opts.series_key.join(",")));
    }
    Ok(TimeSeriesLayout { partition_spec, sort_order, properties })
}

fn ascending(source_id: i32) -> SortField {
    SortField {
        source_id,
        transform: Transform::Identity,
        direction: SortDirection::Ascending,
        null_order: NullOrder::First,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Weak;

    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;

    use super::*;
    use crate::testing::{FaultyStore, Op, T0, answer, batch, faulty_lake, opts, reopen, reopen_hint_lookup, schema};
    use crate::{AppendOptions, Session};

    const COUNT: &str = "SELECT count(*) AS n FROM iot.r";
    const ROLLUP: &str = "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) \
                          AS bucket, count(value) AS n FROM iot.r GROUP BY device, bucket \
                          WITH (refresh_interval = '0s')";
    const HOURLY: &str =
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS b, count(value) FROM iot.r GROUP BY 1, 2";

    /// A lake with a table `iot.r` of one row.
    async fn lake_with_table() -> (Lake, Arc<FaultyStore>) {
        let (lake, store) = faulty_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        table.append(&[batch(&[(T0, 1, 1.0)])], AppendOptions::default()).await.unwrap();
        (lake, store)
    }

    /// Checks that nothing holds the lake or its store, once the writes that follow a commit are done.
    async fn assert_freed(lake: Weak<LakeInner>, store: &Arc<FaultyStore>) {
        crate::flush().await;
        assert_eq!(lake.strong_count(), 0, "the lake is still held");
        assert_eq!(Arc::strong_count(store), 1, "the store is still held");
    }

    #[tokio::test]
    async fn a_lake_is_freed_after_an_append() {
        let (lake, store) = lake_with_table().await;
        let inner = Arc::downgrade(&lake.inner);
        assert!(lake.known(&"iot.r".parse().unwrap()).is_some());
        drop(lake);
        assert_freed(inner, &store).await;
    }

    #[tokio::test]
    async fn a_lake_is_freed_after_a_query() {
        let (_, store) = lake_with_table().await;
        // Listed, and by the hint: that one checks for a newer version while the query is planned.
        for open in [reopen, reopen_hint_lookup] {
            let lake = open(&store);
            let inner = Arc::downgrade(&lake.inner);
            let session = Session::new(lake);
            for _ in 0..2 {
                assert!(answer(&session, COUNT).await.unwrap().contains("| 1 |"));
            }
            drop(session);
            assert_freed(inner, &store).await;
        }
    }

    /// A query that is dropped while it is planned leaves its check for a newer version undone, and nobody asks for the
    /// result. The check is a task of its own: it ends all the same, and lets the lake go.
    #[tokio::test]
    async fn a_lake_is_freed_after_a_cancelled_query() {
        let (_, store) = lake_with_table().await;
        let next = reopen(&store).table("iot.r").await.unwrap().version() + 1;
        let mut check = store.hold(Op::Get, &format!("/v{next}.metadata.json"));
        let lake = reopen_hint_lookup(&store);
        let inner = Arc::downgrade(&lake.inner);
        let query = tokio::spawn(async move { answer(&Session::new(lake), COUNT).await });
        check.arrived().await;
        query.abort();
        assert!(query.await.unwrap_err().is_cancelled());
        assert!(inner.strong_count() > 0, "the check still runs");
        check.release();
        let ends = async {
            while inner.strong_count() > 0 {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), ends).await.expect("the check ends");
        assert_freed(inner, &store).await;
    }

    /// The answer of a query for the number of rows.
    async fn rows(session: &Session) -> Result<i64> {
        let batches = session.sql(COUNT).await?.collect().await?;
        Ok(batches[0].column(0).as_primitive::<Int64Type>().value(0))
    }

    /// A lake whose tables are looked at for a newer version once an hour, with `iot.r` of one row, and the path of its
    /// next version.
    async fn looks_once_an_hour() -> (Arc<FaultyStore>, String) {
        let (lake, store) = faulty_lake();
        let hourly = HashMap::from([(property::VERSION_CHECK_INTERVAL.to_string(), "1h".to_string())]);
        let table = lake.create_table("iot.r", &schema(), TableOptions { properties: hourly, ..opts() }).await.unwrap();
        let (table, _) = table.append(&[batch(&[(T0, 1, 1.0)])], AppendOptions::default()).await.unwrap();
        crate::flush().await;
        (store, format!("/v{}.metadata.json", table.version() + 1))
    }

    /// The query whose look for a newer version failed has the error. The next one looks again, and those after it take
    /// that for the rest of the interval.
    #[tokio::test]
    async fn a_failed_look_is_not_a_check() {
        let (store, next) = looks_once_an_hour().await;
        // By the hint, the first query looks. Listed, it doesn't, and one that wants a new look does.
        for (by_hint, first) in [(true, "1h"), (false, "0s")] {
            let session = Session::new(if by_hint { reopen_hint_lookup(&store) } else { reopen(&store) });
            if !by_hint {
                assert_eq!(rows(&session).await.unwrap(), 1);
            }
            store.fail(Op::Get, &next);
            answer(&session, &format!("SET timelake.version_check_interval = '{first}'")).await.unwrap();
            assert!(rows(&session).await.is_err());
            store.heal();
            answer(&session, "SET timelake.version_check_interval = '1h'").await.unwrap();
            for looks in [true, false] {
                store.cut(None);
                assert_eq!(rows(&session).await.unwrap(), 1);
                assert_eq!(store.requests() > 0, looks);
            }
        }
    }

    /// Nobody asked for the look of a cancelled query. If it fails, the next query doesn't have its error, and a version
    /// that this process has found meanwhile stays.
    #[tokio::test]
    async fn a_failed_look_of_a_cancelled_query() {
        for newer in [false, true] {
            let (store, next) = looks_once_an_hour().await;
            let lake = reopen_hint_lookup(&store);
            store.fail(Op::Get, &next);
            let mut look = store.hold(Op::Get, &next);
            let session = Session::new(lake.clone());
            let query = tokio::spawn({
                let session = session.clone();
                async move { rows(&session).await }
            });
            look.arrived().await;
            let name = "iot.r".parse().unwrap();
            let pending = lake.known(&name).unwrap().1;
            query.abort();
            assert!(query.await.unwrap_err().is_cancelled());
            if newer {
                store.heal();
                let other = reopen(&store).table("iot.r").await.unwrap();
                other.append(&[batch(&[(T0 + 1, 1, 2.0)])], AppendOptions::default()).await.unwrap();
                assert_eq!(lake.table("iot.r").await.unwrap().version(), other.version() + 1);
                store.fail(Op::Get, &next);
            }
            look.release();
            assert!(pending.is_stale().await.is_err());
            store.heal();
            store.cut(None);
            assert_eq!(rows(&session).await.unwrap(), if newer { 2 } else { 1 });
            assert_eq!(lake.known(&name).unwrap().1.version(), pending.version() + u64::from(newer));
        }
    }

    #[tokio::test]
    async fn a_lake_with_a_rollup_is_freed() {
        let (lake, store) = lake_with_table().await;
        let inner = Arc::downgrade(&lake.inner);
        let session = Session::new(lake.clone());
        answer(&session, ROLLUP).await.unwrap();
        // Refreshes the rollup, too.
        let table = lake.table("iot.r").await.unwrap();
        table.append(&[batch(&[(T0 + 1, 1, 2.0)])], AppendOptions::default()).await.unwrap();
        assert!(answer(&session, HOURLY).await.unwrap().contains("| 2 "));
        assert!(lake.known(&"iot.r_1h".parse().unwrap()).is_some());
        drop((lake, session, table));
        assert_freed(inner, &store).await;
    }

    /// A table keeps its lake: it can be read and written after the lake it came from is dropped.
    #[tokio::test]
    async fn a_table_outlives_the_lake_it_came_from() {
        let (lake, store) = lake_with_table().await;
        let table = lake.table("iot.r").await.unwrap();
        let inner = Arc::downgrade(&lake.inner);
        drop(lake);
        let (next, _) = table.append(&[batch(&[(T0 + 1, 1, 2.0)])], AppendOptions::default()).await.unwrap();
        assert_eq!(table.refresh().await.unwrap().version(), next.version());
        assert!(answer(&Session::new(next.lake().clone()), COUNT).await.unwrap().contains("| 2 |"));
        drop((table, next));
        assert_freed(inner, &store).await;
    }
}
