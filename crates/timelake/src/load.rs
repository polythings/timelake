//! Staged loads (spec 15): history that arrives in many parts, published in one commit.
//!
//! [`Load::add`] writes the rows of a part to data files in the table's final layout, sorted and split by time, and then
//! one object that names them. No snapshot refers to them, so nobody sees them, and live appends don't meet them.
//! [`Load::publish`] merges the files of each time partition into one, and commits them all under the load's id. What a
//! process did before it stopped is in the store, so the next one goes on from there, and a load that is run again adds
//! nothing.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use chrono::{DateTime, Utc};
use futures::{FutureExt, StreamExt, TryStreamExt};
use iceberg::spec::{
    DataFile, ManifestStatus, Operation, deserialize_data_file_from_json, serialize_data_file_to_json,
};
use serde::{Deserialize, Serialize};
use timelake_format::batch_ids::{BatchId, Named};
use timelake_format::layout::ingest_dir;
use timelake_format::rows::{latest_of_sorted, merge_latest, sort_and_split};

use crate::commit::{Change, Outcome, commit_unless, operations_since, rows_writable};
use crate::error::{Error, Result};
use crate::maintain::{MaintainOptions, MaintainReport};
use crate::rollup::RollupRefresh;
use crate::storage::Uploads;
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;

mod conflict;
mod merge;

pub use conflict::OnConflict;
use conflict::{Known, Loaded, in_unit_of, times};
use merge::Job;

/// How many small objects of a load are read or merged at once.
const CONCURRENCY: usize = 16;
/// How often the files to publish are made for the table as it is now, if others change it in between in a way that
/// matters: with a commit of rows that can have the same series and time.
const MAX_ROUNDS: usize = 100;

/// A load of history into a table: rows added in parts, which readers see all at once. See [`Table::load`].
#[derive(Clone, Debug)]
pub struct Load {
    table: Table,
    id: String,
    /// Where its state is.
    dir: String,
    /// Whether an earlier run published it.
    published: bool,
    on_conflict: OnConflict,
    /// The objects of the parts that this handle and its clones added or found there. Publishing without one of them would
    /// lose its rows.
    seen: Arc<Mutex<BTreeSet<String>>>,
}

/// A load that isn't published, or whose publishing hasn't come to its end. See [`Table::loads`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LoadInfo {
    /// Its id.
    pub id: String,
    /// How many parts it has.
    pub parts: usize,
    /// The rows of its parts.
    pub rows: u64,
    /// The size of their data files.
    pub bytes: u64,
    /// When its first part was added.
    pub begun_at: DateTime<Utc>,
    /// When its last part was added.
    pub added_at: DateTime<Utc>,
    /// Publishing has begun: only [`Load::publish`] can end it.
    pub publishing: bool,
}

/// What [`Load::add`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Added {
    /// Rows in the part, without those that a later row of it replaces: 0 if the load had the part.
    pub rows: u64,
    /// Data files written.
    pub files: usize,
    /// Their size.
    pub bytes: u64,
    /// The load had the part already, and nothing was written.
    pub duplicate: bool,
}

/// What [`Load::publish`] did.
#[derive(Clone, Debug, Default)]
pub struct Published {
    /// Rows committed: 0 if an earlier run published the load.
    pub rows: u64,
    /// Data files committed.
    pub files: usize,
    /// Their size.
    pub bytes: u64,
    /// An earlier run published the load.
    pub duplicate: bool,
    /// Data files of parts that were merged, with others or against the table's rows.
    pub files_merged: usize,
    /// Rows of the parts that aren't in the table, since a later part, or the table with [`OnConflict::Existing`], has one
    /// with the same series and time.
    pub rows_left_out: u64,
    /// The time until the commit was done.
    pub commit: Duration,
    /// The refresh of the table's rollups after the commit.
    pub rollups: MaintainReport,
}

/// The object that says that a part is there.
#[derive(Debug, Serialize, Deserialize)]
struct Part {
    /// The load's id.
    load: String,
    name: String,
    /// When it was added (µs since the epoch): of rows with the same key, those of a later part count.
    added_at: i64,
    /// Its rows, and the size of its data files.
    rows: u64,
    bytes: u64,
    spec_id: i32,
    /// Its data files, as Iceberg writes them in JSON.
    files: Vec<String>,
    /// The object with the newest row of each series, if the table has a time column.
    latest: Option<String>,
}

/// The end of a load: once there is one, it takes no more parts.
#[derive(Debug, Serialize, Deserialize)]
struct Plan {
    /// What is published, or `None` if the load is discarded.
    publish: Option<Publish>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Publish {
    /// The URIs of the parts' objects.
    parts: Vec<String>,
    on_conflict: OnConflict,
}

/// The parts of a plan, read.
struct Staged {
    parts: Vec<Part>,
    /// The data files of each time partition, oldest part first.
    files: BTreeMap<Option<i32>, Vec<DataFile>>,
}

/// What publishing commits of a time partition.
struct Merged {
    files: Vec<DataFile>,
    /// Whether publishing wrote `files`. Otherwise they are the load's.
    written: bool,
    /// The paths of the table's files whose rows were respected.
    respected: HashSet<String>,
    /// The oldest and newest time of the loaded rows, and the insertion time that they got.
    inserted: Option<((i64, i64), i64)>,
}

impl Table {
    /// Begins the load `id` into this table, or goes on with it. Any number of processes can add parts at once.
    ///
    /// The table knows the id of a published load as long as other batch ids (`batch-id-retention`). Until then, the same
    /// load run again adds nothing.
    pub async fn load(&self, id: &str) -> Result<Load> {
        if id.is_empty() {
            return Err(Error::Invalid("a load needs an id".into()));
        }
        if !self.lake().storage().can_list() {
            return Err(Error::Invalid(format!("{}: a load needs a store that can list its objects", self.name())));
        }
        let table = self.refresh().await?;
        rows_writable(&table)?;
        let published = table.find_batches(&[batch_id(id)]).await?.contains_key(&batch_id(id));
        // A folder that dropping the table knows as one of Timelake's. Another table of this name has another one.
        let dir = ingest_dir(table.location(), &name_of(id), "load", table.metadata().uuid());
        let (on_conflict, seen) = (OnConflict::default(), Arc::default());
        Ok(Load { table, id: id.to_owned(), dir, published, on_conflict, seen })
    }

    /// The loads into this table that aren't published, the one that got a part last at the end.
    ///
    /// Their files stay until someone publishes or discards them ([`Load::discard`], [`Table::discard_loads`]).
    pub async fn loads(&self) -> Result<Vec<LoadInfo>> {
        // The folders of a table that had this location before have another id.
        let of_this_table = format!("/load/{}/", self.metadata().uuid());
        let objects = self.lake().storage().list(&format!("{}/ingest", self.location())).await?;
        let mut loads: BTreeMap<String, (Vec<String>, bool)> = BTreeMap::new();
        for object in objects {
            let Some((dir, rest)) = object.uri.split_once(&of_this_table) else { continue };
            let load = loads.entry(dir.to_owned()).or_default();
            if rest.starts_with("parts/") {
                load.0.push(object.uri);
            } else if rest.starts_with("publish/") {
                load.1 = true;
            }
        }
        let mut infos = vec![];
        for (parts, publishing) in loads.into_values() {
            infos.extend(LoadInfo::of(&read_parts(self, &parts).await?, publishing));
        }
        infos.sort_by_key(|load| load.added_at);
        Ok(infos)
    }

    /// Discards the loads that got no part for `idle`, and returns them. Those whose publishing has begun stay: running
    /// them again ends it.
    pub async fn discard_loads(&self, idle: Duration) -> Result<Vec<LoadInfo>> {
        let before = Utc::now() - chrono::TimeDelta::from_std(idle).unwrap_or(chrono::TimeDelta::MAX);
        let mut discarded = vec![];
        for load in self.loads().await? {
            if !load.publishing && load.added_at <= before {
                self.load(&load.id).await?.discard().await?;
                discarded.push(load);
            }
        }
        Ok(discarded)
    }
}

impl LoadInfo {
    /// Of a load with `parts`, the oldest first. `None` if it has none.
    fn of(parts: &[Part], publishing: bool) -> Option<Self> {
        let (first, last) = (parts.first()?, parts.last()?);
        let at = |part: &Part| DateTime::from_timestamp_micros(part.added_at).unwrap_or_default();
        Some(Self {
            id: first.load.clone(),
            parts: parts.len(),
            rows: parts.iter().map(|part| part.rows).sum(),
            bytes: parts.iter().map(|part| part.bytes).sum(),
            begun_at: at(first),
            added_at: at(last),
            publishing,
        })
    }
}

/// The batch id that the commit of the load `id` has.
fn batch_id(id: &str) -> String {
    format!("load:{id}")
}

/// A name for an object that stands for `id`, which can have any characters.
fn name_of(id: &str) -> String {
    blake3::hash(id.as_bytes()).to_hex()[..32].to_owned()
}

impl Load {
    /// The table that it goes into, as it was when the load was opened.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Its id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Whether an earlier run published it: there is nothing left to do then.
    pub fn is_published(&self) -> bool {
        self.published
    }

    /// The same load, with a choice of the row that counts if the table has one with the same series and time.
    #[must_use]
    pub fn on_conflict(mut self, on_conflict: OnConflict) -> Self {
        self.on_conflict = on_conflict;
        self
    }

    /// The names of the parts that it has.
    pub async fn parts(&self) -> Result<HashSet<String>> {
        Ok(self.read_parts(&self.staged_uris().await?).await?.into_iter().map(|part| part.name).collect())
    }

    /// Adds rows as the part `name`. If the load has a part of that name, nothing is written: a run that goes on after an
    /// earlier one has to give the same rows the same name.
    pub async fn add(&self, name: &str, batches: &[RecordBatch]) -> Result<Added> {
        let (storage, uri) = (self.table.lake().storage(), self.part_uri(name));
        if self.published || storage.exists(&uri).await? {
            self.still_open(Some(&uri)).await?;
            self.has_seen(&uri);
            return Ok(Added { duplicate: true, ..Added::default() });
        }
        self.still_open(None).await?;
        let now = chrono::Utc::now().timestamp_micros();
        let (schema, contract) = (self.table.schema(), self.table.contract());
        let partitions = sort_and_split(&schema, contract, batches, now)?;
        let latest = latest_of_sorted(&schema, contract, &partitions)?;
        let uploads = Uploads::default();
        let written = async {
            let files = self.table.write_partitions(partitions, &uploads).await?;
            let latest = latest.map(|rows| Ok::<_, Error>((self.latest_uri(), timelake_format::lvi::encode(&rows)?)));
            let latest = latest.transpose()?;
            if let Some((uri, rows)) = &latest {
                uploads.put(storage, uri, rows.clone().into())?;
            }
            uploads.send().await?;
            Ok::<_, Error>((files, latest.map(|(uri, _)| uri)))
        }
        .await;
        let (files, latest) = match written {
            Ok(written) => written,
            Err(e) => {
                uploads.abort().await;
                return Err(e);
            }
        };
        let added = Added {
            rows: files.iter().map(DataFile::record_count).sum(),
            files: files.len(),
            bytes: files.iter().map(DataFile::file_size_in_bytes).sum(),
            duplicate: false,
        };
        let mut own: Vec<_> = files.iter().map(|file| file.file_path().to_owned()).collect();
        own.extend(latest.clone());
        let part = self.describe(name, now, &added, files, latest)?;
        if !storage.write_if_absent(&uri, serde_json::to_vec(&part)?.into()).await? {
            // Another process added it meanwhile.
            storage.delete_many(own).await?;
            self.has_seen(&uri);
            return Ok(Added { duplicate: true, ..Added::default() });
        }
        if let Err(e) = self.still_open(Some(&uri)).await {
            own.push(uri);
            storage.delete_many(own).await?;
            return Err(e);
        }
        self.has_seen(&uri);
        Ok(added)
    }

    fn has_seen(&self, part: &str) {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner).insert(part.to_owned());
    }

    /// Publishes the parts that the load has, in one commit, and brings the table's rollups up to date. Afterwards nothing
    /// can be added. If this fails or is stopped, it can be called again, by any process.
    ///
    /// The commit does no compaction. Its files are sorted, one per time partition up to the target size.
    pub async fn publish(&self) -> Result<(Table, Published)> {
        let started = Instant::now();
        let mut out = Published { duplicate: self.published, ..Published::default() };
        let mut table = self.table.refresh().await?;
        let plan = if self.published {
            self.read_plan().await?.and_then(|plan| plan.publish)
        } else {
            Some(self.close().await?)
        };
        let staged = match plan {
            // Parts can be missing if an earlier run that published the load stopped while it cleaned up.
            Some(plan) if self.published => self.read_what_is_left(&plan.parts).await?,
            Some(plan) => self.read(&plan.parts).await?,
            None => Staged { parts: vec![], files: BTreeMap::new() },
        };
        if !self.published && !staged.files.is_empty() {
            table = self.commit(table, &staged, &mut out).await?;
        }
        out.commit = started.elapsed();
        let refresh = MaintainOptions {
            compact: false,
            retention: false,
            expire: false,
            index: false,
            rollups: RollupRefresh::Always,
            ..MaintainOptions::default()
        };
        (table, out.rollups) = table.maintain(refresh).await?;
        self.clean_up(&table, &staged).await?;
        Ok((table, out))
    }

    /// Deletes what the load has written, unless publishing it has begun. A run that still adds parts gets an error, at the
    /// latest when it publishes.
    pub async fn discard(&self) -> Result<()> {
        let storage = self.table.lake().storage();
        let end = serde_json::to_vec(&Plan { publish: None })?;
        if !storage.write_if_absent(&self.plan_uri(), end.into()).await?
            && self.read_plan().await?.is_some_and(|plan| plan.publish.is_some())
        {
            return Err(self.takes_no_parts("published"));
        }
        let parts = self.read_parts(&self.staged_uris().await?).await?;
        let files = parts.iter().map(|part| self.data_files(part)).collect::<Result<Vec<_>>>()?;
        storage.delete_many(files.iter().flatten().map(|file| file.file_path().to_owned()).collect()).await?;
        self.delete_state().await
    }

    fn part_uri(&self, name: &str) -> String {
        format!("{}/{}/v1.json", self.parts_dir(), name_of(name))
    }

    fn latest_uri(&self) -> String {
        format!("{}/latest/{}/v1.parquet", self.dir, uuid::Uuid::now_v7())
    }

    /// What publishing begins with: from then on, the load has the parts that it names.
    fn plan_uri(&self) -> String {
        format!("{}/publish/v1.json", self.dir)
    }

    fn parts_dir(&self) -> String {
        format!("{}/parts", self.dir)
    }

    fn describe(
        &self,
        name: &str,
        added_at: i64,
        added: &Added,
        files: Vec<DataFile>,
        latest: Option<String>,
    ) -> Result<Part> {
        let metadata = self.table.metadata();
        let partition = metadata.default_partition_type();
        let json = |file| Ok(serialize_data_file_to_json(file, partition, metadata.format_version())?);
        Ok(Part {
            load: self.id.clone(),
            name: name.to_owned(),
            added_at,
            rows: added.rows,
            bytes: added.bytes,
            spec_id: metadata.default_partition_spec_id(),
            files: files.into_iter().map(json).collect::<Result<_>>()?,
            latest,
        })
    }

    /// An error if the load has ended, unless what is published has the part `uri`.
    async fn still_open(&self, uri: Option<&String>) -> Result<()> {
        match self.read_plan().await? {
            None => Ok(()),
            Some(Plan { publish: Some(plan) }) if uri.is_some_and(|uri| plan.parts.contains(uri)) => Ok(()),
            Some(Plan { publish: Some(_) }) => Err(self.takes_no_parts("published")),
            Some(Plan { publish: None }) => Err(self.takes_no_parts("discarded")),
        }
    }

    fn takes_no_parts(&self, ends: &str) -> Error {
        let (id, table) = (&self.id, self.table.name());
        Error::Conflict(format!("load {id:?} into {table} is being {ends} and takes no more parts"))
    }

    async fn read_plan(&self) -> Result<Option<Plan>> {
        let plan = self.table.lake().storage().read_opt(&self.plan_uri()).await?;
        Ok(plan.map(|plan| serde_json::from_slice(&plan)).transpose()?)
    }

    /// Says which parts are published: those that are there now, unless an earlier run has said it.
    async fn close(&self) -> Result<Publish> {
        if self.read_plan().await?.is_none() {
            let publish = Publish { parts: self.staged_uris().await?, on_conflict: self.on_conflict };
            let there: BTreeSet<_> = publish.parts.iter().cloned().collect();
            let gone = self.seen.lock().unwrap_or_else(PoisonError::into_inner).difference(&there).count();
            if gone > 0 {
                return Err(Error::Conflict(format!(
                    "load {:?} into {} lacks {gone} of the parts that were added to it: it was discarded or published",
                    self.id,
                    self.table.name()
                )));
            }
            let plan = Plan { publish: Some(publish) };
            let uri = self.plan_uri();
            if self.table.lake().storage().write_if_absent(&uri, serde_json::to_vec(&plan)?.into()).await?
                && let Some(publish) = plan.publish
            {
                return Ok(publish);
            }
        }
        let plan = self.read_plan().await?;
        let plan = plan.ok_or_else(|| Error::Conflict(format!("load {:?} was published meanwhile", self.id)))?;
        let plan = plan.publish.ok_or_else(|| self.takes_no_parts("discarded"))?;
        if plan.on_conflict != self.on_conflict {
            return Err(Error::Conflict(format!(
                "publishing load {:?} into {} was begun with on-conflict {}, not {}",
                self.id,
                self.table.name(),
                plan.on_conflict,
                self.on_conflict
            )));
        }
        Ok(plan)
    }

    /// The objects of the load.
    async fn listed(&self) -> Result<Vec<String>> {
        Ok(self.table.lake().storage().list(&self.dir).await?.into_iter().map(|object| object.uri).collect())
    }

    /// The objects that stand for parts.
    async fn staged_uris(&self) -> Result<Vec<String>> {
        let parts = self.table.lake().storage().list(&self.parts_dir()).await?;
        let mut parts: Vec<_> = parts.into_iter().map(|object| object.uri).collect();
        parts.sort_unstable();
        Ok(parts)
    }

    /// The parts at `uris`, in the order in which they were added.
    async fn read_parts(&self, uris: &[String]) -> Result<Vec<Part>> {
        read_parts(&self.table, uris).await
    }

    async fn read(&self, uris: &[String]) -> Result<Staged> {
        let staged = self.read_what_is_left(uris).await?;
        if staged.parts.len() < uris.len() {
            return Err(Error::Conflict(format!(
                "load {:?} into {} lacks {} of its {} parts: it was published before, or its objects were deleted",
                self.id,
                self.table.name(),
                uris.len() - staged.parts.len(),
                uris.len()
            )));
        }
        Ok(staged)
    }

    async fn read_what_is_left(&self, uris: &[String]) -> Result<Staged> {
        let parts = self.read_parts(uris).await?;
        let mut files: BTreeMap<Option<i32>, Vec<DataFile>> = BTreeMap::new();
        for part in &parts {
            for file in self.data_files(part)? {
                files.entry(file_partition(&file)).or_default().push(file);
            }
        }
        Ok(Staged { parts, files })
    }

    fn data_files(&self, part: &Part) -> Result<Vec<DataFile>> {
        let (metadata, name) = (self.table.metadata(), self.table.name());
        let schema = metadata.current_schema();
        let spec = metadata.partition_spec_by_id(part.spec_id);
        let spec =
            spec.ok_or_else(|| Error::Conflict(format!("{name}: its partitions have changed since the load")))?;
        let partition = spec.partition_type(schema)?;
        let read = |json: &String| Ok(deserialize_data_file_from_json(json, part.spec_id, &partition, schema)?);
        part.files.iter().map(read).collect()
    }

    /// Commits the files of the parts, those of a partition merged into one.
    async fn commit(&self, mut table: Table, staged: &Staged, out: &mut Published) -> Result<Table> {
        self.files_are_there(staged).await?;
        let latest = self.latest(&staged.parts).await?;
        let mut merged = BTreeMap::new();
        let committed = self.commit_merged(&mut table, staged, latest, &mut merged).await;
        let committed = committed.inspect(|info| out.duplicate = info.duplicate);
        if !matches!(&committed, Ok(info) if !info.duplicate) && !matches!(committed, Err(Error::CommitUnknown(_))) {
            merge::delete(&table, written(&merged)).await;
        }
        committed?;
        if !out.duplicate {
            for file in merged.values().flat_map(|merged| &merged.files) {
                out.files += 1;
                out.rows += file.record_count();
                out.bytes += file.file_size_in_bytes();
            }
            out.files_merged = merged.iter().filter(|(_, m)| m.written).map(|(p, _)| staged.files[p].len()).sum();
            out.rows_left_out = staged.parts.iter().map(|part| part.rows).sum::<u64>().saturating_sub(out.rows);
        }
        Ok(table)
    }

    /// Makes the files for the newest version of `table` and commits them, again if its rows change in a way that
    /// matters. `merged` has the files of the last time.
    async fn commit_merged(
        &self,
        table: &mut Table,
        staged: &Staged,
        latest: Option<RecordBatch>,
        merged: &mut BTreeMap<Option<i32>, Merged>,
    ) -> Result<crate::CommitInfo> {
        let loaded: BTreeMap<_, _> = staged.files.iter().map(|(p, files)| (*p, Loaded::new(table, files))).collect();
        let batch = BatchId { id: batch_id(&self.id), number: None };
        let named = Named::new(std::slice::from_ref(&batch), table.location(), uuid::Uuid::new_v4())?;
        let props: HashMap<_, _> = named.properties.into_iter().collect();
        for _ in 0..MAX_ROUNDS {
            let loaded_rows = latest.as_ref().map(RecordBatch::num_rows);
            let latest = self.prepare(table, staged, &loaded, latest.as_ref(), merged).await?;
            let left_out = latest.as_ref().map(RecordBatch::num_rows) != loaded_rows;
            let files = merged.values().flat_map(|merged| merged.files.iter().cloned()).collect();
            let change = Change::Append { files, latest, batch_ids: vec![batch.clone()] };
            let (base, loaded, respected) = (&*table, &loaded, &*merged);
            let is_outdated = |newest: Table| {
                // The index lacks rows that the table's newest ones beat, which can be gone.
                let lacks = left_out && has_other_changes(base, &newest);
                async move { Ok(lacks || self.is_outdated(base, &newest, loaded, respected).await?) }.boxed()
            };
            match commit_unless(base, &change, &props, &is_outdated).await? {
                Outcome::Committed(committed, info) => {
                    *table = committed;
                    return Ok(info);
                }
                Outcome::Outdated(newest) => {
                    if has_other_changes(table, &newest) {
                        // Rows that were respected can be gone.
                        let again: Vec<_> =
                            merged.iter().filter(|(_, m)| !m.respected.is_empty()).map(|(p, _)| *p).collect();
                        let again: BTreeMap<_, _> =
                            again.into_iter().filter_map(|p| merged.remove(&p).map(|m| (p, m))).collect();
                        merge::delete(table, written(&again)).await;
                    }
                    *table = newest;
                }
            }
        }
        Err(Error::Conflict(format!(
            "load {:?} into {}: others kept on writing rows of the same times",
            self.id,
            self.table.name()
        )))
    }

    /// Whether files made for `base` can't be committed to `newest`: a row that arrived since can have the same series and
    /// time as a loaded one, and lose against it.
    async fn is_outdated(
        &self,
        base: &Table,
        newest: &Table,
        loaded: &BTreeMap<Option<i32>, Loaded>,
        merged: &BTreeMap<Option<i32>, Merged>,
    ) -> Result<bool> {
        if self.on_conflict == OnConflict::Loaded || !base.contract().dedup {
            return Ok(false);
        }
        if operations_since(base, newest).is_some_and(|since| since.iter().all(|o| *o == Operation::Replace)) {
            return Ok(false);
        }
        if has_other_changes(base, newest) && merged.values().any(|merged| !merged.respected.is_empty()) {
            return Ok(true);
        }
        for (partition, loaded) in loaded {
            let conflicts = loaded.conflicts(newest, self.on_conflict).await?;
            let respected = &merged[partition].respected;
            if conflicts.iter().any(|file| !respected.contains(file.data_file.file_path())) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Makes the files to commit to `table` of the partitions whose files in `merged` don't respect its rows, and returns
    /// the newest row of each series that has its newest row in the load.
    async fn prepare(
        &self,
        table: &Table,
        staged: &Staged,
        loaded: &BTreeMap<Option<i32>, Loaded>,
        latest: Option<&RecordBatch>,
        merged: &mut BTreeMap<Option<i32>, Merged>,
    ) -> Result<Option<RecordBatch>> {
        let contract = table.contract();
        let compared = contract.dedup && contract.time_column.is_some();
        let known = Arc::new(Known::new(table, latest.filter(|_| compared)).await?);
        let now =
            contract.ingest_time_column.as_ref().map(|column| in_unit_of(table, column, Utc::now().timestamp_micros()));
        let now = now.transpose()?.unwrap_or_default();
        let (mut jobs, mut made) = (vec![], vec![]);
        for (partition, files) in &staged.files {
            let loaded = &loaded[partition];
            let mut conflicts = if compared { loaded.conflicts(table, self.on_conflict).await? } else { vec![] };
            let respected: HashSet<_> = conflicts.iter().map(|file| file.data_file.file_path().to_owned()).collect();
            let series = known.since(loaded.times.0);
            if series.is_empty() {
                conflicts.clear();
            }
            if let Some(before) = merged.get_mut(partition)
                && (conflicts.is_empty()
                    || self.on_conflict == OnConflict::Loaded
                    || respected.is_subset(&before.respected))
            {
                before.respected.extend(respected);
                continue;
            }
            let inserted = match self.on_conflict {
                OnConflict::Loaded => Loaded::inserted_after(table, &std::mem::take(&mut conflicts), now),
                OnConflict::Existing => None,
            };
            let written = files.len() > 1 || !conflicts.is_empty() || inserted.is_some();
            let inserted_at = inserted.map(|at| (loaded.times, at));
            if written {
                let (partition, files, series) = (*partition, files.clone(), Arc::new(series));
                jobs.push(Job { partition, files, existing: conflicts, series, inserted });
            }
            let files = if written { vec![] } else { files.clone() };
            made.push((*partition, Merged { files, written, respected, inserted: inserted_at }));
        }
        let uploads = Uploads::default();
        let files = merge::run(table, &known, jobs, &uploads).await?;
        if let Err(e) = uploads.send().await {
            uploads.abort().await;
            merge::delete(table, files.iter().flatten()).await;
            return Err(e);
        }
        let mut files = files.into_iter();
        let mut replaced = BTreeMap::new();
        for (partition, mut new) in made {
            if new.written {
                new.files = files.next().unwrap_or_default();
            }
            replaced.extend(merged.insert(partition, new).map(|old| (partition, old)));
        }
        merge::delete(table, written(&replaced)).await;
        let Some(latest) = latest else { return Ok(None) };
        match (self.on_conflict, &contract.ingest_time_column) {
            _ if !compared => Ok(Some(latest.clone())),
            (OnConflict::Existing, _) => known.newer(table, latest).map(Some),
            (OnConflict::Loaded, None) => Ok(Some(latest.clone())),
            (OnConflict::Loaded, Some(column)) => {
                let stamps: Vec<_> = merged.values().filter_map(|merged| merged.inserted).collect();
                merge::restamp(latest, &times(table, latest)?, column, &stamps).map(Some)
            }
        }
    }

    /// An error if a file that is committed as it is has been deleted, by a program that removes orphan files: nothing but
    /// the load names it. Those that are merged are read.
    async fn files_are_there(&self, staged: &Staged) -> Result<()> {
        let storage = self.table.lake().storage();
        let single = staged.files.values().filter(|files| files.len() == 1).flatten();
        let checks: Vec<_> = single
            .map(|file| async move {
                match storage.check_exists(file.file_path()).await {
                    Ok(true) => Ok(()),
                    Ok(false) => {
                        Err(Error::Conflict(format!("load {:?}: its file {} was deleted", self.id, file.file_path())))
                    }
                    Err(e) => Err(e),
                }
            })
            .collect();
        futures::stream::iter(checks).buffered(CONCURRENCY).try_collect().await
    }

    /// The newest row of each series in `parts`.
    async fn latest(&self, parts: &[Part]) -> Result<Option<RecordBatch>> {
        let storage = self.table.lake().storage();
        let read = parts
            .iter()
            .filter_map(|part| part.latest.clone())
            .map(|uri| async move { Ok::<_, Error>(timelake_format::lvi::decode(storage.read(&uri).await?)?) });
        let read: Vec<_> = read.collect();
        let rows: Vec<_> = futures::stream::iter(read).buffered(CONCURRENCY).try_collect().await?;
        let schema = self.table.schema();
        let rows = rows.iter().map(|rows| timelake_format::lvi::fit(rows, &schema)).collect::<Result<Vec<_>, _>>()?;
        Ok(merge_latest(&schema, self.table.contract(), &rows)?)
    }

    /// The load's own files that its commit didn't add, going by the snapshot in `table`. The others are the table's: also
    /// if it has replaced them since, a snapshot can refer to them, and expiry deletes them.
    async fn not_committed(&self, table: &Table, staged: &Staged) -> Result<Vec<String>> {
        // Files that share a partition were merged.
        let (single, several): (Vec<_>, Vec<_>) = staged.files.values().partition(|files| files.len() == 1);
        let mut paths: Vec<_> = several.into_iter().flatten().map(|file| file.file_path().to_owned()).collect();
        if single.is_empty() {
            return Ok(paths);
        }
        let id = batch_id(&self.id);
        let snapshot = table.find_batches(std::slice::from_ref(&id)).await?.remove(&id).flatten();
        // Without the snapshot, nothing tells which ones they are.
        if let Some(snapshot) = snapshot.and_then(|id| table.metadata().snapshot_by_id(id)) {
            let files = table.files_at(snapshot).await?;
            let committed: HashSet<_> = files.iter().map(|file| file.data_file.file_path()).collect();
            let single = single.into_iter().flatten().map(DataFile::file_path);
            paths.extend(single.filter(|path| !committed.contains(path)).map(str::to_owned));
        }
        Ok(paths)
    }

    /// Deletes the state of the published load, and those of its files that the table never had.
    async fn clean_up(&self, table: &Table, staged: &Staged) -> Result<()> {
        self.table.lake().storage().delete_many(self.not_committed(table, staged).await?).await?;
        self.delete_state().await
    }

    /// Deletes the state, the object that ends the load last: as long as it is there and parts are missing, nobody
    /// publishes what is left.
    async fn delete_state(&self) -> Result<()> {
        let storage = self.table.lake().storage();
        let plan = self.plan_uri();
        storage.delete_many(self.listed().await?.into_iter().filter(|uri| *uri != plan).collect()).await?;
        storage.delete_many(vec![plan]).await?;
        Ok(())
    }
}

/// The parts at `uris`, in the order in which they were added.
async fn read_parts(table: &Table, uris: &[String]) -> Result<Vec<Part>> {
    let storage = table.lake().storage();
    let read = |uri: &String| {
        let uri = uri.clone();
        async move {
            let Some(part) = storage.read_opt(&uri).await? else { return Ok(None) };
            Ok::<Option<Part>, Error>(Some(serde_json::from_slice(&part)?))
        }
    };
    let parts: Vec<_> = uris.iter().map(read).collect();
    let parts: Vec<_> = futures::stream::iter(parts).buffered(CONCURRENCY).try_collect().await?;
    let mut parts: Vec<_> = parts.into_iter().flatten().collect();
    parts.sort_by(|a, b| (a.added_at, &a.name).cmp(&(b.added_at, &b.name)));
    Ok(parts)
}

/// The files of `merged` that publishing wrote.
fn written(merged: &BTreeMap<Option<i32>, Merged>) -> impl Iterator<Item = &DataFile> {
    merged.values().filter(|merged| merged.written).flat_map(|merged| &merged.files)
}

/// Whether something else than appends and compactions led from `before` to `now`: rows can be gone.
fn has_other_changes(before: &Table, now: &Table) -> bool {
    let known = |o: &Operation| matches!(o, Operation::Append | Operation::Replace);
    operations_since(before, now).is_none_or(|since| !since.iter().all(known))
}

/// `files` as a merge takes them: of rows with the same key and insertion time, those of the later file count.
fn in_order(files: &[DataFile]) -> Vec<LiveEntry> {
    let entry = |(sequence, file): (i64, &DataFile)| LiveEntry {
        status: ManifestStatus::Added,
        data_file: Arc::new(file.clone()),
        snapshot_id: 0,
        sequence_number: sequence,
        file_sequence_number: sequence,
    };
    (1..).zip(files).map(entry).collect()
}

#[cfg(test)]
mod tests;
