//! Staged loads (spec 15): history that arrives in many parts, published in one commit.
//!
//! [`Load::add`] writes the rows of a part to data files in the table's final layout, sorted and split by time, and then
//! one object that names them. No snapshot refers to them, so nobody sees them, and live appends don't meet them.
//! [`Load::publish`] merges the files of each time partition into one, and commits them all under the load's id. What a
//! process did before it stopped is in the store, so the next one goes on from there, and a load that is run again adds
//! nothing.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use futures::{StreamExt, TryStreamExt};
use iceberg::spec::{DataFile, ManifestStatus, deserialize_data_file_from_json, serialize_data_file_to_json};
use serde::{Deserialize, Serialize};
use timelake_format::batch_ids::{BatchId, Named};
use timelake_format::layout::ingest_dir;
use timelake_format::maintain::MAX_MERGE_INPUTS;
use timelake_format::rows::{latest_of_sorted, merge_latest, sort_and_split};

use crate::commit::{Change, commit, rows_writable};
use crate::error::{Error, Result};
use crate::maintain::{MaintainOptions, MaintainReport, merge_files};
use crate::rollup::RollupRefresh;
use crate::storage::Uploads;
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;

/// How many small objects of a load are read or merged at once.
const CONCURRENCY: usize = 16;

/// A load of history into a table: rows added in parts, which readers see all at once. See [`Table::load`].
#[derive(Clone, Debug)]
pub struct Load {
    table: Table,
    id: String,
    /// Where its state is.
    dir: String,
    /// Whether an earlier run published it.
    published: bool,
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
    /// Data files of parts that were merged with others.
    pub files_merged: usize,
    /// The time until the commit was done.
    pub commit: Duration,
    /// The refresh of the table's rollups after the commit.
    pub rollups: MaintainReport,
}

/// The object that says that a part is there.
#[derive(Debug, Serialize, Deserialize)]
struct Part {
    name: String,
    /// When it was added (µs since the epoch): of rows with the same key, those of a later part count.
    added_at: i64,
    spec_id: i32,
    /// Its data files, as Iceberg writes them in JSON.
    files: Vec<String>,
    /// The object with the newest row of each series, if the table has a time column.
    latest: Option<String>,
}

/// The parts that are published, by the URIs of their objects.
#[derive(Debug, Serialize, Deserialize)]
struct Plan {
    parts: Vec<String>,
}

/// The parts of a plan, read.
struct Staged {
    parts: Vec<Part>,
    /// The data files of each time partition, oldest part first.
    files: BTreeMap<Option<i32>, Vec<DataFile>>,
}

impl Staged {
    /// The paths of the files that publishing merges, and that no commit refers to.
    fn merged(&self) -> Vec<String> {
        let several = self.files.values().filter(|files| files.len() > 1);
        several.flatten().map(|file| file.file_path().to_owned()).collect()
    }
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
        Ok(Load { table, id: id.to_owned(), dir, published })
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
    /// Its id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Whether an earlier run published it: there is nothing left to do then.
    pub fn is_published(&self) -> bool {
        self.published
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
        let part = self.describe(name, now, files, latest)?;
        if !storage.write_if_absent(&uri, serde_json::to_vec(&part)?.into()).await? {
            // Another process added it meanwhile.
            storage.delete_many(own).await?;
            return Ok(Added { duplicate: true, ..Added::default() });
        }
        if let Err(e) = self.still_open(Some(&uri)).await {
            own.push(uri);
            storage.delete_many(own).await?;
            return Err(e);
        }
        Ok(added)
    }

    /// Publishes the parts that the load has, in one commit, and brings the table's rollups up to date. Afterwards nothing
    /// can be added. If this fails or is stopped, it can be called again, by any process.
    ///
    /// The commit does no compaction. Its files are sorted, one per time partition up to the target size.
    pub async fn publish(&self) -> Result<(Table, Published)> {
        let started = Instant::now();
        let mut out = Published { duplicate: self.published, ..Published::default() };
        let mut table = self.table.clone();
        let plan = if self.published { self.read_plan().await? } else { Some(self.close().await?) };
        let staged = match plan {
            // Parts can be missing if an earlier run that published the load stopped while it cleaned up.
            Some(plan) if self.published => self.read_what_is_left(&plan).await?,
            Some(plan) => self.read(&plan).await?,
            None => Staged { parts: vec![], files: BTreeMap::new() },
        };
        if !self.published && !staged.files.is_empty() {
            table = self.commit(&staged, &mut out).await?;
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
        self.clean_up(&staged).await?;
        Ok((table, out))
    }

    /// Deletes what the load has written, unless publishing it has begun.
    pub async fn discard(&self) -> Result<()> {
        self.still_open(None).await?;
        let parts = self.read_parts(&self.staged_uris().await?).await?;
        let files = parts.iter().map(|part| self.data_files(part)).collect::<Result<Vec<_>>>()?;
        let mut paths: Vec<_> = files.iter().flatten().map(|file| file.file_path().to_owned()).collect();
        paths.extend(self.listed().await?);
        self.table.lake().storage().delete_many(paths).await?;
        Ok(())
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

    fn describe(&self, name: &str, added_at: i64, files: Vec<DataFile>, latest: Option<String>) -> Result<Part> {
        let metadata = self.table.metadata();
        let partition = metadata.default_partition_type();
        let json = |file| Ok(serialize_data_file_to_json(file, partition, metadata.format_version())?);
        Ok(Part {
            name: name.to_owned(),
            added_at,
            spec_id: metadata.default_partition_spec_id(),
            files: files.into_iter().map(json).collect::<Result<_>>()?,
            latest,
        })
    }

    /// An error if publishing has begun, unless it is with the part `uri`.
    async fn still_open(&self, uri: Option<&String>) -> Result<()> {
        match self.read_plan().await? {
            Some(plan) if uri.is_none_or(|uri| !plan.parts.contains(uri)) => Err(Error::Conflict(format!(
                "load {:?} into {} is being published and takes no more parts",
                self.id,
                self.table.name()
            ))),
            _ => Ok(()),
        }
    }

    async fn read_plan(&self) -> Result<Option<Plan>> {
        let plan = self.table.lake().storage().read_opt(&self.plan_uri()).await?;
        Ok(plan.map(|plan| serde_json::from_slice(&plan)).transpose()?)
    }

    /// Says which parts are published: those that are there now, unless an earlier run has said it.
    async fn close(&self) -> Result<Plan> {
        if let Some(plan) = self.read_plan().await? {
            return Ok(plan);
        }
        let plan = Plan { parts: self.staged_uris().await? };
        if self.table.lake().storage().write_if_absent(&self.plan_uri(), serde_json::to_vec(&plan)?.into()).await? {
            return Ok(plan);
        }
        let other = self.read_plan().await?;
        other.ok_or_else(|| Error::Conflict(format!("load {:?} was published meanwhile", self.id)))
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

    async fn read_part(&self, uri: &str) -> Result<Option<Part>> {
        let Some(part) = self.table.lake().storage().read_opt(uri).await? else { return Ok(None) };
        Ok(Some(serde_json::from_slice(&part)?))
    }

    /// The parts at `uris`, in the order in which they were added.
    async fn read_parts(&self, uris: &[String]) -> Result<Vec<Part>> {
        let parts: Vec<_> = uris.iter().map(|uri| self.read_part(uri)).collect();
        let parts: Vec<_> = futures::stream::iter(parts).buffered(CONCURRENCY).try_collect().await?;
        let mut parts: Vec<_> = parts.into_iter().flatten().collect();
        parts.sort_by(|a, b| (a.added_at, &a.name).cmp(&(b.added_at, &b.name)));
        Ok(parts)
    }

    async fn read(&self, plan: &Plan) -> Result<Staged> {
        let staged = self.read_what_is_left(plan).await?;
        if staged.parts.len() < plan.parts.len() {
            return Err(Error::Conflict(format!(
                "load {:?} into {} lacks {} of its {} parts: it was published before, or its objects were deleted",
                self.id,
                self.table.name(),
                plan.parts.len() - staged.parts.len(),
                plan.parts.len()
            )));
        }
        Ok(staged)
    }

    async fn read_what_is_left(&self, plan: &Plan) -> Result<Staged> {
        let parts = self.read_parts(&plan.parts).await?;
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
    async fn commit(&self, staged: &Staged, out: &mut Published) -> Result<Table> {
        let (table, storage) = (&self.table, self.table.lake().storage());
        self.files_are_there(staged).await?;
        let latest = self.latest(&staged.parts).await?;
        let (files, written) = merge(table, &staged.files).await?;
        out.files_merged = staged.merged().len();
        let batch = BatchId { id: batch_id(&self.id), number: None };
        let named = Named::new(std::slice::from_ref(&batch), table.location(), uuid::Uuid::new_v4())?;
        let (rows, bytes) =
            files.iter().fold((0, 0), |(rows, bytes), f| (rows + f.record_count(), bytes + f.file_size_in_bytes()));
        let count = files.len();
        let change = Change::Append { files, latest, batch_ids: vec![batch] };
        let committed = commit(table, change, named.properties.into_iter().collect(), Uploads::default()).await;
        if !matches!(&committed, Ok((_, info)) if !info.duplicate) && !matches!(committed, Err(Error::CommitUnknown(_)))
        {
            // Nothing refers to them: a failed cleanup only wastes space.
            let _ = storage.delete_many(written).await;
        }
        let (table, info) = committed?;
        out.duplicate = info.duplicate;
        if !info.duplicate {
            (out.rows, out.files, out.bytes) = (rows, count, bytes);
        }
        Ok(table)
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

    /// Deletes the state of the published load, and the files that were merged. The plan goes last: as long as it is there
    /// and parts are missing, nobody publishes what is left.
    async fn clean_up(&self, staged: &Staged) -> Result<()> {
        let storage = self.table.lake().storage();
        storage.delete_many(staged.merged()).await?;
        let plan = self.plan_uri();
        storage.delete_many(self.listed().await?.into_iter().filter(|uri| *uri != plan).collect()).await?;
        storage.delete_many(vec![plan]).await?;
        Ok(())
    }
}

/// Merges the files of each partition into one, up to the target size, in rounds if they are more than a merge takes.
/// Returns the files to commit, and the paths of all that it wrote.
async fn merge(
    table: &Table,
    partitions: &BTreeMap<Option<i32>, Vec<DataFile>>,
) -> Result<(Vec<DataFile>, Vec<String>)> {
    let mut left: BTreeMap<Option<i32>, Vec<DataFile>> = partitions.clone();
    let (mut done, mut written) = (vec![], vec![]);
    let uploads = Uploads::default();
    let merged = async {
        while !left.is_empty() {
            let (mut groups, mut places) = (vec![], vec![]);
            for (partition, files) in std::mem::take(&mut left) {
                if files.len() == 1 {
                    done.extend(files);
                    continue;
                }
                let last = files.len() <= MAX_MERGE_INPUTS;
                for files in files.chunks(MAX_MERGE_INPUTS) {
                    groups.push((partition, in_order(files)));
                    places.push((partition, last));
                }
            }
            let outputs = merge_files(table, &groups, &uploads).await?;
            uploads.send().await?;
            for ((partition, last), files) in places.into_iter().zip(outputs) {
                written.extend(files.iter().map(|file| file.file_path().to_owned()));
                if last { done.extend(files) } else { left.entry(partition).or_default().extend(files) }
            }
        }
        Ok::<_, Error>(())
    }
    .await;
    if let Err(e) = merged {
        uploads.abort().await;
        let _ = table.lake().storage().delete_many(written).await;
        return Err(e);
    }
    let used: HashSet<_> = done.iter().map(DataFile::file_path).collect();
    let unused = written.iter().filter(|path| !used.contains(path.as_str())).cloned().collect();
    table.lake().storage().delete_many(unused).await?;
    Ok((done, written))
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
