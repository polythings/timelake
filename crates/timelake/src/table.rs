use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use arrow::datatypes::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, ManifestContentType, ManifestFile,
    ManifestStatus, NestedFieldRef, NullOrder, PrimitiveLiteral, PrimitiveType, SnapshotRef, SortDirection, SortField,
    SortOrderRef, TableMetadata, TableMetadataBuilder, Transform, Type,
};
use timelake_format::columns::{NAME_MAPPING, TableColumns};
use timelake_format::commit::{
    ManifestCounts, PastSnapshot, VersionId, by_field_id_after, count_rows, is_table, rows_uncounted, table_uuid_in,
};
use timelake_format::iceberg as shared;
use timelake_format::keys::{ColumnHistory, PastColumn, PastPartitionSpec, PastSchema, PastSortOrder};
use timelake_format::maintain::Owner;

use crate::TableName;
use crate::commit::history;
use crate::contract::Contract;
use crate::error::{Error, Result};
use crate::footer::FileColumns;
use crate::lake::Lake;
use crate::storage::ETag;
use crate::write::{file_partition, partition_struct};
use crate::{summary, times};

/// A table at one committed version. Cheap to clone; call [`Table::refresh`] to see newer commits.
///
/// Operations that commit ([`Table::append`], [`Table::maintain`]) return the new version and
/// leave `self` unchanged.
#[derive(Clone)]
pub struct Table {
    lake: Lake,
    version: TableVersion,
}

/// A [`Table`] without its lake, as the lake's cache keeps it: with a `Lake` in it, the lake would
/// hold itself, and its memory and connections would never be freed.
#[derive(Clone, Debug)]
pub(crate) struct TableVersion {
    name: TableName,
    location: String,
    number: u64,
    metadata: Arc<TableMetadata>,
    /// Not in the table itself: it is large, and so would be every future that has a table.
    contract: Arc<Contract>,
    schema: SchemaRef,
    /// The live files, when known without reading manifests (from the head, or derived by a commit).
    files: Option<Arc<Vec<LiveEntry>>>,
    /// For a version loaded from the head for a query: whether a newer version exists. A spawned task
    /// finds out. It has the lake until it is done, whether or not anybody waits for it.
    check: Option<FreshnessCheck>,
    /// The version's metadata file.
    metadata_file: MetadataFile,
    /// How the columns are found in data files, once one is read.
    file_columns: Arc<OnceLock<FileColumns>>,
    /// Whether a query has found the file of the last-value index gone.
    index_gone: Arc<AtomicBool>,
    /// Whether other engines refuse this version, since [its times go back](timelake_format::times).
    others_refuse: bool,
}

impl TableVersion {
    /// Whether this is a later version of the same table as `other`, and not of one dropped since.
    pub(crate) fn is_newer(&self, other: &Table) -> bool {
        self.metadata.uuid() == other.metadata().uuid() && self.number > other.version()
    }

    /// The version's number.
    pub(crate) fn number(&self) -> u64 {
        self.number
    }
}

/// What this process knows of a version's metadata file, to tell later whether it is still there.
#[derive(Clone, Debug, Default)]
pub(crate) struct MetadataFile {
    /// Its `ETag`.
    pub e_tag: ETag,
    /// Whether the version was read from the file or written to it. Otherwise it came from the
    /// head, and the `ETag` is that of the file listed with it, most likely the same version.
    pub confirmed: bool,
}

/// Resolves to whether a newer version than the table's exists. Started when the table is loaded
/// and awaited before its data is read, so the request overlaps planning (spec 7).
pub(crate) type FreshnessCheck = Shared<BoxFuture<'static, Result<bool, Arc<Error>>>>;

/// A manifest entry of a data file, with inherited snapshot id and sequence numbers resolved.
#[derive(Clone, Debug)]
pub struct LiveEntry {
    /// `Added` or `Existing` for live files; `Deleted` entries only record a removal.
    pub status: ManifestStatus,
    /// The data file (shared: entries are cloned on every scan plan).
    pub data_file: Arc<DataFile>,
    /// The snapshot that added the file.
    pub snapshot_id: i64,
    /// Data sequence number: orders the file's rows against other files' rows.
    pub sequence_number: i64,
    /// Sequence number of the commit that added the file.
    pub file_sequence_number: i64,
}

impl LiveEntry {
    /// The file's lowest and highest value of the column with field id `id`: `None` where the manifest entry has none,
    /// and for a float column that may hold NaN ([`Self::has_no_nan`]).
    pub(crate) fn bounds(&self, id: i32) -> (Option<&Datum>, Option<&Datum>) {
        let covers = |bound: &&Datum| {
            let float = matches!(bound.data_type(), PrimitiveType::Float | PrimitiveType::Double);
            !float || self.has_no_nan(id)
        };
        let f = &self.data_file;
        (f.lower_bounds().get(&id).filter(covers), f.upper_bounds().get(&id).filter(covers))
    }

    /// Whether the float column with field id `id` holds no NaN for sure. Bounds leave NaN out, but SQL orders it: NaN
    /// above every number, or below them if its sign bit is set. So bounds say nothing about a column with NaN.
    pub(crate) fn has_no_nan(&self, id: i32) -> bool {
        self.data_file.nan_value_counts().get(&id) == Some(&0)
    }

    /// How many of the file's rows have a value in the column with field id `column` (all for `None`). `None` if the
    /// manifest entry doesn't tell.
    pub(crate) fn values(&self, column: Option<i32>) -> Option<u64> {
        let rows = self.data_file.record_count();
        column.map_or(Some(rows), |id| Some(rows.saturating_sub(*self.data_file.null_value_counts().get(&id)?)))
    }

    /// The file's lowest and highest value of the time column, field `time_id`, as its manifest
    /// entry records them; `None` where it doesn't.
    pub(crate) fn time_bounds(&self, time_id: i32) -> (Option<i64>, Option<i64>) {
        let bound = |bounds: &HashMap<i32, Datum>| match bounds.get(&time_id).map(Datum::literal) {
            Some(PrimitiveLiteral::Long(t)) => Some(*t),
            _ => None,
        };
        (bound(self.data_file.lower_bounds()), bound(self.data_file.upper_bounds()))
    }

    /// Whether all rows of the file have a time in `range`, or none has. `None` if some have, or if its bounds of the
    /// time column, field `time_id`, don't tell.
    pub(crate) fn is_within(&self, time_id: Option<i32>, range: &Range<i64>) -> Option<bool> {
        let (Some(first), Some(last)) = self.time_bounds(time_id?) else { return None };
        let none = last < range.start || range.end <= first;
        let all = range.start <= first && last < range.end;
        (none || all).then_some(all)
    }

    /// The entry as `timelake_format` records it (bounds in Iceberg's single-value encoding), for
    /// the head.
    /// `chunk` is the table's time partition.
    pub(crate) fn to_shared(&self, chunk: Option<timelake_format::Chunk>) -> Result<shared::Entry> {
        let f = &self.data_file;
        let bytes = |m: &HashMap<i32, Datum>| -> Result<BTreeMap<i32, Vec<u8>>> {
            m.iter().map(|(id, d)| Ok((*id, d.to_bytes()?.to_vec()))).collect()
        };
        let counts = |m: &HashMap<i32, u64>| m.iter().map(|(k, v)| (*k, *v)).collect();
        let file = shared::DataFile {
            content: match f.content_type() {
                DataContentType::Data => shared::Content::Data,
                DataContentType::PositionDeletes => shared::Content::PositionDeletes,
                DataContentType::EqualityDeletes => shared::Content::EqualityDeletes,
            },
            path: f.file_path().to_string(),
            partition: shared::partition_values(chunk, file_partition(f)),
            record_count: f.record_count(),
            file_size: f.file_size_in_bytes(),
            column_sizes: counts(f.column_sizes()),
            value_counts: counts(f.value_counts()),
            null_counts: counts(f.null_value_counts()),
            nan_counts: counts(f.nan_value_counts()),
            lower_bounds: bytes(f.lower_bounds())?,
            upper_bounds: bytes(f.upper_bounds())?,
            split_offsets: f.split_offsets().map(<[i64]>::to_vec),
            sort_order_id: f.sort_order_id(),
            ..shared::DataFile::default()
        };
        Ok(shared::Entry {
            status: if self.status == ManifestStatus::Added { shared::Status::Added } else { shared::Status::Existing },
            snapshot_id: self.snapshot_id,
            sequence_number: self.sequence_number,
            file_sequence_number: self.file_sequence_number,
            file: Arc::new(file),
        })
    }

    /// The entry of a live file `timelake_format` recorded, in a table with `metadata`. Bounds of
    /// columns no longer in the schema are left out: iceberg-rust needs their type.
    pub(crate) fn from_shared(entry: &shared::Entry, metadata: &TableMetadata) -> Result<Self> {
        let f = &entry.file;
        let schema = metadata.current_schema();
        let typed = |m: &BTreeMap<i32, Vec<u8>>| -> Result<HashMap<i32, Datum>> {
            let mut out = HashMap::new();
            for (id, bytes) in m {
                if let Some(ty) = schema.field_by_id(*id).and_then(|f| f.field_type.as_primitive_type()) {
                    out.insert(*id, Datum::try_from_bytes(bytes, ty.clone())?);
                }
            }
            Ok(out)
        };
        let counts = |m: &BTreeMap<i32, u64>| m.iter().map(|(k, v)| (*k, *v)).collect::<HashMap<_, _>>();
        let mut b = DataFileBuilder::default();
        b.content(DataContentType::Data)
            .file_path(f.path.clone())
            .file_format(DataFileFormat::Parquet)
            .partition(partition_struct(shared::time_partition(f)))
            .partition_spec_id(metadata.default_partition_spec_id())
            .record_count(f.record_count)
            .file_size_in_bytes(f.file_size)
            .lower_bounds(typed(&f.lower_bounds)?)
            .upper_bounds(typed(&f.upper_bounds)?)
            .value_counts(counts(&f.value_counts))
            .null_value_counts(counts(&f.null_counts))
            .nan_value_counts(counts(&f.nan_counts))
            .column_sizes(counts(&f.column_sizes));
        if let Some(id) = f.sort_order_id {
            b.sort_order_id(id);
        }
        if let Some(offsets) = &f.split_offsets {
            b.split_offsets(Some(offsets.clone()));
        }
        let data_file = b.build().map_err(|e| {
            Error::from(iceberg::Error::new(iceberg::ErrorKind::Unexpected, "building data file").with_source(e))
        })?;
        Ok(Self {
            status: if entry.status == shared::Status::Added {
                ManifestStatus::Added
            } else {
                ManifestStatus::Existing
            },
            data_file: Arc::new(data_file),
            snapshot_id: entry.snapshot_id,
            sequence_number: entry.sequence_number,
            file_sequence_number: entry.file_sequence_number,
        })
    }
}

fn past_column(f: &NestedFieldRef) -> PastColumn {
    let inside = match f.field_type.as_ref() {
        Type::Primitive(_) => vec![],
        Type::Struct(s) => s.fields().iter().map(past_column).collect(),
        Type::List(l) => vec![past_column(&l.element_field)],
        Type::Map(m) => vec![past_column(&m.key_field), past_column(&m.value_field)],
    };
    PastColumn {
        id: f.id,
        name: f.name.clone(),
        required: f.required,
        has_default: f.initial_default.is_some(),
        inside,
    }
}

/// `None` if a data file can't name the order: its id doesn't fit there.
fn past_sort_order(order: &SortOrderRef) -> Option<PastSortOrder> {
    let ascending = |f: &SortField| {
        f.transform == Transform::Identity
            && f.direction == SortDirection::Ascending
            && f.null_order == NullOrder::First
    };
    Some(PastSortOrder {
        id: i32::try_from(order.order_id).ok()?,
        columns: order.fields.iter().map(|f| f.source_id).collect(),
        ascending: order.fields.iter().all(ascending),
    })
}

/// The columns of a table with `metadata`, now and in earlier schemas.
pub(crate) fn column_history(metadata: &TableMetadata) -> ColumnHistory {
    let mut schemas: Vec<_> = metadata
        .schemas_iter()
        .map(|s| PastSchema { id: s.schema_id(), columns: s.as_struct().fields().iter().map(past_column).collect() })
        .collect();
    schemas.sort_by_key(|s| s.id);
    let mut orders: Vec<_> = metadata.sort_orders_iter().collect();
    orders.sort_by_key(|o| o.order_id);
    let partition_specs = metadata.partition_specs_iter().map(|spec| PastPartitionSpec {
        id: spec.spec_id(),
        fields: spec.fields().iter().map(|f| (f.source_id, f.transform.to_string())).collect(),
    });
    ColumnHistory {
        schemas,
        current: metadata.current_schema_id(),
        sort_orders: orders.into_iter().filter_map(past_sort_order).collect(),
        partition_specs: partition_specs.collect(),
    }
}

impl Table {
    pub(crate) fn new(
        lake: Lake,
        name: TableName,
        location: String,
        version: u64,
        metadata: TableMetadata,
    ) -> Result<Self> {
        let metadata = times::in_order(metadata)?;
        let contract = Contract::of_table(metadata.properties(), &column_history(&metadata))?;
        contract.check_readable().map_err(|e| Error::invalid(format!("{name}: {e}")))?;
        let schema = Arc::new(schema_to_arrow_schema(metadata.current_schema())?);
        let version = TableVersion {
            name,
            location,
            number: version,
            metadata: Arc::new(metadata),
            contract: Arc::new(contract),
            schema,
            files: None,
            check: None,
            metadata_file: MetadataFile::default(),
            file_columns: Arc::default(),
            index_gone: Arc::default(),
            others_refuse: false,
        };
        Ok(Self { lake, version })
    }

    /// `version` as a table of `lake`, whose cache kept it.
    pub(crate) fn cached(lake: Lake, version: TableVersion) -> Self {
        Self { lake, version }
    }

    /// This version without its lake, for the lake's cache.
    pub(crate) fn without_lake(&self) -> TableVersion {
        self.version.clone()
    }

    /// This version with its `files`, all of them.
    pub(crate) fn with_files(mut self, files: Arc<Vec<LiveEntry>>) -> Self {
        self.version.files = Some(files);
        self
    }

    /// This version for reads of `files` only, which are some of its own. Its index has the other ones' rows too.
    pub(crate) fn with_only(self, files: Arc<Vec<LiveEntry>>) -> Self {
        self.with_files(files).without_index()
    }

    /// This version for a read that gets each row once, the latest write of it, also if the table's settings say that
    /// queries see all copies.
    pub(crate) fn deduplicated(mut self) -> Self {
        let contract = Arc::make_mut(&mut self.version.contract);
        (contract.dedup, contract.read_dedup) = (true, true);
        self
    }

    /// This version for reads of its data files, whether it has a last-value index or not.
    pub(crate) fn without_index(mut self) -> Self {
        self.version.index_gone = Arc::new(AtomicBool::new(true));
        self
    }

    /// This version, which other engines refuse if `refused`, since its times go back ([`crate::times`]).
    pub(crate) fn refused_by_others(mut self, refused: bool) -> Self {
        self.version.others_refuse = refused;
        self
    }

    /// Whether other engines refuse this version because its times go back.
    pub(crate) fn others_refuse(&self) -> bool {
        self.version.others_refuse
    }

    /// This version, read from or written to its metadata file with this `ETag`.
    pub(crate) fn read_from(mut self, e_tag: ETag) -> Self {
        self.version.metadata_file = MetadataFile { e_tag, confirmed: true };
        self
    }

    /// This version, read from the head while its metadata file was listed with this `ETag`.
    pub(crate) fn listed_as(mut self, e_tag: ETag) -> Self {
        self.version.metadata_file = MetadataFile { e_tag, confirmed: false };
        self
    }

    pub(crate) fn metadata_file(&self) -> &MetadataFile {
        &self.version.metadata_file
    }

    /// The table's columns as they are found in its data files.
    pub(crate) fn file_columns(&self) -> &FileColumns {
        self.version.file_columns.get_or_init(|| FileColumns::of(self))
    }

    /// Whether `metadata`, a metadata file, is of this table, and not of another one created under
    /// its name. `None` if the file can't be read.
    pub(crate) fn owns(&self, metadata: &[u8]) -> Option<bool> {
        is_table(&self.version.metadata.uuid().to_string(), metadata)
    }

    /// Whose the metadata file `uri` is, or `None` if it is gone. The first bytes say it in the files most
    /// writers write, and the whole file in others.
    pub(crate) async fn owner_of(&self, uri: &str) -> Result<Option<Owner>> {
        const START: u64 = 1024;
        let (storage, table_uuid) = (self.lake.storage(), self.version.metadata.uuid().to_string());
        match storage.read_prefix_versioned(uri, START).await {
            Ok(None) => return Ok(None),
            Ok(Some((start, _))) => {
                if let Some(uuid) = table_uuid_in(&start) {
                    let own = uuid.eq_ignore_ascii_case(&table_uuid);
                    return Ok(Some(if own { Owner::Table } else { Owner::Other }));
                }
            }
            // An empty file has no first bytes. Other failures come again.
            Err(_) => {}
        }
        Ok(storage.read_opt(uri).await?.map(|file| Owner::of(&table_uuid, &file)))
    }

    /// Whether `other` is a version of the same table, and not of another one under its name.
    pub(crate) fn same_table(&self, other: &Self) -> bool {
        self.version.metadata.uuid() == other.version.metadata.uuid()
    }

    /// This version, to tell its metadata file from others.
    pub(crate) fn id(&self) -> VersionId {
        let metadata = &self.version.metadata;
        let uuid = metadata.uuid().to_string();
        VersionId::new(self.version.number, &uuid, metadata.last_updated_ms(), metadata.current_snapshot_id())
    }

    /// A builder of the next version's metadata: this version's, with this version's file as the
    /// previous one.
    pub(crate) fn next_metadata(&self) -> TableMetadataBuilder {
        let previous = timelake_format::layout::metadata_uri(self.location(), self.version());
        times::next(self.metadata(), previous)
    }

    /// The live files if they are known without reading manifests.
    pub(crate) fn known_files(&self) -> Option<&Arc<Vec<LiveEntry>>> {
        self.version.files.as_ref()
    }

    pub(crate) fn with_check(mut self, check: FreshnessCheck) -> Self {
        self.version.check = Some(check);
        self
    }

    /// This version without its pending check for a newer one, so a scan reads exactly it.
    pub(crate) fn without_check(mut self) -> Self {
        self.version.check = None;
        self
    }

    /// Whether a newer version existed when this one was loaded from the head without checking.
    pub(crate) async fn is_stale(&self) -> Result<bool, Arc<Error>> {
        match &self.version.check {
            Some(check) => check.clone().await,
            None => Ok(false),
        }
    }

    /// Whether the check for a newer version is over and failed: it is unknown whether there is one.
    pub(crate) fn check_failed(&self) -> bool {
        self.version.check.clone().and_then(FutureExt::now_or_never).is_some_and(|found| found.is_err())
    }

    /// The lake this table belongs to.
    pub fn lake(&self) -> &Lake {
        &self.lake
    }

    /// The table's name.
    pub fn name(&self) -> &TableName {
        &self.version.name
    }

    /// The table's root URI (`<warehouse>/<namespace>/<table>`).
    pub fn location(&self) -> &str {
        &self.version.location
    }

    /// The metadata version (`v<N>.metadata.json`) this handle reads.
    pub fn version(&self) -> u64 {
        self.version.number
    }

    /// The version hint and the head of this table that a commit should have waited for, because
    /// [`BACKGROUND_WRITES_OPTION`](crate::storage::BACKGROUND_WRITES_OPTION) is off, and that aren't written: their URIs, with the
    /// reason. The commit is safe, and readers find its version without them. Empty if the option is on.
    pub fn unwritten(&self) -> BTreeMap<String, String> {
        if self.lake().storage().background_writes() {
            return BTreeMap::new();
        }
        crate::background::unwritten(self.location())
    }

    /// The Iceberg metadata of this version.
    pub fn metadata(&self) -> &TableMetadata {
        &self.version.metadata
    }

    /// The Timelake contract (time column, series key, layout and maintenance policy).
    pub fn contract(&self) -> &Contract {
        &self.version.contract
    }

    /// The field id of the time column, if the table has one.
    pub(crate) fn time_field_id(&self) -> Option<i32> {
        let time = self.version.contract.time_column.as_ref()?;
        Some(self.version.metadata.current_schema().field_by_name(time)?.id)
    }

    /// The field id of the insertion-time column, if the table has one.
    pub(crate) fn ingest_time_field_id(&self) -> Option<i32> {
        let inserted = self.version.contract.ingest_time_column.as_ref()?;
        Some(self.version.metadata.current_schema().field_by_name(inserted)?.id)
    }

    /// Whether every file is certain to be in the partition of its rows' times, so that two rows with the same key are
    /// in files of the same partition. Another program can have partitioned the table in another way, also if it is as
    /// it was again. And Timelake 0.7.0 and older chose a row's partition by the time column's name, which can have gone
    /// to another column.
    pub(crate) fn partitions_tell_times(&self) -> bool {
        self.contract().partitions_tell_times()
    }

    /// The partition of `file`, as the number of a time chunk. `None` if the table has no partitions. If they
    /// [don't tell times](Table::partitions_tell_times), what looks like a chunk can also be a month, a device, or the
    /// chunk of another column. So a file then counts as in its partition only if all its rows are from that chunk, and
    /// otherwise as in none.
    pub(crate) fn partition_of(&self, file: &LiveEntry) -> Option<i32> {
        let partition = file_partition(&file.data_file)?;
        if self.partitions_tell_times() {
            return Some(partition);
        }
        let chunk = self.contract().chunk?;
        let times = chunk.start_micros(partition).ok()?..chunk.end_micros(partition).ok()?;
        (file.is_within(self.time_field_id(), &times) == Some(true)).then_some(partition)
    }

    /// The schemas that the table had before the one it has now, the latest first.
    pub fn earlier_schemas(&self) -> Result<Vec<SchemaRef>> {
        let current = self.metadata().current_schema_id();
        let mut earlier: Vec<_> = self.metadata().schemas_iter().filter(|s| s.schema_id() != current).collect();
        earlier.sort_by_key(|s| std::cmp::Reverse(s.schema_id()));
        earlier.into_iter().map(|s| Ok(Arc::new(schema_to_arrow_schema(s)?))).collect()
    }

    /// Arrow schema of the table (fields carry Iceberg field ids as `PARQUET:field_id` metadata).
    pub fn schema(&self) -> SchemaRef {
        self.version.schema.clone()
    }

    /// The columns, to find them in data files whatever they were called when a file was written.
    pub(crate) fn columns(&self) -> TableColumns {
        let mapping = self.metadata().properties().get(NAME_MAPPING);
        TableColumns::new(&self.version.schema, &column_history(self.metadata()), mapping.map(String::as_str))
    }

    /// Loads the latest committed version.
    pub async fn refresh(&self) -> Result<Table> {
        self.lake.load(&self.version.name).await
    }

    /// This table's newest version, to go on from after [`Error::CommitUnknown`](crate::Error::CommitUnknown):
    /// this version may be far behind, and the next commit on it could end the same way. This version if the
    /// newest can't be loaded, or if the table was dropped, whether or not there is another one with its name.
    pub async fn caught_up(&self) -> Self {
        match self.refresh().await {
            Ok(newest) if newest.same_table(self) && newest.version() > self.version() => newest,
            _ => self.clone(),
        }
    }

    /// The current snapshot, if anything was ever committed.
    pub fn current_snapshot(&self) -> Option<&SnapshotRef> {
        self.version.metadata.current_snapshot()
    }

    /// A value from the current snapshot's summary.
    pub(crate) fn summary_value(&self, key: &str) -> Option<&str> {
        self.current_snapshot()?.summary().additional_properties.get(key).map(String::as_str)
    }

    /// The sequence number after which all commits went by the field ids of columns, not by their names, or left the
    /// rows alone that were there.
    pub(crate) fn by_field_id_after(&self) -> i64 {
        let past = history(self).map(|s| {
            let summary = s.summary();
            PastSnapshot::new(&summary.additional_properties, summary.operation.as_str(), s.sequence_number())
        });
        by_field_id_after(past, self.metadata().last_sequence_number())
    }

    /// Location of the last-value index for the current snapshot, if the table has one.
    pub fn last_value_index(&self) -> Option<String> {
        self.summary_value(summary::LAST_VALUE_INDEX).map(str::to_string)
    }

    /// The last-value index if it can be relied on
    /// ([`Contract::index_counts`](timelake_format::Contract::index_counts)), and no query has found its file gone.
    pub(crate) fn index_by_series(&self) -> Option<String> {
        let counts = self.contract().index_counts() && !self.version.index_gone.load(Ordering::Relaxed);
        self.last_value_index().filter(|_| counts)
    }

    /// Whether that index has every series with rows in the table. Releases up to 0.7.0 left series out: those whose newest
    /// row was past the retention in a partition that stayed (#281), and those with rows from before an index that an append
    /// began (#366). So no such release may have changed the table other than by appends that extended an index.
    pub(crate) fn index_has_every_series(&self) -> bool {
        self.index_by_series().is_some() && self.summary_value(summary::BY_FIELD_ID_AFTER) == Some("0")
    }

    /// Lets queries on this version read the data files, since the file of its last-value index is gone.
    pub(crate) fn index_is_gone(&self) {
        self.version.index_gone.store(true, Ordering::Relaxed);
    }

    /// Manifests of the current snapshot. A table with delete files (row-level deletes another
    /// engine wrote) is an error: Timelake doesn't apply them, so it would read the deleted rows
    /// back, and carry the delete files over as data when it writes.
    pub async fn manifests(&self) -> Result<Arc<Vec<ManifestFile>>> {
        match self.current_snapshot() {
            Some(snapshot) => self.manifests_at(snapshot).await,
            None => Ok(Arc::default()),
        }
    }

    /// The manifests of `snapshot`, one of this table, with those of delete files.
    pub async fn all_manifests_at(&self, snapshot: &SnapshotRef) -> Result<Arc<Vec<ManifestFile>>> {
        self.lake.manifest_list(snapshot.manifest_list(), self.version.metadata.format_version()).await
    }

    async fn manifests_at(&self, snapshot: &SnapshotRef) -> Result<Arc<Vec<ManifestFile>>> {
        let manifests = self.all_manifests_at(snapshot).await?;
        match manifests.iter().find(|m| m.content != ManifestContentType::Data) {
            Some(m) => Err(self.has_deletes(&m.manifest_path)),
            None => Ok(manifests),
        }
    }

    /// The summary of the current snapshot, `None` before the first one, with a `total-records` that can be relied on:
    /// its own if it says that there are rows, and otherwise that of the manifest list, if that has one.
    pub(crate) async fn summary(&self) -> Result<Option<HashMap<String, String>>> {
        let Some(snapshot) = self.current_snapshot() else { return Ok(None) };
        let mut summary = snapshot.summary().additional_properties.clone();
        if rows_uncounted(&summary) {
            let files = |n: Option<u32>| n.map_or(0, i64::from);
            let rows = |n: Option<u64>| n.map_or(0, |n| i64::try_from(n).unwrap_or(i64::MAX));
            let counts = |m: &ManifestFile| ManifestCounts {
                added: (files(m.added_files_count), rows(m.added_rows_count)),
                existing: (files(m.existing_files_count), rows(m.existing_rows_count)),
                deleted_files: files(m.deleted_files_count),
            };
            count_rows(&mut summary, self.manifests().await?.iter().map(counts));
        }
        Ok(Some(summary))
    }

    /// All live data files of the current snapshot (an error with delete files, as [`Self::manifests`]).
    /// Shared with the table version that knows them, not copied.
    pub async fn files(&self) -> Result<Arc<Vec<LiveEntry>>> {
        match (&self.version.files, self.current_snapshot()) {
            (Some(files), _) => Ok(Arc::clone(files)),
            (None, Some(snapshot)) => Ok(Arc::new(self.files_at(snapshot).await?)),
            (None, None) => Ok(Arc::default()),
        }
    }

    /// The live data files of `snapshot`, one of this table.
    pub(crate) async fn files_at(&self, snapshot: &SnapshotRef) -> Result<Vec<LiveEntry>> {
        self.only_data(self.live_in(&self.manifests_at(snapshot).await?).await?)
    }

    /// The live data files of `snapshot`, one of this table, each with the id of the partition spec that it was written
    /// with.
    pub(crate) async fn files_with_specs(&self, snapshot: &SnapshotRef) -> Result<Vec<(i32, LiveEntry)>> {
        let metadata = self.metadata();
        if metadata.partition_specs_iter().len() == 1 {
            let is_current = metadata.current_snapshot_id() == Some(snapshot.snapshot_id());
            let files = if is_current { self.files().await? } else { Arc::new(self.files_at(snapshot).await?) };
            let spec = metadata.default_partition_spec_id();
            return Ok(files.iter().map(|file| (spec, file.clone())).collect());
        }
        // A file's entry doesn't say it, and its manifest does.
        let manifests = self.manifests_at(snapshot).await?;
        let files = manifests.iter().map(|m| async {
            let files = self.only_data(self.live_in(std::slice::from_ref(m)).await?)?;
            Ok::<_, Error>(files.into_iter().map(|file| (m.partition_spec_id, file)))
        });
        Ok(futures::future::try_join_all(files).await?.into_iter().flatten().collect())
    }

    /// All live data files at `snapshot`, also if it has delete files: rows that those delete are still in the files.
    pub(crate) async fn data_files_at(&self, snapshot: &SnapshotRef) -> Result<Vec<LiveEntry>> {
        let manifests = self.all_manifests_at(snapshot).await?;
        let of_data = |m: &&ManifestFile| m.content == ManifestContentType::Data;
        self.live_in(&manifests.iter().filter(of_data).cloned().collect::<Vec<_>>()).await
    }

    /// The files that `manifests`, some of this table's, have as live.
    pub async fn live_in(&self, manifests: &[ManifestFile]) -> Result<Vec<LiveEntry>> {
        let loaded = futures::future::try_join_all(manifests.iter().map(|m| self.lake.manifest(m))).await?;
        Ok(loaded.iter().flat_map(|es| es.iter().filter(|e| e.status != ManifestStatus::Deleted).cloned()).collect())
    }

    fn only_data(&self, live: Vec<LiveEntry>) -> Result<Vec<LiveEntry>> {
        match live.iter().find(|e| e.data_file.content_type() != DataContentType::Data) {
            Some(e) => Err(self.has_deletes(e.data_file.file_path())),
            None => Ok(live),
        }
    }

    fn has_deletes(&self, path: &str) -> Error {
        Error::invalid(format!(
            "{}: the table has delete files ({path}), which Timelake doesn't apply; compact them away with the \
             engine that wrote them first",
            self.version.name
        ))
    }
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Table").field("name", self.name()).field("version", &self.version()).finish_non_exhaustive()
    }
}
