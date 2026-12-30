//! Tables, and versions of them, that another program describes in Iceberg's terms: what a catalog that takes other
//! engines' commits needs (`timelake-catalog`, spec 32). They are published as the engine's own are, after a check that
//! Timelake can go on with the table.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::TimeDelta;
use futures::future::BoxFuture;
use iceberg::TableUpdate;
use iceberg::spec::{
    NestedFieldRef, NullOrder, PartitionField, PrimitiveType, Schema, Snapshot, SortDirection, TableMetadata,
    TableMetadataBuilder, Transform, Type,
};
use object_store::ObjectStore;
use timelake_format::layout::{metadata_prefix, metadata_uri, metadata_version};
use timelake_format::settings::{self, Level};
use timelake_format::{Contract, FormatError, INGEST_TIME_COLUMN};

use crate::commit::publish_for_clients;
use crate::error::{Error, Result};
use crate::lake::{Lake, metadata_of, with_key_ids};
use crate::maintain::with_own_records;
use crate::storage::{Storage, base_of};
use crate::table::{Table, column_history};
use crate::warehouse::Warehouse;
use crate::{TableName, TableOptions, property, rollup, times};

/// How far the clocks can be apart by which a store gives two files their times. S3 gives whole seconds. Of a table that
/// gets a commit each second, an expiry leaves about 20 seconds of versions, and the oldest has to be older than this.
const CLOCKS_AGREE: TimeDelta = TimeDelta::seconds(10);

impl Lake {
    /// Opens (or initializes) a warehouse at `location`, a URL such as `memory://name/warehouse`, on a store that the
    /// caller made: one that it shares with the rest of its program, or a test's.
    pub fn on_store(store: Arc<dyn ObjectStore>, location: &str) -> Result<Self> {
        let Warehouse { store: url, location, warning } = Warehouse::find(location)?;
        Ok(Self::new(Storage::new(store, base_of(&url), true)?, &location, warning))
    }

    /// The metadata of a new Timelake table with the columns `schema` and these properties, for
    /// [`create_table_from_metadata`](Self::create_table_from_metadata). Creates nothing.
    ///
    /// The settings among the properties (`timelake.time-column`, `timelake.series-key`, …) mean the same as the options
    /// of [`create_table`](Self::create_table), and the partitioning and the sort order follow from them. The time column
    /// becomes required, as in every Timelake table. The table has insertion times only if the schema has a column
    /// `_ingest_ts` for them: the program that sends it is the one that writes the rows, and has to fill it.
    pub fn time_series_metadata(
        &self,
        name: &TableName,
        schema: Schema,
        properties: HashMap<String, String>,
    ) -> Result<TableMetadata> {
        let (given, others) = properties.into_iter().partition(|(key, _)| is_setting(key));
        let opts = options_of(given, schema.field_by_name(INGEST_TIME_COLUMN).is_some())?;
        let schema = with_required(schema, opts.time_column.as_deref())?;
        metadata_of(name, &self.table_location(name), &schema, &opts, others)
    }

    /// Creates a table whose first version has `metadata`, also with a first snapshot, whose files another engine wrote.
    /// Whether Timelake can read those is for the caller to check ([`table_to_be`](Self::table_to_be)).
    ///
    /// With settings (`timelake.…`) among its properties it has to be laid out as
    /// [`time_series_metadata`](Self::time_series_metadata) does it for them; what is missing of the properties that such
    /// a table has is added.
    ///
    /// The place has to be reserved for a table with a snapshot ([`reserve_table`](Self::reserve_table)) before its files
    /// are written. If it isn't, or another process has dropped the name with its files since, the files may be gone, and
    /// this is an [`Error::NotFound`].
    ///
    /// [`Error::CommitUnknown`] means that the table may be there, or was there and its files were kept, so nothing that
    /// `metadata` references may be deleted. After any other error it isn't there.
    pub async fn create_table_from_metadata(&self, name: &TableName, metadata: TableMetadata) -> Result<Table> {
        let metadata = self.completed(name, metadata)?;
        self.create_table_of(name, metadata).await
    }

    /// The table that [`create_table_from_metadata`](Self::create_table_from_metadata) would make of `metadata`, for a
    /// look at what it will be, such as its [`contract`](Table::contract). It isn't in the bucket, and has version 0, so
    /// it isn't one to write to.
    pub fn table_to_be(&self, name: &TableName, metadata: TableMetadata) -> Result<Table> {
        let metadata = self.completed(name, metadata)?;
        Table::new(self.clone(), name.clone(), self.table_location(name), 0, metadata)
    }

    /// Reserves the place of a table that another engine creates with its first snapshot. It writes the files first, and
    /// then asks for the table ([`create_table_from_metadata`](Self::create_table_from_metadata)), whose metadata has this
    /// `table_uuid`. If the engine never does, [`drop_table`](Self::drop_table) deletes the files.
    ///
    /// This puts a small file, as a dropped table leaves one behind. It keeps nobody from creating a table of this name:
    /// whoever comes first has it. But a drop that would delete the files is noticed when the engine asks for the table.
    ///
    /// An error if there is a table ([`Error::AlreadyExists`]), or if there are files of another program.
    pub async fn reserve_table(&self, name: &TableName, table_uuid: uuid::Uuid) -> Result<()> {
        self.check_conditional_writes(name).await?;
        self.reserve(name, &self.table_location(name), &table_uuid.to_string()).await
    }

    /// Whether the files that were written for a table since [`reserve_table`](Self::reserve_table) are still there, as
    /// far as drops go. If not, the error is that of [`create_table_from_metadata`](Self::create_table_from_metadata),
    /// which checks this as well: it is only needed to say why a file is missing, or that the table was there before the
    /// one that is there now, and its files were kept.
    pub async fn check_reservation(&self, name: &TableName, table_uuid: uuid::Uuid) -> Result<()> {
        self.check_reserved(name, &self.table_location(name), &table_uuid.to_string()).await
    }

    /// `metadata` of a new table with the properties that a table with its settings has. An error if it isn't at the
    /// table's place, or not laid out as its settings say. That of a plain table stays as it is.
    fn completed(&self, name: &TableName, metadata: TableMetadata) -> Result<TableMetadata> {
        let invalid = |why: String| Error::invalid(format!("{name}: {why}"));
        let location = self.table_location(name);
        if metadata.location() != location {
            return Err(invalid(format!("a new table is at {location}, and not at {}", metadata.location())));
        }
        let mut properties = metadata.properties().clone();
        if !properties.keys().any(|key| is_setting(key)) {
            return Ok(metadata);
        }
        // What Timelake sets itself comes back from a program that was given it.
        let own = [property::FORMAT_VERSION, property::KEY_FIELD_IDS].map(|key| (key, properties.remove(key)));
        let expected = self.time_series_metadata(name, metadata.current_schema().as_ref().clone(), properties)?;
        if Layout::of(&metadata) != Layout::of(&expected) {
            return Err(invalid(
                "its partitions, its sort order, or the columns that need a value in every row aren't those of a \
                 Timelake table with its settings"
                    .into(),
            ));
        }
        let mut properties = expected.properties().clone();
        // Its columns can have other ids here, if the program added some.
        properties.remove(property::KEY_FIELD_IDS);
        let gone: Vec<String> =
            metadata.properties().keys().filter(|key| !properties.contains_key(*key)).cloned().collect();
        let builder = times::next(&metadata, None);
        let completed = with_key_ids(builder.set_properties(properties)?.remove_properties(&gone)?.build()?.metadata)?;
        for (key, given) in own {
            let ours = completed.properties().get(key);
            if let Some(given) = given.filter(|given| Some(given) != ours) {
                let ours = ours.map_or("nothing", String::as_str);
                return Err(invalid(format!("{key} is set by Timelake itself, to {ours} and not {given}")));
            }
        }
        Ok(completed)
    }
}

fn is_setting(key: &str) -> bool {
    key.trim().to_ascii_lowercase().starts_with(settings::PREFIX)
}

/// How a table is laid out. Columns go by their names, since the ids can be other ones in another table.
#[derive(PartialEq)]
struct Layout<'a> {
    /// The source column, the transform, and the name of each partition field.
    partitions: Vec<(Option<&'a str>, Transform, &'a str)>,
    order: Vec<(Option<&'a str>, Transform, SortDirection, NullOrder)>,
    /// The columns that need a value in every row.
    required: Vec<&'a str>,
    /// How many partition specs and sort orders there are.
    others: (usize, usize),
}

impl<'a> Layout<'a> {
    fn of(metadata: &'a TableMetadata) -> Self {
        let schema = metadata.current_schema();
        let (spec, order) = (metadata.default_partition_spec(), metadata.default_sort_order());
        let column = |id| schema.name_by_field_id(id);
        let partition = |f: &'a PartitionField| (column(f.source_id), f.transform, f.name.as_str());
        Self {
            partitions: spec.fields().iter().map(partition).collect(),
            order: order.fields.iter().map(|f| (column(f.source_id), f.transform, f.direction, f.null_order)).collect(),
            required: schema.as_struct().fields().iter().filter(|f| f.required).map(|f| f.name.as_str()).collect(),
            others: (metadata.partition_specs_iter().count(), metadata.sort_orders_iter().count()),
        }
    }
}

/// What the settings of a new table say. `has_ingest_time`: whether it has a column for insertion times.
fn options_of(given: HashMap<String, String>, has_ingest_time: bool) -> Result<TableOptions> {
    let mut named = HashMap::new();
    for (key, value) in given {
        let setting = settings::find(&key).ok_or_else(|| settings::unknown(&key))?;
        setting.check(&value)?;
        if named.insert(setting.property(), value.trim().to_string()).is_some() {
            return Err(Error::invalid(format!("{} is given twice, in two spellings", setting.property())));
        }
    }
    let contract = Contract::from_properties(&named)?;
    let dedup = named.contains_key(property::DEDUP).then_some(contract.dedup);
    if let Some(column) = contract.ingest_time_column.filter(|column| column != INGEST_TIME_COLUMN || !has_ingest_time)
    {
        let why = format!("the column for insertion times is {INGEST_TIME_COLUMN}, and has to be in the schema");
        return Err(Error::invalid(format!("{}={column}: {why}", property::INGEST_TIME_COLUMN)));
    }
    let of_time = [property::SERIES_KEY, property::CHUNK, property::DEDUP, property::INGEST_TIME_COLUMN];
    let alone = of_time.into_iter().find(|key| named.contains_key(*key)).filter(|_| contract.time_column.is_none());
    if let Some(key) = alone {
        return Err(Error::invalid(format!("{key} needs a time column ({})", property::TIME_COLUMN)));
    }
    named.retain(|key, _| key != property::TIME_COLUMN && !of_time.contains(&key.as_str()));
    Ok(TableOptions {
        time_column: contract.time_column,
        series_key: contract.series_key,
        chunk: contract.chunk,
        dedup,
        ingest_time: Some(has_ingest_time),
        properties: named,
        ..TableOptions::default()
    })
}

/// `schema` with a value in every row for the time column, and for the insertion time if it has a column for it.
fn with_required(schema: Schema, time_column: Option<&str>) -> Result<Schema> {
    let Some(time_column) = time_column else { return Ok(schema) };
    let mut fields: Vec<NestedFieldRef> = schema.as_struct().fields().to_vec();
    for field in fields.iter_mut().filter(|f| f.name == time_column || f.name == INGEST_TIME_COLUMN) {
        if field.name == INGEST_TIME_COLUMN && *field.field_type != Type::Primitive(PrimitiveType::Timestamptz) {
            let why = format!("must be a timestamp with a time zone, got {}", field.field_type);
            return Err(Error::invalid(format!("{INGEST_TIME_COLUMN} {why}")));
        }
        Arc::make_mut(field).required = true;
    }
    let identifiers = schema.identifier_field_ids().collect::<Vec<_>>();
    Ok(Schema::builder()
        .with_schema_id(schema.schema_id())
        .with_fields(fields)
        .with_identifier_field_ids(identifiers)
        .build()?)
}

impl Table {
    /// A builder of the next version's metadata, for [`Table::commit_metadata`]: this version, with its file in the
    /// metadata log.
    pub fn metadata_builder(&self) -> TableMetadataBuilder {
        self.next_metadata()
    }

    /// Those of `changes`, which are a build's that began with [`Table::metadata_builder`], that its caller made. If this
    /// machine's clock is behind the table's last change, the builder has two of its own, which only date the version.
    pub fn callers_changes(changes: &[TableUpdate]) -> &[TableUpdate] {
        times::without_clock(changes)
    }

    /// The last sequence number that the table had given before the files of `snapshot` were written. So `snapshot` never
    /// had that number in this table, or a lower one, also if those that had them have expired. `None` if nothing tells any
    /// more.
    ///
    /// It goes by the times that the store gave the files: those of `snapshot`, and the metadata file of a version. A
    /// version with `snapshot` is written after both its manifest list and its manifest. So a version that is older than
    /// both doesn't have it, and one that is older than only one of them may: a client can send a file again.
    pub async fn last_number_before(&self, snapshot: &Snapshot) -> Result<Option<i64>> {
        let storage = self.lake().storage();
        let list = match self.lake().manifest_list(snapshot.manifest_list(), self.metadata().format_version()).await {
            Err(Error::NotFound(_)) => return Ok(None),
            list => list?,
        };
        let own = list.iter().find(|m| m.added_snapshot_id == snapshot.snapshot_id());
        let Some(own) = own else { return Ok(None) };
        let files = [snapshot.manifest_list(), &own.manifest_path].map(|uri| storage.last_modified(uri));
        let written = futures::future::try_join_all(files).await?;
        let Some(written) = written.into_iter().collect::<Option<Vec<_>>>() else { return Ok(None) };
        let Some(written) = written.into_iter().min() else { return Ok(None) };
        let versions = storage.list_prefix_all(&metadata_prefix(self.location())).await?.into_iter();
        let older = versions.filter(|file| written - file.last_modified > CLOCKS_AGREE);
        // The newest one that is older has the highest number.
        let Some(version) = older.filter_map(|file| metadata_version(&file.uri)).max() else { return Ok(None) };
        let file = storage.read_opt(&metadata_uri(self.location(), version)).await?;
        // The marker of a table that was dropped before this one isn't metadata.
        let metadata = file.and_then(|file| times::read(&file).ok()).map(|(metadata, _)| metadata);
        Ok(metadata.filter(|m| m.uuid() == self.metadata().uuid()).map(|m| m.last_sequence_number()))
    }

    /// Commits the metadata that `next` makes of the table's newest version, for example with a snapshot whose files
    /// another engine wrote. `next` is asked again, about a newer version, each time another writer commits first.
    /// [`ControlFlow::Break`] commits nothing, and its reason is returned with the version that `next` looked at.
    ///
    /// Settings are held to the rules of [`Table::set_properties`], and the key columns must still be there. If they
    /// aren't, this is an error, and nothing is written. Whether the snapshots have files that Timelake can read is for
    /// the caller to check.
    ///
    /// If it has fewer snapshots than before, or goes back to an earlier one, the table gets the same records as after an
    /// expiry and a rollback of Timelake's own: it still knows which batches it has.
    ///
    /// [`Error::CommitUnknown`] means that the metadata may be in the table, so nothing it references may be deleted.
    /// After any other error it isn't there.
    pub async fn commit_metadata<R: Send + 'static>(
        &self,
        mut next: impl for<'a> FnMut(&'a Table) -> BoxFuture<'a, Result<ControlFlow<R, TableMetadata>>>,
    ) -> Result<(Table, Option<R>)> {
        let reason = Arc::new(Mutex::new(None));
        let published = publish_for_clients(self, |base| {
            let (next, reason) = (next(base), reason.clone());
            Box::pin(async move {
                match next.await? {
                    ControlFlow::Break(why) => {
                        *reason.lock().unwrap_or_else(PoisonError::into_inner) = Some(why);
                        Ok(None)
                    }
                    ControlFlow::Continue(metadata) => {
                        check(base, &metadata).await?;
                        let metadata = with_own_records(base, metadata).await?;
                        let same_rows = metadata.current_snapshot_id() == base.metadata().current_snapshot_id();
                        let files = base.known_files().filter(|_| same_rows).cloned();
                        Ok(Some((metadata, files, ())))
                    }
                }
            })
        });
        let (table, _) = published.await?;
        let reason = reason.lock().unwrap_or_else(PoisonError::into_inner).take();
        Ok((table, reason))
    }
}

/// Errors unless Timelake can go on with `table` once it has the metadata `next`.
async fn check(table: &Table, next: &TableMetadata) -> Result<()> {
    check_settings(table, next).await.map_err(|e| match e {
        Error::Format(e) => Error::invalid(format!("{}: {e}", table.name())),
        e => e,
    })
}

async fn check_settings(table: &Table, next: &TableMetadata) -> Result<()> {
    let (now, next_properties) = (table.metadata().properties(), next.properties());
    let changed = next_properties.iter().filter(|(k, v)| now.get(*k) != Some(v));
    for (key, _) in settings::check_properties(changed, Level::Table)? {
        // In another spelling it would be stored under a name that nothing reads.
        if !next_properties.contains_key(&key) {
            return Err(Error::invalid(format!("{}: the setting is spelled {key}", table.name())));
        }
    }
    for key in now.keys().filter(|k| k.starts_with(settings::PREFIX) && !next_properties.contains_key(*k)) {
        if let Some(fixed) = settings::find(key).filter(|s| !s.allows(Level::Table)) {
            return Err(settings::not_settable(fixed, Level::Table).into());
        }
    }
    let contract = Contract::of_table(next_properties, &column_history(next))?;
    contract.check_keys()?;
    let unknown = |e: Error| Error::invalid(format!("{}: {e}", table.name()));
    table.lake().check_head_format(contract.head_format.as_deref()).map_err(unknown)?;
    rollup::check_contract(table, &contract).await?;
    let compression = [property::COMPRESSION_CODEC, property::COMPRESSION_LEVEL];
    if compression.iter().any(|key| now.get(*key) != next_properties.get(*key)) {
        contract.compression.map_err(FormatError::from)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use timelake_format::layout::metadata_uri;

    use super::*;
    use crate::testing::{Op, T0, batch, faulty_lake, no_maintenance, opts, reopen, schema};

    /// The next version of `base` with one more property.
    fn with(base: &Table, key: &str, value: &str) -> TableMetadata {
        let set = HashMap::from([(key.to_string(), value.to_string())]);
        base.metadata_builder().set_properties(set).unwrap().build().unwrap().metadata
    }

    /// The version that goes in is made of the one right before it, with the rows that another writer committed first.
    #[tokio::test]
    async fn a_version_that_lost_the_race_is_made_again() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let first = t.version();
        let mut held = store.hold(Op::Put, &metadata_uri("", first + 1));
        let asked = Arc::new(Mutex::new(vec![]));
        let commit = tokio::spawn({
            let asked = asked.clone();
            async move {
                t.commit_metadata::<()>(|base| {
                    asked.lock().unwrap().push(base.version());
                    let next = with(base, "owner", "ada");
                    Box::pin(async move { Ok(ControlFlow::Continue(next)) })
                })
                .await
            }
        });
        held.arrived().await;
        let other = reopen(&store).table("iot.r").await.unwrap();
        other.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        held.release();

        let (committed, reason) = commit.await.unwrap().unwrap();
        assert_eq!((committed.version(), reason), (first + 2, None));
        assert_eq!(*asked.lock().unwrap(), [first, first + 1]);
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!((t.version(), t.files().await.unwrap().len()), (first + 2, 1));
        assert_eq!(t.metadata().properties()["owner"], "ada");
    }

    #[tokio::test]
    async fn a_version_that_is_called_off_writes_nothing() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let before = store.paths().await;
        let (same, reason) =
            t.commit_metadata(|_| Box::pin(async { Ok(ControlFlow::Break("not now")) })).await.unwrap();
        crate::flush().await;
        assert_eq!((same.version(), reason), (t.version(), Some("not now")));
        assert_eq!(store.paths().await, before);
    }

    /// Timelake couldn't go on with the table.
    #[tokio::test]
    async fn a_version_that_breaks_the_contract_is_refused() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        // The builder refuses to drop a column of the sort order, but metadata can be made without it.
        let without = |column: &str| -> TableMetadata {
            let mut metadata = serde_json::to_value(t.metadata()).unwrap();
            let mut schema = metadata["schemas"][0].clone();
            schema["schema-id"] = 1.into();
            schema["fields"].as_array_mut().unwrap().retain(|field| field["name"] != column);
            metadata["schemas"].as_array_mut().unwrap().push(schema);
            metadata["current-schema-id"] = 1.into();
            serde_json::from_value(metadata).unwrap()
        };
        let unset = t.metadata_builder().remove_properties(&["timelake.time-column".into()]).unwrap();
        for (next, why) in [
            (with(&t, "timelake.series-key", "value"), "fixed when the table is created"),
            (unset.build().unwrap().metadata, "fixed when the table is created"),
            (without("device"), "device"),
        ] {
            let commit = t.commit_metadata::<()>(|_| {
                let next = next.clone();
                Box::pin(async move { Ok(ControlFlow::Continue(next)) })
            });
            match commit.await {
                Err(Error::Invalid(e)) => assert!(e.contains(why) && e.contains("iot.r"), "{e}"),
                other => panic!("{why}: {other:?}"),
            }
        }
        assert_eq!(reopen(&store).table("iot.r").await.unwrap().version(), t.version());

        // A column that isn't in the key can go.
        let next = without("value");
        let (table, _) = t
            .commit_metadata::<()>(|_| {
                let next = next.clone();
                Box::pin(async move { Ok(ControlFlow::Continue(next)) })
            })
            .await
            .unwrap();
        assert!(table.schema().field_with_name("value").is_err());
    }
}
