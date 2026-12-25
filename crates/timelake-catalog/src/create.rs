//! Creating tables, as another engine describes them. With `timelake.*` settings among its properties, a table becomes a
//! Timelake table, laid out as the engine lays out its own; without, it is a plain Iceberg table.
//!
//! An engine can create a table with its first rows in one step. It asks what the table will be
//! ([`Catalog::stage_table`]), writes the files, and then commits the whole table: its definition, with the ids that it
//! was given and that its files have, and the snapshot.

use std::collections::HashMap;

use iceberg::spec::{
    FormatVersion, PartitionField, Schema, SortOrder, TableMetadata, TableMetadataBuilder, UnboundPartitionField,
    UnboundPartitionSpec,
};
use iceberg::{TableRequirement, TableUpdate};
use timelake::{Lake, Table, TableName};
use uuid::Uuid;

use crate::catalog::Catalog;
use crate::commit::Commit;
use crate::error::{Error, Result};
use crate::guard;

/// The format version, as engines ask for one among a new table's properties. It isn't kept as a property.
const FORMAT_VERSION: &str = "format-version";

const OTHER_LAYOUT: &str = "the partitioning and the sort order of a Timelake table follow from its settings \
                            (timelake.time-column, timelake.series-key, and timelake.chunk-interval). Leave them out, or \
                            give the same";

/// A table to create.
#[derive(Clone, Debug)]
pub struct NewTable {
    /// Its columns. Field ids are assigned anew, as the API says.
    pub schema: Schema,
    /// Its partitioning, if it has one of its own: that of a Timelake table follows from its settings.
    pub partition_spec: Option<UnboundPartitionSpec>,
    /// Its sort order, with the same exception.
    pub sort_order: Option<SortOrder>,
    /// Where it is to be: only the place that its name gives it is possible.
    pub location: Option<String>,
    /// Its properties. With `timelake.time-column` it is a time-series table.
    pub properties: HashMap<String, String>,
}

impl Catalog {
    /// Creates a table in a namespace that exists.
    ///
    /// [`Error::AlreadyExists`] if there is one with that name. If files of another program are where it would be, or of
    /// something that Timelake can't write to, that is an [`Error::BadRequest`].
    pub async fn create_table(&self, name: &TableName, new: NewTable) -> Result<Table> {
        self.namespace(name.namespace()).await?;
        let metadata = metadata(self.lake(), name, new)?;
        let (lake, table) = (self.lake().clone(), name.clone());
        // In its own task: a client that hangs up doesn't stop it halfway.
        tokio::spawn(async move { lake.create_table_from_metadata(&table, metadata).await })
            .await
            .unwrap_or_else(|e| Err(timelake::Error::CommitUnknown(format!("{name}: {e}"))))
            .map_err(Error::of_commit)
    }

    /// What a table will be that the client creates with its first commit ([`Catalog::commit`], with
    /// `assert-create`). The table isn't there until then, and somebody else can create it first. The errors are those of
    /// [`create_table`](Self::create_table).
    ///
    /// The place is reserved for the table ([`Lake::reserve_table`]), so that a drop that deletes the client's files
    /// doesn't go unnoticed. If the client gives up, a drop with `purge` deletes what it wrote.
    pub async fn stage_table(&self, name: &TableName, new: NewTable) -> Result<TableMetadata> {
        self.namespace(name.namespace()).await?;
        let metadata = metadata(self.lake(), name, new)?;
        self.lake().reserve_table(name, metadata.uuid()).await.map_err(Error::of_commit)?;
        Ok(metadata)
    }

    /// Creates the table that `commit` describes, with the snapshots that it adds.
    pub(crate) async fn create_with(&self, name: &TableName, commit: Commit) -> Result<Table> {
        self.namespace(name.namespace()).await?;
        match self.lake().table(name.clone()).await {
            Err(timelake::Error::NotFound(_)) => {}
            found => return self.created_before(&found?, &commit).await,
        }
        let has_uuid = commit.updates.iter().any(|u| matches!(u, TableUpdate::AssignUuid { .. }));
        if commit.snapshots().next().is_some() && !has_uuid {
            return Err(Error::BadRequest(format!(
                "{name}: a commit that creates a table with rows has to say for which one they were written \
                 (assign-uuid, with the table-uuid that stage-create returned)"
            )));
        }
        let metadata = defined(name, &self.lake().table_location(name), &commit)?;
        let base = self.lake().table_to_be(name, metadata).map_err(Error::of_commit)?;
        let first = commit.without_definition();
        first.check(name, base.metadata())?;
        guard::check_request(&base, &first)?;
        let files = match guard::new_files(&base, &first).await {
            Ok(files) => files,
            Err(e) => return Err(self.why_unreadable(name, base.metadata().uuid(), e).await),
        };
        let builder = TableMetadataBuilder::new_from_metadata(base.metadata().clone(), None);
        let next = first.apply(name, builder)?.unwrap_or_else(|| base.metadata().clone());
        guard::check(&base, &next, &files).await?.map_err(|why| Error::BadRequest(format!("{name}: {why}")))?;
        match self.lake().create_table_from_metadata(name, next).await {
            Err(timelake::Error::AlreadyExists(_)) => self.created_before(&self.table(name).await?, &commit).await,
            created => created.map_err(Error::of_commit),
        }
    }

    /// The answer to a commit that creates a table, where `table` is there: the client that created it may ask again,
    /// without having got the first answer.
    async fn created_before(&self, table: &Table, commit: &Commit) -> Result<Table> {
        let (name, has_files) = (table.name(), commit.snapshots().next().is_some());
        let asked = commit.updates.iter().rev().find_map(|u| match u {
            TableUpdate::AssignUuid { uuid } => Some(*uuid),
            _ => None,
        });
        if asked != Some(table.metadata().uuid()) {
            if let Some(uuid) = asked.filter(|_| has_files) {
                use timelake::Error as E;
                match self.lake().check_reservation(name, uuid).await {
                    Ok(()) | Err(E::AlreadyExists(_) | E::NotFound(_)) => {}
                    // The client's own was there before this one, and its files were kept. Or that can't be told.
                    Err(e) => return Err(Error::of_commit(e)),
                }
            }
            return Err(Error::CommitFailed(format!("Table already exists: {name}")));
        }
        if !has_files || commit.is_done(table.metadata()) {
            return Ok(table.clone());
        }
        // Nobody else has the UUID. Told that it failed, the client would delete files that the table can still have.
        Err(Error::CommitStateUnknown(format!(
            "{name} was created by this client, and doesn't have the commit's snapshots, or not any more"
        )))
    }

    /// The error of a commit whose files can't be read, which is `error` if no drop has deleted them.
    async fn why_unreadable(&self, name: &TableName, uuid: Uuid, error: Error) -> Error {
        match self.lake().check_reservation(name, uuid).await {
            Err(gone @ (timelake::Error::NotFound(_) | timelake::Error::CommitUnknown(_))) => Error::of_commit(gone),
            _ => error,
        }
    }
}

/// Whether an update says what a table is, and not what is in it.
fn is_definition(update: &TableUpdate) -> bool {
    use TableUpdate as U;
    matches!(
        update,
        U::AssignUuid { .. }
            | U::UpgradeFormatVersion { .. }
            | U::AddSchema { .. }
            | U::SetCurrentSchema { .. }
            | U::AddSpec { .. }
            | U::SetDefaultSpec { .. }
            | U::AddSortOrder { .. }
            | U::SetDefaultSortOrder { .. }
            | U::SetLocation { .. }
            | U::SetProperties { .. }
            | U::RemoveProperties { .. }
    )
}

impl Commit {
    /// Whether it creates the table, which must not be there.
    pub(crate) fn creates(&self) -> bool {
        self.requirements.contains(&TableRequirement::NotExist)
    }

    /// What is left to do once the table is defined.
    fn without_definition(&self) -> Self {
        Self {
            requirements: self.requirements.iter().filter(|r| **r != TableRequirement::NotExist).cloned().collect(),
            updates: self.updates.iter().filter(|u| !is_definition(u)).cloned().collect(),
        }
    }
}

/// The metadata of the new table that a commit defines, without its snapshots.
///
/// The builder numbers what a new table has anew. The client's files have the numbers that it was given for the same
/// definition, so they come out the same. If any doesn't, that is an error, as the files would be read wrongly.
fn defined(name: &TableName, location: &str, commit: &Commit) -> Result<TableMetadata> {
    let bad = |why: &str| Error::BadRequest(format!("{name}: {why}"));
    let invalid = |e: iceberg::Error| bad(e.message());
    let Some(schema) = commit.schemas().next() else {
        return Err(bad("there is no such table, and a commit that creates it needs a schema (add-schema)"));
    };
    let specs =
        || commit.updates.iter().filter_map(|u| if let TableUpdate::AddSpec { spec } = u { Some(spec) } else { None });
    let orders = || {
        commit.updates.iter().filter_map(|u| match u {
            TableUpdate::AddSortOrder { sort_order } => Some(sort_order),
            _ => None,
        })
    };
    let spec = specs().next().cloned().unwrap_or_else(|| UnboundPartitionSpec::builder().build());
    let order = orders().next().cloned().unwrap_or_else(SortOrder::unsorted_order);
    let (at, version) = (location.to_string(), FormatVersion::V2);
    let mut builder =
        TableMetadataBuilder::new(schema.clone(), spec, order, at, version, HashMap::new()).map_err(invalid)?;
    for update in commit.updates.iter().filter(|u| is_definition(u)) {
        if let TableUpdate::SetLocation { location: given } = update {
            check_location(location, given).map_err(|why| bad(&why))?;
            continue;
        }
        builder = update.clone().apply(builder).map_err(invalid)?;
    }
    let metadata = builder.build().map_err(invalid)?.metadata;
    if metadata.format_version() != FormatVersion::V2 {
        return Err(bad(&other_format_version(metadata.format_version() as u8)));
    }
    let same_schema = |s: &Schema| metadata.schema_by_id(s.schema_id()).is_some_and(|found| **found == *s);
    let same_order = |o: &SortOrder| metadata.sort_order_by_id(o.order_id).is_some_and(|found| **found == *o);
    let same_spec = |s: &UnboundPartitionSpec| {
        let found = s.spec_id().map_or(Some(metadata.default_partition_spec()), |id| metadata.partition_spec_by_id(id));
        found.is_some_and(|found| {
            let same = |(a, b): (&UnboundPartitionField, &PartitionField)| {
                a.source_id == b.source_id && a.field_id.is_none_or(|id| id == b.field_id)
            };
            found.fields().len() == s.fields().len() && s.fields().iter().zip(found.fields()).all(same)
        })
    };
    if commit.schemas().all(same_schema) && specs().all(same_spec) && orders().all(same_order) {
        return Ok(metadata);
    }
    Err(bad("the ids of its columns, partitions, or sort order aren't those of a new table. Ask for them first \
         (stage-create), and commit what that returns"))
}

/// Whether `spec`, of a request for a table with `schema`, partitions as `table` does. An engine that plans a statement
/// before it creates the table has to be told of its partitions there.
fn partitions_as(table: &TableMetadata, schema: &Schema, spec: &UnboundPartitionSpec) -> bool {
    let ours = table
        .default_partition_spec()
        .fields()
        .iter()
        .map(|f| (column(table.current_schema(), f.source_id), f.transform));
    spec.fields().iter().map(|f| (column(schema, f.source_id), f.transform)).eq(ours)
}

/// The same for its sort order.
fn sorts_as(table: &TableMetadata, schema: &Schema, order: &SortOrder) -> bool {
    let ours = table.default_sort_order().fields.iter();
    let ours = ours.map(|f| (column(table.current_schema(), f.source_id), f.transform, f.direction, f.null_order));
    order.fields.iter().map(|f| (column(schema, f.source_id), f.transform, f.direction, f.null_order)).eq(ours)
}

fn column(schema: &Schema, id: i32) -> Option<&str> {
    schema.name_by_field_id(id)
}

/// Errors with the reason if a table that belongs at `location` can't be at the place that a client gives.
fn check_location(location: &str, given: &str) -> Result<(), String> {
    if given.trim_end_matches('/') == location {
        return Ok(());
    }
    Err(format!("a table here is where its name says, at {location}, and can't be at {given}"))
}

fn other_format_version(version: impl std::fmt::Display) -> String {
    format!("tables here have Iceberg format version 2, and not {version}")
}

/// The first metadata of the table.
fn metadata(lake: &Lake, name: &TableName, new: NewTable) -> Result<TableMetadata> {
    let bad = |why: String| Error::BadRequest(format!("{name}: {why}"));
    let location = lake.table_location(name);
    if let Some(given) = new.location {
        check_location(&location, &given).map_err(bad)?;
    }
    let mut properties = new.properties;
    if let Some(version) = properties.remove(FORMAT_VERSION).filter(|version| version.trim() != "2") {
        return Err(bad(other_format_version(version)));
    }
    let partition_spec = new.partition_spec.filter(|spec| !spec.fields().is_empty());
    let sort_order = new.sort_order.filter(|order| !order.fields.is_empty());
    if guard::is_timelake(&properties) {
        let table = lake
            .time_series_metadata(name, new.schema.clone(), properties)
            .map_err(|e| bad(Error::of_commit(e).to_string()))?;
        let is_same = partition_spec.is_none_or(|spec| partitions_as(&table, &new.schema, &spec))
            && sort_order.is_none_or(|order| sorts_as(&table, &new.schema, &order));
        return if is_same { Ok(table) } else { Err(bad(OTHER_LAYOUT.into())) };
    }
    let partition_spec = partition_spec.unwrap_or_else(|| UnboundPartitionSpec::builder().build());
    let sort_order = sort_order.unwrap_or_else(SortOrder::unsorted_order);
    TableMetadataBuilder::new(new.schema, partition_spec, sort_order, location, FormatVersion::V2, properties)
        .and_then(TableMetadataBuilder::build)
        .map(|built| built.metadata)
        .map_err(|e| bad(e.message().to_string()))
}
