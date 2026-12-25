//! Creating tables, as another engine describes them. With `timelake.*` settings among its properties, a table becomes a
//! Timelake table, laid out as the engine lays out its own; without, it is a plain Iceberg table.

use std::collections::HashMap;

use iceberg::spec::{FormatVersion, Schema, SortOrder, TableMetadata, TableMetadataBuilder, UnboundPartitionSpec};
use timelake::{Lake, Table, TableName};

use crate::catalog::Catalog;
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

/// The first metadata of the table.
fn metadata(lake: &Lake, name: &TableName, new: NewTable) -> Result<TableMetadata> {
    let bad = |why: String| Error::BadRequest(format!("{name}: {why}"));
    let location = lake.table_location(name);
    if let Some(given) = new.location.filter(|given| given.trim_end_matches('/') != location) {
        return Err(bad(format!("a table here is where its name says, at {location}, and can't be at {given}")));
    }
    let mut properties = new.properties;
    if let Some(version) = properties.remove(FORMAT_VERSION).filter(|version| version.trim() != "2") {
        return Err(bad(format!("tables here have Iceberg format version 2, and not {version}")));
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
