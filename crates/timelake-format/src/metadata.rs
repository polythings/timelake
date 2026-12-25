//! Iceberg table metadata (`vN.metadata.json`) through lakekit (`lakekit_iceberg::Metadata`: read
//! as JSON, so fields Timelake doesn't know are kept, and updated the way iceberg-rust's metadata
//! builder updates it; lakekit gives its schema as Arrow too), and what Timelake reads from it
//! ([`TimelakeMetadata`]): the contract, batch ids, columns, the time partition, and the snapshots
//! expiry looks at.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::SchemaRef;

use lakekit_iceberg::arrow::{data_type, schema_to_arrow};
use lakekit_iceberg::metadata::Snapshot;
pub use lakekit_iceberg::metadata::{Metadata, NewSnapshot};
use serde_json::{Map, Value};

use crate::changed_rows::OldRows;
use crate::commit::{PastSnapshot, by_field_id_after};
use crate::error::{WriteError, WriteResult};
use crate::history::{Commit, RolledBack};
use crate::iceberg::PartitionField;
use crate::keys::{ColumnHistory, PastColumn, PastPartitionSpec, PastSchema, PastSortOrder};
use crate::{Chunk, Contract, IcebergType, summary};

pub use lakekit_iceberg::arrow::FIELD_ID_KEY;

fn corrupt(what: &str) -> WriteError {
    WriteError::Corrupt(format!("table metadata: {what}"))
}

fn id(value: &Value, key: &str) -> Option<i32> {
    value.get(key)?.as_i64()?.try_into().ok()
}

fn past_schema(schema: &Value) -> WriteResult<PastSchema> {
    let columns = past_columns(schema).ok_or_else(|| corrupt("a schema"))?;
    Ok(PastSchema { id: id(schema, "schema-id").unwrap_or(0), columns })
}

/// The fields of a schema or of a struct.
fn past_columns(of: &Value) -> Option<Vec<PastColumn>> {
    let column = |f: &Value| {
        let required = f.get("required").and_then(Value::as_bool).unwrap_or(false);
        let has_default = f.get("initial-default").is_some_and(|v| !v.is_null());
        let (name, inside) = (f.get("name")?.as_str()?.to_string(), fields_inside(f.get("type")?)?);
        Some(PastColumn { id: id(f, "id")?, name, required, has_default, inside })
    };
    of.get("fields")?.as_array()?.iter().map(column).collect()
}

/// The fields inside a column of an Iceberg type, with Iceberg's names for those of lists and maps.
fn fields_inside(iceberg_type: &Value) -> Option<Vec<PastColumn>> {
    let part = |name: &str| {
        let required = iceberg_type.get(format!("{name}-required")).and_then(Value::as_bool).unwrap_or(name == "key");
        let inside = fields_inside(iceberg_type.get(name)?)?;
        let id = id(iceberg_type, &format!("{name}-id"))?;
        Some(PastColumn { id, name: name.into(), required, has_default: false, inside })
    };
    match iceberg_type.get("type").and_then(Value::as_str) {
        Some("struct") => past_columns(iceberg_type),
        Some("list") => Some(vec![part("element")?]),
        Some("map") => Some(vec![part("key")?, part("value")?]),
        _ => Some(vec![]),
    }
}

fn past_sort_order(order: &Value) -> Option<PastSortOrder> {
    let fields = order.get("fields")?.as_array()?;
    let is = |f: &Value, key: &str, value: &str| f.get(key).and_then(Value::as_str) == Some(value);
    let ascending =
        |f: &Value| is(f, "transform", "identity") && is(f, "direction", "asc") && is(f, "null-order", "nulls-first");
    Some(PastSortOrder {
        id: id(order, "order-id")?,
        columns: fields.iter().map(|f| id(f, "source-id")).collect::<Option<_>>()?,
        ascending: fields.iter().all(ascending),
    })
}

fn past_partition_spec(id: i32, fields: &Value) -> PastPartitionSpec {
    // What can't be read is no reason not to read the table. It equals no setting, so nothing is written.
    let field = |f: &Value| {
        let transform = f.get("transform").and_then(Value::as_str).unwrap_or("unknown");
        (self::id(f, "source-id").unwrap_or_default(), transform.to_string())
    };
    PastPartitionSpec { id, fields: fields.as_array().map_or(&[][..], Vec::as_slice).iter().map(field).collect() }
}

/// What Timelake reads from table metadata, besides what lakekit reads.
pub trait TimelakeMetadata {
    /// The Timelake contract in the properties, with the names the key columns have now.
    fn contract(&self) -> WriteResult<Contract>;
    /// The columns, now and in earlier schemas.
    fn column_history(&self) -> WriteResult<ColumnHistory>;
    /// Whether the current snapshot or one of its ancestors committed batch `batch_id`
    /// (`timelake.batch-id`).
    fn history_has_batch(&self, batch_id: &str) -> bool;
    /// The sequence number after which all commits went by field ids ([`by_field_id_after`]).
    fn by_field_id_after(&self) -> i64;
    /// The current schema's top-level columns.
    fn columns(&self) -> WriteResult<Vec<Column>>;
    /// The current schema as Arrow's, without the columns whose type has no Arrow form (`variant`):
    /// a reader can still read the others.
    fn readable_schema(&self) -> WriteResult<SchemaRef>;
    /// The partition field, for tables partitioned by time. A spec of more than one field is an
    /// error: Timelake partitions by time alone.
    fn partition_field(&self) -> WriteResult<Option<PartitionField>>;
    /// Every snapshot with a manifest list.
    fn snapshot_list(&self) -> Vec<SnapshotRef>;
    /// The snapshots a branch or tag points at (`main` among them).
    fn referenced_snapshots(&self) -> HashSet<i64>;
    /// This metadata with table property `key` set to `value`.
    fn with_property(&self, key: &str, value: &str) -> WriteResult<Metadata>;
    /// Which snapshot became the current one when (ms since the epoch), oldest first.
    fn snapshot_log(&self) -> Vec<(i64, i64)>;
    /// The record `known` of what rollbacks took out of the history, with what this metadata shows.
    fn rolled_back(&self, known: &RolledBack) -> RolledBack;
    /// The current snapshot and its ancestors, newest first, as far as they are there, and what each did to the rows
    /// that the table had.
    fn past_commits(&self) -> Vec<(Commit, OldRows)>;
}

impl TimelakeMetadata for Metadata {
    fn contract(&self) -> WriteResult<Contract> {
        Ok(Contract::of_table(&self.properties(), &self.column_history()?)?)
    }

    fn column_history(&self) -> WriteResult<ColumnHistory> {
        let current = past_schema(self.schema_json()?)?;
        let list = |key: &str| self.as_json().get(key).and_then(Value::as_array).map_or(&[][..], Vec::as_slice);
        let mut schemas = list("schemas").iter().map(past_schema).collect::<WriteResult<Vec<_>>>()?;
        if schemas.is_empty() {
            // Format v1 may have the current schema only.
            schemas.push(current.clone());
        }
        let mut orders: Vec<&Value> = list("sort-orders").iter().collect();
        orders.sort_by_key(|o| o.get("order-id").and_then(Value::as_i64));
        let read = |spec: &Value| Some(past_partition_spec(id(spec, "spec-id")?, spec.get("fields")?));
        let mut partition_specs: Vec<_> = list("partition-specs").iter().filter_map(read).collect();
        if partition_specs.is_empty() {
            // Format v1 may have the current one only.
            let (id, fields) = self.partition_spec_json()?;
            partition_specs.push(past_partition_spec(id, fields));
        }
        Ok(ColumnHistory {
            schemas,
            current: current.id,
            sort_orders: orders.into_iter().filter_map(past_sort_order).collect(),
            partition_specs,
        })
    }

    fn history_has_batch(&self, batch_id: &str) -> bool {
        self.ancestors().iter().any(|s| s.summary.get(summary::BATCH_ID).map(String::as_str) == Some(batch_id))
    }

    fn by_field_id_after(&self) -> i64 {
        // Not `ancestors`, which reads them all: the current one tells in most cases.
        let history = std::iter::successors(self.current_snapshot(), |s| self.snapshot(s.parent_snapshot_id?));
        let past = history.map(|s| {
            let operation = s.summary.get("operation").map_or("", String::as_str);
            PastSnapshot::new(&s.summary, operation, s.sequence_number)
        });
        by_field_id_after(past, self.next_sequence_number() - 1)
    }

    fn columns(&self) -> WriteResult<Vec<Column>> {
        let fields = self.schema_json()?.get("fields").and_then(Value::as_array);
        let fields = fields.ok_or_else(|| corrupt("schema without fields"))?;
        fields
            .iter()
            .map(|f| {
                Ok(Column {
                    id: f
                        .get("id")
                        .and_then(Value::as_i64)
                        .and_then(|id| i32::try_from(id).ok())
                        .ok_or_else(|| corrupt("field id"))?,
                    name: f
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or_else(|| corrupt("field without a name"))?
                        .to_string(),
                    iceberg_type: f.get("type").and_then(Value::as_str).map_or(IcebergType::Nested, IcebergType::named),
                    required: f.get("required").and_then(Value::as_bool).unwrap_or(false),
                })
            })
            .collect()
    }

    fn readable_schema(&self) -> WriteResult<SchemaRef> {
        let mut schema = self.schema()?;
        schema.fields.retain(|f| data_type(&f.ty).is_ok());
        Ok(Arc::new(schema_to_arrow(&schema)?))
    }

    fn partition_field(&self) -> WriteResult<Option<PartitionField>> {
        let (_, fields) = self.partition_spec_json()?;
        let fields = fields.as_array().map_or(&[][..], Vec::as_slice);
        let field = match fields {
            [] => return Ok(None),
            [field] => field,
            _ => {
                return Err(WriteError::invalid(format!(
                    "{} partition fields: only one, by time, is supported",
                    fields.len()
                )));
            }
        };
        let transform = field.get("transform").and_then(Value::as_str);
        let Some(chunk) = transform.and_then(Chunk::from_transform) else {
            return Err(WriteError::invalid(format!("unsupported partition transform {transform:?}")));
        };
        let name = field.get("name").and_then(Value::as_str).ok_or_else(|| corrupt("partition field name"))?;
        let field_id = field
            .get("field-id")
            .and_then(Value::as_i64)
            .and_then(|id| i32::try_from(id).ok())
            .ok_or_else(|| corrupt("partition field id"))?;
        Ok(Some(PartitionField { name: name.to_string(), field_id, chunk }))
    }

    fn snapshot_list(&self) -> Vec<SnapshotRef> {
        self.snapshots()
            .into_iter()
            .filter_map(|s| {
                Some(SnapshotRef {
                    id: s.snapshot_id,
                    timestamp_ms: s.timestamp_ms,
                    last_value_index: s.summary.get(summary::LAST_VALUE_INDEX).cloned(),
                    manifest_list: s.manifest_list?,
                    summary: s.summary,
                })
            })
            .collect()
    }

    fn referenced_snapshots(&self) -> HashSet<i64> {
        let Some(Value::Object(refs)) = self.as_json().get("refs") else { return HashSet::new() };
        refs.values().filter_map(|r| r.get("snapshot-id")?.as_i64()).collect()
    }

    fn with_property(&self, key: &str, value: &str) -> WriteResult<Metadata> {
        let mut json = self.as_json().clone();
        let object = json.as_object_mut().ok_or_else(|| corrupt("not an object"))?;
        let properties = object.entry("properties").or_insert_with(|| Value::Object(Map::new()));
        let properties = properties.as_object_mut().ok_or_else(|| corrupt("properties"))?;
        properties.insert(key.into(), value.into());
        Ok(Metadata::from_json(json)?)
    }

    fn snapshot_log(&self) -> Vec<(i64, i64)> {
        let log = self.as_json().get("snapshot-log").and_then(Value::as_array);
        let entry = |e: &Value| Some((e.get("snapshot-id")?.as_i64()?, e.get("timestamp-ms")?.as_i64()?));
        log.map_or_default(|log| log.iter().filter_map(entry).collect())
    }

    fn rolled_back(&self, known: &RolledBack) -> RolledBack {
        let commits: Vec<_> = self
            .snapshots()
            .into_iter()
            .map(|s| Commit { id: s.snapshot_id, parent: s.parent_snapshot_id, sequence: s.sequence_number })
            .collect();
        let once_current: HashSet<i64> = self.snapshot_log().into_iter().map(|(id, _)| id).collect();
        known.updated(&commits, self.current_snapshot_id(), &once_current, self.next_sequence_number() - 1)
    }

    fn past_commits(&self) -> Vec<(Commit, OldRows)> {
        let snapshots = self.ancestors();
        let parents = snapshots.iter().skip(1).map(|s| Some(&s.summary)).chain([None]);
        let commit = |(s, parent): (&Snapshot, Option<&HashMap<String, String>>)| {
            let operation = s.summary.get("operation").map_or("", String::as_str);
            let rows = OldRows::after(operation, &s.summary, parent);
            (Commit { id: s.snapshot_id, parent: s.parent_snapshot_id, sequence: s.sequence_number }, rows)
        };
        snapshots.iter().zip(parents).map(commit).collect()
    }
}

/// A top-level column of a schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    /// Its field id.
    pub id: i32,
    /// Its name.
    pub name: String,
    /// Its Iceberg type ([`IcebergType::Nested`] for structs, lists and maps).
    pub iceberg_type: IcebergType,
    /// Whether it has a value in every row.
    pub required: bool,
}

/// A snapshot in the metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRef {
    /// Its id.
    pub id: i64,
    /// When it was made (ms since the epoch).
    pub timestamp_ms: i64,
    /// Its manifest list.
    pub manifest_list: String,
    /// Its last-value index.
    pub last_value_index: Option<String>,
    /// Its summary (`operation` among it).
    pub summary: HashMap<String, String>,
}

/// Iceberg's snapshot operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    /// Only adds files.
    Append,
    /// Replaces files with files holding the same rows (or changes no data).
    Replace,
    /// Only removes files.
    Delete,
    /// Replaces files with files holding other rows.
    Overwrite,
}

impl Operation {
    /// The name in the snapshot summary.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Replace => "replace",
            Self::Delete => "delete",
            Self::Overwrite => "overwrite",
        }
    }
}
