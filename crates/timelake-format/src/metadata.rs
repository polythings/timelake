//! Iceberg table metadata (`vN.metadata.json`) through lakekit (`lakekit_iceberg::Metadata`: read
//! as JSON, so fields Timelake doesn't know are kept, and updated the way iceberg-rust's metadata
//! builder updates it), and what Timelake reads from it ([`TimelakeMetadata`]): the contract,
//! batch ids, columns, the time partition, the Arrow schema, and the snapshots expiry looks at.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
pub use lakekit_iceberg::metadata::{Metadata, NewSnapshot};
use serde_json::Value;

use crate::error::{WriteError, WriteResult};
use crate::iceberg::PartitionField;
use crate::{Chunk, Contract, IcebergType, summary};

/// The Arrow metadata key carrying an Iceberg field id, as Parquet and iceberg-rust use it.
pub const FIELD_ID_KEY: &str = "PARQUET:field_id";

fn corrupt(what: &str) -> WriteError {
    WriteError::Corrupt(format!("table metadata: {what}"))
}

/// What Timelake reads from table metadata, besides what lakekit reads.
pub trait TimelakeMetadata {
    /// The Timelake contract in the properties.
    fn contract(&self) -> WriteResult<Contract>;
    /// Whether the current snapshot or one of its ancestors committed batch `batch_id`
    /// (`timelake.batch-id`).
    fn history_has_batch(&self, batch_id: &str) -> bool;
    /// The current schema's top-level columns.
    fn columns(&self) -> WriteResult<Vec<Column>>;
    /// The current schema as Arrow, fields carrying their Iceberg field ids (as iceberg-rust's
    /// `schema_to_arrow_schema` makes it).
    fn arrow_schema(&self) -> WriteResult<SchemaRef>;
    /// The partition field, for tables partitioned by time. A spec of more than one field is an
    /// error: Timelake partitions by time alone.
    fn partition_field(&self) -> WriteResult<Option<PartitionField>>;
    /// Every snapshot with a manifest list.
    fn snapshot_list(&self) -> Vec<SnapshotRef>;
    /// The snapshots a branch or tag points at (`main` among them).
    fn referenced_snapshots(&self) -> HashSet<i64>;
}

impl TimelakeMetadata for Metadata {
    fn contract(&self) -> WriteResult<Contract> {
        Ok(Contract::from_properties(&self.properties())?)
    }

    fn history_has_batch(&self, batch_id: &str) -> bool {
        self.ancestors().iter().any(|s| s.summary.get(summary::BATCH_ID).map(String::as_str) == Some(batch_id))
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

    fn arrow_schema(&self) -> WriteResult<SchemaRef> {
        let fields = struct_fields(self.schema_json()?)?;
        Ok(Arc::new(Schema::new(fields)))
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
}

impl Operation {
    /// The name in the snapshot summary.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Replace => "replace",
            Self::Delete => "delete",
        }
    }
}

fn struct_fields(schema: &Value) -> WriteResult<Vec<Field>> {
    let fields = schema.get("fields").and_then(Value::as_array).ok_or_else(|| corrupt("schema without fields"))?;
    fields.iter().map(field).collect()
}

fn field(f: &Value) -> WriteResult<Field> {
    let name = f.get("name").and_then(Value::as_str).ok_or_else(|| corrupt("field without a name"))?;
    let id = f.get("id").and_then(Value::as_i64).ok_or_else(|| corrupt("field without an id"))?;
    let required = f.get("required").and_then(Value::as_bool).unwrap_or(false);
    let ty = data_type(f.get("type").ok_or_else(|| corrupt("field without a type"))?)?;
    Ok(Field::new(name, ty, !required).with_metadata(HashMap::from([(FIELD_ID_KEY.into(), id.to_string())])))
}

fn data_type(t: &Value) -> WriteResult<DataType> {
    if let Some(name) = t.as_str() {
        return primitive(&IcebergType::named(name));
    }
    match t.get("type").and_then(Value::as_str) {
        Some("struct") => Ok(DataType::Struct(Fields::from(struct_fields(t)?))),
        Some("list") => {
            let id = t.get("element-id").and_then(Value::as_i64).ok_or_else(|| corrupt("list without element-id"))?;
            let required = t.get("element-required").and_then(Value::as_bool).unwrap_or(false);
            let element = data_type(t.get("element").ok_or_else(|| corrupt("list without element"))?)?;
            let field = Field::new("element", element, !required)
                .with_metadata(HashMap::from([(FIELD_ID_KEY.into(), id.to_string())]));
            Ok(DataType::List(Arc::new(field)))
        }
        Some("map") => {
            let id = |k: &str| t.get(k).and_then(Value::as_i64).ok_or_else(|| corrupt("map without ids"));
            let meta = |id: i64| HashMap::from([(FIELD_ID_KEY.to_string(), id.to_string())]);
            let key = data_type(t.get("key").ok_or_else(|| corrupt("map without key"))?)?;
            let value = data_type(t.get("value").ok_or_else(|| corrupt("map without value"))?)?;
            let value_required = t.get("value-required").and_then(Value::as_bool).unwrap_or(false);
            let entries = Field::new(
                "key_value",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", key, false).with_metadata(meta(id("key-id")?)),
                    Field::new("value", value, !value_required).with_metadata(meta(id("value-id")?)),
                ])),
                false,
            );
            Ok(DataType::Map(Arc::new(entries), false))
        }
        _ => Err(corrupt("unknown type")),
    }
}

fn primitive(t: &IcebergType) -> WriteResult<DataType> {
    t.arrow_type().ok_or_else(|| corrupt(&format!("unknown type {t}")))
}
