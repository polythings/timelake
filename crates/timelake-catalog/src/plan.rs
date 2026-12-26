//! Scan planning: which data files a client has to read for its query.

use std::sync::Arc;

use iceberg::spec::{DataFile, Literal, NestedFieldRef, Schema, SnapshotRef, TableMetadata};
use serde_json::Value;
use timelake::arrow::datatypes::DataType;
use timelake::datafusion::common::Column;
use timelake::{Table, TableName};

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::filter::{Columns, condition};

/// A scan of a table, as a client asks for it.
#[derive(Clone, Debug)]
pub struct Scan {
    /// The snapshot to read: the newest one if there is none here.
    pub snapshot_id: Option<i64>,
    /// Which rows, as the REST API writes it (`Predicate`): all if there is none here.
    pub filter: Option<Value>,
    /// Whether `filter` has the columns' names as they are written.
    pub case_sensitive: bool,
    /// Whether `filter` has the names that the columns had at the snapshot, and not those of today.
    pub use_snapshot_schema: bool,
}

impl Default for Scan {
    fn default() -> Self {
        Self { snapshot_id: None, filter: None, case_sensitive: true, use_snapshot_schema: false }
    }
}

/// A data file that a scan has to read.
#[derive(Clone, Debug)]
pub struct ScannedFile {
    /// The file.
    pub file: Arc<DataFile>,
    /// The id of its partition spec.
    pub spec_id: i32,
    /// Its partition values, in the order of the spec's fields.
    pub partition: Vec<Value>,
}

impl Catalog {
    /// The data files to read for a scan of a table: those that can have rows for which the filter is true, by the
    /// bounds of their columns. The client has to filter the rows of each.
    ///
    /// [`Error::Unsupported`] if rows of the table are marked as deleted (merge-on-read).
    pub async fn plan(&self, name: &TableName, scan: &Scan) -> Result<Vec<ScannedFile>> {
        let table = self.table(name).await?;
        let metadata = table.metadata();
        let snapshot = match scan.snapshot_id {
            Some(id) => Some(
                metadata
                    .snapshot_by_id(id)
                    .ok_or_else(|| Error::BadRequest(format!("{name} has no snapshot {id}. It may have expired")))?,
            ),
            None => metadata.current_snapshot(),
        };
        let Some(snapshot) = snapshot else { return Ok(vec![]) };
        let columns = Named { table: &table, snapshot, scan };
        let filter = scan.filter.as_ref().and_then(|filter| condition(filter, false, &columns));
        let files = table.files_for(snapshot, filter.as_ref()).await.map_err(|e| match e {
            timelake::Error::Invalid(why) => Error::Unsupported(why),
            e => e.into(),
        })?;
        files
            .into_iter()
            .map(|(spec_id, file)| {
                let partition = partition_values(metadata, spec_id, &file.data_file)?;
                Ok(ScannedFile { file: file.data_file, spec_id, partition })
            })
            .collect()
    }
}

/// The columns of the table by the names in a scan's filter.
struct Named<'a> {
    table: &'a Table,
    snapshot: &'a SnapshotRef,
    scan: &'a Scan,
}

impl Columns for Named<'_> {
    /// If the client doesn't say of which time the name is (`PyIceberg` 0.12 doesn't), it has to mean the same column at
    /// both.
    fn by_name(&self, name: &str) -> Option<(Column, DataType)> {
        let metadata = self.table.metadata();
        let is_named = |field: &&NestedFieldRef| {
            field.name == name || (!self.scan.case_sensitive && field.name.to_lowercase() == name.to_lowercase())
        };
        // One, or it isn't clear which.
        let find = |schema: &Schema| {
            let mut found = schema.as_struct().fields().iter().filter(is_named);
            found.next().filter(|_| found.next().is_none()).map(|field| field.id)
        };
        let then = self.snapshot.schema(metadata).ok();
        let then = || find(then.as_deref()?);
        let id = if self.scan.use_snapshot_schema {
            then()?
        } else {
            let now = find(metadata.current_schema())?;
            if self.scan.snapshot_id.is_some() && then() != Some(now) {
                return None;
            }
            now
        };
        self.by_id(id.into())
    }

    fn by_id(&self, id: i64) -> Option<(Column, DataType)> {
        let schema = self.table.metadata().current_schema();
        let field = schema.as_struct().fields().iter().find(|field| i64::from(field.id) == id)?;
        let ty = self.table.schema().field_with_name(&field.name).ok()?.data_type().clone();
        Some((Column::from_name(&field.name), ty))
    }
}

/// The partition values of a file, as JSON.
fn partition_values(metadata: &TableMetadata, spec_id: i32, file: &DataFile) -> Result<Vec<Value>> {
    let unreadable = |what: String| Error::Internal(format!("{}: {what}", file.file_path()));
    let spec = metadata
        .partition_spec_by_id(spec_id)
        .ok_or_else(|| unreadable(format!("there is no partition spec {spec_id}")))?;
    // The column that it was partitioned by can be gone by now.
    let types = std::iter::once(metadata.current_schema())
        .chain(metadata.schemas_iter())
        .find_map(|schema| spec.partition_type(schema).ok())
        .ok_or_else(|| unreadable(format!("the columns of partition spec {spec_id} aren't known")))?;
    file.partition()
        .iter()
        .zip(types.fields())
        .map(|(value, field)| {
            let value = value.cloned().map(|value: Literal| value.try_into_json(&field.field_type));
            Ok(value.transpose().map_err(|e| unreadable(e.to_string()))?.unwrap_or(Value::Null))
        })
        .collect()
}
