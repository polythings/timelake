//! What the reader needs from a table's Iceberg metadata (`vN.metadata.json`) and manifests
//! (Avro): the contract, the current schema's columns, the snapshots, and the live data files
//! with their bounds by column name. Read with `timelake_format`'s readers, as the shared write
//! path reads them.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};

use parquet::basic::TimeUnit;
use serde::Serialize;
use timelake_format::bounds::{Bound, decode};
use timelake_format::error::WriteError;
use timelake_format::iceberg::{
    Entry, ManifestContent, ManifestFile, Status, is_deletes, read_manifest, read_manifest_list, time_partition,
};
use timelake_format::metadata::{Metadata, SnapshotRef, TimelakeMetadata};
use timelake_format::{Chunk, IcebergType, LISTED_SNAPSHOTS, duration_millis, format_duration, summary};

use crate::columns::FileColumns;
use crate::error::{Error, Result};
use crate::prune::scale_to_micros;
use crate::spec::QuerySpec;

/// A top-level column of the current schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Field {
    pub id: i32,
    pub name: String,
    /// The Iceberg type, as JavaScript sees its name (`long`, `timestamptz`, …; `nested` for
    /// structs, lists and maps).
    #[serde(rename = "type")]
    pub ty: IcebergType,
    pub required: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotInfo {
    /// The snapshot id as a string: it does not fit a JavaScript number.
    pub id: String,
    pub timestamp_ms: i64,
    pub operation: String,
    pub summary: HashMap<String, String>,
}

impl From<&SnapshotRef> for SnapshotInfo {
    fn from(s: &SnapshotRef) -> Self {
        Self {
            id: s.id.to_string(),
            timestamp_ms: s.timestamp_ms,
            operation: s.summary.get(summary::OPERATION).cloned().unwrap_or_default(),
            summary: s.summary.clone(),
        }
    }
}

/// What a reader needs from the table metadata.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TableMeta {
    pub location: String,
    pub format_version: u64,
    pub schema: Vec<Field>,
    pub properties: HashMap<String, String>,
    pub time_column: Option<String>,
    pub series_key: Vec<String>,
    pub chunk: Option<Chunk>,
    pub dedup: bool,
    pub ingest_time_column: Option<String>,
    /// Partitions older than this are dropped (`90d`); `None` keeps them forever.
    pub retention: Option<String>,
    pub current_snapshot: Option<SnapshotInfo>,
    pub manifest_list: Option<String>,
    /// The last-value index, if it can be relied on ([`Contract::index_counts`](timelake_format::Contract::index_counts)).
    pub last_value_index: Option<String>,
    pub snapshot_count: usize,
    /// Newest first, at most [`LISTED_SNAPSHOTS`].
    pub snapshots: Vec<SnapshotInfo>,
    pub last_updated_ms: i64,
    /// How long a reader uses a version it loaded before checking for a newer one: the table's
    /// `version-check-interval`.
    pub version_check_interval_ms: i64,
    /// How the table's columns are found in its files.
    #[serde(skip)]
    pub columns: FileColumns,
    /// Why it can't be told which columns the key columns are, if so.
    #[serde(skip)]
    unknown_keys: Option<String>,
}

impl TableMeta {
    /// The current schema's top-level columns by field id.
    pub(crate) fn fields_by_id(&self) -> HashMap<i32, &Field> {
        by_id(&self.schema)
    }

    /// Parses `vN.metadata.json`, including the Timelake contract in its properties.
    pub fn parse(json: &str) -> Result<Self> {
        let metadata = Metadata::parse(json.as_bytes()).map_err(WriteError::from)?;
        let properties = metadata.properties();
        let contract = metadata.contract()?;
        contract.check_readable().map_err(Error::Unreadable)?;
        let schema = metadata
            .columns()?
            .into_iter()
            .map(|c| Field { id: c.id, name: c.name, ty: c.iceberg_type, required: c.required })
            .collect();
        let all = metadata.snapshot_list();
        let current = match metadata.current_snapshot_id() {
            None => None,
            // Iceberg v1 may list a snapshot's manifests in the metadata itself: such a table isn't empty.
            Some(id) => Some(all.iter().find(|s| s.id == id).ok_or_else(|| {
                WriteError::invalid(format!("snapshot {id} has no manifest list, which this reader needs"))
            })?),
        };
        let mut newest: Vec<_> = all.iter().collect();
        newest.sort_by_key(|s| Reverse((s.sequence_number, s.timestamp_ms)));
        let snapshots = newest.into_iter().take(LISTED_SNAPSHOTS).map(SnapshotInfo::from).collect();
        let columns = FileColumns::new(&metadata)?;
        let last_value_index = current.filter(|_| contract.index_counts()).and_then(|s| s.last_value_index.clone());
        Ok(Self {
            columns,
            unknown_keys: contract.unknown_keys,
            location: metadata.location().to_string(),
            format_version: u64::from(metadata.format_version()),
            schema,
            time_column: contract.time_column,
            series_key: contract.series_key,
            chunk: contract.chunk,
            dedup: contract.dedup,
            ingest_time_column: contract.ingest_time_column,
            retention: contract.retention.map(format_duration),
            properties,
            current_snapshot: current.map(SnapshotInfo::from),
            manifest_list: current.map(|s| s.manifest_list.clone()),
            last_value_index,
            snapshot_count: all.len(),
            snapshots,
            last_updated_ms: metadata.last_updated_ms(),
            version_check_interval_ms: duration_millis(contract.version_check_interval),
        })
    }

    /// Errors when `query` can't read the table's data files: without knowing the key columns, it
    /// could take readings of two series for copies of one.
    pub fn check(&self, query: &QuerySpec) -> Result<()> {
        self.unknown_keys.as_ref().map_or(Ok(()), |why| Err(Error::invalid(why.clone())))?;
        self.check_columns(query)
    }

    /// Errors when `query` names a column that the table doesn't have, or that this reader can't
    /// read: a filter on it would otherwise keep every row, and a projection drop it unnoticed.
    pub fn check_columns(&self, query: &QuerySpec) -> Result<()> {
        let Some(column) = query.named_columns().find(|c| self.columns.schema().index_of(c).is_err()) else {
            return Ok(());
        };
        Err(Error::invalid(match self.schema.iter().find(|f| f.name == *column) {
            None => format!("the table has no column {column:?}"),
            Some(f) => format!("column {column:?} has the type {}, which this reader can't read", f.ty),
        }))
    }
}

fn by_id(schema: &[Field]) -> HashMap<i32, &Field> {
    schema.iter().map(|f| (f.id, f)).collect()
}

// --- manifests ----------------------------------------------------------------------------------

/// The data manifests of a manifest list. Delete manifests (row-level deletes another engine
/// wrote) are an error: this reader doesn't apply them, and rows they delete would come back.
pub fn data_manifests(bytes: &[u8]) -> Result<Vec<ManifestFile>> {
    let manifests = read_manifest_list(bytes).map_err(WriteError::from)?;
    if let Some(m) = manifests.iter().find(|m| m.content == ManifestContent::Deletes) {
        return Err(deletes_unsupported(&m.path));
    }
    Ok(manifests)
}

fn deletes_unsupported(path: &str) -> Error {
    Error::invalid(format!(
        "the table has delete files ({path}), which this reader doesn't apply; read it with an engine that does"
    ))
}

/// The live data files of `manifest`, read from its `bytes`. Entries without sequence numbers
/// inherit the manifest's, as Iceberg says.
pub fn parse_manifest(manifest: &ManifestFile, bytes: &[u8], schema: &[Field]) -> Result<Vec<DataFile>> {
    let by_id = by_id(schema);
    read_manifest(manifest, bytes)
        .map_err(WriteError::from)?
        .iter()
        .filter(|e| e.status != Status::Deleted)
        .map(|e| {
            if is_deletes(e.file.content) {
                Err(deletes_unsupported(&e.file.path))
            } else {
                Ok(DataFile::from_entry(e, &by_id))
            }
        })
        .collect()
}

/// A live data file with its column bounds, keyed by column name.
#[derive(Debug, Clone, PartialEq)]
pub struct DataFile {
    pub path: String,
    pub size: u64,
    pub records: u64,
    /// The time partition value (hours, days or months since the epoch, by the table's chunk).
    pub partition: Option<i64>,
    /// The data sequence number: rows of a file with a higher one were written later.
    pub sequence_number: i64,
    pub lower: HashMap<String, Bound>,
    pub upper: HashMap<String, Bound>,
}

impl DataFile {
    /// A live file as the reader plans with it, bounds decoded by column name ([`decode_bound`]).
    /// `by_id` holds the current schema's columns; bounds of others are left out.
    pub(crate) fn from_entry(entry: &Entry, by_id: &HashMap<i32, &Field>) -> Self {
        let f = &entry.file;
        let bounds = |m: &BTreeMap<i32, Vec<u8>>, upper: bool| {
            m.iter()
                .filter_map(|(id, bytes)| {
                    let field = by_id.get(id)?;
                    Some((field.name.clone(), decode_bound(field, bytes, upper)?))
                })
                .collect()
        };
        Self {
            path: f.path.clone(),
            size: f.file_size,
            records: f.record_count,
            partition: time_partition(f).map(i64::from),
            sequence_number: entry.sequence_number,
            lower: bounds(&f.lower_bounds, false),
            upper: bounds(&f.upper_bounds, true),
        }
    }
}

/// A column's Iceberg bound (`bytes` in Iceberg's single-value encoding) as queries compare it:
/// nanosecond timestamps in microseconds, as queries give times (rounded outward, so the bounds
/// still contain every row).
pub(crate) fn decode_bound(f: &Field, bytes: &[u8], upper: bool) -> Option<Bound> {
    Some(match decode(&f.ty, bytes)? {
        Bound::Int(x) if f.ty.is_nanos() => Bound::Int(scale_to_micros(x, TimeUnit::NANOS, upper)),
        bound => bound,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use timelake_format::iceberg::{self as shared, write_manifest_list};

    use super::*;

    fn entry(file: shared::DataFile) -> Entry {
        Entry {
            status: Status::Added,
            snapshot_id: 1,
            sequence_number: 1,
            file_sequence_number: 1,
            file: Arc::new(file),
        }
    }

    /// Metadata of a v1 table whose current snapshot is `snapshot`.
    fn v1_metadata(current: i64, snapshots: &str) -> String {
        format!(
            r#"{{"format-version": 1, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1", "location": "s3://b/t",
                "last-updated-ms": 1, "last-column-id": 1,
                "schema": {{"type": "struct", "fields": [{{"id": 1, "name": "x", "required": false, "type": "long"}}]}},
                "partition-spec": [], "properties": {{}}, "current-snapshot-id": {current}, "snapshots": {snapshots}}}"#
        )
    }

    #[test]
    fn a_current_snapshot_without_a_manifest_list_is_an_error() {
        let inline = r#"[{"snapshot-id": 7, "timestamp-ms": 1, "summary": {}, "manifests": ["s3://b/t/m.avro"]}]"#;
        let error = TableMeta::parse(&v1_metadata(7, inline)).expect_err("not read as an empty table");
        assert!(error.to_string().contains("no manifest list"), "{error}");

        let listed = r#"[{"snapshot-id": 7, "timestamp-ms": 1, "summary": {}, "manifest-list": "s3://b/t/l.avro"}]"#;
        let meta = TableMeta::parse(&v1_metadata(7, listed)).unwrap();
        assert_eq!(meta.manifest_list.as_deref(), Some("s3://b/t/l.avro"));

        let empty = TableMeta::parse(&v1_metadata(-1, "[]")).unwrap();
        assert!(empty.current_snapshot.is_none());
    }

    #[test]
    fn nanosecond_bounds_are_microseconds() {
        let fields = [
            Field { id: 1, name: "ns".into(), ty: IcebergType::TimestamptzNs, required: true },
            Field { id: 2, name: "us".into(), ty: IcebergType::Timestamptz, required: true },
        ];
        let bound = |x: i64| x.to_le_bytes().to_vec();
        let bounds = BTreeMap::from([(1, bound(1_500_001)), (2, bound(1_500_001)), (3, bound(7))]);
        let file = shared::DataFile { lower_bounds: bounds.clone(), upper_bounds: bounds, ..Default::default() };
        let f = DataFile::from_entry(&entry(file), &by_id(&fields));
        assert_eq!((&f.lower["ns"], &f.upper["ns"]), (&Bound::Int(1500), &Bound::Int(1501)));
        assert_eq!((&f.lower["us"], &f.upper["us"]), (&Bound::Int(1_500_001), &Bound::Int(1_500_001)));
        assert_eq!(f.lower.len(), 2, "columns not in the schema are left out");
    }

    /// Delete manifests and delete files are errors, not skipped: their rows would come back.
    #[test]
    fn delete_files_are_errors() {
        let data = ManifestFile {
            path: "m.avro".into(),
            length: 1,
            content: ManifestContent::Data,
            partition_spec_id: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files: 1,
            existing_files: 0,
            deleted_files: 0,
            added_rows: 1,
            existing_rows: 0,
            deleted_rows: 0,
            partitions: None,
            first_row_id: None,
        };
        let deletes = ManifestFile { path: "d.avro".into(), content: ManifestContent::Deletes, ..data.clone() };
        let list = write_manifest_list(std::slice::from_ref(&data), 1, None, 1).unwrap();
        assert_eq!(data_manifests(&list).unwrap().iter().map(|m| m.path.as_str()).collect::<Vec<_>>(), ["m.avro"]);
        let list = write_manifest_list(&[data.clone(), deletes], 1, None, 1).unwrap();
        assert!(data_manifests(&list).unwrap_err().to_string().contains("delete files (d.avro)"));

        // Delete files only appear in delete manifests (lakekit doesn't write them into a data
        // manifest), so the manifest-list check above is the one that matters; `parse_manifest`
        // still refuses a delete file it meets.
    }

    fn meta(format: &str) -> Result<TableMeta> {
        let schema = r#"{"schema-id": 0, "fields": [{"id": 1, "name": "x", "type": "int", "required": false}]}"#;
        TableMeta::parse(&format!(
            r#"{{"format-version": 2, "location": "s3://b/t", "schemas": [{schema}],
                "partition-specs": [{{"spec-id": 0, "fields": []}}],
                "properties": {{"timelake.format-version": "{format}"}}}}"#
        ))
    }

    #[test]
    fn reads_only_formats_it_knows() {
        assert!(meta("0.1.0").is_ok());
        assert!(meta("2").is_ok());
        assert!(meta("0.2.9").is_ok());
        assert!(meta("0.3.0").is_ok());
        let err = meta("0.4.0").map(|_| ()).unwrap_err().to_string();
        assert!(err.contains("upgrade Timelake"), "{err}");
    }
}
