//! Another engine, as far as a table is concerned: it loads a table through the catalog, writes a
//! Parquet file, a manifest, and a manifest list to the bucket itself, and commits them through the
//! catalog.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::TableUpdate;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Literal, ManifestFile,
    ManifestList, ManifestListWriter, ManifestStatus, ManifestWriterBuilder, PartitionSpec, Struct, TableMetadata,
};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use serde_json::{Value, json};
use timelake::arrow::array::RecordBatch;
use timelake::arrow::datatypes::{Field, Schema};
use timelake::{Lake, LiveEntry};
use timelake_format::layout::metadata_uri;

use crate::{Client, T0, TABLE, batch, requirement_main};

/// What the engine writes, where it isn't what a Timelake table takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Writes {
    /// Parquet data files in the table's directory.
    Data,
    /// A file of row-level deletes.
    Deletes,
    /// A data file that says it is ORC.
    Orc,
    /// A data file next to the table's directory.
    Outside,
    /// A data file without a partition, where the table has one.
    Unpartitioned,
    /// A data file in the partition of the next day.
    NextDay,
    /// A data file with an empty time.
    NoTime,
}

/// A commit of rows on top of a table's current snapshot, its files written: the body to post.
pub(crate) async fn append(client: &Client, lake: &Lake, rows: &[(i64, i32, f64)]) -> Value {
    commit(client, lake, rows, "append", Writes::Data).await
}

pub(crate) async fn commit(
    client: &Client,
    lake: &Lake,
    rows: &[(i64, i32, f64)],
    operation: &str,
    writes: Writes,
) -> Value {
    let (status, loaded) = client.get(TABLE).await;
    assert_eq!(status, 200, "{loaded}");
    let metadata: TableMetadata = serde_json::from_value(loaded["metadata"].clone()).unwrap();
    let snapshot = snapshot(lake, &metadata, rows, operation, writes).await;
    let parent = metadata.current_snapshot_id();
    json!({
        "requirements": [{"type": "assert-table-uuid", "uuid": metadata.uuid()}, requirement_main(parent)],
        "updates": [
            {"action": "add-snapshot", "snapshot": snapshot},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot["snapshot-id"]},
        ],
    })
}

/// A commit that puts `rows` in place of all that the table has, as `CREATE OR REPLACE TABLE … AS SELECT` does: its
/// snapshot has no parent, and only adds. It says which snapshot it replaces.
pub(crate) async fn replace(client: &Client, lake: &Lake, rows: &[(i64, i32, f64)]) -> Value {
    let mut metadata = client.get(TABLE).await.1["metadata"].clone();
    let uuid = json!({"type": "assert-table-uuid", "uuid": metadata["table-uuid"]});
    let replaced = requirement_main(metadata["current-snapshot-id"].as_i64());
    for of_a_snapshot in ["current-snapshot-id", "snapshots", "snapshot-log", "refs"] {
        metadata.as_object_mut().unwrap().remove(of_a_snapshot);
    }
    let metadata = serde_json::from_value(metadata).unwrap();
    let snapshot = snapshot(lake, &metadata, rows, "append", Writes::Data).await;
    let main = json!({
        "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot["snapshot-id"],
    });
    json!({"requirements": [uuid, replaced], "updates": [{"action": "add-snapshot", "snapshot": snapshot}, main]})
}

/// Writes the files of a snapshot that adds `rows` to `metadata`'s table, and describes it.
pub(crate) async fn snapshot(
    lake: &Lake,
    metadata: &TableMetadata,
    rows: &[(i64, i32, f64)],
    operation: &str,
    writes: Writes,
) -> Value {
    let id = i64::from(uuid::Uuid::new_v4().as_fields().0) + 1;
    let sequence_number = metadata.last_sequence_number() + 1;
    let file = data_file(lake, metadata, rows, writes).await;
    let (size, records) = (file.file_size_in_bytes(), file.record_count());
    let manifest = manifest(lake, metadata, id, file, writes).await;
    let manifest_list = manifest_list(lake, metadata, id, sequence_number, manifest).await;
    let mut summary: HashMap<&str, String> = HashMap::from([
        ("operation", operation.into()),
        ("added-data-files", "1".into()),
        ("added-records", records.to_string()),
        ("added-files-size", size.to_string()),
    ]);
    let total: u64 = metadata
        .current_snapshot()
        .and_then(|s| s.summary().additional_properties.get("total-records")?.parse().ok())
        .unwrap_or(0);
    summary.insert("total-records", (total + records).to_string());
    let mut snapshot = json!({
        "snapshot-id": id,
        "sequence-number": sequence_number,
        "timestamp-ms": now_ms(),
        "manifest-list": manifest_list,
        "summary": summary,
        "schema-id": metadata.current_schema_id(),
    });
    if let Some(parent) = metadata.current_snapshot_id() {
        snapshot["parent-snapshot-id"] = parent.into();
    }
    snapshot
}

/// The next snapshot of the same commit, on top of `first`: a transaction with two inserts makes two. `metadata` is the
/// table's before both, as the catalog sent it.
pub(crate) async fn second_snapshot(lake: &Lake, metadata: &Value, first: &Value, rows: &[(i64, i32, f64)]) -> Value {
    let mut after = metadata.clone();
    let mut snapshots = after["snapshots"].as_array().cloned().unwrap_or_default();
    snapshots.push(first.clone());
    after["snapshots"] = snapshots.into();
    after["current-snapshot-id"] = first["snapshot-id"].clone();
    after["last-sequence-number"] = first["sequence-number"].clone();
    after["refs"]["main"] = json!({"snapshot-id": first["snapshot-id"], "type": "branch"});
    snapshot(lake, &serde_json::from_value(after).unwrap(), rows, "append", Writes::Data).await
}

fn now_ms() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    u64::try_from(now.as_millis()).unwrap()
}

/// `batch` with the ids that its columns have in the table, as engines write them into their files.
fn with_field_ids(batch: &RecordBatch, metadata: &TableMetadata) -> RecordBatch {
    let with_id = |field: &Arc<Field>| {
        let id = metadata.current_schema().field_id_by_name(field.name()).unwrap();
        let id = (PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
        field.as_ref().clone().with_metadata(HashMap::from([id]))
    };
    let fields: Vec<_> = batch.schema().fields().iter().map(with_id).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec()).unwrap()
}

pub(crate) async fn data_file(
    lake: &Lake,
    metadata: &TableMetadata,
    rows: &[(i64, i32, f64)],
    writes: Writes,
) -> DataFile {
    let batch = with_field_ids(&batch(rows), metadata);
    let mut writer = ArrowWriter::try_new(vec![], batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let bytes = writer.into_inner().unwrap();
    let directory = if writes == Writes::Outside { "/elsewhere" } else { "/data" };
    let uri = if writes == Writes::Outside {
        format!("{}{directory}/{}.parquet", metadata.location(), uuid::Uuid::new_v4()).replace("/r/elsewhere", "/other")
    } else {
        format!("{}{directory}/{}.parquet", metadata.location(), uuid::Uuid::new_v4())
    };
    let size = u64::try_from(bytes.len()).unwrap();
    lake.storage().write(&uri, bytes.into()).await.unwrap();
    let day = |seconds: i64| i32::try_from((T0 / 1_000_000 + seconds).div_euclid(86_400)).unwrap();
    let spec = spec(metadata, writes);
    let partition = match spec.fields().len() {
        0 => Struct::empty(),
        _ => Struct::from_iter([Some(Literal::date(day(rows[0].0) + i32::from(writes == Writes::NextDay)))]),
    };
    let bounds = |times: fn(i64, i64) -> i64, values: fn(f64, f64) -> f64| {
        let time = rows.iter().map(|r| T0 + r.0 * 1_000_000).reduce(times).unwrap();
        // As they are, also a zero, which Parquet's writers widen to both.
        let value = rows.iter().map(|r| r.2).reduce(values).unwrap();
        HashMap::from([(1, Datum::timestamptz_micros(time)), (3, Datum::double(value))])
    };
    DataFileBuilder::default()
        .content(if writes == Writes::Deletes { DataContentType::PositionDeletes } else { DataContentType::Data })
        .file_path(uri)
        .file_format(if writes == Writes::Orc { DataFileFormat::Orc } else { DataFileFormat::Parquet })
        .partition(partition)
        .partition_spec_id(spec.spec_id())
        .record_count(rows.len() as u64)
        .null_value_counts(HashMap::from([(1, u64::from(writes == Writes::NoTime)), (3, 0)]))
        .nan_value_counts(HashMap::from([(3, 0)]))
        .file_size_in_bytes(size)
        .lower_bounds(bounds(i64::min, f64::min))
        .upper_bounds(bounds(i64::max, f64::max))
        .build()
        .unwrap()
}

/// The partitioning that the engine writes files in.
fn spec(metadata: &TableMetadata, writes: Writes) -> PartitionSpec {
    if writes == Writes::Unpartitioned {
        return PartitionSpec::builder(metadata.current_schema().clone()).with_spec_id(1).build().unwrap();
    }
    metadata.default_partition_spec().as_ref().clone()
}

fn manifest_writer(lake: &Lake, metadata: &TableMetadata, id: i64, writes: Writes) -> ManifestWriterBuilder {
    let uri = format!("{}/metadata/{}-m0.avro", metadata.location(), uuid::Uuid::new_v4());
    ManifestWriterBuilder::new(
        lake.storage().output_file(&uri),
        Some(id),
        metadata.current_schema().clone(),
        spec(metadata, writes),
    )
}

pub(crate) async fn manifest(
    lake: &Lake,
    metadata: &TableMetadata,
    id: i64,
    file: DataFile,
    writes: Writes,
) -> ManifestFile {
    let builder = manifest_writer(lake, metadata, id, writes);
    let mut writer = if writes == Writes::Deletes { builder.build_v2_deletes() } else { builder.build_v2_data() };
    writer.add_file(file, -1).unwrap();
    writer.write_manifest_file().await.unwrap()
}

/// The list of a new manifest and the ones the current snapshot has.
async fn manifest_list(lake: &Lake, metadata: &TableMetadata, id: i64, sequence: i64, new: ManifestFile) -> String {
    let mut manifests = vec![new];
    if let Some(current) = metadata.current_snapshot() {
        let bytes = lake.storage().read(current.manifest_list()).await.unwrap();
        manifests
            .extend(ManifestList::parse_with_version(&bytes, metadata.format_version()).unwrap().consume_entries());
    }
    write_list(lake, metadata, id, sequence, manifests).await
}

async fn write_list(lake: &Lake, metadata: &TableMetadata, id: i64, sequence: i64, all: Vec<ManifestFile>) -> String {
    let uri = format!("{}/metadata/snap-{id}-{}.avro", metadata.location(), uuid::Uuid::new_v4());
    let output = lake.storage().output_file(&uri).writer().await.unwrap();
    let mut writer = ManifestListWriter::v2(output, id, metadata.current_snapshot_id(), sequence);
    writer.add_manifests(all.into_iter()).unwrap();
    writer.close().await.unwrap();
    uri
}

/// Commits `commit` as a program does that writes to the bucket itself: without the catalog, and what it checks.
pub(crate) async fn commit_past_the_catalog(lake: &Lake, commit: &Value) {
    let table = lake.table("iot.r").await.unwrap();
    let updates: Vec<TableUpdate> = serde_json::from_value(commit["updates"].clone()).unwrap();
    let next = updates.into_iter().fold(table.metadata_builder(), |builder, update| update.apply(builder).unwrap());
    let next = serde_json::to_vec(&next.build().unwrap().metadata).unwrap();
    lake.storage().write(&metadata_uri(table.location(), table.version() + 1), next.into()).await.unwrap();
}

/// The manifests in the list of `snapshot`, one of a commit's.
pub(crate) async fn listed(lake: &Lake, snapshot: &Value) -> Vec<ManifestFile> {
    let bytes = lake.storage().read(snapshot["manifest-list"].as_str().unwrap()).await.unwrap();
    ManifestList::parse_with_version(&bytes, FormatVersion::V2).unwrap().consume_entries().into_iter().collect()
}

/// Gives `snapshot`, one of a commit's to a table with `metadata`, another list, with the manifests `all`.
pub(crate) async fn list(lake: &Lake, metadata: &TableMetadata, snapshot: &mut Value, all: Vec<ManifestFile>) {
    let number = |key: &str| snapshot[key].as_i64().unwrap();
    let list = write_list(lake, metadata, number("snapshot-id"), number("sequence-number"), all).await;
    snapshot["manifest-list"] = list.into();
}

/// A manifest of the snapshot `id` that says of older files that they are kept or removed.
pub(crate) async fn older(
    lake: &Lake,
    metadata: &TableMetadata,
    id: i64,
    files: impl IntoIterator<Item = (LiveEntry, ManifestStatus)>,
) -> ManifestFile {
    let mut writer = manifest_writer(lake, metadata, id, Writes::Data).build_v2_data();
    for (file, status) in files {
        let (data_file, sequence) = (file.data_file.as_ref().clone(), file.sequence_number);
        match status {
            ManifestStatus::Deleted => writer.add_delete_file(data_file, sequence, Some(sequence)).unwrap(),
            _ => writer.add_existing_file(data_file, file.snapshot_id, sequence, Some(sequence)).unwrap(),
        }
    }
    writer.write_manifest_file().await.unwrap()
}

/// A commit that replaces `old` by a file of `rows`, as an engine deletes rows by copy-on-write;
/// without rows, one that only removes it.
pub(crate) async fn rewrite(client: &Client, lake: &Lake, old: &str, rows: &[(i64, i32, f64)]) -> Value {
    let new = if rows.is_empty() { &[(0, 1, 0.0)] } else { rows };
    let mut commit = commit(client, lake, new, "overwrite", Writes::Data).await;
    let table = lake.table("iot.r").await.unwrap();
    let metadata = table.metadata();
    let snapshot = &mut commit["updates"][0]["snapshot"];
    let id = snapshot["snapshot-id"].as_i64().unwrap();
    // The manifest with the new file, and one that has the old file as removed and keeps the rest.
    let added = listed(lake, snapshot).await.into_iter().find(|m| m.added_snapshot_id == id && !rows.is_empty());
    let files = table.files().await.unwrap();
    let kept = files.iter().map(|file| {
        let is_old = file.data_file.file_path() == old;
        let status = if is_old { ManifestStatus::Deleted } else { ManifestStatus::Existing };
        (file.clone(), status)
    });
    let kept = older(lake, metadata, id, kept).await;
    list(lake, metadata, snapshot, added.into_iter().chain([kept]).collect()).await;
    commit
}
