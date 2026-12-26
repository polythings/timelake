//! What another engine can't do to a Timelake table, and what it is told.

use std::sync::Arc;

use serde_json::{Value, json};
use timelake::arrow::array::{Array, ArrayRef, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::datatypes::{Field, Schema};
use timelake::{AppendOptions, Session, TableOptions, property};
use timelake_format::INGEST_TIME_COLUMN;

use crate::foreign::{self, Writes};
use crate::store::FaultyStore;
use crate::{Client, T0, TABLE, append, batch, error, message, options, requirement_main, rows, schema, setup};

fn updates(updates: &Value) -> Value {
    json!({"requirements": [], "updates": updates})
}

#[tokio::test]
async fn settings_change_as_timelake_changes_them() {
    let (_, store, client) = setup().await;
    let set = json!([{"action": "set-properties", "updates": {"timelake.retention": "3650d", "owner": "ada"}}]);
    assert_eq!(client.post(TABLE, &updates(&set)).await.0, 200);
    let table = store.lake().table("iot.r").await.unwrap();
    assert_eq!(table.contract().retention, Some(std::time::Duration::from_hours(24 * 3650)));
    let remove = json!([{"action": "remove-properties", "removals": ["timelake.retention", "owner"]}]);
    assert_eq!(client.post(TABLE, &updates(&remove)).await.0, 200);

    let version = store.lake().table("iot.r").await.unwrap().version();
    for (change, why) in [
        (
            json!({"action": "set-properties", "updates": {"timelake.time-column": "value"}}),
            "fixed when the table is created",
        ),
        (
            json!({"action": "set-properties", "updates": {"timelake.series-key": "value"}}),
            "fixed when the table is created",
        ),
        (
            json!({"action": "remove-properties", "removals": ["timelake.series-key"]}),
            "fixed when the table is created",
        ),
        (
            json!({"action": "set-properties", "updates": {"timelake.format-version": "0.1.0"}}),
            "set by Timelake itself",
        ),
        (json!({"action": "remove-properties", "removals": ["timelake.format-version"]}), "set by Timelake itself"),
        // Which batches the table has: with these, it would take new ones for duplicates.
        (json!({"action": "set-properties", "updates": {"timelake.ingest-state": "{}"}}), "set by Timelake itself"),
        (json!({"action": "set-properties", "updates": {"timelake.batch-id-record": "x"}}), "set by Timelake itself"),
        (json!({"action": "set-properties", "updates": {"timelake.retention": "soon"}}), "retention"),
        (json!({"action": "set-properties", "updates": {"timelake.nonsense": "1"}}), "unknown setting"),
        // Stored as it is spelled, the setting would do nothing.
        (json!({"action": "set-properties", "updates": {"timelake.read_dedup": "false"}}), "timelake.read-dedup"),
        (json!({"action": "set-properties", "updates": {"timelake.head-format": "avro"}}), "unknown head format"),
        (json!({"action": "set-properties", "updates": {"write.parquet.compression-codec": "lzo"}}), "zstd"),
    ] {
        let (status, answer) = client.post(TABLE, &updates(&json!([change]))).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{change}: {answer}");
        assert!(message(&answer).contains(why) && message(&answer).contains("iot.r"), "{change}: {answer}");
    }
    assert_eq!(store.lake().table("iot.r").await.unwrap().version(), version);
}

/// The refusals of `change`, which leave the table as it is.
async fn assert_refused(client: &Client, change: &Value, why: &str) {
    let version = client.get(TABLE).await.1["metadata-location"].clone();
    let (status, answer) = client.post(TABLE, &updates(change)).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{change}: {answer}");
    assert!(message(&answer).contains(why) && message(&answer).contains("iot.r"), "{change}: {answer}");
    assert_eq!(client.get(TABLE).await.1["metadata-location"], version, "{change}");
}

#[tokio::test]
async fn the_layout_stays() {
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let snapshot = table.metadata().current_snapshot_id().unwrap();
    for (change, why) in [
        (
            json!([{"action": "add-spec", "spec": {"spec-id": 1, "fields": []}}, {"action": "set-default-spec", "spec-id": -1}]),
            "partitioning follows",
        ),
        (
            json!([
                {"action": "add-sort-order", "sort-order": {"order-id": 0, "fields": []}},
                {"action": "set-default-sort-order", "sort-order-id": -1},
            ]),
            "sort order follows",
        ),
        (json!([{"action": "upgrade-format-version", "format-version": 3}]), "format version 2"),
        (json!([{"action": "set-location", "location": "memory://test/wh/iot/elsewhere"}]), "can't move"),
        (json!([{"action": "assign-uuid", "uuid": uuid::Uuid::new_v4()}]), "UUID"),
        (json!([{"action": "remove-snapshots", "snapshot-ids": [snapshot]}]), "removes the current snapshot"),
        (json!([{"action": "remove-snapshot-ref", "ref-name": "main"}]), "removes the current snapshot"),
        (
            json!([{"action": "add-encryption-key", "encryption-key": {"key-id": "k", "encrypted-key-metadata": "aw=="}}]),
            "encrypt",
        ),
    ] {
        assert_refused(&client, &change, why).await;
    }
    assert_eq!(rows(&store).await, "|0|1|1.0|");
}

/// Columns can change where Timelake follows them: rows from before are read, and its own writers go on.
#[tokio::test]
async fn columns_change_as_far_as_timelake_follows() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let schema = |fields: Value| {
        json!([
            {"action": "add-schema", "schema": {"type": "struct", "schema-id": 1, "fields": fields}},
            {"action": "set-current-schema", "schema-id": -1},
        ])
    };
    let column = |id: i32, name: &str, r#type: &str, required: bool| json!({"id": id, "name": name, "type": r#type, "required": required});
    let time = column(1, "time", "timestamptz", true);
    let device = column(2, "device", "int", false);
    let value = column(3, "value", "double", false);
    for (fields, why) in [
        (json!([time, value]), "device can't be dropped"),
        (json!([device, value]), "time can't be dropped"),
        (json!([time, device, column(3, "value", "string", false)]), "value can't change from double to string"),
        (json!([time, column(2, "device", "int", true), value]), "device can't become required"),
        (json!([time, device, value, column(4, "note", "string", true)]), "note can't be required without a default"),
    ] {
        assert_refused(&client, &schema(fields), why).await;
    }

    // The key column renamed and widened, and one more column.
    let fields = json!([time, column(2, "machine", "long", false), value, column(4, "note", "string", false)]);
    let (status, answer) = client.post(TABLE, &updates(&schema(fields))).await;
    assert_eq!(status, 200, "{answer}");
    let table = store.lake().table("iot.r").await.unwrap();
    assert_eq!(table.contract().series_key, ["machine"]);
    let rows = timelake::arrow::array::RecordBatch::try_from_iter([
        ("time", batch(&[(1, 1, 0.0)]).column(0).clone()),
        ("machine", std::sync::Arc::new(timelake::arrow::array::Int64Array::from(vec![1])) as _),
        ("value", std::sync::Arc::new(timelake::arrow::array::Float64Array::from(vec![2.0])) as _),
        ("note", std::sync::Arc::new(timelake::arrow::array::StringArray::from(vec!["new"])) as _),
    ]);
    table.append(&[rows.unwrap()], timelake::AppendOptions::default()).await.unwrap();
    let sql = "SELECT machine, value, note FROM iot.r ORDER BY time";
    let answer = Session::new(store.lake()).sql(sql).await.unwrap().collect().await.unwrap();
    let text = timelake::arrow::util::pretty::pretty_format_batches(&answer).unwrap().to_string().replace(' ', "");
    assert!(text.contains("|1|1.0||\n|1|2.0|new|"), "{text}");
}

/// Files Timelake would read wrongly, or not at all.
#[tokio::test]
async fn files_timelake_cant_read_are_refused() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    for (writes, operation, why) in [
        (Writes::Deletes, "overwrite", "copy-on-write"),
        (Writes::Orc, "append", "isn't a Parquet data file"),
        (Writes::Outside, "append", "outside the table's directory"),
        (Writes::Unpartitioned, "append", "another partitioning"),
        (Writes::NextDay, "append", "in the partition for 2026-01-02"),
        (Writes::NoTime, "append", "rows without time"),
    ] {
        let commit = foreign::commit(&client, &store.lake(), &[(1, 1, 2.0)], operation, writes).await;
        let (status, answer) = client.post(TABLE, &commit).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{writes:?}: {answer}");
        assert!(message(&answer).contains(why), "{writes:?}: {answer}");
    }
    let mut missing = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    missing["updates"][0]["snapshot"]["manifest-list"] = json!("memory://test/wh/iot/r/metadata/nope.avro");
    let (status, answer) = client.post(TABLE, &missing).await;
    assert_eq!(status, 400);
    assert!(message(&answer).contains("doesn't exist"), "{answer}");

    // Rollups and the last-value index go by what a snapshot says it does.
    let old = oldest_file(&store.lake().table("iot.r").await.unwrap()).await;
    let mut append = foreign::rewrite(&client, &store.lake(), &old, &[(0, 1, 2.0)]).await;
    append["updates"][0]["snapshot"]["summary"]["operation"] = json!("append");
    let (status, answer) = client.post(TABLE, &append).await;
    assert_eq!(status, 400);
    assert!(message(&answer).contains("only appends, and removes"), "{answer}");
    assert_eq!(rows(&store).await, "|0|1|1.0|");
}

/// The file of the table whose rows were committed first.
pub(crate) async fn oldest_file(table: &timelake::Table) -> String {
    let files = table.files().await.unwrap();
    files.iter().min_by_key(|f| f.sequence_number).unwrap().data_file.file_path().to_string()
}

/// Rows left in a rewritten file are committed again. If one of them had been replaced since, the
/// old value would be the newest: here, device 1 would be back at 1.0.
#[tokio::test]
async fn rewriting_a_file_cant_bring_old_values_back() {
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 1.0), (0, 2, 5.0)]).await.unwrap();
    let table = append(&table, &[(0, 1, 2.0)]).await.unwrap();
    // DELETE WHERE device = 2, by an engine that doesn't know which rows were replaced.
    let old = oldest_file(&table).await;
    let commit = foreign::rewrite(&client, &store.lake(), &old, &[(0, 1, 1.0)]).await;
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    assert!(message(&answer).contains("timelake maintain"), "{answer}");
    // DELETE WHERE value = 2.0: the file with the row is gone, and the one it replaced would show.
    let files = table.files().await.unwrap();
    let newest = files.iter().max_by_key(|f| f.sequence_number).unwrap().data_file.file_path().to_string();
    let commit = foreign::rewrite(&client, &store.lake(), &newest, &[]).await;
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    assert_eq!(rows(&store).await, "|0|1|2.0|\n|0|2|5.0|");

    // As the message says: compacted, there is one version of each row, and the rewrite is right.
    let table = append(&table, &[(1, 2, 6.0)]).await.unwrap();
    let table = append(&table, &[(1, 1, 3.0)]).await.unwrap();
    let (table, report) = table.maintain(timelake::MaintainOptions::default()).await.unwrap();
    assert_eq!((report.partitions_compacted, table.files().await.unwrap().len()), (1, 1), "{report:?}");
    let old = oldest_file(&table).await;
    let commit = foreign::rewrite(&client, &store.lake(), &old, &[(0, 1, 2.0), (1, 1, 3.0)]).await;
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows(&store).await, "|0|1|2.0|\n|1|1|3.0|");
}

/// Rows with the time of their insertion: with it, that decides which version of a row counts, whichever was committed
/// later.
fn inserted_at(second: i64, rows: &[(i64, i32, f64)]) -> RecordBatch {
    let batch = batch(rows);
    let at = TimestampMicrosecondArray::from_value(T0 + second * 1_000_000, rows.len()).with_timezone("UTC");
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(INGEST_TIME_COLUMN, at.data_type().clone(), false)));
    let columns = batch.columns().iter().cloned().chain([Arc::new(at) as ArrayRef]).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Two writers at once: the later insertion of a row is committed first. If an engine removes its file, the older one
/// must not show.
#[tokio::test]
async fn removing_a_file_cant_bring_an_older_insertion_back() {
    let store = Arc::new(FaultyStore::default());
    let options = TableOptions { ingest_time: Some(true), ..options() };
    let mut table = store.lake().create_table("iot.r", &schema(), options).await.unwrap();
    let client = Client::new(store.lake());
    for (second, value) in [(2, 2.0), (1, 1.0)] {
        let options = AppendOptions { maintain: Some(false), ..AppendOptions::default() };
        table = table.append(&[inserted_at(second, &[(0, 1, value)])], options).await.unwrap().0;
    }
    assert_eq!(rows(&store).await, "|0|1|2.0|");
    let commit = foreign::rewrite(&client, &store.lake(), &oldest_file(&table).await, &[]).await;
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    assert!(message(&answer).contains("timelake maintain"), "{answer}");
    assert_eq!(rows(&store).await, "|0|1|2.0|");
}

/// Files that one append or compaction of Timelake wrote have one sequence number, and by their bounds they may share
/// rows. They don't, so each can be rewritten or removed.
#[tokio::test]
async fn files_of_one_commit_can_be_removed() {
    for ingest_time in [false, true] {
        let store = Arc::new(FaultyStore::default());
        let mut options = TableOptions { ingest_time: Some(ingest_time), ..options() };
        for (setting, value) in [(property::TARGET_FILE_SIZE, "1"), (property::ROW_GROUP_ROWS, "2")] {
            options.properties.insert(setting.into(), value.into());
        }
        let table = store.lake().create_table("iot.r", &schema(), options).await.unwrap();
        let client = Client::new(store.lake());
        // By device and time: (1, 0) and (1, 5), then (1, 9) and (2, 1).
        let table = append(&table, &[(0, 1, 1.0), (5, 1, 2.0), (9, 1, 3.0), (1, 2, 4.0)]).await.unwrap();
        let files = table.files().await.unwrap();
        assert_eq!((files.len(), files[0].sequence_number), (2, files[1].sequence_number));
        let first = files.iter().find(|f| f.data_file.lower_bounds().values().any(|v| v.to_string() == "1"));
        let first = first.unwrap().data_file.file_path().to_string();
        let commit = foreign::rewrite(&client, &store.lake(), &first, &[]).await;
        let (status, answer) = client.post(TABLE, &commit).await;
        assert_eq!(status, 200, "{ingest_time}: {answer}");
        assert_eq!(store.lake().table("iot.r").await.unwrap().files().await.unwrap().len(), 1);
    }
}

/// The last-value index covers every row. One that a snapshot only claims to have wouldn't, and with another writer's
/// batch id, Timelake would take a batch for one that it has.
#[tokio::test]
async fn what_timelake_writes_into_a_summary_is_its_own() {
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let index = table.last_value_index().unwrap();
    for (key, value) in [(timelake::summary::LAST_VALUE_INDEX, index.as_str()), (timelake::summary::BATCH_ID, "7")] {
        let mut commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
        commit["updates"][0]["snapshot"]["summary"][key] = json!(value);
        let (status, answer) = client.post(TABLE, &commit).await;
        assert_eq!(status, 400, "{answer}");
        assert!(message(&answer).contains(key), "{answer}");
    }
    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    assert_eq!(client.post(TABLE, &commit).await.0, 200);
    // Without an index, the newest row is looked for in the data, and an append starts none that misses the foreign rows.
    let table = store.lake().table("iot.r").await.unwrap();
    assert!(table.last_value_index().is_none());
    append(&table, &[(2, 2, 7.0)]).await.unwrap();
    let latest = Session::new(store.lake()).latest("iot.r").await.unwrap().collect().await.unwrap();
    assert_eq!(latest.iter().map(timelake::arrow::array::RecordBatch::num_rows).sum::<usize>(), 2);
}

/// A rollup is Timelake's to write, and its values would outlive rows deleted from its table.
#[tokio::test]
async fn rollups_stay_right() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let session = Session::new(store.lake());
    let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1m AS SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket, \
                  count(*) AS n FROM iot.r GROUP BY device, bucket";
    session.sql(rollup).await.unwrap().collect().await.unwrap();

    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let loaded = client.get("/v1/namespaces/iot/tables/r_1m").await.1;
    let mut to_rollup = commit.clone();
    to_rollup["requirements"] = json!([requirement_main(loaded["metadata"]["current-snapshot-id"].as_i64())]);
    to_rollup["updates"][0]["snapshot"]["sequence-number"] = json!(99);
    let (status, answer) = client.post("/v1/namespaces/iot/tables/r_1m", &to_rollup).await;
    assert_eq!(status, 400);
    assert!(message(&answer).contains("materialized rollup of iot.r"), "{answer}");

    assert_eq!(client.post(TABLE, &commit).await.0, 200, "appends are what rollups follow");
    let overwrite = foreign::commit(&client, &store.lake(), &[(0, 1, 9.0)], "overwrite", Writes::Data).await;
    let (status, answer) = client.post(TABLE, &overwrite).await;
    assert_eq!(status, 400);
    assert!(message(&answer).contains("iot.r_1m"), "{answer}");
}
