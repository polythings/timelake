//! Tables whose key columns another program renames or drops. Their properties name the columns,
//! and the field ids in the metadata tell which ones are meant.
#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::Int64Type;
use common::{
    Change, T0, change_fields, change_metadata, f64_values, no_maintenance, opts, rows, scalar_i64, temp_lake,
};
use serde_json::{Value, json};
use timelake::{Error, Lake, MaintainOptions, Session, Table, TableOptions, UpgradeOptions, property};
use timelake_format::metadata::{Metadata, TimelakeMetadata};

/// The columns of [`readings`] when the table is created.
const NAMES: [&str; 4] = ["time", "device", "slot", "value"];

/// One reading of each of two devices, at the same time and in the same slot, with columns `names`.
fn readings(names: [&str; 4], minute: i32) -> RecordBatch {
    let time = TimestampMicrosecondArray::from(vec![T0 + i64::from(minute) * 60_000_000; 2]).with_timezone("UTC");
    let value = f64::from(minute);
    let columns: [ArrayRef; 4] = [
        Arc::new(time),
        Arc::new(Int32Array::from(vec![1, 2])),
        Arc::new(Int32Array::from(vec![7, 7])),
        Arc::new(Float64Array::from(vec![value, value + 0.5])),
    ];
    RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap()
}

/// `iot.r` with two commits of [`readings`], in a lake of its own.
async fn table() -> (tempfile::TempDir, Table) {
    let (dir, lake) = temp_lake();
    let mut table = lake.create_table("iot.r", &readings(NAMES, 0).schema(), opts()).await.unwrap();
    for minute in 0..2 {
        (table, _) = table.append(&[readings(NAMES, minute)], no_maintenance()).await.unwrap();
    }
    (dir, table)
}

/// `iot.r` as a process sees it that opens the lake now.
async fn reopened(dir: &tempfile::TempDir) -> (Lake, Table) {
    let lake = Lake::open(dir.path().to_str().unwrap(), HashMap::new()).unwrap();
    let table = lake.table("iot.r").await.unwrap();
    (lake, table)
}

/// The error of a query that reads data files.
async fn query_error(lake: &Lake) -> String {
    let session = Session::new(lake.clone());
    match session.sql("SELECT count(value) FROM iot.r").await {
        Ok(query) => query.collect().await.unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
}

/// Two readings that differ in the device only stay two, whatever the columns are called. A process
/// that has the table open since before the change goes on as well.
#[tokio::test(flavor = "multi_thread")]
async fn appends_go_on_after_a_key_column_was_renamed() {
    let changes: [(&str, Change, [&str; 4]); 4] = [
        ("device renamed", |f| f[1]["name"] = json!("dev"), ["time", "dev", "slot", "value"]),
        ("time renamed", |f| f[0]["name"] = json!("ts"), ["ts", "device", "slot", "value"]),
        ("insertion time renamed", |f| f[4]["name"] = json!("arrived"), NAMES),
        (
            "device and slot swapped",
            |f| (f[1]["name"], f[2]["name"]) = (json!("slot"), json!("device")),
            ["time", "slot", "device", "value"],
        ),
    ];
    for (what, change, names) in changes {
        let (dir, held) = table().await;
        change_fields(&dir, &held, change);

        let (_, appended) = held.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap();
        assert_eq!(appended.rows, 2, "{what}, table held");
        let (lake, table) = reopened(&dir).await;
        assert_eq!(table.contract().sort_columns(), [names[1], names[0]], "{what}");
        let (table, appended) = table.append(&[readings(names, 3)], no_maintenance()).await.unwrap();
        assert_eq!(appended.rows, 2, "{what}");

        // The last-value index has the newest reading of each device, found by field id.
        let latest = format!(
            "SELECT value FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {0} ORDER BY {1} DESC) AS rn FROM iot.r) \
             WHERE rn = 1 ORDER BY {0}",
            names[1], names[0]
        );
        assert_eq!(f64_values(&rows(&Session::new(lake.clone()), &latest).await), [3.0, 3.5], "{what}");

        // Files from before the change have the names of today, in queries and in compaction.
        let readings =
            format!("SELECT count(*), count(DISTINCT {}), count(DISTINCT {}) FROM iot.r", names[1], names[0]);
        let counts = rows(&Session::new(lake.clone()), &readings).await;
        let counts: Vec<_> = counts[0].columns().iter().map(|c| c.as_primitive::<Int64Type>().value(0)).collect();
        assert_eq!(counts, [8, 2, 4], "{what}");
        let (_, report) = table.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!((report.files_rewritten, report.duplicates_removed), (4, 0), "{what}");
    }
}

/// Without the column, no source says which reading replaces which.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_insertion_time_can_be_unset() {
    let (dir, table) = table().await;
    change_fields(&dir, &table, |f| f.retain(|f| f["name"] != "_ingest_ts"));
    let (_, table) = reopened(&dir).await;
    let append = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap_err().to_string();
    let compaction = table.maintain(MaintainOptions::default()).await.unwrap_err().to_string();
    for why in [append, compaction] {
        assert!(why.contains(r#"timelake.ingest-time-column names the column "_ingest_ts" (field id 5)"#), "{why}");
        assert!(why.contains("or unset it"), "{why}");
    }
    for (value, why) in [("value", "must be a timestamp"), ("arrived", "which the table doesn't have")] {
        let err = table.set_properties(&[("ingest-time-column", Some(value))]).await.unwrap_err().to_string();
        assert!(err.contains(why), "{err}");
    }

    table.set_properties(&[("ingest-time-column", None)]).await.unwrap();
    let (lake, table) = reopened(&dir).await;
    let (_, appended) = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap();
    assert_eq!(appended.rows, 2);
    assert_eq!(scalar_i64(&Session::new(lake), "SELECT count(*) FROM iot.r").await, 6);
}

/// A file that was written without `timelake.dedup` can have two copies of a reading, the later one by insertion time last.
/// If the setting names another column by now, that can be the older one.
#[tokio::test(flavor = "multi_thread")]
async fn the_latest_copy_in_a_file_goes_by_the_insertion_time_that_is_set_now() {
    let reading = |device: i32, value: f64, arrived: i64| {
        let time = |at: i64| Arc::new(TimestampMicrosecondArray::from(vec![at]).with_timezone("UTC"));
        let columns: [(&str, ArrayRef); 4] = [
            ("time", time(T0)),
            ("device", Arc::new(Int32Array::from(vec![device]))),
            ("value", Arc::new(Float64Array::from(vec![value]))),
            ("arrived", time(T0 + arrived)),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    };
    let (dir, lake) = temp_lake();
    let options = TableOptions { dedup: Some(false), ..opts() };
    let mut table = lake.create_table("iot.r", &reading(1, 1.0, 2).schema(), options).await.unwrap();
    for (value, arrived) in [(1.0, 2), (2.0, 1)] {
        (table, _) = table.append(&[reading(1, value, arrived)], no_maintenance()).await.unwrap();
    }
    let (table, report) = table.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!((report.files_rewritten, report.duplicates_removed), (2, 0), "one file with both copies");
    timelake::flush().await;

    // Another program switches it on, and drops the insertion time.
    change_metadata(&dir, &table, |m| m["properties"]["timelake.dedup"] = json!("true"));
    let values = async |what: &str, expected: &[f64]| {
        for strategy in ["merge", "keys-first"] {
            let session = Session::new(reopened(&dir).await.0);
            session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
            let found = f64_values(&rows(&session, "SELECT value FROM iot.r ORDER BY device").await);
            assert_eq!(found, expected, "{what}, {strategy}");
        }
    };
    values("by the first insertion time", &[2.0]).await;
    let (_, table) = reopened(&dir).await;
    change_fields(&dir, &table, |f| f.retain(|f| f["name"] != "_ingest_ts"));
    let (_, table) = reopened(&dir).await;
    let table = table.set_properties(&[("ingest-time-column", Some("arrived"))]).await.unwrap();
    values("by the second one", &[1.0]).await;

    // A merge keeps the same copy.
    let (table, _) = table.append(&[reading(2, 3.0, 3)], no_maintenance()).await.unwrap();
    let (_, report) = table.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!((report.files_rewritten, report.duplicates_removed), (2, 1));
    timelake::flush().await;
    values("compacted", &[1.0, 3.0]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_column_of_the_series_key_nothing_goes_on() {
    let (dir, table) = table().await;
    change_fields(&dir, &table, |f| f.retain(|f| f["name"] != "device"));
    let (lake, table) = reopened(&dir).await;
    let append = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap_err().to_string();
    for why in [append, query_error(&lake).await] {
        assert!(why.contains(r#"timelake.series-key names the column "device" (field id 2)"#), "{why}");
        assert!(why.contains("copy the rows into a new table"), "{why}");
    }
}

/// The properties can follow a rename. They can't make other columns the key.
#[tokio::test(flavor = "multi_thread")]
async fn the_properties_take_the_new_names() {
    let (dir, table) = table().await;
    change_fields(&dir, &table, |f| f[1]["name"] = json!("dev"));
    let (_, table) = reopened(&dir).await;
    let refused =
        [("series-key", Some("slot")), ("series-key", None), ("time-column", None), ("ingest-time-column", None)];
    for change in refused {
        let err = table.set_properties(&[change]).await.unwrap_err().to_string();
        assert!(err.contains("the same columns have now (dev, time, _ingest_ts)"), "{change:?}: {err}");
    }
    let table = table.set_properties(&[("series-key", Some("dev"))]).await.unwrap();
    assert_eq!(table.contract().series_key, ["dev"]);
    let (_, appended) = table.append(&[readings(["time", "dev", "slot", "value"], 2)], no_maintenance()).await.unwrap();
    assert_eq!(appended.rows, 2);
}

/// Each property can follow on its own, while the others still have the old names.
#[tokio::test(flavor = "multi_thread")]
async fn one_property_can_change_at_a_time() {
    let now = [("series-key", "dev"), ("time-column", "ts"), ("ingest-time-column", "arrived")];
    for first in 0..now.len() {
        let (dir, table) = table().await;
        change_fields(&dir, &table, |f| {
            (f[0]["name"], f[1]["name"], f[4]["name"]) = (json!("ts"), json!("dev"), json!("arrived"));
        });
        let (_, mut table) = reopened(&dir).await;
        for (key, name) in now.iter().cycle().skip(first).take(now.len()) {
            table = table.set_properties(&[(key, Some(name))]).await.unwrap();
            assert_eq!(table.contract().write_order(), ["dev", "ts", "arrived"], "{key}");
        }
    }
}

/// Another program changed or removed a setting. With the key it has now, readings of two devices at
/// the same time would become duplicates, so nothing goes on until it is set back.
#[tokio::test(flavor = "multi_thread")]
async fn a_changed_key_can_be_set_right() {
    let changes = [
        ("series-key", Some("slot"), "device"),
        ("series-key", Some("device,slot"), "device"),
        ("series-key", None, "device"),
        ("time-column", None, "time"),
    ];
    for (setting, changed, right) in changes {
        for old in [false, true] {
            let what = format!("{setting} is {changed:?}, without ids: {old}");
            let (dir, table) = table().await;
            change_metadata(&dir, &table, |m| {
                let properties = m["properties"].as_object_mut().unwrap();
                match changed {
                    Some(names) => properties.insert(format!("timelake.{setting}"), json!(names)),
                    None => properties.remove(&format!("timelake.{setting}")),
                };
                if old {
                    without_key_ids(m);
                }
            });
            let (_, table) = reopened(&dir).await;
            let errors = [
                table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap_err().to_string(),
                table.maintain(MaintainOptions::default()).await.unwrap_err().to_string(),
                table.upgrade(&UpgradeOptions::default()).await.unwrap_err().to_string(),
            ];
            let command = format!("timelake alter TABLE --set {setting}={right}");
            for why in errors {
                assert!(why.contains(&format!("timelake.{setting} names")) && why.ends_with(&command), "{what}: {why}");
            }

            table.set_properties(&[(setting, Some(right))]).await.unwrap();
            let (lake, table) = reopened(&dir).await;
            let (table, _) = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap();
            let (table, _) = table.maintain(MaintainOptions::default()).await.unwrap();
            assert_eq!(table.files().await.unwrap().len(), 1, "{what}");
            assert_eq!(scalar_i64(&Session::new(lake), "SELECT count(*) FROM iot.r").await, 6, "{what}");
        }
    }
}

/// Field ids that can't be read don't keep the table from opening, and Timelake finds them again.
#[tokio::test(flavor = "multi_thread")]
async fn unreadable_key_ids_can_be_replaced() {
    let (dir, table) = table().await;
    let stored = table.metadata().properties()[property::KEY_FIELD_IDS].clone();
    change_metadata(&dir, &table, |m| m["properties"]["timelake.key-field-ids"] = json!("[2, 1]"));
    let (lake, table) = reopened(&dir).await;
    let append = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap_err().to_string();
    for why in [append, query_error(&lake).await] {
        assert!(why.contains("timelake.key-field-ids can't be read"), "{why}");
        assert!(why.contains("--set time-column=NAME"), "{why}");
    }
    let table = table.set_properties(&[("time-column", Some("time"))]).await.unwrap();
    assert_eq!(table.metadata().properties()[property::KEY_FIELD_IDS], stored);
    assert_eq!(table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap().1.rows, 2);
}

/// Removes the schema the table was created with, as other engines do with ones no snapshot uses.
fn without_first_schema(metadata: &mut Value) {
    // Timelake writes them in any order.
    metadata["schemas"].as_array_mut().unwrap().retain(|s| s["schema-id"] != 0);
}

/// A table as Timelake 0.7.0 and older made it: without the field ids of its key columns.
fn without_key_ids(metadata: &mut Value) {
    metadata["properties"].as_object_mut().unwrap().remove("timelake.key-field-ids");
}

/// Another engine sorts the table by the columns with these field ids from now on.
fn sorted_by(metadata: &mut Value, ids: [i32; 2]) {
    let field =
        |id: i32| json!({ "source-id": id, "transform": "identity", "direction": "asc", "null-order": "nulls-first" });
    metadata["sort-orders"].as_array_mut().unwrap().push(json!({ "order-id": 2, "fields": ids.map(field) }));
    metadata["default-sort-order-id"] = json!(2);
}

/// If the columns of the key can't be told, or are gone, no setting makes others the key: readings
/// of two devices at the same time would become duplicates.
#[tokio::test(flavor = "multi_thread")]
async fn an_unclear_key_takes_no_other_columns() {
    let drop_device = |m: &mut Value| {
        let mut schema = m["schemas"][0].clone();
        schema["schema-id"] = json!(1);
        schema["fields"].as_array_mut().unwrap().retain(|f| f["name"] != "device");
        m["schemas"].as_array_mut().unwrap().push(schema);
        m["current-schema-id"] = json!(1);
    };
    let commands: [&[(&str, Option<&str>)]; 5] = [
        &[("series-key", None)],
        &[("series-key", Some("slot"))],
        &[("series-key", Some("slot,value"))],
        &[("series-key", None), ("time-column", Some("_ingest_ts"))],
        &[("time-column", Some("_ingest_ts"))],
    ];
    for state in ["disputed", "dropped"] {
        for old in [false, true] {
            let (dir, table) = table().await;
            change_metadata(&dir, &table, |m| {
                match state {
                    "disputed" => m["properties"]["timelake.series-key"] = json!("slot"),
                    _ => drop_device(m),
                }
                if old {
                    without_key_ids(m);
                }
            });
            let (lake, table) = reopened(&dir).await;
            for command in commands {
                let set = table.set_properties(command).await;
                assert!(set.is_err(), "{state}, without ids: {old}: {command:?} was accepted");
            }
            table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap_err();
            assert_eq!(lake.table("iot.r").await.unwrap().version(), table.version(), "{state}");
        }
    }
}

/// The first sort order is the one the table was created with. Another engine can add more, for
/// whatever has the names then.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_sort_order_does_not_change_the_key() {
    let names = ["time", "slot", "device", "value"];
    for old in [false, true] {
        for first_schema_gone in [false, true] {
            let what = format!("without ids: {old}, first schema gone: {first_schema_gone}");
            let (dir, table) = table().await;
            change_fields(&dir, &table, |f| (f[1]["name"], f[2]["name"]) = (json!("slot"), json!("device")));
            let (_, table) = reopened(&dir).await;
            let table = table.set_properties(&[("series-key", Some("slot"))]).await.unwrap();
            change_metadata(&dir, &table, |m| {
                sorted_by(m, [3, 1]);
                if first_schema_gone {
                    without_first_schema(m);
                }
                if old {
                    without_key_ids(m);
                }
            });
            let (lake, table) = reopened(&dir).await;
            assert_eq!(table.contract().sort_columns(), ["slot", "time"], "{what}");
            let (table, appended) = table.append(&[readings(names, 2)], no_maintenance()).await.unwrap();
            assert_eq!(appended.rows, 2, "{what}");

            // By name, the two devices of an older file would be one: they are in the same slot.
            let (_, report) = table.maintain(MaintainOptions::default()).await.unwrap();
            assert_eq!((report.files_rewritten, report.duplicates_removed), (3, 0), "{what}");
            let devices = "SELECT count(DISTINCT slot) * 100 + count(*) FROM iot.r";
            assert_eq!(scalar_i64(&Session::new(lake), devices).await, 206, "{what}");
        }
    }
}

/// Another engine partitions the table by something else from now on. The first partition spec still
/// says which column the table's first sort order takes the time from.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_partition_spec_does_not_change_the_key() {
    let (dir, table) = table().await;
    change_fields(&dir, &table, |f| (f[1]["name"], f[2]["name"]) = (json!("slot"), json!("device")));
    let (_, table) = reopened(&dir).await;
    change_metadata(&dir, &table, |m| {
        without_key_ids(m);
        m["properties"]["timelake.series-key"] = json!("slot");
        let by_slot = json!({ "source-id": 2, "field-id": 1001, "name": "slot", "transform": "identity" });
        m["partition-specs"].as_array_mut().unwrap().push(json!({ "spec-id": 1, "fields": [by_slot] }));
        m["default-spec-id"] = json!(1);
        m["last-partition-id"] = json!(1001);
    });
    let (_, table) = reopened(&dir).await;
    assert_eq!(table.contract().sort_columns(), ["slot", "time"]);
    let file = dir.path().join(format!("iot/r/metadata/v{}.metadata.json", table.version()));
    let shared = Metadata::parse(&std::fs::read(file).unwrap()).unwrap().contract().unwrap();
    assert_eq!((shared.key_ids, shared.series_key), (table.contract().key_ids.clone(), vec!["slot".to_string()]));
}

/// The setting still has the name from before a swap, and the schema that says so is gone. Only the
/// stored field ids can tell then that a rename is the reason.
#[tokio::test(flavor = "multi_thread")]
async fn a_swap_without_the_first_schema_needs_the_stored_ids() {
    for old in [false, true] {
        let (dir, table) = table().await;
        change_fields(&dir, &table, |f| (f[1]["name"], f[2]["name"]) = (json!("slot"), json!("device")));
        let (_, table) = reopened(&dir).await;
        change_metadata(&dir, &table, |m| {
            sorted_by(m, [3, 1]);
            without_first_schema(m);
            if old {
                without_key_ids(m);
            }
        });
        let (_, mut table) = reopened(&dir).await;
        let readings = [readings(["time", "slot", "device", "value"], 2)];
        if old {
            let why = table.append(&readings, no_maintenance()).await.unwrap_err().to_string();
            assert!(why.contains("timelake.series-key") && why.contains("--set series-key=slot"), "{why}");
            table.set_properties(&[("series-key", Some("device"))]).await.unwrap_err();
            table = table.set_properties(&[("series-key", Some("slot"))]).await.unwrap();
        }
        let (table, appended) = table.append(&readings, no_maintenance()).await.unwrap();
        assert_eq!((appended.rows, table.contract().sort_columns()), (2, vec!["slot".into(), "time".into()]));
    }
}

/// The rollup of a renamed table can't be refreshed, since its query has the column's old name (#292).
/// Snapshots still expire, or the table's metadata would grow with each commit.
#[tokio::test(flavor = "multi_thread")]
async fn snapshots_expire_although_a_rollup_cannot_be_refreshed() {
    let (dir, lake) = temp_lake();
    let mut options = opts();
    options.properties.insert(property::SNAPSHOT_RETENTION.into(), "0s".into());
    options.properties.insert(property::MIN_SNAPSHOTS.into(), "1".into());
    let table = lake.create_table("iot.r", &readings(NAMES, 0).schema(), options).await.unwrap();
    table.append(&[readings(NAMES, 0)], no_maintenance()).await.unwrap();
    let create = "CREATE MATERIALIZED ROLLUP iot.r_1h AS \
                  SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket, max(value) FROM iot.r \
                  GROUP BY device, bucket WITH (refresh_interval = 'off')";
    rows(&Session::new(lake.clone()), create).await;
    change_fields(&dir, &lake.table("iot.r").await.unwrap(), |f| f[1]["name"] = json!("dev"));

    let (lake, mut table) = reopened(&dir).await;
    for minute in 1..4 {
        let readings = readings(["time", "dev", "slot", "value"], minute);
        (table, _) = table.append(&[readings], no_maintenance()).await.unwrap();
    }
    let why = table.maintain(MaintainOptions::default()).await.unwrap_err().to_string();
    assert!(why.contains("device"), "{why}");
    assert_eq!(lake.table("iot.r").await.unwrap().metadata().snapshots().count(), 1);
}

/// Under a key that may be the wrong one, the readings of two devices would count as copies of one, and the last-value
/// index would answer for the wrong series. So a query is refused as an append is, whether or not the columns exist.
#[tokio::test]
async fn a_query_is_refused_while_the_key_isnt_known() {
    const QUERIES: [&str; 3] = [
        "SELECT count(*) FROM iot.r",
        "SELECT value FROM (SELECT *, row_number() OVER (PARTITION BY slot ORDER BY time DESC) AS n FROM iot.r) WHERE n = 1",
        "SELECT value FROM iot.r WHERE slot = 7 ORDER BY time DESC LIMIT 1",
    ];
    for why in ["timelake.series-key", "timelake.ingest-time-column"] {
        let (dir, table) = table().await;
        // The same readings again, in a file that overlaps the first.
        let (table, _) = table.append(&[readings(NAMES, 0)], no_maintenance()).await.unwrap();
        if why == "timelake.series-key" {
            change_metadata(&dir, &table, |m| m["properties"][why] = json!("slot"));
        } else {
            change_fields(&dir, &table, |f| f.retain(|f| f["name"] != "_ingest_ts"));
        }
        let (lake, _) = reopened(&dir).await;
        let session = Session::new(lake);
        for sql in QUERIES {
            let answer = async { session.sql(sql).await?.collect().await.map_err(timelake::Error::from) };
            let error = answer.await.expect_err(sql).to_string();
            assert!(error.contains(why), "{sql}: {error}");
        }
    }
}

/// Compaction goes on after a rename, also if a rollup can't be refreshed, here because its value
/// column was dropped. It leaves the partition that stays past the retention for the rows the rollup
/// lacks.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_after_a_rename_leaves_what_stays_for_a_rollup() {
    let (dir, lake) = temp_lake();
    let mut options = opts();
    options.properties.insert(property::RETENTION.into(), "30d".into());
    let table = lake.create_table("iot.r", &readings(NAMES, 0).schema(), options).await.unwrap();
    table.append(&[readings(NAMES, 0)], no_maintenance()).await.unwrap();
    let create = "CREATE MATERIALIZED ROLLUP iot.r_1h AS \
                  SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket, max(value) FROM iot.r \
                  GROUP BY device, bucket WITH (refresh_interval = 'off')";
    rows(&Session::new(lake.clone()), create).await;
    change_fields(&dir, &lake.table("iot.r").await.unwrap(), |f| {
        f[1]["name"] = json!("dev");
        f.retain(|f| f["name"] != "value");
    });

    let (lake, mut table) = reopened(&dir).await;
    common::away_from_midnight().await;
    let minutes_a_day = 24 * 60;
    let days = (chrono::Utc::now().timestamp_micros() - T0) / 60_000_000 / minutes_a_day;
    let today = i32::try_from(days * minutes_a_day).unwrap();
    for minute in [1, 2, 3, today, today + 1] {
        let readings = readings(["time", "dev", "slot", "value"], minute).project(&[0, 1, 2]).unwrap();
        (table, _) = table.append(&[readings], no_maintenance()).await.unwrap();
    }
    let Err(Error::RollupNotRefreshed { report, .. }) = table.maintain(MaintainOptions::default()).await else {
        panic!("the rollup can't be refreshed");
    };
    assert_eq!((report.partitions_dropped, report.files_rewritten, report.files_written), (0, 2, 1), "{report:?}");
    // The four files of the old day, and today's one.
    assert_eq!(lake.table("iot.r").await.unwrap().files().await.unwrap().len(), 5);
}
