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
use serde_json::json;
use timelake::{Lake, MaintainOptions, Session, Table};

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

        // Files from before the change have the names of today in queries, and compaction leaves them (#291).
        let readings =
            format!("SELECT count(*), count(DISTINCT {}), count(DISTINCT {}) FROM iot.r", names[1], names[0]);
        let counts = rows(&Session::new(lake.clone()), &readings).await;
        let counts: Vec<_> = counts[0].columns().iter().map(|c| c.as_primitive::<Int64Type>().value(0)).collect();
        assert_eq!(counts, [8, 2, 4], "{what}");
        let (after, report) = table.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!((report.files_rewritten, after.files().await.unwrap().len()), (0, 4), "{what}");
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
    for (value, why) in [("value", "must be a timestamp"), ("arrived", "which no schema")] {
        let err = table.set_properties(&[("ingest-time-column", Some(value))]).await.unwrap_err().to_string();
        assert!(err.contains(why), "{err}");
    }

    table.set_properties(&[("ingest-time-column", None)]).await.unwrap();
    let (lake, table) = reopened(&dir).await;
    let (_, appended) = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap();
    assert_eq!(appended.rows, 2);
    assert_eq!(scalar_i64(&Session::new(lake), "SELECT count(*) FROM iot.r").await, 6);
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
        assert!(err.contains("(dev, time, _ingest_ts)") || err.contains("is sorted by"), "{change:?}: {err}");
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

/// Another program set the series key to a column that the table isn't sorted by.
#[tokio::test(flavor = "multi_thread")]
async fn a_disputed_series_key_can_be_set_right() {
    let (dir, table) = table().await;
    change_metadata(&dir, &table, |m| m["properties"]["timelake.series-key"] = json!("slot"));
    let (_, table) = reopened(&dir).await;
    let why = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap_err().to_string();
    assert!(why.contains(r#"timelake.series-key names "slot", but the table is sorted by "device", "time""#), "{why}");
    let table = table.set_properties(&[("series-key", Some("device"))]).await.unwrap();
    let (_, appended) = table.append(&[readings(NAMES, 2)], no_maintenance()).await.unwrap();
    assert_eq!(appended.rows, 2);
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
