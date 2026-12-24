//! Rollups after another program changed the columns they name (#292). Queries give what the raw table's rows give, and
//! a rollup whose columns are others now is neither used nor refreshed, and says why.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use common::{Change, DAY, T0, change_fields, files_under, opts, rows, temp_lake};
use serde_json::{Value, json};
use timelake::{AppendOptions, Lake, MaintainOptions, Session, Table};

const MINUTE: i64 = DAY / 24 / 60;

const CREATE: &str = "CREATE MATERIALIZED ROLLUP iot.r_1h AS
    SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket, max(value) AS top, min(extra) AS low, count(*) AS n
    FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')";

/// `value` and `extra` are of the same type and far apart; `note` is in no rollup.
fn readings(start: i64, n: i64) -> RecordBatch {
    let rows = usize::try_from(n).unwrap();
    let column = |of: fn(i64) -> f64| Arc::new(Float64Array::from_iter_values((0..n).map(of))) as ArrayRef;
    let times = TimestampMicrosecondArray::from_iter_values((0..n).map(|i| start + i * MINUTE)).with_timezone("+00:00");
    RecordBatch::try_from_iter([
        ("time", Arc::new(times) as ArrayRef),
        ("device", Arc::new(Int32Array::from(vec![1; rows]))),
        ("value", column(|i| i as f64)),
        ("extra", column(|i| 1000.0 + i as f64)),
        ("note", column(|_| 0.0)),
    ])
    .unwrap()
}

fn open(dir: &Path) -> Lake {
    Lake::open(dir.to_str().unwrap(), HashMap::new()).unwrap()
}

async fn append(dir: &Path, batch: RecordBatch) {
    open(dir).table("iot.r").await.unwrap().append(&[batch], AppendOptions::default()).await.unwrap();
    timelake::flush().await;
}

async fn lake_with_rollup() -> tempfile::TempDir {
    let (dir, lake) = temp_lake();
    let first = readings(T0, 300);
    let t = lake.create_table("iot.r", &first.schema(), opts()).await.unwrap();
    t.append(&[first], AppendOptions::default()).await.unwrap();
    rows(&Session::new(lake), CREATE).await;
    timelake::flush().await;
    dir
}

async fn change(dir: &tempfile::TempDir, table: &str, change: Change) {
    change_fields(dir, &open(dir.path()).table(table).await.unwrap(), change);
}

/// The names of columns `a` and `b` change places.
fn swap(fields: &mut [Value], a: &str, b: &str) {
    for field in fields {
        let name = field["name"].as_str().unwrap();
        let new = if name == a {
            b
        } else if name == b {
            a
        } else {
            continue;
        };
        field["name"] = json!(new);
    }
}

fn rename(fields: &mut [Value], from: &str, to: &str) {
    fields.iter_mut().find(|f| f["name"] == from).unwrap()["name"] = json!(to);
}

/// Another column gets the name of one that is dropped.
fn replace(fields: &mut Vec<Value>, name: &str) {
    let mut new = fields.iter().find(|f| f["name"] == name).unwrap().clone();
    fields.retain(|f| f["name"] != name);
    new["id"] = json!(50);
    new["required"] = json!(false);
    fields.push(new);
}

/// Whether an hourly `aggregate` came from the rollup. It is the one of the raw rows in any case.
async fn routed(dir: &Path, aggregate: &str) -> bool {
    let sql = format!(
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, {aggregate} FROM iot.r GROUP BY 1, 2 ORDER BY 1, 2"
    );
    let (with, without) = (Session::new(open(dir)), Session::new(open(dir)));
    without.sql("SET timelake.rollup_routing = false").await.unwrap();
    let text =
        async |s: &Session| arrow::util::pretty::pretty_format_batches(&rows(s, &sql).await).unwrap().to_string();
    assert_eq!(text(&with).await, text(&without).await, "{aggregate}");
    let plan = with.sql(&sql).await.unwrap().into_optimized_plan().unwrap();
    plan.display_indent().to_string().contains("r_1h")
}

async fn refresh(dir: &Path) -> Result<(), String> {
    let s = Session::new(open(dir));
    let refreshed = s.sql("REFRESH MATERIALIZED ROLLUP iot.r_1h").await.map_err(|e| e.to_string())?;
    let done = refreshed.collect().await.map(|_| ()).map_err(|e| e.to_string());
    timelake::flush().await;
    done
}

async fn problem(dir: &Path) -> Option<String> {
    let info = open(dir).table("iot.r_1h").await.unwrap().info().await.unwrap().rollup.unwrap();
    assert_eq!((info.source.as_str(), info.bucket.as_str()), ("iot.r", "1h"));
    info.problem
}

/// Changes the newest metadata of a table, as another program can.
fn change_metadata(dir: &Path, table: &str, change: impl Fn(&mut Value)) {
    let folder = dir.join(table.replace('.', "/")).join("metadata");
    let version = |p: &Path| p.file_name()?.to_str()?.strip_prefix('v')?.strip_suffix(".metadata.json")?.parse().ok();
    let newest = files_under(&folder).into_iter().max_by_key(|p| version(p).unwrap_or(0u64)).unwrap();
    let mut metadata: Value = serde_json::from_slice(&std::fs::read(&newest).unwrap()).unwrap();
    change(&mut metadata);
    std::fs::write(&newest, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let _ = std::fs::remove_file(folder.join("timelake-head"));
}

/// What the rollup stores of its columns.
const IDS: &str = concat!(
    r#"{"source":{"series-key":[2],"time-column":1,"aggregates":[3,4,null]},"#,
    r#""rollup":{"series-key":[1],"time-column":2,"aggregates":[3,4,5]}}"#
);

async fn stored_ids(dir: &Path) -> Option<String> {
    open(dir).table("iot.r_1h").await.unwrap().metadata().properties().get("timelake.rollup-field-ids").cloned()
}

/// The rollup as 0.7.0 and older make it: without field ids.
fn without_ids(dir: &Path) {
    change_metadata(dir, "iot.r_1h", |metadata| {
        let ids = metadata["properties"].as_object_mut().unwrap().remove("timelake.rollup-field-ids").unwrap();
        assert_eq!(ids, IDS);
    });
}

/// The columns of `batch` that `table` has, under the names it has for them.
fn common_columns(table: &Table, batch: &RecordBatch) -> RecordBatch {
    let schema = table.schema();
    let columns = schema.fields().iter().filter(|field| field.name() != "_ingest_ts").map(|field| {
        let column = batch.column_by_name(field.name()).or_else(|| batch.column_by_name("value"));
        (field.name().clone(), Arc::clone(column.unwrap()))
    });
    RecordBatch::try_from_iter(columns.collect::<Vec<_>>()).unwrap()
}

/// Columns that a rollup names stand for others, or are gone, in the raw table or in the rollup itself. With and without
/// the field ids that 0.7.0 doesn't store.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_whose_columns_changed_is_not_used() {
    let cases: [(&str, Change, &str, &str); 8] = [
        ("iot.r", |f| swap(f, "value", "extra"), "max(value)", "column value of iot.r was renamed to extra"),
        ("iot.r", |f| swap(f, "extra", "note"), "max(value)", "column extra of iot.r was renamed to note"),
        ("iot.r", |f| rename(f, "value", "reading"), "min(extra)", "column value of iot.r was renamed to reading"),
        ("iot.r", |f| replace(f, "value"), "max(value)", "column value of iot.r was replaced by another one"),
        ("iot.r", |f| f.retain(|f| f["name"] != "extra"), "max(value)", "iot.r has no column extra"),
        ("iot.r_1h", |f| swap(f, "top", "low"), "max(value)", "column top of iot.r_1h was renamed to low"),
        ("iot.r_1h", |f| rename(f, "top", "highest"), "max(value)", "column top of iot.r_1h was renamed to highest"),
        ("iot.r_1h", |f| replace(f, "top"), "max(value)", "column top of iot.r_1h was replaced by another one"),
    ];
    for (table, changed, aggregate, why) in cases {
        for stored in [true, false] {
            let dir = lake_with_rollup().await;
            let path = dir.path();
            assert!(routed(path, "max(value)").await);
            assert_eq!(problem(path).await, None);
            if !stored {
                without_ids(path);
                assert!(routed(path, "max(value)").await, "nothing has changed");
            }
            change(&dir, table, changed).await;
            let case = format!("{why}, stored: {stored}");
            assert!(!routed(path, aggregate).await, "{case}");
            assert!(problem(path).await.is_some_and(|p| p.contains(why)), "{case}: {:?}", problem(path).await);

            // Rows after the change are not mixed into the rollup.
            let before = open(path).table("iot.r_1h").await.unwrap().version();
            let raw = open(path).table("iot.r").await.unwrap();
            append(path, common_columns(&raw, &readings(T0 + DAY, 60))).await;
            let error = refresh(path).await.unwrap_err();
            assert!(error.contains(why) && error.contains("create it again"), "{case}: {error}");
            let raw = open(path).table("iot.r").await.unwrap();
            let error = raw.maintain(MaintainOptions::default()).await.unwrap_err().to_string();
            assert!(error.contains(why), "{case}: {error}");
            assert_eq!(open(path).table("iot.r_1h").await.unwrap().version(), before, "{case}");
            assert!(!routed(path, aggregate).await, "{case}");
        }
    }
}

/// What doesn't change the columns a rollup names leaves it as it is, and creating a rollup takes the columns that have
/// the names then, whatever they were called before.
#[tokio::test(flavor = "multi_thread")]
async fn other_changes_of_columns_leave_a_rollup_alone() {
    let changes: [Change; 4] = [
        |f| f.push(json!({"id": 60, "name": "new", "required": false, "type": "double"})),
        |f| rename(f, "note", "remark"),
        |f| f.retain(|f| f["name"] != "note"),
        |f| f.swap(2, 4),
    ];
    for changed in changes {
        for stored in [true, false] {
            let dir = lake_with_rollup().await;
            let path = dir.path();
            if !stored {
                without_ids(path);
            }
            change(&dir, "iot.r", changed).await;
            assert!(routed(path, "max(value)").await, "stored: {stored}");
            assert_eq!(problem(path).await, None);
            let raw = open(path).table("iot.r").await.unwrap();
            append(path, common_columns(&raw, &readings(T0 + DAY, 60))).await;
            refresh(path).await.unwrap();
            assert!(routed(path, "max(value)").await, "stored: {stored}");
        }
    }

    let dir = lake_with_rollup().await;
    change(&dir, "iot.r", |f| swap(f, "value", "extra")).await;
    let s = Session::new(open(dir.path()));
    rows(&s, "DROP MATERIALIZED ROLLUP iot.r_1h").await;
    rows(&s, CREATE).await;
    timelake::flush().await;
    assert!(routed(dir.path(), "max(value)").await);
    assert_eq!(problem(dir.path()).await, None);
    refresh(dir.path()).await.unwrap();
}

/// A rollup from 0.7.0 or older gets the field ids with its next refresh. Without them, and without the raw table's
/// first schema, nothing says what its columns were when it was made.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_rollup_gets_its_field_ids() {
    fn add_a_column(fields: &mut Vec<Value>) {
        fields.push(json!({"id": 60, "name": "new", "required": false, "type": "double"}));
    }
    let drop_first_schema = |metadata: &mut Value| {
        metadata["schemas"].as_array_mut().unwrap().retain(|s| s["schema-id"] != 0);
    };
    for refreshed in [true, false] {
        let dir = lake_with_rollup().await;
        let path = dir.path();
        without_ids(path);
        assert_eq!(stored_ids(path).await, None);
        if refreshed {
            refresh(path).await.unwrap();
            assert_eq!(stored_ids(path).await.as_deref(), Some(IDS));
        }
        change(&dir, "iot.r", add_a_column).await;
        change_metadata(path, "iot.r", drop_first_schema);
        assert_eq!(routed(path, "max(value)").await, refreshed);
        let why = problem(path).await;
        assert_eq!(why.is_none(), refreshed, "{why:?}");
        assert!(why.is_none_or(|why| why.contains("can't tell whether column device of iot.r")));
        assert_eq!(refresh(path).await.is_ok(), refreshed);
    }
}
