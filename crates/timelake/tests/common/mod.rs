//! Helpers shared by the integration tests: a small IoT schema, generated batches, SQL shortcuts,
//! and plan inspection. Test files declare it `pub mod common;`: its items are public then, so
//! those a test binary doesn't use aren't dead code.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arrow::array::{Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use serde_json::{Value, json};
use timelake::datafusion::datasource::memory::MemorySourceConfig;
use timelake::datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use timelake::datafusion::datasource::source::DataSourceExec;
use timelake::datafusion::physical_plan::ExecutionPlan;
use timelake::datafusion::physical_plan::empty::EmptyExec;
use timelake::{AppendOptions, Lake, MaintainOptions, Session, Table, TableOptions};

pub const DAY: i64 = 86_400_000_000;
pub const T0: i64 = 1_767_225_600_000_000; // 2026-01-01T00:00:00Z

pub fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("device", DataType::Int32, true),
        Field::new("site", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
    ]))
}

/// `devices` devices, one point every `step` µs from `start`, `n` points each, in time order.
pub fn batch(start: i64, n: i64, step: i64, devices: i32, value: impl Fn(i32, i64) -> f64) -> RecordBatch {
    let points: Vec<(i64, i32)> = (0..n).flat_map(|i| (0..devices).map(move |d| (i, d))).collect();
    let times = points.iter().map(|&(i, _)| start + i * step);
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(TimestampMicrosecondArray::from_iter_values(times).with_timezone("UTC")),
            Arc::new(Int32Array::from_iter_values(points.iter().map(|&(_, d)| d))),
            Arc::new(StringArray::from_iter_values(points.iter().map(|&(_, d)| format!("site-{}", d % 3)))),
            Arc::new(Float64Array::from_iter_values(points.iter().map(|&(i, d)| value(d, i)))),
        ],
    )
    .unwrap()
}

/// A time-series table keyed by device.
pub fn opts() -> TableOptions {
    TableOptions { time_column: Some("time".into()), series_key: vec!["device".into()], ..Default::default() }
}

/// An append without inline maintenance, so a test controls the files.
pub fn no_maintenance() -> AppendOptions {
    AppendOptions { maintain: Some(false), ..AppendOptions::default() }
}

/// A lake in a fresh temporary directory (deleted when the guard drops).
pub fn temp_lake() -> (tempfile::TempDir, Lake) {
    let dir = tempfile::tempdir().unwrap();
    let lake = Lake::open(dir.path().to_str().unwrap(), HashMap::new()).unwrap();
    (dir, lake)
}

/// A session that reads a file of any size in parts, in eight partitions, each of which reads its own:
/// `testing::in_parts` in the library says why.
pub fn session(lake: Lake) -> Session {
    let mut config = Session::config().with_target_partitions(8);
    config.options_mut().optimizer.repartition_file_min_size = 0;
    config.options_mut().execution.enable_file_stream_work_stealing = false;
    Session::with_config(lake, config)
}

/// Writes to a new table of `lake`, and reads it: files on their own, files that share readings, the latest rows, and a
/// compacted table. Then it drops another one.
pub async fn assert_usable(lake: &Lake) {
    let session = session(lake.clone());
    let sum = "SELECT CAST(sum(value) AS BIGINT) FROM iot.readings";
    let mut table = lake.create_table("iot.readings", &schema(), opts()).await.unwrap();
    for (value, expected) in [(1.0, 30), (2.0, 60)] {
        table = table.append(&[batch(T0, 10, 1_000_000, 3, |_, _| value)], no_maintenance()).await.unwrap().0;
        assert_eq!(scalar_i64(&session, sum).await, expected);
    }
    assert_eq!(session.latest("iot.readings").await.unwrap().count().await.unwrap(), 3);
    table.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(scalar_i64(&session, sum).await, 60);
    // A file that Timelake wrote is known by its name in a listing, and goes with a drop.
    let place = table.location().replace("/readings", "/left");
    let file = format!("{place}/data/time_day=2026-01-01/01941f29-7c00-7000-8000-0123456789ab.parquet");
    lake.storage().write(&file, "?".into()).await.unwrap();
    lake.drop_table("iot.left").await.unwrap();
    assert!(lake.storage().list(&place).await.unwrap().iter().all(|left| left.uri != file));
}

/// What another engine does to a table's columns, as they are in its metadata.
pub type Change = fn(&mut Vec<Value>);

/// Commits a new schema for `table` made from its fields, the way another engine does.
pub fn change_fields(dir: &tempfile::TempDir, table: &Table, change: Change) {
    change_metadata(dir, table, |metadata| {
        let schemas = metadata["schemas"].as_array().unwrap();
        let mut schema = schemas.iter().max_by_key(|s| s["schema-id"].as_i64()).unwrap().clone();
        let id = schema["schema-id"].as_i64().unwrap() + 1;
        schema["schema-id"] = json!(id);
        change(schema["fields"].as_array_mut().unwrap());
        metadata["schemas"].as_array_mut().unwrap().push(schema);
        metadata["current-schema-id"] = json!(id);
        metadata["last-column-id"] = json!(100);
    });
}

/// Commits changed metadata for the table that `table` is the newest version of.
pub fn change_metadata(dir: &tempfile::TempDir, table: &Table, change: impl FnOnce(&mut Value)) {
    let folder = dir.path().join(table.name().to_string().replace('.', "/")).join("metadata");
    let file = |version: u64| folder.join(format!("v{version}.metadata.json"));
    let version = table.version();
    let mut metadata: Value = serde_json::from_slice(&std::fs::read(file(version)).unwrap()).unwrap();
    change(&mut metadata);
    std::fs::write(file(version + 1), metadata.to_string()).unwrap();
    std::fs::write(folder.join("version-hint.text"), (version + 1).to_string()).unwrap();
}

pub async fn rows(s: &Session, sql: &str) -> Vec<RecordBatch> {
    s.sql(sql).await.unwrap().collect().await.unwrap()
}

/// The first value of the first column, as i64.
pub async fn scalar_i64(s: &Session, sql: &str) -> i64 {
    let b = rows(s, sql).await;
    let c = arrow::compute::cast(b[0].column(0), &DataType::Int64).unwrap();
    c.as_any().downcast_ref::<Int64Array>().unwrap().value(0)
}

/// One string column of a result, concatenated across batches.
pub fn strings(batches: &[RecordBatch], column: &str) -> Vec<String> {
    batches
        .iter()
        .flat_map(|b| {
            let c = arrow::compute::cast(b.column_by_name(column).unwrap(), &DataType::Utf8).unwrap();
            let c = c.as_any().downcast_ref::<StringArray>().unwrap().clone();
            (0..c.len()).map(move |i| c.value(i).to_string())
        })
        .collect()
}

/// What a scan in a physical plan reads.
#[derive(Debug, PartialEq, Eq)]
pub enum Scan {
    /// The last-value index (an in-memory batch).
    LastValueIndex,
    /// This many data files.
    Files(usize),
    /// Nothing: every file was pruned.
    Nothing,
}

/// The scans and operator names of a query's physical plan.
#[derive(Debug)]
pub struct Plan {
    pub scans: Vec<Scan>,
    pub operators: Vec<String>,
}

impl Plan {
    pub fn has(&self, operator: &str) -> bool {
        self.operators.iter().any(|o| o == operator)
    }
}

pub async fn plan(s: &Session, sql: &str) -> Plan {
    fn walk(node: &Arc<dyn ExecutionPlan>, plan: &mut Plan) {
        plan.operators.push(node.name().to_string());
        if node.downcast_ref::<EmptyExec>().is_some() {
            plan.scans.push(Scan::Nothing);
        }
        if let Some(exec) = node.downcast_ref::<DataSourceExec>() {
            let source = exec.data_source();
            if let Some(files) = source.downcast_ref::<FileScanConfig>() {
                plan.scans.push(Scan::Files(files.file_groups.iter().map(FileGroup::len).sum()));
            } else if source.downcast_ref::<MemorySourceConfig>().is_some() {
                plan.scans.push(Scan::LastValueIndex);
            }
        }
        for child in node.children() {
            walk(child, plan);
        }
    }
    let physical = s.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
    let mut plan = Plan { scans: vec![], operators: vec![] };
    walk(&physical, &mut plan);
    plan
}

/// The `value` column of a result (or its only column), concatenated across batches.
pub fn f64_values(batches: &[RecordBatch]) -> Vec<f64> {
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column_by_name("value").unwrap_or_else(|| b.column(0));
            c.as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec()
        })
        .collect()
}

/// When today (UTC) began, in microseconds since the epoch: what tests count days back from. If the day ends soon, it
/// waits for the next one first ([`away_from_midnight`]).
pub fn today() -> i64 {
    away_from_midnight();
    chrono::Utc::now().timestamp_micros().div_euclid(DAY) * DAY
}

/// Waits for the next day (UTC) if the tests of this process began less than ten minutes before it. A test that counts
/// days back from today could see two of them otherwise, and so could the engine. All tests together take less than
/// that.
///
/// [`today`] calls it, so only a test that asks for the time in another way does as well. It blocks the thread, since a
/// test asks for the day in many places, also where nothing is awaited.
pub fn away_from_midnight() {
    static UNTIL: OnceLock<Option<i64>> = OnceLock::new();
    let now = || chrono::Utc::now().timestamp_micros();
    let until = UNTIL.get_or_init(|| {
        let midnight = (now() / DAY + 1) * DAY;
        let until = (midnight - now() < 10 * 60 * 1_000_000).then_some(midnight)?;
        // The test runner holds back what `eprintln!` prints.
        let _ = writeln!(std::io::stderr(), "tests that count days wait until 00:00 UTC, since the day ends soon");
        Some(until)
    });
    if let Some(left) = until.and_then(|until| u64::try_from(until - now()).ok()) {
        std::thread::sleep(Duration::from_micros(left + 1));
    }
}

/// Every file under `dir`, at any depth.
pub fn files_under(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = vec![];
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files_under(&path));
        } else {
            out.push(path);
        }
    }
    out
}
