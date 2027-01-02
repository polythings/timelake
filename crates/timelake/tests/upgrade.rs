//! Lakes written by every release (`fixtures/upgrade/<version>`, made by `scripts/upgrade_fixture.py`): today's engine
//! answers from them what `expect.json` says, before and after `upgrade`, and refuses a table of a newer format.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use arrow::array::{Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::util::display::array_value_to_string;
use common::{files_under, rows, session};
use serde_json::{Map, Value};
use timelake::{AppendOptions, Lake, MaintainOptions, Table, UpgradeOptions, property};
use timelake_format::keys::KeyIds;
use timelake_format::{FORMAT_VERSION, FormatVersion};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/upgrade")
}

/// A copy of a fixture, which a test may write to, and what it must answer.
struct Fixture {
    version: String,
    expect: Value,
    lake: Lake,
    _dir: tempfile::TempDir,
}

fn open(version: &str, url: &str) -> (tempfile::TempDir, Lake) {
    let (dir, source) = (tempfile::tempdir().unwrap(), fixtures().join(version));
    for file in files_under(&source.join("lake")) {
        let copy = dir.path().join(file.strip_prefix(&source).unwrap());
        std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
        std::fs::copy(&file, &copy).unwrap();
    }
    let options = HashMap::from([("timelake_local_root".to_string(), dir.path().to_str().unwrap().to_string())]);
    let lake = Lake::open(url, options).unwrap();
    (dir, lake)
}

/// The fixture of every release.
fn releases() -> Vec<Fixture> {
    let mut versions: Vec<_> = std::fs::read_dir(fixtures())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with(|c: char| c.is_ascii_digit()))
        .collect();
    versions.sort();
    assert!(versions.len() >= 6, "{versions:?}");
    let load = |version: String| {
        let expect: Value =
            serde_json::from_slice(&std::fs::read(fixtures().join(&version).join("expect.json")).unwrap()).unwrap();
        let (dir, lake) = open(&version, expect["url"].as_str().unwrap());
        Fixture { version, expect, lake, _dir: dir }
    };
    versions.into_iter().map(load).collect()
}

/// A result as JSON rows, numbers as Arrow prints them.
fn json(batches: &[RecordBatch]) -> Value {
    let row = |b: &RecordBatch, i: usize| {
        let cell = |(c, f): (usize, &arrow::datatypes::FieldRef)| {
            let text = array_value_to_string(b.column(c), i).unwrap();
            let value = if f.data_type().is_numeric() { text.parse().unwrap() } else { Value::String(text) };
            (f.name().clone(), value)
        };
        Value::Object(b.schema().fields().iter().enumerate().map(cell).collect::<Map<_, _>>())
    };
    batches.iter().flat_map(|b| (0..b.num_rows()).map(move |i| row(b, i))).collect()
}

/// Checks the fixture's queries, latest rows, and row counts.
async fn check(f: &Fixture, when: &str) {
    let session = session(f.lake.clone());
    for q in f.expect["queries"].as_array().unwrap() {
        let sql = q["sql"].as_str().unwrap();
        assert_eq!(json(&rows(&session, sql).await), q["rows"], "{} {when}: {sql}", f.version);
    }
    for (table, latest) in f.expect["latest"].as_object().unwrap() {
        session.latest(table.as_str()).await.unwrap();
        let sql = format!(
            "SELECT device_id, CAST(to_unixtime(max(time)) AS BIGINT) AS time, last_value(temp ORDER BY time) AS temp \
             FROM {table} GROUP BY device_id ORDER BY device_id"
        );
        assert_eq!(&json(&rows(&session, &sql).await), latest, "{} {when}: latest of {table}", f.version);
        let index = session.latest(table.as_str()).await.unwrap().collect().await.unwrap();
        let mut indexed: Vec<_> = json(&index).as_array().unwrap().iter().map(|r| r["temp"].clone()).collect();
        let mut expected: Vec<_> = latest.as_array().unwrap().iter().map(|r| r["temp"].clone()).collect();
        let by_value = |v: &Value| v.as_f64().unwrap().to_bits();
        indexed.sort_by_key(by_value);
        expected.sort_by_key(by_value);
        assert_eq!(indexed, expected, "{} {when}: last-value index of {table}", f.version);
    }
}

/// One reading of device `d9`, on 2026-02-01.
fn reading(schema: &arrow::datatypes::SchemaRef) -> RecordBatch {
    let names = ["time", "device_id", "temp"].map(|n| schema.index_of(n).unwrap());
    RecordBatch::try_new(
        std::sync::Arc::new(schema.project(&names).unwrap()),
        vec![
            std::sync::Arc::new(
                TimestampMicrosecondArray::from(vec![1_769_904_000_000_000]).with_timezone_opt(time_zone(schema)),
            ),
            std::sync::Arc::new(StringArray::from(vec!["d9"])),
            std::sync::Arc::new(Float64Array::from(vec![1.0])),
        ],
    )
    .unwrap()
}

fn time_zone(schema: &arrow::datatypes::SchemaRef) -> Option<std::sync::Arc<str>> {
    match schema.field_with_name("time").unwrap().data_type() {
        arrow::datatypes::DataType::Timestamp(_, zone) => zone.clone(),
        other => panic!("time is {other}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_what_every_release_wrote() {
    for f in releases() {
        check(&f, "as written").await;
    }
}

/// The columns that a table's stored field ids say are its key.
fn stored_key(table: &Table) -> Vec<String> {
    let Some(ids) = table.metadata().properties().get(property::KEY_FIELD_IDS) else { return vec![] };
    let ids: KeyIds = ids.parse().unwrap();
    let schema = table.schema();
    let name = |id: i32| {
        let mut fields = schema.fields().iter();
        fields.find(|f| f.metadata()["PARQUET:field_id"] == id.to_string()).unwrap().name().clone()
    };
    ids.series_key.into_iter().chain([ids.time_column]).chain(ids.ingest_time_column).map(name).collect()
}

/// `upgrade` brings each table to the current format without changing an answer, and a table of an old release takes
/// appends and maintenance like a new one.
#[tokio::test(flavor = "multi_thread")]
async fn upgrades_what_every_release_wrote() {
    for f in releases() {
        for (name, about) in f.expect["tables"].as_object().unwrap() {
            let table = f.lake.table(name.as_str()).await.unwrap();
            let written = about["format_version"].as_str().map_or(FormatVersion::UNVERSIONED, |v| v.parse().unwrap());
            assert_eq!(table.contract().format_version, written, "{} {name}", f.version);
            let (table, _) = table.upgrade(&UpgradeOptions::default()).await.unwrap();
            assert_eq!(table.contract().format_version, FORMAT_VERSION, "{} {name}", f.version);
            assert_eq!(stored_key(&table), table.contract().write_order(), "{} {name}", f.version);
        }
        check(&f, "upgraded").await;
        for name in f.expect["tables"].as_object().unwrap().keys() {
            f.lake.table(name.as_str()).await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
        }
        check(&f, "maintained").await;
        timelake::flush().await;
    }
}

/// A batch the release committed isn't loaded again by today's engine when it comes a second time.
#[tokio::test(flavor = "multi_thread")]
async fn remembers_the_batches_of_every_release() {
    for f in releases() {
        let table = f.lake.table(f.expect["batch"]["table"].as_str().unwrap()).await.unwrap();
        let batch_id = f.expect["batch"]["id"].as_str().map(str::to_string);
        let again = AppendOptions { batch_id, ..Default::default() };
        let (_, result) = table.append(&[reading(&table.schema())], again).await.unwrap();
        assert!(result.commit.duplicate, "{}", f.version);
        check(&f, "after a repeated batch").await;

        let (_, result) = table.append(&[reading(&table.schema())], AppendOptions::default()).await.unwrap();
        assert_eq!((result.rows, result.commit.duplicate), (1, false), "{}", f.version);
        timelake::flush().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn refuses_a_table_of_a_newer_format() {
    let (_dir, lake) = open("future", "http://127.0.0.1/lake");
    let session = session(lake.clone());
    let sql = "SELECT count(*) FROM iot.compacted";
    let read = async { session.sql(sql).await?.collect().await.map_err(timelake::Error::from) };
    let error = read.await.unwrap_err().to_string();
    assert!(error.contains("table format 9.0.0 is newer than this Timelake reads"), "{error}");
    let wrote = match lake.table("iot.compacted").await {
        Ok(table) => table.maintain(MaintainOptions::default()).await.map(|_| ()),
        Err(e) => Err(e),
    };
    assert!(wrote.unwrap_err().to_string().contains("9.0.0"));
}

/// A rollup of an earlier release has no distributions: queries for them read the raw rows. One with them can be created
/// beside it, and both take late rows.
#[tokio::test(flavor = "multi_thread")]
async fn distributions_beside_the_rollup_of_every_release() {
    for f in releases() {
        let table = f.lake.table("iot.readings").await.unwrap();
        if table.contract().rollups.is_empty() {
            continue;
        }
        let of = |filter: &str| {
            format!(
                "SELECT device_id, time_bucket(INTERVAL '1 day', time) AS bucket, distribution(temp) AS d,
                 time_weighted_distribution(time, temp) AS held FROM iot.readings {filter} GROUP BY device_id, bucket"
            )
        };
        let (s, raw) = (session(f.lake.clone()), session(f.lake.clone()));
        rows(&raw, "SET timelake.rollup_routing = false").await;
        let same = async |when: &str, up_to_date: bool| {
            let rollup = json(&rows(&s, "SELECT * FROM iot.with_distributions ORDER BY device_id, bucket").await);
            let sorted = format!("{} ORDER BY device_id, bucket", of(""));
            let want = json(&rows(&raw, &sorted).await);
            assert_eq!(json(&rows(&s, &sorted).await), want, "{} {when}", f.version);
            if !up_to_date {
                return;
            }
            // The rollup has its columns in another order.
            let by_name = |rows: Value| -> Vec<Vec<Value>> {
                let names = ["device_id", "bucket", "d", "held"];
                rows.as_array().unwrap().iter().map(|row| names.map(|n| row[n].clone()).to_vec()).collect()
            };
            assert_eq!(by_name(rollup), by_name(want), "{} {when}", f.version);
        };
        rows(&s, &format!("CREATE MATERIALIZED ROLLUP iot.with_distributions AS {}", of(""))).await;
        same("created", true).await;
        check(&f, "beside a rollup with distributions").await;
        let table = f.lake.table("iot.readings").await.unwrap();
        table.append(&[reading(&table.schema())], AppendOptions::default()).await.unwrap();
        same("after a new reading", false).await;
        rows(&s, "REFRESH MATERIALIZED ROLLUP iot.with_distributions").await;
        same("refreshed", true).await;
        let table = f.lake.table("iot.readings").await.unwrap();
        table.maintain(MaintainOptions::default()).await.unwrap();
        same("maintained", true).await;
        timelake::flush().await;
    }
}
