//! Tests of what a refresh reads (spec 27): each file once, however many queries and steps it takes.

use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int32Array, StringArray, TimestampMicrosecondArray};

use super::tests::{DAY, days_ago};
use super::*;
use crate::storage::Storage;
use crate::testing::{FaultyStore, answer, faulty_lake, no_maintenance, opts, reopen};
use crate::{Session, TableOptions};

const MINUTE: i64 = DAY / 24 / 60;

/// `iot.r` with `days` of readings of 100 devices, one a minute, in a file for each day. Every tenth device has no site.
async fn readings(days: i64) -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    let rows = |age: i64| {
        let of = || (0..100).flat_map(|device| (0..24 * 60).map(move |minute| (device, minute)));
        let times = of().map(|(_, minute)| days_ago(age) + minute * MINUTE);
        let sites = of().map(|(device, _)| (device % 10 > 0).then(|| format!("site {}", device % 7)));
        let values =
            of().map(|(device, minute)| f64::from(device) * 1e3 + f64::from(i32::try_from(minute * 37 % 101).unwrap()));
        let columns: [(&str, ArrayRef); 4] = [
            ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(times).with_timezone("UTC"))),
            ("site", Arc::new(sites.collect::<StringArray>())),
            ("device", Arc::new(of().map(|(device, _)| Some(device)).collect::<Int32Array>())),
            ("value", Arc::new(Float64Array::from_iter_values(values))),
        ];
        RecordBatch::try_from_iter_with_nullable(columns.map(|(name, column)| (name, column, name != "time"))).unwrap()
    };
    let o = TableOptions {
        chunk: Some("1d".parse().unwrap()),
        series_key: ["site", "device"].map(String::from).to_vec(),
        ..opts()
    };
    let mut table = lake.create_table("iot.r", &rows(1).schema(), o).await.unwrap();
    for age in 1..=days {
        table = table.append(&[rows(age)], no_maintenance()).await.unwrap().0;
    }
    let s = Session::new(lake);
    for (name, width) in [("r_minute", "1 minute"), ("r_hour", "1 hour")] {
        let sql = format!(
            "CREATE MATERIALIZED ROLLUP iot.{name} AS SELECT time_bucket(INTERVAL '{width}', time) AS bucket, site, device,
             sum(value) AS total, count(*) AS n FROM iot.r GROUP BY 1, site, device WITH NO DATA"
        );
        answer(&s, &sql).await.unwrap();
    }
    crate::flush().await;
    store
}

/// Refreshes `iot.<name>` with queries that give `rows` at most, in steps of `step` rows.
async fn refresh_by(store: &Arc<FaultyStore>, name: &str, rows: usize, step: u64) {
    refresh_in(Storage::from_store(store.clone(), "memory://test").refresh_in(step), name, rows).await;
}

async fn refresh_in(storage: Storage, name: &str, rows: usize) {
    let lake = Lake::with_storage(storage, "memory://test/wh");
    let (mut done, name) = (Refresh::default(), format!("iot.{name}").parse().unwrap());
    let of = RefreshOf {
        lake: &lake,
        name: &name,
        mode: RollupRefresh::Always,
        search: None,
        limits: Limits::default(),
        rows_at_once: rows,
        creation: Creation::TakenOver,
    };
    of.run(None, &mut done).await.unwrap();
    crate::flush().await;
}

/// Both rollups have what the readings give.
async fn check(store: &Arc<FaultyStore>) {
    let s = Session::new(reopen(store));
    answer(&s, "SET timelake.rollup_routing = false").await.unwrap();
    for (name, width) in [("r_minute", "1 minute"), ("r_hour", "1 hour")] {
        let now = format!(
            "SELECT time_bucket(INTERVAL '{width}', time) AS bucket, site, device, sum(value), count(*) FROM iot.r GROUP BY 1, 2, 3"
        );
        let stored = format!("SELECT bucket, site, device, total, n FROM iot.{name}");
        for (one, other) in [(&now, &stored), (&stored, &now)] {
            let rest = answer(&s, &format!("SELECT count(*) AS rest FROM ({one} EXCEPT ALL {other})")).await.unwrap();
            assert!(rest.contains("| 0    |"), "{name}: {rest}");
        }
    }
}

/// The files of `iot.<name>` have been read up to `times` times. Nothing is cached here.
async fn check_reads(store: &Arc<FaultyStore>, name: &str, times: u64) {
    let files = reopen(store).table(&format!("iot.{name}")).await.unwrap().files().await.unwrap();
    let size: u64 = files.iter().map(|file| file.data_file.file_size_in_bytes()).sum();
    let read = store.bytes_read(&format!("wh/iot/{name}/data/"));
    assert!((size / 2..size * times).contains(&read), "iot.{name}: {read} bytes read of {size}");
}

/// A day has 144,000 rows in one file, sorted by series. A query for a part of its time would read all of it, so 11 of
/// them about 10 times as much. By series, they only share the footer, and a page of 20,000 rows where they meet.
#[tokio::test(flavor = "multi_thread")]
async fn queries_for_parts_of_a_file_read_each_part_once() {
    let store = readings(2).await;
    // About 13,000 buckets fit into a query, so a day has 11 of them. Some begin with a device of the site before.
    let limited = Storage::from_store(store.clone(), "memory://test").refresh_within(8 << 20);
    refresh_in(limited, "r_minute", ROWS_AT_ONCE).await;
    check_reads(&store, "r", 5).await;
    refresh_by(&store, "r_hour", 600, 50_000_000).await;
    check_reads(&store, "r_minute", 5).await;
    check(&store).await;
}

/// Steps of a third of a day, which don't end in a file, and the ones of a day and a third neither.
#[tokio::test(flavor = "multi_thread")]
async fn steps_read_each_file_once() {
    for (rows, steps) in [(48_000, 3), (200_000, 3)] {
        let store = readings(3).await;
        let before = reopen(&store).table("iot.r_minute").await.unwrap().metadata().snapshots().count();
        refresh_by(&store, "r_minute", ROWS_AT_ONCE, rows).await;
        check_reads(&store, "r", 2).await;
        let after = reopen(&store).table("iot.r_minute").await.unwrap().metadata().snapshots().count();
        assert_eq!(after - before, steps, "{rows} rows a step");
        refresh_by(&store, "r_hour", ROWS_AT_ONCE, rows).await;
        check(&store).await;
    }
}

/// One bucket has more series than fit into the memory, so it is computed in parts.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_of_many_series_is_computed_in_parts() {
    let store = readings(1).await;
    refresh_by(&store, "r_minute", ROWS_AT_ONCE, 50_000_000).await;
    refresh_by(&store, "r_hour", 5, 50_000_000).await;
    check(&store).await;
}
