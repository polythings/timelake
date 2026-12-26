//! Days that start at another time than midnight UTC, from rollups (spec 48): which queries read a rollup, and that they
//! give what the raw rows give. `test_day_starts.py` of the Python package compares the days with a model.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::sync::Arc;

use arrow::array::{Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use common::{DAY, T0, batch, no_maintenance, opts, rows, session, temp_lake};
use timelake::{Lake, Session, TableOptions, property};

const MINUTE: i64 = DAY / (24 * 60);
/// Midnight UTC on 25 February 2026, some days before the clocks of America change on 8 March.
const FROM: i64 = T0 + 55 * DAY;

/// Readings of six devices every 10 minutes for 40 days, an hourly and a half-hourly rollup of the first 35 of them, and
/// a table of sites: in three zones, with a start that fits hours, one that fits half hours, one that fits neither,
/// without a zone, and without a start.
async fn lake_with_sites() -> (tempfile::TempDir, Lake) {
    let (dir, lake) = temp_lake();
    let table = lake.create_table("iot.r", &common::schema(), opts()).await.unwrap();
    let value = |device, i| f64::from(device) * 10_000.0 + (i * 7919 % 1000) as f64;
    let readings = |from: i64, days: i64| batch(FROM + from * DAY, days * 144, 10 * MINUTE, 6, value);
    let (table, _) = table.append(&[readings(0, 35)], no_maintenance()).await.unwrap();
    let s = session(lake.clone());
    for (name, width) in [("r_1h", "1 hour"), ("r_30m", "30 minutes")] {
        let sql = format!(
            "CREATE MATERIALIZED ROLLUP iot.{name} AS SELECT device, time_bucket(INTERVAL '{width}', time) AS bucket,
             count(*) AS n, count(value) AS counted, sum(value) AS total, min(value) AS low, max(value) AS high,
             first(time, value) AS opening, last(time, value) AS closing
             FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')"
        );
        rows(&s, &sql).await;
    }
    table.append(&[readings(35, 5)], no_maintenance()).await.unwrap();

    let schema = Schema::new(vec![
        Field::new("device", DataType::Int32, true),
        Field::new("site", DataType::Utf8, true),
        Field::new("zone", DataType::Utf8, true),
        Field::new("start", DataType::Int32, true),
    ]);
    let zones = [
        Some("America/Chicago"),
        Some("Asia/Kolkata"),
        Some("America/Denver"),
        Some("Europe/Berlin"),
        None,
        Some("UTC"),
    ];
    let starts = [Some(360), Some(480), Some(375), Some(0), Some(360), None];
    let sites = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int32Array::from_iter_values(0..6)),
            Arc::new(StringArray::from_iter_values((0..6).map(|i| format!("site-{i}")))),
            Arc::new(StringArray::from_iter(zones)),
            Arc::new(Int32Array::from_iter(starts)),
        ],
    )
    .unwrap();
    lake.create_table("iot.sites", &sites.schema(), TableOptions::default())
        .await
        .unwrap()
        .append(&[sites], no_maintenance())
        .await
        .unwrap();
    (dir, lake)
}

async fn answer(s: &Session, sql: &str) -> String {
    let batches: Vec<RecordBatch> = rows(s, &format!("SELECT * FROM ({sql}) ORDER BY 1, 2, 3")).await;
    arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string()
}

/// The rollups that the plan of `sql` reads.
async fn rollups_in(s: &Session, sql: &str) -> Vec<&'static str> {
    let plan = s.sql(sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
    ["r_1h", "r_30m"].into_iter().filter(|name| plan.contains(&format!("TableScan: iot.{name}"))).collect()
}

const TOTALS: &str = "count(*) AS n, avg(value), min(value), max(value), first(r.time, value), last(r.time, value)";

/// Every device's days on a clock.
fn day(clock: &str) -> String {
    format!("SELECT device, time_bucket(INTERVAL '1 day', r.time, {clock}) AS d, {TOTALS} FROM iot.r GROUP BY 1, 2")
}

/// The days of the readings joined with the sites.
fn joined(join: &str, clock: &str, by: &str) -> String {
    format!(
        "SELECT s.site, r.device, time_bucket(INTERVAL '1 day', r.time, {clock}) AS d, {TOTALS}
         FROM iot.r {join} JOIN iot.sites s ON s.device = r.device {by} GROUP BY 1, 2, 3"
    )
}

/// Asserts that the plan of each query reads these rollups, and that the answer is the one of the raw rows.
async fn read_the_rollups(lake: Lake, queries: Vec<(String, &[&str])>) {
    let (s, unrouted) = (session(lake.clone()), session(lake));
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    for (sql, rollups) in queries {
        let sql = sql.replace("FROM iot.r GROUP", "FROM iot.r r GROUP");
        assert_eq!(rollups_in(&s, &sql).await, rollups, "{sql}");
        assert_eq!(answer(&s, &sql).await, answer(&unrouted, &sql).await, "{sql}");
        assert!(rollups_in(&unrouted, &sql).await.is_empty(), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_widest_rollup_that_a_clock_does_not_cut_answers() {
    let (_dir, lake) = lake_with_sites().await;
    let both: &[&str] = &["r_1h", "r_30m"];
    let queries: Vec<(String, &[&str])> = vec![
        (day("'America/Chicago', 360"), &["r_1h"]),
        (day("'America/Chicago', INTERVAL '6 hours'"), &["r_1h"]),
        (day("'America/Chicago'"), &["r_1h"]),
        (day("'America/Chicago', 390"), &["r_30m"]),
        (day("'Asia/Kolkata', 480"), &["r_30m"]),
        (day("'America/Chicago', 375"), &[]),
        // An origin instead of a clock.
        (day("TIMESTAMP '2000-01-01 06:00:00'"), &["r_1h"]),
        (day("TIMESTAMP '2000-01-01 06:15:00'"), &[]),
        // Weeks, months, shifts, and the date.
        (
            format!(
                "SELECT device, time_bucket(INTERVAL '7 days', r.time, 'America/Chicago', 360) AS d, {TOTALS} FROM iot.r
                 GROUP BY 1, 2"
            ),
            &["r_1h"],
        ),
        (
            format!(
                "SELECT device, time_bucket(INTERVAL '1 month', r.time, 'America/Chicago', 360) AS d, {TOTALS}
                 FROM iot.r GROUP BY 1, 2"
            ),
            &["r_1h"],
        ),
        (
            format!(
                "SELECT device, time_bucket(INTERVAL '8 hours', r.time, 'America/Chicago', 360) AS d,
                 local_date(r.time, 'America/Chicago', 360) AS date, {TOTALS} FROM iot.r GROUP BY 1, 2, 3"
            ),
            &["r_1h"],
        ),
        // A range that starts and ends within buckets, and a device that isn't in the result.
        (
            format!(
                "SELECT local_date(r.time, 'America/Chicago', 360) AS d, {TOTALS} FROM iot.r r WHERE device = 3
                 AND time >= TIMESTAMP '2026-03-02 13:20:00' AND time < TIMESTAMP '2026-03-20 08:50:00' GROUP BY 1"
            ),
            &["r_1h"],
        ),
        // Over several devices: not for first and last values.
        (
            "SELECT time_bucket(INTERVAL '1 day', time, 'America/Chicago', 360) AS d, sum(value), count(*) FROM iot.r
             GROUP BY 1"
                .into(),
            &["r_1h"],
        ),
        (
            "SELECT time_bucket(INTERVAL '1 day', time, 'America/Chicago', 360) AS d, count(*), last(time, value)
             FROM iot.r WHERE device IN (1, 2) GROUP BY 1"
                .into(),
            &[],
        ),
        // Each site with its own clock, and one clock for all.
        (joined("r", "s.zone, s.start", ""), both),
        (joined("r", "s.zone", ""), both),
        (joined("r", "'America/Chicago', s.start", ""), both),
        (joined("r", "'America/Chicago', 360", ""), &["r_1h"]),
        (joined("r", "'America/Chicago', 360", "").replace(", 'America/Chicago', 360", ""), &["r_1h"]),
        (joined("r", "s.zone, s.start", "WHERE r.device < 3 AND s.site <> 'site-1'"), both),
        (
            "SELECT s.zone, local_date(r.time, s.zone, s.start) AS d, sum(value), count(*) FROM iot.r r
             JOIN iot.sites s ON s.device = r.device GROUP BY 1, 2"
                .into(),
            both,
        ),
        // Sites without readings have to be in the result, so nothing is known before the join.
        (joined("r RIGHT", "s.zone, s.start", ""), &[]),
        // The time is needed for more than its bucket.
        (
            joined(
                "r",
                "s.zone, s.start",
                "AND r.time >= CASE WHEN s.start > 370 THEN TIMESTAMP '2026-03-01' ELSE TIMESTAMP '2026-03-02' END",
            ),
            &[],
        ),
    ];
    read_the_rollups(lake, queries).await;
}

/// Filters by the day, which the rows of a rollup have, too.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_by_the_day_reads_the_rollup() {
    let (_dir, lake) = lake_with_sites().await;
    let both: &[&str] = &["r_1h", "r_30m"];
    let queries: Vec<(String, &[&str])> = vec![
        (
            format!("SELECT * FROM ({}) WHERE d >= TIMESTAMP '2026-03-07 12:00:00'", day("'America/Chicago', 360")),
            &["r_1h"],
        ),
        (
            format!(
                "SELECT device, local_date(r.time, 'America/Chicago', 390) AS d, 1 AS one, {TOTALS} FROM iot.r r
                 WHERE local_date(r.time, 'America/Chicago', 390) BETWEEN '2026-03-07' AND '2026-03-08'
                 AND time < TIMESTAMP '2026-03-09 08:50:00' AND device <> 2 GROUP BY 1, 2"
            ),
            &["r_30m"],
        ),
        // The same filter in a subquery, which keeps it.
        (
            "SELECT device, local_date(time, 'America/Chicago', 360) AS d, 1 AS one, count(*) AS n FROM iot.r
                 WHERE local_date(time, 'America/Chicago', 360) = '2026-04-03' AND device IN
                 (SELECT device FROM iot.r WHERE local_date(time, 'America/Chicago', 360) = '2026-04-03' AND value < 20500)
                 GROUP BY 1, 2"
                .into(),
            &["r_1h"],
        ),
        // Another day than that of the groups.
        (
            format!(
                "SELECT device, local_date(r.time, 'America/Chicago', 360) AS d, 1 AS one, {TOTALS} FROM iot.r r
                 WHERE local_date(r.time, 'America/Chicago', 390) = '2026-03-07' GROUP BY 1, 2"
            ),
            &[],
        ),
        (
            format!(
                "SELECT * FROM ({}) WHERE d BETWEEN TIMESTAMP '2026-03-07' AND TIMESTAMP '2026-03-10'",
                joined("r", "s.zone, s.start", "")
            ),
            both,
        ),
        (
            format!(
                "SELECT s.site, local_date(r.time, s.zone, s.start) AS d, 1 AS one, {TOTALS} FROM iot.r r
                 JOIN iot.sites s ON s.device = r.device GROUP BY 1, 2, s.device
                 HAVING local_date(r.time, s.zone, s.start) IN ('2026-03-07', '2026-03-08')"
            ),
            both,
        ),
    ];
    read_the_rollups(lake, queries).await;
}

/// If a rollup fits every site, no reading is read, also if there are more sites than readings. The
/// optimizer would then take the readings for the smaller side of the join, and read them first.
#[tokio::test(flavor = "multi_thread")]
async fn readings_are_not_read_if_a_rollup_fits_every_site() {
    let (_dir, lake) = lake_with_sites().await;
    let s = session(lake);
    for (start, reads_readings) in [("360", false), ("CASE WHEN n = 3 THEN 375 ELSE 360 END", true)] {
        let sites = format!(
            "(SELECT n, CASE n % 2 WHEN 0 THEN 'America/Chicago' ELSE 'Europe/Berlin' END AS zone, {start} AS start
              FROM generate_series(0, 200000) AS g(n)) s"
        );
        for join in [
            format!("iot.r r JOIN {sites} ON s.n = r.device"),
            format!("{sites} JOIN iot.r r ON s.n = r.device"),
            format!("iot.r r JOIN iot.sites o ON o.device = r.device JOIN {sites} ON s.n = r.device"),
        ] {
            // Days that the rollups have, from one of their hours to another.
            let sql = format!(
                "SELECT r.device, time_bucket(INTERVAL '1 day', r.time, s.zone, s.start) AS d, 1 AS one, {TOTALS}
                 FROM {join} WHERE r.time >= TIMESTAMP '2026-03-05' AND r.time < TIMESTAMP '2026-03-09' GROUP BY 1, 2"
            );
            assert_eq!(rollups_in(&s, &sql).await, ["r_1h", "r_30m"], "{sql}");
            let plan = rows(&s, &format!("EXPLAIN ANALYZE {sql}")).await;
            let plan = arrow::util::pretty::pretty_format_batches(&plan).unwrap().to_string();
            let of_readings =
                plan.lines().filter(|line| line.contains("DataSourceExec") && line.contains("/iot/r/data/"));
            let read: Vec<&str> = of_readings
                .map(|line| line.split("output_rows=").nth(1).and_then(|rest| rest.split(',').next()).unwrap())
                .collect();
            assert!(!read.is_empty(), "{plan}");
            assert_eq!(read.iter().any(|rows| *rows != "0"), reads_readings, "{read:?} {plan}");
        }
    }
}

/// A site without a zone or start has a null day. One with a zone that doesn't exist is an error that names it.
#[tokio::test(flavor = "multi_thread")]
async fn sites_without_a_clock_and_with_an_unknown_zone() {
    let (_dir, lake) = lake_with_sites().await;
    let s = session(lake);
    let days = |zone: &str| {
        format!(
            "SELECT s.site, count(DISTINCT d) AS days, sum(n) AS n FROM
             (SELECT device, time_bucket(INTERVAL '1 day', r.time, {zone}, s.start) AS d, count(*) AS n
              FROM iot.r r JOIN iot.sites s USING (device) GROUP BY 1, 2) JOIN iot.sites s USING (device) GROUP BY 1"
        )
    };
    let got = rows(&s, &format!("{} ORDER BY 1", days("s.zone"))).await;
    let got = arrow::util::pretty::pretty_format_batches(&got).unwrap().to_string();
    for row in ["| site-0 | 41   | 5760 |", "| site-4 | 0    | 5760 |", "| site-5 | 0    | 5760 |"] {
        assert!(got.contains(row), "{got}");
    }
    let unknown = days("CASE WHEN s.device = 3 THEN 'Europe/Berlim' ELSE s.zone END");
    let error = s.sql(&unknown).await.unwrap().collect().await.unwrap_err().to_string();
    assert!(error.contains("unknown time zone 'Europe/Berlim'"), "{error}");
}

/// The cap on time buckets counts the query's days, not the rollup's hours.
#[tokio::test(flavor = "multi_thread")]
async fn the_cap_on_time_buckets_counts_days() {
    let (_dir, lake) = lake_with_sites().await;
    let s = session(lake.clone());
    let sql = "SELECT device, time_bucket(INTERVAL '1 day', time, 'America/Chicago', 360), max(value) FROM iot.r GROUP BY 1, 2";
    for (max, allowed) in [(41, true), (40, false)] {
        s.sql(&format!("SET timelake.max_time_buckets = {max}")).await.unwrap();
        let result = match s.sql(sql).await {
            Ok(rows) => rows.collect().await.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(result.is_ok(), allowed, "{max}: {result:?}");
        if let Err(e) = result {
            assert!(e.contains("into time buckets of 1 days, more than timelake.max_time_buckets, 40"), "{e}");
        }
    }
    // Nor does a query without buckets have any.
    s.sql("SET timelake.max_time_buckets = 1").await.unwrap();
    let totals = "SELECT device, max(value) FROM iot.r GROUP BY 1";
    assert_eq!(rollups_in(&s, totals).await, ["r_1h"]);
    rows(&s, totals).await;
    let table = lake.table("iot.r").await.unwrap();
    table.set_properties(&[(property::ROLLUP_ROUTING, Some("false"))]).await.unwrap();
    s.sql("SET timelake.max_time_buckets = 0").await.unwrap();
    assert_eq!(rollups_in(&session(lake), sql).await, [] as [&str; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_clocks_are_explained() {
    let (_dir, lake) = temp_lake();
    let s = session(lake);
    let at = "TIMESTAMP '2026-03-08 12:00:00'";
    let cases = [
        (
            format!("time_bucket(INTERVAL '1 day', {at}, 'America/Chicgo')"),
            "'America/Chicgo' is neither a time zone of the IANA database, such as 'America/Chicago', nor a time",
        ),
        (format!("time_bucket(INTERVAL '1 day', {at}, '2026-13-45')"), "'2026-13-45' is neither a time zone"),
        (format!("time_bucket(INTERVAL '1 day', {at}, '')"), "'' is neither a time zone"),
        (format!("time_bucket(INTERVAL '1 day', {at}, 'America/Chicgo', 360)"), "unknown time zone 'America/Chicgo'"),
        (format!("time_bucket(INTERVAL '1 day', {at}, 'UTC', 1440)"), "0 to 1439 minutes"),
        (format!("time_bucket(INTERVAL '1 day', {at}, 'UTC', INTERVAL '24 hours')"), "0 to 1439 minutes"),
        (format!("time_bucket(INTERVAL '1 day', {at}, 'UTC', INTERVAL '90 seconds')"), "a whole minute"),
        (format!("time_bucket(INTERVAL '7 hours', {at}, 'UTC')"), "divides 24 hours"),
        (format!("time_bucket(INTERVAL '1 month 1 day', {at}, 'UTC')"), "a number of months"),
        (format!("local_date({at}, 7)"), "for the zone"),
        (format!("local_date({at}, 'UTC', 7.5)"), "a number of minutes after midnight or an interval"),
    ];
    for (call, message) in cases {
        let result = match s.sql(&format!("SELECT {call}")).await {
            Ok(rows) => rows.collect().await.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        let error = result.unwrap_err();
        assert!(error.contains(message), "{call}: {error}");
    }
    // An origin as text still works, as does the name of a zone in small letters.
    let both = rows(
        &s,
        &format!(
            "SELECT time_bucket(INTERVAL '7 days', {at}, '2000-01-03') = TIMESTAMP '2026-03-02' AS origin,
                    time_bucket(INTERVAL '7 days', {at}, 'utc') = TIMESTAMP '2026-03-02' AS zone,
                    time_bucket(INTERVAL '7 days', {at}) = TIMESTAMP '2026-03-05' AS neither"
        ),
    )
    .await;
    let both = arrow::util::pretty::pretty_format_batches(&both).unwrap().to_string();
    assert!(both.contains("| true   | true | true    |"), "{both}");
}
