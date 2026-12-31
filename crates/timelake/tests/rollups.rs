//! Materialized rollups end to end (spec 27): created from SQL, refreshed, and routed to,
//! always giving the answer the raw table gives.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, Field, Float64Type, Int32Type, Schema};
use common::{DAY, T0, batch, no_maintenance, opts, rows, scalar_i64, session, temp_lake};
use timelake::{AppendOptions, Lake, Session, TableOptions, property};

const HOUR: i64 = DAY / 24;
const MINUTE: i64 = HOUR / 60;

const CREATE: &str = "CREATE MATERIALIZED ROLLUP iot.r_1h AS
    SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket,
           avg(value) AS avg_value, min(value), max(value), sum(value), count(*) AS n, count(value),
           first_value(value ORDER BY time) AS first, last_value(value ORDER BY time) AS last,
           m4(time, value) AS points, time_weighted_mean(time, value) AS twa,
           time_weighted_mean(time, value, 'linear') AS twa_linear, gap_count(time, INTERVAL '90 seconds') AS gaps
    FROM iot.r GROUP BY device, bucket
    WITH (refresh_interval = 'off')";

/// Queries the rollup can answer (all or part of), and one it can't.
const QUERIES: &[(&str, bool)] = &[
    ("SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, avg(value), count(*) FROM iot.r GROUP BY 1, 2", true),
    ("SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, m4(time, value) FROM iot.r GROUP BY 1, 2", true),
    (
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, time_weighted_mean(time, value),
                time_weighted_mean(time, value, 'linear') FROM iot.r GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT time_bucket(INTERVAL '1 day', time) AS d, device, time_weighted_mean(time, value, 'linear')
         FROM iot.r WHERE time >= TIMESTAMP '2026-01-01 05:30:00' GROUP BY 1, 2",
        true,
    ),
    // The other signal aggregates, from the time-weighted means' states.
    (
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, integral(time, value),
                integral(time, value, 'linear'), counter_diff(time, value), counter_rate(time, value)
         FROM iot.r GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, counter_diff(time, value),
                integral(time, value, 'linear')
         FROM iot.r WHERE time >= TIMESTAMP '2026-01-01 05:30:00' GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT time_bucket(INTERVAL '1 hour', time) AS h, device, max(value) AS m, sum(value) FROM iot.r
         WHERE time >= TIMESTAMP '2026-01-01 05:30:00' AND time < TIMESTAMP '2026-01-02 03:00:00' GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, date_bin(INTERVAL '60 minutes', time) AS h, min(value), count(value),
                first_value(value ORDER BY time), last_value(value ORDER BY time)
         FROM iot.r WHERE device IN (1, 2) AND time > TIMESTAMP '2026-01-01 10:00:00' GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, avg(value) FROM iot.r
         WHERE time > now() - INTERVAL '400 days' GROUP BY 1, 2",
        true,
    ),
    // The selection aggregates are ordered first_value and last_value; value_at's filter keeps it on the raw rows.
    (
        "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, first(time, value), last(time, value) FROM iot.r
         GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, value_at(time, value, TIMESTAMP '2026-01-01 10:30:00'), asof(time, value, '2026-01-02 00:00:00')
         FROM iot.r GROUP BY device",
        false,
    ),
    // Keys from another table (`IN (SELECT …)`, planned as a semi-join): the rollup's rows are kept the same way.
    (
        "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, avg(value), count(*) FROM iot.r
         WHERE device IN (SELECT d FROM (VALUES (1), (3)) AS v(d)) GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, time_weighted_mean(time, value), max(value) FROM iot.r
         WHERE time >= TIMESTAMP '2026-01-01 05:30:00' AND device IN (SELECT d FROM (VALUES (2)) AS v(d))
         GROUP BY device",
        true,
    ),
    // Keys from a table: a projection without the time column on the semi-join's right side.
    (
        "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, avg(value), count(*) FROM iot.r
         WHERE device IN (SELECT device FROM iot.devices WHERE kind = 'pump') GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, max(value), count(*) FROM iot.r
         WHERE time >= TIMESTAMP '2026-01-01 05:30:00' AND device IN (SELECT device FROM iot.devices WHERE kind = 'pump')
         GROUP BY device",
        true,
    ),
    (
        "SELECT t.device, time_bucket(INTERVAL '1 hour', t.time) AS h, max(t.value) FROM iot.r t
         GROUP BY 1, 2 HAVING max(t.value) > 15000",
        true,
    ),
    // The gap aggregates, from the stored gap state of the same threshold; not from another threshold's.
    (
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, gap_count(time, INTERVAL '90 seconds'),
                gap_seconds(time, INTERVAL '90 seconds') FROM iot.r GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, gap_seconds(time, INTERVAL '90 seconds')
         FROM iot.r WHERE time >= TIMESTAMP '2026-01-01 05:30:00' GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, gap_count(time, INTERVAL '30 seconds')
         FROM iot.r GROUP BY 1, 2",
        false,
    ),
    // A time range without a bucket: the rollup's hours inside it, the raw rows at its edges, merged.
    (
        "SELECT device, avg(value), min(value), max(value), count(*), sum(value), count(value), m4(time, value),
                time_weighted_mean(time, value), integral(time, value, 'linear'), counter_diff(time, value)
         FROM iot.r WHERE time >= TIMESTAMP '2026-01-01 05:30:00' AND time < TIMESTAMP '2026-01-02 20:10:00'
         GROUP BY device",
        true,
    ),
    ("SELECT device, max(value), count(*) FROM iot.r GROUP BY device", true),
    ("SELECT count(*), max(value) FROM iot.r WHERE time > TIMESTAMP '2026-01-01 10:00:00'", true),
    ("SELECT device, first_value(value ORDER BY time) FROM iot.r GROUP BY device", false),
    // Wider buckets and fewer keys: the rollup's hours merged.
    (
        "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, avg(value), min(value), max(value), count(*),
                sum(value), count(value), first_value(value ORDER BY time), last_value(value ORDER BY time),
                m4(time, value)
         FROM iot.r GROUP BY 1, 2",
        true,
    ),
    (
        "SELECT time_bucket(INTERVAL '6 hours', time) AS b, count(*) AS n, avg(value), max(value) FROM iot.r
         GROUP BY 1",
        true,
    ),
    (
        "SELECT device, time_bucket(INTERVAL '3 hours', time) AS b, avg(value) FROM iot.r
         WHERE time >= TIMESTAMP '2026-01-01 04:30:00' AND time < TIMESTAMP '2026-01-02 20:00:00' GROUP BY 1, 2",
        true,
    ),
    ("SELECT device, time_bucket(INTERVAL '90 minutes', time) AS h, avg(value) FROM iot.r GROUP BY 1, 2", false),
    ("SELECT device, time_bucket(INTERVAL '30 minutes', time) AS h, avg(value) FROM iot.r GROUP BY 1, 2", false),
    (
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, avg(value) FROM iot.r WHERE value > 5 GROUP BY 1, 2",
        false,
    ),
];

/// A query's rows, sorted, as text.
async fn answer(s: &Session, sql: &str) -> String {
    let batches: Vec<RecordBatch> = rows(s, &format!("SELECT * FROM ({sql}) ORDER BY 1, 2")).await;
    arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string()
}

async fn reads_rollup(s: &Session, sql: &str) -> bool {
    let plan = s.sql(sql).await.unwrap().into_optimized_plan().unwrap();
    plan.display_indent().to_string().contains("r_1h")
}

/// Every query gives the same rows with routing on and off, and is routed when it should be.
async fn check_answers(lake: &Lake) {
    let routed = session(lake.clone());
    let unrouted = session(lake.clone());
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    for &(sql, routable) in QUERIES {
        assert_eq!(reads_rollup(&routed, sql).await, routable, "{sql}");
        assert!(!reads_rollup(&unrouted, sql).await, "{sql}");
        assert_eq!(answer(&routed, sql).await, answer(&unrouted, sql).await, "{sql}");
    }
}

async fn lake_with_rollup() -> (tempfile::TempDir, Lake) {
    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &common::schema(), opts()).await.unwrap();
    // Two days, a reading a minute from 4 devices; whole numbers, so sums are exact.
    let b = batch(T0, 2 * 24 * 60, MINUTE, 4, |d, i| f64::from(d) * 10_000.0 + i as f64);
    t.append(&[b], AppendOptions::default()).await.unwrap();
    let s = session(lake.clone());
    let kinds = RecordBatch::try_from_iter([
        ("device", Arc::new(Int32Array::from(vec![0, 1, 3])) as ArrayRef),
        ("kind", Arc::new(StringArray::from(vec!["fan", "pump", "pump"]))),
    ])
    .unwrap();
    let devices = lake.create_table("iot.devices", &kinds.schema(), TableOptions::default()).await.unwrap();
    devices.append(&[kinds], AppendOptions::default()).await.unwrap();
    let created = rows(&s, CREATE).await;
    let text = arrow::util::pretty::pretty_format_batches(&created).unwrap().to_string();
    assert!(text.contains("iot.r_1h") && text.contains("192"), "4 devices × 48 hours\n{text}");
    (dir, lake)
}

#[tokio::test(flavor = "multi_thread")]
async fn rollups_answer_like_the_raw_table() {
    let (_dir, lake) = lake_with_rollup().await;
    let raw = lake.table("iot.r").await.unwrap();
    assert_eq!(raw.contract().rollups, ["iot.r_1h"]);
    let s = session(lake.clone());
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r_1h").await, 192);
    // Columns in the order the query named them.
    let rollup = lake.table("iot.r_1h").await.unwrap();
    let schema = rollup.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        [
            "device",
            "bucket",
            "avg_value",
            "min_value",
            "max_value",
            "sum_value",
            "n",
            "count_value",
            "first",
            "last",
            "points",
            "twa",
            "twa_linear",
            "gaps"
        ]
    );
    check_answers(&lake).await;
}

/// Devices that read at other minutes of the hour, grouped without the device: the rollup's rows don't tell which device
/// read first or last.
#[tokio::test(flavor = "multi_thread")]
async fn first_and_last_values_need_every_key_of_the_rollup() {
    let (_dir, lake) = temp_lake();
    let mut table = lake.create_table("iot.r", &common::schema(), opts()).await.unwrap();
    // Device 0 is the last of each hour and device 3 the first, against the order of their rows in the rollup.
    for (device, minute) in (0..).zip([50, 20, 35, 5]) {
        let value = move |_, hour| f64::from(device) * 100.0 + hour as f64;
        let readings = batch(T0 + minute * MINUTE, 48, HOUR, 4, value);
        let own = readings.column_by_name("device").unwrap().as_primitive::<Int32Type>();
        let own = BooleanArray::from_unary(own, |d| d == device);
        let readings = filter_record_batch(&readings, &own).unwrap();
        table = table.append(&[readings], no_maintenance()).await.unwrap().0;
    }
    let (s, unrouted) = (session(lake.clone()), session(lake.clone()));
    rows(&s, CREATE).await;
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();

    let ordered = [
        "first_value(value ORDER BY time)",
        "last_value(value ORDER BY time)",
        "first(time, value)",
        "last(time, value)",
    ];
    for (aggregates, routable) in ordered.map(|a| (a, false)).into_iter().chain([("max(value)", true)]) {
        for width in ["1 hour", "1 day"] {
            let buckets = format!("time_bucket(INTERVAL '{width}', time)");
            let sql = format!("SELECT {buckets} AS b, count(*) AS n, {aggregates} FROM iot.r GROUP BY 1");
            assert_eq!(reads_rollup(&s, &sql).await, routable, "{sql}");
            assert_eq!(answer(&s, &sql).await, answer(&unrouted, &sql).await, "{sql}");
            let by_device = format!("SELECT device, {buckets} AS b, {aggregates} FROM iot.r GROUP BY 1, 2");
            assert_eq!(answer(&s, &by_device).await, answer(&unrouted, &by_device).await, "{by_device}");
        }
    }

    // A rollup without the device takes nothing from the one with it.
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_all AS SELECT time_bucket(INTERVAL '1 day', time) AS bucket,
         first_value(value ORDER BY time) AS first, last_value(value ORDER BY time) AS last FROM iot.r GROUP BY bucket",
    )
    .await;
    let days = rows(&s, "SELECT first, last FROM iot.r_all ORDER BY bucket").await;
    let days = arrow::util::pretty::pretty_format_batches(&days).unwrap().to_string();
    assert!(days.contains("| 300.0 | 23.0 |") && days.contains("| 324.0 | 47.0 |"), "{days}");
}

/// A chart of one series filters by it and doesn't group by it. The rollup answers if the filters leave one series.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_a_filter_fixes_counts_as_grouped_by() {
    let (_dir, lake) = temp_lake();
    // Two sensors for each device, the second of which reads 20 minutes later and another value.
    let mut fields = common::schema().fields().to_vec();
    fields.push(Arc::new(Field::new("sensor", DataType::Utf8, true)));
    let schema = Arc::new(Schema::new(fields));
    let options = TableOptions { series_key: vec!["device".into(), "sensor".into()], ..opts() };
    let mut table = lake.create_table("iot.r", &schema, options).await.unwrap();
    for (sensor, minute) in [("a", 35), ("b", 55)] {
        let value = move |device, hour| f64::from(device) * 1000.0 + f64::from(minute) + hour as f64;
        let readings = batch(T0 + i64::from(minute) * MINUTE, 48, HOUR, 5, value);
        let sensors: ArrayRef = Arc::new(StringArray::from(vec![sensor; readings.num_rows()]));
        let columns = readings.columns().iter().cloned().chain([sensors]).collect();
        let readings = RecordBatch::try_new(schema.clone(), columns).unwrap();
        table = table.append(&[readings], no_maintenance()).await.unwrap().0;
    }
    let (s, unrouted) = (session(lake.clone()), session(lake));
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, sensor, time_bucket(INTERVAL '1 hour', time) AS bucket,
         max(value) AS high, count(*) AS n, first_value(value ORDER BY time) AS first,
         last_value(value ORDER BY time) AS last FROM iot.r GROUP BY device, sensor, bucket
         WITH (refresh_interval = 'off')",
    )
    .await;

    // The filter, whether it leaves one series, and whether it is one on columns that it fixes.
    let filters = [
        ("device = 3 AND sensor = 'a'", true, true),
        ("sensor IN ('b') AND 3 = device", true, true),
        ("device = 3", false, true),
        ("(device = 3 OR device = 4) AND sensor = 'a'", false, false),
        ("device IN (SELECT 3) AND sensor = 'a'", false, false),
        ("device = 3 AND sensor <> 'b'", false, false),
    ];
    for (filter, one_series, fixed) in filters {
        for width in ["1 hour", "1 day"] {
            for (aggregates, routable) in
                [("last_value(value ORDER BY time), first(time, value)", one_series), ("max(value), count(*)", fixed)]
            {
                let sql = format!(
                    "SELECT time_bucket(INTERVAL '{width}', time) AS b, 1 AS one, {aggregates} FROM iot.r
                     WHERE {filter} GROUP BY 1"
                );
                assert_eq!(reads_rollup(&s, &sql).await, routable, "{sql}");
                assert_eq!(answer(&s, &sql).await, answer(&unrouted, &sql).await, "{sql}");
            }
        }
        // Without buckets.
        let sql = format!("SELECT max(value), count(*) FROM iot.r WHERE {filter}");
        assert_eq!(reads_rollup(&s, &sql).await, fixed, "{sql}");
        assert_eq!(answer(&s, &sql).await, answer(&unrouted, &sql).await, "{sql}");
    }
}

/// A rollup with averages and counts but no sums answers wider buckets by weighting each
/// bucket's average by its count.
#[tokio::test(flavor = "multi_thread")]
async fn averages_merge_from_average_and_count() {
    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &common::schema(), opts()).await.unwrap();
    let b = batch(T0, 2 * 24 * 60, MINUTE, 4, |d, i| f64::from(d) * 10_000.0 + i as f64);
    t.append(&[b], AppendOptions::default()).await.unwrap();
    let s = session(lake.clone());
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket,
         avg(value) AS mean, count(value) AS n FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')",
    )
    .await;
    let sql = "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, avg(value) FROM iot.r GROUP BY 1, 2";
    let unrouted = session(lake.clone());
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    assert!(reads_rollup(&s, sql).await);
    assert_eq!(answer(&s, sql).await, answer(&unrouted, sql).await);
}

/// With a float series key, the last-value index and rollups find the series whose key is NaN, of either sign.
#[tokio::test(flavor = "multi_thread")]
async fn a_nan_series_key_is_found_in_the_index_and_in_rollups() {
    let (_dir, lake) = temp_lake();
    let options = TableOptions { series_key: vec!["value".into()], ..opts() };
    let mut table = lake.create_table("iot.r", &common::schema(), options).await.unwrap();
    for (day, keys) in (0..).zip([[1.0, f64::NAN], [5.0, -f64::NAN], [2.0, 3.0]]) {
        let rows = batch(T0 + day * DAY, 24, HOUR, 2, |device, _| keys[usize::try_from(device).unwrap()]);
        table = table.append(&[rows], AppendOptions::default()).await.unwrap().0;
    }
    assert!(table.last_value_index().is_some());
    let s = session(lake);
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT value, time_bucket(INTERVAL '1 hour', time) AS bucket,
         count(*) AS n FROM iot.r GROUP BY value, bucket WITH (refresh_interval = 'off')",
    )
    .await;
    let nan = "'NaN'::double";
    let filters = [
        (format!("value = {nan}"), 1),
        (format!("value IN (2, {nan})"), 2),
        ("value > 3".into(), 2),
        ("value < 2".into(), 2),
        ("value >= 1".into(), 5),
        ("isnan(value)".into(), 2),
    ];
    for (filter, series) in filters {
        let latest = format!(
            "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY value ORDER BY time DESC) AS n FROM iot.r)
             WHERE n = 1 AND {filter}"
        );
        let daily = format!(
            "SELECT value, time_bucket(INTERVAL '1 day', time) AS day, count(*) AS n FROM iot.r WHERE {filter}
             GROUP BY 1, 2"
        );
        assert!(reads_rollup(&s, &daily).await, "{daily}");
        for sql in [latest, daily] {
            let found: usize = rows(&s, &sql).await.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(found, series, "{sql}");
        }
    }
}

/// A daily rollup next to an hourly one is computed from the hourly rollup where that is up to
/// date, and holds what computing it from the raw rows gives: at creation and after a refresh.
#[tokio::test(flavor = "multi_thread")]
async fn a_wider_rollup_is_computed_from_a_narrower_one() {
    let (_dir, lake) = lake_with_rollup().await;
    let s = session(lake.clone());
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_1d AS SELECT device, time_bucket(INTERVAL '1 day', time) AS bucket,
         avg(value) AS avg_value, max(value), count(*) AS n FROM iot.r GROUP BY device, bucket
         WITH (refresh_interval = 'off')",
    )
    .await;
    let expected = "SELECT device, time_bucket(INTERVAL '1 day', time) AS bucket, avg(value) AS avg_value,
                           max(value) AS max_value, count(*) AS n
                    FROM iot.r GROUP BY 1, 2";
    let stored = "SELECT device, bucket, avg_value, max_value, n FROM iot.r_1d";
    let unrouted = session(lake.clone());
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    assert_eq!(answer(&unrouted, stored).await, answer(&unrouted, expected).await);

    // A third day, then a refresh of both: the hourly rollup first, the daily from it.
    let t = lake.table("iot.r").await.unwrap();
    let b = batch(T0 + 2 * DAY, 24 * 60, MINUTE, 4, |d, i| f64::from(d) * 10_000.0 + i as f64);
    t.append(&[b], no_maintenance()).await.unwrap();
    rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1d").await;
    assert_eq!(scalar_i64(&unrouted, "SELECT count(*) FROM iot.r_1d").await, 12);
    assert_eq!(answer(&unrouted, stored).await, answer(&unrouted, expected).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_since_the_refresh_come_from_the_raw_table() {
    let (_dir, lake) = lake_with_rollup().await;
    let t = lake.table("iot.r").await.unwrap();
    // A newer write of an old reading (dedup keeps it), and a new hour, without refreshing.
    let late = batch(T0 + 3 * HOUR, 1, MINUTE, 2, |_, _| -1.0);
    let new = batch(T0 + 2 * DAY, 30, MINUTE, 4, |d, i| f64::from(d) + i as f64);
    let (t, _) = t.append(&[late], no_maintenance()).await.unwrap();
    let (t, _) = t.append(&[new], no_maintenance()).await.unwrap();
    check_answers(&lake).await;

    let s = session(lake.clone());
    let refreshed = rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    let text = arrow::util::pretty::pretty_format_batches(&refreshed).unwrap().to_string();
    // A changed hour is recomputed for every device: the late hour and the new one, 4 devices each.
    assert!(text.contains("| 8 "), "{text}");
    let bucket = "SELECT min_value FROM iot.r_1h WHERE device = 0 AND bucket = TIMESTAMP '2026-01-01 03:00:00'";
    assert_eq!(scalar_i64(&s, bucket).await, -1);
    check_answers(&lake).await;
    assert_eq!(rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await[0].num_rows(), 1);

    // Inline maintenance refreshes a rollup whose last refresh is older than its interval.
    let rollup = lake.table("iot.r_1h").await.unwrap();
    rollup.set_properties(&[("rollup-refresh-interval", Some("0s"))]).await.unwrap();
    let (_, result) = t
        .refresh()
        .await
        .unwrap()
        .append(&[batch(T0 + 2 * DAY + HOUR, 1, MINUTE, 1, |_, _| 7.0)], AppendOptions::default())
        .await
        .unwrap();
    let report = result.maintenance.unwrap().unwrap();
    assert_eq!((report.rollups_refreshed, report.rollup_rows), (1, 1));
    check_answers(&lake).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_definitions_and_drop() {
    let (_dir, lake) = lake_with_rollup().await;
    let s = session(lake.clone());
    let create = |select: &str| format!("CREATE MATERIALIZED ROLLUP iot.bad AS {select}");
    for (select, msg) in [
        (
            "SELECT device, time_bucket(INTERVAL '1 hour', time) b, avg(value) FROM iot.r WHERE device = 1 GROUP BY 1, 2",
            "WHERE",
        ),
        ("SELECT site, time_bucket(INTERVAL '1 hour', time) b, avg(value) FROM iot.r GROUP BY 1, 2", "series-key"),
        ("SELECT device, time_bucket(INTERVAL '1 month', time) b, avg(value) FROM iot.r GROUP BY 1, 2", "time_bucket"),
        ("SELECT device, time_bucket(INTERVAL '1 hour', time) b, median(value) FROM iot.r GROUP BY 1, 2", "median"),
        ("SELECT device, avg(value) FROM iot.r GROUP BY 1", "time_bucket"),
        ("SELECT time_bucket(INTERVAL '1 hour', time) b, avg(value) FROM iot.r GROUP BY device, b", "grouping column"),
    ] {
        let err = s.sql(&create(select)).await.unwrap_err().to_string();
        assert!(err.contains(msg), "{select}: {err}");
    }
    assert!(lake.table("iot.bad").await.is_err(), "nothing is left behind");
    assert!(s.sql(CREATE).await.is_err(), "exists");
    rows(&s, &CREATE.replace("ROLLUP iot", "ROLLUP IF NOT EXISTS iot")).await;
    assert!(s.sql("DROP MATERIALIZED ROLLUP iot.r").await.unwrap_err().to_string().contains("not a rollup"));

    rows(&s, "DROP MATERIALIZED ROLLUP iot.r_1h").await;
    assert!(lake.table("iot.r_1h").await.is_err());
    let raw = lake.table("iot.r").await.unwrap();
    assert_eq!(raw.contract().rollups, Vec::<String>::new());
    assert!(!raw.metadata().properties().contains_key(property::ROLLUPS));
    assert!(s.sql("DROP MATERIALIZED ROLLUP iot.r_1h").await.is_err());
    rows(&s, "DROP MATERIALIZED ROLLUP IF EXISTS iot.r_1h").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_of_the_raw_table_rebuilds_the_rollup() {
    let (_dir, lake) = lake_with_rollup().await;
    let t = lake.table("iot.r").await.unwrap();
    let before = t.metadata().current_snapshot_id().unwrap();
    let s = session(lake.clone());
    t.append(&[batch(T0 + 2 * DAY, 60, MINUTE, 4, |_, _| 1.0)], AppendOptions::default()).await.unwrap();
    rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r_1h").await, 196);

    // The rollup now holds an hour the raw table no longer has: it isn't used until rebuilt.
    lake.table("iot.r").await.unwrap().rollback(before).await.unwrap();
    let sql = QUERIES[0].0;
    let unrouted = session(lake.clone());
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    assert!(!reads_rollup(&s, sql).await);
    assert_eq!(answer(&s, sql).await, answer(&unrouted, sql).await);

    rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r_1h").await, 192);
    check_answers(&lake).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rollups_keep_what_the_raw_table_drops() {
    let (_dir, lake) = lake_with_rollup().await;
    // The data is from January: a 30-day retention drops all of it from the raw table.
    let t = lake.table("iot.r").await.unwrap().set_properties(&[("retention", Some("30d"))]).await.unwrap();
    let (_, report) = t.maintain(timelake::MaintainOptions::default()).await.unwrap();
    assert!(report.partitions_dropped > 0);
    let s = session(lake.clone());
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 0);
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r_1h").await, 192);
    let unrouted = session(lake.clone());
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    // Buckets older than the raw table's retention aren't read from the rollup.
    for &(sql, _) in QUERIES {
        assert_eq!(answer(&s, sql).await, answer(&unrouted, sql).await, "{sql}");
    }
}

/// A reading that arrives after retention dropped the rest of its bucket doesn't replace the bucket the rollup
/// computed from all of them.
#[tokio::test(flavor = "multi_thread")]
async fn late_rows_do_not_replace_buckets_the_raw_table_dropped() {
    let (_dir, lake) = lake_with_rollup().await;
    let t = lake.table("iot.r").await.unwrap().set_properties(&[("retention", Some("30d"))]).await.unwrap();
    let (t, report) = t.maintain(timelake::MaintainOptions::default()).await.unwrap();
    assert!(report.partitions_dropped > 0);
    let s = session(lake.clone());
    let buckets = "SELECT bucket, device, avg_value, n FROM iot.r_1h";
    let before = answer(&s, buckets).await;

    // A bucket the table dropped, and a new one it keeps, both before retention runs again.
    let now = chrono::Utc::now().timestamp_micros().div_euclid(HOUR) * HOUR;
    let late = batch(T0 + 3 * HOUR, 1, MINUTE, 2, |_, _| -1.0);
    let kept = batch(now - 2 * HOUR, 1, MINUTE, 2, |_, _| 5.0);
    let (t, _) = t.append(&[late, kept], no_maintenance()).await.unwrap();
    let refreshed = rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    let text = arrow::util::pretty::pretty_format_batches(&refreshed).unwrap().to_string();
    assert!(text.contains("| iot.r_1h | 2    | 2            |"), "two rows taken, two left out: {text}");
    let old = format!("{buckets} WHERE bucket < TIMESTAMP '2026-02-01 00:00:00'");
    assert_eq!(answer(&s, &old).await, before);
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r_1h").await, 194, "the two new buckets are there");

    // Rows that retention drops before a refresh saw them are counted too.
    let late = batch(T0 + 5 * HOUR, 1, MINUTE, 3, |_, _| -1.0);
    let (t, _) = t.append(&[late], no_maintenance()).await.unwrap();
    let (t, report) = t.maintain(timelake::MaintainOptions::default()).await.unwrap();
    assert_eq!((report.rollup_rows, report.rollup_rows_skipped), (0, 3));
    let (t, report) = t.maintain(timelake::MaintainOptions::default()).await.unwrap();
    assert_eq!(report.rollup_rows_skipped, 0);
    assert_eq!(answer(&s, &old).await, before);

    // Each row is counted once, also when there is nothing else to refresh.
    let late = batch(T0 + 5 * HOUR, 1, MINUTE, 3, |_, _| -1.0);
    t.append(&[late], no_maintenance()).await.unwrap();
    for skipped in [3, 0] {
        let refreshed = rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
        let text = arrow::util::pretty::pretty_format_batches(&refreshed).unwrap().to_string();
        assert!(text.contains(&format!("| iot.r_1h | 0    | {skipped}            |")), "{text}");
    }
    assert_eq!(answer(&s, &old).await, before);
}

/// A longer retention doesn't bring back the rows a shorter one dropped, so buckets of those stay as they are too.
#[tokio::test(flavor = "multi_thread")]
async fn a_longer_retention_does_not_make_dropped_buckets_complete() {
    let (_dir, lake) = lake_with_rollup().await;
    let s = session(lake.clone());
    let old = "SELECT bucket, device, avg_value, n FROM iot.r_1h WHERE bucket < TIMESTAMP '2026-02-01 00:00:00'";
    let before = answer(&s, old).await;
    let t = lake.table("iot.r").await.unwrap().set_properties(&[("retention", Some("30d"))]).await.unwrap();
    let (mut t, report) = t.maintain(timelake::MaintainOptions::default()).await.unwrap();
    assert!(report.partitions_dropped > 0);
    for (hour, retention) in [Some("30d"), Some("40d"), Some("36500d"), None].into_iter().enumerate() {
        t = t.set_properties(&[("retention", retention)]).await.unwrap();
        let late = batch(T0 + i64::try_from(hour).unwrap() * HOUR, 1, MINUTE, 1, |_, _| -1.0);
        t = t.append(&[late], no_maintenance()).await.unwrap().0;
        t = t.maintain(timelake::MaintainOptions::default()).await.unwrap().0;
        assert_eq!(answer(&s, old).await, before, "with a retention of {retention:?}");
        // A query on the raw table finds the late rows that stayed, not the history only the rollup has.
        let kept = i64::try_from(hour).unwrap().saturating_sub(1).max(0);
        assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, kept, "with a retention of {retention:?}");
    }
}

/// Queries on the raw table don't miss the buckets that a rollup's own retention dropped before it was lengthened.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_dropped_buckets_does_not_answer_for_them() {
    let (_dir, lake) = lake_with_rollup().await;
    let s = session(lake.clone());
    let mut rollup = lake.table("iot.r_1h").await.unwrap();
    for retention in [Some("30d"), None] {
        rollup = rollup.set_properties(&[("retention", retention)]).await.unwrap();
        rollup = rollup.maintain(timelake::MaintainOptions::default()).await.unwrap().0;
        assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r_1h").await, 0);
        assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 4 * 2 * 24 * 60, "retention {retention:?}");
    }
}

/// A bucket that an earlier release replaced comes back with a rollback of the rollup, and stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_of_the_rollup_brings_a_replaced_bucket_back() {
    let (_dir, lake) = lake_with_rollup().await;
    let s = session(lake.clone());
    let buckets = "SELECT bucket, device, avg_value, n FROM iot.r_1h";
    let before = answer(&s, buckets).await;
    let rollup = lake.table("iot.r_1h").await.unwrap();
    let good = rollup.metadata().current_snapshot_id().unwrap();

    // What the earlier release leaves: the raw rows dropped, one late reading, and a bucket that counts it alone.
    let t = lake.table("iot.r").await.unwrap().set_properties(&[("retention", Some("30d"))]).await.unwrap();
    let (t, _) = t.maintain(timelake::MaintainOptions::default()).await.unwrap();
    t.append(&[batch(T0 + 3 * HOUR, 1, MINUTE, 1, |_, _| -1.0)], no_maintenance()).await.unwrap();
    let bucket = "SELECT * FROM iot.r_1h WHERE bucket = TIMESTAMP '2026-01-01 03:00:00' AND device = 0";
    let stored = rows(&s, bucket).await.remove(0);
    let mut columns = stored.columns().to_vec();
    columns[stored.schema().index_of("n").unwrap()] = Arc::new(Int64Array::from(vec![1]));
    let replaced = RecordBatch::try_new(stored.schema(), columns).unwrap();
    let (rollup, _) = rollup.append(&[replaced], no_maintenance()).await.unwrap();
    assert_ne!(answer(&s, buckets).await, before);

    rollup.rollback(good).await.unwrap();
    assert_eq!(answer(&s, buckets).await, before);
    rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    assert_eq!(answer(&s, buckets).await, before);
}

/// Settings with which a raw table drops rows before a rollup can have them are refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_retention_too_short_for_a_rollup_is_refused() {
    let (_dir, lake) = lake_with_rollup().await;
    let s = session(lake.clone());
    let raw = lake.table("iot.r").await.unwrap().set_properties(&[("retention", Some("12h"))]).await.unwrap();
    let create = |name: &str, days: i32| {
        format!(
            "CREATE MATERIALIZED ROLLUP {name} AS SELECT device, time_bucket(INTERVAL '{days} days', time) AS bucket,
             count(*) AS n FROM iot.r GROUP BY device, bucket"
        )
    };
    // A bucket of two days loses its first day 12 hours after that ended.
    let err = s.sql(&create("iot.r_2d", 2)).await.unwrap_err().to_string();
    assert!(err.contains("a retention of 12h is too short for buckets of 2d refreshed every 1m"), "{err}");
    assert!(err.contains("at least 1441m") && lake.table("iot.r_2d").await.is_err(), "{err}");
    // One of a day is there until 12 hours after it ended.
    rows(&s, &create("iot.r_1d", 1)).await;
    let rollup = lake.table("iot.r_1d").await.unwrap();
    let err = rollup.set_properties(&[("rollup-refresh-interval", Some("13h"))]).await.unwrap_err().to_string();
    assert!(err.contains("buckets of 1d refreshed every 13h, which need at least 13h"), "{err}");
    rollup.set_properties(&[("rollup-refresh-interval", Some("6h"))]).await.unwrap();
    let raw = raw.refresh().await.unwrap();
    let err = raw.set_properties(&[("retention", Some("5h"))]).await.unwrap_err().to_string();
    assert!(err.contains("its rollup iot.r_1d") && err.contains("at least 6h"), "{err}");

    // Anything goes for a rollup that is only refreshed on request, and without a rollup.
    rollup.refresh().await.unwrap().set_properties(&[("rollup-refresh-interval", Some("off"))]).await.unwrap();
    let raw = raw.set_properties(&[("retention", Some("5h"))]).await.unwrap();

    // Nor does a table that isn't a rollup any more, or is gone, stand in the way.
    lake.table("iot.r_1h").await.unwrap().set_properties(&[("rollup-refresh-interval", Some("4h"))]).await.unwrap();
    let err = raw.set_properties(&[("retention", Some("3h"))]).await.unwrap_err().to_string();
    assert!(err.contains("its rollup iot.r_1h") && err.contains("at least 4h"), "{err}");
    lake.drop_table("iot.r_1h").await.unwrap();
    let raw = raw.set_properties(&[("retention", Some("3h"))]).await.unwrap();
    lake.create_table("iot.r_1h", &common::schema(), opts()).await.unwrap();
    let raw = raw.set_properties(&[("retention", Some("2h"))]).await.unwrap();
    assert!(raw.contract().rollups.iter().any(|name| name == "iot.r_1h"));
}

/// Compaction of the raw table changes no rows, so nothing is computed again.
#[tokio::test(flavor = "multi_thread")]
async fn compacting_the_raw_table_refreshes_nothing() {
    let (_dir, lake) = lake_with_rollup().await;
    let mut t = lake.table("iot.r").await.unwrap();
    for hour in 0..3 {
        let b = batch(T0 + 2 * DAY + hour * HOUR, 60, MINUTE, 4, |d, i| f64::from(d) + i as f64);
        t = t.append(&[b], no_maintenance()).await.unwrap().0;
    }
    rows(&session(lake.clone()), "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    let (_, report) = t.maintain(timelake::MaintainOptions::default()).await.unwrap();
    assert!(report.files_rewritten >= 3, "{report:?}");
    assert_eq!((report.rollups_refreshed, report.rollup_rows), (0, 0));
    check_answers(&lake).await;
}

/// Gaps that cross bucket boundaries, and buckets full of gaps, merge from the stored gap state
/// into what the raw readings give, at the rollup's width and wider.
#[tokio::test(flavor = "multi_thread")]
async fn gaps_merge_across_buckets() {
    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &common::schema(), opts()).await.unwrap();
    // 20 hours a minute apart, nothing for 6 hours, then 11 hours two minutes apart.
    let first = batch(T0, 20 * 60, MINUTE, 4, |d, i| f64::from(d) + i as f64);
    let second = batch(T0 + 26 * HOUR, 11 * 30, 2 * MINUTE, 4, |d, i| f64::from(d) + i as f64);
    t.append(&[first, second], AppendOptions::default()).await.unwrap();
    let s = session(lake.clone());
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket,
         gap_count(time, INTERVAL '90 seconds') AS gaps
         FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')",
    )
    .await;
    let unrouted = session(lake.clone());
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    for sql in [
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS h, gap_count(time, INTERVAL '90 seconds') AS n,
                gap_seconds(time, INTERVAL '90 seconds') AS s FROM iot.r GROUP BY 1, 2",
        "SELECT device, time_bucket(INTERVAL '1 day', time) AS d, gap_count(time, INTERVAL '90 seconds') AS n,
                gap_seconds(time, INTERVAL '90 seconds') AS s FROM iot.r GROUP BY 1, 2",
        "SELECT device, gap_count(time, INTERVAL '90 seconds') AS n, gap_seconds(time, INTERVAL '90 seconds') AS s
         FROM iot.r WHERE time >= TIMESTAMP '2026-01-01 10:30:20' GROUP BY 1",
    ] {
        assert!(reads_rollup(&s, sql).await, "{sql}");
        assert_eq!(answer(&s, sql).await, answer(&unrouted, sql).await, "{sql}");
    }
    // Device 0: the 6-hour silence, then 329 two-minute steps between its 330 later readings.
    let all = "SELECT gap_count(time, INTERVAL '90 seconds') FROM iot.r WHERE device = 0";
    assert_eq!(scalar_i64(&unrouted, all).await, 330);
}

/// A batch of the readings `rows` of a device: times after [`T0`], and values.
fn readings_of(device: i32, rows: &[(i64, f64)]) -> RecordBatch {
    let batch = batch(T0, i64::try_from(rows.len()).unwrap(), 1, 1, |_, _| 0.0);
    let schema = batch.schema();
    let columns = schema.fields().iter().zip(batch.columns()).map(|(field, column)| -> ArrayRef {
        match field.name().as_str() {
            "time" => {
                let times = Int64Array::from_iter_values(rows.iter().map(|r| T0 + r.0));
                arrow::compute::cast(&times, field.data_type()).unwrap()
            }
            "device" => Arc::new(Int32Array::from(vec![device; rows.len()])),
            "value" => Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.1))),
            _ => Arc::clone(column),
        }
    });
    RecordBatch::try_new(batch.schema(), columns.collect()).unwrap()
}

/// A fan that runs at 1,200 rpm for 40 minutes of an hour: the groups of its values, their shares by rows and by time, and
/// quantiles are the same from the raw rows and from a rollup, in buckets of its width and wider.
#[tokio::test(flavor = "multi_thread")]
async fn distributions_merge_from_buckets() {
    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &common::schema(), opts()).await.unwrap();
    // It reads every 10 seconds while it runs, and every 30 seconds while it is off.
    let readings = |device: i32| {
        (0..2 * 24).flat_map(move |hour| {
            let on =
                (0..240).map(move |i| (hour * HOUR + i * MINUTE / 6, f64::from(1196 + (i * 7 % 9) as i32 + device)));
            let off = (0..40).map(move |i| (hour * HOUR + 40 * MINUTE + i * MINUTE / 2, 0.0));
            on.chain(off)
        })
    };
    for device in 0..2 {
        // Nothing for two hours: the last value holds.
        let there = |r: &(i64, f64)| !(30 * HOUR..32 * HOUR).contains(&r.0);
        let rows: Vec<(i64, f64)> = readings(device).filter(there).collect();
        t.append(&[readings_of(device, &rows)], AppendOptions::default()).await.unwrap();
    }
    let s = session(lake.clone());
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket,
         distribution(value) AS by_rows, time_weighted_distribution(time, value) AS by_time
         FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')",
    )
    .await;
    // Merging states takes most of a query's time, and a row group is read by one thread.
    let rollup = lake.table("iot.r_1h").await.unwrap();
    assert_eq!(rollup.metadata().properties()["timelake.row-group-rows"], "8192");
    let unrouted = session(lake.clone());
    unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
    let read = "distribution_groups(d) AS groups, distribution_quantile(d, 0.4) AS q, distribution_mean(d) AS mean,
                distribution_mean(d, 10, NULL) AS running, distribution_share(d, 10, NULL) AS share,
                distribution_bins(d) AS bins";
    let same_answers = async || {
        for by in ["distribution(value)", "time_weighted_distribution(time, value)"] {
            for (bucket, filter) in [
                ("time_bucket(INTERVAL '1 hour', time)", ""),
                ("time_bucket(INTERVAL '1 day', time)", ""),
                // Raw rows at the edges.
                ("1", "WHERE time >= TIMESTAMP '2026-01-01 05:30:00' AND time < TIMESTAMP '2026-01-02 20:10:00'"),
            ] {
                let sql = format!(
                    "SELECT device, b, {read}
                     FROM (SELECT device, {bucket} AS b, {by} AS d FROM iot.r {filter} GROUP BY 1, 2)"
                );
                assert!(reads_rollup(&s, &sql).await, "{sql}");
                assert_eq!(answer(&s, &sql).await, answer(&unrouted, &sql).await, "{sql}");
            }
        }
    };
    same_answers().await;
    let groups = |by: &str| {
        format!(
            "SELECT g['share'] AS share, g['mean'] AS mean FROM (SELECT unnest(distribution_groups({by})) AS g
             FROM iot.r WHERE device = 0 AND time < TIMESTAMP '2026-01-02')"
        )
    };
    // Off for a third of the time, with a seventh of the readings.
    for (by, off) in [("distribution(value)", 1.0 / 7.0), ("time_weighted_distribution(time, value)", 1.0 / 3.0)] {
        let found = rows(&s, &groups(by)).await;
        let column = |i: usize| -> Vec<f64> {
            found.iter().flat_map(|b| b.column(i).as_primitive::<Float64Type>().values().to_vec()).collect()
        };
        let (shares, means) = (column(0), column(1));
        assert_eq!(shares.len(), 2, "{by}: {shares:?} {means:?}");
        assert!((shares[0] - off).abs() < 0.001 && (shares[1] - (1.0 - off)).abs() < 0.001, "{by}: {shares:?}");
        assert!(means[0].abs() < 1e-9 && (means[1] - 1200.0).abs() < 1.0, "{by}: {means:?}");
    }
    // Late rows: one within a held value, one at the end of an hour, whose value then holds into the next, and one in the
    // silence. Then a value that replaces another. Before and after a refresh.
    let late = [(3 * HOUR + 45 * MINUTE + 1, 700.0), (7 * HOUR - 1, 900.0), (31 * HOUR, 0.0)];
    for rows_of_one in [&late[..], &[(3 * HOUR, 0.0)]] {
        t.append(&[readings_of(0, rows_of_one)], AppendOptions::default()).await.unwrap();
        same_answers().await;
        rows(&s, "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
        same_answers().await;
    }
}

/// A rollup that holds few readings per row answers plain aggregates, but not signal aggregates,
/// whose stored states cost more to merge than the readings do to read.
#[tokio::test(flavor = "multi_thread")]
async fn signal_states_need_enough_readings_per_row() {
    let (_dir, lake) = lake_with_rollup().await;
    let s = session(lake.clone());
    rows(
        &s,
        "CREATE MATERIALIZED ROLLUP iot.r_1m AS SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket,
         avg(value) AS a, count(*) AS n, time_weighted_mean(time, value) AS twa
         FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')",
    )
    .await;
    let reads = |sql: &'static str| {
        let s = session(lake.clone());
        async move { s.sql(sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string() }
    };
    let avg = reads("SELECT device, time_bucket(INTERVAL '1 minute', time), avg(value) FROM iot.r GROUP BY 1, 2");
    assert!(avg.await.contains("r_1m"));
    let twa = reads(
        "SELECT device, time_bucket(INTERVAL '1 minute', time), time_weighted_mean(time, value) FROM iot.r GROUP BY 1, 2",
    );
    assert!(!twa.await.contains("r_1m"), "a reading a minute: one per row");
    // The hourly rollup holds 60 a row: enough.
    let hourly = reads("SELECT device, time_weighted_mean(time, value) FROM iot.r GROUP BY 1");
    assert!(hourly.await.contains("r_1h"));
}

/// Rollups count each reading once: a read without dedup, set by the table's property or the session (which
/// overrides it), isn't routed, so routed and raw answers match in every combination.
#[tokio::test(flavor = "multi_thread")]
async fn reads_without_dedup_are_not_routed() {
    let (_dir, lake) = lake_with_rollup().await;
    // A second write of an hour's readings: dedup keeps the newer one, a read without dedup both.
    let t = lake.table("iot.r").await.unwrap();
    let again = batch(T0 + 3 * HOUR, 60, MINUTE, 4, |_, _| -1.0);
    t.append(&[again], no_maintenance()).await.unwrap();
    rows(&session(lake.clone()), "REFRESH MATERIALIZED ROLLUP iot.r_1h").await;
    let sql = QUERIES[0].0;
    for (table, session) in [
        (None, None),
        (Some("false"), None),
        (Some("false"), Some("true")),
        (Some("true"), Some("false")),
        (None, Some("false")),
    ] {
        lake.table("iot.r").await.unwrap().set_properties(&[("read-dedup", table)]).await.unwrap();
        let (routed, unrouted) = (common::session(lake.clone()), common::session(lake.clone()));
        unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
        if let Some(value) = session {
            for s in [&routed, &unrouted] {
                s.sql(&format!("SET timelake.read_dedup = {value}")).await.unwrap();
            }
        }
        let dedup = session.or(table) != Some("false");
        assert_eq!(reads_rollup(&routed, sql).await, dedup, "table {table:?}, session {session:?}");
        assert_eq!(answer(&routed, sql).await, answer(&unrouted, sql).await, "table {table:?}, session {session:?}");
    }
}

/// `rollup-routing` resolves as every setting does: the session's value, else the table's.
#[tokio::test(flavor = "multi_thread")]
async fn the_session_overrides_the_tables_rollup_routing() {
    let (_dir, lake) = lake_with_rollup().await;
    lake.table("iot.r").await.unwrap().set_properties(&[("rollup-routing", Some("false"))]).await.unwrap();
    let sql = QUERIES[0].0;
    let s = session(lake.clone());
    assert!(!reads_rollup(&s, sql).await);
    s.sql("SET timelake.rollup_routing = true").await.unwrap();
    assert!(reads_rollup(&s, sql).await);
    let unrouted = session(lake.clone());
    assert_eq!(answer(&s, sql).await, answer(&unrouted, sql).await);
}

/// A distribution weighted by time isn't one by rows, though both have one type.
#[tokio::test]
async fn distributions_of_another_weight_are_refused() {
    let (_dir, lake) = temp_lake();
    let s = session(lake);
    let states = |by: &str| {
        format!(
            "(SELECT {by} AS d FROM (VALUES (TIMESTAMP '2026-01-01', 1.0), (TIMESTAMP '2026-01-02', 2.0)) AS t(a, b))"
        )
    };
    for (by, other) in
        [("distribution(b)", "time_weighted_distribution"), ("time_weighted_distribution(a, b)", "distribution")]
    {
        let sql = |f: &str| format!("SELECT distribution_quantile({f}(d), 1) FROM {}", states(by));
        let refused = s.sql(&sql(other)).await.unwrap().collect().await.unwrap_err().to_string();
        let right = by.split('(').next().unwrap();
        assert!(refused.contains(&format!("use {right}")), "{refused}");
        rows(&s, &sql(right)).await;
    }
}

/// The functions that take doubles make them of other numbers, and a rollup of such a column is one all the same.
#[tokio::test(flavor = "multi_thread")]
async fn distributions_of_whole_numbers_and_floats() {
    for of in [DataType::Int64, DataType::Float32] {
        let (_dir, lake) = temp_lake();
        let readings = batch(T0, 2 * 24 * 360, MINUTE / 6, 2, |d, i| f64::from(d) + f64::from((i * 7 % 500) as i32));
        let value = arrow::compute::cast(readings.column_by_name("value").unwrap(), &of).unwrap();
        let schema = readings.schema();
        let fields = schema.fields().iter().map(|f| match f.name().as_str() {
            "value" => Field::new("value", of.clone(), true),
            _ => f.as_ref().clone(),
        });
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let columns = schema.fields().iter().map(|f| match f.name().as_str() {
            "value" => Arc::clone(&value),
            name => Arc::clone(readings.column_by_name(name).unwrap()),
        });
        let readings = RecordBatch::try_new(Arc::clone(&schema), columns.collect()).unwrap();
        let t = lake.create_table("iot.r", &schema, opts()).await.unwrap();
        t.append(&[readings], AppendOptions::default()).await.unwrap();
        let (s, raw) = (session(lake.clone()), session(lake.clone()));
        raw.sql("SET timelake.rollup_routing = false").await.unwrap();
        let of = |width: &str| {
            format!(
                "SELECT device, time_bucket(INTERVAL '{width}', time) AS bucket, distribution(value) AS a,
                 time_weighted_distribution(time, value) AS b, time_weighted_mean(time, value) AS c, m4(time, value) AS d
                 FROM iot.r GROUP BY device, bucket"
            )
        };
        rows(&s, &format!("CREATE MATERIALIZED ROLLUP iot.r_1h AS {}", of("1 hour"))).await;
        for width in ["1 hour", "1 day"] {
            let sql = of(width);
            assert!(reads_rollup(&s, &sql).await, "{sql}");
            assert_eq!(answer(&s, &sql).await, answer(&raw, &sql).await, "{sql}");
        }
    }
}
