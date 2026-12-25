//! Rollups beside retention (spec 27): whatever retention dropped, and whatever arrived or was set since, a query on
//! the raw table gives what its rows give, and a rollup keeps every bucket it computed from all of its rows.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::BTreeMap;
use std::path::Path;

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float64Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType};
use common::{DAY, batch, files_under, no_maintenance, opts, rows, scalar_i64, temp_lake};
use lakekit_core::{Rng, SeededRng};
use serde_json::{Value, json};
use timelake::{Lake, MaintainOptions, MaintainReport, RollupRefresh, Session, Table, property};

const HOUR: i64 = DAY / 24;
const MINUTE: i64 = HOUR / 60;

/// The start of today, in microseconds.
fn today() -> i64 {
    chrono::Utc::now().timestamp_micros().div_euclid(DAY) * DAY
}

fn open(dir: &Path) -> Lake {
    Lake::open(dir.to_str().unwrap(), std::collections::HashMap::new()).unwrap()
}

/// `iot.r` as another process finds it.
async fn raw(dir: &Path) -> Table {
    open(dir).table("iot.r").await.unwrap()
}

/// `iot.r` with time partitions of a `chunk`, and a rollup of its count and sum for each of `widths` (`1h`, `7d`).
async fn lake_with_rollups(chunk: &str, widths: &[&str]) -> tempfile::TempDir {
    common::away_from_midnight().await;
    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.chunk = Some(chunk.parse().unwrap());
    lake.create_table("iot.r", &common::schema(), o).await.unwrap();
    let s = Session::new(lake);
    for width in widths {
        let bucket = format!("time_bucket(INTERVAL '{}', time)", interval(width));
        let sql = format!(
            "CREATE MATERIALIZED ROLLUP iot.r_{width} AS
             SELECT device, {bucket} AS bucket, sum(value) AS total, count(*) AS n FROM iot.r GROUP BY device, bucket"
        );
        rows(&s, &sql).await;
    }
    dir
}

fn interval(width: &str) -> String {
    width.replace('h', " hours").replace('d', " days")
}

/// Sum and count by the start of a bucket and the device.
type Buckets = BTreeMap<(i64, i32), (f64, i64)>;

/// The rows of a query for a bucket, a device, a sum, and a count.
async fn buckets(s: &Session, sql: &str) -> Buckets {
    gather(&rows(s, sql).await, sql)
}

fn gather(rows: &[RecordBatch], what: &str) -> Buckets {
    let mut out = Buckets::new();
    for b in rows {
        let column = |i: usize, t: DataType| cast(b.column(i), &t).unwrap();
        let (at, n) = (column(0, DataType::Timestamp(TimeUnit::Microsecond, None)), column(3, DataType::Int64));
        let (device, total) = (column(1, DataType::Int32), column(2, DataType::Float64));
        let (at, n) = (at.as_primitive::<TimestampMicrosecondType>(), n.as_primitive::<Int64Type>());
        let (device, total) = (device.as_primitive::<Int32Type>(), total.as_primitive::<Float64Type>());
        for i in 0..b.num_rows() {
            let twice = out.insert((at.value(i), device.value(i)), (total.value(i), n.value(i)));
            assert_eq!(twice, None, "one row for each bucket and device: {what}");
        }
    }
    out
}

/// What the raw rows of `iot.r` give for buckets of `width`, read by `s`.
async fn of_raw(s: &Session, width: &str) -> Buckets {
    let bucket = format!("time_bucket(INTERVAL '{}', time)", interval(width));
    buckets(s, &format!("SELECT {bucket}, device, sum(value), count(*) FROM iot.r GROUP BY 1, 2")).await
}

/// What rollup `iot.r_<width>` has stored.
async fn stored(dir: &Path, width: &str) -> Buckets {
    buckets(&Session::new(open(dir)), &format!("SELECT bucket, device, total, n FROM iot.r_{width}")).await
}

/// A session that reads the raw rows, never a rollup.
async fn unrouted(dir: &Path) -> Session {
    let s = Session::new(open(dir));
    s.sql("SET timelake.rollup_routing = false").await.unwrap();
    s
}

/// Queries on the raw table give what its rows give.
async fn check_answers(dir: &Path, case: &str) {
    let (routed, unrouted) = (Session::new(open(dir)), unrouted(dir).await);
    for width in ["1h", "1d", "7d", "30d"] {
        let (got, want) = (of_raw(&routed, width).await, of_raw(&unrouted, width).await);
        assert_eq!(got, want, "buckets of {width}, {case}");
    }
    let from = (today() - 25 * DAY + 90 * MINUTE).div_euclid(1_000_000);
    for filter in [String::new(), format!("WHERE time >= to_timestamp({from})")] {
        let sql = format!(
            "SELECT to_timestamp_micros(0) AS t, device, sum(value), count(*) FROM iot.r {filter} GROUP BY device"
        );
        assert_eq!(buckets(&routed, &sql).await, buckets(&unrouted, &sql).await, "{sql}, {case}");
    }
}

/// The newest metadata file of the table in `folder`.
fn newest_metadata(folder: &Path) -> std::path::PathBuf {
    let version = |p: &Path| p.file_name()?.to_str()?.strip_prefix('v')?.strip_suffix(".metadata.json")?.parse().ok();
    files_under(&folder.join("metadata")).into_iter().max_by_key(|p| version(p).unwrap_or(0u64)).unwrap()
}

/// Takes what 0.7.0 and older don't write out of the newest metadata: up to where retention dropped, and what other
/// programs changed.
fn without_record(dir: &Path) {
    let newest = newest_metadata(&dir.join("iot/r"));
    let mut metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(&newest).unwrap()).unwrap();
    let properties = metadata["properties"].as_object_mut().unwrap();
    properties.remove(property::CHANGED_ROWS);
    let removed = properties.remove(property::DROPPED_BEFORE);
    assert!(removed.is_some(), "retention dropped something");
    std::fs::write(&newest, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let _ = std::fs::remove_file(dir.join("iot/r/metadata/timelake-head"));
}

/// Appends `n` readings a minute apart from `start`, of two devices.
async fn append(dir: &Path, start: i64, n: i64, value: f64) -> Table {
    raw(dir).await.append(&[batch(start, n, MINUTE, 2, |_, _| value)], no_maintenance()).await.unwrap().0
}

async fn set_retention(t: &Table, retention: Option<&str>) -> Table {
    t.set_properties(&[("retention", retention)]).await.unwrap()
}

async fn maintain(dir: &Path) -> MaintainReport {
    let result = raw(dir).await.maintain(MaintainOptions::default()).await.unwrap().1;
    timelake::flush().await;
    result
}

async fn refresh(dir: &Path, width: &str) {
    rows(&Session::new(open(dir)), &format!("REFRESH MATERIALIZED ROLLUP iot.r_{width}")).await;
}

/// Settings go on the newest version, whatever version the caller has: what retention dropped stays known, and so does
/// what a rollup needs.
#[tokio::test(flavor = "multi_thread")]
async fn settings_from_an_outdated_version_forget_nothing() {
    for longer in [Some("3650d"), None] {
        let dir = lake_with_rollups("day", &[]).await;
        let dir = dir.path();
        // From before the rollups were created, without a retention.
        let first = append(dir, today() - 60 * DAY, 3 * 24 * 60, 1.0).await;
        let s = Session::new(open(dir));
        let create = "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS
                      bucket, sum(value) AS total, count(*) AS n FROM iot.r GROUP BY device, bucket";
        rows(&s, create).await;
        let old = append(dir, today() - 2 * DAY, 60, 2.0).await;
        maintain(dir).await;
        set_retention(&old, Some("30d")).await;
        assert_eq!(maintain(dir).await.partitions_dropped, 3);
        let before = stored(dir, "1h").await;
        for handle in [&first, &old] {
            let t = set_retention(handle, longer).await;
            assert_eq!(t.contract().dropped_before, Some(today() - 57 * DAY), "a retention of {longer:?}");
            check_answers(dir, &format!("a retention of {longer:?}")).await;
        }
        // A late reading of a dropped bucket: the rollup keeps what it has.
        append(dir, today() - 60 * DAY, 1, 9.0).await;
        maintain(dir).await;
        assert_eq!(stored(dir, "1h").await, before, "a retention of {longer:?}");
        check_answers(dir, &format!("a late reading, a retention of {longer:?}")).await;

        // The first handle doesn't know the rollup whose buckets a retention of a day would cut.
        let create = "CREATE MATERIALIZED ROLLUP iot.r_3d AS SELECT time_bucket(INTERVAL '3 days', time) AS bucket,
                      count(*) AS n FROM iot.r GROUP BY bucket";
        rows(&s, create).await;
        let refused = first.set_properties(&[("retention", Some("1d"))]).await.map(|_| ()).unwrap_err().to_string();
        assert!(refused.contains("too short") && refused.contains("iot.r_3d"), "{refused}");
    }
}

/// Maintenance from a version with a shorter retention goes by the newest one.
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_from_an_outdated_version_drops_by_the_newest_retention() {
    let dir = lake_with_rollups("day", &["1h"]).await;
    let t = append(dir.path(), today() - 60 * DAY, 24 * 60, 1.0).await;
    let short = set_retention(&t, Some("30d")).await;
    let newest = set_retention(&short, Some("90d")).await;
    let only = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
    let (t, report) = short.maintain(only).await.unwrap();
    assert_eq!(report.partitions_dropped, 0, "{report:?}");
    assert_eq!(t.version(), newest.version());
    assert_eq!(scalar_i64(&unrouted(dir.path()).await, "SELECT count(*) FROM iot.r").await, 2 * 24 * 60);
}

/// An append whose rows no rollup takes says so, though its maintenance did nothing else: no later run counts them.
#[tokio::test(flavor = "multi_thread")]
async fn an_append_reports_rows_that_no_rollup_takes() {
    let dir = lake_with_rollups("day", &["1h"]).await;
    let dir = dir.path();
    append(dir, today() - 60 * DAY, 60, 1.0).await;
    let t = append(dir, today() - 2 * DAY, 60, 1.0).await;
    let t = set_retention(&t, Some("30d")).await;
    assert_eq!(maintain(dir).await.partitions_dropped, 1);
    let rollup = open(dir).table("iot.r_1h").await.unwrap();
    rollup.set_properties(&[("rollup-refresh-interval", Some("0s"))]).await.unwrap();
    let t = set_retention(&t, None).await;
    let late = batch(today() - 60 * DAY, 1, MINUTE, 2, |_, _| 9.0);
    let (_, done) = t.append(&[late], timelake::AppendOptions::default()).await.unwrap();
    timelake::flush().await;
    let report = done.maintenance.expect("a report").unwrap();
    assert_eq!((report.rollups_refreshed, report.rollup_rows_skipped), (0, 2), "{report:?}");
    assert_eq!(maintain(dir).await.rollup_rows_skipped, 0, "counted once");
}

/// Rows older than the retention that are still there are computed, however late the refresh comes, and so are rows
/// that a shorter retention would have dropped, but didn't.
#[tokio::test(flavor = "multi_thread")]
async fn what_retention_has_not_dropped_is_computed() {
    let dir = lake_with_rollups("day", &["1h", "1d"]).await;
    let dir = dir.path();
    let refreshed = async |width: &str| {
        refresh(dir, width).await;
        assert_eq!(stored(dir, width).await, of_raw(&unrouted(dir).await, width).await, "{width}");
    };
    let t = append(dir, today() - 60 * DAY, 24 * 60, 1.0).await;
    set_retention(&t, Some("30d")).await;
    refreshed("1h").await;
    append(dir, today() - 60 * DAY, 60, 3.0).await;
    refreshed("1h").await;
    let t = set_retention(&raw(dir).await, Some("3d")).await;
    set_retention(&t, Some("90d")).await;
    append(dir, today() - 58 * DAY, 60, 4.0).await;
    refreshed("1h").await;
    refreshed("1d").await;

    // Maintenance computes them before it drops them.
    append(dir, today() - 59 * DAY, 60, 5.0).await;
    let want = of_raw(&unrouted(dir).await, "1h").await;
    set_retention(&raw(dir).await, Some("30d")).await;
    let report = maintain(dir).await;
    assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (3, 0), "{report:?}");
    assert_eq!(stored(dir, "1h").await, want);
    check_answers(dir, "all dropped").await;
}

/// Inline maintenance refreshes a rollup before its interval has passed if retention is about to drop rows it lacks.
/// One that is only refreshed on request doesn't get them: they are counted.
#[tokio::test(flavor = "multi_thread")]
async fn an_append_gives_rollups_the_rows_that_its_retention_drops() {
    for on_request in [false, true] {
        let dir = lake_with_rollups("day", &["1h"]).await;
        let dir = dir.path();
        append(dir, today() - 2 * DAY, 60, 1.0).await;
        if on_request {
            let rollup = open(dir).table("iot.r_1h").await.unwrap();
            rollup.set_properties(&[("rollup-refresh-interval", Some("off"))]).await.unwrap();
        }
        refresh(dir, "1h").await;
        let t = append(dir, today() - 60 * DAY, 60, 2.0).await;
        let t = set_retention(&t, Some("30d")).await;
        let (_, done) =
            t.append(&[batch(today(), 60, MINUTE, 2, |_, _| 3.0)], timelake::AppendOptions::default()).await.unwrap();
        timelake::flush().await;
        let report = done.maintenance.unwrap().unwrap();
        let skipped = if on_request { 120 } else { 0 };
        assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (1, skipped), "{report:?}");
        let has = stored(dir, "1h").await.contains_key(&(today() - 60 * DAY, 0));
        assert_eq!(has, !on_request);
        // Nothing is past the retention any more, so the next append leaves the rollup alone.
        let t = raw(dir).await;
        let next = batch(today() + HOUR, 60, MINUTE, 2, |_, _| 3.0);
        let (_, done) = t.append(&[next], timelake::AppendOptions::default()).await.unwrap();
        assert_eq!(done.maintenance.map_or(0, |report| report.unwrap().rollups_refreshed), 0);
        check_answers(dir, &format!("only on request: {on_request}")).await;
    }
}

/// The rows left out of a rollup are counted by their time where a file has some of buckets that lost rows, and some of
/// later ones: buckets needn't start with a time partition.
#[tokio::test(flavor = "multi_thread")]
async fn rows_left_out_are_counted_by_their_time() {
    for days in [5, 7] {
        let width = format!("{days}d");
        let dir = lake_with_rollups("month", &[&width]).await;
        let dir = dir.path();
        append(dir, today() - 100 * DAY, 60 * 24 * 60, 1.0).await;
        let t = append(dir, today() - 2 * DAY, 60, 2.0).await;
        set_retention(&t, Some("50d")).await;
        maintain(dir).await;
        let dropped = raw(dir).await.contract().dropped_before.unwrap();
        // The first bucket that has all its rows: a file of late readings from two hours before to an hour after.
        let first = -(-dropped).div_euclid(days * DAY) * days * DAY;
        append(dir, first - 2 * HOUR, 3 * 60, 9.0).await;
        let report = maintain(dir).await;
        assert_eq!(report.rollup_rows_skipped, 2 * 2 * 60, "buckets of {width}: {report:?}");
        let whole = |rows: Buckets| rows.into_iter().filter(|((at, _), _)| *at >= first).collect::<Buckets>();
        assert_eq!(whole(stored(dir, &width).await), whole(of_raw(&unrouted(dir).await, &width).await));
        check_answers(dir, &format!("buckets of {width}")).await;
    }
}

/// A listed name that is another table by now is no rollup: maintenance leaves the table alone, and retention goes on.
/// A rollup whose definition can't be read is an error, and keeps the rows.
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_goes_on_without_what_is_no_rollup_any_more() {
    let dir = lake_with_rollups("day", &["1h", "1d"]).await;
    let dir = dir.path();
    let t = append(dir, today() - 60 * DAY, 60, 1.0).await;
    set_retention(&t, Some("30d")).await;
    let lake = open(dir);
    lake.drop_table("iot.r_1h").await.unwrap();
    let plain = lake.create_table("iot.r_1h", &common::schema(), opts()).await.unwrap();
    plain.append(&[batch(today(), 5, MINUTE, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;

    let metadata = newest_metadata(&dir.join("iot/r_1d"));
    let whole = std::fs::read_to_string(&metadata).unwrap();
    std::fs::write(&metadata, whole.replace(r#"\"function\":\"sum\""#, r#"\"function\":\"later\""#)).unwrap();
    std::fs::remove_file(dir.join("iot/r_1d/metadata/timelake-head")).unwrap();
    let error = raw(dir).await.maintain(MaintainOptions::default()).await.map(|(_, report)| report).unwrap_err();
    timelake::flush().await;
    let timelake::Error::RollupNotRefreshed { report, message, .. } = error else { panic!("{error}") };
    assert_eq!((report.partitions_dropped, report.rollups_refreshed), (0, 0), "{report:?}");
    assert!(message.contains("rollup iot.r_1d was not refreshed") && !message.contains("iot.r_1h"), "{message}");

    std::fs::write(&metadata, whole).unwrap();
    let report = maintain(dir).await;
    let counts = (report.partitions_dropped, report.rollups_refreshed, report.rollup_rows_skipped);
    assert_eq!(counts, (1, 1, 0), "{report:?}");
    assert_eq!(scalar_i64(&unrouted(dir).await, "SELECT count(*) FROM iot.r_1h").await, 5);
}

/// Commits what `change` makes of the newest metadata of `iot.r`, as another program does.
async fn commit_metadata(dir: &Path, change: impl FnOnce(&mut Value)) {
    timelake::flush().await;
    let newest = newest_metadata(&dir.join("iot/r"));
    let mut metadata: Value = serde_json::from_slice(&std::fs::read(&newest).unwrap()).unwrap();
    change(&mut metadata);
    let version: u64 = newest.file_name().unwrap().to_str().unwrap()[1..].split('.').next().unwrap().parse().unwrap();
    let next = newest.with_file_name(format!("v{}.metadata.json", version + 1));
    std::fs::write(next, metadata.to_string()).unwrap();
    std::fs::write(newest.with_file_name("version-hint.text"), (version + 1).to_string()).unwrap();
    let _ = std::fs::remove_file(newest.with_file_name("timelake-head"));
}

/// What Iceberg's `rollback_to_snapshot` writes.
fn roll_back_as_spark_does(metadata: &mut Value, snapshot: i64) {
    metadata["current-snapshot-id"] = json!(snapshot);
    metadata["refs"]["main"]["snapshot-id"] = json!(snapshot);
    let entry = json!({ "snapshot-id": snapshot, "timestamp-ms": chrono::Utc::now().timestamp_millis() });
    metadata["snapshot-log"].as_array_mut().unwrap().push(entry);
}

/// What a commit to branch `audit` writes, on its newest snapshot or the current one: the rows stay the same.
fn commit_to_a_branch(metadata: &mut Value) {
    let head = metadata["refs"].get("audit").unwrap_or(&metadata["refs"]["main"])["snapshot-id"].clone();
    let snapshots = metadata["snapshots"].as_array_mut().unwrap();
    let mut snapshot = snapshots.iter().find(|s| s["snapshot-id"] == head).unwrap().clone();
    let (id, sequence) = (head.as_i64().unwrap() / 2, metadata["last-sequence-number"].as_i64().unwrap() + 1);
    snapshot["parent-snapshot-id"] = head;
    snapshot["snapshot-id"] = json!(id);
    snapshot["sequence-number"] = json!(sequence);
    metadata["snapshots"].as_array_mut().unwrap().push(snapshot);
    metadata["refs"]["audit"] = json!({ "snapshot-id": id, "type": "branch" });
    metadata["last-sequence-number"] = json!(sequence);
}

/// Expires all snapshots of `iot.r` but the newest, without a refresh of its rollups.
async fn expire(dir: &Path) -> Table {
    let t = raw(dir).await;
    let t = t.set_properties(&[("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))]).await.unwrap();
    let o = MaintainOptions { rollups: RollupRefresh::Never, compact: false, retention: false, ..Default::default() };
    let t = t.maintain(o).await.unwrap().0;
    timelake::flush().await;
    t
}

/// Whether rollup `iot.r_<width>` answers a query for its buckets.
async fn used(dir: &Path, width: &str) -> bool {
    let sql = format!("SELECT time_bucket(INTERVAL '{}', time), count(*) FROM iot.r GROUP BY 1", interval(width));
    let plan = Session::new(open(dir)).sql(&sql).await.unwrap().into_optimized_plan().unwrap();
    plan.display_indent().to_string().contains(&format!("r_{width}"))
}

/// A rollup with rows that a rollback took out of the raw table isn't used until its next refresh, also when expiry has
/// removed the snapshots that show the rollback, whoever rolled back. A rollup refreshed after the rollback is.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_counts_after_its_snapshots_expired() {
    for (timelake, branch) in [(true, false), (false, false), (true, true), (false, true)] {
        let case = format!("rolled back by Timelake: {timelake}, with a branch: {branch}");
        let widths = ["1h", "1d"];
        let dir = lake_with_rollups("day", &widths).await;
        let dir = dir.path();
        let good = append(dir, today() - 2 * DAY, 60, 1.0).await.metadata().current_snapshot_id().unwrap();
        if branch {
            commit_metadata(dir, commit_to_a_branch).await;
        }
        let bad = append(dir, today() - 2 * DAY + 30 * MINUTE, 90, 100.0).await;
        for width in widths {
            refresh(dir, width).await;
        }
        if timelake {
            raw(dir).await.rollback(good).await.unwrap();
        } else {
            commit_metadata(dir, |metadata| roll_back_as_spark_does(metadata, good)).await;
        }
        if branch {
            commit_metadata(dir, commit_to_a_branch).await;
        }
        refresh(dir, "1d").await;
        for day in 0..2 {
            append(dir, today() - day * DAY, 60, 2.0).await;
        }
        let t = expire(dir).await;
        assert!(t.metadata().snapshot_by_id(good).is_none(), "{case}");
        let sequence = bad.metadata().current_snapshot().unwrap().sequence_number();
        assert!(t.contract().rolled_back.contains(sequence), "{:?}, {case}", t.contract().rolled_back);
        check_answers(dir, &case).await;
        assert_eq!((used(dir, "1h").await, used(dir, "1d").await), (false, true), "{case}");
        for width in widths {
            refresh(dir, width).await;
            assert_eq!(stored(dir, width).await, of_raw(&unrouted(dir).await, width).await, "{width}, {case}");
            assert!(used(dir, width).await, "{width}, {case}");
        }
        check_answers(dir, &case).await;
    }
}

/// A table that is rolled forward again has the snapshots back, so its rollups stay in use. Commits to a branch take none
/// out either.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_in_the_history_is_not_rolled_back() {
    let dir = lake_with_rollups("day", &["1d"]).await;
    let dir = dir.path();
    let first = append(dir, today() - DAY, 60, 1.0).await.metadata().current_snapshot_id().unwrap();
    commit_metadata(dir, commit_to_a_branch).await;
    let t = append(dir, today() - DAY + HOUR, 60, 2.0).await;
    let second = t.metadata().current_snapshot().unwrap();
    let taken_out = |t: &Table| t.contract().rolled_back.contains(second.sequence_number());
    refresh(dir, "1d").await;
    let t = raw(dir).await.rollback(first).await.unwrap();
    assert!(taken_out(&t));
    let t = t.rollback(second.snapshot_id()).await.unwrap();
    assert!(!taken_out(&t));
    commit_metadata(dir, commit_to_a_branch).await;
    append(dir, today(), 60, 3.0).await;
    let t = expire(dir).await;
    assert!(t.metadata().snapshot_by_id(second.snapshot_id()).is_none() && !taken_out(&t));
    assert!(used(dir, "1d").await);
    check_answers(dir, "rolled forward").await;
}

/// Rows that come back for time that retention dropped answer queries on the raw table. The rollup keeps the buckets it
/// has, and doesn't take new ones there, also when the retention is gone.
#[tokio::test(flavor = "multi_thread")]
async fn rows_that_come_back_are_left_to_the_raw_table() {
    let dir = lake_with_rollups("day", &["1h", "1d"]).await;
    let dir = dir.path();
    let t = append(dir, today() - 60 * DAY, 24 * 60, 1.0).await;
    set_retention(&t, Some("30d")).await;
    maintain(dir).await;
    let before = stored(dir, "1h").await;
    assert_eq!(before.len(), 48);
    let t = set_retention(&raw(dir).await, None).await;
    assert_eq!(t.files().await.unwrap().len(), 0);
    append(dir, today() - 60 * DAY, 30, 7.0).await;
    append(dir, today() - 62 * DAY, 24 * 60, 8.0).await;
    let report = maintain(dir).await;
    assert_eq!(report.rollup_rows_skipped, 2 * 2 * (30 + 24 * 60), "for both rollups: {report:?}");
    assert_eq!(stored(dir, "1h").await, before);
    assert_eq!(scalar_i64(&unrouted(dir).await, "SELECT count(*) FROM iot.r").await, 2 * (30 + 24 * 60));
    check_answers(dir, "backfilled").await;
}

/// Tables that an earlier release dropped rows of, which kept no record of it: queries are right at once, with one late
/// row in the dropped time as well, and a refresh doesn't replace a bucket.
#[tokio::test(flavor = "multi_thread")]
async fn what_an_earlier_release_dropped_is_found_in_the_files() {
    for (late, chunk) in [(None, "day"), (Some(64), "day"), (Some(57), "day"), (None, "month")] {
        let dir = lake_with_rollups(chunk, &["1h", "1d", "7d"]).await;
        let dir = dir.path();
        append(dir, today() - 100 * DAY, 60 * 24 * 60, 1.0).await;
        let t = append(dir, today() - 2 * DAY, 60, 2.0).await;
        set_retention(&t, Some("50d")).await;
        assert!(maintain(dir).await.partitions_dropped > 0);
        without_record(dir);
        let t = set_retention(&raw(dir).await, Some("3650d")).await;
        assert_eq!(t.contract().dropped_before, None);
        let before = stored(dir, "1h").await;
        let case = format!("chunks of a {chunk}, late: {late:?}");
        check_answers(dir, &case).await;
        if let Some(day) = late {
            append(dir, today() - day * DAY + 5 * HOUR, 1, 9.0).await;
            check_answers(dir, &case).await;
            set_retention(&raw(dir).await, Some("50d")).await;
            maintain(dir).await;
            check_answers(dir, &case).await;
            assert_eq!(stored(dir, "1h").await, before, "{case}");
        }
    }
}

/// A rollback of the raw table takes the buckets of the rows it takes away out of a rollup, and leaves what retention
/// dropped: recorded, or found in the files where an earlier release dropped it.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_of_the_raw_table_leaves_rollups_their_history() {
    for (recorded, compacted) in [(true, false), (true, true), (false, true)] {
        let case = format!("recorded: {recorded}, compacted: {compacted}");
        let widths = ["1h", "7d"];
        let dir = lake_with_rollups("day", &widths).await;
        let dir = dir.path();
        for day in 0..20 {
            append(dir, today() - day * DAY, 60, 1.0 + day as f64).await;
            for width in widths {
                refresh(dir, width).await;
            }
        }
        set_retention(&raw(dir).await, Some("10d")).await;
        assert_eq!(maintain(dir).await.partitions_dropped, 9, "{case}");
        if compacted {
            for width in widths {
                let rollup = open(dir).table(&format!("iot.r_{width}")).await.unwrap();
                rollup.maintain(MaintainOptions::default()).await.unwrap();
            }
        }
        if !recorded {
            without_record(dir);
        }
        let good = raw(dir).await;
        let mut want = vec![];
        for width in widths {
            want.push((stored(dir, width).await, latest(dir, width).await));
        }

        // Wrong readings, in buckets that are there and in new ones, which the rollups take.
        append(dir, today() - 2 * DAY + 30 * MINUTE, 90, 100.0).await;
        append(dir, today() + DAY, 60, 100.0).await;
        for (width, (stored_before, _)) in widths.iter().zip(&want) {
            refresh(dir, width).await;
            assert_ne!(stored(dir, width).await, *stored_before, "{case}");
        }
        raw(dir).await.rollback(good.metadata().current_snapshot_id().unwrap()).await.unwrap();
        check_answers(dir, &format!("rolled back, {case}")).await;
        for (width, (stored_before, latest_before)) in widths.iter().zip(&want) {
            refresh(dir, width).await;
            assert_eq!(stored(dir, width).await, *stored_before, "buckets of {width}, {case}");
            assert_eq!(latest(dir, width).await, *latest_before, "newest buckets of {width}, {case}");
            check_answers(dir, &format!("{width} refreshed, {case}")).await;
        }
    }
}

/// On a table without a record, a bucket of a time that the raw table has no partition for can be of the rows that a
/// rollback took away, and isn't kept as one that retention dropped.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_takes_old_readings_out_of_rollups() {
    let dir = lake_with_rollups("day", &["1h"]).await;
    let dir = dir.path();
    let good = append(dir, today() - 2 * DAY, 60, 1.0).await;
    refresh(dir, "1h").await;
    let want = stored(dir, "1h").await;
    append(dir, today() - 50 * DAY, 60, 100.0).await;
    refresh(dir, "1h").await;
    assert_ne!(stored(dir, "1h").await, want);
    without_record(dir);
    raw(dir).await.rollback(good.metadata().current_snapshot_id().unwrap()).await.unwrap();
    refresh(dir, "1h").await;
    assert_eq!(stored(dir, "1h").await, want);
    assert_eq!(raw(dir).await.contract().dropped_before, None);
    check_answers(dir, "old readings rolled back").await;
}

/// A table is rolled back, and forward again to a snapshot whose ancestors have expired: the record of what was rolled back
/// has them still. A rollup that reflects one of them is computed again without need, and keeps what retention dropped.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_is_taken_for_rolled_back_keeps_its_history() {
    let dir = lake_with_rollups("day", &["1h"]).await;
    let dir = dir.path();
    for day in 0..20 {
        append(dir, today() - day * DAY, 60, 1.0 + day as f64).await;
    }
    refresh(dir, "1h").await;
    let mut want = stored(dir, "1h").await;
    set_retention(&raw(dir).await, Some("10d")).await;
    assert_eq!(maintain(dir).await.partitions_dropped, 9);
    let first = raw(dir).await.metadata().current_snapshot_id().unwrap();
    append(dir, today() + DAY, 60, 2.0).await;
    refresh(dir, "1h").await;
    let last = append(dir, today() + DAY + HOUR, 60, 3.0).await.metadata().current_snapshot_id().unwrap();
    commit_metadata(dir, |m| m["refs"]["keep"] = json!({ "snapshot-id": last, "type": "tag" })).await;

    raw(dir).await.rollback(first).await.unwrap();
    expire(dir).await;
    raw(dir).await.rollback(last).await.unwrap();
    assert!(!used(dir, "1h").await);
    refresh(dir, "1h").await;
    want.extend(of_raw(&unrouted(dir).await, "1h").await);
    assert_eq!(stored(dir, "1h").await, want);
    assert!(used(dir, "1h").await);
    check_answers(dir, "rolled forward").await;
}

/// The newest bucket of each device in rollup `iot.r_<width>`, as its last-value index has it.
async fn latest(dir: &Path, width: &str) -> Buckets {
    let s = Session::new(open(dir));
    let name = format!("iot.r_{width}");
    assert!(s.lake().table(&name).await.unwrap().last_value_index().is_some(), "{name}");
    let newest = s.latest(&*name).await.unwrap().select_columns(&["bucket", "device", "total", "n"]).unwrap();
    gather(&newest.collect().await.unwrap(), &name)
}

/// An earlier release dropped days, and the retention was made longer or removed since. A late reading of one device
/// for one of these days changes no bucket, and queries don't count what the rollup still has of the other device: on
/// the last of the days once a maintenance has recorded it, and on the others at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_reading_of_one_device_leaves_what_an_earlier_release_dropped() {
    for (longer, recorded) in [(Some("3650d"), true), (Some("3650d"), false), (None, true), (None, false)] {
        let dir = lake_with_rollups("day", &["1h", "1d"]).await;
        let dir = dir.path();
        append(dir, today() - 60 * DAY, 5 * 24 * 60, 1.0).await;
        let t = append(dir, today() - 2 * DAY, 60, 2.0).await;
        set_retention(&t, Some("57d")).await;
        assert_eq!(maintain(dir).await.partitions_dropped, 3);
        without_record(dir);
        set_retention(&raw(dir).await, longer).await;
        let case = format!("retention {longer:?}, recorded: {recorded}");
        if recorded {
            maintain(dir).await;
            assert_eq!(raw(dir).await.contract().dropped_before, Some(today() - 57 * DAY), "{case}");
        }
        let before = stored(dir, "1h").await;
        let day = today() - if recorded { 58 } else { 59 } * DAY;
        let late = batch(day + 5 * HOUR, 1, MINUTE, 1, |_, _| 9.0);
        raw(dir).await.append(&[late], no_maintenance()).await.unwrap();
        check_answers(dir, &case).await;
        assert_eq!(maintain(dir).await.rollup_rows_skipped, 2, "once for each rollup, {case}");
        assert_eq!(raw(dir).await.contract().dropped_before, Some(today() - 57 * DAY), "{case}");
        check_answers(dir, &case).await;
        assert_eq!(stored(dir, "1h").await, before, "{case}");
    }
}

/// The first drop of this release, of a partition older than those an earlier one dropped, doesn't hide these.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_drop_records_what_an_earlier_release_dropped_after_it() {
    let dir = lake_with_rollups("day", &["1h"]).await;
    let dir = dir.path();
    append(dir, today() - 60 * DAY, 5 * 24 * 60, 1.0).await;
    let t = append(dir, today() - 2 * DAY, 60, 2.0).await;
    set_retention(&t, Some("57d")).await;
    assert_eq!(maintain(dir).await.partitions_dropped, 3);
    without_record(dir);
    set_retention(&raw(dir).await, Some("90d")).await;
    append(dir, today() - 100 * DAY, 60, 3.0).await;
    assert_eq!(maintain(dir).await.partitions_dropped, 1);
    assert_eq!(raw(dir).await.contract().dropped_before, Some(today() - 57 * DAY));
    check_answers(dir, "a partition older than the retention").await;
}

/// Compaction leaves partitions past the retention as they are: they are about to be dropped.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_leaves_partitions_past_the_retention() {
    let dir = lake_with_rollups("day", &[]).await;
    let dir = dir.path();
    for age in [60, 60, 2, 2] {
        append(dir, today() - age * DAY, 60, 1.0).await;
    }
    set_retention(&raw(dir).await, Some("30d")).await;
    let compaction = || MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
    for (retention, rewritten) in [(Some("30d"), 2), (Some("30d"), 0), (Some("90d"), 2), (None, 0)] {
        let t = set_retention(&raw(dir).await, retention).await;
        let (_, report) = t.maintain(compaction()).await.unwrap();
        timelake::flush().await;
        assert_eq!((report.files_rewritten, report.more_to_compact), (rewritten, false), "{retention:?}: {report:?}");
    }
}

/// Appends, late rows, backfills, retentions that come and go, and maintenance by processes with old versions, in any
/// order.
#[tokio::test(flavor = "multi_thread")]
async fn rollups_and_retention_agree_in_any_order() {
    let runs = (0..8u64).map(|seed| tokio::spawn(any_order(seed)));
    for run in futures::future::join_all(runs).await {
        run.unwrap();
    }
}

async fn any_order(seed: u64) {
    let mut rng = SeededRng::new(seed);
    let mut pick = move |n: u64| usize::try_from(rng.next_u64() % n).unwrap();
    let chunk = ["day", "day", "month"][pick(3)];
    let widths = ["1h", "1d", "7d"];
    let dir = lake_with_rollups(chunk, &widths).await;
    let dir = dir.path();
    let mut old = raw(dir).await;
    let mut want: BTreeMap<&str, Buckets> = widths.iter().map(|w| (*w, Buckets::new())).collect();
    let mut case = format!("seed {seed}, chunks of a {chunk}");
    for _ in 0..12 {
        let step = pick(10);
        let value = f64::from(u8::try_from(pick(100)).unwrap());
        let hours_ago = |hours: usize| today() - i64::try_from(hours).unwrap() * HOUR;
        let what = match step {
            0..=1 => {
                append(dir, hours_ago(pick(72)), 90, value).await;
                "\nnew rows".to_string()
            }
            2..=4 => {
                let (hours, n) = (pick(90 * 24), [1, 90, 3 * 24 * 60][pick(3)]);
                append(dir, hours_ago(hours), n, value).await;
                format!("\n{n} minutes of rows from {hours} hours ago")
            }
            5..=6 => {
                let retention = [None, Some("8d"), Some("30d"), Some("60d")][pick(4)];
                let handle = if pick(2) == 0 { old.clone() } else { raw(dir).await };
                set_retention(&handle, retention).await;
                format!("\nretention {retention:?} on v{}", handle.version())
            }
            _ => {
                let current = raw(dir).await;
                let from = current.contract().dropped_before.unwrap_or(i64::MIN);
                let s = unrouted(dir).await;
                for width in widths {
                    // Computed before retention runs, but for buckets that lost rows earlier.
                    let computed = of_raw(&s, width).await.into_iter().filter(|((bucket, _), _)| *bucket >= from);
                    want.get_mut(width).unwrap().extend(computed);
                }
                let handle = if pick(3) == 0 { old.clone() } else { current };
                let (_, report) = handle.maintain(MaintainOptions::default()).await.unwrap();
                timelake::flush().await;
                for width in widths {
                    refresh(dir, width).await;
                }
                format!("\nmaintenance of v{} dropped {}", handle.version(), report.partitions_dropped)
            }
        };
        case.push_str(&what);
        if pick(3) == 0 {
            old = raw(dir).await;
        }
        check_answers(dir, &case).await;
        if step >= 7 {
            for width in widths {
                assert_eq!(stored(dir, width).await, want[width], "the rollup of {width}, {case}");
            }
        }
    }
}
