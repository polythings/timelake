//! Tests of rollups whose raw table lost rows that another program deleted or overwrote (spec 27): queries on the raw
//! table never use a bucket with such rows, and the next refresh gives each bucket the rows that are left.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow::array::{AsArray, BooleanArray};
use arrow::datatypes::{Int32Type, TimestampMicrosecondType};
use arrow::record_batch::RecordBatch;
use datafusion::assert_batches_eq;
use iceberg::spec::{DataContentType, DataFileBuilder, ManifestListWriter, ManifestWriterBuilder, PartitionSpec};
use lakekit_core::{Rng, SeededRng};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};
use timelake_format::layout;

use super::levels::refresh_while_rows_come;
use super::meanwhile::without_field_ids;
use super::taken::tests::refreshed_rollups;
use super::tests::{
    DAY, WIDTHS, before_retention, check_answers, completes_after_any, create_rollup, day_number, days, days_ago,
    maintain, maintain_with, stored, without_record,
};
use super::*;
use crate::commit::{Change, commit};
use crate::storage::Uploads;
use crate::testing::{
    AnotherToday, FaultyStore, Op, answer, append_without_index, batch, change_metadata, faulty_lake, made_once,
    no_maintenance, opts, reopen, schema,
};
use crate::{AppendOptions, MaintainOptions, MaintainReport, Session, TableOptions};

pub(super) const HOUR: i64 = DAY / 24;

/// Time, device, and value.
type Reading = (i64, i32, f64);

/// Table `iot.r` with a reading an hour of the devices 1 and 2 for each of the days `ages`, and each of [`WIDTHS`],
/// which have them all. A file has the readings of one day and one device.
pub(super) async fn refreshed(ages: &[i64]) -> Arc<FaultyStore> {
    made_once(format!("refreshed {ages:?}"), Box::pin(make_refreshed(ages))).await
}

async fn make_refreshed(ages: &[i64]) -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    let o = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
    let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let s = Session::new(lake);
    for (name, width) in WIDTHS {
        answer(&s, &create_rollup(name, width)).await.unwrap();
    }
    for device in [1, 2] {
        let hours = ages.iter().flat_map(|age| (0..24).map(move |hour| (days_ago(*age) + hour * HOUR, device, 1.0)));
        t = t.append(&[batch(&hours.collect::<Vec<_>>())], no_maintenance()).await.unwrap().0;
    }
    crate::flush().await;
    refresh_only(&store).await;
    store
}

/// Refreshes the rollups. The files of `iot.r` stay as they are.
pub(super) async fn refresh_only(store: &Arc<FaultyStore>) -> MaintainReport {
    let o = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
    maintain_with(store, o).await.unwrap()
}

/// Another program takes the readings that `gone` picks out of `iot.r`, and adds `new` ones, in one commit. Files that
/// lose some of their rows are written again, as Iceberg's libraries do it.
pub(super) async fn change_rows(store: &Arc<FaultyStore>, gone: impl Fn(i64, i32) -> bool, new: &[Reading]) {
    let t = reopen(store).table("iot.r").await.unwrap();
    let uploads = Uploads::default();
    let (mut removed, mut added) = (vec![], vec![]);
    for f in t.files().await.unwrap().iter() {
        let bytes = t.lake().storage().read(f.data_file.file_path()).await.unwrap();
        let mut kept = vec![];
        let mut all = true;
        for rows in ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().build().unwrap() {
            let rows = rows.unwrap();
            let times = rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>();
            let devices = rows.column_by_name("device").unwrap().as_primitive::<Int32Type>();
            let stays: BooleanArray =
                times.values().iter().zip(devices.values()).map(|(t, d)| Some(!gone(*t, *d))).collect();
            all &= stays.true_count() == stays.len();
            kept.push(arrow::compute::filter_record_batch(&rows, &stays).unwrap());
        }
        if !all {
            removed.push(f.clone());
            kept.retain(|rows| rows.num_rows() > 0);
            if !kept.is_empty() {
                added.extend(t.write_files(&kept, &uploads).await.unwrap().0);
            }
        }
    }
    if !new.is_empty() {
        added.extend(t.write_files(&[batch(new)], &uploads).await.unwrap().0);
    }
    assert!(!removed.is_empty());
    let change = if added.is_empty() {
        Change::Delete { removed, lvi_cutoff: None, dropped_before: None }
    } else {
        Change::Overwrite { removed, added, latest: None }
    };
    let (t, _) = commit(&t, change, HashMap::new(), uploads).await.unwrap();
    by_another_program(&t, |_| ()).await;
}

/// Makes the newest snapshot of `table` one that another program has committed, and changes the metadata as `also`
/// says.
pub(super) async fn by_another_program(table: &Table, also: impl FnOnce(&mut Value)) {
    change_metadata(table, |metadata| {
        let current = metadata["current-snapshot-id"].clone();
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        let newest = snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap();
        newest["summary"].as_object_mut().unwrap().retain(|key, _| !key.starts_with("timelake."));
        also(metadata);
    })
    .await;
    crate::flush().await;
}

/// What another program leaves of the name of a snapshot's parent once that has expired.
#[derive(Clone, Copy, Debug)]
pub(super) enum Parent {
    Named,
    /// As PyIceberg does it.
    Unnamed,
}

const PARENTS: [Parent; 2] = [Parent::Named, Parent::Unnamed];

/// Another program expires all snapshots of `iot.r` but the current one, and takes them out of the log.
pub(super) async fn expired_by_others(store: &Arc<FaultyStore>, parent: Parent) {
    let t = reopen(store).table("iot.r").await.unwrap();
    change_metadata(&t, |metadata| {
        let current = metadata["current-snapshot-id"].clone();
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        snapshots.retain(|s| s["snapshot-id"] == current);
        if matches!(parent, Parent::Unnamed) {
            snapshots[0].as_object_mut().unwrap().remove("parent-snapshot-id");
        }
        metadata["snapshot-log"].as_array_mut().unwrap().retain(|entry| entry["snapshot-id"] == current);
    })
    .await;
    crate::flush().await;
}

/// Timelake expires all snapshots of `iot.r` but the current one, and doesn't refresh the rollups.
pub(super) async fn expired_by_timelake(store: &Arc<FaultyStore>) {
    let t = reopen(store).table("iot.r").await.unwrap();
    t.set_properties(&[("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))]).await.unwrap();
    crate::flush().await;
    let o = MaintainOptions { rollups: RollupRefresh::Never, compact: false, ..MaintainOptions::default() };
    assert!(maintain_with(store, o).await.unwrap().snapshots_expired > 0);
    let t = reopen(store).table("iot.r").await.unwrap();
    assert_eq!(t.metadata().snapshots().count(), 1);
}

/// Another program appends a reading of today, which no bucket had.
pub(super) async fn append_one(store: &Arc<FaultyStore>) {
    let t = reopen(store).table("iot.r").await.unwrap();
    append_without_index(&t, &[batch(&[(days_ago(0) + HOUR / 2, 3, 1.0)])]).await;
    crate::flush().await;
}

/// What rollup `iot.<name>` has if it is created now: the buckets of the rows of `iot.r`.
pub(super) async fn created_now(store: &Arc<FaultyStore>, name: &str) -> String {
    let (_, width) = WIDTHS.iter().find(|(n, _)| *n == name).unwrap();
    buckets_now(store, width).await
}

/// The same if its buckets are of `width`.
pub(super) async fn buckets_now(store: &Arc<FaultyStore>, width: &str) -> String {
    let s = Session::new(reopen(store));
    s.sql("SET timelake.rollup_routing = false").await.unwrap();
    let sql = format!(
        "SELECT time_bucket(INTERVAL '{width}', time) AS bucket, device, sum(value) AS total, count(*) AS n FROM iot.r
         GROUP BY 1, 2 ORDER BY 1, 2"
    );
    answer(&s, &sql).await.unwrap()
}

/// Each of [`WIDTHS`] has what it would have if it was created now.
pub(super) async fn check_buckets(store: &Arc<FaultyStore>, case: &str) {
    for (name, _) in WIDTHS {
        assert_eq!(stored(store, name).await, created_now(store, name).await, "{name}, {case}");
    }
}

/// Why queries on `iot.r` don't use its rollups, as `EXPLAIN` has it.
pub(super) async fn unused(store: &Arc<FaultyStore>) -> Vec<String> {
    let s = Session::new(reopen(store));
    let sql = "EXPLAIN SELECT time_bucket(INTERVAL '1 day', time) AS b, count(*) FROM iot.r GROUP BY b";
    let mut out = vec![];
    for rows in s.sql(sql).await.unwrap().collect().await.unwrap() {
        let (kinds, plans) = (rows.column(0).as_string::<i32>(), rows.column(1).as_string::<i32>());
        let notes = kinds.iter().zip(plans).filter(|(kind, _)| *kind == Some("unused_rollups"));
        out.extend(notes.flat_map(|(_, plan)| plan.unwrap().lines()).map(String::from));
    }
    out
}

/// Whether a query on `iot.r` for days reads its rows, instead of a rollup's.
async fn reads_raw_rows(store: &Arc<FaultyStore>) -> bool {
    let store = store.fork();
    let s = Session::new(reopen(&store));
    answer(&s, "SELECT time_bucket(INTERVAL '1 day', time) AS b, count(*) FROM iot.r GROUP BY b").await.unwrap();
    store.read().iter().any(|path| path.contains("iot/r/data"))
}

/// What another program did: the readings it took out, and those it added.
struct Edit {
    what: &'static str,
    gone: fn(i64, i32) -> bool,
    /// The day (as an age), the hour, and the value of new readings of device 1.
    new: &'static [(i64, i64, f64)],
}

impl Edit {
    async fn make(&self, store: &Arc<FaultyStore>) {
        let new: Vec<_> = self.new.iter().map(|(age, hour, v)| (days_ago(*age) + hour * HOUR, 1, *v)).collect();
        change_rows(store, self.gone, &new).await;
    }
}

pub(super) fn of_day(time: i64, age: i64) -> bool {
    (days_ago(age)..days_ago(age) + DAY).contains(&time)
}

const EDITS: [Edit; 7] = [
    Edit { what: "a day of a device, which has its own file", gone: |t, d| d == 1 && of_day(t, 11), new: &[] },
    Edit { what: "a day", gone: |t, _| of_day(t, 11), new: &[] },
    Edit {
        what: "the hours before and after a midnight",
        gone: |t, d| d == 1 && (days_ago(10) - 3 * HOUR..days_ago(10) + 5 * HOUR).contains(&t),
        new: &[],
    },
    Edit { what: "a new value", gone: |t, d| d == 1 && t == days_ago(11) + 5 * HOUR, new: &[(11, 5, 7.0)] },
    Edit { what: "a later time", gone: |t, d| d == 1 && t == days_ago(11) + 5 * HOUR, new: &[(9, 3, 1.0)] },
    Edit { what: "the newest rows", gone: |t, _| of_day(t, 0), new: &[] },
    Edit { what: "all rows", gone: |_, _| true, new: &[] },
];

/// Rows that another program deletes or overwrites are in no answer to a query on the raw table from then on. The next
/// refresh takes them out of the buckets, whether the snapshot is still there or Timelake has expired it.
#[tokio::test]
async fn buckets_lose_the_rows_that_another_program_deletes() {
    // How many rows are computed depends on whether the days are in one week or two. Here a week ends between the days 11
    // and 10.
    let _today = AnotherToday::of_a_week(3);
    assert_eq!(days_ago(10).rem_euclid(7 * DAY), 0);
    for (i, edit) in EDITS.iter().enumerate() {
        let by_time = rows_computed_after(edit, RefreshBy::Time, false).await;
        let what = edit.what;
        assert_eq!(
            rows_computed_after(edit, RefreshBy::Time, true).await,
            by_time,
            "{what}: expiry writes down the time"
        );
        // It writes down no series, so all of them are computed for the time that changed.
        assert_eq!(rows_computed_after(edit, RefreshBy::Auto, true).await, by_time, "{what}: expired, by series");
        // The first three delete readings from files that have a day of them. `auto` computes the whole time then.
        let deletes = i == 2;
        if deletes {
            assert_eq!(rows_computed_after(edit, RefreshBy::Auto, false).await, by_time, "{what}: a delete");
        }
        let by = if deletes { RefreshBy::Series } else { RefreshBy::Auto };
        let by_series = rows_computed_after(edit, by, false).await;
        // The others change a quarter of the readings of their time or more, or leave none.
        if (2..5).contains(&i) {
            assert!(by_series * 3 < by_time, "{what}: {by_series} and {by_time}");
        } else {
            assert_eq!(by_series, by_time, "{what}: by series");
        }
    }
}

/// Checks the rollups before and after the refresh that follows `edit`. Gives how many rows it computed.
async fn rows_computed_after(edit: &Edit, by: RefreshBy, expired: bool) -> u64 {
    let case = format!("{}, expired: {expired}, by {by}", edit.what);
    let store = refreshed(&[12, 11, 10, 0]).await;
    let by = by.to_string();
    for (name, _) in WIDTHS {
        let rollup = reopen(&store).table(&format!("iot.{name}")).await.unwrap();
        rollup.set_properties(&[("rollup-refresh-by", Some(by.as_str()))]).await.unwrap();
    }
    crate::flush().await;
    assert!(!reads_raw_rows(&store).await && unused(&store).await.is_empty(), "{case}");
    edit.make(&store).await;
    append_one(&store).await;
    if expired {
        expired_by_timelake(&store).await;
    }
    check_answers(&store, &case).await;
    let why = unused(&store).await;
    assert_eq!(why.len(), 3, "{case}: {why:?}");
    assert!(why.iter().all(|w| w.contains("rows of iot.r were deleted or overwritten")), "{case}: {why:?}");
    let day = reopen(&store).table("iot.r_day").await.unwrap().info().await.unwrap().rollup.unwrap();
    assert!(day.problem.is_some_and(|p| p.contains("Its next refresh")), "{case}");

    let report = refresh_only(&store).await;
    assert_eq!((report.rollups_refreshed, report.partitions_taken_for_dropped.len()), (3, 0), "{case}");
    check_buckets(&store, &case).await;
    assert_eq!(unused(&store).await, Vec::<String>::new(), "{case}");
    assert!(!reads_raw_rows(&store).await, "{case}");
    check_answers(&store, &case).await;
    let day = reopen(&store).table("iot.r_day").await.unwrap();
    assert!(day.last_value_index().is_some(), "{case}");
    assert_eq!(refresh_only(&store).await.rollups_refreshed, 0, "{case}");
    report.rollup_rows
}

/// Another program expired snapshots, so nothing tells what they changed: all buckets are computed again. A table that
/// had no record yet is one from an earlier release. There, the buckets that count more or fewer rows than the table
/// has are. If the table has no rows left before some time, retention can have dropped them, and those buckets stay.
#[tokio::test]
async fn a_gap_in_the_record_is_not_taken_for_no_change() {
    let cases = EDITS.iter().flat_map(|edit| [(true, edit), (false, edit)]);
    for (parent, (recorded, edit)) in cases.flat_map(|case| PARENTS.map(|parent| (parent, case))) {
        let case = format!("{}, recorded: {recorded}, {parent:?}", edit.what);
        // Without a record, the first partition or bucket that lacks rows counts as dropped. So the first one of each
        // rollup has all of its rows.
        let store = refreshed(if recorded { &[12, 11, 10, 0] } else { &[20, 12, 11, 10, 0] }).await;
        if recorded {
            append_one(&store).await;
        } else {
            without_record(&store).await;
        }
        edit.make(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        append_without_index(&t, &[batch(&[(days_ago(0) + 3 * HOUR / 2, 3, 1.0)])]).await;
        crate::flush().await;
        expired_by_others(&store, parent).await;
        if recorded {
            check_answers(&store, &case).await;
            assert_eq!(unused(&store).await.len(), 3, "{case}");
        }
        let report = refresh_only(&store).await;
        if edit.what == "all rows" {
            assert_eq!(report.partitions_taken_for_dropped.len(), usize::from(recorded), "{case}");
            check_answers(&store, &case).await;
        } else if recorded || edit.what != "a new value" {
            // Counts can't tell of a new value.
            check_buckets(&store, &case).await;
            check_answers(&store, &case).await;
        }
        // The next expiry leaves no gap.
        append_one(&store).await;
        expired_by_timelake(&store).await;
        assert_eq!(unused(&store).await, Vec::<String>::new(), "{case}");
        assert_eq!(refresh_only(&store).await.partitions_taken_for_dropped, Vec::<String>::new(), "{case}");
    }
}

/// Another program deletes rows, and expires that snapshot. Then Timelake expires the one after it, before the rollups
/// are refreshed. Its record keeps the gap.
#[tokio::test]
async fn a_gap_stays_when_timelake_expires_the_next_snapshot() {
    for (recorded, parent) in PARENTS.iter().flat_map(|parent| [(true, *parent), (false, *parent)]) {
        let case = format!("recorded: {recorded}, {parent:?}");
        let store = refreshed(&[12, 11, 10, 0]).await;
        append_one(&store).await;
        if recorded {
            // The record ends with a snapshot then.
            expired_by_timelake(&store).await;
            append_one(&store).await;
            refresh_only(&store).await;
        }
        change_rows(&store, |t, d| d == 1 && of_day(t, 11), &[]).await;
        append_one(&store).await;
        expired_by_others(&store, parent).await;
        check_answers(&store, &case).await;
        append_one(&store).await;
        append_one(&store).await;
        expired_by_timelake(&store).await;
        check_answers(&store, &case).await;
        refresh_only(&store).await;
        check_buckets(&store, &case).await;
        check_answers(&store, &case).await;
    }
}

/// How Timelake expires snapshots of `iot.r` without a refresh of the rollups.
#[derive(Clone, Copy, Debug)]
enum Expiry {
    /// `timelake maintain --no-rollups`.
    Maintenance,
    SharedWriter,
    /// Maintenance after an append, which refreshes no rollup whose interval hasn't passed.
    Appends(&'static str),
}

impl Expiry {
    async fn run(self, store: &Arc<FaultyStore>) {
        let interval = match self {
            Self::Maintenance => return expired_by_timelake(store).await,
            Self::SharedWriter => "off",
            Self::Appends(interval) => interval,
        };
        for (name, _) in WIDTHS {
            let rollup = reopen(store).table(&format!("iot.{name}")).await.unwrap();
            rollup.set_properties(&[("rollup-refresh-interval", Some(interval))]).await.unwrap();
        }
        let raw = async || reopen(store).table("iot.r").await.unwrap();
        raw().await.set_properties(&[("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))]).await.unwrap();
        crate::flush().await;
        if matches!(self, Self::SharedWriter) {
            super::meanwhile::run(Arc::clone(store), true).await.unwrap();
        }
        for i in 1.. {
            let there = raw().await.metadata().snapshots().count();
            if there == 1 {
                break;
            }
            assert!(i < 60, "{self:?}: {there} snapshots");
            let o = AppendOptions { maintain: Some(true), ..AppendOptions::default() };
            raw().await.append(&[batch(&[(days_ago(0) + HOUR + i, 3, 1.0)])], o).await.unwrap();
            crate::flush().await;
        }
    }
}

/// Another program writes readings again with another value, which no count tells of, and expires that snapshot. Then
/// Timelake expires the next one, in each of the ways that there are. The rollups aren't used until a refresh has
/// computed all buckets again.
#[tokio::test(flavor = "multi_thread")]
async fn all_buckets_are_computed_again_after_an_expiry_by_another_program() {
    for expiry in [Expiry::Maintenance, Expiry::SharedWriter, Expiry::Appends("off"), Expiry::Appends("1h")] {
        let case = format!("{expiry:?}");
        let store = refreshed(&[12, 11, 0]).await;
        let again = [12, 11].map(|age| days_ago(age) + 5 * HOUR);
        change_rows(&store, |t, d| d == 1 && again.contains(&t), &again.map(|t| (t, 1, 7.0))).await;
        append_one(&store).await;
        expired_by_others(&store, Parent::Unnamed).await;
        append_one(&store).await;
        append_one(&store).await;
        expiry.run(&store).await;
        assert_eq!(unused(&store).await.len(), 3, "{case}");
        check_answers(&store, &case).await;
        assert_eq!(refresh_only(&store).await.partitions_taken_for_dropped, Vec::<String>::new(), "{case}");
        check_buckets(&store, &case).await;
        assert_eq!(unused(&store).await, Vec::<String>::new(), "{case}");
    }
}

/// Another program goes back to an older version, and expires the later snapshots. The rollups have rows of those. Then
/// Timelake expires the next one before they are refreshed.
#[tokio::test]
async fn a_rollback_whose_snapshots_have_expired_is_a_gap() {
    for (expired, parent) in PARENTS.iter().flat_map(|parent| [(false, *parent), (true, *parent)]) {
        let case = format!("expired by Timelake: {expired}, {parent:?}");
        let store = refreshed(&[12, 11, 10, 0]).await;
        append_one(&store).await;
        expired_by_timelake(&store).await;
        let raw = reopen(&store).table("iot.r").await.unwrap();
        let first = raw.current_snapshot().unwrap().snapshot_id();
        let rows: Vec<Reading> = (0..24).map(|hour| (days_ago(11) + hour * HOUR, 3, 5.0)).collect();
        append_without_index(&raw, &[batch(&rows)]).await;
        crate::flush().await;
        refresh_only(&store).await;
        let raw = reopen(&store).table("iot.r").await.unwrap();
        change_metadata(&raw, |metadata| {
            metadata["current-snapshot-id"] = json!(first);
            metadata["refs"]["main"]["snapshot-id"] = json!(first);
        })
        .await;
        crate::flush().await;
        append_one(&store).await;
        expired_by_others(&store, parent).await;
        check_answers(&store, &case).await;
        if expired {
            append_one(&store).await;
            expired_by_timelake(&store).await;
            check_answers(&store, &case).await;
        }
        refresh_only(&store).await;
        check_buckets(&store, &case).await;
        check_answers(&store, &case).await;
    }
}

/// Counts also tell which buckets have deleted rows if buckets begin and end inside of days. With 16 hours, a day has
/// as many rows left as the only bucket counts that begins in it. With 36 hours, the day has none left, and its bucket
/// begins on the day before.
#[tokio::test]
async fn counts_tell_of_deleted_rows_in_buckets_that_end_inside_a_day() {
    for (width, hours, after, gone) in [("16 hours", 16, 1, 8), ("36 hours", 36, 2, 0)] {
        let first = (10..20).find(|age| days_ago(*age).rem_euclid(hours * HOUR) == 0).unwrap();
        let ages = [first + 6, first, first - 1, first - 2, 0];
        let rows = [1, 10].map(|hour| days(&ages, hour * 60, &[1, 2]));
        let store = refreshed_rollups(&[("r_wide", width)], &rows).await;
        without_record(&store).await;
        let day = days_ago(first - after);
        change_rows(&store, |t, _| (day + gone * HOUR..day + DAY).contains(&t), &[]).await;
        append_one(&store).await;
        expired_by_others(&store, Parent::Named).await;
        assert_eq!(refresh_only(&store).await.partitions_taken_for_dropped, Vec::<String>::new(), "{width}");
        assert_eq!(stored(&store, "r_wide").await, buckets_now(&store, width).await, "{width}");
    }
}

/// Timelake 0.7.0 refreshes a rollup after a deletion as if there had been none. It writes no field ids, so the next
/// refresh of this version looks at all changes that the table still tells of.
#[tokio::test]
async fn a_refresh_by_an_earlier_release_is_checked() {
    for (expired, edit) in EDITS.iter().flat_map(|edit| [(false, edit), (true, edit)]) {
        let case = format!("{}, expired: {expired}", edit.what);
        let store = refreshed(&[12, 11, 10, 0]).await;
        edit.make(&store).await;
        append_one(&store).await;
        if expired {
            expired_by_timelake(&store).await;
        }
        let raw = reopen(&store).table("iot.r").await.unwrap();
        let newest = raw.current_snapshot().unwrap();
        for (name, _) in WIDTHS {
            let t = reopen(&store).table(&format!("iot.{name}")).await.unwrap();
            change_metadata(&t, |metadata| {
                let current = metadata["current-snapshot-id"].clone();
                let snapshots = metadata["snapshots"].as_array_mut().unwrap();
                let summary = &mut snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap()["summary"];
                summary.as_object_mut().unwrap().remove(summary::ROLLUP_FIELD_IDS).unwrap();
                summary[summary::ROLLUP_SOURCE_SNAPSHOT] = json!(newest.snapshot_id().to_string());
                summary[summary::ROLLUP_SOURCE_SEQUENCE] = json!(newest.sequence_number().to_string());
            })
            .await;
        }
        check_answers(&store, &case).await;
        refresh_only(&store).await;
        // Such a refresh would have taken the row of `append_one`, which is of today.
        let without = |rows: String| -> Vec<String> {
            let today = crate::Chunk::Day.label(day(0));
            rows.lines().filter(|l| !l.contains(&today)).map(String::from).collect()
        };
        for (name, _) in WIDTHS.iter().take(2) {
            assert_eq!(without(stored(&store, name).await), without(created_now(&store, name).await), "{name}, {case}");
        }
    }
}

/// Any request of the refresh after a deletion can fail. Until one gets through, no query on the raw table uses a
/// rollup. The next one gives each of them its buckets.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_after_a_deletion_can_stop_anywhere() {
    let store = refreshed(&[10, 9, 0]).await;
    change_rows(&store, |t, d| d == 1 && (days_ago(9) - 2 * HOUR..days_ago(9) + 2 * HOUR).contains(&t), &[]).await;
    let mut want = vec![];
    for (name, _) in WIDTHS {
        want.push(created_now(&store, name).await);
    }
    let report = completes_after_any(&store, want).await;
    assert_eq!((report.partitions_dropped, report.rollups_refreshed, report.rollup_rows_skipped), (0, 3, 0));
}

/// Rows can be deleted while a refresh runs, whether it replaces buckets already or only appends new ones. What it
/// writes doesn't have them all, but the next one does.
#[tokio::test]
async fn a_deletion_during_a_refresh_is_not_missed() {
    for before in [false, true] {
        let store = refreshed(&[12, 11, 10, 0]).await;
        append_one(&store).await;
        if before {
            change_rows(&store, |t, d| d == 2 && of_day(t, 12), &[]).await;
        }
        let mut refresh = store.hold(Op::Put, "iot/r_day/metadata/v");
        let run = tokio::spawn({
            let store = Arc::clone(&store);
            async move { refresh_only(&store).await }
        });
        refresh.arrived().await;
        change_rows(&store, |t, d| d == 1 && of_day(t, 11), &[]).await;
        check_answers(&store, "while a refresh runs").await;
        refresh.release();
        run.await.unwrap();
        check_answers(&store, "after a refresh that ran meanwhile").await;
        refresh_only(&store).await;
        check_buckets(&store, &format!("a deletion before: {before}")).await;
        check_answers(&store, "after the next one").await;
    }
}

/// The raw table is rolled back while a refresh runs, and another process refreshes the rollup first. The one that lost
/// begins again with the raw table as it is now, and brings no reading back.
#[tokio::test]
async fn a_refresh_that_begins_again_looks_at_the_raw_table_again() {
    let store = refreshed(&[12, 11, 10, 0]).await;
    let raw = async || reopen(&store).table("iot.r").await.unwrap();
    let before = raw().await.metadata().current_snapshot_id().unwrap();
    for age in [11, 10] {
        refresh_only(&store).await;
        raw().await.append(&[batch(&[(days_ago(age) + HOUR / 2, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
    }
    let mut commit = store.hold(Op::Put, "iot/r_day/metadata/v");
    let run = tokio::spawn({
        let store = Arc::clone(&store);
        async move { refresh_only(&store).await }
    });
    commit.arrived().await;
    raw().await.rollback(before).await.unwrap();
    crate::flush().await;
    refresh_only(&store).await;
    commit.release();
    run.await.unwrap();
    crate::flush().await;
    assert_eq!(stored(&store, "r_day").await, created_now(&store, "r_day").await);
    check_answers(&store, "after both").await;
}

/// A rollup of an earlier release doesn't say which table its rows are from. While a refresh writes that down, another
/// one adds the buckets that both have found missing.
#[tokio::test]
async fn a_refresh_that_records_the_table_finds_what_another_has_written() {
    let store = refreshed(&[12, 11, 10, 0]).await;
    let rollup = reopen(&store).table("iot.r_day").await.unwrap();
    update_properties(&rollup, |_| Ok((vec![], vec![property::ROLLUP_SOURCE_UUID.into()]))).await.unwrap();
    let raw = reopen(&store).table("iot.r").await.unwrap();
    raw.append(&[days(&[5], 0, &[1, 2])], no_maintenance()).await.unwrap();
    crate::flush().await;
    let mut held = store.hold(Op::Put, "iot/r_day/metadata/v");
    let run = tokio::spawn({
        let store = Arc::clone(&store);
        async move { refresh_only(&store).await }
    });
    held.arrived().await;
    refresh_only(&store).await;
    let files = async || reopen(&store).table("iot.r_day").await.unwrap().files().await.unwrap().len();
    let written = files().await;
    held.release();
    run.await.unwrap();
    crate::flush().await;
    assert_eq!(files().await, written, "nothing is written twice");
    check_buckets(&store, "after both").await;
    check_answers(&store, "after both").await;
}

/// Readings of more commits are gone than the record tells apart. It has one time for the oldest of them, of several
/// days, and a refresh computes all of those again.
///
/// If each commit takes a whole file of the oldest day that has one, nothing tells whether it was the retention of
/// Timelake 0.7.0. So the buckets stay. Queries don't use them, and the report names the days.
#[tokio::test]
async fn all_days_of_changes_that_became_one_are_computed_again() {
    let ages: Vec<i64> = (0..22).collect();
    for whole in [false, true] {
        let case = format!("whole files: {whole}");
        let store = refreshed(&ages).await;
        append_one(&store).await;
        expired_by_timelake(&store).await;
        refresh_only(&store).await;
        let mut before = vec![];
        for (name, _) in WIDTHS {
            before.push(stored(&store, name).await);
        }
        for age in (1..22).rev() {
            let gone = |t, d| d == 1 && of_day(t, age) && (whole || t != days_ago(age) + 5 * HOUR);
            change_rows(&store, gone, &[]).await;
        }
        append_one(&store).await;
        expired_by_timelake(&store).await;
        check_answers(&store, &format!("{case}, before the refresh")).await;
        let report = refresh_only(&store).await;
        check_answers(&store, &format!("{case}, after it")).await;
        if whole {
            for ((name, _), before) in WIDTHS.iter().zip(before) {
                assert_eq!(stored(&store, name).await, before, "{name}, {case}");
            }
            let all: Vec<_> = (1..22).rev().map(|age| crate::Chunk::Day.label(day_number(age))).collect();
            assert_eq!(report.partitions_taken_for_dropped, all, "{case}");
        } else {
            check_buckets(&store, &case).await;
            assert_eq!(report.partitions_taken_for_dropped, Vec::<String>::new(), "{case}");
        }
    }
}

/// Two processes replace the same buckets. The later one finds other files there, and computes them again. If the other
/// process writes to another partition, it doesn't.
#[tokio::test]
async fn buckets_that_another_process_replaced_first_are_computed_again() {
    for same in [true, false] {
        let store = refreshed(&[12, 11, 10, 0]).await;
        change_rows(&store, |t, d| d == 1 && of_day(t, 11), &[]).await;
        let mut held = store.hold(Op::Put, "iot/r_hour/data");
        let run = tokio::spawn({
            let store = Arc::clone(&store);
            async move { refresh_only(&store).await }
        });
        held.arrived().await;
        if same {
            refresh_only(&store).await;
        } else {
            let t = reopen(&store).table("iot.r_hour").await.unwrap();
            t.set_properties(&[("keep-snapshots-until", None)]).await.unwrap();
            crate::flush().await;
        }
        held.release();
        run.await.unwrap();
        crate::flush().await;
        let computed_again = store.deleted().iter().any(|path| path.contains("iot/r_hour/data"));
        assert_eq!(computed_again, same);
        check_buckets(&store, &format!("the same buckets: {same}")).await;
        check_answers(&store, "after both").await;
    }
}

/// Retention dropped the first days of a week, and another program deletes rows of a day that is left. The bucket of
/// the week stays: computed again, it would lose the days that were dropped. Queries on the raw table don't use it.
#[tokio::test]
async fn a_bucket_with_dropped_days_stays() {
    let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
    let days: Vec<i64> = (week - 6..=week).rev().chain([0]).collect();
    let store = before_retention(&WIDTHS, &format!("{}d", week - 3), &days, &[0]).await;
    assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
    let mut before = vec![];
    for (name, _) in WIDTHS {
        before.push(stored(&store, name).await);
    }
    change_rows(&store, |t, d| d == 1 && of_day(t, week - 4), &[]).await;
    check_answers(&store, "a day deleted in a cut week").await;
    maintain(&store).await.unwrap();
    check_answers(&store, "refreshed").await;
    let label = crate::Chunk::Day.label(day(week - 4));
    let row_of = |l: &str| l.contains(&label) && l.split('|').nth(2).is_some_and(|device| device.trim() == "1");
    for ((name, _), before) in WIDTHS.iter().zip(before) {
        let want: Vec<_> = before.lines().filter(|l| *name == "r_week" || !row_of(l)).collect();
        assert_eq!(stored(&store, name).await.lines().collect::<Vec<_>>(), want, "{name}");
    }
}

/// While 0.7.0 drops two days, late readings of them are committed. It leaves those, and takes the files it had begun
/// with. That is no deletion, also if the table has no last-value index, which would tell.
#[tokio::test]
async fn late_readings_that_a_drop_leaves_are_no_deletion() {
    for expired in [false, true] {
        let store = refreshed(&[12, 11, 0]).await;
        without_record(&store).await;
        let mut before = vec![];
        for (name, _) in WIDTHS {
            before.push(stored(&store, name).await);
        }
        let t = reopen(&store).table("iot.r").await.unwrap();
        let files = t.files().await.unwrap();
        let old = |f: &&LiveEntry| file_partition(&f.data_file) != Some(day(0));
        let removed: Vec<_> = files.iter().filter(old).cloned().collect();
        let late: Vec<_> = [12, 11].iter().map(|age| (days_ago(*age) + HOUR / 2, 1, 1.0)).collect();
        append_without_index(&t, &[batch(&late)]).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(t.last_value_index(), None);
        let change = Change::Delete { removed, lvi_cutoff: None, dropped_before: None };
        let (t, _) = commit(&t, change, HashMap::new(), Uploads::default()).await.unwrap();
        by_another_program(&t, |_| ()).await;
        if expired {
            // Else the drop's snapshot is the current one, and stays.
            append_one(&store).await;
            expired_by_timelake(&store).await;
        }
        // The next maintenance finds out that it is none.
        assert_ne!(unused(&store).await, Vec::<String>::new());
        check_answers(&store, &format!("before maintenance, expired: {expired}")).await;
        maintain(&store).await.unwrap();
        for ((name, _), before) in WIDTHS.iter().zip(before) {
            let now = stored(&store, name).await;
            let is_new = |l: &&str| l.split('|').nth(2).is_some_and(|device| device.trim() == "3");
            let now: Vec<_> = now.lines().filter(|l| !is_new(l)).collect();
            assert_eq!(now, before.lines().collect::<Vec<_>>(), "{name}, expired: {expired}");
        }
    }
}

/// A refresh that takes out buckets leaves the last-value index with the newest bucket of each series: also of one
/// whose buckets it only copies, since their file has others that go, and of one whose files stay. The same if another
/// program has deleted the index and the head.
#[tokio::test]
async fn the_index_keeps_the_newest_bucket_of_each_series() {
    for (age, copied, deleted) in [(11, true, false), (10, false, false), (11, true, true), (10, false, true)] {
        let rows = [days(&[11, 0], 60, &[1, 2]), days(&[age], 9 * 60, &[3])];
        // Buckets of less than an hour are in partitions of a day.
        let store = refreshed_rollups(&[("r_half", "30 minutes"), ("r_day", "1 day")], &rows).await;
        let files = async || {
            let t = reopen(&store).table("iot.r_half").await.unwrap();
            let files = t.files().await.unwrap();
            let of_3 = files.iter().filter(|f| file_partition(&f.data_file) == Some(day(age)));
            of_3.map(|f| f.data_file.file_path().to_string()).collect::<Vec<_>>()
        };
        let before = files().await;
        change_rows(&store, |t, d| d == 1 && of_day(t, 11), &[(days_ago(11) + HOUR, 1, 7.0)]).await;
        if deleted {
            for name in ["iot.r_half", "iot.r_day"] {
                let t = reopen(&store).table(name).await.unwrap();
                for uri in [t.last_value_index().unwrap(), layout::head_uri(t.location())] {
                    t.lake().storage().delete(&uri).await.unwrap();
                }
            }
        }
        refresh_only(&store).await;
        assert_eq!(files().await != before, copied);
        for name in ["iot.r_half", "iot.r_day"] {
            let rollup = reopen(&store).table(name).await.unwrap();
            assert!(rollup.last_value_index().is_some());
            let lines = |rows: &[RecordBatch]| {
                let rows = arrow::util::pretty::pretty_format_batches(rows).unwrap().to_string();
                rows.lines().map(String::from).collect::<BTreeSet<_>>()
            };
            let s = Session::new(reopen(&store));
            let by_index = lines(&s.latest(name).await.unwrap().collect().await.unwrap());
            let read = s.read_newest_rows(rollup.without_index(), "bucket").await.unwrap();
            assert_eq!(by_index, lines(&read.batches), "{name}, copied: {copied}, deleted: {deleted}");
            assert_eq!(by_index.iter().filter(|l| l.starts_with("| 2")).count(), 3, "{name}: {by_index:?}");
        }
    }
}

/// How many days ago a week began, a few weeks back. Without a record, a rollup whose first bucket begins before the
/// first day of the table counts as one that days were dropped of. If that day begins a week, none does.
fn first_of_a_week() -> i64 {
    days_ago(0).div_euclid(DAY).rem_euclid(7) + 21
}

/// A rollup isn't computed from a finer one that can have rows from before the record of changes: nothing would take
/// them out of it again.
#[tokio::test]
async fn a_rollup_takes_no_deleted_rows_from_another() {
    let store = refreshed(&[first_of_a_week(), 12, 11, 0]).await;
    without_record(&store).await;
    change_rows(&store, |t, d| d == 1 && of_day(t, 11), &[]).await;
    append_one(&store).await;
    expired_by_others(&store, Parent::Named).await;
    let want = created_now(&store, "r_day").await;
    assert!(!want.contains(&format!("| {}T00:00:00Z | 1 ", crate::Chunk::Day.label(day_number(11)))), "{want}");
    assert!(want.contains(&format!("| {}T00:00:00Z | 2 ", crate::Chunk::Day.label(day_number(11)))), "{want}");
    let hours = stored(&store, "r_hour").await;

    let refreshed = store.fork();
    refresh(&reopen(&refreshed), &"iot.r_day".parse().unwrap(), None, RollupRefresh::Always, None, Limits::default())
        .await
        .unwrap();
    crate::flush().await;
    let created = store.fork();
    let (name, width) = WIDTHS.iter().find(|(name, _)| *name == "r_day").unwrap();
    for sql in [format!("DROP MATERIALIZED ROLLUP iot.{name}"), create_rollup(name, width)] {
        answer(&Session::new(reopen(&created)), &sql).await.unwrap();
        crate::flush().await;
    }
    for (what, store) in [("refreshed", refreshed), ("created", created)] {
        assert_eq!(stored(&store, "r_hour").await, hours, "{what}: the hours still have the deleted rows");
        assert_eq!(stored(&store, "r_day").await, want, "{what}");
    }
}

/// Another writer appends between a refresh's look at the raw table and its record of a drop. The rollup says that it
/// has those rows, or a refresh after a rollback to before the append would leave them.
#[tokio::test]
async fn an_append_before_the_record_of_a_drop_can_be_rolled_back() {
    let store = refreshed(&[12, 11, 0]).await;
    change_rows(&store, |t, _| of_day(t, 12), &[]).await;
    append_one(&store).await;
    expired_by_others(&store, Parent::Named).await;
    let t = reopen(&store).table("iot.r").await.unwrap();
    let before = t.metadata().current_snapshot_id().unwrap();

    let mut record = store.hold(Op::Put, &format!("iot/r/metadata/v{}.metadata.json", t.version() + 1));
    let lake = reopen(&store);
    let refreshing = tokio::spawn(async move {
        refresh(&lake, &"iot.r_hour".parse().unwrap(), None, RollupRefresh::Always, None, Limits::default()).await
    });
    record.arrived().await;
    append_without_index(&t, &[batch(&[(days_ago(11) + HOUR / 2, 1, 1.0)])]).await;
    record.release();
    let done = refreshing.await.unwrap().unwrap();
    crate::flush().await;
    assert_eq!(done.recorded.unwrap().refilled.len(), 1, "the report names the day");
    let kept = |buckets: String| {
        let of_12 = format!("| {}T", crate::Chunk::Day.label(day_number(12)));
        buckets.lines().filter(|l| !l.starts_with(&of_12)).map(String::from).collect::<Vec<_>>()
    };
    assert_eq!(kept(stored(&store, "r_hour").await), kept(created_now(&store, "r_hour").await), "with the append");

    reopen(&store).table("iot.r").await.unwrap().rollback(before).await.unwrap();
    crate::flush().await;
    refresh_only(&store).await;
    assert_eq!(kept(stored(&store, "r_hour").await), kept(created_now(&store, "r_hour").await), "rolled back");
}

/// The upgrade guide's way to get rows out of rollups without `count(*)` that were deleted before the upgrade: drop all
/// of them, and create them again, the finest first. If one stays, the next one would get the rows from it.
#[tokio::test]
async fn rollups_created_again_after_an_upgrade_have_no_deleted_rows() {
    let store = refreshed(&[first_of_a_week(), 12, 11, 0]).await;
    let run = async |sql: &str| {
        let answer = answer(&Session::new(reopen(&store)), sql).await.unwrap();
        crate::flush().await;
        answer
    };
    for (name, _) in WIDTHS {
        run(&format!("DROP MATERIALIZED ROLLUP iot.{name}")).await;
    }
    let uncounted = [("r_hour", "1 hour"), ("r_day", "1 day")];
    let create = async |(name, width): (&str, &str)| {
        run(&format!(
            "CREATE MATERIALIZED ROLLUP iot.{name} AS SELECT time_bucket(INTERVAL '{width}', time) AS bucket, device,
             sum(value) AS total FROM iot.r GROUP BY 1, device"
        ))
        .await;
    };
    for rollup in uncounted {
        create(rollup).await;
        without_field_ids(&reopen(&store).table(format!("iot.{}", rollup.0).as_str()).await.unwrap()).await;
    }
    without_record(&store).await;
    change_rows(&store, |t, d| d == 1 && t == days_ago(11) + 5 * HOUR, &[]).await;
    append_one(&store).await;
    expired_by_others(&store, Parent::Named).await;
    maintain(&store).await.unwrap();

    let day = crate::Chunk::Day.label(day_number(11));
    let of_day = format!("SELECT sum(total) AS total FROM iot.r_day WHERE device = 1 AND bucket = TIMESTAMP '{day}'");
    let before = run(&of_day).await;
    assert!(before.contains("24.0"), "nothing tells the first maintenance: {before}");
    for (name, _) in uncounted {
        run(&format!("DROP MATERIALIZED ROLLUP iot.{name}")).await;
    }
    for rollup in uncounted {
        create(rollup).await;
    }
    let after = run(&of_day).await;
    assert!(after.contains("23.0"), "{after}");
    let of_hours = format!(
        "SELECT sum(total) AS total FROM iot.r_hour WHERE device = 1 AND bucket >= TIMESTAMP '{day}'
         AND bucket < TIMESTAMP '{day}' + INTERVAL '1 day'"
    );
    assert_eq!(run(&of_hours).await, after);
}

/// Retention keeps the partitions that a rollup has to be computed again from, until a refresh has done it. After five
/// hours of readings are gone, a new file has the rest of them. After all 24 are, the day only has an old file. If
/// 0.7.0 has expired the snapshot that tells of it, only the numbers of readings do, also if there was no record of
/// changes yet. Maintenance after an append refreshes a rollup for this that isn't due.
#[tokio::test]
async fn retention_waits_for_the_buckets_of_deleted_rows() {
    let (always, due) = (RollupRefresh::Always, RollupRefresh::Due);
    let there = [((12, 5), always), ((12, 24), always)].map(|(deleted, rollups)| (deleted, false, true, rollups));
    let expired = [((11, 5), always), ((11, 24), always), ((11, 24), due)];
    let expired = [true, false].map(|recorded| expired.map(|(deleted, rollups)| (deleted, true, recorded, rollups)));
    for ((age, hours), expired, recorded, rollups) in there.into_iter().chain(expired.into_iter().flatten()) {
        let case = format!("{hours} hours, {age} days ago, expired: {expired}, recorded: {recorded}, {rollups:?}");
        let ages: Vec<i64> = (!recorded).then(first_of_a_week).into_iter().chain([12, 11, 0]).collect();
        let store = refreshed(&ages).await;
        if !recorded {
            without_record(&store).await;
        }
        for (name, _) in WIDTHS {
            let rollup = reopen(&store).table(format!("iot.{name}").as_str()).await.unwrap();
            rollup.set_properties(&[("rollup-refresh-interval", Some("1d"))]).await.unwrap();
        }
        change_rows(&store, |t, d| d == 1 && of_day(t, age) && t < days_ago(age) + hours * HOUR, &[]).await;
        if expired {
            append_one(&store).await;
            expired_by_others(&store, Parent::Named).await;
        }
        let mut want = vec![];
        for (name, _) in WIDTHS {
            want.push(created_now(&store, name).await);
        }
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.set_properties(&[("retention", Some("8d"))]).await.unwrap();
        crate::flush().await;
        store.fail(Op::Put, "iot/r_day/metadata/v");
        let maintain = || maintain_with(&store, MaintainOptions { rollups, ..MaintainOptions::default() });
        match maintain().await {
            Err(Error::RollupNotRefreshed { report, .. }) => assert_eq!(report.partitions_dropped, 0, "{case}"),
            other => panic!("{case}: {other:?}"),
        }
        store.heal();
        assert_eq!(maintain().await.unwrap().partitions_dropped, ages.len() - 1, "{case}");
        // Without the snapshots, 0.7.0 can also have dropped the days before the first one. The week began with them,
        // so its bucket stays.
        let widths = if expired { &WIDTHS[..2] } else { &WIDTHS[..] };
        for ((name, _), want) in widths.iter().zip(want) {
            assert_eq!(stored(&store, name).await, want, "{name}, {case}");
        }
        check_answers(&store, "after retention").await;
    }
}

/// As long as no rows are gone, a refresh reads the data files of the time that got new ones, and nothing more, however
/// many buckets the rollup has.
#[tokio::test]
async fn a_refresh_without_deletions_reads_only_what_it_computes() {
    let all: Vec<i64> = (0..60).collect();
    let mut requests = vec![];
    for ages in [&all[..3], &all] {
        let store = refreshed_rollups(&[("r_day", "1 day")], &[days(ages, 0, &[1, 2])]).await;
        let new = days(&[0], 1, &[1]);
        reopen(&store).table("iot.r").await.unwrap().append(&[new], no_maintenance()).await.unwrap();
        crate::flush().await;
        store.cut(None);
        let before = store.gets();
        assert_eq!(refresh_only(&store).await.rollup_rows, 2);
        requests.push(store.requests());
        let t = reopen(&store).table("iot.r").await.unwrap();
        let today = |f: &LiveEntry| file_partition(&f.data_file) == Some(day_number(0));
        let today: Vec<_> =
            t.files().await.unwrap().iter().filter(|f| today(f)).map(|f| f.data_file.file_path().to_string()).collect();
        // The rollup's head gets the footers of its files, so one of those is read, too.
        let is_other =
            |path: &&String| path.contains("/r/data/") && !today.iter().any(|file| file.ends_with(path.as_str()));
        let read = store.read()[before..].to_vec();
        assert_eq!(read.iter().filter(is_other).collect::<Vec<_>>(), Vec::<&String>::new());
    }
    assert_eq!(requests[0], requests[1]);
}

/// A change can concern a time between two readings of one file, for which the rollup has no file, since its own
/// retention dropped it. So there is nothing to replace and nothing to append. The refresh is recorded all the same.
#[tokio::test]
async fn a_refresh_with_nothing_to_write_is_recorded() {
    let store = refreshed(&[70, 0]).await;
    change_rows(&store, |t, _| of_day(t, 70) && t % (3 * HOUR) != 0, &[]).await;
    refresh_only(&store).await;
    let t = reopen(&store).table("iot.r_hour").await.unwrap();
    let t = t.set_properties(&[("retention", Some("7d"))]).await.unwrap();
    let o = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
    assert_eq!(t.maintain(o).await.unwrap().1.partitions_dropped, 1);
    crate::flush().await;
    // A commit took the reading of 07:00, and has expired. The one after it changed nothing.
    let mut t = reopen(&store).table("iot.r").await.unwrap();
    for _ in 0..2 {
        let nothing = Change::Delete { removed: vec![], lvi_cutoff: None, dropped_before: None };
        t = commit(&t, nothing, HashMap::new(), Uploads::default()).await.unwrap().0;
    }
    change_metadata(&t, |metadata| {
        let id = metadata["current-snapshot-id"].clone();
        let sequence = metadata["last-sequence-number"].as_i64().unwrap() - 1;
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        snapshots.retain(|s| s["snapshot-id"] == id);
        let before = snapshots[0]["parent-snapshot-id"].clone();
        let time = (days_ago(70) + 7 * HOUR) / 1000;
        let changes = json!([{ "commit": sequence, "time": { "start": time, "end": time + 1 } }]);
        let record = json!({ "from": 0, "to": sequence, "snapshot": before, "changes": changes });
        metadata["properties"][property::CHANGED_ROWS] = json!(record.to_string());
    })
    .await;
    crate::flush().await;
    assert_eq!(unused(&store).await.len(), 3);
    let before = stored(&store, "r_hour").await;
    refresh_only(&store).await;
    assert_eq!(unused(&store).await, Vec::<String>::new());
    assert_eq!(stored(&store, "r_hour").await, before);
    assert_eq!(refresh_only(&store).await.rollups_refreshed, 0);
}

/// Another program's compaction changes no row, so the rollups stay in use.
#[tokio::test]
async fn compaction_by_another_program_is_no_change() {
    let store = refreshed(&[12, 11, 10, 0]).await;
    let o = MaintainOptions { rollups: RollupRefresh::Never, expire: false, ..MaintainOptions::default() };
    let (t, report) = reopen(&store).table("iot.r").await.unwrap().maintain(o).await.unwrap();
    assert_eq!(report.partitions_compacted, 4);
    by_another_program(&t, |_| ()).await;
    assert_eq!(unused(&store).await, Vec::<String>::new());
    check_answers(&store, "compacted by another program").await;
}

/// Another program deletes the readings of a file from 11 days ago by a file with deletes, and then compacts both.
pub(super) async fn compacted_with_deletes(store: &Arc<FaultyStore>, partitioned: bool) {
    let t = reopen(store).table("iot.r").await.unwrap();
    let files = t.files().await.unwrap();
    let file = files.iter().find(|f| file_partition(&f.data_file) == Some(day(11))).unwrap().clone();
    let deleted = snapshot_with_deletes(&t, &file, partitioned).await;
    let compaction = Change::Replace { removed: vec![file], added: vec![], sequence_numbers: vec![] };
    let (t, _) = commit(&t, compaction, HashMap::new(), Uploads::default()).await.unwrap();
    by_another_program(&t, |metadata| {
        let current = metadata["current-snapshot-id"].clone();
        let next = json!(deleted["sequence-number"].as_i64().unwrap() + 1);
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        let compaction = snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap();
        compaction["parent-snapshot-id"] = deleted["snapshot-id"].clone();
        compaction["sequence-number"] = next.clone();
        snapshots.push(deleted);
        metadata["last-sequence-number"] = next;
    })
    .await;
}

/// A file with deletes takes rows out of other files, and the program that wrote it later compacts both. The time of
/// the rows is that of the file's partition, or any if it is in none.
#[tokio::test]
async fn rows_of_a_file_with_deletes_leave_their_buckets() {
    for partitioned in [true, false] {
        let store = refreshed(&[12, 11, 10, 0]).await;
        compacted_with_deletes(&store, partitioned).await;
        let case = format!("partitioned: {partitioned}");
        check_answers(&store, &case).await;
        assert_eq!(unused(&store).await.len(), 3, "{case}");
        let raw = reopen(&store).table("iot.r").await.unwrap();
        let rollup = reopen(&store).table("iot.r_hour").await.unwrap();
        let def = Definition::of(&rollup).unwrap();
        let search = search_for(&raw, [&def]);
        let mut by_time = Found::new(&raw, (&rollup, &def), &search, None).unwrap();
        let files = raw.files().await.unwrap();
        let outdated = outdated(&raw, &files, (&rollup, &def), &mut by_time).await.unwrap().buckets;
        let day = days_ago(11)..days_ago(10);
        assert_eq!(outdated.as_deref(), partitioned.then_some(std::slice::from_ref(&day)), "{case}");
        refresh_only(&store).await;
        check_buckets(&store, &case).await;
        check_answers(&store, &case).await;
    }
}

/// Timelake and another program take turns, in any order: they add, delete, and overwrite readings, merge files, and
/// expire snapshots. No answer ever comes from a bucket with rows that are gone, and a refresh always leaves the
/// buckets that the table's rows give.
#[tokio::test(flavor = "multi_thread")]
async fn rollups_and_deletes_agree_in_any_order() {
    let runs = (0..12).map(|seed| tokio::spawn(any_order(seed)));
    for run in futures::future::join_all(runs).await {
        run.unwrap();
    }
}

async fn any_order(seed: u64) {
    let mut rng = SeededRng::new(seed);
    let mut pick = move |n: usize| usize::try_from(rng.next_u64()).unwrap() % n;
    let store = refreshed(&[9, 8, 6, 0]).await;
    // From here on, there is a record.
    append_one(&store).await;
    expired_by_timelake(&store).await;
    let mut case = format!("seed {seed}");
    for _ in 0..12 {
        let step = pick(10);
        case = format!("{case}\n{step}: {}", random_step(&store, step, &mut pick).await);
        check_answers(&store, &case).await;
        if step < 7 {
            continue;
        }
        if step == 9 {
            let late = [2 + pick(8), 2 + pick(8)].map(|age| (days_ago(i64::try_from(age).unwrap()) + HOUR / 2, 3, 3.0));
            refresh_while_rows_come(&store, &batch(&late)).await;
            case = format!("{case}, and {late:?} came during a refresh");
            check_answers(&store, &case).await;
        }
        refresh_only(&store).await;
        check_answers(&store, &case).await;
        assert_eq!(unused(&store).await, Vec::<String>::new(), "{case}");
        // If nothing tells what happened, the time before the first partition counts as dropped.
        let from = reopen(&store).table("iot.r").await.unwrap().contract().dropped_before.unwrap_or(-FAR);
        let rest = if from <= 0 { String::new() } else { crate::Chunk::Day.label(i32::try_from(from / DAY).unwrap()) };
        for (name, _) in WIDTHS {
            let of_rest = |rows: String| -> Vec<String> {
                let rows = rows.lines().filter(|l| l.starts_with("| 2") && l[2..] >= *rest);
                // Without the padding, which a row before that can make wider.
                rows.map(|l| l.split_whitespace().collect::<Vec<_>>().join(" ")).collect()
            };
            assert_eq!(of_rest(stored(&store, name).await), of_rest(created_now(&store, name).await), "{name}, {case}");
        }
    }
}

/// One step of [`any_order`], and what it was.
pub(super) async fn random_step(
    store: &Arc<FaultyStore>,
    step: usize,
    pick: &mut impl FnMut(usize) -> usize,
) -> String {
    let raw = reopen(store).table("iot.r").await.unwrap();
    // Up to 30 hours of readings of a device.
    let [first, hours] = [pick(240), 1 + pick(30)].map(|n| i64::try_from(n).unwrap() * HOUR);
    let (time, device) = (days_ago(9) + first, if pick(2) == 0 { 1 } else { 2 });
    let rows: Vec<Reading> = (0..hours / HOUR).map(|hour| (time + hour * HOUR, device, 3.0)).collect();
    match step {
        0 => {
            raw.append(&[batch(&rows)], no_maintenance()).await.unwrap();
            crate::flush().await;
            format!("{} new rows of {device} from {time}", rows.len())
        }
        1 => {
            append_without_index(&raw, &[batch(&rows)]).await;
            crate::flush().await;
            format!("{} new rows of {device} from {time}, by another program", rows.len())
        }
        2..=4 => {
            let there = Session::new(reopen(store)).sql("SELECT time, device FROM iot.r").await.unwrap();
            let there: Vec<_> = there.collect().await.unwrap().iter().flat_map(readings).collect();
            let Some((first, device)) = there.get(pick(there.len().max(1))) else {
                return "no row is left".into();
            };
            let (end, both) = (first + [1, 5 * HOUR, DAY, 3 * DAY][pick(4)], pick(2) == 0);
            let new = if step == 4 { rows } else { vec![] };
            let gone = |t: i64, d: i32| (*first..end).contains(&t) && (both || d == *device);
            change_rows(store, gone, &new).await;
            format!("deleted {first}..{end} of {device}, of both: {both}, and added {new:?}")
        }
        5 | 7 => {
            let o = MaintainOptions { rollups: RollupRefresh::Never, retention: false, ..MaintainOptions::default() };
            let kept = if pick(2) == 0 { "1" } else { "3" };
            raw.set_properties(&[("min-snapshots", Some(kept))]).await.unwrap();
            crate::flush().await;
            let report = maintain_with(store, o).await.unwrap();
            format!(
                "{} partitions compacted, {} snapshots expired",
                report.partitions_compacted, report.snapshots_expired
            )
        }
        6 => {
            let parent = PARENTS[pick(2)];
            expired_by_others(store, parent).await;
            format!("all snapshots expired by another program, {parent:?}")
        }
        _ => "nothing".into(),
    }
}

/// The times and devices of `rows`.
fn readings(rows: &RecordBatch) -> Vec<(i64, i32)> {
    let times = rows.column(0).as_primitive::<TimestampMicrosecondType>();
    times.values().iter().copied().zip(rows.column(1).as_primitive::<Int32Type>().values().iter().copied()).collect()
}

/// The number of the partition of the day `age` days ago.
fn day(age: i64) -> i32 {
    i32::try_from(days_ago(age) / DAY).unwrap()
}

/// The next snapshot of `table`, as JSON, if another program adds a file with deletes for `file`. It deletes by device,
/// and its other columns are those of one row, so the bounds of its time don't tell which rows it deletes.
async fn snapshot_with_deletes(table: &Table, file: &LiveEntry, partitioned: bool) -> Value {
    let (storage, metadata) = (table.lake().storage(), table.metadata());
    let (id, parent) = (4711, metadata.current_snapshot().unwrap());
    let sequence = metadata.last_sequence_number() + 1;
    let spec = if partitioned {
        metadata.default_partition_spec().as_ref().clone()
    } else {
        PartitionSpec::unpartition_spec().with_spec_id(9)
    };
    let mut deletes = DataFileBuilder::default();
    let device = metadata.current_schema().field_id_by_name("device");
    deletes
        .content(DataContentType::EqualityDeletes)
        .equality_ids(device.map(|id| vec![id]))
        .lower_bounds(file.data_file.lower_bounds().clone())
        .upper_bounds(file.data_file.lower_bounds().clone())
        .file_path(format!("{}/data/deletes.parquet", table.location()))
        .file_format(file.data_file.file_format())
        .partition(if partitioned { file.data_file.partition().clone() } else { iceberg::spec::Struct::empty() })
        .partition_spec_id(spec.spec_id())
        .record_count(1)
        .file_size_in_bytes(1);
    let uploads = Uploads::default();
    let uri = format!("{}/metadata/deletes.avro", table.location());
    let output = storage.deferred_output_file(&uri, &uploads);
    let schema = metadata.current_schema().clone();
    let mut manifest = ManifestWriterBuilder::new(output, Some(id), schema, spec).build_v2_deletes();
    manifest.add_file(deletes.build().unwrap(), sequence).unwrap();
    let manifest = manifest.write_manifest_file().await.unwrap();
    let list = format!("{}/metadata/snap-deletes.avro", table.location());
    let output = storage.deferred_output_file(&list, &uploads).writer().await.unwrap();
    let mut writer = ManifestListWriter::v2(output, id, Some(parent.snapshot_id()), sequence);
    writer.add_manifests(table.manifests().await.unwrap().iter().cloned().chain([manifest])).unwrap();
    writer.close().await.unwrap();
    uploads.send().await.unwrap();
    json!({
        "snapshot-id": id,
        "parent-snapshot-id": parent.snapshot_id(),
        "sequence-number": sequence,
        "timestamp-ms": parent.timestamp_ms(),
        "manifest-list": list,
        "schema-id": metadata.current_schema_id(),
        "summary": { "operation": "delete", "added-delete-files": "1" },
    })
}

/// Two rows of `EXPLAIN` come from DataFusion. The third is only there if a rollup isn't used.
#[tokio::test]
async fn explain_names_the_rollups_that_are_not_used() {
    let store = refreshed(&[1, 0]).await;
    change_rows(&store, |t, d| d == 1 && of_day(t, 1), &[]).await;
    let s = Session::new(reopen(&store));
    let sql = "EXPLAIN SELECT time_bucket(INTERVAL '1 day', time) AS b, count(*) FROM iot.r GROUP BY b";
    let rows = s.sql(sql).await.unwrap().collect().await.unwrap();
    let last = rows.last().unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    let text = last.column(1).as_string::<i32>().value(0).lines().next().unwrap().to_string();
    assert_eq!(
        text,
        "iot.r_hour: rows of iot.r were deleted or overwritten after iot.r_hour was refreshed. Its next refresh \
         computes their buckets again"
    );
    // A query that no rollup could answer has no such row.
    let rows = s.sql("EXPLAIN SELECT * FROM iot.r").await.unwrap().collect().await.unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let count = s.sql("SELECT count(*) AS n FROM iot.r").await.unwrap().collect().await.unwrap();
    assert_batches_eq!(["+----+", "| n  |", "+----+", "| 72 |", "+----+"], &count);
}
