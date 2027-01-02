//! Random histories of a table with rollups: readings that are late, sent twice, loaded as history, corrected, or deleted
//! by another program, between compactions, expiry, retention, rollbacks, and refreshes at the same time. After each refresh, the
//! rollups have what the readings give, and still have the buckets of partitions that were dropped.

use std::sync::Arc;

use arrow::array::TimestampMicrosecondArray;
use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Float64Type, Int32Type, Schema, TimeUnit, TimestampMicrosecondType};
use futures::StreamExt;
use lakekit_core::{Rng, SeededRng};

use super::deleted_rows::{HOUR, by_another_program, refresh_only};
use super::tests::{days_ago, maintain_with};
use super::*;
use crate::commit::{Change, commit};
use crate::storage::Uploads;
use crate::testing::{AnotherToday, FaultyStore, Op, answer, faulty_lake, half_of_the_cores, no_maintenance, reopen};
use crate::{MaintainOptions, OnConflict, Session, TableOptions};

/// Name, bucket, and keys: all of the key, a part of it that can be null, and none.
const ROLLUPS: [(&str, &str, &str); 5] = [
    ("r_minute", "1 minute", "device, site"),
    ("r_hour", "1 hour", "device, site"),
    ("r_day", "1 day", "device, site"),
    ("r_site", "1 hour", "site"),
    ("r_all", "1 day", ""),
];

const AGGREGATES: &str = "count(*) AS n, count(value) AS m, sum(value) AS total, min(value) AS lo, max(value) AS hi,
    avg(value) AS mean, distribution(value) AS d";

/// Time, device, site, and value.
type Reading = (i64, i32, Option<i32>, Option<f64>);

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("device", DataType::Int32, false),
        Field::new("site", DataType::Int32, true),
        Field::new("value", DataType::Float64, true),
    ])
}

fn rows(readings: &[Reading]) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMicrosecondArray::from_iter_values(readings.iter().map(|r| r.0))),
        Arc::new(Int32Array::from_iter_values(readings.iter().map(|r| r.1))),
        Arc::new(readings.iter().map(|r| r.2).collect::<Int32Array>()),
        Arc::new(readings.iter().map(|r| r.3).collect::<Float64Array>()),
    ];
    RecordBatch::try_new(Arc::new(schema()), columns).unwrap()
}

fn readings(rows: &RecordBatch) -> Vec<Reading> {
    let column = |name| rows.column_by_name(name).unwrap();
    let times = column("time").as_primitive::<TimestampMicrosecondType>();
    let (devices, sites) = (column("device").as_primitive::<Int32Type>(), column("site").as_primitive::<Int32Type>());
    let values = column("value").as_primitive::<Float64Type>();
    let site = |i| sites.is_valid(i).then(|| sites.value(i));
    let value = |i| values.is_valid(i).then(|| values.value(i));
    (0..rows.num_rows()).map(|i| (times.value(i), devices.value(i), site(i), value(i))).collect()
}

fn grouped(width: &str, keys: &str) -> String {
    let more = if keys.is_empty() { String::new() } else { format!(", {keys}") };
    format!(
        "SELECT time_bucket(INTERVAL '{width}', time) AS bucket{more}, {AGGREGATES} FROM iot.r GROUP BY bucket{more}"
    )
}

struct History {
    store: Arc<FaultyStore>,
    random: SeededRng,
    steps: Vec<String>,
    /// Whether a retention drops partitions. A rollback could bring them back, so there is none then.
    drops: bool,
    /// Up to when partitions were dropped, and the rollups as they were just before.
    dropped: Option<(i64, Arc<FaultyStore>)>,
}

impl History {
    async fn new(seed: u64) -> Self {
        let mut random = SeededRng::new(seed);
        // Each is drawn on its own, so that all of them meet.
        let mut one_of = |n: u64| random.next_u64() % n;
        let (lake, store) = faulty_lake();
        let o = TableOptions {
            time_column: Some("time".into()),
            series_key: vec!["device".into(), "site".into()],
            chunk: Some(if one_of(2) == 0 { "1d" } else { "1h" }.parse().unwrap()),
            // Without it, the order of commits decides between all copies.
            ingest_time: Some(one_of(3) > 0),
            ..TableOptions::default()
        };
        lake.create_table("iot.r", &schema(), o).await.unwrap();
        if one_of(2) == 0 {
            // Expiry leaves nothing but the current snapshot.
            let none = [("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))];
            lake.table("iot.r").await.unwrap().set_properties(&none).await.unwrap();
        }
        let by = ["auto", "auto", "series", "time"][usize::try_from(one_of(4)).unwrap()];
        let skip = if one_of(3) == 0 { "true" } else { "false" };
        let drops = one_of(3) == 0;
        let s = Session::new(lake.clone());
        for (name, width, keys) in ROLLUPS {
            answer(&s, &format!("CREATE MATERIALIZED ROLLUP iot.{name} AS {}", grouped(width, keys))).await.unwrap();
            let set = [("rollup-refresh-by", Some(by)), ("rollup-skip-equal-rows", Some(skip))];
            lake.table(&format!("iot.{name}")).await.unwrap().set_properties(&set).await.unwrap();
        }
        crate::flush().await;
        Self { store, random, steps: vec![format!("by {by}")], drops, dropped: None }
    }

    fn below(&mut self, n: u64) -> i64 {
        i64::try_from(self.random.next_u64() % n).unwrap()
    }

    /// Some readings: of now, late, or both, at few times, so that some are there already.
    fn some(&mut self) -> Vec<Reading> {
        let n = 1 + self.below(12);
        let late = self.below(3);
        (0..n)
            .map(|_| {
                let ago = if late == 0 || self.below(4) > 0 { 0 } else { self.below(50) };
                let time = days_ago(1) + 12 * HOUR - ago * HOUR + self.below(6) * HOUR / 12;
                let device = i32::try_from(self.below(5)).unwrap();
                let site = (device != 3).then_some(device % 2);
                let value = (self.below(9) > 0).then(|| f64::from(i32::try_from(self.below(100)).unwrap()));
                (time, device, site, value)
            })
            .collect()
    }

    /// Another program takes out readings, and corrects others, in one commit.
    async fn change(&mut self) {
        let t = reopen(&self.store).table("iot.r").await.unwrap();
        let (device, from) = (self.below(5), days_ago(1) + 12 * HOUR - self.below(50) * HOUR);
        let (whole, corrects) = (self.below(2) == 0, self.below(2) == 0);
        let is_meant = |r: &Reading| i64::from(r.1) == device && (whole || r.0 >= from);
        let uploads = Uploads::default();
        let (mut removed, mut added) = (vec![], vec![]);
        for f in t.files().await.unwrap().iter() {
            let of = t.clone().without_check().with_files(Arc::new(vec![f.clone()]));
            let all = crate::query::all_rows(&of).await.unwrap();
            let meant = |rows: &RecordBatch| readings(rows).iter().any(is_meant);
            if !all.iter().any(meant) {
                continue;
            }
            let left = |rows: &RecordBatch| {
                let all = readings(rows);
                if corrects {
                    let corrected: Vec<_> =
                        all.iter().map(|r| if is_meant(r) { (r.0, r.1, r.2, Some(1000.0)) } else { *r }).collect();
                    return self::rows(&corrected);
                }
                let stays: BooleanArray = all.iter().map(|r| Some(!is_meant(r))).collect();
                arrow::compute::filter_record_batch(rows, &stays).unwrap()
            };
            let left: Vec<_> = all.iter().map(left).filter(|rows| rows.num_rows() > 0).collect();
            removed.push(f.clone());
            if !left.is_empty() {
                added.extend(t.write_files(&left, &uploads).await.unwrap().0);
            }
        }
        if removed.is_empty() {
            return;
        }
        let change = if added.is_empty() {
            Change::Delete { removed, lvi_cutoff: None, dropped_before: None }
        } else {
            Change::Overwrite { removed, added, latest: None }
        };
        let (t, _) = commit(&t, change, HashMap::new(), uploads).await.unwrap();
        by_another_program(&t, |_| ()).await;
    }

    /// Another program writes a file again as it is: its rows count as later than those of the other files then.
    async fn rewrite(&mut self) {
        let t = reopen(&self.store).table("iot.r").await.unwrap();
        let files = t.files().await.unwrap();
        if files.is_empty() {
            return;
        }
        let file = files[usize::try_from(self.below(files.len() as u64)).unwrap()].clone();
        let of = t.clone().without_check().with_files(Arc::new(vec![file.clone()]));
        let (rows, uploads) = (crate::query::all_rows(&of).await.unwrap(), Uploads::default());
        let added = t.write_files(&rows, &uploads).await.unwrap().0;
        let sequence_numbers = vec![t.metadata().last_sequence_number() + 1; added.len()];
        let change = Change::Replace { removed: vec![file], added, sequence_numbers };
        let (t, _) = commit(&t, change, HashMap::new(), uploads).await.unwrap();
        by_another_program(&t, |_| ()).await;
    }

    async fn roll_back(&mut self) {
        let t = reopen(&self.store).table("iot.r").await.unwrap();
        let ids: Vec<i64> = crate::commit::history(&t).map(|s| s.snapshot_id()).collect();
        if !ids.is_empty() {
            let i = usize::try_from(self.below(ids.len().min(4) as u64)).unwrap();
            t.rollback(ids[i]).await.unwrap();
        }
    }

    /// A retention drops the oldest partitions, after a refresh.
    async fn drop_oldest(&mut self) {
        refresh_only(&self.store).await;
        self.check().await;
        let before = self.store.fork();
        let hours = format!("{}h", 48 + self.below(48));
        let raw = async || reopen(&self.store).table("iot.r").await.unwrap();
        raw().await.set_properties(&[("retention", Some(&hours))]).await.unwrap();
        crate::flush().await;
        let o = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
        maintain_with(&self.store, o).await.unwrap();
        raw().await.set_properties(&[("retention", None)]).await.unwrap();
        crate::flush().await;
        let end = raw().await.contract().dropped_before;
        // A record from before all times says that nothing was dropped.
        let end = end.filter(|end| *end > 0);
        if let Some(end) = end.filter(|end| self.dropped.as_ref().is_none_or(|(last, _)| end > last)) {
            self.dropped = Some((end, before));
        }
    }

    /// A load of two parts, which can have the same readings, while another process appends, or before it does. Publishing
    /// refreshes the rollups.
    async fn load(&mut self) {
        let on_conflict = if self.below(2) == 0 { OnConflict::Existing } else { OnConflict::Loaded };
        let t = reopen(&self.store).table("iot.r").await.unwrap();
        let load = t.load(&self.steps.len().to_string()).await.unwrap().on_conflict(on_conflict);
        for part in ["a", "b"] {
            load.add(part, &[rows(&self.some())]).await.unwrap();
        }
        let (new, at_once) = (self.some(), self.below(2) == 0);
        let append = async || {
            let t = reopen(&self.store).table("iot.r").await.unwrap();
            t.append(&[rows(&new)], no_maintenance()).await.unwrap();
        };
        let publish = async || load.publish().await.unwrap();
        if at_once {
            tokio::join!(append(), publish());
            refresh_only(&self.store).await;
        } else {
            append().await;
            publish().await;
        }
        crate::flush().await;
        self.check().await;
    }

    /// Two processes refresh at once, and a third appends meanwhile, or not.
    async fn refresh_twice(&mut self) {
        let new = if self.below(2) == 0 { self.some() } else { vec![] };
        let append = async {
            if !new.is_empty() {
                let t = reopen(&self.store).table("iot.r").await.unwrap();
                t.append(&[rows(&new)], no_maintenance()).await.unwrap();
            }
        };
        tokio::join!(refresh_only(&self.store), refresh_only(&self.store), append);
        // What was appended too late for both.
        refresh_only(&self.store).await;
        self.check().await;
    }

    async fn step(&mut self) {
        let step = self.below(16);
        self.steps.push(
            [
                "append",
                "append",
                "append",
                "append",
                "append",
                "append",
                "change",
                "compact",
                "expire",
                "roll back",
                "refresh",
                "refresh",
                "rewrite",
                "drop",
                "refresh twice",
                "load",
            ][usize::try_from(step).unwrap()]
            .to_string(),
        );
        let only = |compact, expire| MaintainOptions {
            compact,
            expire,
            rollups: RollupRefresh::Never,
            ..MaintainOptions::default()
        };
        match step {
            0..=5 => {
                let new = self.some();
                let t = reopen(&self.store).table("iot.r").await.unwrap();
                t.append(&[rows(&new)], no_maintenance()).await.unwrap();
            }
            6 => self.change().await,
            7 => {
                maintain_with(&self.store, only(true, false)).await.unwrap();
            }
            8 => {
                maintain_with(&self.store, only(false, true)).await.unwrap();
            }
            9 if !self.drops => self.roll_back().await,
            13 if self.drops => self.drop_oldest().await,
            14 => Box::pin(self.refresh_twice()).await,
            15 => self.load().await,
            12 => self.rewrite().await,
            _ => {
                refresh_only(&self.store).await;
                self.check().await;
            }
        }
        crate::flush().await;
    }

    async fn check(&self) {
        let s = Session::new(reopen(&self.store));
        answer(&s, "SET timelake.rollup_routing = false").await.unwrap();
        for (name, width, keys) in ROLLUPS {
            let order = if keys.is_empty() { String::new() } else { format!(", {keys}") };
            let columns = format!("bucket{order}, n, m, total, lo, hi, mean, d");
            let of = |from: &str, part: &str| {
                format!("SELECT {columns} FROM {from} WHERE bucket {part} ORDER BY bucket{order}")
            };
            let mut from = ">= '1970-01-01'".to_string();
            if let Some((end, before)) = &self.dropped {
                let end = chrono::DateTime::from_timestamp_micros(*end).unwrap().format("'%Y-%m-%dT%H:%M:%S'");
                from = format!(">= {end}");
                let kept = of(&format!("iot.{name}"), &format!("< {end}"));
                let want = answer(&Session::new(reopen(before)), &kept).await.unwrap();
                assert_eq!(answer(&s, &kept).await.unwrap(), want, "{name}, dropped, after {:?}", self.steps);
            }
            let want = answer(&s, &of(&format!("({})", grouped(width, keys)), &from)).await.unwrap();
            let have = answer(&s, &of(&format!("iot.{name}"), &from)).await.unwrap();
            let missing: Vec<_> = want.lines().filter(|l| !have.contains(l)).collect();
            let wrong: Vec<_> = have.lines().filter(|l| !want.contains(l)).collect();
            assert_eq!(wrong, missing, "{name} after {:?}", self.steps);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_gives_what_the_readings_give() {
    let var = |name: &str, or| std::env::var(name).ok().and_then(|n| n.parse().ok()).unwrap_or(or);
    let first: u64 = var("FIRST_HISTORY", 0);
    let histories = first..first + var("HISTORIES", 24);
    let one = |seed| async move {
        let mut history = History::new(seed).await;
        for _ in 0..25 {
            history.step().await;
        }
        refresh_only(&history.store).await;
        history.check().await;
    };
    // All of them end before one that failed is reported: a panic here would cancel the others, and hide the reason.
    let run = |seed| async move { (seed, tokio::spawn(one(seed)).await) };
    let all: Vec<_> = futures::stream::iter(histories.map(run)).buffer_unordered(half_of_the_cores()).collect().await;
    let failed: Vec<_> = all.into_iter().filter(|(_, done)| done.is_err()).map(|(seed, _)| seed).collect();
    assert_eq!(failed, Vec::<u64>::new(), "histories that failed");
}

/// A table with a reading of 20 devices in each hour of two days, one of them the day before yesterday, and a rollup by
/// the hour.
async fn twenty_devices() -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    let o = TableOptions {
        time_column: Some("time".into()),
        series_key: vec!["device".into(), "site".into()],
        chunk: Some("1d".parse().unwrap()),
        ..TableOptions::default()
    };
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let all: Vec<_> =
        (0..48).flat_map(|h| (0..20).map(move |d| (days_ago(2) + h * HOUR, d, None, Some(1.0)))).collect();
    t.append(&[rows(&all)], no_maintenance()).await.unwrap();
    let hourly = format!("CREATE MATERIALIZED ROLLUP iot.r_hour AS {}", grouped("1 hour", "device, site"));
    answer(&Session::new(lake), &hourly).await.unwrap();
    crate::flush().await;
    store
}

/// Appends readings of `devices` at some minutes after the start of each of the `hours`.
async fn late(store: &Arc<FaultyStore>, devices: Range<i32>, hours: Range<i64>, minute: i64) {
    let new: Vec<_> = devices
        .flat_map(|d| hours.clone().map(move |h| (days_ago(2) + h * HOUR + minute * HOUR / 60, d, None, Some(2.0))))
        .collect();
    let t = reopen(store).table("iot.r").await.unwrap();
    t.append(&[rows(&new)], no_maintenance()).await.unwrap();
    crate::flush().await;
}

/// Another program replaces each file of the table by one with `change` made to its readings, if that changes any.
async fn changed_by_others(store: &Arc<FaultyStore>, change: impl Fn(Reading) -> Option<Reading>) {
    let t = reopen(store).table("iot.r").await.unwrap();
    let (uploads, mut removed, mut added) = (Uploads::default(), vec![], vec![]);
    for f in t.files().await.unwrap().iter() {
        let of = t.clone().without_check().with_files(Arc::new(vec![f.clone()]));
        let all = crate::query::all_rows(&of).await.unwrap();
        let old: Vec<_> = all.iter().flat_map(readings).collect();
        if old.iter().all(|r| change(*r) == Some(*r)) {
            continue;
        }
        // The insertion times of the readings that stay do so, too.
        let left = all.iter().map(|batch| {
            let new: Vec<_> = readings(batch).into_iter().map(&change).collect();
            let values = new.iter().map(|r| r.and_then(|r| r.3)).collect::<Float64Array>();
            let mut columns = batch.columns().to_vec();
            columns[3] = Arc::new(values);
            let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
            let stays = new.iter().map(|r| Some(r.is_some())).collect();
            arrow::compute::filter_record_batch(&batch, &stays).unwrap()
        });
        added.extend(t.write_files(&left.collect::<Vec<_>>(), &uploads).await.unwrap().0);
        removed.push(f.clone());
    }
    let (t, _) = commit(&t, Change::Overwrite { removed, added, latest: None }, HashMap::new(), uploads).await.unwrap();
    by_another_program(&t, |_| ()).await;
}

async fn set(store: &Arc<FaultyStore>, name: &str, value: &str) {
    let rollup = reopen(store).table("iot.r_hour").await.unwrap();
    rollup.set_properties(&[(name, Some(value))]).await.unwrap();
    crate::flush().await;
}

/// How many rows a refresh writes. The rollup has what the readings give then.
async fn refreshed(store: &Arc<FaultyStore>) -> u64 {
    refreshed_by(store).await.0
}

/// The same, and how many of those rows were computed only for the series that changed.
async fn refreshed_by(store: &Arc<FaultyStore>) -> (u64, u64) {
    let report = refresh_only(store).await;
    let s = Session::new(reopen(store));
    answer(&s, "SET timelake.rollup_routing = false").await.unwrap();
    let of =
        |from: &str| format!("SELECT bucket, device, n, m, total, lo, hi, mean, d FROM {from} ORDER BY bucket, device");
    let want = of(&format!("({})", grouped("1 hour", "device, site")));
    assert_eq!(answer(&s, &of("iot.r_hour")).await.unwrap(), answer(&s, &want).await.unwrap());
    (report.rollup_rows, report.rollup_rows_by_series)
}

#[tokio::test]
async fn a_refresh_writes_only_the_buckets_that_changed() {
    let store = twenty_devices().await;
    let only = |compact, expire| MaintainOptions {
        compact,
        expire,
        rollups: RollupRefresh::Never,
        ..MaintainOptions::default()
    };
    set(&store, "rollup-refresh-by", "series").await;
    assert_eq!(refreshed(&store).await, 0);
    late(&store, 3..5, 7..9, 1).await;
    assert_eq!(refreshed(&store).await, 4, "late readings");

    late(&store, 3..5, 7..9, 2).await;
    late(&store, 6..7, 30..31, 2).await;
    let merged = maintain_with(&store, only(true, false)).await.unwrap();
    assert!(merged.files_rewritten > 0);
    assert_eq!(refreshed(&store).await, 5, "late readings in a file that a compaction wrote");

    changed_by_others(&store, |r| (r.1 != 9).then_some(r)).await;
    assert_eq!(refreshed(&store).await, 0, "a device was deleted");
    changed_by_others(&store, |r| {
        Some(if r.1 == 2 && r.0 < days_ago(2) + 3 * HOUR { (r.0, r.1, r.2, None) } else { r })
    })
    .await;
    assert_eq!(refreshed(&store).await, 3, "readings were corrected");

    // What another program deleted from files with new readings.
    late(&store, 3..5, 7..9, 3).await;
    changed_by_others(&store, |r| (r.1 != 8).then_some(r)).await;
    assert_eq!(refreshed(&store).await, 4, "a device was deleted after late readings");

    late(&store, 0..20, 10..11, 3).await;
    assert_eq!(refreshed(&store).await, 20, "a reading of each device, without two that are gone");
}

/// Another program writes the file of each day again. Only the number of rows tells whether it deleted some.
#[tokio::test]
async fn deletes_from_large_files_are_refreshed_by_time() {
    let store = twenty_devices().await;
    let correct = |r: Reading| Some(if r.1 == 2 { (r.0, r.1, r.2, None) } else { r });
    changed_by_others(&store, correct).await;
    assert_eq!(refreshed_by(&store).await, (48, 48), "one device was corrected");
    changed_by_others(&store, |r| (r.1 != 9).then_some(r)).await;
    assert_eq!(refreshed_by(&store).await, (19 * 48, 0), "one device was deleted");

    // One of many files, with few of the readings of its hours.
    late(&store, 3..5, 7..9, 1).await;
    refreshed(&store).await;
    changed_by_others(&store, |r| (r.3 != Some(2.0) || r.1 != 3).then_some(r)).await;
    assert_eq!(refreshed(&store).await, 2, "the late readings of one device were deleted");
}

/// Once the snapshots are gone, nothing tells which readings of a merged file are new. All of its series and times count
/// then, and not more.
#[tokio::test]
async fn after_expiry_a_refresh_computes_what_the_merged_files_have() {
    let store = twenty_devices().await;
    // The rest of the first day stays in its files if no rows arrive for it.
    late(&store, 6..7, 24..48, 2).await;
    let only = |compact, expire| MaintainOptions {
        compact,
        expire,
        rollups: RollupRefresh::Never,
        ..MaintainOptions::default()
    };
    assert!(maintain_with(&store, only(true, false)).await.unwrap().files_rewritten > 0);
    // The snapshot of this one is the only one left.
    late(&store, 7..8, 24..25, 3).await;
    let t = reopen(&store).table("iot.r").await.unwrap();
    t.set_properties(&[("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))]).await.unwrap();
    crate::flush().await;
    maintain_with(&store, only(false, true)).await.unwrap();
    let left = reopen(&store).table("iot.r").await.unwrap().metadata().snapshots().count();
    assert_eq!(left, 1);
    assert_eq!(refreshed(&store).await, 20 * 24);
}

#[tokio::test]
async fn settings_choose_what_a_refresh_computes_and_writes() {
    let store = twenty_devices().await;
    late(&store, 3..4, 7..8, 1).await;
    late(&store, 3..4, 9..10, 1).await;
    let copies = store.fork();
    set(&store, "rollup-refresh-by", "time").await;
    assert_eq!(refreshed_by(&store).await, (2 * 20, 0), "each file has one bucket");
    set(&store, "rollup-refresh-by", "series").await;
    late(&store, 0..20, 5..6, 2).await;
    assert_eq!(refreshed_by(&store).await, (20, 20));

    assert_eq!(refreshed_by(&copies).await, (2, 2));
    late(&copies, 0..20, 5..6, 2).await;
    assert_eq!(refreshed_by(&copies).await, (20, 0), "all of the bucket");
    for (skip, rows) in [("false", 2), ("true", 0)] {
        set(&copies, "rollup-skip-equal-rows", skip).await;
        late(&copies, 3..4, 7..8, 1).await;
        late(&copies, 3..4, 9..10, 1).await;
        assert_eq!(refreshed(&copies).await, rows, "the same readings again");
    }
}

/// Loads readings of `devices` in each of the `hours`, and returns how many rows of the rollup were computed, and how many
/// of them only for the series that changed.
async fn loaded(
    store: &Arc<FaultyStore>,
    on_conflict: OnConflict,
    devices: Range<i32>,
    hours: Range<i64>,
) -> (u64, u64) {
    let at = |h: i64| days_ago(2) + h * HOUR;
    let all: Vec<_> = devices.flat_map(|d| hours.clone().map(move |h| (at(h), d, None, Some(5.0)))).collect();
    let load = reopen(store).table("iot.r").await.unwrap().load(&format!("{on_conflict} {hours:?}")).await.unwrap();
    let load = load.on_conflict(on_conflict);
    for (i, part) in all.chunks(3).enumerate() {
        load.add(&i.to_string(), &[rows(part)]).await.unwrap();
    }
    let done = load.publish().await.unwrap().1.rollups;
    crate::flush().await;
    assert_eq!(refreshed(store).await, 0, "publishing left nothing to compute");
    (done.rollup_rows, done.rollup_rows_by_series)
}

/// The table has a reading at each of these times. Loaded ones that count have a later insertion time than those, and
/// than the late one that was appended before them.
#[tokio::test]
async fn a_load_counts_as_a_change_of_its_series() {
    let store = twenty_devices().await;
    assert_eq!(refreshed(&store).await, 0);
    let mean = async |device| {
        let of = format!("SELECT sum(mean) AS mean, sum(n) AS n FROM iot.r_hour WHERE device = {device}");
        answer(&Session::new(reopen(&store)), &of).await.unwrap()
    };
    let before = mean(3).await;
    assert_eq!(loaded(&store, OnConflict::Loaded, 3..5, 7..12).await, (10, 10), "two devices for five hours");
    assert_ne!(mean(3).await, before, "the loaded readings count");
    let corrected = mean(3).await;
    late(&store, 3..4, 7..8, 0).await;
    assert_eq!(refreshed(&store).await, 1);
    assert_ne!(mean(3).await, corrected, "a reading that arrives after the load counts instead");

    let before = mean(6).await;
    // Every loaded reading loses against one that is there. Their files are new, so the buckets are computed.
    let (rows, _) = loaded(&store, OnConflict::Existing, 6..7, 20..23).await;
    assert!(rows <= 3, "{rows}");
    assert_eq!(mean(6).await, before);
    // New devices, for the whole time.
    assert_eq!(loaded(&store, OnConflict::Existing, 40..42, 0..48).await, (2 * 48, 2 * 48));
}

/// Another process compacts the rollup, or refreshes it too, while a refresh that compared its rows with the stored ones
/// commits. After a compaction, what it found still holds: the rows are the same, in other files. After another refresh
/// it looks again.
#[tokio::test]
async fn what_was_compared_holds_after_a_compaction_and_not_after_a_refresh() {
    // In one month, or its files are in two partitions, and there is nothing to compact.
    let _today = AnotherToday::fixed();
    for (skip, other_refresh) in [("false", false), ("true", false), ("false", true), ("true", true)] {
        let store = twenty_devices().await;
        set(&store, "rollup-refresh-by", "series").await;
        set(&store, "rollup-skip-equal-rows", skip).await;
        // A second file, to compact.
        late(&store, 3..5, 7..9, 1).await;
        assert_eq!(refreshed(&store).await, 4);
        late(&store, 4..7, 7..8, 2).await;
        changed_by_others(&store, |r| (r.1 != 9).then_some(r)).await;

        let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v");
        let refresh = tokio::spawn({
            let store = Arc::clone(&store);
            async move { refresh_only(&store).await }
        });
        held.arrived().await;
        if other_refresh {
            late(&store, 11..12, 7..8, 2).await;
            refresh_only(&store).await;
        } else {
            let o = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
            let (_, done) = reopen(&store).table("iot.r_hour").await.unwrap().maintain(o).await.unwrap();
            assert!(done.files_rewritten > 1, "{done:?}");
        }
        crate::flush().await;
        held.release();
        let done = refresh.await.unwrap();
        crate::flush().await;
        // The other refresh computed all there was.
        assert_eq!(done.rollup_rows, if other_refresh { 0 } else { 3 }, "skip: {skip}, {other_refresh}");
        assert_eq!(refreshed(&store).await, 0, "skip: {skip}, {other_refresh}");
    }
}

/// A bucket with more sites than fit in memory goes to the disk, in more files than the process may have open. The files
/// are sorted by device, so no site is done before all rows are read.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_writes_more_files_than_may_be_open() {
    const SITES: i32 = 400_000;
    let name = "rollup::series_histories::a_refresh_writes_more_files_than_may_be_open";
    if !crate::testing::has_few_open_files(32, name) {
        return;
    }
    let (lake, store) = faulty_lake();
    let o = TableOptions {
        time_column: Some("time".into()),
        series_key: vec!["device".into(), "site".into()],
        ..TableOptions::default()
    };
    let raw = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let by_site = "SELECT site, time_bucket(INTERVAL '1 hour', time) AS bucket, count(*) AS n, sum(value) AS total, \
                   avg(value) AS mean, min(value) AS lo, max(value) AS hi, first_value(value ORDER BY time) AS first, \
                   last_value(value ORDER BY time) AS last FROM iot.r GROUP BY site, bucket";
    answer(&Session::new(lake), &format!("CREATE MATERIALIZED ROLLUP iot.r_sites AS {by_site}")).await.unwrap();
    let all: Vec<Reading> = (0..SITES).map(|i| (days_ago(1), i % 1000, Some(i), Some(1.0))).collect();
    raw.append(&[rows(&all)], no_maintenance()).await.unwrap();
    crate::flush().await;
    let storage = crate::storage::Storage::from_store(store.clone(), "memory://test").refresh_within(2 << 20);
    let lake = Lake::with_storage(storage, "memory://test/wh");
    let rollup = "iot.r_sites".parse().unwrap();
    refresh(&lake, &rollup, None, RollupRefresh::Always, None, Limits::default()).await.unwrap();
    crate::flush().await;
    let of_all = "SELECT count(*), sum(n), sum(total) FROM iot.r_sites";
    let answer = answer(&Session::new(reopen(&store)), of_all).await.unwrap();
    let sums: Vec<_> = answer.lines().nth(3).unwrap().split('|').map(str::trim).collect();
    assert_eq!(sums, ["", "400000", "400000", "400000.0", ""], "{answer}");
}

/// Rollups that are refreshed together share what was found. One of them is made of a column that is gone.
#[tokio::test]
async fn a_rollup_of_a_lost_column_does_not_stop_the_others() {
    let store = twenty_devices().await;
    changed_by_others(&store, |r| Some(if r.1 == 2 { (r.0, r.1, r.2, None) } else { r })).await;
    let lake = reopen(&store);
    let raw = lake.table("iot.r").await.unwrap();
    let of = |rollup: &Table| Definition::of(rollup).unwrap();
    let rollup = lake.table("iot.r_hour").await.unwrap();
    let mut broken = of(&rollup);
    broken.aggregates.iter_mut().filter_map(|a| a.column.as_mut()).for_each(|column| *column = "lost".into());
    let search = search_for(&raw, &[of(&rollup), broken]);
    let done = refresh(&lake, rollup.name(), Some(&raw), RollupRefresh::Always, Some(&search), Limits::default())
        .await
        .unwrap();
    assert_eq!((done.rows, done.by_series), (48, 48));
}
