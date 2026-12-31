//! Rollups with distributions (spec 49), through all that a refresh does (spec 27): late readings of some series,
//! corrections, deletes, compactions, expiry, steps, little memory, and wider rollups from narrower ones. The states are
//! those of the raw rows, bit for bit, and what is read from them is as close to the readings as the docs say.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float64Type, Int32Type, TimeUnit, TimestampMicrosecondType};
use futures::StreamExt;
use lakekit_core::{Rng, SeededRng};

use super::deleted_rows::{HOUR, change_rows, refresh_only};
use super::tests::{DAY, days_ago, maintain_with};
use super::*;
use crate::storage::Storage;
use crate::testing::{FaultyStore, answer, faulty_lake, half_of_the_cores, no_maintenance, opts, reopen, schema};
use crate::{MaintainOptions, Session, TableOptions};

/// The rollup of a day is computed from the one of an hour.
const ROLLUPS: [(&str, &str); 2] = [("r_hour", "1 hour"), ("r_day", "1 day")];
const AGGREGATES: &str =
    "count(value) AS n, distribution(value) AS by_rows, time_weighted_distribution(time, value) AS by_time";
const DEVICES: i32 = 7;
const MINUTE: i64 = HOUR / 60;

type Reading = (i64, i32, Option<f64>);

fn rows(readings: &[Reading]) -> RecordBatch {
    let times = TimestampMicrosecondArray::from_iter_values(readings.iter().map(|r| r.0)).with_timezone("UTC");
    let columns: Vec<ArrayRef> = vec![
        Arc::new(times),
        Arc::new(Int32Array::from_iter_values(readings.iter().map(|r| r.1))),
        Arc::new(readings.iter().map(|r| r.2).collect::<Float64Array>()),
    ];
    RecordBatch::try_new(Arc::new(schema()), columns).unwrap()
}

async fn append(store: &Arc<FaultyStore>, readings: &[Reading]) {
    let t = reopen(store).table("iot.r").await.unwrap();
    t.append(&[rows(readings)], no_maintenance()).await.unwrap();
    crate::flush().await;
}

async fn empty_table() -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    let o = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
    lake.create_table("iot.r", &schema(), o).await.unwrap();
    let s = Session::new(lake);
    for (name, width) in ROLLUPS {
        answer(&s, &format!("CREATE MATERIALIZED ROLLUP iot.{name} AS {}", grouped(width))).await.unwrap();
    }
    crate::flush().await;
    store
}

fn grouped(width: &str) -> String {
    format!(
        "SELECT time_bucket(INTERVAL '{width}', time) AS bucket, device, {AGGREGATES} FROM iot.r GROUP BY bucket, device"
    )
}

/// A session that reads the raw rows alone.
async fn unrouted(store: &Arc<FaultyStore>) -> Session {
    let s = Session::new(reopen(store));
    answer(&s, "SET timelake.rollup_routing = false").await.unwrap();
    s
}

struct History {
    store: Arc<FaultyStore>,
    random: SeededRng,
    steps: Vec<&'static str>,
}

impl History {
    fn below(&mut self, n: u64) -> i64 {
        i64::try_from(self.random.next_u64() % n).unwrap()
    }

    /// From 0 to 1.
    fn even(&mut self) -> f64 {
        f64::from(u32::try_from(self.random.next_u64() >> 32).unwrap()) / f64::from(u32::MAX)
    }

    fn normal(&mut self) -> f64 {
        (0..12).map(|_| self.even()).sum::<f64>() - 6.0
    }

    /// Each device has values of its own kind.
    fn value(&mut self, device: i32) -> Option<f64> {
        let pick = self.below(8);
        Some(match device {
            0 if pick < 3 => 0.0,
            0 => 1200.0 + 8.0 * self.normal(),
            1 => (2.0 * self.normal()).exp(),
            2 => f64::from(i32::try_from(pick).unwrap()) - 3.0,
            3 => -50.0 + 100.0 * self.even(),
            4 => match pick {
                0 => return None,
                1 => f64::NAN,
                2 => f64::INFINITY,
                3 => f64::NEG_INFINITY,
                4 => -0.0,
                5 => 1e-300,
                _ => 1e6 * self.normal(),
            },
            5 => 20.0 + self.normal(),
            _ => return None,
        })
    }

    /// Readings of some or all devices in some hours of three days. Hours are left out, device 5 has one in each, and
    /// others can come that the table has already.
    fn some(&mut self) -> Vec<Reading> {
        let (all, hours) = (self.below(3) == 0, 1 + self.below(6));
        let mut out = vec![];
        for _ in 0..hours {
            let start = days_ago(1 + self.below(3)) + self.below(8) * 3 * HOUR;
            for device in 0..DEVICES {
                if !all && self.below(4) > 0 {
                    continue;
                }
                let n = if device == 5 { 1 } else { 1 + self.below(400) };
                for _ in 0..n {
                    // Two hours, so that the last value of one holds until the next.
                    let at = start + self.below(2 * 3600) * MINUTE / 60;
                    out.push((at, device, self.value(device)));
                }
            }
        }
        out.sort_by_key(|r| (r.1, r.0));
        out.dedup_by_key(|r| (r.1, r.0));
        out
    }

    /// Another program takes out readings of a device, or puts others in their place.
    async fn change(&mut self) {
        let device = i32::try_from(self.below(4)).unwrap();
        let from = days_ago(1 + self.below(3)) + self.below(24) * HOUR;
        let until = from + [HOUR / 2, HOUR, DAY][usize::try_from(self.below(3)).unwrap()];
        let sql = format!("SELECT time, device, value FROM iot.r WHERE device = {device}");
        let there = readings(&unrouted(&self.store).await, &sql).await;
        let gone: Vec<_> = there.into_iter().filter(|r| (from..until).contains(&r.0)).collect();
        if gone.is_empty() {
            return;
        }
        let corrects = self.below(2) == 0;
        let new: Vec<_> = gone.iter().filter(|_| corrects).map(|r| (r.0, device, 77.0 + 3.0 * self.normal())).collect();
        change_rows(&self.store, |t, d| d == device && (from..until).contains(&t), &new).await;
    }

    async fn refresh(&mut self) {
        let way = self.below(4);
        self.steps.push(["refresh", "in steps", "little memory", "with a limit"][usize::try_from(way).unwrap()]);
        match way {
            0 => {
                refresh_only(&self.store).await;
            }
            1 | 2 => {
                let storage = Storage::from_store(self.store.clone(), "memory://test");
                let storage = if way == 1 { storage.refresh_in(500) } else { storage.refresh_within(2 << 20) };
                let lake = Lake::with_storage(storage, "memory://test/wh");
                for (name, _) in ROLLUPS {
                    let name = format!("iot.{name}").parse().unwrap();
                    refresh(&lake, &name, None, RollupRefresh::Always, None, Limits::default()).await.unwrap();
                    crate::flush().await;
                }
            }
            _ => {
                let part =
                    MaintainOptions { compact: false, expire: false, max_values: Some(3000), ..Default::default() };
                for run in 0.. {
                    let more = maintain_with(&self.store, part.clone()).await.unwrap().more_to_refresh;
                    self.check_queries().await;
                    if !more {
                        break;
                    }
                    assert!(run < 200, "no end after {:?}", self.steps);
                }
            }
        }
        self.check_rollups().await;
        self.check_queries().await;
    }

    async fn step(&mut self) {
        let step = self.below(10);
        let only = |compact, expire| MaintainOptions {
            compact,
            expire,
            rollups: RollupRefresh::Never,
            ..MaintainOptions::default()
        };
        match step {
            0..=3 => {
                self.steps.push("append");
                let new = self.some();
                if !new.is_empty() {
                    append(&self.store, &new).await;
                }
            }
            4 | 5 => {
                self.steps.push("change");
                self.change().await;
            }
            6 => {
                self.steps.push("compact and expire");
                maintain_with(&self.store, only(true, true)).await.unwrap();
            }
            _ => self.refresh().await,
        }
        crate::flush().await;
        self.check_queries().await;
    }

    /// Each rollup has what the raw rows give, bit for bit.
    async fn check_rollups(&self) {
        let s = unrouted(&self.store).await;
        for (name, width) in ROLLUPS {
            let of = |from: &str| format!("SELECT bucket, device, n, by_rows, by_time FROM {from} ORDER BY 1, 2");
            let want = answer(&s, &of(&format!("({})", grouped(width)))).await.unwrap();
            let have = answer(&s, &of(&format!("iot.{name}"))).await.unwrap();
            assert!(have == want, "{name} after {:?}", self.steps);
        }
    }

    /// Queries give the same with the rollups and without them, whether these are up to date or not.
    async fn check_queries(&self) {
        let (routed, raw) = (Session::new(reopen(&self.store)), unrouted(&self.store).await);
        let part = format!("WHERE time >= to_timestamp_micros({})", days_ago(3) + HOUR + HOUR / 2);
        for (bucket, filter) in [
            ("time_bucket(INTERVAL '1 hour', time)", ""),
            ("time_bucket(INTERVAL '1 day', time)", ""),
            ("time_bucket(INTERVAL '2 days', time)", ""),
            ("1", part.as_str()),
        ] {
            let sql = format!(
                "SELECT {bucket} AS b, device, distribution(value) AS by_rows,
                 time_weighted_distribution(time, value) AS by_time FROM iot.r {filter} GROUP BY 1, 2 ORDER BY 1, 2"
            );
            let (have, want) = (answer(&routed, &sql).await.unwrap(), answer(&raw, &sql).await.unwrap());
            assert!(have == want, "{sql} after {:?}", self.steps);
        }
    }

    /// What is read from the distributions, with rollups, is within the stated errors of what the readings say.
    async fn check_errors(&self) {
        let raw = readings(&unrouted(&self.store).await, "SELECT time, device, value FROM iot.r").await;
        let s = Session::new(reopen(&self.store));
        for (width, micros) in [("1 hour", HOUR), ("1 day", DAY)] {
            let mut buckets: BTreeMap<(i64, i32), Vec<(i64, f64)>> = BTreeMap::new();
            for &(time, device, value) in &raw {
                let bucket = buckets.entry((time.div_euclid(micros) * micros, device)).or_default();
                bucket.extend(value.map(|value| (time, value)));
            }
            for (function, by_time) in
                [("distribution(value)", false), ("time_weighted_distribution(time, value)", true)]
            {
                let quantiles = QUANTILES.map(|q| format!("distribution_quantile(d, {q})")).join(", ");
                let sql = format!(
                    "SELECT b, device, distribution_bins(d), distribution_share(d, 0, 100), distribution_mean(d),
                     {quantiles} FROM (SELECT time_bucket(INTERVAL '{width}', time) AS b, device, {function} AS d
                     FROM iot.r GROUP BY 1, 2)"
                );
                let mut found = 0;
                for batch in s.sql(&sql).await.unwrap().collect().await.unwrap() {
                    let (times, devices) = keys(&batch);
                    for row in 0..batch.num_rows() {
                        let key = (times.value(row), devices.value(row));
                        let held = Held::of(buckets.get_mut(&key).unwrap(), by_time);
                        held.check(&batch, row, &format!("{function}, {width}, {key:?}, after {:?}", self.steps));
                        found += 1;
                    }
                }
                assert_eq!(found, buckets.len(), "{width} after {:?}", self.steps);
            }
        }
    }
}

const QUANTILES: [f64; 6] = [0.0, 0.05, 0.07, 0.5, 0.95, 1.0];

/// The finite values of a bucket in order, each with its weight.
struct Held(Vec<(f64, i64)>);

impl Held {
    fn of(readings: &mut [(i64, f64)], by_time: bool) -> Self {
        readings.sort_by_key(|r| r.0);
        let mut values: Vec<(f64, i64)> = if by_time {
            readings.windows(2).map(|pair| (pair[0].1, pair[1].0 - pair[0].0)).collect()
        } else {
            readings.iter().map(|r| (r.1, 1)).collect()
        };
        values.retain(|(value, _)| value.is_finite());
        // As near to 0 as this, values count as 0.
        for (value, _) in &mut values {
            *value = if value.abs() < 1e-290 { 0.0 } else { *value };
        }
        values.sort_by(|a, b| a.0.total_cmp(&b.0));
        Self(values)
    }

    fn weight(&self, is_meant: impl Fn(f64) -> bool) -> i64 {
        self.0.iter().filter(|(value, _)| is_meant(*value)).map(|(_, weight)| weight).sum()
    }

    /// Compares the bins, the share from 0 to 100, the mean, and the [`QUANTILES`] in `row` with the values.
    #[expect(clippy::cast_precision_loss, reason = "microseconds of some days")]
    fn check(&self, batch: &RecordBatch, row: usize, case: &str) {
        let total = self.weight(|_| true);
        let number = |i: usize| {
            let column = batch.column(i).as_primitive::<Float64Type>();
            column.is_valid(row).then(|| column.value(row))
        };
        if self.0.is_empty() {
            assert!((3..5 + QUANTILES.len()).all(|i| number(i).is_none()), "no values, but an answer: {case}");
            return;
        }
        let bins = batch.column(2).as_list::<i32>().value(row);
        let column = |i: usize| bins.as_struct().column(i).as_primitive::<Float64Type>().values().to_vec();
        let bins: Vec<_> = column(0).into_iter().zip(column(1)).zip(column(2)).collect();
        assert!(bins.len() <= 129, "{} bins, {case}", bins.len());
        // Each bin has the weight of the values in it, so no value is in another one.
        // A single value is a bin without width. Zeros have one of their own.
        let in_bin = |value: f64, (low, high): (f64, f64)| {
            if low < high { low <= value && value < high && value != 0.0 } else { low <= value && value <= low }
        };
        for &(range, share) in &bins {
            let weight = self.weight(|value| in_bin(value, range));
            assert!((share * total as f64 - weight as f64).abs() < 0.5, "{range:?}: {share} of {total}, {case}");
        }
        let width = bins.iter().map(|((low, high), _)| high - low).fold(0.0, f64::max);
        let mut distinct: Vec<f64> = self.0.iter().map(|v| v.0).filter(|v| *v != 0.0).collect();
        distinct.dedup();
        assert!(distinct.len() > 128 || width == 0.0, "{} values aren't kept as they are, {case}", distinct.len());

        for (i, q) in QUANTILES.iter().enumerate() {
            let mut before = 0;
            // The first value that this share of the weight is at or below.
            let least = q * total as f64 * (1.0 - 1e-12);
            let exact = self.0.iter().find(|(_, weight)| {
                before += weight;
                before as f64 >= least
            });
            let (exact, found) = (exact.unwrap().0, number(5 + i).unwrap());
            assert!((found - exact).abs() <= width, "quantile {q}: {found}, not {exact} ± {width}, {case}");
        }
        let share = |low: f64, high: f64| self.weight(|v| low < v && v <= high) as f64 / total as f64;
        let cut = |x: f64| bins.iter().find(|((low, high), _)| *low < x && x < *high).map_or(0.0, |(_, share)| *share);
        let (found, exact, bound) = (number(3).unwrap(), share(0.0, 100.0), cut(0.0) + cut(100.0) + 1e-9);
        assert!((found - exact).abs() <= bound, "share: {found}, not {exact} ± {bound}, {case}");
        let mean = self.0.iter().map(|(value, weight)| value * (*weight as f64 / total as f64)).sum::<f64>();
        let largest = self.0.iter().map(|v| v.0.abs()).fold(0.0, f64::max);
        let found = number(4).unwrap();
        assert!((found - mean).abs() <= width / 2.0 + largest * 1e-9, "mean: {found}, not {mean}, {case}");
    }
}

/// The time and the device of each row, which can come in another encoding than they were written in.
fn keys(batch: &RecordBatch) -> (TimestampMicrosecondArray, Int32Array) {
    let zone = Some("UTC".into());
    let times = cast(batch.column(0), &DataType::Timestamp(TimeUnit::Microsecond, zone)).unwrap();
    let devices = cast(batch.column(1), &DataType::Int32).unwrap();
    (times.as_primitive::<TimestampMicrosecondType>().clone(), devices.as_primitive::<Int32Type>().clone())
}

async fn readings(s: &Session, sql: &str) -> Vec<Reading> {
    let batches = s.sql(sql).await.unwrap().collect().await.unwrap();
    let of = |batch: &RecordBatch| -> Vec<Reading> {
        let ((times, devices), values) = (keys(batch), batch.column(2).as_primitive::<Float64Type>());
        let value = |i| values.is_valid(i).then(|| values.value(i));
        (0..batch.num_rows()).map(|i| (times.value(i), devices.value(i), value(i))).collect()
    };
    batches.iter().flat_map(of).collect()
}

/// `HISTORIES=500 FIRST_HISTORY=1000` runs others than CI does.
#[tokio::test(flavor = "multi_thread")]
async fn distributions_are_those_of_the_readings_whatever_happens() {
    let var = |name: &str, or| std::env::var(name).ok().and_then(|n| n.parse().ok()).unwrap_or(or);
    let first: u64 = var("FIRST_HISTORY", 0);
    let one = |seed| async move {
        let mut history = History { store: empty_table().await, random: SeededRng::new(seed), steps: vec![] };
        for _ in 0..14 {
            history.step().await;
        }
        history.refresh().await;
        history.check_errors().await;
    };
    let run = |seed| async move { (seed, tokio::spawn(one(seed)).await) };
    let all = futures::stream::iter((first..first + var("HISTORIES", 16)).map(run));
    let all: Vec<_> = all.buffer_unordered(half_of_the_cores()).collect().await;
    let failed: Vec<_> = all.into_iter().filter(|(_, done)| done.is_err()).map(|(seed, _)| seed).collect();
    assert_eq!(failed, Vec::<u64>::new(), "histories that failed");
}

/// Whether `sql` reads rollup `name`, and none of the raw table's files.
async fn reads_only(store: &Arc<FaultyStore>, name: &str, sql: &str) -> bool {
    let store = store.fork();
    answer(&Session::new(reopen(&store)), sql).await.unwrap();
    let read = store.read();
    let of = |table: &str| read.iter().any(|path| path.contains(&format!("iot/{table}/data/")));
    of(name) && !of("r")
}

/// A percentile for each bucket is read from the rollup, of its own width and of wider ones. The exact `quantile` and
/// `approx_quantile`, whose errors are others, are computed from the raw rows, and so is everything if the table or the
/// session says so.
#[tokio::test(flavor = "multi_thread")]
async fn only_distributions_are_read_from_a_rollup_with_them() {
    let store = empty_table().await;
    let value = |i: i64| Some((f64::from(i32::try_from(i).unwrap()) * 0.37).sin());
    // 120 an hour: with less than 64, the raw rows are as fast to read.
    let every = MINUTE / 2;
    let day: Vec<_> = (0..24 * 120).flat_map(|i| (0..2).map(move |d| (days_ago(2) + i * every, d, value(i)))).collect();
    append(&store, &day).await;
    refresh_only(&store).await;
    let of = |width: &str, value: &str| {
        format!("SELECT time_bucket(INTERVAL '{width}', time) AS b, device, {value} FROM iot.r GROUP BY 1, 2")
    };
    let p95 = "distribution_quantile(distribution(value), 0.95)";
    assert!(reads_only(&store, "r_hour", &of("1 hour", p95)).await);
    assert!(reads_only(&store, "r_day", &of("1 day", p95)).await);
    assert!(reads_only(&store, "r_day", &of("2 days", p95)).await);
    for exact in ["quantile(value, 0.95)", "approx_quantile(value, 0.95)"] {
        assert!(!reads_only(&store, "r_hour", &of("1 hour", exact)).await, "{exact}");
    }
    let raw = reopen(&store).table("iot.r").await.unwrap();
    raw.set_properties(&[("rollup-routing", Some("false"))]).await.unwrap();
    crate::flush().await;
    assert!(!reads_only(&store, "r_hour", &of("1 hour", p95)).await);
}

/// With little memory, a refresh of many series has more queries, and gives the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_with_little_memory_gives_the_same_states() {
    let store = empty_table().await;
    let value = |i: i64, d: i32| Some((f64::from(i32::try_from(i).unwrap()) * 0.37 + f64::from(d)).sin());
    let some = |d: i32| (0..6 * 150).map(move |i| (days_ago(2) + i * 24 * MINUTE / 60, d, value(i, d)));
    append(&store, &(0..200).flat_map(some).collect::<Vec<_>>()).await;
    let storage = Storage::from_store(store.clone(), "memory://test").refresh_within(4 << 20);
    let lake = Lake::with_storage(storage, "memory://test/wh");
    for (name, _) in ROLLUPS {
        let name = format!("iot.{name}").parse().unwrap();
        refresh(&lake, &name, None, RollupRefresh::Always, None, Limits::default()).await.unwrap();
        crate::flush().await;
    }
    let history = History { store, random: SeededRng::new(0), steps: vec!["little memory"] };
    history.check_rollups().await;
    history.check_queries().await;
}

/// A rollup whose states have another layout, from another version, can't take new ones.
#[tokio::test]
async fn a_state_of_another_layout_is_refused() {
    let store = empty_table().await;
    let rollup = reopen(&store).table("iot.r_hour").await.unwrap();
    let stored = rollup.schema();
    same_states(&rollup, &stored).unwrap();
    let DataType::Struct(fields) = stored.field_with_name("by_rows").unwrap().data_type() else { panic!("no struct") };
    let fewer = DataType::Struct(fields.iter().skip(1).cloned().collect());
    let other = arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new("by_rows", fewer, true)]);
    let refused = same_states(&rollup, &other).unwrap_err().to_string();
    assert!(refused.contains("stores by_rows in an older layout"), "{refused}");
}
