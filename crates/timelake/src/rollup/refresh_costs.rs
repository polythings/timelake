//! What a refresh costs, by what it goes by (`rollup-refresh-by`). A measurement, for an optimized build:
//!
//! ```bash
//! SERIES=10000 EVERY=60 RUNS=3 cargo test --release -p timelake --lib rollup::refresh_costs -- --ignored --nocapture
//! ```
//!
//! `PLACE` is where the tables go (a temporary directory by default, or `s3://…`). `Costs::happen` has the scenarios,
//! and spec/decisions/0049-refresh-by-series.md what they gave.
//!
//! The peak of memory counts what the process still holds from before. For a peak of the refresh alone, `TABLE=name` keeps
//! the table: the first run, with `RUNS=0`, creates it for one scenario, and each later one refreshes its rollups.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Float64Type, Int32Type, Schema, TimeUnit};
use futures::StreamExt;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;
use crate::commit::{Change, commit};
use crate::storage::Uploads;
use crate::{AppendOptions, MaintainOptions, Session, TableOptions};

const SECOND: i64 = 1_000_000;
const HOUR: i64 = 3600 * SECOND;
const WIDTHS: [(&str, i64); 3] = [("1m", 60), ("1h", 3600), ("1d", 86400)];

fn var<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn schema() -> Schema {
    let time = Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, None), false);
    let values = ["value", "other", "third"].map(|name| Field::new(name, DataType::Float64, true));
    Schema::new([vec![time, Field::new("device", DataType::Int32, false)], values.to_vec()].concat())
}

/// Readings of some times and devices. The values look random, with one decimal as sensors have it, and a copy of a
/// reading has the same.
fn rows(at: &[(i64, i32)]) -> RecordBatch {
    let value = |k: i64| -> ArrayRef {
        Arc::new(Float64Array::from_iter_values(at.iter().map(|(t, d)| {
            let mut h = (t / SECOND).wrapping_mul(6_364_136_223_846_793_005);
            h ^= i64::from(*d).wrapping_mul(1_442_695_040_888_963_407);
            h = (h ^ (h >> 31)).wrapping_mul(k.wrapping_mul(2_862_933_555_777_941_757));
            f64::from(i32::try_from((h >> 33).rem_euclid(1000)).unwrap()) / 10.0
        })))
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMicrosecondArray::from_iter_values(at.iter().map(|r| r.0))),
        Arc::new(Int32Array::from_iter_values(at.iter().map(|r| r.1))),
        value(1),
        value(3),
        value(17),
    ];
    RecordBatch::try_new(Arc::new(schema()), columns).unwrap()
}

/// The most memory that the process used since the last call (MB). 0 where Linux doesn't say.
fn peak_mb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|l| l.starts_with("VmHWM")).unwrap_or("0 0").to_string();
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    line.split_whitespace().nth(1).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) / 1024
}

struct Costs {
    place: String,
    /// How many series there are, and the seconds between the readings of one.
    series: i32,
    every: i64,
    /// The time of the readings that the rollups have.
    times: Range<i64>,
}

impl Costs {
    /// Opened again: with nothing in memory.
    fn lake(&self) -> Lake {
        Lake::open(&self.place, HashMap::new()).unwrap()
    }

    /// The readings of `devices` in `times`, each at a second of its own.
    fn readings(&self, devices: Range<i32>, times: &Range<i64>) -> Vec<(i64, i32)> {
        let step = self.every * SECOND;
        let of = |d: i32| {
            let phase = i64::from(d) % self.every * SECOND;
            let first = ceil(times.start - phase, step) + phase;
            (first..times.end).step_by(usize::try_from(step).unwrap()).map(move |t| (t, d))
        };
        devices.flat_map(of).collect()
    }

    async fn append(&self, at: &[(i64, i32)]) {
        let quiet = AppendOptions { maintain: Some(false), ..AppendOptions::default() };
        let t = self.lake().table("iot.r").await.unwrap();
        t.append(&[rows(at)], quiet).await.unwrap();
    }

    async fn maintain(&self, expire: bool) {
        let o = MaintainOptions { rollups: RollupRefresh::Never, expire, ..MaintainOptions::default() };
        self.lake().table("iot.r").await.unwrap().maintain(o).await.unwrap();
    }

    async fn create(&self) {
        let own = [("auto-maintain", "false"), ("max-snapshots", "10000"), ("snapshot-retention", "10d")];
        let o = TableOptions {
            time_column: Some("time".into()),
            series_key: vec!["device".into()],
            chunk: Some("1d".parse().unwrap()),
            properties: own.map(|(key, value)| (format!("timelake.{key}"), value.to_string())).into(),
            ..TableOptions::default()
        };
        self.lake().create_table("iot.r", &schema(), o).await.unwrap();
        for start in self.times.clone().step_by(usize::try_from(HOUR).unwrap()) {
            self.append(&self.readings(0..self.series, &(start..start + HOUR))).await;
        }
        self.maintain(true).await;
        let s = Session::new(self.lake());
        for (name, _) in WIDTHS {
            let sql = format!("CREATE MATERIALIZED ROLLUP iot.r_{name} AS {}", Self::query(name));
            s.sql(&format!("{sql} WITH (refresh_interval = 'off')")).await.unwrap().collect().await.unwrap();
            // Many rows came at once. If they aren't merged now, the first refresh does it, which would count as its cost.
            let o = MaintainOptions { rollups: RollupRefresh::Never, expire: false, ..MaintainOptions::default() };
            self.lake().table(&format!("iot.r_{name}")).await.unwrap().maintain(o).await.unwrap();
        }
    }

    fn query(name: &str) -> String {
        let width = WIDTHS.iter().find(|(n, _)| *n == name).unwrap().1;
        format!(
            "SELECT device, time_bucket(INTERVAL '{width} seconds', time) AS bucket, count(*) AS n, sum(value) AS total, \
             min(value) AS lo, max(value) AS hi, avg(other) AS mean, max(third) AS top FROM iot.r \
             GROUP BY device, bucket"
        )
    }

    /// Another program deletes a device: it writes the files again without it.
    async fn delete(&self, device: i32) {
        let t = self.lake().table("iot.r").await.unwrap();
        let (uploads, mut removed, mut added) = (Uploads::default(), vec![], vec![]);
        for f in t.files().await.unwrap().iter() {
            let of = t.clone().without_check().with_files(Arc::new(vec![f.clone()]));
            let left = crate::query::all_rows(&of).await.unwrap().into_iter().map(|rows| {
                let devices = rows.column_by_name("device").unwrap().as_primitive::<Int32Type>();
                let stays = devices.iter().map(|d| Some(d != Some(device))).collect();
                arrow::compute::filter_record_batch(&rows, &stays).unwrap()
            });
            added.extend(t.write_files(&left.collect::<Vec<_>>(), &uploads).await.unwrap().0);
            removed.push(f.clone());
        }
        let change = Change::Overwrite { added, removed, latest: None };
        commit(&t, change, HashMap::new(), uploads).await.unwrap();
    }

    /// A minute of readings in six appends, `late` percent of them up to six hours old and from one of `one_of` devices.
    async fn minute(&self, late: i32, one_of: i32) {
        let mut random = StdRng::seed_from_u64(7);
        let end = self.times.end;
        for i in 0..6 {
            let mut at = self.readings(0..self.series, &(end + i * 10 * SECOND..end + (i + 1) * 10 * SECOND));
            for r in &mut at {
                if random.random_range(0..100) < late {
                    let ago = random.random_range(0..6 * 3600) * SECOND;
                    *r = (r.0 - ago + 1, random.random_range(0..(self.series / one_of).max(1)));
                }
            }
            if !at.is_empty() {
                self.append(&at).await;
            }
        }
    }

    /// A new hour of readings in `count` files of one commit.
    async fn new_files(&self, count: usize, mixed: bool) {
        let mut at = self.readings(0..self.series, &(self.times.end..self.times.end + HOUR));
        at.sort_unstable();
        let per_file = at.len().div_ceil(count);
        let of_file = |i: usize| {
            if mixed {
                return at.iter().skip(i).step_by(count).copied().collect::<Vec<_>>();
            }
            at.chunks(per_file).nth(i).unwrap_or_default().to_vec()
        };
        let (t, uploads) = (self.lake().table("iot.r").await.unwrap(), Uploads::default());
        let files = (0..count).map(|i| rows(&of_file(i))).filter(|rows| rows.num_rows() > 0).map(|rows| {
            let (t, uploads) = (&t, &uploads);
            async move { t.write_files(&[rows], uploads).await.unwrap().0 }
        });
        let files: Vec<_> = futures::stream::iter(files.collect::<Vec<_>>()).buffer_unordered(16).collect().await;
        let change = Change::Append { files: files.concat(), latest: None, batch_ids: vec![] };
        commit(&t, change, HashMap::new(), uploads).await.unwrap();
    }

    /// What happens to the table before the refresh.
    async fn happen(&self, scenario: &str) {
        let (all, start, end) = (0..self.series, self.times.start, self.times.end);
        let new = self.series..self.series + 50;
        let minutes = |of: Range<i64>| of.step_by(usize::try_from(60 * SECOND).unwrap());
        match scenario {
            "now" => self.minute(0, 1).await,
            "late" => self.minute(2, 20).await,
            "late20" => self.minute(20, 20).await,
            // The late readings are of all devices.
            "spread" => self.minute(2, 1).await,
            "late-merged" => {
                self.minute(2, 20).await;
                self.maintain(false).await;
            }
            // One late reading of each device.
            "each" => {
                let mut random = StdRng::seed_from_u64(7);
                let mut late = |d| (end - random.random_range(0..6 * 3600) * SECOND + 1, d);
                self.append(&all.map(&mut late).collect::<Vec<_>>()).await;
            }
            // One late reading of one device, of the day before.
            "day" => {
                self.append(&[(end - 24 * HOUR + 1, 3)]).await;
                self.minute(0, 1).await;
            }
            // An hour that is there already.
            "copies" => self.append(&self.readings(all, &(end - 2 * HOUR..end - HOUR))).await,
            // 50 new devices, for the whole time of the others.
            "machine" => {
                let at: Vec<_> = new.flat_map(|d| minutes(start..end).map(move |t| (t, d))).collect();
                self.append(&at).await;
            }
            "delete" => self.delete(7).await,
            // No refresh for a day in which readings went on, 50 devices got their history, and all snapshots expired.
            "expired" => {
                for hour in 0..24 {
                    self.append(&self.readings(0..self.series, &(end + hour * HOUR..end + (hour + 1) * HOUR))).await;
                }
                self.append(&new.flat_map(|d| minutes(start..end).map(move |t| (t, d))).collect::<Vec<_>>()).await;
                let t = self.lake().table("iot.r").await.unwrap();
                let none = [("snapshot-retention", "0s"), ("min-snapshots", "1")];
                let none = none.map(|(key, value)| (format!("timelake.{key}"), value.to_string())).to_vec();
                update_properties(&t, |_| Ok((none.clone(), vec![]))).await.unwrap();
                self.maintain(true).await;
            }
            // A new hour in many files that nothing has merged yet: one after the other, or each with the whole hour.
            files if files.starts_with("files") => self.new_files(files[5..].parse().unwrap(), false).await,
            files if files.starts_with("mixed") => self.new_files(files[5..].parse().unwrap(), true).await,
            share => {
                // In each minute of an hour, this percentage of the devices has a late reading.
                let share: i32 = share.strip_prefix("share").unwrap().parse().unwrap();
                let mut random = StdRng::seed_from_u64(7);
                let mut at = vec![];
                for t in minutes(end - 2 * HOUR..end - HOUR) {
                    at.extend(all.clone().filter(|_| random.random_range(0..100) < share).map(|d| (t + 1, d)));
                }
                self.append(&at).await;
            }
        }
        crate::flush().await;
    }

    /// Whether the rollup has what the readings give, but for the last digits of sums.
    async fn is_right(&self, name: &str) -> bool {
        let s = Session::new(self.lake());
        s.sql("SET timelake.rollup_routing = false").await.unwrap().collect().await.unwrap();
        let sums = "sum(n), sum(total), sum(lo), sum(hi), sum(mean), sum(top), sum(n * (device % 1009)), \
                    sum(total * (date_part('epoch', bucket) % 9973))";
        let mut found = vec![];
        for from in [format!("({})", Self::query(name)), format!("iot.r_{name}")] {
            let rows = s.sql(&format!("SELECT count(*), {sums} FROM {from}")).await.unwrap().collect().await.unwrap();
            let values = rows[0].columns().iter().map(|c| {
                let c = arrow::compute::cast(c, &DataType::Float64).unwrap();
                assert!(c.is_valid(0));
                c.as_primitive::<Float64Type>().value(0)
            });
            found.push(values.collect::<Vec<_>>());
        }
        found[0].iter().zip(&found[1]).all(|(a, b)| (a - b).abs() <= 1e-9 * a.abs())
    }

    /// Refreshes the rollups by `way` and prints what that took.
    async fn refresh(&self, scenario: &str, way: &str) {
        let (by, skip) = way.strip_suffix("+skip").map_or((way, "false"), |by| (by, "true"));
        for (name, _) in WIDTHS {
            let table = self.lake().table(&format!("iot.r_{name}")).await.unwrap();
            let own = [(property::ROLLUP_REFRESH_BY, by), (property::ROLLUP_SKIP_EQUAL_ROWS, skip)];
            let own = own.map(|(key, value)| (key.to_string(), value.to_string())).to_vec();
            update_properties(&table, |_| Ok((own.clone(), vec![]))).await.unwrap();
        }
        crate::flush().await;
        let lake = self.lake();
        let raw = lake.table("iot.r").await.unwrap();
        let mut defs = vec![];
        for (name, _) in WIDTHS {
            defs.push(Definition::of(&lake.table(&format!("iot.r_{name}")).await.unwrap()).unwrap());
        }
        let search = search_for(&raw, &defs);
        for (name, _) in WIDTHS {
            let table: TableName = format!("iot.r_{name}").parse().unwrap();
            peak_mb();
            let (before, begun) = (lake.storage().request_stats(), Instant::now());
            let done = super::refresh(&lake, &table, None, RollupRefresh::Always, Some(&search), Limits::default())
                .await
                .unwrap();
            let (took, peak) = (begun.elapsed().as_secs_f64(), peak_mb());
            let of = lake.storage().request_stats().since(&before);
            let right = if var("CHECK", 1) == 1 { self.is_right(name).await.to_string() } else { "-".into() };
            println!(
                "| {scenario} | {way} | {name} | {took:.3} | {} | {} | {} | {} | {} | {peak} | {right} |",
                done.rows,
                of.bytes_read / 1024,
                of.bytes_written / 1024,
                of.get,
                of.put
            );
        }
        crate::flush().await;
    }

    async fn snapshot(&self, name: &str) -> i64 {
        self.lake().table(name).await.unwrap().metadata().current_snapshot_id().unwrap()
    }

    async fn roll_back(&self, name: &str, id: i64) {
        self.lake().table(name).await.unwrap().rollback(id).await.unwrap();
        crate::flush().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn refreshes() {
    let place = std::env::var("PLACE").unwrap_or_else(|_| std::env::temp_dir().join("timelake").display().to_string());
    let end = floor(chrono::Utc::now().timestamp_micros(), 24 * HOUR) - 36 * HOUR;
    let kept = std::env::var("TABLE").ok();
    let costs = Costs {
        place: format!("{place}/{}", kept.clone().unwrap_or_else(|| uuid::Uuid::new_v4().to_string())),
        series: var("SERIES", 1000),
        every: var("EVERY", 10),
        times: end - var("HOURS", 36) * HOUR..end,
    };
    let is_there = costs.lake().table("iot.r").await.is_ok();
    if !is_there {
        costs.create().await;
        crate::flush().await;
    }
    let scenarios = var("SCENARIOS", "now,late,late20,late-merged,each,day,copies,machine,delete,expired".to_string());
    let ways = var("WAYS", "time,auto,auto+skip".to_string());
    let ways: Vec<&str> = ways.split(',').collect();
    println!("| {} series | by | width | s | rows | KB read | KB written | GET | PUT | MB | right |", costs.series);
    println!("|---|---|---|---|---|---|---|---|---|---|---|");
    for scenario in scenarios.split(',') {
        let base = costs.snapshot("iot.r").await;
        if !is_there {
            costs.happen(scenario).await;
        }
        let mut rollups = vec![];
        for (name, _) in WIDTHS {
            let name = format!("iot.r_{name}");
            rollups.push((costs.snapshot(&name).await, name));
        }
        for run in 0..var("RUNS", 1usize) {
            // In another order each time, since the ones before can have warmed something up.
            let mut order = ways.clone();
            order.rotate_left(run % ways.len());
            for way in order {
                costs.refresh(scenario, way).await;
                for (id, name) in &rollups {
                    costs.roll_back(name, *id).await;
                }
            }
        }
        if scenario != "expired" && kept.is_none() {
            costs.roll_back("iot.r", base).await;
        }
    }
}
