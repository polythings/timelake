//! Functions on incoming data, with real Python processes: what they do with rows as they arrive is what a replay of the
//! table comes to.
//!
//! The interpreter is `TIMELAKE_TEST_PYTHON`, or that of the repository's environment (`uv sync`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tempfile::TempDir;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::util::pretty::pretty_format_batches;
use timelake::{Lake, Session};
use timelake_ingest::{Batch, Config, Order, Payload, Pipeline, Replay, Replayed};

fn python() -> PathBuf {
    let own = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.venv/bin/python");
    std::env::var_os("TIMELAKE_TEST_PYTHON").map_or(own, PathBuf::from)
}

fn config(functions: &[&str], more: &str) -> Config {
    let program = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/functions/program.py");
    let functions: String = functions
        .iter()
        .map(|name| {
            let (program, python) = (program.display(), python());
            format!("  - {{name: {name}, program: {program}, python: {}, settle: 0s, {more}}}\n", python.display())
        })
        .collect();
    let yaml = format!(
        "name: plant
functions:
{functions}
outputs:
  table:
    name: iot.readings
    create:
      schema: time:timestamptz, room:string, tag:string, value:double
      time_column: time
      series_key: [room, tag]
"
    );
    let mut config = Config::from_yaml(&yaml).unwrap();
    config.buffer.max_age = Duration::from_millis(40);
    config
}

fn lake(dir: &TempDir) -> Lake {
    Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap()
}

/// Batches of rows with times around now, some of them late. With `corrects`, some rows take the place of earlier ones.
struct Source {
    random: StdRng,
    corrects: bool,
    sent: Vec<(i64, usize)>,
}

impl Source {
    fn batch(&mut self) -> String {
        let now = chrono::Utc::now().timestamp_micros();
        let count = self.random.random_range(1..30);
        let rows = (0..count).map(|_| {
            let series = self.random.random_range(0..8_usize);
            let late = if self.random.random_bool(0.1) { self.random.random_range(0..5_000_000) } else { 0 };
            let (time, series) = match self.sent.last() {
                Some(_) if self.corrects && self.random.random_bool(0.2) => {
                    self.sent[self.random.random_range(0..self.sent.len())]
                }
                _ => (now - late - self.random.random_range(0..100_000), series),
            };
            self.sent.push((time, series));
            let time = chrono::DateTime::from_timestamp_micros(time).unwrap().to_rfc3339();
            let value: f64 = self.random.random();
            let (room, tag) = (series % 4, series / 4);
            format!(r#"{{"time": "{time}", "room": "r{room}", "tag": "t{tag}", "value": {value}}}"#)
        });
        rows.collect::<Vec<_>>().join("\n")
    }

    async fn send(&mut self, pipeline: &Pipeline, batches: usize) {
        for _ in 0..batches {
            pipeline.push(Batch::new(Payload::Ndjson(self.batch().into()))).unwrap();
            tokio::time::sleep(Duration::from_millis(self.random.random_range(0..25))).await;
        }
    }
}

async fn query(lake: &Lake, sql: &str) -> Vec<RecordBatch> {
    Session::new(lake.clone()).sql(sql).await.unwrap().collect().await.unwrap()
}

/// The table `name` in a fixed order, without what a replay can't have: when a row was stored, and the numbers of the
/// events, which go up in the order in which they were stored.
async fn contents(lake: &Lake, name: &str) -> String {
    let rows = query(lake, &format!("SELECT * FROM {name}")).await;
    let Some(first) = rows.first() else { return String::new() };
    let schema = first.schema();
    let columns = schema.fields().iter().map(|field| field.name().as_str());
    let columns: Vec<_> = columns.filter(|name| !["_ingest_ts", "seq"].contains(name)).collect();
    let sql = format!("SELECT {0} FROM {name} ORDER BY {0}", columns.join(", "));
    pretty_format_batches(&query(lake, &sql).await).unwrap().to_string()
}

fn same(live: &str, replayed: &str) {
    let different = live.lines().zip(replayed.lines()).find(|(a, b)| a != b);
    assert!(live == replayed, "{} and {} lines, first {different:#?}", live.lines().count(), replayed.lines().count());
}

async fn replay(lake: &Lake, config: &Config, function: &str, order: Order) -> (Replayed, String, String) {
    let (rows, events) = (format!("iot.again_{function}"), format!("iot.again_{function}_events"));
    let mut replay = Replay::default();
    replay.order = order;
    replay.until = Some(chrono::Utc::now().timestamp_micros());
    replay.into = Some((rows.parse().unwrap(), events.parse().unwrap()));
    let replayed = replay.run(lake, config, function).await.unwrap();
    (replayed, contents(lake, &rows).await, contents(lake, &events).await)
}

/// Commits, restarts, timers, and rows that come late.
#[tokio::test]
async fn a_replay_comes_to_what_the_function_did() {
    for seed in 0..3 {
        let dir = TempDir::new().unwrap();
        let (lake, config) = (lake(&dir), config(&["smoothed"], "keep: 1s, max_rows: 100"));
        let mut source = Source { random: StdRng::seed_from_u64(seed), corrects: false, sent: vec![] };
        for _ in 0..3 {
            let pipeline = Pipeline::open_in(&lake, config.clone()).await.unwrap();
            source.send(&pipeline, 40).await;
            // Some timers are due now, and others when the next process runs.
            tokio::time::sleep(Duration::from_millis(source.random.random_range(0..400))).await;
            pipeline.close(Duration::from_secs(20)).await.unwrap();
            let stats = &pipeline.stats().functions["smoothed"];
            assert_eq!((stats.failures, &stats.failing), (0, &None), "{stats:?}");
        }
        let pipeline = Pipeline::open_in(&lake, config.clone()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        pipeline.close(Duration::from_secs(20)).await.unwrap();

        let (replayed, rows, events) = replay(&lake, &config, "smoothed", Order::Arrival).await;
        assert_eq!(replayed.seen, source.sent.len());
        same(&contents(&lake, "iot.readings_smoothed").await, &rows);
        let live = contents(&lake, "iot.readings_events").await;
        for state in ["raised", "cleared", "fired", "ask"] {
            assert!(live.contains(state), "no event {state}: {live}");
        }
        same(&live, &events);
    }
}

/// Rows that come late or replace others change the results of a metric that were stored before.
#[tokio::test]
async fn a_metric_is_what_all_rows_come_to() {
    for seed in 0..3 {
        let dir = TempDir::new().unwrap();
        let (lake, config) = (lake(&dir), config(&["rolling"], "keep: 1s, max_rows: 100"));
        let mut source = Source { random: StdRng::seed_from_u64(seed), corrects: true, sent: vec![] };
        for _ in 0..3 {
            let pipeline = Pipeline::open_in(&lake, config.clone()).await.unwrap();
            source.send(&pipeline, 40).await;
            pipeline.close(Duration::from_secs(20)).await.unwrap();
            let stats = &pipeline.stats().functions["rolling"];
            assert_eq!((stats.failures, &stats.failing), (0, &None), "{stats:?}");
        }
        let (_, rows, _) = replay(&lake, &config, "rolling", Order::EventTime).await;
        same(&contents(&lake, "iot.readings_rolling").await, &rows);
        let expected = "SELECT time, room, tag, round(avg(value) OVER last, 9) AS mean, count(*) OVER last AS count
             FROM iot.readings
             WINDOW last AS (PARTITION BY room, tag ORDER BY time
                             RANGE BETWEEN INTERVAL '2999999 microseconds' PRECEDING AND CURRENT ROW)
             ORDER BY room, tag, time";
        let live = "SELECT time, room, tag, mean, count FROM iot.readings_rolling ORDER BY room, tag, time";
        let [expected, live] = [expected, live].map(|sql| query(&lake, sql));
        let count = |rows: &[RecordBatch]| rows.iter().map(RecordBatch::num_rows).sum::<usize>();
        let (expected, live) = (expected.await, live.await);
        assert_eq!(count(&expected), count(&live));
        // By way of sums that are rounded in another order.
        assert_eq!(means(&expected), means(&live));
    }
}

fn means(rows: &[RecordBatch]) -> Vec<(i64, i64)> {
    use timelake::arrow::array::AsArray;
    use timelake::arrow::datatypes::{Float64Type, Int64Type};
    let mut all = vec![];
    for batch in rows {
        let (mean, count) =
            (batch.column(3).as_primitive::<Float64Type>(), batch.column(4).as_primitive::<Int64Type>());
        #[expect(clippy::cast_possible_truncation, reason = "between 0 and 1")]
        all.extend(mean.values().iter().zip(count.values()).map(|(mean, n)| ((mean * 1e6).round() as i64, *n)));
    }
    all
}

/// The rows are stored whatever a function does, and it goes on once it is repaired.
#[tokio::test]
async fn a_function_that_fails_or_hangs_stops_nothing_else() {
    let dir = TempDir::new().unwrap();
    let (lake, config) = (lake(&dir), config(&["fails", "hangs", "smoothed"], "timeout: 1s"));
    let pipeline = Pipeline::open_in(&lake, config).await.unwrap();
    let send = async |value: f64| {
        let time = chrono::Utc::now().to_rfc3339();
        let row = format!(r#"{{"time": "{time}", "room": "p", "tag": "t", "value": {value}}}"#);
        pipeline.push(Payload::Ndjson(row.into())).unwrap().committed().await.unwrap();
    };
    send(1.0).await;
    send(13.0).await;
    send(2.0).await;
    let failing = async |name: &str, why: &str| {
        for _ in 0..200 {
            let stats = pipeline.stats().functions[name].clone();
            if stats.failing.as_ref().is_some_and(|failing| failing.contains(why)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{:?}", pipeline.stats().functions[name]);
    };
    failing("fails", "unlucky").await;
    failing("hangs", "no answer within 1s").await;
    let smoothed = async || {
        for _ in 0..200 {
            if pipeline.stats().functions["smoothed"].rows == 3 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{:?}", pipeline.stats().functions["smoothed"]);
    };
    smoothed().await;
    let _ = pipeline.close(Duration::from_secs(3)).await;
}
