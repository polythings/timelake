//! Functions on incoming data, with real Python processes: what they do with rows as they arrive is what a replay of the
//! table comes to.
//!
//! They are left out unless you run them with `-- --ignored`. The interpreter is `TIMELAKE_TEST_PYTHON`, or that of the
//! repository's environment (`uv sync`).

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::{HashMap, HashSet};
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

fn yaml(functions: &[&str], more: &str) -> String {
    yaml_with("tests/functions/program.py", functions, more)
}

fn yaml_with(program: &str, functions: &[&str], more: &str) -> String {
    let program = Path::new(env!("CARGO_MANIFEST_DIR")).join(program);
    let functions = functions.iter().map(|name| {
        let (program, python) = (program.display(), python());
        format!("  - {{name: {name}, program: {program}, python: {}, settle: 0s, {more}}}\n", python.display())
    });
    let functions = functions.collect::<Vec<_>>().concat();
    format!(
        "name: plant
buffer: {{max_age: 40ms}}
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
    )
}

fn config(functions: &[&str], more: &str) -> Config {
    Config::from_yaml(&yaml(functions, more)).unwrap()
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
            let time = if self.corrects { time } else { self.new_time(time, series) };
            self.sent.push((time, series));
            let time = chrono::DateTime::from_timestamp_micros(time).unwrap().to_rfc3339();
            let value: f64 = self.random.random();
            let (room, tag) = (series % 4, series / 4);
            format!(r#"{{"time": "{time}", "room": "r{room}", "tag": "t{tag}", "value": {value}}}"#)
        });
        rows.collect::<Vec<_>>().join("\n")
    }

    /// `time`, or the next one at which the series has no row yet.
    fn new_time(&self, mut time: i64, series: usize) -> i64 {
        while self.sent.contains(&(time, series)) {
            time += 1;
        }
        time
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
    let only = |one: &str, other: &str| {
        let other: HashSet<_> = other.lines().collect();
        one.lines().filter(|line| !other.contains(line)).take(20).collect::<Vec<_>>().join("\n")
    };
    assert!(live == replayed, "only live:\n{}\nonly replayed:\n{}", only(live, replayed), only(replayed, live));
}

async fn replay(lake: &Lake, config: &Config, function: &str, order: Order) -> (Replayed, String, String) {
    let (rows, events) = (format!("iot.again_{function}"), format!("iot.again_{function}_events"));
    let mut replay = Replay::default();
    replay.order = order;
    replay.until = Some(chrono::Utc::now().timestamp_micros());
    replay.into = Some((rows.parse().unwrap(), events.parse().unwrap()));
    let replayed = replay.run_in(lake, config, function).await.unwrap();
    let has_rows = lake.table(&rows.parse().unwrap()).await.is_ok();
    let rows = if has_rows { contents(lake, &rows).await } else { String::new() };
    (replayed, rows, contents(lake, &events).await)
}

/// Commits, restarts, timers, and rows that come late.
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy"]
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

/// The example has a metric, a detector, and a control loop. A fan takes too much for two minutes, and a room gets warmer
/// than somebody wants it.
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy"]
async fn the_example_does_the_same_live_and_in_a_replay() {
    let functions = ["five_minutes", "fan_overloaded", "hold_temperature"];
    let dir = TempDir::new().unwrap();
    let config = Config::from_yaml(&yaml_with("examples/functions/rooms.py", &functions, "")).unwrap();
    let lake = lake(&dir);
    let pipeline = Pipeline::open_in(&lake, config.clone()).await.unwrap();
    let begin = chrono::Utc::now().timestamp_micros() - 300_000_000;
    for second in 0..300 {
        let time = chrono::DateTime::from_timestamp_micros(begin + second * 1_000_000).unwrap().to_rfc3339();
        let power = if (60..180).contains(&second) { 100 } else { 50 };
        // The control loop has nothing to do with a reading that is older than a minute.
        let temperature = 20 + (second - 250).max(0) / 10;
        let row =
            |tag: &str, value: i64| format!(r#"{{"time": "{time}", "room": "lab", "tag": "{tag}", "value": {value}}}"#);
        let rows = [row("set_point", 20), row("power", power), row("temperature", temperature)];
        pipeline.push(Batch::new(Payload::Ndjson(rows.join("\n").into()))).unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    pipeline.close(Duration::from_secs(20)).await.unwrap();

    for name in functions {
        let (replayed, rows, events) = replay(&lake, &config, name, Order::Arrival).await;
        assert_eq!(replayed.seen, 900);
        if name != "fan_overloaded" {
            same(&contents(&lake, &format!("iot.readings_{name}")).await, &rows);
        }
        let of_function = format!("(SELECT * FROM iot.readings_events WHERE rule = '{name}')");
        same(&contents(&lake, &of_function).await, &events);
        let expected: &[&str] = match name {
            "five_minutes" => &[],
            "fan_overloaded" => &["raised", "cleared"],
            _ => &["fired", "percent"],
        };
        assert!(expected.iter().all(|word| events.contains(word)), "{name}: {events}");
    }
}

/// Rows of two arrivals are committed together after a restart. The first ones look back from their own time, which is
/// further than the last ones do.
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy"]
async fn each_arrival_looks_back_from_its_own_rows() {
    let dir = TempDir::new().unwrap();
    let (lake, mut config) = (lake(&dir), config(&["smoothed"], ""));
    config.buffer.max_age = Duration::from_millis(500);
    let start = chrono::Utc::now();
    let send = |pipeline: &Pipeline, millis: i64| {
        let time = (start + chrono::TimeDelta::milliseconds(millis)).to_rfc3339();
        let row = format!(r#"{{"time": "{time}", "room": "r", "tag": "t", "value": 0.1}}"#);
        pipeline.push(Payload::Ndjson(row.into())).unwrap();
    };
    for sent in [vec![0], vec![1_900, 2_300, 5_000]] {
        let pipeline = Pipeline::open_in(&lake, config.clone()).await.unwrap();
        for millis in sent {
            send(&pipeline, millis);
        }
        pipeline.close(Duration::from_secs(20)).await.unwrap();
    }
    let seen = "SELECT seen FROM iot.readings_smoothed ORDER BY time";
    let expected = "+------+\n| seen |\n+------+\n| 1    |\n| 2    |\n| 2    |\n| 1    |\n+------+";
    assert_eq!(pretty_format_batches(&query(&lake, seen).await).unwrap().to_string(), expected);
}

/// Rows that come late or replace others change the results of a metric that were stored before.
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy"]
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

/// How many rows of each room the function has counted, and how many there are.
async fn counted(lake: &Lake) -> [String; 2] {
    let counted =
        "SELECT room, max(seen) AS n, round(last_value(sum ORDER BY seen), 6) AS sum FROM iot.readings_counts";
    let stored = "SELECT room, count(*) AS n, round(sum(value), 6) AS sum FROM iot.readings";
    let [counted, stored] = [counted, stored].map(|sql| format!("{sql} GROUP BY room ORDER BY room"));
    let text = |rows: Vec<RecordBatch>| pretty_format_batches(&rows).unwrap().to_string();
    [text(query(lake, &counted).await), text(query(lake, &stored).await)]
}

/// Two processes of one pipeline write at the same time, and one of them has the function: it gets the rows of both,
/// each once, also when the other one goes on with it.
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy"]
async fn processes_take_turns_with_a_function() {
    let dir = TempDir::new().unwrap();
    let (lake, config) = (lake(&dir), config(&["counts"], "takeover_after: 300ms, look_every: 100ms"));
    let mut source = Source { random: StdRng::seed_from_u64(7), corrects: false, sent: vec![] };
    let mut last: Option<Pipeline> = None;
    for _ in 0..5 {
        let next = Pipeline::open_in(&lake, config.clone()).await.unwrap();
        for _ in 0..10 {
            source.send(&next, 2).await;
            if let Some(last) = &last {
                source.send(last, 2).await;
            }
        }
        if let Some(last) = last.replace(next) {
            last.close(Duration::from_secs(20)).await.unwrap();
        }
    }
    let last = last.unwrap();
    let mut both = counted(&lake).await;
    for _ in 0..200 {
        if both[0] == both[1] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        both = counted(&lake).await;
    }
    assert_eq!(both[0], both[1]);
    last.close(Duration::from_secs(20)).await.unwrap();
    let stats = &last.stats().functions["counts"];
    assert_eq!((stats.failures, &stats.failing), (0, &None), "{stats:?}");
}

/// The rows are stored whatever a function does, and it goes on once it is repaired.
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy"]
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

/// The program is killed again and again, at any point. What it stored and wrote is what it would have come to without
/// that, and nothing is there twice.
#[cfg(all(unix, feature = "service"))]
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy"]
async fn a_program_that_is_killed_goes_on_where_it_was() {
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};

    struct Program(Child);
    impl Drop for Program {
        fn drop(&mut self) {
            // An error means that it has ended.
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let dir = TempDir::new().unwrap();
    let file = dir.path().join("pipeline.yaml");
    let config = yaml(&["smoothed", "counts"], "keep: 1s");
    let service = format!(
        "{config}warehouse: {}\ninputs: [{{type: http, name: web, listen: '127.0.0.1:0'}}]\nservice: {{listen: \
         '127.0.0.1:0'}}\n",
        dir.path().join("lake").display()
    );
    std::fs::write(&file, service).unwrap();
    let start = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_timelake-ingest"));
        command.env("TIMELAKE_INGEST_CONFIG", &file).env("RUST_LOG", "info").stderr(Stdio::piped());
        let mut program = Program(command.spawn().unwrap());
        let mut lines = BufReader::new(program.0.stderr.take().unwrap()).lines().map_while(Result::ok);
        let address = lines.find_map(|line| {
            let (_, rest) = line.split_once("listen=")?;
            rest.split(' ').next().map(str::to_string)
        });
        // Whoever writes to a pipe that nobody reads stands still.
        std::thread::spawn(move || lines.for_each(drop));
        (program, format!("http://{}/ingest", address.unwrap()))
    };

    let mut source = Source { random: StdRng::seed_from_u64(1), corrects: false, sent: vec![] };
    let client = reqwest::Client::new();
    let (mut program, mut url) = start();
    let mut kills = 0;
    for number in 0..150 {
        let batch = source.batch();
        let kill = source.random.random_bool(0.1).then(|| Duration::from_millis(source.random.random_range(0..150)));
        loop {
            let request = client.post(&url).header("Content-Type", "application/x-ndjson");
            let request = request.header("Idempotency-Key", number.to_string()).body(batch.clone()).send();
            let answer = async { request.await.ok().map(|answer| answer.status().as_u16()) };
            let answer = match kill.filter(|_| kills <= number / 5) {
                // Whether it was answered or not, it is sent again to the next process: that is what the id is for.
                Some(after) => {
                    let _ = tokio::time::timeout(after, answer).await;
                    kills += 1;
                    drop(program);
                    (program, url) = start();
                    None
                }
                None => answer.await,
            };
            match answer {
                Some(200) => break,
                None => {}
                Some(status) => panic!("{status}"),
            }
        }
    }
    assert!(kills > 5, "{kills}");
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(program);

    let lake = Lake::open(&dir.path().join("lake").display().to_string(), HashMap::new()).unwrap();
    let config = Config::from_yaml(&config).unwrap();
    // What the last process didn't come to.
    let pipeline = Pipeline::open_in(&lake, config.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    pipeline.close(Duration::from_secs(20)).await.unwrap();
    let [functions, stored] = counted(&lake).await;
    assert_eq!(functions, stored);
    let (replayed, rows, events) = replay(&lake, &config, "smoothed", Order::Arrival).await;
    assert_eq!(replayed.seen, source.sent.len());
    same(&contents(&lake, "iot.readings_smoothed").await, &rows);
    let live = query(&lake, "SELECT * FROM iot.readings_events WHERE rule = 'smoothed'").await;
    assert_ne!(live.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    same(&contents(&lake, "iot.readings_events").await, &events);
}
