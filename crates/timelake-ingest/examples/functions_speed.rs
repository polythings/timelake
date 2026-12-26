//! How long the results of a function take from the arrival of the rows, and how much work they are (spec 49).
//!
//! ```bash
//! cargo run --release -p timelake-ingest --example functions_speed -- smooth --series 10000 --seconds 60
//! ```
//! Sends one row a second for each series, a twentieth of them every 50 ms. With `none` instead of a function's name it
//! only stores them. `job:SECONDS` computes the rolling mean of `mean` with SQL instead, so often, from the table.
//! `--warehouse` is a folder or a bucket, `--max-age` how long rows wait for others before a commit.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use timelake::arrow::array::{AsArray, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use timelake::arrow::datatypes::TimestampMicrosecondType;
use timelake::{AppendOptions, Lake, Session, Table, TableName, TableOptions};
use timelake_ingest::{Config, Payload, Pipeline};

const TICKS: usize = 20;

type Failure = Box<dyn std::error::Error + Send + Sync>;

struct Args {
    what: String,
    series: usize,
    seconds: u64,
    max_age: Duration,
    warehouse: Option<String>,
    python: PathBuf,
}

fn args() -> Result<Args, Failure> {
    let mut given = std::env::args().skip(1);
    let mut args = Args {
        what: given.next().ok_or("say which function, none, or job:SECONDS")?,
        series: 1_000,
        seconds: 60,
        max_age: Duration::from_secs(1),
        warehouse: None,
        python: "python3".into(),
    };
    while let (Some(name), Some(value)) = (given.next(), given.next()) {
        match name.as_str() {
            "--series" => args.series = value.parse()?,
            "--seconds" => args.seconds = value.parse()?,
            "--max-age" => args.max_age = Duration::from_millis(value.trim_end_matches("ms").parse()?),
            "--warehouse" => args.warehouse = Some(value),
            "--python" => args.python = value.into(),
            _ => return Err(format!("{name}?").into()),
        }
    }
    Ok(args)
}

fn rows(names: &[String], now: i64) -> Result<RecordBatch, Failure> {
    let times = TimestampMicrosecondArray::from(vec![now; names.len()]).with_timezone("UTC");
    let second = usize::try_from(now / 1_000_000)?;
    let values: Float64Array = (0..names.len()).map(|i| Some(60.0 + ((i + second) % 23) as f64)).collect();
    Ok(RecordBatch::try_from_iter([
        ("time", Arc::new(times) as _),
        ("device_id", Arc::new(StringArray::from_iter_values(names)) as _),
        ("value", Arc::new(values) as _),
    ])?)
}

/// Seconds of processor time that this process has taken. Linux only.
fn processor() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields: Vec<_> = stat.rsplit(')').next().unwrap_or_default().split_whitespace().collect();
    let ticks = |i: usize| fields.get(i).and_then(|n| n.parse::<f64>().ok()).unwrap_or(f64::NAN);
    (ticks(11) + ticks(12)) / 100.0
}

fn percentile(sorted: &[(f64, usize)], part: f64) -> f64 {
    let all: usize = sorted.iter().map(|(_, rows)| rows).sum();
    let mut below = 0;
    for (value, rows) in sorted {
        below += rows;
        if below as f64 >= part * all as f64 {
            return *value;
        }
    }
    f64::NAN
}

/// From the time of each row to the commit that has it in the table `name`, in seconds.
async fn ages(lake: &Lake, name: &str, after: i64) -> Result<Vec<(f64, usize)>, Failure> {
    let table = lake.table(&name.parse::<TableName>()?).await?;
    let mut found = vec![];
    for snapshot in table.metadata().snapshots() {
        if !["append", "overwrite"].contains(&snapshot.summary().operation.as_str()) {
            continue;
        }
        let committed = snapshot.timestamp_ms() * 1000;
        for batch in table.rows_of_append(snapshot.snapshot_id()).await?.unwrap_or_default() {
            let times = batch.column_by_name("time").ok_or("no time")?.as_primitive::<TimestampMicrosecondType>();
            let mut by_time = HashMap::new();
            times
                .values()
                .iter()
                .filter(|time| **time >= after)
                .for_each(|time| *by_time.entry(*time).or_insert(0) += 1);
            found.extend(by_time.into_iter().map(|(time, rows)| ((committed - time) as f64 / 1e6, rows)));
        }
    }
    found.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(found)
}

/// Computes the mean of the last five minutes for the rows after `done`, and appends it.
async fn job(lake: &Lake, results: Table, done: i64) -> Result<(Table, i64), Failure> {
    let newest = chrono::Utc::now().timestamp_micros();
    let sql = format!(
        "SELECT time, device_id, mean, readings FROM (
             SELECT time, device_id, avg(value) OVER last AS mean, count(*) OVER last AS readings FROM iot.readings
             WHERE time > to_timestamp_micros({done}) - INTERVAL '5 minutes'
             WINDOW last AS (PARTITION BY device_id ORDER BY time
                             RANGE BETWEEN INTERVAL '5 minutes' PRECEDING AND CURRENT ROW)
         ) WHERE time > to_timestamp_micros({done})"
    );
    let rows = Session::new(lake.clone()).sql(&sql).await?.collect().await?;
    let latest = rows
        .iter()
        .filter_map(|rows| rows.column(0).as_primitive::<TimestampMicrosecondType>().values().iter().max().copied());
    let latest = latest.max().unwrap_or(done).min(newest);
    if rows.iter().all(|rows| rows.num_rows() == 0) {
        return Ok((results, done));
    }
    Ok((results.append(&rows, AppendOptions::default()).await?.0, latest))
}

/// Computes the results of `mean` every `every`, for the rows after `done`.
async fn jobs(lake: Lake, every: Duration, mut done: i64) -> Result<(), Failure> {
    let schema = timelake::parse_schema("time:timestamptz, device_id:string, mean:double, readings:long")?;
    let options = TableOptions {
        time_column: Some("time".into()),
        series_key: vec!["device_id".into()],
        ..TableOptions::default()
    };
    let mut results = lake.create_table("iot.readings_mean", &schema, options).await?;
    let mut ticks = tokio::time::interval(every);
    ticks.tick().await;
    loop {
        ticks.tick().await;
        let begun = Instant::now();
        (results, done) = job(&lake, results, done).await?;
        println!("  a job took {:.3} s", begun.elapsed().as_secs_f64());
    }
}

fn config(args: &Args, is_function: bool) -> Result<Config, Failure> {
    let program = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/functions/speed.py");
    let functions = if is_function {
        format!("{{name: {}, program: {}, python: {}}}", args.what, program.display(), args.python.display())
    } else {
        String::new()
    };
    let mut config = Config::from_yaml(&format!(
        "{{name: speed, functions: [{functions}], outputs: {{table: {{name: iot.readings, create: {{
             schema: \"time:timestamptz, device_id:string, value:double\", time_column: time,
             series_key: [device_id]}}}}}}}}"
    ))?;
    config.buffer.max_age = args.max_age;
    Ok(config)
}

/// What was measured after the first seconds.
struct Measured {
    /// Processor time of this process, and the time that it took (s).
    used: f64,
    seconds: f64,
    /// Rows after this time count (µs).
    after: i64,
    /// The time in the function's process before that.
    in_program: Duration,
    /// How far the sender was behind at most.
    late: Duration,
    /// From the last arrival of a call to its results, as the pipeline says (s).
    delays: Vec<(f64, usize)>,
}

/// Sends one row a second for each series.
async fn send(args: &Args, pipeline: &Pipeline) -> Result<Measured, Failure> {
    let names: Vec<_> = (0..args.series).map(|i| format!("d{i:06}")).collect();
    let mut ticks = tokio::time::interval(Duration::from_millis(1_000 / TICKS as u64));
    // What the first calls do isn't counted.
    let warm = args.seconds.min(20) / 2;
    let (mut seen, mut from, mut late) = (0, 0.0, Duration::ZERO);
    let (mut after, mut in_program, mut delays) = (0, Duration::ZERO, vec![]);
    let status = || pipeline.stats().functions.get(&args.what).cloned().unwrap_or_default();
    for tick in 0..usize::try_from(args.seconds)? * TICKS {
        let due = ticks.tick().await;
        late = late.max(due.elapsed());
        if tick == usize::try_from(warm)? * TICKS {
            (from, after, in_program) = (processor(), chrono::Utc::now().timestamp_micros(), status().in_program);
        }
        let some = names.chunks(names.len().div_ceil(TICKS)).nth(tick % TICKS).unwrap_or_default();
        if !some.is_empty() {
            drop(pipeline.push(Payload::Arrow(vec![rows(some, chrono::Utc::now().timestamp_micros())?]))?);
        }
        let now = status();
        if let Some(delay) = now.delay.filter(|_| now.rows != seen) {
            delays.push((delay.as_secs_f64(), 1));
            seen = now.rows;
        }
    }
    delays.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(Measured { used: processor() - from, seconds: (args.seconds - warm) as f64, after, in_program, late, delays })
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let args = args()?;
    let folder = tempfile::tempdir()?;
    let warehouse = args.warehouse.clone().unwrap_or_else(|| folder.path().display().to_string());
    let lake = Lake::open(&warehouse, HashMap::new())?;
    let every = args.what.strip_prefix("job:").map(str::parse).transpose()?.map(Duration::from_secs);
    let is_function = args.what != "none" && every.is_none();
    let pipeline = Pipeline::open_in(&lake, config(&args, is_function)?).await?;
    let begin = chrono::Utc::now().timestamp_micros();
    let jobs = every.map(|every| tokio::spawn(jobs(lake.clone(), every, begin - 1)));
    let measured = send(&args, &pipeline).await?;
    pipeline.close(Duration::from_secs(120)).await?;
    if let Some(jobs) = jobs {
        jobs.abort();
        // An error of a job, unless it was stopped here.
        jobs.await.unwrap_or(Ok(()))?;
    }

    let stats = pipeline.stats();
    let function = stats.functions.get(&args.what).cloned().unwrap_or_default();
    let output = if is_function { format!("iot.readings_{}", args.what) } else { "iot.readings_mean".into() };
    let stored = ages(&lake, "iot.readings", measured.after).await?;
    let has_rows = args.what != "none" && lake.table(&output.parse::<TableName>()?).await.is_ok();
    let results = if has_rows { ages(&lake, &output, measured.after).await? } else { vec![] };
    let both = |all: &[(f64, usize)]| format!("{:.3} / {:.3}", percentile(all, 0.5), percentile(all, 0.99));
    let millions = args.series as f64 * measured.seconds / 1e6;
    let in_program = function.in_program.saturating_sub(measured.in_program).as_secs_f64();
    let Measured { used, seconds, late, delays, .. } = &measured;
    println!("{} series {} max_age {:?}: {} rows", args.what, args.series, args.max_age, stats.rows);
    println!("  the sender was {late:?} late at most");
    println!("  row to its commit: {} s; to the commit of its result: {} s (p50 / p99)", both(&stored), both(&results));
    println!("  last arrival to results, as the status says: {} s", both(delays));
    println!("  processor: {used:.1} s in {seconds:.0} s, {:.2} s per million rows", used / millions);
    println!("  the program: {in_program:.1} s, {:.2} s per million rows", in_program / millions);
    println!(
        "  results {}, events {}, calls {}, failures {}, failing {:?}",
        function.results, function.events, function.calls, function.failures, function.failing
    );
    Ok(())
}
