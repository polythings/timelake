//! Whole pipelines on a lake in a temporary directory. A crash is a Tokio runtime that is shut
//! down while a commit is held at a chosen step: whatever wasn't written then never is.

use std::collections::HashSet;
use std::panic::Location;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use tempfile::TempDir;
use timelake::arrow::array::{
    ArrayRef, AsArray, DictionaryArray, Float64Array, Int8Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use timelake::arrow::datatypes::{Int64Type, Schema};
use timelake::{AppendOptions, BatchId, MaintainOptions, Session, TableOptions};
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;

use super::*;
use crate::config::EpochUnit;
use crate::destination::{AppendError, Appended, Part};
use crate::payload::{Message, Payload};
use crate::receipt::Committed;

mod changes;
#[cfg(feature = "kinesis")]
mod claims;
#[cfg(feature = "http")]
mod http;
mod limits;
mod maintenance;
mod memory;
mod messages;
mod order;
mod rules;

const LONG: Duration = Duration::from_secs(60);
/// Far longer than what is waited for takes, for tests that would otherwise wait for a bug.
const SOON: Duration = Duration::from_secs(15);

/// A pipeline that commits only when asked to, unless `more` says otherwise.
fn config(dir: &TempDir, more: &str) -> Config {
    let yaml = format!(
        "name: p\nwarehouse: {}\noutputs:\n  table:\n    name: iot.r\n    create:\n      \
         schema: 'time:timestamptz, device:string, value:double'\n      time_column: time\n      \
         series_key: [device]\n{more}",
        dir.path().display()
    );
    let mut config = Config::from_yaml_with(&yaml, |_| None).unwrap();
    if !more.contains("buffer:") {
        config.buffer.max_age = Duration::from_secs(3600);
    }
    config
}

fn lake(dir: &TempDir) -> Lake {
    Lake::open(&dir.path().display().to_string(), std::collections::HashMap::new()).unwrap()
}

/// A record of `device` at second `s`.
fn record(device: &str, s: u32) -> String {
    format!(r#"{{"time": "2026-01-01T00:{:02}:{:02}Z", "device": "{device}", "value": {s}}}"#, s / 60, s % 60)
}

/// An Arrow row of `device` at second `s`, with the value 1.
fn row(device: &str, s: i64) -> RecordBatch {
    let time = TimestampMicrosecondArray::from(vec![s * 1_000_000]).with_timezone("UTC");
    let columns: [(&str, ArrayRef); 3] = [
        ("time", Arc::new(time)),
        ("device", Arc::new(StringArray::from(vec![device]))),
        ("value", Arc::new(Float64Array::from(vec![1.0]))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn ndjson(lines: &[String]) -> Batch {
    Payload::Ndjson(lines.join("\n").into()).into()
}

/// Pushes `batch` and commits it. If that takes too long or fails, the error names the line that asked for it.
#[track_caller]
fn commit(pipeline: &Pipeline, batch: Batch) -> impl Future<Output = Committed> {
    let asked = Location::caller();
    async move {
        let receipt = pipeline.push(batch).unwrap();
        flushed(pipeline, asked).await.unwrap_or_else(|e| panic!("the flush of {asked}: {e}"));
        receipt.committed_within(SOON).await.unwrap_or_else(|e| panic!("the batch of {asked}: {e}"))
    }
}

/// Commits what `pipeline` holds. If that isn't over [`SOON`], the panic says which line `asked`, how long it waited, and
/// what the pipeline holds.
async fn flushed(pipeline: &Pipeline, asked: &Location<'_>) -> Result<(), WaitError> {
    let since = Instant::now();
    tokio::time::timeout(SOON, pipeline.flush()).await.unwrap_or_else(|_| {
        panic!("the commit of {asked} doesn't end, after {:?}: {:?}", since.elapsed(), pipeline.stats())
    })
}

/// The first column of a query's only row, over a lake opened anew.
async fn count(dir: &TempDir, sql: &str) -> i64 {
    let session = Session::new(lake(dir));
    let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

/// Rows in the output table's files, copies of a row included.
async fn stored(dir: &TempDir) -> u64 {
    let table = lake(dir).table("iot.r").await.unwrap();
    let snapshot = table.current_snapshot().cloned();
    snapshot.map_or(0, |s| s.summary().additional_properties["total-records"].parse().unwrap())
}

#[tokio::test]
async fn acknowledged_batches_are_in_the_table() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let lines = [record("a", 1), "{\"device\": 1}}".into(), record("b", 2)];
    let first = pipeline.push(ndjson(&lines).with_id("one")).unwrap();
    let second = pipeline.push(ndjson(&[record("c", 3)])).unwrap();
    let short = Duration::from_millis(50);
    assert_eq!(first.committed_within(short).await.unwrap_err(), WaitError::TimedOut(short));
    pipeline.flush().await.unwrap();

    let done = first.committed().await.unwrap();
    assert_eq!((done.rows, done.rejected, done.duplicate), (2, 1, false));
    assert_eq!(done.rejections[0].record, Some(1));
    assert_eq!(second.committed().await.unwrap().rows, 1);
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 3);
    let letters = "SELECT count(*) FROM iot.r_dead_letter WHERE pipeline = 'p' AND input = 'push' AND batch_id = 'one' \
                   AND record = 1 AND payload = '{\"device\": 1}}' AND encoding = 'text' AND reason LIKE 'not a JSON%'";
    assert_eq!(count(&dir, letters).await, 1);
    let stats = pipeline.stats();
    assert_eq!((stats.batches, stats.rows, stats.rejected, stats.held_batches, stats.held_bytes), (2, 3, 1, 0, 0));
    pipeline.close(LONG).await.unwrap();
    assert_eq!(pipeline.push(ndjson(&[])).unwrap_err(), PushError::Closed);
}

/// Every limit of the buffer commits by itself.
#[tokio::test]
async fn buffers_commit_by_rows_bytes_and_age() {
    for buffer in ["max_rows: 2, max_age: 1h", "max_bytes: 1B, max_age: 1h", "max_age: 1s"] {
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, &format!("buffer: {{{buffer}}}"))).await.unwrap();
        let receipt = pipeline.push(ndjson(&[record("a", 1), record("a", 2)])).unwrap();
        assert_eq!(receipt.committed_within(LONG).await.unwrap().rows, 2, "{buffer}");
    }
}

/// Batches that add few rows or none still fill the pipeline, so they have to be committed before
/// it refuses new ones.
#[tokio::test]
async fn batches_without_many_rows_are_committed_before_the_pipeline_is_full() {
    let dir = TempDir::new().unwrap();
    let small = "buffer: {max_age: 1h}\nlimits: {max_held_batches: 4}";
    let bad = "buffer: {max_age: 1h, max_bytes: 100B}";
    for (more, line) in [(small, record("a", 1)), (bad, "x".repeat(60))] {
        let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
        let receipts = [0, 1].map(|_| pipeline.push(ndjson(std::slice::from_ref(&line))).unwrap());
        for receipt in receipts {
            receipt.committed_within(LONG).await.unwrap();
        }
    }
}

/// Closing commits what is buffered; dropping every handle does too.
#[tokio::test]
async fn closing_commits_what_is_held() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let receipt = pipeline.push(ndjson(&[record("a", 1)])).unwrap();
    pipeline.close(LONG).await.unwrap();
    assert_eq!(receipt.committed().await.unwrap().rows, 1);
    pipeline.close(LONG).await.unwrap();

    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let receipt = pipeline.push(ndjson(&[record("a", 2)])).unwrap();
    drop(pipeline);
    assert_eq!(receipt.committed_within(LONG).await.unwrap().rows, 1);
}

/// Batches with an id are committed once each, whether they are sent again while the first is in
/// the pipeline, after it, or to another process.
#[tokio::test]
async fn a_batch_sent_again_is_written_once() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let batch = ndjson(&[record("a", 1)]).with_id("one");
    let (first, again) = (pipeline.push(batch.clone()).unwrap(), pipeline.push(batch.clone()).unwrap());
    let other = pipeline.push(ndjson(&[record("a", 2)]).with_id("two")).unwrap();
    pipeline.flush().await.unwrap();
    assert!(!first.committed().await.unwrap().duplicate && !again.committed().await.unwrap().duplicate);
    assert!(!other.committed().await.unwrap().duplicate);
    assert_eq!(pipeline.stats().batches, 2);

    let restarted = Pipeline::open(config(&dir, "")).await.unwrap();
    let later = restarted.push(batch).unwrap();
    // A batch without an id in the same flush isn't taken for a part of the duplicate.
    let unnamed = restarted.push(ndjson(&[record("a", 3)])).unwrap();
    restarted.flush().await.unwrap();
    let later = later.committed().await.unwrap();
    assert_eq!((later.rows, later.duplicate), (0, true));
    assert_eq!(unnamed.committed().await.unwrap().rows, 1);
    assert_eq!((restarted.stats().duplicates, stored(&dir).await), (1, 3));
}

/// Two gateways that count their batches from 1. An id is the input's own.
#[tokio::test]
async fn inputs_can_use_the_same_ids() {
    let dir = TempDir::new().unwrap();
    let more = "inputs: [{type: push, name: a}, {type: push, name: b}]";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let push = |pipeline: &Pipeline, input: &str, s: u32| {
        let batch = ndjson(&[record(input, s)]).with_id("1");
        pipeline.input(input).unwrap().push(batch).unwrap()
    };
    let receipts = [push(&pipeline, "a", 1), push(&pipeline, "b", 2)];
    pipeline.flush().await.unwrap();
    for receipt in receipts {
        let done = receipt.committed().await.unwrap();
        assert_eq!((done.rows, done.duplicate), (1, false));
    }
    assert_eq!((pipeline.stats().batches, stored(&dir).await), (2, 2));

    let restarted = Pipeline::open(config(&dir, more)).await.unwrap();
    // The id decides, whatever is in the batch.
    let receipts = [push(&restarted, "a", 1), push(&restarted, "b", 3)];
    restarted.flush().await.unwrap();
    for receipt in receipts {
        assert!(receipt.committed().await.unwrap().duplicate);
    }
    assert_eq!(stored(&dir).await, 2);
}

/// Every batch without a name would be a copy of the first one.
#[tokio::test]
async fn an_id_that_names_nothing_is_refused() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    for id in [String::new(), "x".repeat(1_000_000)] {
        let pushed = pipeline.push(ndjson(&[record("a", 1)]).with_id(id));
        assert!(pushed.is_err(), "{pushed:?}");
    }
    assert_eq!(pipeline.stats().held_batches, 0);
}

/// Without an insertion time the later commit wins, so commits have to follow the order of arrival.
#[tokio::test]
async fn the_last_value_to_arrive_wins_without_an_insertion_time() {
    let value = |value: u8| {
        let row = format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "value": {value}}}"#);
        Batch::new(Payload::Json(row.into()))
    };
    for batches in [
        vec![value(1), value(2).with_id("two")],
        vec![value(1).with_id("one"), value(2)],
        vec![value(3), value(1).with_id("one"), value(5), value(2)],
    ] {
        let dir = TempDir::new().unwrap();
        let schema = timelake::parse_schema("time:timestamptz, device:string, value:double").unwrap();
        let options = TableOptions {
            time_column: Some("time".into()),
            series_key: vec!["device".into()],
            ingest_time: Some(false),
            ..TableOptions::default()
        };
        lake(&dir).create_table("iot.r", &schema, options).await.unwrap();
        let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
        for batch in &batches {
            pipeline.push(batch.clone()).unwrap();
        }
        pipeline.flush().await.unwrap();
        assert_eq!(count(&dir, "SELECT CAST(value AS BIGINT) FROM iot.r").await, 2, "{batches:?}");
    }
}

/// Times order the copies of a row, so they ascend whatever the clock does.
#[test]
fn a_clock_set_back_does_not_reorder_batches() {
    let clock = [100, 105, 40, 41, 41, 200];
    let mut last = 0;
    let times = clock.map(|now| {
        last = next_time(last, now);
        last
    });
    assert_eq!(times, [100, 105, 106, 107, 108, 200]);
}

/// The batches of a flush are one commit, each known by its own id. Sent again among others, only the
/// others are written.
#[tokio::test]
async fn a_flush_is_one_commit_with_the_ids_of_its_batches() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    for (sent, new, commits) in [(vec![1, 2, 3], 3, 1), (vec![1, 2, 3], 0, 1), (vec![2, 4, 3, 5], 2, 2)] {
        let push = |s: &u32| pipeline.push(ndjson(&[record("a", *s)]).with_id(s.to_string())).unwrap();
        let receipts: Vec<_> = sent.iter().map(push).collect();
        pipeline.flush().await.unwrap();
        let mut written = 0;
        for receipt in receipts {
            let done = receipt.committed().await.unwrap();
            assert_eq!(done.duplicate, done.rows == 0);
            written += done.rows;
        }
        assert_eq!((written, pipeline.stats().commits), (new, commits), "{sent:?}");
    }
    assert_eq!(stored(&dir).await, 5);
}

/// The engine keeps the copy of a row that arrived last, also within a flush. So a batch sent again after its rows were
/// corrected undoes the correction, unless it has an id.
#[tokio::test]
async fn a_batch_sent_again_undoes_a_correction_only_without_an_id() {
    for (has_id, together, expected) in [(true, true, 2), (true, false, 2), (false, true, 1), (false, false, 1)] {
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
        let batch = |id: &str, value: u8| {
            let row = format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "value": {value}}}"#);
            let batch = Batch::new(Payload::Json(row.into()));
            if has_id { batch.with_id(id) } else { batch }
        };
        pipeline.push(batch("one", 1)).unwrap();
        pipeline.flush().await.unwrap();
        for batch in [batch("correction", 2), batch("one", 1)] {
            pipeline.push(batch).unwrap();
            if !together {
                pipeline.flush().await.unwrap();
            }
        }
        pipeline.flush().await.unwrap();
        let value = count(&dir, "SELECT CAST(value AS BIGINT) FROM iot.r").await;
        assert_eq!(value, expected, "id: {has_id}, one flush: {together}");
    }
}

/// Two processes given the same batch at the same time, each with other work in between.
#[tokio::test(flavor = "multi_thread")]
async fn two_processes_write_a_redelivered_batch_once() {
    let dir = TempDir::new().unwrap();
    let (a, b) = (Pipeline::open(config(&dir, "")).await.unwrap(), Pipeline::open(config(&dir, "")).await.unwrap());
    for i in 0..5 {
        let batch = ndjson(&[record("shared", i)]).with_id(format!("shared-{i}"));
        let (first, second) = (a.push(batch.clone()).unwrap(), b.push(batch).unwrap());
        let own = b.push(ndjson(&[record("own", i)])).unwrap();
        tokio::try_join!(a.flush(), b.flush()).unwrap();
        let duplicates = [first.committed().await.unwrap().duplicate, second.committed().await.unwrap().duplicate];
        assert_eq!(duplicates.iter().filter(|d| **d).count(), 1, "batch {i}");
        assert_eq!(own.committed().await.unwrap().rows, 1);
    }
    assert_eq!(stored(&dir).await, 10);
}

/// The other process sends the batch again after the snapshot that recorded its id expired.
#[tokio::test]
async fn two_processes_write_a_batch_redelivered_after_expiry_once() {
    let dir = TempDir::new().unwrap();
    let mut config = config(&dir, "");
    let properties = &mut config.outputs.table.create.as_mut().unwrap().properties;
    for name in ["timelake.min-snapshots", "timelake.max-snapshots"] {
        properties.insert(name.into(), "1".into());
    }
    let batch = ndjson(&[record("a", 1)]).with_id("one");
    let first = Pipeline::open(config.clone()).await.unwrap();
    for batch in [batch.clone(), ndjson(&[record("a", 2)])] {
        first.push(batch).unwrap();
        first.flush().await.unwrap();
    }
    lake(&dir).table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();

    let second = Pipeline::open(config).await.unwrap();
    let again = second.push(batch).unwrap();
    second.flush().await.unwrap();
    assert!(again.committed().await.unwrap().duplicate);
    assert_eq!(stored(&dir).await, 2);
}

/// This process has nothing to write while another commits often enough, with maintenance, for the
/// version it holds to expire.
#[tokio::test]
async fn a_flush_after_many_commits_by_another_writer_loses_nothing() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    pipeline.push(ndjson(&[record("ingest", 0)])).unwrap();
    pipeline.flush().await.unwrap();

    let mut table = lake(&dir).table("iot.r").await.unwrap();
    for s in 0..160 {
        let options = timelake::AppendOptions { maintain: Some(true), ..Default::default() };
        table = table.append(&[row("other", s)], options).await.unwrap().0;
    }

    let receipt = pipeline.push(ndjson(&[record("ingest", 1)])).unwrap();
    pipeline.flush().await.unwrap();
    assert_eq!(receipt.committed().await.unwrap().rows, 1);
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 162);
}

/// Waits until `pipeline` says that something fails.
async fn begins_to_fail(pipeline: &Pipeline) {
    let failing = async {
        while pipeline.stats().failing.is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(SOON, failing).await.expect("stats don't say that anything fails");
}

/// Where a commit is held for a crash, or what it does instead of committing.
#[derive(Clone, Debug)]
enum Fault {
    None,
    /// The commit never starts.
    HangBefore,
    /// The commit starts when the test gives a permit.
    #[cfg(feature = "http")]
    HangUntilPermitted(Arc<Semaphore>),
    /// The commit lands, and its result is never seen.
    HangAfter,
    /// The first attempts fail without writing.
    FailFirst(usize),
    /// The first attempt lands, and its result isn't known.
    UnknownOnce,
    /// The first attempt doesn't land, and its result isn't known. Meanwhile that of another process does.
    AnotherLands,
}

/// The lake's table with a fault, and permits that say when it was reached.
#[derive(Debug)]
struct Faulty {
    table: LakeTable,
    fault: Fault,
    attempts: AtomicUsize,
    reached: Semaphore,
    /// How often the rows of a batch were asked for, and what the table says to that.
    looked_up: AtomicUsize,
    /// How many rows it gave as answers.
    rows_read: AtomicUsize,
    history: Mutex<History>,
}

/// What a table says when it is asked for the rows of a batch that it has.
#[derive(Clone, Copy, Debug, Default)]
enum History {
    #[default]
    Kept,
    /// Nothing the first time, for a reason that passes.
    FailsOnce,
    /// The snapshot expired since the batch was found.
    Expired,
}

#[async_trait]
impl Destination for Faulty {
    fn table(&self) -> Option<Table> {
        self.table.table()
    }

    fn parts_per_append(&self) -> usize {
        // Most tests count the appends of a batch.
        if matches!(self.fault, Fault::UnknownOnce) { self.table.parts_per_append() } else { 1 }
    }

    async fn append(&self, parts: &[Part]) -> Result<Appended, AppendError> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        match self.fault {
            Fault::HangBefore => {}
            #[cfg(feature = "http")]
            Fault::HangUntilPermitted(ref permits) => {
                // The permit is there for the next one, too.
                drop(permits.acquire().await.unwrap());
                return self.table.append(parts).await;
            }
            Fault::FailFirst(n) if attempt < n => {
                return Err(timelake::Error::Invalid("the store is down".into()).into());
            }
            Fault::UnknownOnce if attempt == 0 => {
                self.table.append(parts).await?;
                return Err(timelake::Error::CommitUnknown("the connection broke".into()).into());
            }
            Fault::AnotherLands if attempt == 0 => {
                self.reached.add_permits(1);
                while !self.table.known(&[parts[0].id.clone()]).await?[0] {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                return Err(timelake::Error::CommitUnknown("the connection broke".into()).into());
            }
            Fault::HangAfter => drop(self.table.append(parts).await?),
            _ => return self.table.append(parts).await,
        }
        self.reached.add_permits(1);
        std::future::pending().await
    }

    async fn known(&self, ids: &[BatchId]) -> Result<Vec<bool>, AppendError> {
        self.table.known(ids).await
    }

    #[cfg(feature = "kinesis")]
    async fn last_number(&self, of: &str) -> Result<u64, AppendError> {
        self.table.last_number(of).await
    }

    async fn rows(&self, id: &str) -> Result<Option<Vec<RecordBatch>>, AppendError> {
        let asked = self.looked_up.fetch_add(1, Ordering::SeqCst);
        let history = *self.history.lock().unwrap();
        let rows = match history {
            History::FailsOnce if asked == 0 => Err(timelake::Error::Invalid("the store is down".into()).into()),
            History::Expired => Ok(None),
            _ => self.table.rows(id).await,
        };
        let count = rows.as_ref().ok().and_then(Option::as_ref).into_iter().flatten().map(RecordBatch::num_rows).sum();
        self.rows_read.fetch_add(count, Ordering::SeqCst);
        rows
    }
}

async fn open_faulty(dir: &TempDir, more: &str, fault: Fault) -> (Pipeline, Arc<Faulty>) {
    start_faulty(dir, config(dir, more), fault).await
}

async fn start_faulty(dir: &TempDir, config: Config, fault: Fault) -> (Pipeline, Arc<Faulty>) {
    let lake = lake(dir);
    let table = open_table(&lake, &config.outputs.table).await.unwrap();
    let counters = Arc::new(Counters::new(&config.name, config.limits.max_commits_behind));
    let when_replaced = config.outputs.table.when_replaced;
    let destination = Arc::new(Faulty {
        table: LakeTable::new(table.clone(), when_replaced, counters.maintenance.clone()),
        fault,
        attempts: AtomicUsize::new(0),
        reached: Semaphore::new(0),
        looked_up: AtomicUsize::new(0),
        rows_read: AtomicUsize::new(0),
        history: Mutex::default(),
    });
    (Pipeline::start(&lake, config, &table, destination.clone(), counters).await.unwrap(), destination)
}

/// A batch of a good record and a bad one.
fn delivery() -> Batch {
    ndjson(&[record("a", 1), "bad".into()]).with_id("one")
}

/// One process: it pushes the delivery, gets as far as `until` waits
/// for, and dies. Returns what the sender was told.
fn crash<F: Future<Output = ()>>(
    dir: &TempDir,
    fault: Fault,
    until: impl FnOnce(Pipeline, Arc<Faulty>, Receipt) -> F,
) -> Result<Committed, WaitError> {
    let process = Runtime::new().unwrap();
    let receipt = process.block_on(async {
        let (pipeline, table) = open_faulty(dir, "", fault).await;
        let receipt = pipeline.push(delivery()).unwrap();
        until(pipeline.clone(), table, receipt.clone()).await;
        // The process is about to die, not to close its pipeline.
        std::mem::forget(pipeline);
        receipt
    });
    process.shutdown_background();
    Runtime::new().unwrap().block_on(receipt.committed_within(LONG))
}

/// The sender sends its batch again to a new process. Returns whether it was a duplicate, and the
/// rows and dead letters stored afterwards.
fn redeliver(dir: &TempDir) -> (bool, u64, i64) {
    Runtime::new().unwrap().block_on(async {
        let pipeline = Pipeline::open(config(dir, "")).await.unwrap();
        let receipt = pipeline.push(delivery()).unwrap();
        pipeline.flush().await.unwrap();
        let done = receipt.committed().await.unwrap();
        (done.duplicate, stored(dir).await, count(dir, "SELECT count(*) FROM iot.r_dead_letter").await)
    })
}

fn has_dead_letters(dir: &TempDir) -> bool {
    Runtime::new().unwrap().block_on(lake(dir).table("iot.r_dead_letter")).is_ok()
}

fn stored_now(dir: &TempDir) -> u64 {
    Runtime::new().unwrap().block_on(stored(dir))
}

#[test]
fn a_crash_after_accepting_a_batch_loses_only_unacknowledged_ones() {
    let dir = TempDir::new().unwrap();
    assert_eq!(crash(&dir, Fault::None, |_, _, _| async {}), Err(WaitError::Stopped));
    assert_eq!((stored_now(&dir), has_dead_letters(&dir)), (0, false));
    assert_eq!(redeliver(&dir), (false, 1, 1));
}

#[test]
fn a_crash_while_rows_are_buffered_loses_only_unacknowledged_ones() {
    let dir = TempDir::new().unwrap();
    let buffered = |pipeline: Pipeline, _, _| async move {
        // Decoded, the batch takes more memory than its text.
        let decoded = async {
            while pipeline.stats().held_bytes == delivery().size() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(LONG, decoded).await.unwrap();
    };
    assert_eq!(crash(&dir, Fault::None, buffered), Err(WaitError::Stopped));
    assert_eq!((stored_now(&dir), has_dead_letters(&dir)), (0, false));
    assert_eq!(redeliver(&dir), (false, 1, 1));
}

/// Starts a flush and waits until the commit is held at the fault.
async fn reach(pipeline: Pipeline, table: Arc<Faulty>, _: Receipt) {
    tokio::spawn(async move { pipeline.flush().await });
    drop(table.reached.acquire().await.unwrap());
}

/// Dead letters are written first, so sending the batch again repeats them.
#[test]
fn a_crash_between_dead_letters_and_rows_repeats_the_dead_letters() {
    let dir = TempDir::new().unwrap();
    assert_eq!(crash(&dir, Fault::HangBefore, reach), Err(WaitError::Stopped));
    assert_eq!((stored_now(&dir), has_dead_letters(&dir)), (0, true));
    assert_eq!(redeliver(&dir), (false, 1, 2));
}

#[test]
fn a_crash_between_the_commit_and_its_acknowledgement_writes_nothing_twice() {
    let dir = TempDir::new().unwrap();
    assert_eq!(crash(&dir, Fault::HangAfter, reach), Err(WaitError::Stopped));
    assert_eq!(stored_now(&dir), 1);
    assert_eq!(redeliver(&dir), (true, 1, 2));
}

#[test]
fn a_crash_after_the_acknowledgement_loses_nothing() {
    let dir = TempDir::new().unwrap();
    let acknowledged = |pipeline: Pipeline, _, receipt: Receipt| async move {
        pipeline.flush().await.unwrap();
        receipt.committed().await.unwrap();
    };
    let done = crash(&dir, Fault::None, acknowledged).unwrap();
    assert_eq!((done.rows, done.rejected), (1, 1));
    assert_eq!(stored_now(&dir), 1);
    assert_eq!(redeliver(&dir), (true, 1, 2));
}

/// A store that fails doesn't lose or misroute anything: the pipeline says it is failing, keeps the
/// batches, and commits them when the store is back.
#[tokio::test]
async fn failed_commits_are_tried_again() {
    let dir = TempDir::new().unwrap();
    let (pipeline, table) = open_faulty(&dir, "", Fault::FailFirst(2)).await;
    let receipt = pipeline.push(ndjson(&[record("a", 1)])).unwrap();
    let flushing = pipeline.clone();
    let flush = tokio::spawn(async move { flushing.flush().await });
    begins_to_fail(&pipeline).await;
    assert!(pipeline.stats().failing.unwrap().contains("the store is down"));
    flush.await.unwrap().unwrap();
    assert_eq!(receipt.committed().await.unwrap().rows, 1);
    let stats = pipeline.stats();
    assert_eq!((stats.failures, stats.failing, stats.commits, stats.rejected), (2, None, 1, 0));
    assert_eq!((table.attempts.load(Ordering::SeqCst), stored(&dir).await), (3, 1));
}

/// Batches keep arriving while a commit fails: each is committed once, in the order of arrival.
#[tokio::test]
async fn batches_that_arrive_during_a_failing_commit_are_committed_after_it() {
    let dir = TempDir::new().unwrap();
    let buffer = "buffer: {max_rows: 1, max_age: 1h}";
    let (pipeline, _) = open_faulty(&dir, buffer, Fault::FailFirst(2)).await;
    let mut receipts = vec![pipeline.push(ndjson(&[record("a", 0)])).unwrap()];
    begins_to_fail(&pipeline).await;
    for s in 1..10 {
        receipts.push(pipeline.push(ndjson(&[record("a", s)]).with_id(s.to_string())).unwrap());
    }
    pipeline.close(LONG).await.unwrap();
    for receipt in receipts {
        assert_eq!(receipt.committed().await.unwrap().rows, 1);
    }
    assert_eq!((pipeline.stats().failures, stored(&dir).await), (2, 10));
}

/// An attempt that landed without the pipeline learning of it is found by the next one.
#[tokio::test]
async fn a_commit_of_unknown_outcome_is_not_repeated() {
    let dir = TempDir::new().unwrap();
    for (s, id) in [(1, Some("one")), (2, None)] {
        let (pipeline, _) = open_faulty(&dir, "", Fault::UnknownOnce).await;
        let batch = ndjson(&[record("a", s)]);
        let receipt = pipeline.push(id.map_or(batch.clone(), |id| batch.with_id(id))).unwrap();
        pipeline.flush().await.unwrap();
        // The sender's first delivery was written, so it isn't told of a duplicate.
        let done = receipt.committed().await.unwrap();
        assert_eq!((done.rows, done.duplicate, pipeline.stats().rows), (1, false, 1));
        assert_eq!(stored(&dir).await, u64::from(s));
    }
}

/// Commits hang, so the pipeline fills. It refuses at once, and closing it says what wasn't
/// committed, and stops the commit: this test's runtime wouldn't end otherwise.
#[tokio::test]
async fn a_full_pipeline_refuses_batches() {
    let dir = TempDir::new().unwrap();
    let limits = "buffer: {max_rows: 1, max_age: 1h}\nlimits: {max_held_batches: 2}";
    let (pipeline, table) = open_faulty(&dir, limits, Fault::HangBefore).await;
    let first = pipeline.push(ndjson(&[record("a", 1)])).unwrap();
    pipeline.push(ndjson(&[record("a", 2)])).unwrap();
    let refused = pipeline.push(ndjson(&[record("a", 3)])).unwrap_err();
    assert!(matches!(refused, PushError::Full { held_batches: 2, .. }), "{refused}");
    let big = Payload::Json(vec![b' '; 256 * 1024 * 1024 + 1].into());
    assert!(matches!(pipeline.push(big).unwrap_err(), PushError::TooLarge { .. }));
    assert_eq!(pipeline.stats().refused, 2);
    let input = pipeline.input("push").unwrap();
    let waiting = input.push_when_ready(ndjson(&[record("a", 3)]));
    assert!(tokio::time::timeout(Duration::from_millis(50), waiting).await.is_err());

    drop(table.reached.acquire().await.unwrap());
    let closed = pipeline.close(Duration::from_millis(50)).await.unwrap_err();
    assert!(matches!(closed, Error::Unfinished { batches: 2, .. }), "{closed}");
    assert_eq!(first.committed_within(LONG).await.unwrap_err(), WaitError::Stopped);
}

#[tokio::test]
async fn a_waiting_push_gets_in_when_there_is_room() {
    let dir = TempDir::new().unwrap();
    let limits = "buffer: {max_rows: 1, max_age: 1h}\nlimits: {max_held_batches: 1}";
    let pipeline = Pipeline::open(config(&dir, limits)).await.unwrap();
    let input = pipeline.input("push").unwrap();
    for s in 0..5 {
        input.push_when_ready(ndjson(&[record("a", s)])).await.unwrap();
    }
    pipeline.close(LONG).await.unwrap();
    assert_eq!(stored(&dir).await, 5);
}

/// A time no partition holds would fail the append of every other row with it.
#[tokio::test]
async fn a_row_the_table_would_refuse_is_rejected_alone() {
    let dir = TempDir::new().unwrap();
    let more = "inputs: [{type: push, name: a, decode: {time_unit: us}}]";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let lines = [record("a", 1), format!(r#"{{"time": {}, "device": "a"}}"#, i64::MAX), r#"{"device": "a"}"#.into()];
    let receipt = pipeline.push(ndjson(&lines)).unwrap();
    pipeline.flush().await.unwrap();
    let done = receipt.committed().await.unwrap();
    assert_eq!((done.rows, done.rejected), (1, 2), "{done:?}");
    assert_eq!(pipeline.stats().failures, 0);
}

#[tokio::test]
async fn processors_change_and_filter_rows() {
    let dir = TempDir::new().unwrap();
    let more = "inputs:\n  - type: push\n    name: a\n    decode: {schema: 'ts:timestamptz, id:string, temp_f:string'}\n\
                processors:\n  - sql: SELECT ts AS time, id AS device, CAST(temp_f AS DOUBLE) AS f FROM batch\n  \
                - sql: SELECT time, upper(device) AS device, (f - 32) / 1.8 AS value FROM batch WHERE f > 0\n";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let line = |id: &str, f: &str| format!(r#"{{"ts": "2026-01-01T00:00:00Z", "id": "{id}", "temp_f": "{f}"}}"#);
    let lines = [line("a", "50"), line("b", "hot"), line("c", "-1"), line("d", "212")];
    let receipt = pipeline.push(ndjson(&lines)).unwrap();
    pipeline.flush().await.unwrap();
    let done = receipt.committed().await.unwrap();
    assert_eq!((done.rows, done.rejected), (2, 1), "{done:?}");
    assert!(done.rejections[0].reason.starts_with("processor 1: "), "{done:?}");
    let sql = "SELECT count(*) FROM iot.r WHERE (device = 'A' AND value = 10) OR (device = 'D' AND value = 100)";
    assert_eq!(count(&dir, sql).await, 2);
}

/// The lines of two points can be mixed, and each dead letter still has those of its own.
#[tokio::test]
async fn a_processor_that_fails_on_a_point_rejects_its_lines() {
    let dir = TempDir::new().unwrap();
    let more = "inputs: [{type: push, name: a, decode: {schema: 'time:timestamptz, measurement:string, f:string, n:long'}}]\n\
                processors:\n  - sql: SELECT time, measurement AS device, CAST(f AS DOUBLE) + n AS value FROM batch\n";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let lines = "a f=\"hot\" 1\nb f=\"1\" 1\nc f=\"cold\" 1\na n=1i 1\nb n=2i 1\nc n=3i 1";
    let receipt = pipeline.push(Payload::LineProtocol { lines: lines.into(), unit: EpochUnit::Seconds }).unwrap();
    pipeline.flush().await.unwrap();
    let done = receipt.committed().await.unwrap();
    assert_eq!((done.rows, done.rejected), (1, 4), "{done:?}");
    assert_eq!(done.rejections.iter().map(|r| r.record).collect::<Vec<_>>(), [Some(0), Some(2)]);
    assert!(done.rejections.iter().all(|r| r.reason.starts_with("processor 1: ")), "{done:?}");
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r WHERE device = 'b' AND value = 3").await, 1);
    let letters = "SELECT count(*) FROM iot.r_dead_letter WHERE records = 2 AND payload IN \
                   ('a f=\"hot\" 1' || chr(10) || 'a n=1i 1', 'c f=\"cold\" 1' || chr(10) || 'c n=3i 1')";
    assert_eq!(count(&dir, letters).await, 2);
}

/// Processors read the lake's tables too, here the last value of the device before.
#[tokio::test]
async fn processors_join_the_lakes_tables() {
    let dir = TempDir::new().unwrap();
    let first = Pipeline::open(config(&dir, "")).await.unwrap();
    first.push(ndjson(&[record("a", 10)])).unwrap();
    first.flush().await.unwrap();
    let more = "processors:\n  - sql: SELECT b.time, b.device, b.value - r.value AS value FROM batch b \
                JOIN timelake.iot.r r ON r.device = b.device\n";
    let second = Pipeline::open(config(&dir, more)).await.unwrap();
    let receipt = second.push(ndjson(&[record("a", 30), record("b", 30)])).unwrap();
    second.flush().await.unwrap();
    assert_eq!(receipt.committed().await.unwrap().rows, 1);
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r WHERE device = 'a' AND value = 20").await, 1);
}

/// The total of a batch, per device.
const TOTAL: &str = "SELECT max(time) AS time, device, sum(value) AS value FROM batch GROUP BY device";

/// A query sees everything a client sent together, however many Arrow batches that is, and the
/// next one sees everything the first returned.
#[tokio::test]
async fn processors_see_the_whole_client_batch() {
    // More rows than DataFusion returns in one Arrow batch.
    let line = r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1}"#;
    let many = Payload::Ndjson(vec![line; 20_000].join("\n").into());
    for (before, payload, total) in [
        ("", Payload::Arrow(vec![row("a", 1), row("a", 2)]), 2),
        ("  - sql: SELECT * FROM batch WHERE value > 0\n", many, 20_000),
    ] {
        let dir = TempDir::new().unwrap();
        let more = format!("processors:\n{before}  - sql: {TOTAL}\n");
        let pipeline = Pipeline::open(config(&dir, &more)).await.unwrap();
        let receipt = pipeline.push(payload).unwrap();
        pipeline.flush().await.unwrap();
        assert_eq!(receipt.committed().await.unwrap().rows, 1, "{more}");
        assert_eq!(count(&dir, "SELECT CAST(value AS BIGINT) FROM iot.r").await, total, "{more}");
    }
}

/// A total without the record that can't be read would be wrong, so there is none.
#[tokio::test]
async fn a_query_over_several_records_fails_as_a_whole() {
    let dir = TempDir::new().unwrap();
    let more = "inputs:\n  - type: push\n    name: a\n    decode: {schema: 'time:timestamptz, device:string, v:string'}\n\
                processors:\n  - sql: SELECT max(time) AS time, device, sum(CAST(v AS DOUBLE)) AS value FROM batch \
                GROUP BY device\n";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let line = |v: &str| format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "v": "{v}"}}"#);
    // One value the query fails on, one record that isn't JSON, and nothing but such records.
    let bad: [String; 3] = ["{".into(), "3".into(), "}".into()];
    for lines in [[line("1"), line("?"), line("3")], [line("1"), "{".into(), line("3")], bad] {
        let receipt = pipeline.push(ndjson(&lines)).unwrap();
        pipeline.flush().await.unwrap();
        let done = receipt.committed().await.unwrap();
        assert_eq!((done.rows, done.rejected, done.rejections.len()), (0, 3, 1), "{done:?}");
        assert_eq!(done.rejections[0].record, None);
        let letter = format!(
            "SELECT count(*) FROM iot.r_dead_letter WHERE record IS NULL AND records = 3 AND payload = '{}'",
            lines.join("\n")
        );
        assert_eq!(count(&dir, &letter).await, 1, "{done:?}");
    }
    // A body that is one dead letter already keeps its reason.
    let receipt = pipeline.push(Payload::Json("[1, ".into())).unwrap();
    pipeline.flush().await.unwrap();
    let done = receipt.committed().await.unwrap();
    assert!(done.rejections.len() == 1 && done.rejections[0].reason.starts_with("not a JSON array"), "{done:?}");
    assert!(!done.rejections[0].reason.contains("the processors"), "{done:?}");
}

/// Messages came together by chance, so one that can't be used takes no other with it: not where a
/// query needs whole batches, and not where all of them take more memory than a batch may.
#[tokio::test]
async fn messages_are_rejected_without_the_others() {
    let message = |n: usize, lines: Vec<String>| {
        Message::new(Payload::Ndjson(lines.join("\n").into())).with_source(format!("topic/{n}"))
    };
    let total = format!("processors: [{{sql: '{TOTAL}'}}]");
    // With 40 columns a row takes about 370 bytes, so one of the long messages fits into 1 MiB, but
    // not both.
    let columns: Vec<_> = (0..40).map(|c| format!("c{c}:double")).collect();
    let wide = format!(
        "inputs: [{{type: push, name: a, decode: {{schema: 'time:timestamptz, device:string, value:double, {}'}}}}]\n\
         processors: [{{sql: 'SELECT time, device, value FROM batch'}}]\n\
         buffer: {{max_bytes: 1MiB, max_age: 1h}}\nlimits: {{max_held_bytes: 1MiB}}",
        columns.join(", ")
    );
    for (more, records) in [(total, 1), (wide, 1_500)] {
        let long = |device: &str| (0..records).map(|s| record(device, s)).collect::<Vec<_>>();
        let messages = [long("a"), vec!["{".into()], long("b")];
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, &more)).await.unwrap();
        let batch: Batch = messages.into_iter().enumerate().map(|(n, lines)| message(n, lines)).collect();
        let done = commit(&pipeline, batch).await;
        let rows = 2 * usize::try_from(records).unwrap();
        assert_eq!((done.rows, done.rejected, done.rejections[0].message), (rows, 1, 1), "{done:?}");
        let letters = "SELECT count(*) FROM iot.r_dead_letter WHERE source = 'topic/1' AND payload = '{'";
        assert_eq!(count(&dir, letters).await, 1);
    }
}

/// Records that aren't told apart are together, but each message has its own source.
#[tokio::test]
async fn a_dead_letter_has_records_of_one_message() {
    let dir = TempDir::new().unwrap();
    let more = "limits: {max_bad_records: 0}\ninputs:\n  - type: push\n    name: a\n    \
                decode: {schema: 'time:timestamptz, device:string, v:string'}\n\
                processors:\n  - sql: SELECT time, device, CAST(v AS DOUBLE) AS value FROM batch\n";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let line = |v: &str| format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "v": "{v}"}}"#);
    let messages = [vec![line("1"), line("?")], vec![line("3")]];
    let batch = messages
        .iter()
        .enumerate()
        .map(|(n, lines)| Message::new(Payload::Ndjson(lines.join("\n").into())).with_source(format!("topic/{n}")));
    let done = commit(&pipeline, batch.collect()).await;
    assert_eq!((done.rows, done.rejected, done.rejections.len()), (0, 3, 2), "{done:?}");
    for (n, lines) in messages.iter().enumerate() {
        let letter = format!(
            "SELECT count(*) FROM iot.r_dead_letter WHERE source = 'topic/{n}' AND record = 0 AND records = {} AND \
             payload = '{}' AND reason LIKE 'at least one of 3 records in 2 messages: processor 1: %'",
            lines.len(),
            lines.join("\n")
        );
        assert_eq!(count(&dir, &letter).await, 1, "{done:?}");
    }
}

/// What can't be stored is kept as the client sent it, with its place in the batch, whichever step
/// it failed at.
#[tokio::test]
async fn dead_letters_have_the_record_as_it_arrived() {
    let bad = format!(r#"{{"time": {},  "device": "b"}}"#, i64::MAX);
    let decode = "inputs: [{type: push, name: a, decode: {time_unit: us}}]\n";
    for processors in ["", "processors: [{sql: 'SELECT time, upper(device) AS device, value FROM batch'}]"] {
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, &format!("{decode}{processors}"))).await.unwrap();
        let receipt = pipeline.push(ndjson(&[record("a", 1), "{".into(), bad.clone(), record("c", 2)])).unwrap();
        pipeline.flush().await.unwrap();
        let done = receipt.committed().await.unwrap();
        assert_eq!((done.rows, done.rejected), (2, 2), "{processors}: {done:?}");
        let letter = format!("SELECT count(*) FROM iot.r_dead_letter WHERE record = 2 AND payload = '{bad}'");
        assert_eq!(count(&dir, &letter).await, 1, "{processors}: {done:?}");
    }
}

/// With dedup, a dead-letter table would keep one of a batch's rejected records.
#[tokio::test]
async fn a_dead_letter_table_that_drops_records_is_refused_on_opening() {
    let dir = TempDir::new().unwrap();
    let schema = timelake::parse_schema(crate::dead_letter::SCHEMA).unwrap();
    let options = TableOptions {
        time_column: Some("received_at".into()),
        series_key: vec!["pipeline".into(), "input".into()],
        ..TableOptions::default()
    };
    lake(&dir).create_table("iot.r_dead_letter", &schema, options).await.unwrap();
    let opened = Pipeline::open(config(&dir, "")).await.map(drop);
    assert!(opened.as_ref().is_err_and(|e| e.to_string().contains("dedup")), "{opened:?}");

    let other = timelake::parse_schema("received_at:timestamptz, reason:string").unwrap();
    lake(&dir).create_table("iot.letters", &other, TableOptions::default()).await.unwrap();
    let mut config = config(&dir, "");
    config.outputs.dead_letter.table = Some("iot.letters".parse().unwrap());
    let error = Pipeline::open(config).await.unwrap_err().to_string();
    assert!(error.contains("iot.letters") && error.contains("pipeline"), "{error}");
}

/// A letter for a whole batch has no `record`, and one for a batch without an id no `batch_id`. The
/// other columns always have a value.
#[tokio::test]
async fn a_dead_letter_table_that_needs_every_value_is_refused_on_opening() {
    let dir = TempDir::new().unwrap();
    let schema = timelake::parse_schema(crate::dead_letter::SCHEMA).unwrap();
    for (required, refused) in [("record", true), ("batch_id", true), ("received_at", false), ("reason", false)] {
        let fields = schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(f.name() != required));
        let schema = Schema::new(fields.collect::<Vec<_>>());
        let name = format!("iot.needs_{required}");
        lake(&dir).create_table(name.as_str(), &schema, TableOptions::default()).await.unwrap();
        let mut config = config(&dir, "");
        config.outputs.dead_letter.table = Some(name.parse().unwrap());
        let opened = Pipeline::open(config).await.map(drop);
        let named = |e: &Error| e.to_string().contains(&format!("{required:?}"));
        assert!(if refused { opened.as_ref().is_err_and(named) } else { opened.is_ok() }, "{required}: {opened:?}");
    }
}

#[tokio::test]
async fn a_decode_schema_names_a_column_once() {
    let dir = TempDir::new().unwrap();
    let schema = "time:timestamptz, device:string, value:double, value:double";
    let more = format!("inputs: [{{type: push, name: a, decode: {{schema: '{schema}'}}}}]");
    let opened = Pipeline::open(config(&dir, &more)).await;
    let error = opened.unwrap_err().to_string();
    assert!(error.contains("decode.schema") && error.contains("\"value\" is given twice"), "{error}");
}

/// Every caller of `close` learns whether everything was committed, also after an earlier one gave
/// up waiting. A pipeline that is closing says so, however full it is.
#[tokio::test]
async fn every_close_reports_what_was_left() {
    let dir = TempDir::new().unwrap();
    let limits = "buffer: {max_rows: 1, max_age: 1h}\nlimits: {max_held_batches: 1}";
    let (pipeline, table) = open_faulty(&dir, limits, Fault::HangBefore).await;
    pipeline.push(ndjson(&[record("a", 1)])).unwrap();
    drop(table.reached.acquire().await.unwrap());
    let waiting = pipeline.clone();
    let waiting =
        tokio::spawn(async move { waiting.input("push").unwrap().push_when_ready(ndjson(&[record("a", 3)])).await });
    let short = Duration::from_millis(50);
    assert!(tokio::time::timeout(short, pipeline.close(LONG)).await.is_err());
    assert_eq!(waiting.await.unwrap().unwrap_err(), PushError::Closed);
    assert_eq!(pipeline.push(ndjson(&[record("a", 2)])).unwrap_err(), PushError::Closed);
    for limit in [short, LONG] {
        let closed = pipeline.close(limit).await;
        assert!(matches!(closed, Err(Error::Unfinished { batches: 1, .. })), "{closed:?}");
    }
}

/// The engine's writes for readers can take long, and those of other pipelines count, too. A pipeline that stopped
/// by itself must say so all the same.
#[tokio::test]
async fn why_a_pipeline_stopped_is_known_whatever_else_is_being_written() {
    let (short, stopped) = (Duration::from_millis(50), async { Err::<(), _>("the table is gone") });
    assert_eq!(within(short, stopped, future::pending()).await, Some(Err("the table is gone")));
    assert_eq!(within(short, future::pending::<()>(), async {}).await, None);
}

#[tokio::test]
async fn a_pipeline_can_be_closed_twice_at_once() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let receipt = pipeline.push(ndjson(&[record("a", 1)])).unwrap();
    let other = pipeline.clone();
    tokio::try_join!(pipeline.close(LONG), other.close(LONG)).unwrap();
    assert_eq!(receipt.committed().await.unwrap().rows, 1);
}

/// Nothing to write is an answer too: the batch is acknowledged without a commit.
#[tokio::test]
async fn batches_without_rows_are_acknowledged() {
    let dir = TempDir::new().unwrap();
    let none = RecordBatch::new_empty(timelake::parse_schema("time:timestamptz, device:string").unwrap());
    let drop_all = "processors: [{sql: SELECT * FROM batch WHERE value > 100}]";
    for (more, batches) in [
        ("", vec![ndjson(&[]).with_id("one"), Payload::Json("[]".into()).into(), none.into()]),
        ("", vec![Payload::Arrow(vec![]).into()]),
        (drop_all, vec![ndjson(&[]).with_id("one"), ndjson(&[record("a", 1)])]),
    ] {
        let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
        for batch in batches {
            let done = commit(&pipeline, batch).await;
            assert_eq!(
                done,
                Committed {
                    rows: 0,
                    rejected: 0,
                    rejections: vec![],
                    ignored: 0,
                    rounded: 0,
                    duplicate: false,
                    bytes: 0
                },
                "{more}"
            );
        }
        assert_eq!((pipeline.stats().commits, pipeline.stats().held_batches), (0, 0));
    }
    assert_eq!(stored(&dir).await, 0);
}

/// Numbers for a decimal column are rounded as every writer does it (`fixtures/rounding.csv`), however they come: as
/// numbers or text in JSON, or in Arrow columns, and also after a processor.
#[tokio::test]
async fn numbers_are_rounded_to_the_decimals_of_their_column() {
    let time = |s: usize| format!("2026-01-01T00:00:{s:02}Z");
    let cases = include_str!("../../../../fixtures/rounding.csv").lines().skip(1);
    let cases: Vec<[&str; 3]> = cases.map(|line| line.split(',').collect::<Vec<_>>().try_into().unwrap()).collect();
    let lines = |quote: &str| {
        let record = |(s, [number, decimals, _]): (usize, &[&str; 3])| {
            format!("{{\"time\": \"{}\", \"d{decimals}\": {quote}{number}{quote}}}", time(s))
        };
        ndjson(&cases.iter().enumerate().map(record).collect::<Vec<_>>())
    };
    let arrow = || {
        let times: Vec<_> = (0..cases.len()).map(|s| i64::try_from(s).unwrap() * 1_000_000).collect();
        let mut columns = vec![(
            "time".to_owned(),
            Arc::new(TimestampMicrosecondArray::from(times).with_timezone("UTC")) as ArrayRef,
        )];
        for d in ["0", "1", "2", "3"] {
            let value = |[number, decimals, _]: &[&str; 3]| (*decimals == d).then(|| number.parse::<f64>().unwrap());
            columns.push((format!("d{d}"), Arc::new(cases.iter().map(value).collect::<Float64Array>())));
        }
        Batch::from(Payload::Arrow(vec![
            RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, column)| (name, column, true)))
                .unwrap(),
        ]))
    };
    let as_doubles = "inputs: [{type: push, name: a, decode: {schema: 'time:timestamptz, d0:double, d1:double, d2:double, d3:double'}}]\n\
                      processors: [{sql: SELECT * FROM batch}]";
    let refused = cases.iter().filter(|[.., rounded]| rounded.is_empty()).count();
    let changed = |[number, _, rounded]: &&[&str; 3]| {
        !rounded.is_empty() && number.parse::<f64>().unwrap().to_bits() != rounded.parse::<f64>().unwrap().to_bits()
    };
    let changed = u64::try_from(cases.iter().filter(changed).count()).unwrap();
    for (more, batch) in [("", lines("\"")), ("", arrow()), (as_doubles, arrow())] {
        let dir = TempDir::new().unwrap();
        let schema = timelake::parse_schema(
            "time:timestamptz, d0:decimal(18,0), d1:decimal(18,1), d2:decimal(18,2), d3:decimal(18,3)",
        );
        let options = TableOptions {
            time_column: Some("time".into()),
            properties: [("timelake.round-decimals".to_owned(), "true".to_owned())].into(),
            ..TableOptions::default()
        };
        lake(&dir).create_table("iot.r", &schema.unwrap(), options).await.unwrap();
        let yaml = format!("name: p\nwarehouse: {}\noutputs: {{table: {{name: iot.r}}}}\n{more}", dir.path().display());
        let pipeline = Pipeline::open(Config::from_yaml_with(&yaml, |_| None).unwrap()).await.unwrap();
        let done = commit(&pipeline, batch).await;
        assert_eq!((done.rejected, done.rows, done.rounded), (refused, cases.len() - refused, changed), "{done:?}");
        assert_eq!(pipeline.stats().rounded, changed);
        let sql = "SELECT coalesce(CAST(d0 AS VARCHAR), CAST(d1 AS VARCHAR), CAST(d2 AS VARCHAR), CAST(d3 AS VARCHAR)) \
                   FROM iot.r ORDER BY time";
        let stored = Session::new(lake(&dir)).sql(sql).await.unwrap().collect().await.unwrap();
        let stored = stored.iter().flat_map(|b| b.column(0).as_string_view().iter().flatten());
        let expected = cases.iter().map(|[.., rounded]| *rounded).filter(|rounded| !rounded.is_empty());
        assert_eq!(stored.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
    }
}

/// A configuration that can't work is refused when the pipeline opens, with the reason.
#[tokio::test]
async fn mistakes_in_the_configuration_are_found_on_opening() {
    let dir = TempDir::new().unwrap();
    let open = async |more: &str| Pipeline::open(config(&dir, more)).await.unwrap_err().to_string();
    assert!(open("processors: [{sql: SELECT nope FROM batch}]").await.contains("nope"));
    assert!(open("processors: [{sql: 'DROP TABLE batch'}]").await.contains("processor 1"));
    assert!(open("processors: [{sql: SELECT value FROM batch}]").await.contains("don't fit iot.r"));
    // One of the two would be stored, and nothing would say which.
    let twice = "SELECT a.*, b.value FROM batch a JOIN batch b ON a.time = b.time";
    let twice = open(&format!("processors: [{{sql: '{twice}'}}]")).await;
    assert!(twice.contains("processor 1") && twice.contains("\"value\" is given twice"), "{twice}");
    let mut missing = config(&dir, "");
    missing.outputs.table.name = "iot.other".parse().unwrap();
    missing.outputs.table.create = None;
    assert!(Pipeline::open(missing).await.unwrap_err().to_string().contains("iot.other doesn't exist"));
}

/// A table that takes many ids per commit and remembers them all, as the engine is to do (#48).
#[derive(Debug, Default)]
struct Remembering {
    known: std::sync::Mutex<HashSet<String>>,
    appends: AtomicUsize,
    rows: AtomicUsize,
}

#[async_trait]
impl Destination for Remembering {
    fn table(&self) -> Option<Table> {
        None
    }

    fn parts_per_append(&self) -> usize {
        100
    }

    async fn append(&self, parts: &[Part]) -> Result<Appended, AppendError> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        let mut known = self.known.lock().unwrap();
        let found: Vec<String> = parts.iter().map(|p| p.id.id.clone()).filter(|id| known.contains(id)).collect();
        if found.len() == parts.len() {
            return Ok(Appended::AllKnown(1));
        }
        if !found.is_empty() {
            return Ok(Appended::SomeKnown(found));
        }
        known.extend(parts.iter().map(|p| p.id.id.clone()));
        let rows = parts.iter().flat_map(|p| &p.rows).map(RecordBatch::num_rows).sum();
        self.rows.fetch_add(rows, Ordering::SeqCst);
        Ok(Appended::Written(1))
    }

    async fn known(&self, ids: &[BatchId]) -> Result<Vec<bool>, AppendError> {
        let known = self.known.lock().unwrap();
        Ok(ids.iter().map(|id| known.contains(&id.id)).collect())
    }

    #[cfg(feature = "kinesis")]
    async fn last_number(&self, _: &str) -> Result<u64, AppendError> {
        Ok(0)
    }

    async fn rows(&self, _: &str) -> Result<Option<Vec<RecordBatch>>, AppendError> {
        Ok(None)
    }
}

/// With such a table a flush is one commit, and is sent again without the batches it knows.
#[tokio::test]
async fn known_batches_are_left_out_of_a_flush() {
    let dir = TempDir::new().unwrap();
    let (lake, config) = (lake(&dir), config(&dir, ""));
    let table = open_table(&lake, &config.outputs.table).await.unwrap();
    let (destination, counters) =
        (Arc::new(Remembering::default()), Arc::new(Counters::new(&config.name, config.limits.max_commits_behind)));
    let pipeline = Pipeline::start(&lake, config, &table, destination.clone(), counters).await.unwrap();
    let push = |id: u32| pipeline.push(ndjson(&[record("a", id)]).with_id(id.to_string())).unwrap();
    let first = [push(1), push(2)];
    pipeline.flush().await.unwrap();
    let second = [push(2), push(3), push(1), push(4)];
    pipeline.flush().await.unwrap();
    for receipt in first {
        assert!(!receipt.committed().await.unwrap().duplicate);
    }
    let mut duplicates = vec![];
    for receipt in second {
        duplicates.push(receipt.committed().await.unwrap().duplicate);
    }
    assert_eq!(duplicates, [true, false, true, false]);
    assert_eq!((destination.appends.load(Ordering::SeqCst), destination.rows.load(Ordering::SeqCst)), (3, 4));
}
