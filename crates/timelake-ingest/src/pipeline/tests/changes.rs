//! Tables that change or break while a pipeline runs.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::*;
use crate::config::WhenReplaced;

/// Permits for all commits that are left.
const MANY: usize = 1_000;

/// Starts to commit what the pipeline holds.
fn flush(pipeline: &Pipeline) -> tokio::task::JoinHandle<Result<(), WaitError>> {
    let pipeline = pipeline.clone();
    tokio::spawn(async move { pipeline.flush().await })
}

/// The directory of `iot.<table>`.
fn directory(dir: &TempDir, table: &str) -> PathBuf {
    dir.path().join("iot").join(table)
}

/// Commits a change to a table's metadata, the way another engine does.
async fn alter(dir: &TempDir, change: impl FnOnce(&mut Value)) {
    let version = lake(dir).table("iot.r").await.unwrap().version();
    let file = |version: u64| directory(dir, "r").join(format!("metadata/v{version}.metadata.json"));
    let mut metadata = serde_json::from_slice(&std::fs::read(file(version)).unwrap()).unwrap();
    change(&mut metadata);
    std::fs::write(file(version + 1), metadata.to_string()).unwrap();
    std::fs::write(directory(dir, "r").join("metadata/version-hint.text"), (version + 1).to_string()).unwrap();
}

/// Gives the table a new schema, made from the fields that it has now.
async fn alter_fields(dir: &TempDir, change: impl FnOnce(&mut Vec<Value>)) {
    alter(dir, |metadata| {
        let current = metadata["current-schema-id"].clone();
        // They are written in any order.
        let schemas = metadata["schemas"].as_array_mut().unwrap();
        let mut schema = schemas.iter().find(|s| s["schema-id"] == current).unwrap().clone();
        let id = schemas.iter().filter_map(|s| s["schema-id"].as_i64()).max().unwrap() + 1;
        schema["schema-id"] = json!(id);
        change(schema["fields"].as_array_mut().unwrap());
        schemas.push(schema);
        metadata["current-schema-id"] = json!(id);
        metadata["last-column-id"] = json!(100);
    })
    .await;
}

pub(crate) async fn drop_column(dir: &TempDir, column: &str) {
    alter_fields(dir, |fields| fields.retain(|field| field["name"] != column)).await;
}

/// Records are read into the table's new columns from the next commit on.
#[tokio::test]
async fn a_new_column_is_filled_without_a_restart() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    commit(&pipeline, ndjson(&[record("a", 1)])).await;
    alter_fields(&dir, |fields| {
        fields.push(json!({"id": 100, "name": "note", "required": false, "type": "string"}));
    })
    .await;
    commit(&pipeline, ndjson(&[record("a", 2)])).await;
    let noted = record("a", 3).replace('}', r#", "note": "new"}"#);
    let done = commit(&pipeline, ndjson(&[noted])).await;
    assert_eq!((done.rows, done.rejected), (1, 0), "{done:?}");
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r WHERE note = 'new'").await, 1);
}

/// The lake's table, with one batch in each append. Each time it is asked for its schema after `receipt` was handed
/// over, it notes whether the sender has been told of the batch by then.
#[derive(Debug)]
struct Watched {
    table: LakeTable,
    receipt: Mutex<Option<Receipt>>,
    told: Mutex<Vec<bool>>,
}

impl Watched {
    fn new(table: &Table) -> Self {
        let table = LakeTable::new(table.clone(), WhenReplaced::Stop, Arc::default());
        Self { table, receipt: Mutex::default(), told: Mutex::default() }
    }
}

#[async_trait]
impl Destination for Watched {
    fn table(&self) -> Option<Table> {
        if let Some(receipt) = &*self.receipt.lock().unwrap() {
            self.told.lock().unwrap().push(receipt.committed().now_or_never().is_some());
        }
        self.table.table()
    }

    fn parts_per_append(&self) -> usize {
        1
    }

    async fn append(&self, parts: &[Part]) -> Result<Appended, AppendError> {
        self.table.append(parts).await
    }

    async fn known(&self, ids: &[BatchId]) -> Result<Vec<bool>, AppendError> {
        self.table.known(ids).await
    }

    #[cfg(feature = "kinesis")]
    async fn last_number(&self, of: &str) -> Result<u64, AppendError> {
        self.table.last_number(of).await
    }

    async fn rows(&self, id: &str) -> Result<Option<Vec<RecordBatch>>, AppendError> {
        self.table.rows(id).await
    }
}

/// Whoever is told that a batch is committed can use the table's new column at once. So the
/// pipeline has to read the new schema before it tells anyone.
#[tokio::test]
async fn a_new_column_can_be_used_once_a_batch_is_acknowledged() {
    let dir = TempDir::new().unwrap();
    let (lake, config) = (lake(&dir), config(&dir, ""));
    let table = open_table(&lake, &config.outputs.table).await.unwrap();
    let (destination, counters) =
        (Arc::new(Watched::new(&table)), Arc::new(Counters::new(&config.name, config.limits.max_commits_behind)));
    let pipeline = Pipeline::start(&lake, config, &table, destination.clone(), counters).await.unwrap();
    alter_fields(&dir, |fields| {
        fields.push(json!({"id": 100, "name": "note", "required": false, "type": "string"}));
    })
    .await;
    let first = pipeline.push(ndjson(&[record("a", 1)])).unwrap();
    *destination.receipt.lock().unwrap() = Some(first.clone());
    pipeline.flush().await.unwrap();
    assert_eq!(first.committed().await.unwrap().rows, 1);
    assert_eq!(*destination.told.lock().unwrap(), [false]);

    let noted = record("a", 2).replace('}', r#", "note": "new"}"#);
    let done = commit(&pipeline, ndjson(&[noted])).await;
    assert_eq!((done.rows, done.rejected), (1, 0), "{done:?}");
}

/// A column is dropped while a batch with a value for it is written, together with one that has none. Only the first one
/// goes back to its sender, also if both share an id in the table, and the pipeline goes on. Sent again, the value is
/// what any other field without a column is.
#[tokio::test]
async fn a_batch_with_a_value_for_a_dropped_column_is_read_again() {
    for (unknown_fields, has_ids, expected) in
        [("reject", true, (1, 1)), ("ignore", true, (2, 0)), ("ignore", false, (2, 0))]
    {
        let dir = TempDir::new().unwrap();
        let input = format!("inputs: [{{type: push, name: push, decode: {{unknown_fields: {unknown_fields}}}}}]\n");
        let columns = "time:timestamptz, device:string, value:double, extra:double";
        let permits = Arc::new(Semaphore::new(0));
        let fault = Fault::HangUntilPermitted(permits.clone());
        let (pipeline, table) = start_faulty(&dir, with_columns(&dir, &input, columns, "device"), fault).await;
        let with_extra = record("a", 1).replace('}', r#", "extra": 5}"#);
        let named = |batch: Batch, id: &str| if has_ids { batch.with_id(id) } else { batch };
        let batch = || named(ndjson(&[with_extra.clone(), record("a", 2)]), "1");
        let [first, other] = [batch(), named(ndjson(&[record("b", 1)]), "2")].map(|b| pipeline.push(b).unwrap());
        let flush = flush(&pipeline);
        table.attempted(1).await;
        drop_column(&dir, "extra").await;
        permits.add_permits(MANY);
        tokio::time::timeout(SOON, flush).await.expect("the pipeline stalls").unwrap().unwrap();
        assert_eq!(first.committed().await, Err(WaitError::SchemaChanged));
        assert_eq!((other.committed().await.unwrap().rows, stored(&dir).await), (1, 1));
        assert_eq!((pipeline.stats().returned, pipeline.stats().failing), (1, None));

        let done = commit(&pipeline, batch()).await;
        assert_eq!((done.rows, done.rejected, done.duplicate), (expected.0, expected.1, false), "{unknown_fields}");
        assert!(done.rejections.iter().all(|rejection| rejection.reason.contains("\"extra\"")), "{done:?}");
        assert_eq!((stored(&dir).await, pipeline.stats().returned), (1 + expected.0 as u64, 1));
        pipeline.close(LONG).await.unwrap();
    }
}

/// A column is added and another one gets wider while a batch is written. Its rows still fit.
#[tokio::test]
async fn a_new_and_a_wider_column_send_nothing_back() {
    let dir = TempDir::new().unwrap();
    let permits = Arc::new(Semaphore::new(0));
    let config = with_columns(&dir, "", "time:timestamptz, device:string, value:float", "device");
    let (pipeline, table) = start_faulty(&dir, config, Fault::HangUntilPermitted(permits.clone())).await;
    let receipt = pipeline.push(ndjson(&[record("a", 1)]).with_id("1")).unwrap();
    let flush = flush(&pipeline);
    table.attempted(1).await;
    alter_type(&dir, "value", "double").await;
    alter_fields(&dir, |fields| {
        fields.push(json!({"id": 100, "name": "note", "required": false, "type": "string"}));
    })
    .await;
    permits.add_permits(MANY);
    tokio::time::timeout(SOON, flush).await.expect("the pipeline stalls").unwrap().unwrap();
    assert_eq!(receipt.committed().await.unwrap().rows, 1);
    let stats = pipeline.stats();
    assert_eq!((stored(&dir).await, stats.returned, stats.failures), (1, 0, 0));
}

/// Another program changes the schema and takes that back before the pipeline has looked at it. The rows fit what the
/// table has now, so they are appended once more.
#[tokio::test]
async fn a_schema_that_is_back_sends_nothing_back() {
    let dir = TempDir::new().unwrap();
    let (pipeline, table) = open_faulty(&dir, "", Fault::UnfitOnce).await;
    assert_eq!(commit(&pipeline, ndjson(&[record("a", 1)]).with_id("1")).await.rows, 1);
    let stats = pipeline.stats();
    assert_eq!((stored(&dir).await, stats.returned, stats.failures, stats.failing), (1, 0, 1, None));
    table.attempted(2).await;
}

/// The commit of a batch lands, its answer gets lost, and then a column is dropped. The batch is in the table, so it
/// doesn't go back.
#[tokio::test]
async fn a_batch_that_landed_before_a_column_was_dropped_is_acknowledged() {
    let dir = TempDir::new().unwrap();
    let permits = Arc::new(Semaphore::new(0));
    let (pipeline, table) = open_faulty(&dir, "", Fault::UnknownUntilPermitted(permits.clone())).await;
    let receipt = pipeline.push(ndjson(&[record("a", 1)]).with_id("1")).unwrap();
    let flush = flush(&pipeline);
    drop(tokio::time::timeout(SOON, table.reached.acquire()).await.expect("nothing lands").unwrap());
    drop_column(&dir, "value").await;
    permits.add_permits(1);
    tokio::time::timeout(SOON, flush).await.expect("the pipeline stalls").unwrap().unwrap();
    let done = receipt.committed().await.unwrap();
    assert_eq!((done.rows, done.duplicate, stored(&dir).await), (1, false, 1));
    // The next one is read into the new schema.
    assert_eq!(commit(&pipeline, ndjson(&[record("a", 2)])).await.rejected, 1);
}

/// Rows that were read before a column was dropped, and that have a value for it, never fit the table again, however
/// often that is tried. Their senders aren't told that they were stored.
#[tokio::test]
async fn rows_that_wait_while_a_column_is_dropped_go_back() {
    let dir = TempDir::new().unwrap();
    // One batch in each commit.
    let (lake, config) = (lake(&dir), config(&dir, ""));
    let table = open_table(&lake, &config.outputs.table).await.unwrap();
    let (destination, counters) =
        (Arc::new(Watched::new(&table)), Arc::new(Counters::new(&config.name, config.limits.max_commits_behind)));
    let pipeline = Pipeline::start(&lake, config, &table, destination, counters).await.unwrap();
    commit(&pipeline, ndjson(&[record("a", 1)])).await;
    drop_column(&dir, "value").await;
    // The first commit learns of the new schema, and the second one's rows don't fit it.
    let batches = [2, 3].map(|s| ndjson(&[record("a", s)]).with_id(s.to_string()));
    let [first, second] = batches.map(|b| pipeline.push(b).unwrap());
    let flushed = tokio::time::timeout(SOON, pipeline.flush()).await.expect("the pipeline stalls");
    assert_eq!(flushed, Ok(()));
    assert_eq!(first.committed().await.unwrap().rows, 1);
    assert_eq!(second.committed().await, Err(WaitError::SchemaChanged));
    let stats = pipeline.stats();
    assert_eq!((stored(&dir).await, stats.returned, stats.held_batches, stats.failures), (2, 1, 0, 0));
    assert_eq!(stats.failing, None);
    let without = r#"{"time": "2026-01-01T00:00:04Z", "device": "a"}"#;
    let done = commit(&pipeline, ndjson(&[record("a", 3), without.into()]).with_id("3")).await;
    assert_eq!((done.rows, done.rejected), (1, 1), "{done:?}");
}

/// Rows that were read before a column was dropped are committed if they have no value for it.
#[tokio::test]
async fn a_dropped_column_without_values_stops_nothing() {
    let dir = TempDir::new().unwrap();
    // One batch in each commit.
    let config = with_columns(&dir, "", "time:timestamptz, device:string, value:double, extra:double", "device");
    let table = open_table(&lake(&dir), &config.outputs.table).await.unwrap();
    let (destination, counters) =
        (Arc::new(Watched::new(&table)), Arc::new(Counters::new(&config.name, config.limits.max_commits_behind)));
    let pipeline = Pipeline::start(&lake(&dir), config, &table, destination, counters).await.unwrap();
    commit(&pipeline, ndjson(&[record("a", 1)])).await;
    drop_column(&dir, "extra").await;
    // The first commit learns of the new schema, and all rows were read into the old one.
    let receipts = [2, 3, 4].map(|s| pipeline.push(ndjson(&[record("a", s)]).with_id(s.to_string())).unwrap());
    tokio::time::timeout(SOON, pipeline.flush()).await.expect("the pipeline stalls").unwrap();
    for receipt in receipts {
        assert_eq!(receipt.committed().await.unwrap().rows, 1);
    }
    let stats = pipeline.stats();
    assert_eq!((stored(&dir).await, stats.failures, stats.failing), (4, 0, None));
}

/// Rows for a table that is gone have nowhere to go, and one created again under its name may be for
/// other data. Trying again would fail the same way each time.
#[tokio::test]
async fn a_dropped_table_stops_the_pipeline() {
    for again in [false, true] {
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
        commit(&pipeline, ndjson(&[record("a", 1)])).await;
        lake(&dir).drop_table("iot.r").await.unwrap();
        let mut why = "iot.r was dropped";
        if again {
            Pipeline::open(config(&dir, "")).await.unwrap().close(LONG).await.unwrap();
            why = "iot.r was dropped and created again";
        }
        let receipt = pipeline.push(ndjson(&[record("a", 2)]).with_id("2")).unwrap();
        let flushed = tokio::time::timeout(SOON, pipeline.flush()).await.expect("the pipeline stalls");
        assert_eq!(flushed, Err(WaitError::Stopped));
        assert_eq!(receipt.committed().await, Err(WaitError::Stopped));
        let stats = pipeline.stats();
        assert_eq!((stats.failing.unwrap(), stats.failures), (format!("can't append rows: {why}"), 1));

        // The configuration creates the table, and the sender still has its batch.
        let reopened = Pipeline::open(config(&dir, "")).await.unwrap();
        assert_eq!(commit(&reopened, ndjson(&[record("a", 2)]).with_id("2")).await.rows, 1);
        assert_eq!(stored(&dir).await, 1);
    }
}

/// With the option, waiting and later batches go into the new table. It doesn't know the ids of the old one, and a batch
/// whose rows don't fit it has to be sent again.
#[tokio::test]
async fn a_pipeline_can_go_on_with_a_table_created_again() {
    let going_on = |dir: &TempDir| {
        let mut config = config(dir, "");
        config.outputs.table.when_replaced = WhenReplaced::Continue;
        config
    };
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(going_on(&dir)).await.unwrap();
    let first = || ndjson(&[record("a", 1)]).with_id("1");
    commit(&pipeline, first()).await;
    let waiting = pipeline.push(ndjson(&[record("a", 2)]).with_id("2")).unwrap();
    lake(&dir).drop_table("iot.r").await.unwrap();
    Pipeline::open(config(&dir, "")).await.unwrap().close(LONG).await.unwrap();
    let again = commit(&pipeline, first()).await;
    assert_eq!((again.rows, again.duplicate), (1, false));
    assert_eq!(waiting.committed().await.unwrap().rows, 1);
    assert_eq!((stored(&dir).await, pipeline.stats().failing), (2, None));

    let waiting = pipeline.push(ndjson(&[record("a", 3)])).unwrap();
    lake(&dir).drop_table("iot.r").await.unwrap();
    let mut other = config(&dir, "");
    other.outputs.table.create.as_mut().unwrap().schema = "time:timestamptz, device:string, level:double".into();
    Pipeline::open(other).await.unwrap().close(LONG).await.unwrap();
    let flushed = tokio::time::timeout(SOON, pipeline.flush()).await.expect("the pipeline stalls");
    assert_eq!((flushed, waiting.committed().await), (Ok(()), Err(WaitError::SchemaChanged)));
    let level = record("a", 3).replace("value", "level");
    let done = commit(&pipeline, ndjson(&[record("a", 3), level])).await;
    assert_eq!((done.rows, done.rejected, stored(&dir).await), (1, 1, 1), "{done:?}");
    assert_eq!(pipeline.stats().failing, None);
}

/// The configuration has to work with the table as it is, not only as it was at the start. What was
/// committed before that shows is acknowledged.
#[tokio::test]
async fn a_processor_that_makes_a_dropped_column_stops_the_pipeline() {
    let dir = TempDir::new().unwrap();
    let query = "processors: [{sql: 'SELECT time, device, value FROM batch'}]";
    let pipeline = Pipeline::open(config(&dir, query)).await.unwrap();
    commit(&pipeline, ndjson(&[record("a", 1)])).await;
    alter_fields(&dir, |fields| fields.retain(|f| f["name"] != "value")).await;
    let last = pipeline.push(ndjson(&[record("a", 2)])).unwrap();
    assert_eq!(pipeline.flush().await, Err(WaitError::Stopped));
    assert_eq!(last.committed().await.unwrap().rows, 1);
    let failing = pipeline.stats().failing.unwrap();
    assert!(failing.contains("the schema of iot.r changed") && failing.contains("No field named value"), "{failing}");
}

/// Tables of other engines may allow a time to be null. No partition holds such a row, so the
/// append would fail with every other row, again and again.
#[tokio::test]
async fn a_row_without_a_time_is_rejected_alone() {
    let query = "processors: [{sql: 'SELECT time, device, value FROM batch'}]";
    for more in ["", query] {
        let dir = TempDir::new().unwrap();
        drop(Pipeline::open(config(&dir, "")).await.unwrap());
        alter_fields(&dir, |fields| fields[0]["required"] = json!(false)).await;
        let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
        let done = commit(&pipeline, ndjson(&[record("a", 1), r#"{"device": "b"}"#.into()])).await;
        assert_eq!((done.rows, done.rejected), (1, 1), "{more}: {done:?}");
        assert!(done.rejections[0].reason.contains("\"time\""), "{done:?}");
    }
}

/// Sets how far ahead of the clock a row of the output table may be.
async fn set_max_time_ahead(dir: &TempDir, value: Option<&str>) {
    let table = lake(dir).table("iot.r").await.unwrap();
    table.set_properties(&[("max-time-ahead", value)]).await.unwrap();
}

/// A record of `device` that is a hundred years ahead.
fn from_the_future(device: &str) -> String {
    record(device, 1).replace("2026-", "2126-")
}

/// One record with a time from a wrong clock is a dead letter, and the others of its batch are stored (#532).
#[tokio::test]
async fn a_record_too_far_ahead_of_the_clock_is_rejected_alone() {
    let query = "processors: [{sql: 'SELECT time, device, value FROM batch'}]";
    for more in ["", query] {
        let dir = TempDir::new().unwrap();
        drop(Pipeline::open(config(&dir, "")).await.unwrap());
        set_max_time_ahead(&dir, Some("1h")).await;
        let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
        let done = commit(&pipeline, ndjson(&[record("a", 1), from_the_future("b"), record("c", 1)])).await;
        assert_eq!((done.rows, done.rejected), (2, 1), "{more}: {done:?}");
        assert_eq!(done.rejections[0].record, Some(1), "{more}");
        let letters = "SELECT count(*) FROM iot.r_dead_letter WHERE record = 1 AND reason LIKE '%2126-01-01T00:00:01Z, \
                       more than 1h ahead of%max-time-ahead%'";
        assert_eq!(count(&dir, letters).await, 1, "{more}: {done:?}");
    }
}

/// A pipeline takes no record that is more than a day ahead, and counts those it puts aside. What the table says wins,
/// whether that is more or no limit at all.
#[tokio::test]
async fn a_pipeline_has_a_limit_for_times_unless_the_table_says_another() {
    let (hour, bad) = (chrono::Duration::hours(1), "{\"time\": \"?\"}".to_owned());
    let ahead = |hours: i32| {
        let time = (chrono::Utc::now() + hour * hours).format("%Y-%m-%dT%H:%M:%SZ");
        format!("{{\"time\": \"{time}\", \"device\": \"{hours}\", \"value\": 1.0}}")
    };
    for (setting, stored) in [(None, 2), (Some("2d"), 3), (Some("off"), 4), (Some("200y"), 4), (Some("1h"), 1)] {
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
        if setting.is_some() {
            set_max_time_ahead(&dir, setting).await;
            commit(&pipeline, ndjson(&[record("a", 0)])).await;
        }
        let before = pipeline.stats();
        let records = [record("a", 1), ahead(23), ahead(25), from_the_future("b"), bad.clone()];
        let done = commit(&pipeline, ndjson(&records)).await;
        assert_eq!((done.rows, done.rejected), (stored, 5 - stored), "{setting:?}: {done:?}");
        let after = pipeline.stats();
        // The record that can't be read is rejected, too, and isn't counted as one from the future.
        let counted = (after.rejected - before.rejected, after.rejected_ahead - before.rejected_ahead);
        let all = u64::try_from(5 - stored).unwrap();
        assert_eq!(counted, (all, all - 1), "{setting:?}");
        pipeline.close(LONG).await.unwrap();
    }
}

/// A pipeline of which every record is refused commits nothing to the table, and still sees that the limit has changed.
#[tokio::test]
async fn a_new_limit_for_times_counts_also_if_no_record_was_stored_before() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let stored = async || commit(&pipeline, ndjson(&[from_the_future("a")])).await.rows;
    assert_eq!(stored().await, 0);
    set_max_time_ahead(&dir, Some("off")).await;
    // The first one is read before the pipeline looks at the table again.
    assert_eq!([stored().await, stored().await], [0, 1]);
    pipeline.close(LONG).await.unwrap();
}

/// If the processors need every record of a batch, one that is too far ahead would take the others with it. So only a limit
/// that the table sets counts there, also one that is as long as the pipeline's own.
#[tokio::test]
async fn a_batch_that_is_read_as_a_whole_is_rejected_for_a_time_only_if_the_table_says_so() {
    let query =
        "processors: [{sql: 'SELECT max(time) AS time, device, max(value) AS value FROM batch GROUP BY device'}]";
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, query)).await.unwrap();
    let batch = || ndjson(&[record("a", 1), from_the_future("b")]);
    let done = commit(&pipeline, batch()).await;
    assert_eq!((done.rows, done.rejected, pipeline.stats().rejected_ahead), (2, 0, 0), "{done:?}");

    set_max_time_ahead(&dir, Some("1d")).await;
    commit(&pipeline, ndjson(&[record("a", 2)])).await;
    let done = commit(&pipeline, batch()).await;
    assert_eq!((done.rows, done.rejected, pipeline.stats().rejected_ahead), (0, 2, 2), "{done:?}");
    pipeline.close(LONG).await.unwrap();
}

/// The setting counts for records that are read after the pipeline has seen it. A row that is buffered by then is
/// stored: an append that refused it would fail each time, and with it all other rows.
#[tokio::test]
async fn a_new_limit_for_times_refuses_no_row_that_was_read_before() {
    let dir = TempDir::new().unwrap();
    drop(Pipeline::open(config(&dir, "")).await.unwrap());
    set_max_time_ahead(&dir, Some("off")).await;
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    commit(&pipeline, ndjson(&[from_the_future("a")])).await;
    let buffered = pipeline.push(ndjson(&[from_the_future("b")])).unwrap();
    set_max_time_ahead(&dir, Some("1h")).await;
    pipeline.flush().await.unwrap();
    assert_eq!(buffered.committed().await.unwrap().rows, 1);

    let done = commit(&pipeline, ndjson(&[from_the_future("c"), record("d", 1)])).await;
    assert_eq!((done.rows, done.rejected), (1, 1), "{done:?}");
    set_max_time_ahead(&dir, Some("off")).await;
    commit(&pipeline, ndjson(&[record("d", 2)])).await;
    let done = commit(&pipeline, ndjson(&[from_the_future("c")])).await;
    assert_eq!((done.rows, done.rejected), (1, 0), "{done:?}");
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 5);
    pipeline.close(LONG).await.unwrap();
}

/// Opens a pipeline whose processor joins `iot.site`, whose data files `harm` damages afterwards.
pub(super) async fn open_with_broken_join(dir: &TempDir, harm: impl Fn(&Path)) -> Pipeline {
    let mut site = config(dir, "");
    site.outputs.table.name = "iot.site".parse().unwrap();
    commit(&Pipeline::open(site).await.unwrap(), ndjson(&[record("a", 1)])).await;
    let more = "processors:\n  - sql: SELECT b.time, b.device, b.value FROM batch b JOIN timelake.iot.site s ON \
                s.device = b.device\n";
    let pipeline = Pipeline::open(config(dir, more)).await.unwrap();
    for file in files_of_the_joined_table(dir) {
        harm(&file);
    }
    pipeline
}

fn files_of_the_joined_table(dir: &TempDir) -> Vec<PathBuf> {
    let (mut left, mut files) = (vec![directory(dir, "site").join("data")], vec![]);
    while let Some(path) = left.pop() {
        if path.is_dir() {
            left.extend(std::fs::read_dir(path).unwrap().map(|e| e.unwrap().path()));
        } else {
            files.push(path);
        }
    }
    files
}

/// Puts a data file out of the reader's sight, until [`show_joined_table`].
pub(super) fn hide(file: &Path) {
    std::fs::rename(file, file.with_extension("hidden")).unwrap();
}

pub(super) fn show_joined_table(dir: &TempDir) {
    for file in files_of_the_joined_table(dir) {
        if file.extension().is_some_and(|e| e == "hidden") {
            std::fs::rename(&file, file.with_extension("parquet")).unwrap();
        }
    }
}

/// A table that can't be read isn't the records' fault: they wait until it can be, and `stats` says
/// why they do.
#[tokio::test]
async fn records_wait_for_a_table_a_processor_cant_read() {
    let cut = |file: &Path| {
        let bytes = std::fs::read(file).unwrap();
        std::fs::write(file.with_extension("hidden"), &bytes).unwrap();
        // The footer stays, and what it describes is garbage.
        let damaged: Vec<u8> = (0..bytes.len()).map(|i| if i + 600 < bytes.len() { 0xff } else { bytes[i] }).collect();
        std::fs::write(file, damaged).unwrap();
    };
    for harm in [&hide as &dyn Fn(&Path), &cut] {
        let dir = TempDir::new().unwrap();
        let pipeline = Box::pin(open_with_broken_join(&dir, harm)).await;
        let receipt = pipeline.push(ndjson(&[record("a", 2)])).unwrap();
        begins_to_fail(&pipeline).await;
        assert!(pipeline.stats().failures > 0);
        assert!(pipeline.stats().failing.unwrap().contains("processor"), "{:?}", pipeline.stats());
        show_joined_table(&dir);
        pipeline.flush().await.unwrap();
        let done = receipt.committed_within(LONG).await.unwrap();
        assert_eq!((done.rows, done.rejected), (1, 0), "{done:?}");
        assert_eq!(pipeline.stats().failing, None);
    }
}

/// Nothing is acknowledged while dead letters can't be written, and nothing is lost: they are
/// written when they can be.
#[tokio::test]
async fn dead_letters_that_cant_be_written_are_tried_again() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    // A file where the table's directory has to go.
    std::fs::write(directory(&dir, "r_dead_letter"), "").unwrap();
    let receipt = pipeline.push(ndjson(&[record("a", 1), "bad".into()])).unwrap();
    let flushing = pipeline.clone();
    let flush = tokio::spawn(async move { flushing.flush().await });
    while pipeline.stats().failures < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(pipeline.stats().failing.unwrap().contains("dead letters"));
    assert_eq!(receipt.committed_within(Duration::ZERO).await, Err(WaitError::TimedOut(Duration::ZERO)));
    // More arrive meanwhile.
    let later = pipeline.push(ndjson(&["bad".into(), record("a", 2)])).unwrap();
    assert_eq!(stored(&dir).await, 0);
    std::fs::remove_file(directory(&dir, "r_dead_letter")).unwrap();
    flush.await.unwrap().unwrap();
    pipeline.flush().await.unwrap();
    for receipt in [receipt, later] {
        let done = receipt.committed().await.unwrap();
        assert_eq!((done.rows, done.rejected), (1, 1));
    }
    assert_eq!((stored(&dir).await, count(&dir, "SELECT count(*) FROM iot.r_dead_letter").await), (2, 2));
    assert_eq!(pipeline.stats().failing, None);
}

/// A dead-letter table made with `timelake create` has the columns every time-series table has.
#[tokio::test]
async fn a_dead_letter_table_may_be_a_time_series() {
    let dir = TempDir::new().unwrap();
    let schema = timelake::parse_schema(crate::dead_letter::SCHEMA).unwrap();
    let options =
        TableOptions { time_column: Some("received_at".into()), dedup: Some(false), ..TableOptions::default() };
    lake(&dir).create_table("iot.r_dead_letter", &schema, options).await.unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    assert_eq!(commit(&pipeline, ndjson(&["bad".into()])).await.rejected, 1);
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_dead_letter WHERE payload = 'bad'").await, 1);
}

pub(super) fn with_columns(dir: &TempDir, more: &str, columns: &str, key: &str) -> Config {
    let mut config = config(dir, more);
    let create = config.outputs.table.create.as_mut().unwrap();
    (create.schema, create.series_key) = (columns.into(), vec![key.into()]);
    config
}

/// Gives a column another type.
async fn alter_type(dir: &TempDir, column: &str, to: &str) {
    alter_fields(dir, |fields| {
        fields.iter_mut().filter(|f| f["name"] == column).for_each(|f| f["type"] = json!(to));
    })
    .await;
}

/// The columns of the series key are in the events table, too. The series stay the same ones: an incident that began
/// before ends after.
#[tokio::test]
async fn a_wider_column_of_the_series_key_gets_wider_in_the_events_table() {
    let hot = "rules: [{name: hot, range: {column: value, max: 80}}]\n";
    for (from, to, first) in
        [("int", "long", "7"), ("float", "double", "0.5"), ("decimal(4,1)", "decimal(20,1)", "0.5")]
    {
        for reopened in [false, true] {
            let dir = TempDir::new().unwrap();
            let config = || with_columns(&dir, hot, &format!("time:timestamptz, unit:{from}, value:double"), "unit");
            let row = |unit: &str, s: u32, value: u32| {
                format!(r#"{{"time": "2026-01-01T00:00:{s:02}Z", "unit": {unit}, "value": {value}}}"#)
            };
            let mut pipeline = Pipeline::open(config()).await.unwrap();
            commit(&pipeline, ndjson(&[row(first, 1, 90)])).await;
            alter_type(&dir, "unit", to).await;
            if reopened {
                pipeline = Pipeline::open(config()).await.unwrap();
            }
            commit(&pipeline, ndjson(&[row(first, 2, 91)])).await;
            let large = if from == "int" { "3000000000" } else { "1000000.5" };
            let done = commit(&pipeline, ndjson(&[row(first, 3, 20), row(large, 3, 90)])).await;
            assert_eq!((done.rows, done.rejected), (2, 0), "{to}: {done:?}");
            let events = "SELECT count(*) FROM iot.r_events WHERE state =";
            assert_eq!(count(&dir, &format!("{events} 'raised'")).await, 2, "{to}, {reopened}");
            assert_eq!(count(&dir, &format!("{events} 'cleared' AND unit < 100")).await, 1, "{to}, {reopened}");
            assert_eq!(count(&dir, &format!("{events} 'raised' AND unit > 100000")).await, 1, "{to}, {reopened}");
            assert!(pipeline.stats().failing_rules.is_empty());
        }
    }
}

/// The first bad reading came before the change and the second one from another device of the site after it. So the
/// group is still the one that it was.
#[tokio::test]
async fn a_group_is_the_same_when_its_column_gets_wider() {
    let hot = "rules: [{name: hot, per: [site], range: {column: value, max: 80, count: 2}}]\n";
    for (from, to, site) in [("int", "long", "7"), ("float", "double", "0.1"), ("decimal(4,1)", "decimal(20,1)", "0.5")]
    {
        let dir = TempDir::new().unwrap();
        let schema = format!("time:timestamptz, site:{from}, device:{from}, value:double");
        let mut config = with_columns(&dir, hot, &schema, "site");
        config.outputs.table.create.as_mut().unwrap().series_key.push("device".into());
        let row = |device: u32, s: u32| {
            ndjson(&[format!(
                r#"{{"time": "2026-01-01T00:00:{s:02}Z", "site": {site}, "device": {device}, "value": 90}}"#
            )])
        };
        let pipeline = Pipeline::open(config).await.unwrap();
        commit(&pipeline, row(1, 1)).await;
        for column in ["site", "device"] {
            alter_type(&dir, column, to).await;
        }
        let done = commit(&pipeline, row(2, 2)).await;
        assert_eq!((done.rows, done.rejected), (1, 0), "{to}: {done:?}");
        assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events WHERE state = 'raised'").await, 1, "{to}");
        assert_eq!(pipeline.stats().failing_rules, std::collections::BTreeMap::new());
    }
}

/// Each place where a rule can read a column that isn't in the series key.
#[tokio::test]
async fn rules_that_count_and_wait_are_left_out_without_their_columns() {
    let rules = "rules:
  - {name: run, sql: {when: code > 5, count: 2}}
  - {name: started, expected: {start: note = 'cmd', expect: value = 2, within: 1h}}
  - {name: answered, expected: {start: value = 1, expect: note = 'ok', within: 1h}}
  - {name: aborted, expected: {start: value = 1, expect: value = 2, abort: note = 'stop', within: 1h}}
  - {name: often, per: [site], too_often: {when: note = 'cmd', count: 2, within: 1h}}
  - {name: hot, per: [site], range: {column: value, max: 80, count: 2}}\n";
    let raised = "SELECT count(*) FROM iot.r_events WHERE state = 'raised' AND rule =";
    for renamed in [false, true] {
        let dir = TempDir::new().unwrap();
        let schema = "time:timestamptz, site:string, device:string, value:double, code:int, note:string";
        let mut config = with_columns(&dir, rules, schema, "site");
        config.outputs.table.create.as_mut().unwrap().series_key.push("device".into());
        let read = |minute: u32, more: &str| {
            let time = format!("2026-01-01T00:{minute:02}:00Z");
            ndjson(&[format!(r#"{{"time": "{time}", "site": "x", "device": "a", "value": 90{more}}}"#)])
        };
        let failing = |pipeline: &Pipeline| pipeline.stats().failing_rules.into_keys().collect::<Vec<_>>();
        let pipeline = Pipeline::open(config).await.unwrap();
        commit(&pipeline, read(1, r#", "code": 9"#)).await;
        // A wider column is no reason to leave a rule out.
        alter_type(&dir, "code", "long").await;
        commit(&pipeline, read(2, r#", "code": 9"#)).await;
        assert_eq!(failing(&pipeline), [""; 0]);
        for rule in ["run", "hot"] {
            assert_eq!(count(&dir, &format!("{raised} '{rule}'")).await, 1, "{rule}");
        }
        let is_changed = |field: &Value| field["name"] == "code" || field["name"] == "note";
        alter_fields(&dir, |fields| {
            if renamed {
                let changed = fields.iter_mut().filter(|field| is_changed(field));
                changed.for_each(|field| field["name"] = json!(format!("{}_2", field["name"].as_str().unwrap())));
            } else {
                fields.retain(|field| !is_changed(field));
            }
        })
        .await;
        let done = commit(&pipeline, read(3, "")).await;
        assert_eq!((done.rows, done.rejected), (1, 0), "{done:?}");
        assert_eq!(failing(&pipeline), ["aborted", "answered", "often", "run", "started"]);
        assert_eq!(pipeline.stats().failing, None);
        // The one with its columns goes on.
        commit(
            &pipeline,
            ndjson(&[r#"{"time": "2026-01-01T00:04:00Z", "site": "x", "device": "a", "value": 20}"#.into()]),
        )
        .await;
        assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events WHERE state = 'cleared' AND rule = 'hot'").await, 1);
    }
}

/// A pipeline of another table, whose column is still the narrow one, can write to the same events table.
#[tokio::test]
async fn a_wider_column_of_the_events_table_takes_narrower_values() {
    let dir = TempDir::new().unwrap();
    let hot = "rules: [{name: hot, range: {column: value, max: 80}}]\n";
    for (table, unit, value) in [("wide", "long", "3000000000"), ("narrow", "int", "7")] {
        let mut config = with_columns(&dir, hot, &format!("time:timestamptz, unit:{unit}, value:double"), "unit");
        config.outputs.table.name = format!("iot.{table}").parse().unwrap();
        config.outputs.events.table = Some("iot.events".parse().unwrap());
        let row = format!(r#"{{"time": "2026-01-01T00:00:01Z", "unit": {value}, "value": 90}}"#);
        commit(&Pipeline::open(config).await.unwrap(), ndjson(&[row])).await;
    }
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.events WHERE unit IN (7, 3000000000)").await, 2);
}

/// Another program drops or renames a column that no record has and that some rules read. The readings go on, and so do
/// the other rules, and a rule works again once its column is back.
#[tokio::test]
async fn a_rule_whose_column_is_gone_is_left_out_with_the_reason() {
    let rules = "rules:
  - {name: odd, range: {column: extra, max: 80}}
  - {name: hot, range: {column: value, max: 80}}
  - {name: unknown, sql: {when: extra IS NULL AND value > 80}}
  - {name: silent, where: extra IS NULL, missing_data: {after: 2h}}
  - {name: gone, missing_data: {after: 3h}}\n";
    let dir = TempDir::new().unwrap();
    let config = || with_columns(&dir, rules, "time:timestamptz, device:string, value:double, extra:double", "device");
    let read = |minute: u32, value: u32| {
        ndjson(&[format!(r#"{{"time": "2026-01-01T00:{minute:02}:00Z", "device": "a", "value": {value}}}"#)])
    };
    let raised = "SELECT count(*) FROM iot.r_events WHERE state = 'raised' AND rule";
    let failing = |pipeline: &Pipeline| pipeline.stats().failing_rules.into_keys().collect::<Vec<_>>();
    let pipeline = Pipeline::open(config()).await.unwrap();
    commit(&pipeline, read(1, 1)).await;
    assert_eq!(failing(&pipeline), [""; 0]);
    alter_fields(&dir, |fields| fields.retain(|f| f["name"] != "extra")).await;
    // Nothing is sent, and still the other rule about missing data is looked at.
    pipeline.sweep().await.unwrap();
    assert_eq!(
        (count(&dir, &format!("{raised} = 'gone'")).await, count(&dir, &format!("{raised} = 'silent'")).await),
        (1, 0)
    );
    for minute in [2, 3] {
        assert_eq!(commit(&pipeline, read(minute, 1)).await.rows, 1);
    }
    let again = Pipeline::open(config()).await.unwrap();
    commit(&again, read(4, 85)).await;
    for pipeline in [&pipeline, &again] {
        assert_eq!(failing(pipeline), ["odd", "silent", "unknown"]);
        assert_eq!(pipeline.stats().failing_rules["odd"], "the table has no column \"extra\"");
        assert_eq!(pipeline.stats().failing, None);
    }
    assert_eq!(
        (count(&dir, &format!("{raised} = 'hot'")).await, count(&dir, &format!("{raised} = 'unknown'")).await),
        (1, 0)
    );

    alter_fields(&dir, |fields| {
        fields.push(json!({"id": 100, "name": "extra", "required": false, "type": "double"}));
    })
    .await;
    again.sweep().await.unwrap();
    assert_eq!(count(&dir, &format!("{raised} = 'silent'")).await, 1);
    commit(&again, read(5, 20)).await;
    commit(&again, read(6, 90)).await;
    assert_eq!(failing(&again), [""; 0]);
    assert_eq!(count(&dir, &format!("{raised} = 'unknown'")).await, 1);

    // One that never worked is a mistake.
    let mut wrong = config();
    wrong.rules[0].name = "other".into();
    wrong.rules[1].filter = Some("nothing > 1".into());
    let why = Pipeline::open(wrong).await.unwrap_err().to_string();
    assert!(why.starts_with("rule \"hot\": where:"), "{why}");
}

/// Rules can need the rows of one batch again, and the table doesn't tell the batches of one commit apart. That goes for
/// a rule, too, that would look at rows if the table had its columns.
#[tokio::test]
async fn each_batch_is_a_commit_also_for_a_rule_whose_column_is_gone() {
    for (rule, expected) in [("range: {column: extra, max: 80}", 3), ("missing_data: {after: 2h}", 1)] {
        let dir = TempDir::new().unwrap();
        let rules = format!("rules: [{{name: r, {rule}}}]\n");
        let columns = "time:timestamptz, device:string, value:double, extra:double";
        let config = || with_columns(&dir, &rules, columns, "device");
        let flush = async |pipeline: &Pipeline, seconds: std::ops::Range<u32>| {
            let before = pipeline.stats().commits;
            let push = |s: u32| pipeline.push(ndjson(&[record("a", s)]).with_id(s.to_string())).unwrap();
            let receipts: Vec<_> = seconds.map(push).collect();
            pipeline.flush().await.unwrap();
            for receipt in receipts {
                receipt.committed().await.unwrap();
            }
            pipeline.stats().commits - before
        };
        let pipeline = Pipeline::open(config()).await.unwrap();
        assert_eq!(flush(&pipeline, 1..4).await, expected, "{rule}, with the column");
        alter_fields(&dir, |fields| fields.retain(|f| f["name"] != "extra")).await;
        // It learns of the new schema with a commit.
        commit(&pipeline, ndjson(&[record("a", 4)])).await;
        assert_eq!(pipeline.stats().failing_rules.len(), usize::from(expected == 3), "{rule}");
        assert_eq!(flush(&pipeline, 5..8).await, expected, "{rule}, without the column");
        let again = Pipeline::open(config()).await.unwrap();
        assert_eq!(flush(&again, 8..11).await, expected, "{rule}, opened without the column");
        assert_eq!(flush(&again, 1..11).await, 1, "{rule}: the fourth batch had no id");
    }
}
