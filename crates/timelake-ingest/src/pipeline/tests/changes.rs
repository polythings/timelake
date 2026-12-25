//! Tables that change or break while a pipeline runs.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::*;
use crate::config::WhenReplaced;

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

/// Gives the table a new schema, made from its fields.
async fn alter_fields(dir: &TempDir, change: impl FnOnce(&mut Vec<Value>)) {
    alter(dir, |metadata| {
        let mut schema = metadata["schemas"].as_array().unwrap().last().unwrap().clone();
        let id = schema["schema-id"].as_i64().unwrap() + 1;
        schema["schema-id"] = json!(id);
        change(schema["fields"].as_array_mut().unwrap());
        metadata["schemas"].as_array_mut().unwrap().push(schema);
        metadata["current-schema-id"] = json!(id);
        metadata["last-column-id"] = json!(100);
    })
    .await;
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
        let table = LakeTable::new(table.clone(), WhenReplaced::Stop);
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

    async fn known(&self, ids: &[String]) -> Result<Vec<bool>, AppendError> {
        self.table.known(ids).await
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
    let destination = Arc::new(Watched::new(&table));
    let pipeline = Pipeline::start(&lake, config, &table, destination.clone()).await.unwrap();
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

/// Buffered rows with a value for a column that is gone can't be committed, however often it is
/// tried. Their senders aren't told that they were, and the next records are judged by the new
/// schema after a restart.
#[tokio::test]
async fn a_dropped_column_stops_the_pipeline_instead_of_stalling_it() {
    let dir = TempDir::new().unwrap();
    // One batch in each commit.
    let (lake, config) = (lake(&dir), config(&dir, ""));
    let table = open_table(&lake, &config.outputs.table).await.unwrap();
    let pipeline = Pipeline::start(&lake, config.clone(), &table, Arc::new(Watched::new(&table))).await.unwrap();
    commit(&pipeline, ndjson(&[record("a", 1)])).await;
    alter_fields(&dir, |fields| fields.retain(|f| f["name"] != "value")).await;
    // The first commit learns of the new schema, and the second one's rows don't fit it.
    let batches = [2, 3].map(|s| ndjson(&[record("a", s)]).with_id(s.to_string()));
    let [first, second] = batches.map(|b| pipeline.push(b).unwrap());
    let flushed = tokio::time::timeout(SOON, pipeline.flush()).await.expect("the pipeline stalls");
    assert_eq!(flushed, Err(WaitError::Stopped));
    assert_eq!(first.committed().await.unwrap().rows, 1);
    assert_eq!(second.committed().await, Err(WaitError::Stopped));
    assert_eq!(pipeline.push(ndjson(&[record("a", 4)])).unwrap_err(), PushError::Closed);
    let failing = pipeline.stats().failing.unwrap();
    let closed = pipeline.close(LONG).await.unwrap_err().to_string();
    assert!(failing.contains("value") && closed.contains("value"), "{failing} / {closed}");
    assert_eq!((stored(&dir).await, pipeline.stats().held_batches), (2, 0));

    let restarted = Pipeline::open(config).await.unwrap();
    let done = commit(&restarted, ndjson(&[record("a", 3), r#"{"time": "2026-01-01T00:00:03Z"}"#.into()])).await;
    assert_eq!((done.rows, done.rejected), (1, 1), "{done:?}");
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

/// With the option, waiting and later batches go into the new table. It doesn't know the ids of the
/// old one, and rows that don't fit it still stop the pipeline.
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
    assert_eq!((flushed, waiting.committed().await), (Err(WaitError::Stopped), Err(WaitError::Stopped)));
    let failing = pipeline.stats().failing.unwrap();
    assert!(failing.contains("buffered rows don't fit it") && failing.contains("value"), "{failing}");
    assert_eq!(stored(&dir).await, 0);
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

/// The setting counts for records that are read after the pipeline has seen it. A row that is buffered by then is
/// stored: an append that refused it would fail each time, and with it all other rows.
#[tokio::test]
async fn a_new_limit_for_times_refuses_no_row_that_was_read_before() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    commit(&pipeline, ndjson(&[from_the_future("a")])).await;
    let buffered = pipeline.push(ndjson(&[from_the_future("b")])).unwrap();
    set_max_time_ahead(&dir, Some("1h")).await;
    pipeline.flush().await.unwrap();
    assert_eq!(buffered.committed().await.unwrap().rows, 1);

    let done = commit(&pipeline, ndjson(&[from_the_future("c"), record("d", 1)])).await;
    assert_eq!((done.rows, done.rejected), (1, 1), "{done:?}");
    set_max_time_ahead(&dir, None).await;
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
