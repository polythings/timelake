//! Whole pipelines that read a stream through its API: a function in this process answers the requests,
//! with the [`FakeStream`] behind it, so there is no connection.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::{HeaderMap, Response, StatusCode};
use object_store::client::{HttpClient, HttpError, HttpRequest, HttpResponse, HttpService};
use serde_json::{Value, json};
use tempfile::TempDir;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::util::display::array_value_to_string;
use timelake::{Lake, Session};
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinHandle;

use super::api::{millis, seconds};
use super::fake::FakeStream;
use super::packed::pack;
use super::stream::Problem;
use super::*;
use crate::config::{Config, InputConfig, PushConfig};
use crate::pipeline::tests::changes::drop_column;
use crate::pipeline::tests::{Fault, Faulty, start_faulty};

/// Far longer than what is waited for takes.
const SOON: Duration = Duration::from_mins(1);

/// The API of one stream.
#[derive(Clone, Debug)]
struct Served {
    stream: Arc<FakeStream>,
    reads: Arc<AtomicU64>,
    /// Ms that the stream and its readers are ahead of the time.
    ahead: Arc<AtomicI64>,
}

fn serve(shards: u32, retention: Duration) -> Served {
    let ahead = Arc::new(AtomicI64::new(0));
    let stream = Arc::new(FakeStream::new(clock(&ahead), shards, retention, 1));
    Served { stream, reads: Arc::default(), ahead }
}

#[async_trait]
impl HttpService for Served {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        assert_eq!((request.method().as_str(), request.uri().to_string().as_str()), ("POST", "http://kinesis.test/"));
        let (status, answer) = answer(self, request.headers(), request.body().as_bytes().unwrap());
        Ok(Response::builder().status(status).body(answer.into()).unwrap())
    }
}

fn clock(ahead: &Arc<AtomicI64>) -> Clock {
    let (ahead, system) = (ahead.clone(), Clock::system());
    Clock(Arc::new(move || system.now() + ahead.load(Ordering::Relaxed)))
}

fn answer(Served { stream, reads, .. }: &Served, headers: &HeaderMap, body: &[u8]) -> (StatusCode, String) {
    let header = |name: &str| headers.get(name).map_or("", |value| value.to_str().unwrap());
    let signed = header("authorization");
    assert!(signed.starts_with("AWS4-HMAC-SHA256 Credential=key/"), "{signed}");
    assert!(signed.contains("/eu-west-1/kinesis/aws4_request"), "{signed}");
    assert!(signed.contains("x-amz-target"), "what is asked for is signed: {signed}");
    assert_eq!(header("content-type"), "application/x-amz-json-1.1");
    let input: Value = serde_json::from_slice(body).unwrap();
    let action = header("x-amz-target").strip_prefix("Kinesis_20131202.").unwrap();
    if action == "GetRecords" {
        reads.fetch_add(1, Ordering::Relaxed);
    }
    let answered = match action {
        "DescribeStreamSummary" => stream.describe().map(|stream| {
            json!({"StreamDescriptionSummary": {
                "StreamARN": "arn:aws:kinesis:eu-west-1:1:stream/plant", "StreamName": "plant",
                "StreamCreationTimestamp": seconds(stream.created_at),
                "RetentionPeriodHours": stream.retention.as_secs() / 3600,
            }})
        }),
        "ListShards" => stream.shards().map(|shards| {
            // One on each page.
            let n: usize = input["NextToken"].as_str().map_or(0, |token| token.parse().unwrap());
            assert_eq!(input["StreamName"].is_null(), n > 0, "a token stands for the stream");
            let listed = shards.get(n).map(|shard| {
                let (first, last) = shard.hashes.unwrap();
                json!({
                    "ShardId": shard.id, "ParentShardId": shard.parents.first(),
                    "AdjacentParentShardId": shard.parents.get(1),
                    "HashKeyRange": {"StartingHashKey": first.to_string(), "EndingHashKey": last.to_string()},
                    "SequenceNumberRange": {"StartingSequenceNumber": "0"},
                })
            });
            let next = (n + 1 < shards.len()).then(|| (n + 1).to_string());
            json!({"Shards": listed.into_iter().collect::<Vec<_>>(), "NextToken": next})
        }),
        "GetShardIterator" => {
            let number = || input["StartingSequenceNumber"].as_str().unwrap().to_owned();
            let from = match input["ShardIteratorType"].as_str().unwrap() {
                "TRIM_HORIZON" => From::Oldest,
                "AT_TIMESTAMP" => From::Time(millis(input["Timestamp"].as_f64().unwrap())),
                "AFTER_SEQUENCE_NUMBER" => From::After(number()),
                // The one before it need not be there.
                "AT_SEQUENCE_NUMBER" => From::After((number().parse::<u128>().unwrap() - 1).to_string()),
                other => panic!("{other}"),
            };
            let pointer = stream.pointer(input["ShardId"].as_str().unwrap(), &from);
            pointer.map(|pointer| json!({"ShardIterator": pointer}))
        }
        "GetRecords" => stream.read(input["ShardIterator"].as_str().unwrap()).map(|read| {
            let records = read.records.iter().map(|record| {
                json!({
                    "SequenceNumber": record.sequence_number, "PartitionKey": record.partition_key,
                    "ApproximateArrivalTimestamp": seconds(record.arrived_at), "Data": BASE64.encode(&record.data),
                })
            });
            json!({
                "Records": records.collect::<Vec<_>>(), "NextShardIterator": read.next,
                "MillisBehindLatest": u64::try_from(read.behind.as_millis()).unwrap(),
            })
        }),
        other => panic!("{other}: the policy on the page doesn't allow it"),
    };
    let refused = |kind: &str| json!({"__type": format!("com.amazonaws.kinesis#{kind}"), "message": "why"}).to_string();
    match answered {
        Ok(answer) => (StatusCode::OK, answer.to_string()),
        Err(Problem::Busy) => (StatusCode::BAD_REQUEST, refused("ProvisionedThroughputExceededException")),
        Err(Problem::PointerExpired) => (StatusCode::BAD_REQUEST, refused("ExpiredIteratorException")),
        Err(Problem::NoShard) => (StatusCode::BAD_REQUEST, refused("ResourceNotFoundException")),
        Err(Problem::Other(_)) => (StatusCode::INTERNAL_SERVER_ERROR, refused("InternalFailure")),
    }
}

/// A pipeline with one input. Its `input` and what comes after it is up to the test.
fn config(dir: &TempDir, input: &str, more: &str) -> Config {
    let yaml = format!(
        "name: p\nwarehouse: {}\ninputs:\n  - type: kinesis\n    name: plant\n    \
         stream: plant\n    region: eu-west-1\n    endpoint: http://kinesis.test\n    takeover_after: 3s\n{input}\
         outputs:\n  table:\n    name: iot.r\n    create:\n      time_column: time\n      \
         series_key: [device]\n      schema: >-\n        time:timestamptz, device:string, value:double, \
         shard:string, sequence:string, key:string, arrived:timestamptz\n{more}",
        dir.path().display()
    );
    let mut config = Config::from_yaml_with(&yaml, |_| None).unwrap();
    // Shorter than a file can say.
    config.buffer.max_age = Duration::from_millis(100);
    let [InputConfig::Kinesis(kinesis)] = &mut config.inputs[..] else { panic!("{:?}", config.inputs) };
    kinesis.read_every = Duration::from_millis(200);
    config
}

struct Process {
    pipeline: Pipeline,
    stop: oneshot::Sender<()>,
    reader: JoinHandle<Result<()>>,
    output: ToPipeline,
}

impl Process {
    async fn start(served: &Served, config: Config, decoder: Option<Counts>) -> Self {
        let inputs = config.inputs.clone();
        Self::of(Box::pin(Pipeline::open(config)).await.unwrap(), &inputs, served, decoder)
    }

    /// One whose commits begin when the test gives a permit.
    async fn held(
        dir: &TempDir,
        served: &Served,
        config: Config,
        decoder: Option<Counts>,
        permits: &Arc<Semaphore>,
    ) -> (Self, Arc<Faulty>) {
        let (inputs, fault) = (config.inputs.clone(), Fault::HangUntilPermitted(permits.clone()));
        let (pipeline, table) = start_faulty(dir, config, fault).await;
        (Self::of(pipeline, &inputs, served, decoder), table)
    }

    /// Reads the first of `inputs` into `pipeline`.
    fn of(pipeline: Pipeline, inputs: &[InputConfig], served: &Served, decoder: Option<Counts>) -> Self {
        let [InputConfig::Kinesis(kinesis), ..] = inputs else { panic!("{inputs:?}") };
        let mut reader = KinesisReader::new(&pipeline, kinesis.clone()).unwrap();
        let api = Api::new("plant", Some("eu-west-1"), kinesis.endpoint.as_deref()).unwrap();
        reader.stream = Arc::new(api.answered_by(HttpClient::new(served.clone())));
        reader.clock = clock(&served.ahead);
        if let Some(decoder) = decoder {
            reader = reader.with_decoder(decoder);
        }
        let (stop, stopped) = oneshot::channel();
        let output = reader.output.clone();
        let reader = tokio::spawn(reader.run(async {
            let _ = stopped.await;
        }));
        Self { pipeline, stop, reader, output }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(SOON, self.reader).await.unwrap().unwrap().unwrap();
        self.pipeline.close(SOON).await.unwrap();
    }

    /// How many records it keeps that the decoder has read.
    fn decoded(&self) -> usize {
        self.output.decoding().unwrap().done.len()
    }

    async fn until(&self, what: &str, done: impl Fn(&crate::Stats) -> bool) {
        let waited = tokio::time::timeout(SOON, async {
            while !done(&self.pipeline.stats()) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        assert!(waited.await.is_ok(), "{what}: {:?}", self.pipeline.stats());
    }
}

fn lake(dir: &TempDir) -> Lake {
    Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap()
}

/// How many rows the table's files have. A query leaves out copies of a row, and this doesn't.
async fn stored(dir: &TempDir) -> String {
    let table = lake(dir).table("iot.r").await.unwrap();
    table.current_snapshot().unwrap().summary().additional_properties["total-records"].clone()
}

/// The rows of a query over a lake opened anew, their values joined by spaces.
async fn rows(dir: &TempDir, sql: &str) -> Vec<String> {
    let batches = Session::new(lake(dir)).sql(sql).await.unwrap().collect().await.unwrap();
    let row = |batch: &RecordBatch, n| {
        let values = batch.columns().iter().map(|column| array_value_to_string(column, n).unwrap());
        values.collect::<Vec<_>>().join(" ")
    };
    batches.iter().flat_map(|batch| (0..batch.num_rows()).map(|n| row(batch, n))).collect()
}

fn reading(device: &str, second: u32, value: u32) -> String {
    json!({"time": format!("2026-01-01T00:00:{second:02}Z"), "device": device, "value": value}).to_string()
}

const FIELDS: &str = "    fields: {shard: shard, sequence_number: sequence, partition_key: key, arrived_at: arrived}\n";

/// Records of a producer library with several in one, shards that are split, a record that can't be read,
/// and what the stream knows of each.
#[tokio::test]
async fn records_go_to_the_table_with_what_the_stream_knows_of_them() {
    let (dir, served) = (TempDir::new().unwrap(), serve(2, Duration::from_hours(24)));
    let stream = &served.stream;
    let process = Process::start(&served, config(&dir, FIELDS, ""), None).await;
    let (shard, first) = stream.put("a", reading("a", 1, 1));
    // One of the two belongs to the other shard, as after a split that the producer hasn't noticed yet.
    let (one, two, other) = (reading("a", 2, 2), reading("b", 1, 7), reading("c", 1, 1));
    let elsewhere = stream.open_shards().into_iter().find(|s| s.id != shard).unwrap().hashes.unwrap().0;
    let here = stream.open_shards().into_iter().find(|s| s.id == shard).unwrap().hashes.unwrap().0;
    let packed: [(&str, Option<u128>, &[u8]); 3] =
        [("a", None, one.as_bytes()), ("b", Some(here), two.as_bytes()), ("c", Some(elsewhere), other.as_bytes())];
    stream.put("a", pack(&packed));
    let (_, bad) = stream.put("a", "?");
    let stats = |rows, rejected| move |stats: &crate::Stats| (stats.rows, stats.rejected) == (rows, rejected);
    process.until("the first records", stats(3, 2)).await;
    stream.split(&shard);
    // It replaces the first one, whichever shard has it now.
    let (_, later) = stream.put("a", reading("a", 1, 5));
    process.until("the record after the split", stats(4, 2)).await;

    let sql = "SELECT device, CAST(value AS INT), key, sequence FROM iot.r ORDER BY device, time";
    let found = rows(&dir, sql).await;
    assert_eq!(found.len(), 3, "{found:?}");
    assert_eq!(found[0], format!("a 5 a {}", later.sequence_number));
    assert!(found[1].starts_with("a 2 a ") && found[1].ends_with("/0"), "{found:?}");
    assert!(found[2].starts_with("b 7 b ") && found[2].ends_with("/1"), "{found:?}");
    let arrived = "SELECT count(*) FROM iot.r WHERE shard LIKE 'shardId-%' AND arrived > now() - INTERVAL '1 minute' \
                   AND arrived <= now()";
    assert_eq!(rows(&dir, arrived).await, ["3"]);
    let letters = "SELECT payload, source FROM iot.r_dead_letter WHERE reason NOT LIKE '%another shard%'";
    assert_eq!(rows(&dir, letters).await, [format!("? {shard}/{}", bad.sequence_number)]);
    // The producer library would send it again. Another program might not, so it isn't left out without a word.
    let letters = "SELECT payload FROM iot.r_dead_letter WHERE reason LIKE 'its key \"c\" belongs to another shard%'";
    assert_eq!(rows(&dir, letters).await, [other]);

    let of_stream = process.pipeline.stats().streams["plant"].clone();
    assert!(of_stream.reads && of_stream.gaps == 0, "{of_stream:?}");
    process.until("the shards", |stats| stats.streams["plant"].behind.len() == 3).await;
    let behind = &process.pipeline.stats().streams["plant"].behind;
    assert!(!behind.contains_key(&shard) && behind.values().all(|behind| *behind < SOON), "{behind:?}");
    assert!(first.sequence_number < later.sequence_number || first.sequence_number.len() < later.sequence_number.len());
    process.stop().await;
}

/// A reading and its correction can be in two shards. The one that the stream got last counts, and not the one that is
/// read last.
#[tokio::test]
async fn the_record_that_the_stream_got_last_counts() {
    let (dir, served) = (TempDir::new().unwrap(), serve(2, Duration::from_hours(24)));
    let process = Process::start(&served, config(&dir, "", ""), None).await;
    let now = clock(&served.ahead).now();
    let (shard, _) = served.stream.put_at("a", reading("d", 1, 2), now - 10_000);
    process.until("the correction", |stats| stats.rows == 1).await;
    let elsewhere = (0..100).map(|n| format!("key-{n}")).find(|key| !served.stream.has_key(&shard, key)).unwrap();
    served.stream.put_at(&elsewhere, reading("d", 1, 1), now - 20_000);
    process.until("the reading", |stats| stats.rows == 2).await;
    process.stop().await;
    assert_eq!(rows(&dir, "SELECT CAST(value AS INT) FROM iot.r").await, ["2"]);
}

/// A function is called for a time that it has asked for once the table has all that the stream got until then. Here the
/// time is over when the second process starts, and records are still in the stream that arrived before it.
#[tokio::test]
#[ignore = "needs Python with PyArrow and NumPy, see tests/functions.rs"]
async fn a_function_waits_for_what_is_in_the_stream() {
    let (dir, served) = (TempDir::new().unwrap(), serve(2, Duration::from_hours(24)));
    let crate_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let own = || crate_dir.join("../../.venv/bin/python");
    let python = std::env::var_os("TIMELAKE_TEST_PYTHON").map_or_else(own, PathBuf::from);
    let program = crate_dir.join("tests/functions/silent.py");
    let more = format!(
        "functions:\n  - {{name: silent, program: {}, python: {}, settle: 100ms}}\n",
        program.display(),
        python.display()
    );
    let config = || config(&dir, "", &more);

    let (stream, first) = (served.stream.clone(), Process::start(&served, config(), None).await);
    let sending = tokio::spawn(async move {
        // For so long that the wait after the first records is over before the last one comes.
        for second in 0..16 {
            stream.put("a", reading("a", second, 1));
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    });
    first.until("the first records", |stats| stats.functions["silent"].rows > 0).await;
    first.stop().await;
    sending.await.unwrap();
    let second = Process::start(&served, config(), None).await;
    second.until("the call after the last record", |stats| stats.functions["silent"].events > 0).await;
    second.stop().await;

    // Two seconds after the last record, and not after those that the first process had seen.
    let events = "SELECT device, date_trunc('millisecond', time) = (SELECT max(date_trunc('millisecond', _ingest_ts)) \
                  FROM iot.r) + INTERVAL '2 seconds' FROM iot.r_events";
    assert_eq!(rows(&dir, events).await, ["a true"]);
}

/// A second process waits, and goes on where the first one ended. Nothing is stored twice.
#[tokio::test]
async fn another_process_goes_on() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    let config = || config(&dir, "", "");
    let first = Process::start(&served, config(), None).await;
    served.stream.put("a", reading("a", 1, 1));
    first.until("the first record", |stats| stats.rows == 1).await;
    let second = Process::start(&served, config(), None).await;
    second.until("the second process", |stats| stats.connected["plant"]).await;
    served.stream.put("a", reading("a", 2, 2));
    first.until("the second record", |stats| stats.rows == 2).await;
    let stats = second.pipeline.stats();
    assert!(!stats.streams["plant"].reads && stats.rows == 0, "{stats:?}");
    first.stop().await;
    served.stream.put("a", reading("a", 3, 3));
    second.until("the third record", |stats| stats.rows == 1).await;
    assert!(second.pipeline.stats().streams["plant"].reads);
    second.stop().await;
    // Copies of a row would be counted here.
    let sql = "SELECT count(*), sum(CAST(value AS INT)) FROM iot.r";
    assert_eq!(rows(&dir, sql).await, ["3 6"]);
    assert_eq!(stored(&dir).await, "3");
}

/// After a rollback of the table the input goes on where it was: what was rolled back isn't read again, and a new batch
/// isn't taken for one of those.
#[tokio::test]
async fn a_rollback_does_not_read_the_stream_again() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    let read = async |second, value| {
        let process = Process::start(&served, config(&dir, "", ""), None).await;
        served.stream.put("a", reading("a", second, value));
        process.until("the record", |stats| stats.rows == 1).await;
        process.stop().await;
        lake(&dir).table("iot.r").await.unwrap()
    };
    let first = read(1, 1).await;
    let second = read(2, 2).await;
    assert_eq!([&first, &second].map(|table| table.batch_number("p/plant")), [Some(1), Some(2)]);
    let back = second.rollback(first.current_snapshot().unwrap().snapshot_id()).await.unwrap();
    assert_eq!(back.batch_number("p/plant"), Some(1));
    let third = read(3, 3).await;
    assert_eq!(third.batch_number("p/plant"), Some(3));
    assert_eq!(rows(&dir, "SELECT CAST(value AS INT) FROM iot.r ORDER BY 1").await, ["1", "3"]);
}

/// Somebody deletes the files to have the stream read once more. The batches are other ones than those that the table
/// has.
#[tokio::test]
async fn a_stream_can_be_read_again() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    for (value, all) in [(1, "1"), (2, "3")] {
        served.stream.put("a", reading("a", value, value));
        let process = Process::start(&served, config(&dir, "", ""), None).await;
        process.until("the records", |stats| stats.rows == u64::from(value)).await;
        process.stop().await;
        std::fs::remove_dir_all(dir.path().join("iot/r/ingest/p/positions")).unwrap();
        assert_eq!(stored(&dir).await, all);
    }
    assert_eq!(rows(&dir, "SELECT CAST(value AS INT) FROM iot.r ORDER BY 1").await, ["1", "2"]);
}

/// How far the stream was read belongs to the table: one that is dropped and created again gets every record
/// that the stream has, and nothing is left of the first one.
#[tokio::test]
async fn a_new_table_begins_at_the_start() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    // A drop leaves the empty folders of a local disk.
    let positions = || {
        let all = std::fs::read_dir(dir.path().join("iot/r/ingest/p/positions")).unwrap().map(Result::unwrap);
        let kept = all.filter(|table| std::fs::read_dir(table.path().join("plant")).unwrap().next().is_some());
        kept.map(|table| table.file_name().into_string().unwrap()).collect::<Vec<_>>()
    };
    served.stream.put("a", reading("a", 1, 1));
    let first = Process::start(&served, config(&dir, "", ""), None).await;
    first.until("the first record", |stats| stats.rows == 1).await;
    first.stop().await;
    let before = positions();
    let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
    assert_eq!(before, [lake.table("iot.r").await.unwrap().metadata().uuid().to_string()]);
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(positions(), <[String; 0]>::default());

    served.stream.put("a", reading("a", 2, 2));
    let second = Process::start(&served, config(&dir, "", ""), None).await;
    second.until("both records", |stats| stats.rows == 2).await;
    second.stop().await;
    assert!(positions().len() == 1 && positions() != before);
    assert_eq!(rows(&dir, "SELECT CAST(value AS INT) FROM iot.r ORDER BY 1").await, ["1", "2"]);

    let goes_on = "outputs: {table: {name: iot.r, when_replaced: continue}}\n\
                   name: p\nwarehouse: /tmp\ninputs: [{type: kinesis, name: plant, stream: plant}]";
    let why = Config::from_yaml_with(goes_on, |_| None).unwrap_err().to_string();
    assert!(why.contains("outputs.table.when_replaced: must be stop with the input \"plant\""), "{why}");
}

/// The stream deletes a record while nobody reads. The next process says so and goes on, or stops.
#[tokio::test]
async fn lost_records_are_reported() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    let process = Process::start(&served, config(&dir, "", ""), None).await;
    served.stream.put("a", reading("a", 1, 1));
    process.until("the first record", |stats| stats.rows == 1).await;
    process.stop().await;
    served.stream.put("a", reading("a", 2, 2));
    served.ahead.store(48 * 3_600_000, Ordering::Relaxed);
    served.stream.put("a", reading("a", 3, 3));

    let stops = Process::start(&served, config(&dir, "    on_gap: stop\n", ""), None).await;
    let why = tokio::time::timeout(SOON, stops.reader).await.unwrap().unwrap().unwrap_err().to_string();
    assert!(why.contains("deleted records of shardId-000000000000") && why.contains("on_gap: continue"), "{why}");
    stops.pipeline.close(SOON).await.unwrap();

    let goes_on = Process::start(&served, config(&dir, "", ""), None).await;
    goes_on.until("the third record", |stats| stats.rows == 1).await;
    assert_eq!(goes_on.pipeline.stats().streams["plant"].gaps, 1);
    goes_on.stop().await;
    let sql = "SELECT CAST(value AS INT) FROM iot.r ORDER BY 1";
    assert_eq!(rows(&dir, sql).await, ["1", "3"]);
    let letter = "SELECT count(*) FROM iot.r_dead_letter WHERE source = 'shardId-000000000000' \
                  AND reason LIKE 'the stream had deleted records of shardId-000000000000 before%'";
    assert_eq!(rows(&dir, letter).await, ["1"]);
}

/// What another process does to the newest file of positions.
type Change = fn(&mut Value);

/// The newest of the files of `positions`, and its number.
fn newest_file(positions: &Path) -> (u64, PathBuf) {
    let number = |path: &Path| path.file_stem()?.to_str()?.strip_prefix('v')?.parse().ok();
    let of_the_table = positions.read_dir().unwrap().next().unwrap().unwrap().path();
    let files = of_the_table.join("plant").read_dir().unwrap().map(|file| file.unwrap().path());
    files.filter_map(|path| Some((number(&path)?, path))).max().unwrap()
}

/// Reads `<device> <difference>`, and refuses anything else. A value is the sum of the differences.
#[derive(Default)]
struct Counts {
    sums: HashMap<String, u32>,
    /// How long the note is that it gives each record.
    note: usize,
    /// The files of positions, and what another process writes there while this one reads the first record.
    disturbed: Option<(PathBuf, Change)>,
}

impl RecordDecoder for Counts {
    fn decode(&mut self, record: &StreamRecord<'_>) -> Result<Payload, String> {
        if let Some((files, change)) = self.disturbed.take() {
            let (number, newest) = newest_file(&files);
            let mut file: Value = serde_json::from_slice(&fs::read(&newest).unwrap()).unwrap();
            change(&mut file);
            fs::write(newest.with_file_name(format!("v{}.json", number + 1)), file.to_string()).unwrap();
        }
        let text = std::str::from_utf8(record.data).map_err(|e| e.to_string())?;
        let (device, more) = text.split_once(' ').ok_or("no difference")?;
        let value = self.sums.entry(device.into()).or_default();
        *value += more.parse::<u32>().map_err(|e| e.to_string())?;
        let mut row = json!({"time": time(record.arrived_at), "device": device, "value": *value});
        if self.note > 0 {
            row["note"] = "x".repeat(self.note).into();
        }
        Ok(Payload::Json(row.to_string().into()))
    }
}

/// A format of one's own, whose records mean nothing without the ones before them.
#[tokio::test]
async fn a_decoder_sees_the_records_of_a_key_in_order() {
    let (dir, served) = (TempDir::new().unwrap(), serve(3, Duration::from_hours(24)));
    let mut open = vec![];
    for n in 1..=40 {
        served.stream.put("a", format!("a {n}"));
        served.stream.put("b", "b 1");
        if n == 20 {
            open = served.stream.open_shards();
            served.stream.split(&open[0].id);
            served.stream.merge(&open[1].id, &open[2].id);
        }
    }
    served.stream.put("b", "b one");
    assert_eq!(open.len(), 3);
    let process = Process::start(&served, config(&dir, "", ""), Some(Counts::default())).await;
    process.until("all records", |stats| stats.rows == 80 && stats.rejected == 1).await;
    process.stop().await;
    let sql = "SELECT device, CAST(max(value) AS INT) FROM iot.r GROUP BY device ORDER BY device";
    assert_eq!(rows(&dir, sql).await, ["a 820", "b 40"]);
    let letter = "SELECT payload, reason FROM iot.r_dead_letter";
    assert_eq!(rows(&dir, letter).await, ["b one invalid digit found in string"]);
}

/// The table has a batch, and this process can't say so in the files. It reads the batch again, and the decoder knows
/// its records already, or all later values would be too high. If the table takes long, it doesn't have the first one
/// yet when the batch comes again, and both wait for the same commit. Either way it is there once.
#[tokio::test]
async fn a_decoder_sees_the_records_of_a_batch_that_comes_again_once() {
    for takes_long in [false, true] {
        let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
        let positions = dir.path().join("iot/r/ingest/p/positions");
        let comes_and_goes: Change = |file| file["reader"] = Value::Null;
        let counts = Counts { disturbed: Some((positions.clone(), comes_and_goes)), ..Counts::default() };
        let mut config = config(&dir, "", "");
        let [InputConfig::Kinesis(kinesis)] = &mut config.inputs[..] else { panic!("{:?}", config.inputs) };
        // The next file is due after a third of that, so only when the clock below has gone on, and not because the
        // machine is slow.
        kinesis.takeover_after = Some(Duration::from_hours(1));
        let permits = Arc::new(Semaphore::new(usize::from(!takes_long)));
        let (process, table) = Process::held(&dir, &served, config, Some(counts), &permits).await;

        served.stream.put("a", "a 1");
        table.attempted(1).await;
        process.until("the batch", |stats| takes_long || stats.rows == 1).await;
        let (disturbed, asked) = (newest_file(&positions), served.reads.load(Ordering::Relaxed));
        served.ahead.fetch_add(25 * 60_000, Ordering::Relaxed);
        let is_read_again =
            |_: &crate::Stats| newest_file(&positions) > disturbed && served.reads.load(Ordering::Relaxed) > asked + 2;
        process.until("the batch again", is_read_again).await;
        // For the next record, too.
        permits.add_permits(2);
        // Whatever came to the pipeline after the first one was found to be the same.
        let is_known = |stats: &crate::Stats| stats.rows == 1 && stats.batches == 1 + stats.duplicates;
        process.until("one of them", |stats| is_known(stats) && (takes_long || stats.duplicates == 1)).await;

        served.stream.put("a", "a 1");
        process.until("the next record", |stats| stats.rows == 2).await;
        process.stop().await;
        assert_eq!(rows(&dir, "SELECT CAST(value AS INT) FROM iot.r ORDER BY time").await, ["1", "2"]);
        assert_eq!(stored(&dir).await, "2", "takes long: {takes_long}");
    }
}

/// Somebody drops a column while a batch with a value for it is written, and another one when the batch comes again. The
/// stream is asked for nothing twice: the process still has the records, and reads them into each new schema. Those that
/// never fit are dead letters, and the next ones go on after them.
#[tokio::test]
async fn records_are_read_again_when_a_column_is_dropped() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    let mut config = config(&dir, "", "");
    config.outputs.table.create.as_mut().unwrap().schema.push_str(", extra:double, more:double");
    let permits = Arc::new(Semaphore::new(0));
    let (process, table) = Process::held(&dir, &served, config, None, &permits).await;
    let with = |second, column| reading("a", second, second).replace('}', &format!(r#","{column}":5}}"#));
    let records = [with(1, "extra"), with(2, "more"), reading("a", 3, 3)];
    served.stream.put("a", pack(&records.each_ref().map(|record| ("a", None, record.as_bytes()))));
    let positions = dir.path().join("iot/r/ingest/p/positions");
    let mut read_until = vec![];
    for (attempts, column) in [(1, "extra"), (2, "more")] {
        table.attempted(attempts).await;
        let file: Value = serde_json::from_slice(&fs::read(newest_file(&positions).1).unwrap()).unwrap();
        assert_ne!(file["state"]["batch"], Value::Null);
        read_until.push(file["state"]["shards"].clone());
        assert_eq!(rows(&dir, "SELECT 1 FROM iot.r").await, [""; 0]);
        drop_column(&dir, column).await;
        permits.add_permits(1);
    }
    assert_eq!(read_until[0], read_until[1], "it isn't past the batch");
    // For the batch, and the next record.
    permits.add_permits(2);
    process.until("the batch", |stats| stats.rows == 1).await;
    served.stream.put("a", reading("a", 4, 4));
    process.until("the next record", |stats| stats.rows == 2).await;
    let stats = process.pipeline.stats();
    assert_eq!((stats.returned, stats.duplicates, stats.failing, stats.streams["plant"].gaps), (2, 0, None, 0));
    process.stop().await;
    assert_eq!(rows(&dir, "SELECT CAST(value AS INT) FROM iot.r ORDER BY time").await, ["3", "4"]);
    assert_eq!(stored(&dir).await, "2");
    // The first one was refused both times.
    let letters = "SELECT DISTINCT payload FROM iot.r_dead_letter ORDER BY payload";
    assert_eq!(rows(&dir, letters).await, records[..2]);
}

/// 900 records that fit in the table, but not all at once in the memory for a batch.
fn too_much_at_once(dir: &TempDir, served: &Served) -> Config {
    let limits = "limits: {max_held_bytes: 32MiB}\nbuffer: {max_bytes: 16MiB}\n";
    let mut config = config(dir, "", limits);
    config.outputs.table.create.as_mut().unwrap().schema.push_str(", note:string");
    config.buffer.max_age = Duration::from_millis(100);
    let ones = vec![("a", None, &b"a 1"[..]); 100];
    for _ in 0..9 {
        served.stream.put("a", pack(&ones));
    }
    config
}

/// They come in parts, and each goes through the decoder once, also if this process has written the next file and
/// doesn't know it.
#[tokio::test]
async fn records_that_take_too_much_memory_together_are_stored() {
    let has_written: Change = |file| {
        file["state"]["batches"] = 2.into();
        file["state"]["batch"]["number"] = 2.into();
    };
    for change in [None, Some(has_written)] {
        let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
        let config = too_much_at_once(&dir, &served);
        let disturbed = change.map(|change| (dir.path().join("iot/r/ingest/p/positions"), change));
        let counts = Counts { note: 40_000, disturbed, ..Counts::default() };
        let process = Process::start(&served, config, Some(counts)).await;
        process.until("all records", |stats| stats.rows + stats.rejected == 900).await;
        let stats = process.pipeline.stats();
        assert_eq!((stats.rows, stats.duplicates), (900, 0));
        process.stop().await;
        assert_eq!(rows(&dir, "SELECT CAST(max(value) AS INT) FROM iot.r").await, ["900"]);
    }
}

/// Another process takes the stream while this one has a batch that comes in parts: it stays and is silent, or it has
/// stored all of them and is gone. This one keeps nothing of what the decoder made of them, and later only the records
/// of the last batch.
#[tokio::test]
async fn what_a_decoder_made_is_forgotten_with_the_stream() {
    let stays: Change = |file| file["reader"] = "another".into();
    let has_stored_them: Change = |file| {
        let batch = file["state"]["batch"].take();
        file["state"]["shards"] = batch["shards"].clone();
        file["state"]["batches"] = 7.into();
        file["reader"] = Value::Null;
    };
    for (what, change, rows) in [("stays", stays, 900), ("has stored them", has_stored_them, 0)] {
        let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
        let config = too_much_at_once(&dir, &served);
        let disturbed = Some((dir.path().join("iot/r/ingest/p/positions"), change));
        let counts = Counts { note: 40_000, disturbed, ..Counts::default() };
        let process = Process::start(&served, config, Some(counts)).await;
        process.until(what, |_| process.decoded() == 900).await;
        process.until(what, |_| process.decoded() == 0).await;
        process.until(what, |stats| stats.rows == rows).await;
        served.stream.put("a", "a 1");
        process.until(what, |stats| stats.rows == rows + 1).await;
        assert_eq!(process.decoded(), 1, "{what}");
        assert_eq!(process.pipeline.stats().rejected, 0, "{what}");
        process.stop().await;
    }
}

/// A packed record can have few bytes, and takes far more in memory. If there are too many in one record, that is a
/// dead letter as it was sent, and the next one is stored.
#[tokio::test]
async fn a_record_with_too_many_packed_ones_is_a_dead_letter() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    let packed = pack(&vec![("a", None, &b""[..]); 90_000]);
    assert!(packed.len() < 1 << 20);
    served.stream.put("a", packed);
    served.stream.put("a", reading("a", 1, 1));
    let limits = "limits: {max_held_bytes: 32MiB}\nbuffer: {max_bytes: 16MiB}\n";
    let process = Process::start(&served, config(&dir, "", limits), None).await;
    process.until("both records", |stats| (stats.rows, stats.rejected) == (1, 1)).await;
    process.stop().await;
    let sql = "SELECT count(*) FROM iot.r_dead_letter WHERE reason LIKE '90000 records are packed in it, and take \
               more than 33554432 bytes in memory%'";
    assert_eq!(rows(&dir, sql).await, ["1"]);
}

/// The stream is deleted and created again, while the process reads and while none does. What was read of the ones
/// before counts, the table gets all that is in the new one, and what may be lost is a dead letter.
#[tokio::test]
async fn records_of_a_stream_that_was_replaced_are_stored() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    let mut config = config(&dir, "", "");
    config.buffer.max_age = Duration::from_secs(5);
    let process = Process::start(&served, config, None).await;
    process.until("the process", |stats| stats.streams["plant"].reads).await;
    served.stream.put("a", reading("a", 1, 1));
    // Once it asks for the second time from now on, it has the record, which waits for others.
    let asked = served.reads.load(Ordering::Relaxed);
    process.until("the first record", |_| served.reads.load(Ordering::Relaxed) >= asked + 2).await;
    served.stream.replace();
    served.stream.put("a", reading("a", 2, 2));
    process.until("both records", |stats| stats.rows == 2 && stats.streams["plant"].gaps == 1).await;
    process.stop().await;
    served.stream.replace();
    served.stream.put("a", reading("a", 3, 3));
    for value in 3..5 {
        served.stream.put("a", reading("a", value + 1, value + 1));
        let next = Process::start(&served, self::config(&dir, "", ""), None).await;
        let news = if value == 3 { 2 } else { 1 };
        next.until("the next records", |stats| stats.rows == news).await;
        next.stop().await;
    }
    assert_eq!(rows(&dir, "SELECT CAST(value AS INT) FROM iot.r ORDER BY 1").await, ["1", "2", "3", "4", "5"]);
    let letters = "SELECT count(*) FROM iot.r_dead_letter WHERE source IS NULL \
                   AND reason LIKE 'the stream was deleted and created again%'";
    assert_eq!(rows(&dir, letters).await, ["2"]);
}

/// A process has stored a batch, and ends before it can say so. The next one reads the batch again. A rule sees its
/// rows once, whether the first process had that rule or not, also if the batch shared its append with one of another
/// input. The records have no time of their own: theirs is when the stream got them, also the second time.
#[tokio::test]
async fn a_rule_sees_a_batch_that_is_read_again_once() {
    const HOT: &str = "rules: [{name: hot, range: {column: value, max: 80}}]\n";
    for (before, shares) in [(HOT, false), ("", false), ("", true)] {
        let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
        let config = |rules: &str, max_age| {
            let mut config = config(&dir, "    format: line_protocol\n", rules);
            config.buffer.max_age = max_age;
            config.outputs.table.create.as_mut().unwrap().schema.push_str(", measurement:string");
            let [InputConfig::Kinesis(kinesis)] = &mut config.inputs[..] else { panic!("{:?}", config.inputs) };
            // No file is written after that of the batch.
            kinesis.takeover_after = None;
            kinesis.read_ahead = 1 << 20;
            config.inputs.push(InputConfig::Push(PushConfig::default()));
            config
        };
        let first = Process::start(&served, config(before, Duration::from_hours(1)), None).await;
        if shares {
            let other = Batch::new(Payload::Json(reading("b", 1, 95).into())).with_id("other");
            first.pipeline.input("push").unwrap().push(other).unwrap();
        }
        // So large that it doesn't wait for others, with which the pipeline would wait for an hour.
        served.stream.put("a", format!("m,device=a value=90\n# {}", "-".repeat(600 << 10)));
        first.until("the record", |stats| stats.rows == if shares { 2 } else { 1 }).await;
        assert_eq!(first.pipeline.stats().commits, 1, "{shares}");
        first.reader.abort();
        first.pipeline.close(SOON).await.unwrap();

        let next = Process::start(&served, config(HOT, Duration::from_millis(100)), None).await;
        served.stream.put("a", "m,device=a value=20");
        next.until("the next record", |stats| stats.rows == 1).await;
        let stats = next.pipeline.stats();
        assert_eq!((stats.duplicates, stats.rule_unknown_times), (1, 0));
        next.stop().await;
        assert_eq!(rows(&dir, "SELECT count(*) FROM iot.r").await, [if shares { "3" } else { "2" }]);
        let events = "SELECT state, device, value FROM iot.r_events JOIN iot.r USING (time, device, value) \
                      ORDER BY time";
        assert_eq!(rows(&dir, events).await, ["raised a 90.0", "cleared a 20.0"], "{before:?}, {shares}");
    }
}

/// A process that can't reach the stream isn't ready, and the reason is in the statistics.
#[tokio::test]
async fn a_stream_that_can_not_be_reached_is_a_failure() {
    let (dir, served) = (TempDir::new().unwrap(), serve(1, Duration::from_hours(24)));
    served.stream.set(10, super::fake::Faults { other: 1.0, ..Default::default() });
    let process = Process::start(&served, config(&dir, "", ""), None).await;
    process.until("the failure", |stats| stats.failing.is_some()).await;
    let why = process.pipeline.stats().failing.unwrap();
    assert!(why.starts_with("input \"plant\": can't reach the stream: ") && why.contains("InternalFailure"), "{why}");
    served.stream.set(10, super::fake::Faults::default());
    process.until("the stream", |stats| stats.failing.is_none() && stats.streams["plant"].reads).await;
    process.stop().await;
}

/// Refused calls, answers without records, and pointers that expire only cost time.
#[tokio::test]
async fn refused_calls_are_repeated() {
    let (dir, served) = (TempDir::new().unwrap(), serve(2, Duration::from_hours(24)));
    let some = 0.2;
    let faults = super::fake::Faults { busy: some, empty: some, other: some, expired: some, old_list: 0.0 };
    served.stream.set(3, faults);
    for n in 0..20 {
        served.stream.put(&format!("key-{n}"), reading(&format!("d{n}"), n, n));
    }
    let process = Process::start(&served, config(&dir, "", ""), None).await;
    process.until("all records", |stats| stats.rows == 20).await;
    assert_eq!(rows(&dir, "SELECT count(*), sum(CAST(value AS INT)) FROM iot.r").await, ["20 190"]);
    // At most five a second for each shard.
    let reads = served.reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(served.reads.load(Ordering::Relaxed) - reads <= 2 * 6);
    served.stream.set(3, super::fake::Faults::default());
    process.stop().await;
}
