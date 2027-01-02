//! The Kafka input, with librdkafka's own mock cluster in this process and a lake in a temporary
//! directory.
#![cfg(feature = "kafka")]
#![expect(clippy::unwrap_used, reason = "test code")]

mod limit;

use std::collections::HashMap;
use std::fs::Permissions;
use std::ops::Range;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use limit::limit;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{DefaultProducerContext, FutureProducer, FutureRecord};
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use rdkafka::{Offset, TopicPartitionList};
use tempfile::TempDir;
use timelake::arrow::array::{AsArray, RecordBatch};
use timelake::arrow::datatypes::Int64Type;
use timelake::arrow::util::pretty::pretty_format_batches;
use timelake::{Lake, Session};
use timelake_ingest::config::InputConfig;
use timelake_ingest::{Config, KafkaReader, Pipeline, Result};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Commits when the test says so, or at the end.
const SLOW: &str = "buffer: {max_age: 1h}";
/// For more than one reader of a group. When one joins or leaves, the mock cluster waits for the others until
/// 1 s before their sessions end, which are 45 s long by default.
const SHORT: &str = ", options: {session.timeout.ms: 3000, heartbeat.interval.ms: 500}";
/// Far longer than what is waited for takes.
const LONG: Duration = Duration::from_secs(30);
const OFTEN: Duration = Duration::from_millis(10);
/// Asking the cluster makes a client each time.
const RARELY: Duration = Duration::from_millis(50);

/// Waits until `done`, asked every `pause`.
async fn until(pause: Duration, mut done: impl AsyncFnMut() -> bool) {
    let waiting = async {
        while !done().await {
            tokio::time::sleep(pause).await;
        }
    };
    tokio::time::timeout(LONG, waiting).await.expect("it takes too long");
}

struct Cluster {
    mock: MockCluster<'static, DefaultProducerContext>,
    producer: FutureProducer,
    partitions: i32,
}

impl Cluster {
    fn start(partitions: i32) -> Self {
        let mock = MockCluster::new(1).unwrap();
        mock.create_topic("readings", partitions, 1).unwrap();
        let producer = Self::client(&mock).create().unwrap();
        Self { mock, producer, partitions }
    }

    fn client(mock: &MockCluster<'static, DefaultProducerContext>) -> ClientConfig {
        let mut client = ClientConfig::new();
        client.set("bootstrap.servers", mock.bootstrap_servers()).set("group.id", "p-sensors");
        client
    }

    async fn send(&self, partition: i32, payload: Option<&[u8]>) {
        let record = FutureRecord::<(), [u8]> { payload, ..FutureRecord::to("readings").partition(partition) };
        self.producer.send(record, LONG).await.unwrap();
    }

    /// A reading of the device `a` at one and the same time, which the message says was sent at `sent_at` (ms).
    async fn send_value(&self, value: i32, sent_at: i64) {
        let payload = format!(r#"{{"time": "2026-01-01T00:00:00Z", "value": {value}}}"#);
        let record = FutureRecord::to("readings").partition(0).key("a").payload(&payload).timestamp(sent_at);
        self.producer.send(record, LONG).await.unwrap();
    }

    /// Records of these seconds, spread over the partitions.
    async fn send_seconds(&self, seconds: Range<i32>) {
        self.send_large(seconds, 0).await;
    }

    /// Records that have so many spaces after them.
    async fn send_large(&self, seconds: Range<i32>, spaces: usize) {
        for second in seconds {
            let record = format!(r#"{{"time": "2026-01-01T00:00:{second:02}Z", "device": "a", "value": 1.5}}"#);
            self.send(second % self.partitions, Some((record + &" ".repeat(spaces)).as_bytes())).await;
        }
    }

    /// What the cluster keeps for the group.
    fn group(&self) -> TopicPartitionList {
        let member: BaseConsumer = Self::client(&self.mock).create().unwrap();
        let mut all = TopicPartitionList::new();
        all.add_partition_range("readings", 0, self.partitions - 1);
        member.committed_offsets(all, LONG).unwrap()
    }

    /// How many messages the group has read, as the cluster knows it.
    fn read(&self) -> i64 {
        let stored = self.group();
        let offset = |offset| if let Offset::Offset(offset) = offset { offset } else { 0 };
        stored.elements().iter().map(|p| offset(p.offset())).sum()
    }

    async fn has_read(&self, messages: i64) {
        until(RARELY, async || self.read() >= messages).await;
        assert_eq!(self.read(), messages);
    }
}

struct Reading {
    pipeline: Pipeline,
    stop: oneshot::Sender<()>,
    reader: JoinHandle<Result<()>>,
}

fn config(cluster: &Cluster, warehouse: &Path, input: &str, more: &str) -> Config {
    let yaml = format!(
        "name: p\nwarehouse: {}\ninputs: [{{type: kafka, name: sensors, brokers: ['{}'], topics: \
         [readings]{input}}}]\noutputs:\n  table:\n    name: iot.r\n    create:\n      schema: \
         'time:timestamptz, device:string, value:double'\n      time_column: time\n      series_key: [device]\n{more}",
        warehouse.display(),
        cluster.mock.bootstrap_servers()
    );
    Config::from_yaml(&yaml).unwrap()
}

/// A pipeline that reads the topic `readings`.
async fn read(cluster: &Cluster, dir: &TempDir, input: &str, more: &str) -> Reading {
    let config = config(cluster, dir.path(), input, more);
    let InputConfig::Kafka(kafka) = config.inputs[0].clone() else { panic!("not a Kafka input") };
    let pipeline = Pipeline::open(config).await.unwrap();
    let reader = KafkaReader::new(&pipeline, kafka).unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let reader = tokio::spawn(reader.run(async move { drop(stopped.await) }));
    Reading { pipeline, stop, reader }
}

impl Reading {
    async fn accepted(&self, messages: u64) {
        until(OFTEN, async || self.pipeline.stats().messages >= messages).await;
    }

    async fn is_connected(&self, connected: bool) {
        until(OFTEN, async || self.pipeline.stats().connected["sensors"] == connected).await;
    }

    /// Stops as a service does.
    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.pipeline.close(LONG).await.unwrap();
        tokio::time::timeout(LONG, self.reader).await.expect("the reader doesn't stop").unwrap().unwrap();
    }

    /// Stops without a last commit, as a crash does.
    async fn crash(self) {
        self.reader.abort();
        assert!(self.reader.await.unwrap_err().is_cancelled());
        self.pipeline.close(Duration::ZERO).await.unwrap_err();
    }
}

async fn query(dir: &TempDir, sql: &str) -> Vec<RecordBatch> {
    let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
    Session::new(lake).sql(sql).await.unwrap().collect().await.unwrap()
}

async fn count(dir: &TempDir) -> i64 {
    query(dir, "SELECT count(*) FROM iot.r").await[0].column(0).as_primitive::<Int64Type>().value(0)
}

/// The cluster hears that a message was read once its rows are in the table, not before. Whoever
/// reads next goes on there.
#[tokio::test]
async fn messages_count_as_read_once_they_are_committed() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(3), TempDir::new().unwrap());
    cluster.send_seconds(0..30).await;
    let r = read(&cluster, &dir, SHORT, SLOW).await;
    r.accepted(30).await;
    r.is_connected(true).await;
    assert_eq!((cluster.read(), r.pipeline.stats().commits), (0, 0));
    r.pipeline.flush().await.unwrap();
    cluster.has_read(30).await;
    assert_eq!(count(&dir).await, 30);

    // A stop commits what was taken, and stores that it was read.
    cluster.send_seconds(30..35).await;
    r.accepted(35).await;
    r.stop().await;
    assert_eq!((cluster.read(), count(&dir).await), (35, 35));

    cluster.send_seconds(35..36).await;
    let r = read(&cluster, &dir, SHORT, SLOW).await;
    r.accepted(1).await;
    r.stop().await;
    assert_eq!((cluster.read(), count(&dir).await), (36, 36));
}

#[tokio::test]
async fn a_crash_loses_nothing() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(2), TempDir::new().unwrap());
    cluster.send_seconds(0..5).await;
    let r = read(&cluster, &dir, SHORT, SLOW).await;
    r.accepted(5).await;
    r.crash().await;
    // On a fast disk, the last commit can still get through. The rows aren't there twice then.
    assert_eq!(cluster.read(), 0);
    let r = read(&cluster, &dir, SHORT, SLOW).await;
    r.accepted(5).await;
    r.stop().await;
    assert_eq!((cluster.read(), count(&dir).await), (5, 5));
}

/// Of two values for one reading the one with the later offset counts, whenever and by whomever they are read, and
/// whatever the clocks of the senders say.
#[tokio::test]
async fn the_later_message_counts() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    let fields = &format!("{SHORT}, fields: {{key: device}}");
    let first = read(&cluster, &dir, fields, SLOW).await;
    cluster.send_value(1, 5_000).await;
    cluster.send_value(2, 3_000).await;
    first.accepted(2).await;
    first.stop().await;
    // The next one learns from the group how late the last message was.
    cluster.send_value(3, 1_000).await;
    let second = read(&cluster, &dir, fields, SLOW).await;
    second.accepted(1).await;
    second.stop().await;
    let stored = "SELECT CAST(value AS INT), CAST(_ingest_ts AS BIGINT) FROM iot.r";
    let is = async || pretty_format_batches(&query(&dir, stored).await).unwrap().to_string();
    let kept = is().await;
    assert!(kept.contains("| 3 ") && kept.contains(" 5000002 "), "{kept}");

    // Another group reads all of it again, and the first message replaces nothing.
    for messages in [1, 3] {
        let again = read(&cluster, &dir, &format!("{fields}, group: again{messages}"), SLOW).await;
        again.accepted(messages).await;
        again.pipeline.flush().await.unwrap();
        assert_eq!(is().await, kept);
        again.stop().await;
    }
}

/// What is known of a message can be columns.
#[tokio::test]
async fn records_have_what_is_known_of_their_message() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    cluster.send_value(1, 5_000).await;
    let fields =
        ", fields: {topic: device, offset: value, timestamp: time}, format: raw, decode: {unknown_fields: ignore}";
    let r = read(&cluster, &dir, fields, SLOW).await;
    r.accepted(1).await;
    r.stop().await;
    let rows = query(&dir, "SELECT device, CAST(value AS INT), CAST(time AS VARCHAR) FROM iot.r").await;
    let rows = pretty_format_batches(&rows).unwrap().to_string();
    assert!(rows.contains("| readings ") && rows.contains("| 0 ") && rows.contains("1970-01-01T00:00:05"), "{rows}");
}

/// A group that starts at the end leaves out what was there before, and one that acknowledges what
/// it received doesn't wait for a commit.
#[tokio::test]
async fn a_group_can_start_at_the_end_and_not_wait() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    cluster.send_seconds(0..5).await;
    let options = ", start: latest, ack: received, options: {auto.commit.interval.ms: 50}";
    let r = read(&cluster, &dir, options, SLOW).await;
    // The first message after the start may still be one that was there before.
    until(RARELY, async || {
        cluster.send_seconds(5..6).await;
        r.pipeline.stats().messages > 0
    })
    .await;
    until(RARELY, async || cluster.read() >= 6).await;
    assert_eq!(r.pipeline.stats().commits, 0);
    r.stop().await;
    assert_eq!(count(&dir).await, 1);
}

/// Each kind of message is settled, so that none holds up its partition.
#[tokio::test]
async fn every_message_is_settled() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    cluster.send(0, None).await;
    cluster.send(0, Some(b"")).await;
    cluster.send(0, Some(b"nonsense")).await;
    let large = format!("[{}1]", "1,".repeat(400_000));
    cluster.send(0, Some(large.as_bytes())).await;
    cluster.send_seconds(0..1).await;
    let limits = "buffer: {max_age: 1h, max_bytes: 512KiB}\nlimits: {max_held_bytes: 512KiB}";
    let r = read(&cluster, &dir, "", limits).await;
    r.accepted(3).await;
    r.stop().await;
    assert_eq!((cluster.read(), count(&dir).await), (5, 1));
    let sql = "SELECT source, length(payload) AS length, reason FROM iot.r_dead_letter ORDER BY source";
    let letters = pretty_format_batches(&query(&dir, sql).await).unwrap().to_string();
    let letters: Vec<_> = letters.lines().skip(3).take(2).collect();
    assert!(letters[0].contains("readings/0/2") && letters[0].contains("| 8 "), "{letters:?}");
    assert!(letters[1].contains("readings/0/3") && letters[1].contains("this is its start"), "{letters:?}");
}

/// A loss is a dead letter, and is counted. The group goes on after it, and it isn't reported again.
#[tokio::test]
async fn messages_that_the_cluster_has_deleted_are_reported() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    cluster.send_seconds(0..3).await;
    let r = read(&cluster, &dir, SHORT, SLOW).await;
    r.accepted(3).await;
    r.stop().await;
    // The mock cluster keeps 5 MiB of a partition: the last five of these.
    cluster.send_large(3..12, 900_000).await;

    let stops = read(&cluster, &dir, &format!("{SHORT}, on_gap: stop"), SLOW).await;
    let ended = tokio::time::timeout(LONG, stops.reader).await.expect("the reader goes on").unwrap();
    let why = ended.unwrap_err().to_string();
    let lost = "messages of readings/0 before they were read: what came after offset 2 and before 7 is lost";
    assert!(why.contains(lost) && why.contains("on_gap: continue"), "{why}");
    stops.pipeline.close(LONG).await.unwrap();
    assert_eq!((cluster.read(), count(&dir).await), (3, 3));

    for (messages, gaps) in [(6, 1), (0, 0)] {
        let r = read(&cluster, &dir, &format!("{SHORT}, start: latest"), SLOW).await;
        r.is_connected(true).await;
        r.accepted(messages).await;
        assert_eq!(r.pipeline.stats().gaps, [("sensors".into(), gaps)].into());
        r.stop().await;
        assert_eq!((cluster.read(), count(&dir).await), (12, 8));
    }
    let letters = format!("SELECT source FROM iot.r_dead_letter WHERE reason LIKE '%{lost}'");
    assert_eq!(query(&dir, &letters).await.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

/// A crash before that would leave it out for good: the group would be behind the gap already.
#[tokio::test]
async fn a_loss_is_stored_before_the_group_hears_of_it() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    let often = "auto.commit.interval.ms: 50, session.timeout.ms: 3000, heartbeat.interval.ms: 500";
    let options = &format!(", ack: received, options: {{{often}}}");
    cluster.send_seconds(0..3).await;
    let r = read(&cluster, &dir, options, SLOW).await;
    cluster.has_read(3).await;
    r.stop().await;
    // The mock cluster keeps 5 MiB of a partition.
    cluster.send_large(3..12, 900_000).await;

    let r = read(&cluster, &dir, options, SLOW).await;
    r.accepted(6).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((cluster.read(), r.pipeline.stats().commits), (3, 0));
    r.pipeline.flush().await.unwrap();
    cluster.has_read(12).await;
    assert_eq!(
        query(&dir, "SELECT source FROM iot.r_dead_letter").await.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1
    );
    r.stop().await;
    assert_eq!(count(&dir).await, 8);
}

/// Its messages would be left out up to the offset that the group had read of the topic before. A topic with the same
/// messages is the same one, as after a copy to another cluster.
#[tokio::test]
async fn a_topic_that_was_created_again_is_read_from_its_start() {
    let _limit = limit();
    // The values that the topic has afterwards, whose messages say that they were sent at the same times.
    for (values, is_other) in [(vec![7], true), (vec![1, 2, 7, 4], true), (vec![1, 2, 3, 4], false)] {
        let (before, after, dir) = (Cluster::start(1), Cluster::start(1), TempDir::new().unwrap());
        for value in 1..4 {
            before.send_value(value, i64::from(value)).await;
        }
        let r = read(&before, &dir, "", SLOW).await;
        r.accepted(3).await;
        r.stop().await;
        // As when an offset is stored just after the topic was deleted, which deletes those there are.
        for (value, sent_at) in values.iter().zip(1..) {
            after.send_value(*value, sent_at).await;
        }
        let member: BaseConsumer = Cluster::client(&after.mock).create().unwrap();
        member.commit(&before.group(), CommitMode::Sync).unwrap();
        assert_eq!(after.read(), 3);

        let r = read(&after, &dir, "", SLOW).await;
        // Of another topic all of them and the dead letter.
        let messages = i32::try_from(values.len()).unwrap();
        r.accepted(if is_other { 1 + u64::try_from(messages).unwrap() } else { 1 }).await;
        assert_eq!(r.pipeline.stats().gaps, [("sensors".into(), u64::from(is_other))].into(), "{values:?}");
        r.stop().await;
        assert_eq!(after.read(), i64::from(messages));
        let last = query(&dir, "SELECT CAST(value AS BIGINT) FROM iot.r").await;
        assert_eq!(last[0].column(0).as_primitive::<Int64Type>().value(0), i64::from(values[values.len() - 1]));
    }
}

/// The input asks the cluster again where it is, instead of going on somewhere else.
#[tokio::test]
async fn a_position_that_is_refused_is_looked_up_again() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    cluster.send_seconds(0..3).await;
    let r = read(&cluster, &dir, SHORT, "buffer: {max_age: 1s}").await;
    cluster.has_read(3).await;
    cluster.mock.request_errors(RDKafkaApiKey::Fetch, &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_OUT_OF_RANGE]);
    r.is_connected(false).await;
    cluster.send_seconds(3..5).await;
    cluster.has_read(5).await;
    let stats = r.pipeline.stats();
    assert_eq!((stats.messages, stats.gaps), (5, [("sensors".into(), 0)].into()));
    r.stop().await;
    assert_eq!(count(&dir).await, 5);
}

/// What comes after the first start is read, also if the input ended before it had a message.
#[tokio::test]
async fn the_end_is_where_the_first_start_was() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    cluster.send_seconds(0..3).await;
    let first = read(&cluster, &dir, &format!("{SHORT}, start: latest"), SLOW).await;
    cluster.has_read(3).await;
    first.reader.abort();
    first.pipeline.close(LONG).await.unwrap();
    cluster.send_seconds(3..5).await;
    let second = read(&cluster, &dir, &format!("{SHORT}, start: latest"), SLOW).await;
    second.accepted(2).await;
    second.stop().await;
    assert_eq!((cluster.read(), count(&dir).await), (5, 2));
}

/// Two pipelines with one group: each reads some partitions, and what is read twice while they change
/// hands is in the table once.
#[tokio::test]
async fn readers_of_a_group_share_the_partitions() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(4), TempDir::new().unwrap());
    let fast = "buffer: {max_age: 1s}";
    let first = read(&cluster, &dir, SHORT, fast).await;
    cluster.send_seconds(0..8).await;
    first.accepted(8).await;
    let second = read(&cluster, &dir, SHORT, fast).await;
    let mut sent = 8;
    while second.pipeline.stats().messages == 0 || first.pipeline.stats().messages < 12 {
        assert!(sent < 60, "{:?} {:?}", first.pipeline.stats(), second.pipeline.stats());
        cluster.send_seconds(sent..sent + 4).await;
        sent += 4;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // The first one leaves, and the second one has all partitions.
    first.stop().await;
    cluster.send_seconds(sent..sent + 4).await;
    cluster.has_read(i64::from(sent + 4)).await;
    second.stop().await;
    assert_eq!(count(&dir).await, i64::from(sent + 4));
}

/// While the pipeline is full, the input asks for no messages. After a while the group takes that for the end of this
/// reader, and gives its partitions away. Once there is room, the input is back in the group, and nothing is lost.
#[tokio::test]
async fn a_pipeline_that_is_full_for_too_long_loses_nothing() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(2), TempDir::new().unwrap());
    let options = ", options: {session.timeout.ms: 3000, max.poll.interval.ms: 3000, heartbeat.interval.ms: 500}";
    let small = "buffer: {max_age: 1s, max_rows: 1}\nlimits: {max_held_batches: 1}";
    let r = read(&cluster, &dir, options, small).await;
    cluster.send_seconds(0..2).await;
    cluster.has_read(2).await;
    let metadata = dir.path().join("iot/r/metadata");
    let writable = |mode| std::fs::set_permissions(&metadata, Permissions::from_mode(mode)).unwrap();
    // No commit works, so the pipeline keeps what it has.
    writable(0o555);
    for second in 2..8 {
        cluster.send_seconds(second..second + 1).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(r.pipeline.stats().failures > 0 && cluster.read() == 2, "{:?}", r.pipeline.stats());
    writable(0o755);
    cluster.send_seconds(8..10).await;
    cluster.has_read(10).await;
    r.is_connected(true).await;
    assert_eq!(r.pipeline.stats().gaps, [("sensors".into(), 0)].into());
    r.stop().await;
    assert_eq!((cluster.read(), count(&dir).await), (10, 10));
}

/// The client finds the brokers again by itself, and the metrics say when they are away.
#[tokio::test]
async fn a_cluster_that_is_away_is_waited_for() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    cluster.mock.broker_down(1).unwrap();
    let r = read(&cluster, &dir, "", SLOW).await;
    r.is_connected(false).await;
    cluster.mock.broker_up(1).unwrap();
    r.is_connected(true).await;
    cluster.send_seconds(0..1).await;
    r.accepted(1).await;
    cluster.mock.broker_down(1).unwrap();
    r.is_connected(false).await;
    cluster.mock.broker_up(1).unwrap();
    cluster.send_seconds(1..2).await;
    r.accepted(2).await;
    r.is_connected(true).await;
    r.stop().await;
    assert_eq!((cluster.read(), count(&dir).await), (2, 2));
}

/// The client checks its options before it reads, and what it says never has a value in it.
#[tokio::test]
async fn options_are_checked() {
    let _limit = limit();
    let (cluster, dir) = (Cluster::start(1), TempDir::new().unwrap());
    for (options, named) in [
        ("{no.such.option: s3cr3t}", "no.such.option"),
        ("{session.timeout.ms: s3cr3t}", "session.timeout.ms"),
        ("{session.timeout.ms: 60000, max.poll.interval.ms: 1000}", "max.poll.interval.ms"),
    ] {
        let config = config(&cluster, dir.path(), &format!(", options: {options}"), SLOW);
        let InputConfig::Kafka(kafka) = config.inputs[0].clone() else { panic!("not a Kafka input") };
        let pipeline = Pipeline::open(config).await.unwrap();
        let error = KafkaReader::new(&pipeline, kafka).unwrap_err().to_string();
        assert!(error.contains(named) && error.contains("sensors") && !error.contains("s3cr3t"), "{error}");
    }
}
