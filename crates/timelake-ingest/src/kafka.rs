//! The Kafka input: a message counts as read by the consumer group once its rows are committed.
//!
//! The cluster keeps, for each partition, up to which offset the group has read. That is written
//! after the commit to the table, so a crash loses nothing, and what was committed just before it is
//! read twice. The same goes for a partition that another member of the group takes over.
//!
//! A message has the same insertion time whenever it is read: its timestamp, but later than that of the
//! one before it in the partition. So one that is read again can't replace a correction that came after
//! it. The last insertion time is kept beside the offset, where the group has a place for a text.
//!
//! Where reading goes on in a partition is looked up when the input gets it (`place.rs`).

mod place;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use rdkafka::client::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer as _, ConsumerContext, RebalanceProtocol, StreamConsumer};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Message as _};
use rdkafka::types::RDKafkaRespErr;
use rdkafka::{Offset, Statistics, TopicPartitionList};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::mpsc;
use tokio::task::{block_in_place, spawn_blocking};
use tokio::time::Instant;

use self::place::{Last, Mark, Place, places};
use crate::config::{Ack, KafkaConfig, KafkaFields, OnGap, Start};
use crate::error::{Error, Result, WaitError};
use crate::payload::Message;
use crate::pipeline::{Input, Pipeline};
use crate::relay::Relay;
use crate::stats::{Backoff, LONGEST_RETRY};

/// What the client gets unless `options` say otherwise: a rebalance that leaves the partitions that
/// stay with their reader alone, and less read ahead than the 64 MiB of librdkafka, since
/// `limits.max_held_bytes` doesn't count it.
const DEFAULTS: [(&str, &str); 2] =
    [("partition.assignment.strategy", "cooperative-sticky"), ("queued.max.messages.kbytes", "16384")];

type Consumer = StreamConsumer<Events>;

/// Partitions that the group has given to the input, or why nobody knows where reading goes on in them.
type Assigned = Result<Vec<Place>, String>;

/// The partitions, by their topics and numbers, for which the cluster has kept a place of the group since the input
/// began.
type Stored = Arc<Mutex<HashSet<(String, i32)>>>;

/// A member of the group.
struct Member {
    consumer: Consumer,
    assigned: mpsc::UnboundedReceiver<Assigned>,
}

/// Reads the topics of one Kafka input, once [`KafkaReader::run`] runs.
pub struct KafkaReader {
    input: Input,
    config: KafkaConfig,
    client: ClientConfig,
    member: Member,
    stored: Stored,
}

impl fmt::Debug for KafkaReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaReader").field("config", &self.config).finish_non_exhaustive()
    }
}

impl KafkaReader {
    /// A reader for the pipeline's input of that name. Brokers that are down are no error here; an
    /// option that the client doesn't have is. Panics outside a Tokio runtime.
    pub fn new(pipeline: &Pipeline, config: KafkaConfig) -> Result<Self> {
        let invalid = |why: String| Error::Config(format!("input {:?}: {why}", config.name));
        let input = pipeline.input(&config.name).ok_or_else(|| invalid("the pipeline has none of that name".into()))?;
        let client = client(&config, input.pipeline_name());
        let stored = Stored::default();
        let member = join(&client, &input, &config, &stored).map_err(|e| invalid(told(&e)))?;
        input.connection(false);
        Ok(Self { input, config, client, member, stored })
    }

    /// The input's name.
    pub fn name(&self) -> &str {
        &self.config.name
    }

    /// Reads messages until `stop` resolves, or the pipeline ends. Then it takes no more, waits until
    /// those it has are settled, stores how far it read, and leaves the group. The client looks for
    /// lost brokers itself for as long as this runs. Errs if the cluster has lost messages and `on_gap`
    /// says to stop then.
    pub async fn run(self, stop: impl Future<Output = ()>) -> Result<()> {
        let Self { input, config, client, mut member, stored } = self;
        let mut stop = pin!(stop);
        let (mut backoff, mut began) = (Backoff::default(), Instant::now());
        let mut session = Session::new(input, config);
        while let Some(why) = session.read(&mut member, stop.as_mut()).await {
            // Whatever isn't stored is read again, from where the group is.
            session.relay.forget();
            session.relay.input.connection(false);
            if began.elapsed() > LONGEST_RETRY {
                backoff = Backoff::default();
            }
            let wait = backoff.next();
            tracing::error!(input = %session.config.name, "{why}; joining the group again in {wait:?}");
            tokio::select! {
                () = stop.as_mut() => break,
                () = tokio::time::sleep(wait) => {}
            }
            began = Instant::now();
            match join(&client, &session.relay.input, &session.config, &stored) {
                Ok(new) => leave(std::mem::replace(&mut member, new)).await,
                Err(e) => tracing::error!(input = %session.config.name, "{}", told(&e)),
            }
        }
        leave(member).await;
        session.relay.input.connection(false);
        session.gap.map_or(Ok(()), |gap| Err(Error::Stopped(gap)))
    }
}

fn client(config: &KafkaConfig, pipeline: &str) -> ClientConfig {
    let mut client = ClientConfig::new();
    let group = config.group.clone().unwrap_or_else(|| format!("{pipeline}-{}", config.name));
    client.set("client.id", format!("{pipeline}-{}", config.name));
    for (option, value) in DEFAULTS {
        client.set(option, value);
    }
    for (option, value) in &config.options {
        client.set(option, value.expose());
    }
    for (option, value) in [
        ("bootstrap.servers", config.brokers.join(",").as_str()),
        ("group.id", &group),
        // The client would go on somewhere else without a word when the cluster doesn't have an offset.
        ("auto.offset.reset", "error"),
        // The client writes offsets to the cluster, at the latest when it leaves the group. Which
        // ones is said here, after the commit, and not by the client when it hands a message over.
        ("enable.auto.commit", "true"),
        ("enable.auto.offset.store", "false"),
        // How it is known whether the group's broker can be reached.
        ("statistics.interval.ms", "5000"),
    ] {
        client.set(option, value);
    }
    client.set_log_level(RDKafkaLogLevel::Info);
    client
}

/// A client that joins the group as soon as it is asked for messages.
fn join(client: &ClientConfig, input: &Input, config: &KafkaConfig, stored: &Stored) -> KafkaResult<Member> {
    let (sender, assigned) = mpsc::unbounded_channel();
    let (input, name, stored) = (input.clone(), config.name.clone(), stored.clone());
    let events = Events { input, name, client: client.clone(), start: config.start, assigned: sender, stored };
    let consumer: Consumer = client.create_with_context(events)?;
    consumer.subscribe(&config.topics.iter().map(String::as_str).collect::<Vec<_>>())?;
    Ok(Member { consumer, assigned })
}

/// Leaves the group, which stores the last offsets and can take a moment.
async fn leave(member: Member) {
    // An error would be a panic in the client.
    let _ = spawn_blocking(move || drop(member)).await;
}

/// `error` without the value of an option, which can be a password.
fn told(error: &KafkaError) -> String {
    match error {
        KafkaError::ClientConfig(_, why, option, value) => {
            format!("options: {option}: {}", why.replace(value.as_str(), "…"))
        }
        error => error.to_string(),
    }
}

/// What the client reports from inside.
struct Events {
    input: Input,
    name: String,
    client: ClientConfig,
    start: Start,
    assigned: mpsc::UnboundedSender<Assigned>,
    stored: Stored,
}

impl Events {
    /// Looks up where reading goes on in the partitions that the input gets now, and tells the client.
    fn assign(&self, consumer: &BaseConsumer<Self>, partitions: &mut TopicPartitionList) {
        let stored = self.stored.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let look = || places(consumer, &self.client, partitions, self.start, &stored);
        // The cluster has to answer first, and other tasks of this thread shouldn't wait for that.
        let is_shared = Handle::try_current().is_ok_and(|here| here.runtime_flavor() == RuntimeFlavor::MultiThread);
        let found = if is_shared { block_in_place(look) } else { look() };
        let found = found.and_then(|places| {
            for Place { topic, partition, offset, .. } in &places {
                partitions.set_partition_offset(topic, *partition, Offset::Offset(*offset))?;
            }
            Ok(places)
        });
        if let Ok(places) = &found {
            let known = places.iter().filter(|place| !place.is_new || place.gap.is_some());
            let known = known.map(|place| (place.topic.clone(), place.partition));
            self.stored.lock().unwrap_or_else(PoisonError::into_inner).extend(known);
            self.input.connection(true);
            tracing::info!(input = %self.name, "reads {} more partitions", partitions.count());
        }
        let why = |e| format!("how far {} partitions were read isn't known: {e}", partitions.count());
        // Without a receiver the session is over.
        let _ = self.assigned.send(found.map_err(why));
    }
}

impl ClientContext for Events {
    fn log(&self, level: RDKafkaLogLevel, _: &str, message: &str) {
        match level {
            RDKafkaLogLevel::Emerg | RDKafkaLogLevel::Alert | RDKafkaLogLevel::Critical | RDKafkaLogLevel::Error => {
                tracing::error!(input = %self.name, "Kafka client: {message}");
            }
            RDKafkaLogLevel::Warning => tracing::warn!(input = %self.name, "Kafka client: {message}"),
            RDKafkaLogLevel::Notice | RDKafkaLogLevel::Info => {
                tracing::info!(input = %self.name, "Kafka client: {message}");
            }
            RDKafkaLogLevel::Debug => tracing::debug!(input = %self.name, "Kafka client: {message}"),
        }
    }

    fn stats(&self, statistics: Statistics) {
        let in_group = statistics.cgrp.is_some_and(|group| group.state == "up");
        self.input.connection(in_group && statistics.brokers.values().any(|broker| broker.state == "UP"));
    }
}

impl ConsumerContext for Events {
    fn rebalance(&self, consumer: &BaseConsumer<Self>, what: RDKafkaRespErr, partitions: &mut TopicPartitionList) {
        let only_these = matches!(consumer.rebalance_protocol(), RebalanceProtocol::Cooperative);
        let done = if RDKafkaErrorCode::from(what) == RDKafkaErrorCode::AssignPartitions {
            self.assign(consumer, partitions);
            if only_these { consumer.incremental_assign(partitions) } else { consumer.assign(partitions) }
        } else {
            tracing::info!(input = %self.name, "no longer reads {} partitions", partitions.count());
            if only_these { consumer.incremental_unassign(partitions) } else { consumer.unassign() }
        };
        if let Err(e) = done {
            let _ = self.assigned.send(Err(format!("the group's partitions: {e}")));
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, places: &TopicPartitionList) {
        match result {
            Ok(()) => {
                let places = places.elements();
                let places = places.iter().filter(|place| place.error().is_ok());
                let places = places.map(|place| (place.topic().to_owned(), place.partition()));
                self.stored.lock().unwrap_or_else(PoisonError::into_inner).extend(places);
            }
            // Nothing was read since the last time.
            Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset)) => {}
            // The messages are in the table. They are read again if this was the last try.
            Err(e) => tracing::warn!(input = %self.name, "can't store how far the topics were read: {e}"),
        }
    }
}

/// How far a partition is read with a message.
#[derive(Debug)]
struct Position {
    topic: Arc<str>,
    partition: i32,
    /// The offset after it.
    next: i64,
    mark: Mark,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Reading,
    /// Takes no more messages, and waits for those it took.
    Stopping,
    Ended,
}

struct Session {
    relay: Relay<Position>,
    config: KafkaConfig,
    stage: Stage,
    /// Offsets were given to the client that the cluster doesn't have yet.
    stored: bool,
    /// The names of the topics.
    topics: HashSet<Arc<str>>,
    /// For each partition, the insertion time (µs) of the last message.
    inserted: HashMap<(Arc<str>, i32), i64>,
    /// What was lost, if the input ends for that.
    gap: Option<String>,
}

impl Session {
    fn new(input: Input, config: KafkaConfig) -> Self {
        let relay = Relay::new(input, config.ack);
        let (topics, inserted) = (HashSet::new(), HashMap::new());
        Self { relay, config, stage: Stage::Reading, stored: false, topics, inserted, gap: None }
    }

    /// Reads until the end, or until the client can't go on, and then says why.
    async fn read(&mut self, member: &mut Member, mut stop: Pin<&mut impl Future<Output = ()>>) -> Option<String> {
        let Member { consumer, assigned } = member;
        while self.stage != Stage::Ended {
            tokio::select! {
                biased;
                () = stop.as_mut(), if self.stage == Stage::Reading => self.stop().await,
                Some(settled) = self.relay.settled() => self.settled(consumer, settled),
                // Once for all batches of a commit to the table.
                () = future::ready(()), if self.stored => self.commit(consumer),
                Some(places) = assigned.recv(), if self.stage == Stage::Reading => match places {
                    Ok(places) => self.assigned(places).await,
                    Err(why) => return Some(why),
                },
                message = consumer.recv(), if self.stage == Stage::Reading => match message {
                    Ok(message) => {
                        // The partition of the message may be among these.
                        while let Ok(places) = assigned.try_recv() {
                            match places {
                                Ok(places) => self.assigned(places).await,
                                Err(why) => return Some(why),
                            }
                        }
                        self.received(&message).await;
                    }
                    // Another client signed in under the same `group.instance.id`, for example.
                    Err(KafkaError::MessageConsumptionFatal(why)) => return Some(format!("the client stopped: {why}")),
                    Err(KafkaError::MessageConsumption(RDKafkaErrorCode::AutoOffsetReset)) => {
                        return Some("the cluster doesn't have the messages any more that come next".into());
                    }
                    // Brokers that can't be reached, or a topic that isn't there. The client goes on.
                    Err(e) => tracing::error!(input = %self.config.name, "{e}"),
                },
                // No more messages are there right now.
                () = future::ready(()), if self.relay.has_more() => self.push().await,
            }
        }
        None
    }

    /// The group has given partitions to the input.
    async fn assigned(&mut self, places: Vec<Place>) {
        for Place { topic, partition, offset, mark, is_new, gap } in places {
            let topic = self.topic(&topic);
            let key = (Arc::clone(&topic), partition);
            // Another member of the group may have read more. After a loss, later values still have to count more than
            // those that are in the table.
            match mark.inserted {
                Some(inserted) => drop(self.inserted.insert(key, inserted)),
                None if gap.is_none() => drop(self.inserted.remove(&key)),
                None => {}
            }
            if let Some(gap) = gap.as_ref().filter(|_| self.config.on_gap == OnGap::Stop) {
                self.gap = Some(format!("{gap}; `on_gap: continue` goes on after it"));
                return self.stop().await;
            }
            // The group hears of the place once the loss is in the table, or it would be forgotten after a crash.
            // Without a loss it hears of it, too: `latest` would be somewhere else the next time.
            if is_new {
                let source = format!("{topic}/{partition}");
                let place = Position { topic, partition, next: offset, mark };
                let taken = match gap {
                    Some(gap) => {
                        let gap = self.relay.input.gap(gap).with_source(source);
                        self.relay.take_until_stored(gap, place).await
                    }
                    None => self.relay.take(None, place).await,
                };
                if taken.is_err() {
                    return self.pipeline_ended();
                }
            }
        }
    }

    async fn received(&mut self, message: &BorrowedMessage<'_>) {
        if self.stage != Stage::Reading {
            return;
        }
        let (topic, partition) = (self.topic(message.topic()), message.partition());
        let inserted = self.inserted(&topic, partition, message.timestamp().to_millis());
        // A message without a value deletes its key in a compacted topic.
        let read = message.payload().filter(|payload| !payload.is_empty()).map(|payload| {
            let payload = self.config.format.payload(Bytes::copy_from_slice(payload), &self.config.decode);
            let read = with_fields(Message::new(payload), &self.config.fields, message);
            let source = format!("{topic}/{partition}/{}", message.offset());
            Message { inserted: Some(inserted), ..read }.with_source(source)
        });
        let mark = Mark { inserted: Some(inserted), last: Some(Last::of(message)) };
        if self.relay.take(read, Position { topic, partition, next: message.offset() + 1, mark }).await.is_err() {
            self.pipeline_ended();
        }
    }

    /// The insertion time (µs) of the next message of a partition, which has the timestamp `sent_at` (ms).
    fn inserted(&mut self, topic: &Arc<str>, partition: i32, sent_at: Option<i64>) -> i64 {
        let sent_at = sent_at.unwrap_or(0).saturating_mul(1_000);
        let key = (Arc::clone(topic), partition);
        let inserted = self.inserted.get(&key).map_or(sent_at, |before| sent_at.max(before.saturating_add(1)));
        self.inserted.insert(key, inserted);
        inserted
    }

    fn topic(&mut self, name: &str) -> Arc<str> {
        if let Some(known) = self.topics.get(name) {
            return Arc::clone(known);
        }
        let name: Arc<str> = name.into();
        self.topics.insert(Arc::clone(&name));
        name
    }

    async fn push(&mut self) {
        if self.relay.push().await.is_err() {
            self.pipeline_ended();
        }
    }

    fn settled(&mut self, consumer: &Consumer, settled: Result<Vec<Position>, WaitError>) {
        match settled {
            Ok(positions) => {
                self.store(consumer, positions);
                // When messages count as read at once, the client writes the offsets from time to time.
                self.stored = self.config.ack == Ack::Committed;
            }
            Err(_) => self.pipeline_ended(),
        }
        self.end_if_done();
    }

    /// Tells the client where to go on after these messages.
    fn store(&self, consumer: &Consumer, positions: Vec<Position>) {
        // They are in the order they came, so the last one of a partition counts.
        let last: HashMap<_, _> = positions.into_iter().map(|p| ((p.topic, p.partition), (p.next, p.mark))).collect();
        let mut offsets = TopicPartitionList::with_capacity(last.len());
        let added = last.into_iter().try_for_each(|((topic, partition), (next, mark))| {
            let mut place = offsets.add_partition(&topic, partition);
            place.set_metadata(mark.to_string());
            place.set_offset(Offset::Offset(next))
        });
        if let Err(e) = added.and_then(|()| consumer.store_offsets(&offsets)) {
            // The partitions went to another member of the group, which reads the messages again.
            tracing::debug!(input = %self.config.name, "offsets that aren't stored: {e}");
        }
    }

    fn commit(&mut self, consumer: &Consumer) {
        self.stored = false;
        match consumer.commit_consumer_state(CommitMode::Async) {
            Ok(()) | Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset)) => {}
            Err(e) => tracing::warn!(input = %self.config.name, "can't store how far the topics were read: {e}"),
        }
    }

    /// Another reader of the group goes on after the last commit.
    fn pipeline_ended(&mut self) {
        self.relay.forget();
        self.stage = Stage::Ended;
    }

    async fn stop(&mut self) {
        self.stage = Stage::Stopping;
        if self.relay.has_more() {
            self.push().await;
        }
        self.relay.input.commit_soon();
        self.end_if_done();
    }

    fn end_if_done(&mut self) {
        if self.stage == Stage::Stopping && self.relay.waiting() == 0 {
            self.stage = Stage::Ended;
        }
    }
}

/// Gives the records of `read` the fields that they are to have.
fn with_fields(mut read: Message, fields: &KafkaFields, message: &BorrowedMessage<'_>) -> Message {
    let time = || message.timestamp().to_millis().and_then(chrono::DateTime::from_timestamp_millis);
    for (field, value) in [
        (&fields.topic, Some(message.topic().to_owned())),
        (&fields.partition, Some(message.partition().to_string())),
        (&fields.offset, Some(message.offset().to_string())),
        (&fields.key, message.key().map(|key| String::from_utf8_lossy(key).into_owned())),
        (&fields.timestamp, time().map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))),
    ] {
        if let (Some(field), Some(value)) = (field, value) {
            read = read.with_field(field.as_str(), value);
        }
    }
    read
}
