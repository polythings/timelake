//! Where reading goes on in a partition that the input gets. Only this decides it: the client never jumps by itself, so
//! what the cluster doesn't have any more is noticed and reported.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::time::{Duration, Instant};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer as _, ConsumerContext};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{BorrowedMessage, Message as _};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Offset, TopicPartitionList};
use uuid::Uuid;

use crate::config::Start;

/// How long the cluster may take for each answer.
const SOON: Duration = Duration::from_secs(10);

/// What the group keeps as text beside the offset of a partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Mark {
    /// The insertion time (µs) of the last message that was read.
    pub inserted: Option<i64>,
    pub last: Option<Last>,
}

/// What tells the last message that was read from another one at its offset. A topic has an id, too, which the
/// client doesn't say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Last {
    /// Its timestamp (ms).
    sent_at: Option<i64>,
    /// A hash of its key and its value.
    hash: Uuid,
}

impl Last {
    pub(super) fn of(message: &BorrowedMessage<'_>) -> Self {
        Self::new(message.timestamp().to_millis(), message.key(), message.payload())
    }

    fn new(sent_at: Option<i64>, key: Option<&[u8]>, value: Option<&[u8]>) -> Self {
        // Where the key ends counts, too, and whether there is one.
        let length = key.map_or(-1, |key| i64::try_from(key.len()).unwrap_or(i64::MAX));
        let all = [&length.to_be_bytes(), key.unwrap_or_default(), value.unwrap_or_default()].concat();
        Self { sent_at, hash: Uuid::new_v5(&Uuid::nil(), &all) }
    }
}

impl fmt::Display for Mark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let last = self.last.map(|last| last.hash.to_string());
        let sent_at = self.last.and_then(|last| last.sent_at);
        let known = [
            ("inserted", self.inserted.map(|n| n.to_string())),
            ("hash", last),
            ("sent", sent_at.map(|n| n.to_string())),
        ];
        let known = known.into_iter().filter_map(|(name, value)| Some(format!("{name}={}", value?)));
        f.write_str(&known.collect::<Vec<_>>().join(" "))
    }
}

impl From<&str> for Mark {
    /// Another program's text says nothing, if the group was one of its.
    fn from(text: &str) -> Self {
        let known: HashMap<_, _> = text.split(' ').filter_map(|part| part.split_once('=')).collect();
        let number = |name| known.get(name)?.parse::<i64>().ok();
        let hash = known.get("hash").and_then(|hash| hash.parse().ok());
        Self { inserted: number("inserted"), last: hash.map(|hash| Last { sent_at: number("sent"), hash }) }
    }
}

/// How far the group has read a partition.
#[derive(Clone, Copy, Debug)]
enum Group {
    /// Nobody has read it yet, or not for so long that the cluster has forgotten it.
    New,
    /// The cluster had an offset since this program began, and has none now.
    Forgotten,
    /// Up to this offset, which isn't part of it.
    At(i64, Mark),
}

/// Where reading goes on in a partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Place {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub mark: Mark,
    /// The group doesn't know yet that this is the place.
    pub is_new: bool,
    /// What was lost before it.
    pub gap: Option<String>,
}

impl Place {
    /// After what `group` has read. `log` is what the cluster has of the partition: the offsets of the first message
    /// and of the next one that comes. `there` is the message now at the offset that was read last, if that is known.
    fn new((topic, partition): (&str, i32), group: Group, log: (i64, i64), there: Option<Last>, start: Start) -> Self {
        let place = |offset, mark, is_new, gap| Self { topic: topic.into(), partition, offset, mark, is_new, gap };
        let (first, next) = log;
        let (offset, mark) = match group {
            Group::At(offset, mark) => (offset, mark),
            Group::Forgotten => {
                let gap = format!(
                    "the cluster has forgotten how far {topic}/{partition} was read, as it does when the topic is \
                     deleted. What nobody had read of it is lost. Reading begins at offset {first}"
                );
                return place(first, Mark::default(), true, Some(gap));
            }
            Group::New => {
                let offset = match start {
                    Start::Earliest => first,
                    Start::Latest => next,
                };
                return place(offset, Mark::default(), true, None);
            }
        };
        let is_other = offset > next || mark.last.zip(there).is_some_and(|(read, there)| read != there);
        let gap = if is_other {
            format!(
                "{topic}/{partition} isn't the partition that was read before: the topic was deleted and created \
                 again, or the cluster has lost the end of it. What nobody had read of it is lost. Reading begins at \
                 offset {first}"
            )
        } else if offset < first {
            format!(
                "the cluster has deleted messages of {topic}/{partition} before they were read: what came after offset \
                 {} and before {first} is lost",
                offset - 1
            )
        } else {
            return place(offset, mark, false, None);
        };
        // Later values still have to count more than those that are in the table.
        place(first, Mark { last: None, ..mark }, true, Some(gap))
    }
}

/// Where to go on in the partitions `assigned`. The cluster has had a place of the group for those that are `stored`.
/// Asks it several times, and waits for it.
pub(super) fn places<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    client: &ClientConfig,
    assigned: &TopicPartitionList,
    start: Start,
    stored: &HashSet<(String, i32)>,
) -> KafkaResult<Vec<Place>> {
    let mut known = vec![];
    let mut last_read = HashMap::<_, HashMap<_, _>>::new();
    for partition in consumer.committed_offsets(assigned.clone(), SOON)?.elements() {
        partition.error()?;
        let (topic, number) = (partition.topic().to_owned(), partition.partition());
        let group = match partition.offset() {
            Offset::Offset(offset) => Group::At(offset, Mark::from(partition.metadata())),
            _ if stored.contains(&(topic.clone(), number)) => Group::Forgotten,
            _ => Group::New,
        };
        let log = consumer.fetch_watermarks(&topic, number, SOON)?;
        if let Group::At(offset, Mark { last: Some(_), .. }) = group
            && (log.0 + 1..=log.1).contains(&offset)
        {
            last_read.entry(topic.clone()).or_default().insert(number, offset - 1);
        }
        known.push((topic, number, group, log));
    }
    let mut there = HashMap::new();
    for (topic, offsets) in last_read {
        let messages = messages(client, &topic, offsets)?;
        there.extend(messages.into_iter().map(|(partition, last)| ((topic.clone(), partition), last)));
    }
    let place = |(topic, number, group, log): (String, i32, _, _)| {
        let there = there.get(&(topic.clone(), number)).copied();
        Place::new((&topic, number), group, log, there, start)
    };
    Ok(known.into_iter().map(place).collect())
}

/// The messages at these offsets of a topic's partitions, as far as they are there.
fn messages(client: &ClientConfig, topic: &str, offsets: HashMap<i32, i64>) -> KafkaResult<HashMap<i32, Last>> {
    // It doesn't join the group, and stores nothing in it.
    let mut client = client.clone();
    for (option, value) in
        [("enable.auto.commit", "false"), ("enable.partition.eof", "true"), ("statistics.interval.ms", "0")]
    {
        client.set(option, value);
    }
    let reader: BaseConsumer = client.create()?;
    let mut list = TopicPartitionList::with_capacity(offsets.len());
    for (partition, offset) in &offsets {
        list.add_partition_offset(topic, *partition, Offset::Offset(*offset))?;
    }
    reader.assign(&list)?;
    let poll = || {
        let polled = reader.poll(Duration::from_millis(100))?;
        Some(polled.map(|message| (message.partition(), message.offset(), Last::of(&message))))
    };
    at(offsets, SOON, poll)
}

/// Of what `poll` has, the messages at these offsets of the partitions. A compacted topic can have lost one, since
/// there was a later message with its key. Then the next one comes, or the end, and nothing is known of it. An error if
/// neither comes `within` this time: that says nothing about the topic.
fn at(
    mut offsets: HashMap<i32, i64>,
    within: Duration,
    mut poll: impl FnMut() -> Option<KafkaResult<(i32, i64, Last)>>,
) -> KafkaResult<HashMap<i32, Last>> {
    let (mut found, end) = (HashMap::new(), Instant::now() + within);
    while !offsets.is_empty() {
        if Instant::now() >= end {
            return Err(KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut));
        }
        match poll() {
            Some(Ok((partition, offset, message))) => {
                if offsets.remove(&partition) == Some(offset) {
                    found.insert(partition, message);
                }
            }
            Some(Err(KafkaError::PartitionEOF(partition))) => drop(offsets.remove(&partition)),
            // The client tries the other brokers by itself.
            Some(Err(KafkaError::MessageConsumption(
                RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::OperationTimedOut,
            )))
            | None => {}
            Some(Err(e)) => return Err(e),
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    const READ: Last = Last { sent_at: Some(1_767_225_600_000), hash: Uuid::from_u128(57) };
    const MARK: Mark = Mark { inserted: Some(1_767_225_600_000_001), last: Some(READ) };

    fn place(group: Group, log: (i64, i64), there: Option<Last>, start: Start) -> Place {
        Place::new(("readings", 3), group, log, there, start)
    }

    #[test]
    fn a_mark_is_read_as_it_was_written() {
        let text = "inserted=1767225600000001 hash=00000000-0000-0000-0000-000000000039 sent=1767225600000";
        assert_eq!(MARK.to_string(), text);
        let without_time = Mark { inserted: Some(-1), last: Some(Last { sent_at: None, ..READ }) };
        for mark in [MARK, without_time, Mark { last: None, ..MARK }, Mark::default()] {
            assert_eq!(Mark::from(&*mark.to_string()), mark);
        }
        for other in ["", "checkpoint 7", "inserted= hash=x", "{\"a\": 1}"] {
            assert_eq!(Mark::from(other), Mark::default(), "{other}");
        }
    }

    /// Whatever is another message has another hash, also with the same bytes.
    #[test]
    fn a_message_is_known_by_its_time_and_what_it_holds() {
        let messages = [
            (Some(1), Some("a"), Some("bc")),
            (Some(1), Some("ab"), Some("c")),
            (Some(1), None, Some("abc")),
            (Some(1), Some(""), Some("abc")),
            (Some(2), Some("a"), Some("bc")),
            (None, Some("a"), Some("bc")),
            (Some(1), Some("a"), Some("bd")),
        ];
        let message = |(at, key, value): (_, Option<&str>, Option<&str>)| {
            Last::new(at, key.map(str::as_bytes), value.map(str::as_bytes))
        };
        for (n, one) in messages.into_iter().enumerate() {
            for (m, other) in messages.into_iter().enumerate() {
                assert_eq!(message(one) == message(other), n == m, "{one:?} {other:?}");
            }
        }
    }

    /// A compacted topic loses messages from between the others. It is the same topic without them, and nothing of it
    /// is read again.
    #[test]
    fn a_compacted_topic_can_have_lost_the_last_message() {
        let other = Last { hash: Uuid::nil(), ..READ };
        let eof = |partition| Some(Err(KafkaError::PartitionEOF(partition)));
        // In partition 0 it is there, in 1 a later one comes, and in 2 none does.
        let mut polled = [Some(Ok((1, 8, other))), None, eof(2), Some(Ok((0, 6, READ))), eof(0)].into_iter();
        let there = at([(0, 6), (1, 6), (2, 6)].into(), SOON, || polled.next().unwrap()).unwrap();
        assert_eq!(there, [(0, READ)].into());
        assert_eq!(polled.len(), 1);
        for partition in 0..3 {
            let place = place(Group::At(7, MARK), (2, 9), there.get(&partition).copied(), Start::Earliest);
            assert_eq!((place.offset, place.mark, place.is_new, place.gap), (7, MARK, false, None));
        }
    }

    /// Otherwise a topic that was created again would count as the same one.
    #[test]
    fn a_message_that_is_not_found_out_about_is_an_error() {
        let error = |code| Some(Err(KafkaError::MessageConsumption(code)));
        // One of several brokers is down.
        let mut polled = [error(RDKafkaErrorCode::BrokerTransportFailure), Some(Ok((0, 6, READ)))].into_iter();
        assert_eq!(at([(0, 6)].into(), SOON, || polled.next().unwrap()).unwrap(), [(0, READ)].into());

        let mut first = Some(Ok((0, 6, READ)));
        let why = at([(0, 6), (1, 6)].into(), Duration::from_millis(20), || first.take()).unwrap_err();
        assert_eq!(why.rdkafka_error_code(), Some(RDKafkaErrorCode::OperationTimedOut));
        let why = at([(0, 6)].into(), SOON, || error(RDKafkaErrorCode::TopicAuthorizationFailed)).unwrap_err();
        assert_eq!(why.rdkafka_error_code(), Some(RDKafkaErrorCode::TopicAuthorizationFailed));
    }

    #[test]
    fn a_group_goes_on_where_it_was() {
        // Also at the end, at the first message there is, and if nobody knows what was read last.
        for (offset, log, there) in
            [(7, (2, 9), Some(READ)), (9, (2, 9), Some(READ)), (2, (2, 9), None), (7, (2, 9), None)]
        {
            let place = place(Group::At(offset, MARK), log, there, Start::Latest);
            assert_eq!((place.offset, place.mark, place.is_new, place.gap), (offset, MARK, false, None));
        }
    }

    #[test]
    fn a_group_that_has_read_nothing_begins_at_the_start() {
        for (start, offset) in [(Start::Earliest, 2), (Start::Latest, 9)] {
            let place = place(Group::New, (2, 9), None, start);
            assert_eq!((place.offset, place.mark, place.is_new, place.gap), (offset, Mark::default(), true, None));
        }
    }

    /// The new topic's messages may not be left out, also if `start` is the end.
    #[test]
    fn a_group_that_the_cluster_has_forgotten_begins_at_the_first_message() {
        for start in [Start::Earliest, Start::Latest] {
            let place = place(Group::Forgotten, (2, 9), None, start);
            assert_eq!((place.offset, place.mark, place.is_new), (2, Mark::default(), true));
            assert!(place.gap.is_some_and(|gap| gap.contains("has forgotten how far readings/3 was read")));
        }
    }

    /// What `start` says has nothing to do with it.
    #[test]
    fn what_was_lost_is_reported() {
        let other = Last { hash: Uuid::nil(), ..READ };
        for (offset, log, there, why) in [
            (1, (2, 9), None, "after offset 0 and before 2 is lost"),
            (10, (2, 9), None, "isn't the partition that was read before"),
            (7, (2, 9), Some(other), "isn't the partition that was read before"),
            (7, (2, 9), Some(Last { sent_at: None, ..READ }), "isn't the partition that was read before"),
        ] {
            let place = place(Group::At(offset, MARK), log, there, Start::Latest);
            assert_eq!((place.offset, place.mark, place.is_new), (2, Mark { last: None, ..MARK }, true));
            assert!(place.gap.as_ref().is_some_and(|gap| gap.contains(why)), "{:?}", place.gap);
        }
    }
}
