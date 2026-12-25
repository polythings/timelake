//! Reading the shards of a stream, each in its order, as far ahead of the table as there is room.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use tokio::time::Instant;

use super::positions::{Clock, From, Pending, Position, Shards};
use super::stream::{Problem, Read, Record, Shard, Stream};
use crate::stats::Backoff;

/// The most that one answer can have.
const LARGEST_ANSWER: usize = 10 << 20;
/// How long to wait until a shard that was closed is looked for again among the parents of others.
const NO_CHILDREN: Duration = Duration::from_secs(10);
/// How soon a shard is asked again if the answer was empty although there is more: it can take many
/// calls to get over a time without records.
const EMPTY: Duration = Duration::from_millis(250);

/// A record, and the shard it is from.
#[derive(Clone, Debug)]
pub(super) struct Arrived {
    pub shard: Arc<Shard>,
    pub record: Record,
    /// Its insertion time (µs): when the stream got it, but later than the one before it in the shard.
    /// It is the same whoever reads the record, so a record that is stored again replaces nothing.
    pub inserted: i64,
}

/// Records that the stream had deleted before they were read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Gap {
    pub shard: String,
    /// Between these times (ms).
    pub times: (i64, i64),
}

/// What was read since somebody asked last.
#[derive(Debug, Default)]
pub(super) struct Taken {
    pub records: Vec<Arrived>,
    pub gaps: Vec<Gap>,
    /// Where the shards were left.
    pub shards: Shards,
}

/// Settings of the input that reading depends on.
#[derive(Clone, Copy, Debug)]
pub(super) struct Pace {
    /// The time between two calls for one shard.
    pub every: Duration,
    /// Bytes that may be read and not taken.
    pub ahead: usize,
}

enum Answer {
    Shards(Result<Vec<Shard>, Problem>),
    /// From a shard, with the pointer that was used.
    Records(String, Option<String>, Result<Read, Problem>),
}

/// A shard that is being read.
#[derive(Debug)]
struct Open {
    shard: Arc<Shard>,
    position: Position,
    /// Where to stop. `None` to go on for ever.
    last: Option<Position>,
    pointer: Option<String>,
    /// When it may be asked again.
    due: Instant,
    /// Whether a call is under way.
    asked: bool,
    backoff: Backoff,
}

impl Open {
    /// Whether there is nothing left to read.
    fn is_read(&self) -> bool {
        self.position.ended || self.last.as_ref().is_some_and(|last| self.position.from == last.from)
    }
}

/// All shards of a stream.
pub(super) struct Reading<S> {
    stream: Arc<S>,
    pace: Pace,
    clock: Clock,
    retention: Duration,
    shards: BTreeMap<String, Open>,
    calls: FuturesUnordered<BoxFuture<'static, Answer>>,
    /// Whether a call for the list of shards is under way.
    listing: bool,
    taken: Taken,
    bytes: usize,
    /// Why the last call had no answer, if that wasn't to be expected.
    pub problem: Option<Problem>,
}

/// Whether sequence number `a` is after `b`: both are whole numbers without leading zeros.
fn is_after(a: &str, b: &str) -> bool {
    (a.len(), a) > (b.len(), b)
}

/// The insertion time of `record` after one with `last`.
fn inserted(record: &Record, last: i64) -> i64 {
    record.arrived_at.saturating_mul(1_000).max(last.saturating_add(1))
}

impl<S: Stream> Reading<S> {
    /// Goes on from `positions`. If there are none, nobody has read the stream, and every shard begins
    /// at `start`.
    pub(super) async fn new(
        stream: Arc<S>,
        pace: Pace,
        clock: Clock,
        positions: &Shards,
        start: &From,
    ) -> Result<Self, Problem> {
        let (listed, retention) = futures::try_join!(stream.shards(), stream.retention())?;
        let mut reading = Self {
            stream,
            pace,
            clock,
            retention,
            shards: BTreeMap::new(),
            calls: FuturesUnordered::new(),
            listing: false,
            taken: Taken::default(),
            bytes: 0,
            problem: None,
        };
        for (id, position) in positions.iter().filter(|(_, position)| !position.ended) {
            if listed.iter().all(|shard| shard.id != *id) {
                reading.is_gone(id, position.clone());
            }
        }
        let start = if positions.is_empty() { start } else { &From::Oldest };
        for shard in listed {
            let position = positions.get(&shard.id).cloned().unwrap_or_else(|| Position::new(start.clone()));
            reading.open(shard, position);
        }
        Ok(reading)
    }

    /// The records of `batch` once more, which begins at `positions`.
    pub(super) async fn again(mut self, batch: &Pending) -> Taken {
        let (shards, gone): (Shards, Shards) =
            batch.shards.clone().into_iter().partition(|(id, _)| self.shards.contains_key(id));
        self.shards.retain(|id, _| shards.contains_key(id));
        for (id, last) in &shards {
            self.shards.entry(id.clone()).and_modify(|open| open.last = Some(last.clone()));
        }
        self.listing = true;
        self.pace.ahead = usize::MAX;
        while self.shards.values().any(|open| !open.is_read()) {
            self.read().await;
        }
        Taken { shards: shards.into_iter().chain(gone).collect(), ..self.taken }
    }

    fn open(&mut self, shard: Shard, position: Position) {
        let (due, backoff) = (Instant::now(), Backoff::default());
        let open = Open { shard: Arc::new(shard), position, last: None, pointer: None, due, asked: false, backoff };
        self.shards.insert(open.shard.id.clone(), open);
    }

    /// The stream has deleted a shard that wasn't read to its end.
    fn is_gone(&mut self, id: &str, position: Position) {
        if let Some(until) = position.complete_until {
            self.taken.gaps.push(Gap { shard: id.into(), times: (until, self.kept_since().max(until)) });
        }
        self.taken.shards.insert(id.into(), Position { ended: true, ..position });
    }

    /// The time (ms) from which on the stream has its records.
    fn kept_since(&self) -> i64 {
        self.clock.now().saturating_sub(millis(self.retention))
    }

    /// How far each shard was read.
    pub(super) fn positions(&self) -> Shards {
        self.shards.iter().map(|(id, open)| (id.clone(), open.position.clone())).collect()
    }

    /// Whether the stream still has the shard.
    pub(super) fn knows(&self, shard: &str) -> bool {
        self.shards.contains_key(shard)
    }

    /// Bytes that were read and not taken.
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether there is something for the table.
    pub(super) fn has_records(&self) -> bool {
        !self.taken.records.is_empty() || !self.taken.gaps.is_empty()
    }

    /// Everything that was read since the last time.
    pub(super) fn take(&mut self) -> Taken {
        self.bytes = 0;
        std::mem::take(&mut self.taken)
    }

    /// Asks for more, as far as there is room, and takes in the next answer. Doesn't end while there is
    /// nothing to ask for. Can be dropped at any time.
    pub(super) async fn read(&mut self) {
        self.ask();
        let Some(answer) = self.calls.next().await else { return std::future::pending().await };
        let (id, pointer, answer) = match answer {
            Answer::Records(id, pointer, answer) => (id, pointer, answer),
            Answer::Shards(listed) => {
                self.listing = false;
                return match listed {
                    Ok(listed) => self.compare(listed),
                    Err(problem) => self.problem = Some(problem),
                };
            }
        };
        let Some(open) = self.shards.get_mut(&id) else { return };
        open.asked = false;
        let now = Instant::now();
        match answer {
            Ok(read) => {
                let none = read.records.is_empty() && !read.behind.is_zero();
                open.due = now + if none { EMPTY.min(self.pace.every) } else { self.pace.every };
                open.backoff = Backoff::default();
                self.problem = None;
                self.take_in(&id, read);
            }
            // Others read the shard too, or the last answer was the most that it gives in some seconds.
            Err(Problem::Busy) => {
                open.pointer = pointer;
                open.due = now + self.pace.every.max(open.backoff.next());
            }
            Err(Problem::PointerExpired) => {}
            Err(problem) => {
                open.due = now + open.backoff.next();
                if problem == Problem::NoShard {
                    self.list(Duration::ZERO);
                } else {
                    self.problem = Some(problem);
                }
            }
        }
    }

    /// Starts the calls that are due, or will be. A shard is read once those that it came from are at
    /// their end, so that the records of a key stay in their order.
    fn ask(&mut self) {
        let mut ready = vec![];
        for (id, open) in self.shards.iter().filter(|(_, open)| !open.asked && !open.is_read()) {
            let parents: Vec<_> = open.shard.parents.iter().filter_map(|parent| self.shards.get(parent)).collect();
            if parents.iter().all(|parent| parent.is_read()) {
                let last = parents.iter().map(|parent| parent.position.inserted).max();
                ready.push((open.due, id.clone(), last.unwrap_or(0)));
            }
        }
        ready.sort_unstable();
        for (due, id, last) in ready {
            // How large an answer is shows only when it is there. One call is always possible.
            let expected = self.calls.len().saturating_add(1).saturating_mul(LARGEST_ANSWER);
            if self.bytes.saturating_add(expected) > self.pace.ahead && !(self.bytes == 0 && self.calls.is_empty()) {
                return;
            }
            let Some(open) = self.shards.get_mut(&id) else { continue };
            open.asked = true;
            // What comes of a shard has insertion times after all of its own.
            open.position.inserted = open.position.inserted.max(last);
            let (stream, pointer, from) = (self.stream.clone(), open.pointer.take(), open.position.from.clone());
            let call = async move {
                tokio::time::sleep_until(due).await;
                let pointer = match pointer {
                    Some(pointer) => pointer,
                    None => match stream.pointer(&id, &from).await {
                        Ok(pointer) => pointer,
                        Err(problem) => return Answer::Records(id, None, Err(problem)),
                    },
                };
                let read = stream.read(&pointer).await;
                Answer::Records(id, Some(pointer), read)
            };
            self.calls.push(call.boxed());
        }
    }

    /// Asks for the list of shards.
    fn list(&mut self, wait: Duration) {
        if !std::mem::replace(&mut self.listing, true) {
            let stream = self.stream.clone();
            let call = async move {
                tokio::time::sleep(wait).await;
                Answer::Shards(stream.shards().await)
            };
            self.calls.push(call.boxed());
        }
    }

    /// Adds the shards that aren't known yet, and forgets those that the stream has forgotten.
    fn compare(&mut self, listed: Vec<Shard>) {
        let ids: BTreeSet<_> = listed.iter().map(|shard| shard.id.clone()).collect();
        for shard in listed {
            if !self.shards.contains_key(&shard.id) {
                self.open(shard, Position::new(From::Oldest));
            }
        }
        let gone: Vec<_> = self.shards.keys().filter(|id| !ids.contains(*id)).cloned().collect();
        for id in gone {
            if let Some(open) = self.shards.remove(&id).filter(|open| !open.position.ended) {
                self.is_gone(&id, open.position);
            }
        }
        self.look_for_children();
    }

    /// A closed shard has others that go on with its keys. The list may not have them at once.
    fn look_for_children(&mut self) {
        let parents: BTreeSet<_> = self.shards.values().flat_map(|open| &open.shard.parents).collect();
        if self.shards.iter().any(|(id, open)| open.position.ended && !parents.contains(id)) {
            self.list(NO_CHILDREN);
        }
    }

    fn take_in(&mut self, id: &str, read: Read) {
        let (now, kept_since) = (self.clock.now(), self.kept_since());
        let Some(open) = self.shards.get_mut(id) else { return };
        let position = &mut open.position;
        // What arrived after this shard was read last, and is deleted by now, nobody has seen.
        if let Some(until) = position.complete_until.filter(|until| *until < kept_since) {
            let next = read.records.first().map_or(kept_since, |first| first.arrived_at);
            self.taken.gaps.push(Gap { shard: id.into(), times: (until, next.max(until)) });
        }
        let none = read.records.is_empty() && read.behind.is_zero();
        let mut beyond = false;
        for record in read.records {
            if let Some(Position { from: From::After(last), .. }) = &open.last
                && is_after(&record.sequence_number, last)
            {
                beyond = true;
                break;
            }
            position.inserted = inserted(&record, position.inserted);
            position.from = From::After(record.sequence_number.clone());
            self.bytes += record.data.len() + record.partition_key.len() + size_of::<Arrived>();
            let inserted = position.inserted;
            self.taken.records.push(Arrived { shard: open.shard.clone(), record, inserted });
        }
        position.complete_until = Some(now.saturating_sub(millis(read.behind)));
        position.ended = read.next.is_none();
        open.pointer = read.next;
        // Of a batch that is read again, some records can be deleted by now. Then its end never comes.
        if let Some(last) = open.last.as_ref().filter(|_| beyond || none || position.ended) {
            *position = last.clone();
        }
        self.taken.shards.insert(id.into(), position.clone());
        if open.position.ended {
            self.list(Duration::ZERO);
        }
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
