//! Reading the shards of a stream, each in its order, as far ahead of the table as there is room.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use tokio::time::Instant;

use super::positions::{Clock, From, Pending, Position, Shards};
use super::stream::{Description, Problem, Read, Record, Shard, Stream, millis};
use crate::stats::Backoff;

/// The most that one answer can have.
const LARGEST_ANSWER: usize = 10 << 20;
/// The most that a shard takes in a second.
const SHARD_PER_SECOND: usize = 1 << 20;
/// The most that a shard gives in a second, to all who read it.
const READ_PER_SECOND: usize = 2 << 20;
/// How long to wait before the shards that go on with the keys of a closed one are looked for again.
const NO_CHILDREN: Duration = Duration::from_secs(10);
/// How often the list of shards is read if nothing else asks for it.
const LIST_AGAIN: Duration = Duration::from_secs(3600);
/// How soon a shard is asked again if the answer was empty although there is more: it can take many
/// calls to get over a time without records.
const EMPTY: Duration = Duration::from_millis(250);
/// How far this machine's clock can be behind the stream's. Records that the stream deletes this soon
/// count as deleted.
const CLOCKS_DIFFER: Duration = Duration::from_secs(10);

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
    /// They arrived between these times (ms), if there were any.
    pub times: (i64, i64),
}

impl fmt::Display for Gap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (from, to) = (time(self.times.0), time(self.times.1));
        write!(
            f,
            "the stream had deleted records of {} before they were read: any that arrived between {from} and {to} are \
             lost",
            self.shard
        )
    }
}

/// `ms` as people write it.
pub(super) fn time(ms: i64) -> String {
    let time = chrono::DateTime::from_timestamp_millis(ms);
    time.map_or_else(|| format!("{ms} ms"), |time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

/// What was read since somebody asked last.
#[derive(Debug, Default)]
pub(super) struct Taken {
    pub records: Vec<Arrived>,
    pub gaps: Vec<Gap>,
    /// Where the shards were left that were asked.
    pub shards: Shards,
}

/// How fast to read.
#[derive(Clone, Copy, Debug)]
pub(super) struct Pace {
    /// The time between two calls for one shard.
    pub every: Duration,
    /// Bytes that may be read and not taken.
    pub ahead: usize,
}

enum Answer {
    Shards(Result<(Description, Vec<Shard>), Problem>),
    /// From a shard, with the pointer that was used.
    Records(String, Option<String>, Result<Read, Problem>),
}

/// A shard that is being read, or was.
#[derive(Debug)]
struct Open {
    shard: Arc<Shard>,
    /// Whether the stream still has it.
    listed: bool,
    position: Position,
    /// Where to stop. `None` to go on for ever.
    last: Option<Position>,
    pointer: Option<String>,
    /// When it may be asked again.
    due: Instant,
    /// While a call is under way: about how much it can bring.
    asked: Option<usize>,
    /// When there was nothing more in it.
    empty_at: Option<Instant>,
    backoff: Backoff,
}

impl Open {
    fn new(shard: Shard, listed: bool, position: Position) -> Self {
        Self {
            shard: Arc::new(shard),
            listed,
            position,
            last: None,
            pointer: None,
            due: Instant::now(),
            asked: None,
            empty_at: None,
            backoff: Backoff::default(),
        }
    }

    /// Whether there is nothing left to read.
    fn is_read(&self) -> bool {
        self.position.ended || self.last.as_ref().is_some_and(|last| self.position.from == last.from)
    }

    /// About how much the next answer can have. A shard that was read to its end can't have got much
    /// since, or with thousands of shards few could be asked at a time.
    fn expected(&self) -> usize {
        let seconds = self.empty_at.map(|at| usize::try_from(at.elapsed().as_secs()).unwrap_or(usize::MAX));
        seconds.map_or(LARGEST_ANSWER, |s| s.saturating_add(1).saturating_mul(SHARD_PER_SECOND).min(LARGEST_ANSWER))
    }
}

/// All shards of a stream.
pub(super) struct Reading<S> {
    stream: Arc<S>,
    pace: Pace,
    clock: Clock,
    description: Description,
    shards: BTreeMap<String, Open>,
    /// Where the first process began, or begins now. Nobody asked for what arrived before.
    start: From,
    /// Whether nobody has read the stream. Then every shard of the first list begins there.
    is_new: bool,
    /// When the list of shards came. Nothing is read before.
    listed: Option<Instant>,
    calls: FuturesUnordered<BoxFuture<'static, Answer>>,
    /// Whether a call for the list is under way.
    listing: bool,
    relist: Backoff,
    found: Shards,
    taken: Taken,
    /// The shards with something in `taken`.
    touched: BTreeSet<String>,
    bytes: usize,
    /// Why the last call had no answer, if that wasn't to be expected.
    pub problem: Option<Problem>,
}

/// Whether sequence number `a` is after `b`: both are whole numbers without leading zeros.
fn is_after(a: &str, b: &str) -> bool {
    (a.len(), a) > (b.len(), b)
}

impl<S: Stream> Reading<S> {
    /// Goes on from `positions`. If there are none, nobody has read the stream. Shards that nobody has
    /// read begin at `start`.
    pub(super) fn new(
        stream: Arc<S>,
        pace: Pace,
        clock: Clock,
        description: Description,
        positions: &Shards,
        start: &From,
    ) -> Self {
        let open =
            |(id, position): (&String, &Position)| (id.clone(), Open::new(Shard::unknown(id), false, position.clone()));
        let mut reading = Self {
            stream,
            pace,
            clock,
            description,
            shards: positions.iter().map(open).collect(),
            start: start.clone(),
            is_new: positions.is_empty(),
            listed: None,
            calls: FuturesUnordered::new(),
            listing: false,
            relist: Backoff::default(),
            found: Shards::new(),
            taken: Taken::default(),
            touched: BTreeSet::new(),
            bytes: 0,
            problem: None,
        };
        reading.list(Duration::ZERO);
        reading
    }

    /// The records of `batch` once more, which begins where this reading does.
    pub(super) async fn again(mut self, batch: Pending) -> Taken {
        for (id, open) in &mut self.shards {
            open.last = Some(batch.shards.get(id).unwrap_or(&open.position).clone());
        }
        self.pace.ahead = usize::MAX;
        // A shard that isn't in the list any more has to be found missing first.
        while self.listed.is_none() || self.shards.values().any(|open| open.last.is_some() && !open.is_read()) {
            self.read().await;
        }
        Taken { shards: batch.shards, ..self.taken }
    }

    /// The time (ms) from which on the stream has its records for sure.
    fn kept_since(&self) -> i64 {
        self.description.kept_since(&self.clock).saturating_add(millis(CLOCKS_DIFFER))
    }

    /// How far each shard was read, and whether something of it isn't taken.
    pub(super) fn positions(&self) -> impl Iterator<Item = (&String, &Position, bool)> {
        self.shards.iter().map(|(id, open)| (id, &open.position, self.touched.contains(id)))
    }

    /// The shards that were found since somebody asked last, at their beginning.
    pub(super) fn found(&mut self) -> Shards {
        std::mem::take(&mut self.found)
    }

    /// Whether the shard still matters: the stream has it, or shards that go on with its keys still
    /// have to begin.
    pub(super) fn knows(&self, shard: &str) -> bool {
        self.shards.contains_key(shard)
    }

    /// The stream that there is now under the name.
    pub(super) fn stream(&self) -> &Description {
        &self.description
    }

    /// Changes how many bytes may be read and not taken.
    pub(super) fn read_ahead(&mut self, bytes: usize) {
        self.pace.ahead = bytes;
    }

    /// Bytes that were read and not taken.
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether something was read that isn't taken.
    pub(super) fn has_more(&self) -> bool {
        !self.touched.is_empty()
    }

    /// Everything that was read since the last time.
    pub(super) fn take(&mut self) -> Taken {
        self.bytes = 0;
        self.touched.clear();
        std::mem::take(&mut self.taken)
    }

    /// Asks for more, as far as there is room, and takes in the next answer. Doesn't end while there is
    /// nothing to ask for. Can be dropped at any time.
    pub(super) async fn read(&mut self) {
        let answer = loop {
            let due = self.ask();
            tokio::select! {
                Some(answer) = self.calls.next() => break answer,
                () = async { tokio::time::sleep_until(due.unwrap_or_else(Instant::now)).await }, if due.is_some() => {}
                else => std::future::pending().await,
            }
        };
        let (id, pointer, answer) = match answer {
            Answer::Records(id, pointer, answer) => (id, pointer, answer),
            Answer::Shards(listed) => {
                self.listing = false;
                match listed {
                    Ok((description, listed)) => {
                        self.relist = Backoff::default();
                        self.compare(description, listed);
                    }
                    Err(problem) => {
                        self.problem = Some(problem);
                        let wait = self.relist.next();
                        self.list(wait);
                    }
                }
                return;
            }
        };
        let Some(open) = self.shards.get_mut(&id) else { return };
        open.asked = None;
        let now = Instant::now();
        match answer {
            Ok(read) => {
                let none = read.records.is_empty() && !read.behind.is_zero();
                let bytes: usize = read.records.iter().map(|record| record.data.len()).sum();
                // The shard gives nobody more until then.
                let refuses = Duration::from_millis(u64::try_from(bytes * 1_000 / READ_PER_SECOND).unwrap_or(0));
                open.due = now + if none { EMPTY.min(self.pace.every) } else { self.pace.every.max(refuses) };
                open.empty_at = read.behind.is_zero().then_some(now);
                open.backoff = Backoff::default();
                self.problem = None;
                self.take_in(&id, read);
            }
            // Others read the shard too.
            Err(Problem::Busy) => {
                open.pointer = pointer;
                open.due = now + self.pace.every.max(open.backoff.next());
            }
            Err(Problem::PointerExpired) => {}
            Err(problem) => {
                open.due = now + open.backoff.next();
                if problem == Problem::NoShard {
                    self.list(Duration::ZERO);
                }
                self.problem = Some(problem);
            }
        }
    }

    /// Starts the calls that are due, as far as there is room. A shard is read once those that it came
    /// from are at their end, so that the records of a key stay in their order. Returns when the next
    /// call is due.
    fn ask(&mut self) -> Option<Instant> {
        match self.listed {
            None => return None,
            Some(at) if at.elapsed() >= LIST_AGAIN => self.list(Duration::ZERO),
            Some(_) => {}
        }
        let mut ready = vec![];
        for (id, open) in self.shards.iter().filter(|(_, open)| open.asked.is_none() && !open.is_read()) {
            let parents: Vec<_> = open.shard.parents.iter().filter_map(|parent| self.shards.get(parent)).collect();
            if parents.iter().all(|parent| parent.is_read()) {
                let after = parents.iter().map(|parent| (parent.position.inserted, parent.position.complete_until));
                let after = after.reduce(|a, b| (a.0.max(b.0), a.1.max(b.1)));
                ready.push((open.due, id.clone(), after));
            }
        }
        ready.sort_unstable();
        let mut asked: usize = self.shards.values().filter_map(|open| open.asked).sum();
        for (due, id, after) in ready {
            let Some(open) = self.shards.get_mut(&id) else { continue };
            let expected = open.expected();
            // How large an answer is shows only when it is there. One call is always possible.
            if self.bytes + asked > 0 && self.bytes.saturating_add(asked).saturating_add(expected) > self.pace.ahead {
                return None;
            }
            if due > Instant::now() {
                return Some(due);
            }
            asked += expected;
            open.asked = Some(expected);
            if let Some((inserted, complete_until)) = after.filter(|_| open.position.waits) {
                // What comes of a shard has insertion times after all of its own, and began when it ended.
                open.position.inserted = open.position.inserted.max(inserted);
                open.position.complete_until = open.position.complete_until.min(complete_until);
            }
            open.position.waits = false;
            let (stream, pointer, from) = (self.stream.clone(), open.pointer.take(), open.position.from.clone());
            let call = async move {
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
        None
    }

    /// Asks for the list of shards.
    fn list(&mut self, wait: Duration) {
        if !std::mem::replace(&mut self.listing, true) {
            let stream = self.stream.clone();
            let call = async move {
                tokio::time::sleep(wait).await;
                let listed = async { Ok((stream.describe().await?, stream.shards().await?)) };
                Answer::Shards(listed.await)
            };
            self.calls.push(call.boxed());
        }
    }

    /// Adds the shards that aren't known yet, and forgets those that the stream has forgotten.
    fn compare(&mut self, description: Description, listed: Vec<Shard>) {
        if description.id != self.description.id {
            // Another stream, which isn't to be read from these positions.
            self.description = description;
            self.shards.clear();
            return;
        }
        self.description = description;
        self.listed = Some(Instant::now());
        for open in self.shards.values_mut() {
            open.listed = false;
        }
        let is_new = std::mem::take(&mut self.is_new);
        let there: BTreeSet<_> = listed.iter().map(|shard| shard.id.clone()).collect();
        let now = self.clock.now();
        let begun = self.shards.values().map(|open| &open.position).filter(|position| !position.waits);
        let earliest = begun.map(|position| position.complete_until).min().unwrap_or(now);
        for shard in listed {
            if let Some(open) = self.shards.get_mut(&shard.id) {
                open.listed = true;
                if !open.shard.is_known() {
                    open.shard = Arc::new(shard);
                }
                continue;
            }
            let has_parent = |id: &String| there.contains(id) || self.shards.contains_key(id);
            let complete_until = if !shard.parents.is_empty() && shard.parents.iter().all(has_parent) {
                // It began when they ended, as `ask` says.
                now
            } else if is_new {
                let begins = if let From::Time(time) = self.start { time } else { i64::MIN };
                begins.max(self.description.created_at)
            } else {
                // Shards before it have come and gone since the last list, and nobody has read them.
                earliest
            };
            let position = Position::new(self.start.clone(), complete_until);
            self.found.insert(shard.id.clone(), position.clone());
            self.shards.insert(shard.id.clone(), Open::new(shard, true, position));
        }
        self.look_for_the_deleted();
        let kept_since = self.kept_since();
        let waiting = self.shards.values().filter(|open| open.position.waits).flat_map(|open| &open.shard.parents);
        let needed: BTreeSet<_> = waiting.cloned().collect();
        self.shards.retain(|id, Open { listed, position, .. }| {
            *listed || !position.ended || position.complete_until >= kept_since || needed.contains(id)
        });
        self.look_for_children(NO_CHILDREN);
    }

    /// A shard that isn't there any more, and wasn't read to its end, has a gap there.
    fn look_for_the_deleted(&mut self) {
        let kept_since = self.kept_since();
        for (id, open) in &mut self.shards {
            let position = &mut open.position;
            if open.listed || position.ended || position.complete_until >= kept_since {
                continue;
            }
            if open.last.as_ref().is_none_or(|last| last.from != position.from) {
                let times = (position.complete_until, kept_since);
                self.taken.gaps.push(Gap { shard: id.clone(), times });
                self.touched.insert(id.clone());
            }
            match &open.last {
                Some(last) => *position = last.clone(),
                None => position.ended = true,
            }
            self.taken.shards.insert(id.clone(), position.clone());
        }
    }

    /// A closed shard has others that go on with its keys. The list may not have them at once.
    fn look_for_children(&mut self, wait: Duration) {
        let parents: BTreeSet<_> = self.shards.values().flat_map(|open| &open.shard.parents).collect();
        let childless = |(id, open): (&String, &Open)| open.position.ended && open.listed && !parents.contains(id);
        if self.shards.iter().any(childless) {
            self.list(wait);
        }
    }

    fn take_in(&mut self, id: &str, read: Read) {
        let (now, kept_since) = (self.clock.now(), self.kept_since());
        let Some(open) = self.shards.get_mut(id).filter(|open| !open.position.ended) else { return };
        let position = &mut open.position;
        // What arrived after this shard was read last, and is deleted by now, nobody has seen.
        if position.complete_until < kept_since {
            let next = read.records.first().map_or(kept_since, |first| first.arrived_at);
            let times = (position.complete_until, next.max(position.complete_until));
            self.taken.gaps.push(Gap { shard: id.into(), times });
            self.touched.insert(id.into());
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
            position.inserted = record.arrived_at.saturating_mul(1_000).max(position.inserted.saturating_add(1));
            position.from = From::After(record.sequence_number.clone());
            position.complete_until = position.complete_until.max(record.arrived_at);
            self.bytes += record.data.len() + record.partition_key.len() + size_of::<Arrived>();
            let inserted = position.inserted;
            self.taken.records.push(Arrived { shard: open.shard.clone(), record, inserted });
            self.touched.insert(id.into());
        }
        position.ended = read.next.is_none();
        open.pointer = read.next;
        if !position.ended {
            // When a shard was closed isn't known, only that the ones after it have what came then.
            position.complete_until = position.complete_until.max(now.saturating_sub(millis(read.behind)));
        }
        // Of a batch that is read again, some records can be deleted by now. Then its end never comes.
        if let Some(last) = open.last.as_ref().filter(|_| beyond || none || position.ended) {
            *position = last.clone();
        }
        self.taken.shards.insert(id.into(), position.clone());
        if open.position.ended && open.last.is_none() {
            self.look_for_children(Duration::ZERO);
        }
    }
}
