//! Reading the shards of a stream, each in its order, as far ahead of the table as there is room.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use serde::{Deserialize, Serialize};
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
/// How long to wait at most until a shard is asked again that others have read too much of.
const LONGEST_BUSY: Duration = Duration::from_secs(5);
/// How long to wait before the list is asked again for shards that it has to have, and doesn't.
const NO_SHARDS: Duration = Duration::from_secs(10);
/// How often the list of shards is read if nothing else asks for it.
const LIST_AGAIN: Duration = Duration::from_secs(3600);
/// How soon a shard is asked again if the answer was empty although there is more: it can take many
/// calls to get over a time without records.
const EMPTY: Duration = Duration::from_millis(250);
/// How far the clock of a machine can be from the stream's. Records that the stream deletes this soon
/// count as deleted, and how far a shard was read is known only up to this if the clock says it.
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

/// The time (ms) up to which `position` was read whatever the clocks say, in a stream that was made at
/// `created_at`: `complete_until` can be by the clock of another machine. What came before the last record
/// that was read, or before the time to begin at, isn't missed in any case.
fn read_for_sure(position: &Position, created_at: i64) -> i64 {
    let begins = if let From::Time(time) = position.from { time } else { created_at };
    let by_clock = position.complete_until.saturating_sub(millis(CLOCKS_DIFFER));
    by_clock.max(begins).max(position.inserted / 1_000)
}

/// Records that the stream had deleted before they were read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Gap {
    pub shard: String,
    /// They arrived between these times (ms), if there were any.
    pub times: (i64, i64),
}

impl Gap {
    /// Whether it says all that `other` does.
    pub(super) fn covers(&self, other: &Self) -> bool {
        self.shard == other.shard && self.times.0 <= other.times.0 && self.times.1 >= other.times.1
    }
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
    /// From a shard, with the pointer that was used, and when it was asked (ms).
    Records(String, Option<String>, Result<(i64, Read), Problem>),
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
    /// Whether it only reads a batch again. That has nothing of the shards that weren't known then.
    again: bool,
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
            again: false,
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
        self.again = true;
        self.pace.ahead = usize::MAX;
        // A shard that isn't in the list any more has to be found missing first.
        while self.listed.is_none() || self.shards.values().any(|open| open.last.is_some() && !open.is_read()) {
            self.read().await;
        }
        // The stream can have deleted more since then, but what was missing stays missing.
        let mut gaps = self.taken.gaps;
        let before: Vec<_> = batch.gaps.into_iter().filter(|gap| !gaps.iter().any(|now| now.covers(gap))).collect();
        gaps.extend(before);
        Taken { shards: batch.shards, gaps, ..self.taken }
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
            Ok((asked_at, read)) => {
                let none = read.records.is_empty() && !read.behind.is_zero();
                let bytes: usize = read.records.iter().map(|record| record.data.len()).sum();
                // The shard gives nobody more until then.
                let refuses = Duration::from_millis(u64::try_from(bytes * 1_000 / READ_PER_SECOND).unwrap_or(0));
                open.due = now + if none { EMPTY.min(self.pace.every) } else { self.pace.every.max(refuses) };
                open.empty_at = read.behind.is_zero().then_some(now);
                open.backoff = Backoff::default();
                self.problem = None;
                self.take_in(&id, asked_at, read);
            }
            // Others read the shard too. It refuses reads for five seconds after the largest one that it allows.
            Err(Problem::Busy) => {
                open.pointer = pointer;
                open.due = now + self.pace.every.max(open.backoff.next().min(LONGEST_BUSY));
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

    /// Starts the calls that are due, as far as there is room. A shard is read once all those that it came
    /// from are at their end, so that the records of a key stay in their order. Which those are is known
    /// from the list, and also which of the records that are packed together belong to the shard: so one that
    /// isn't in the list yet has to wait. Returns when the next call is due.
    fn ask(&mut self) -> Option<Instant> {
        match self.listed {
            None => return None,
            Some(at) if at.elapsed() >= LIST_AGAIN => self.list(Duration::ZERO),
            Some(_) => {}
        }
        let mut ready = vec![];
        let to_ask = |open: &Open| open.asked.is_none() && !open.is_read() && open.shard.is_known();
        for (id, open) in self.shards.iter().filter(|(_, open)| to_ask(open)) {
            // Not only its parents: when a batch is read again, one without records counts as read before those that it
            // was made from are.
            let before = self.before(&open.shard);
            if before.iter().all(|before| before.is_read()) {
                let after = before.iter().map(|before| (before.position.inserted, before.position.complete_until));
                let after = after.reduce(|a, b| (a.0.max(b.0), a.1.max(b.1)));
                ready.push((open.due, id.clone(), after));
            }
        }
        ready.sort_unstable();
        let mut asked: usize = self.shards.values().filter_map(|open| open.asked).sum();
        for (due, id, after) in ready {
            let from = self.place(&id);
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
                open.position.complete_until = open.position.complete_until.max(complete_until);
            }
            open.position.waits = false;
            let (stream, clock) = (self.stream.clone(), self.clock.clone());
            let pointer = open.pointer.take();
            let call = async move {
                let pointer = match pointer {
                    Some(pointer) => pointer,
                    None => match stream.pointer(&id, &from).await {
                        Ok(pointer) => pointer,
                        Err(problem) => return Answer::Records(id, None, Err(problem)),
                    },
                };
                let asked_at = clock.now();
                let read = stream.read(&pointer).await;
                Answer::Records(id, Some(pointer), read.map(|read| (asked_at, read)))
            };
            self.calls.push(call.boxed());
        }
        None
    }

    /// Where to go on in the shard `id`. A time to begin at is a place in the stream: the first record of that time
    /// or a later one. All that lies behind it counts, also if it arrived a little earlier by its own time. So if a
    /// record was read of a shard that this one was made from, this one counts from its first record on.
    fn place(&self, id: &str) -> From {
        let Some(open) = self.shards.get(id) else { return From::Oldest };
        let had_records = |before: &Open| matches!(before.position.from, From::After(_));
        match &open.position.from {
            From::Time(_) if self.before(&open.shard).into_iter().any(had_records) => From::Oldest,
            from => from.clone(),
        }
    }

    /// The shards that `shard` was made from, those that these were made from, and so on, as far as they are known.
    fn before(&self, shard: &Shard) -> Vec<&Open> {
        let (mut found, mut ids, mut seen) = (vec![], shard.parents.iter().collect::<Vec<_>>(), BTreeSet::new());
        while let Some(id) = ids.pop() {
            if let Some(open) = self.shards.get(id).filter(|_| seen.insert(id)) {
                ids.extend(&open.shard.parents);
                found.push(open);
            }
        }
        found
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
    fn compare(&mut self, description: Description, mut listed: Vec<Shard>) {
        if description.id != self.description.id {
            // Another stream, which isn't to be read from these positions.
            self.description = description;
            self.shards.clear();
            return;
        }
        self.description = description;
        if listed.is_empty() {
            // A stream always has a shard that is open, so the list is older than the stream.
            self.list(EMPTY);
            return;
        }
        self.listed = Some(Instant::now());
        for open in self.shards.values_mut() {
            open.listed = false;
        }
        let is_new = std::mem::take(&mut self.is_new);
        let begun = self.shards.values().map(|open| &open.position).filter(|position| !position.waits);
        let earliest = begun.map(|position| position.complete_until).min().unwrap_or(self.description.created_at);
        // Those that a shard was made from come before it.
        listed.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        for shard in listed {
            if let Some(open) = self.shards.get_mut(&shard.id) {
                open.listed = true;
                if !open.shard.is_known() {
                    open.shard = Arc::new(shard);
                }
                continue;
            }
            let parents: Option<Vec<_>> = shard.parents.iter().map(|parent| self.shards.get(parent)).collect();
            let parents = parents.and_then(|all| all.iter().map(|parent| parent.position.complete_until).max());
            let complete_until = if let Some(complete_until) = parents {
                // It began when they ended. Until they are read, `ask` moves this on.
                complete_until
            } else if is_new {
                let begins = if let From::Time(time) = self.start { time } else { i64::MIN };
                begins.max(self.description.created_at)
            } else {
                // Shards before it have come and gone since the last list, and nobody has read them.
                earliest
            };
            let position = Position::new(self.start.clone(), complete_until);
            self.found.insert(shard.id.clone(), position.clone());
            let last = self.again.then(|| position.clone());
            self.shards.insert(shard.id.clone(), Open { last, ..Open::new(shard, true, position) });
        }
        self.look_for_the_deleted();
        let kept_since = self.kept_since();
        let waiting = self.shards.values().filter(|open| open.position.waits).flat_map(|open| &open.shard.parents);
        let needed: BTreeSet<_> = waiting.cloned().collect();
        self.shards.retain(|id, Open { listed, position, .. }| {
            *listed || !position.ended || position.complete_until >= kept_since || needed.contains(id)
        });
        self.look_for_new_shards(NO_SHARDS);
    }

    /// A shard that isn't there any more, and wasn't read to its end, has a gap there.
    fn look_for_the_deleted(&mut self) {
        let kept_since = self.kept_since();
        for (id, open) in &mut self.shards {
            let position = &mut open.position;
            let read_until = read_for_sure(position, self.description.created_at);
            if open.listed || position.ended || read_until >= kept_since {
                continue;
            }
            if open.last.as_ref().is_none_or(|last| last.from != position.from) {
                let times = (read_until, kept_since);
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

    /// A closed shard has others that go on with its keys. The list may not have them at once, even if another process
    /// has read them already.
    fn look_for_new_shards(&mut self, wait: Duration) {
        let parents: BTreeSet<_> = self.shards.values().flat_map(|open| &open.shard.parents).collect();
        if self.shards.iter().any(|(id, open)| open.position.ended && !parents.contains(id)) {
            self.list(wait);
        }
    }

    /// Takes in what the shard `id` had when it was `asked_at` (ms) by this process's clock. It can be long
    /// ago, if the process stood still.
    fn take_in(&mut self, id: &str, asked_at: i64, read: Read) {
        let kept_since = self.kept_since();
        let Some(open) = self.shards.get_mut(id).filter(|open| !open.position.ended) else { return };
        let position = &mut open.position;
        // What arrived after this shard was read last, and is deleted by now, nobody has seen.
        let read_until = read_for_sure(position, self.description.created_at);
        if read_until < kept_since {
            let next = read.records.first().map_or(kept_since, |first| first.arrived_at);
            let times = (read_until, next.max(read_until));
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
            position.complete_until = position.complete_until.max(asked_at.saturating_sub(millis(read.behind)));
        }
        // Of a batch that is read again, some records can be deleted by now. Then its end never comes.
        if let Some(last) = open.last.as_ref().filter(|_| beyond || none || position.ended) {
            *position = last.clone();
        }
        self.taken.shards.insert(id.into(), position.clone());
        if open.position.ended && open.last.is_none() {
            self.look_for_new_shards(Duration::ZERO);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::fake::{FakeStream, Faults};
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    /// A stream whose clock is that of the test, and stands still while nobody waits.
    fn stream(shards: u32, retention: Duration) -> (Arc<FakeStream>, Clock) {
        let began = Instant::now();
        let clock = Clock(Arc::new(move || 1_767_225_600_000 + millis(began.elapsed())));
        (Arc::new(FakeStream::new(clock.clone(), shards, retention, 1)), clock)
    }

    fn reading(stream: &Arc<FakeStream>, clock: &Clock, positions: &Shards) -> Reading<FakeStream> {
        reading_from(stream, clock, positions, &From::Oldest)
    }

    fn reading_from(stream: &Arc<FakeStream>, clock: &Clock, positions: &Shards, start: &From) -> Reading<FakeStream> {
        let pace = Pace { every: SECOND, ahead: 40 << 20 };
        let description = FakeStream::describe(stream).unwrap();
        Reading::new(stream.clone(), pace, clock.clone(), description, positions, start)
    }

    /// Reads until `enough` says so.
    async fn until(reading: &mut Reading<FakeStream>, enough: impl Fn(&Reading<FakeStream>) -> bool) {
        let all = async {
            while !enough(reading) {
                reading.read().await;
            }
        };
        tokio::time::timeout(60 * SECOND, all).await.expect("it reads no more");
    }

    fn positions(reading: &Reading<FakeStream>) -> Shards {
        reading.positions().map(|(id, position, _)| (id.clone(), position.clone())).collect()
    }

    fn data(taken: &Taken) -> Vec<&[u8]> {
        taken.records.iter().map(|arrived| &arrived.record.data[..]).collect()
    }

    /// The list of a stream that was just made can be older than its shards.
    #[tokio::test(start_paused = true)]
    async fn a_list_without_shards_is_asked_for_again() {
        let (stream, clock) = stream(2, 24 * 3_600 * SECOND);
        stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        stream.put("a", "1");
        assert_eq!(FakeStream::shards(&stream).unwrap(), []);
        let mut reading = reading(&stream, &clock, &Shards::new());
        until(&mut reading, Reading::has_more).await;
        assert_eq!(data(&reading.take()), [b"1"]);
    }

    /// One list can be older than the one before it.
    #[tokio::test(start_paused = true)]
    async fn the_shards_after_one_that_the_list_does_not_have_are_found() {
        let (stream, clock) = stream(1, 24 * 3_600 * SECOND);
        // The list always has the first shard. One without any would only be asked for again.
        tokio::time::advance(10 * SECOND).await;
        stream.split(&stream.open_shards()[0].id);
        let mut reading = reading(&stream, &clock, &Shards::new());
        until(&mut reading, |reading| reading.shards.values().filter(|open| !open.position.waits).count() == 3).await;
        stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        let closed = stream.open_shards()[0].id.clone();
        stream.split(&closed);
        assert_eq!(FakeStream::shards(&stream).unwrap().len(), 1);
        until(&mut reading, |reading| reading.shards.len() == 5).await;
    }

    /// A process that takes over can get a list without a shard that the other one has read. It doesn't know
    /// then which of the records that are packed together belong there, nor what has to be read before.
    #[tokio::test(start_paused = true)]
    async fn a_shard_is_read_once_the_list_has_it() {
        let (stream, clock) = stream(1, 24 * 3_600 * SECOND);
        // The list always has the first shard. One without any would only be asked for again.
        tokio::time::advance(10 * SECOND).await;
        stream.split(&stream.open_shards()[0].id);
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| reading.shards.values().filter(|open| !open.position.waits).count() == 3).await;
        stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        stream.put("a", "1");
        assert_eq!(FakeStream::shards(&stream).unwrap().len(), 1);
        let mut second = reading(&stream, &clock, &positions(&first));
        until(&mut second, Reading::has_more).await;
        let taken = second.take();
        assert_eq!((data(&taken), taken.records[0].shard.is_known()), (vec![&b"1"[..]], true));
    }

    /// What arrived in a new shard belongs to the next batch, and would be there twice.
    #[tokio::test(start_paused = true)]
    async fn a_batch_that_is_read_again_has_nothing_of_the_shards_that_came_later() {
        let (stream, clock) = stream(2, 24 * 3_600 * SECOND);
        // One record in each answer, so that one of the shards is read before the other.
        stream.set(1, Faults::default());
        let shard_of = |key: &str| stream.put(key, "1").0;
        let short = shard_of("a");
        let long = (0..100).map(|n| format!("key-{n}")).find(|key| shard_of(key) != short).unwrap();
        for _ in 0..5 {
            stream.put(&long, "1");
        }
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| !reading.found.is_empty()).await;
        let (before, sent) = (first.found(), stream.put("a", "1"));
        assert_eq!(sent.0, short);
        until(&mut first, |reading| reading.shards.values().all(|open| open.empty_at.is_some())).await;
        let taken = first.take();
        let batch = Pending { id: "b".into(), shards: taken.shards.clone(), gaps: vec![] };

        stream.put("a", "later");
        stream.split(&short);
        stream.put("a", "later");
        let again = reading(&stream, &clock, &before).again(batch).await;
        let of = |taken: &Taken| {
            let mut all: Vec<_> = taken.records.iter().map(|one| one.record.sequence_number.clone()).collect();
            all.sort_unstable();
            all
        };
        assert_eq!(of(&again), of(&taken), "{:?}", data(&again));
    }

    /// Whether a record of the shard before it was read is known from the positions, whoever has read it, and also
    /// when the stream doesn't have that shard any more.
    #[tokio::test(start_paused = true)]
    async fn a_shard_after_one_with_records_counts_from_its_first_one_for_the_next_process_too() {
        for (known, gone) in [(true, false), (false, false), (true, true)] {
            let (stream, clock) = stream(1, 240 * SECOND);
            let begins = clock.now() + 1_000;
            let start = From::Time(begins);
            let (parent, _) = stream.put_at("a", "1", begins + 5);
            let mut first = reading_from(&stream, &clock, &Shards::new(), &start);
            until(&mut first, Reading::has_more).await;
            stream.split(&parent);
            // The list has the new shards later, so the first process ends without them.
            stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
            until(&mut first, |reading| reading.shards[&parent].position.ended).await;
            let mut stored = positions(&first);
            assert_eq!(stored.len(), 1);
            let (child, _) = stream.put_at("a", "2", begins - 3);
            tokio::time::sleep(10 * SECOND).await;
            if known {
                until(&mut first, |reading| reading.knows(&child)).await;
                stored.extend(first.found().into_iter().filter(|(id, _)| *id != parent));
                assert!(stored[&child].waits);
            }
            if gone {
                tokio::time::sleep(200 * SECOND).await;
                stream.put("a", "3");
                tokio::time::sleep(60 * SECOND).await;
                assert!(FakeStream::shards(&stream).unwrap().iter().all(|shard| shard.id != parent));
            }
            let mut second = reading_from(&stream, &clock, &stored, &start);
            until(&mut second, |reading| reading.knows(&child) && reading.listed.is_some()).await;
            assert_eq!(second.place(&child), From::Oldest, "known: {known}, gone: {gone}");
            until(&mut second, Reading::has_more).await;
            until(&mut second, |reading| !reading.taken.records.is_empty()).await;
            let taken = second.take();
            assert_eq!(data(&taken), [if gone { b"3" } else { b"2" }]);
            // The stream has deleted the record then, and that is told.
            assert_eq!(taken.gaps.iter().any(|gap| gap.shard == child), gone, "{:?}", taken.gaps);
        }
    }

    /// The process that found the gap can end before it has told anybody.
    #[tokio::test(start_paused = true)]
    async fn a_batch_that_is_read_again_has_its_gaps() {
        let (stream, clock) = stream(1, 240 * SECOND);
        stream.put("a", "1");
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| reading.shards.values().any(|open| open.empty_at.is_some())).await;
        let read = positions(&first);
        stream.put("a", "lost");
        stream.split(&stream.open_shards()[0].id);
        tokio::time::sleep(600 * SECOND).await;
        let mut second = reading(&stream, &clock, &read);
        until(&mut second, |reading| !reading.taken.gaps.is_empty()).await;
        let taken = second.take();
        let batch = Pending { id: "b".into(), shards: taken.shards.clone(), gaps: taken.gaps.clone() };
        let again = reading(&stream, &clock, &read).again(batch).await;
        assert_eq!((again.gaps, again.records.len()), (taken.gaps, taken.records.len()));
    }

    /// A stream whose answers take 30 seconds.
    struct Slow(Arc<FakeStream>);

    #[async_trait::async_trait]
    impl Stream for Slow {
        async fn describe(&self) -> Result<Description, Problem> {
            self.0.describe()
        }

        async fn shards(&self) -> Result<Vec<Shard>, Problem> {
            self.0.shards()
        }

        async fn pointer(&self, shard: &str, from: &From) -> Result<String, Problem> {
            self.0.pointer(shard, from)
        }

        async fn read(&self, pointer: &str) -> Result<Read, Problem> {
            let read = self.0.read(pointer);
            tokio::time::sleep(30 * SECOND).await;
            read
        }
    }

    /// What arrives while the answer is on its way isn't read.
    #[tokio::test(start_paused = true)]
    async fn an_answer_says_nothing_about_the_time_after_the_call() {
        let (stream, clock) = stream(1, 240 * SECOND);
        let (pace, slow) = (Pace { every: SECOND, ahead: 40 << 20 }, Arc::new(Slow(stream.clone())));
        let description = FakeStream::describe(&stream).unwrap();
        let mut reading = Reading::new(slow, pace, clock, description, &Shards::new(), &From::Oldest);
        let answered = async {
            while reading.shards.values().all(|open| open.empty_at.is_none()) {
                reading.read().await;
            }
        };
        let put = async {
            tokio::time::sleep(5 * SECOND).await;
            stream.put("a", "1").1
        };
        let ((), record) = tokio::join!(answered, put);
        let (_, position, _) = reading.positions().next().unwrap();
        assert!(position.complete_until <= record.arrived_at, "{position:?}, and {record:?} isn't read");
    }

    /// A shard was found, and deleted before it was its turn. What was in it is lost from its beginning on.
    #[tokio::test(start_paused = true)]
    async fn the_gap_of_a_shard_that_nobody_read_begins_with_it() {
        let (stream, clock) = stream(1, 240 * SECOND);
        stream.put("a", "1");
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| reading.shards.values().any(|open| open.empty_at.is_some())).await;
        let read = positions(&first);
        tokio::time::sleep(20 * SECOND).await;
        stream.split(&stream.open_shards()[0].id);
        let (child, lost) = stream.put("a", "2");
        tokio::time::sleep(40 * SECOND).await;
        let mut second = reading(&stream, &clock, &read);
        until(&mut second, |reading| reading.knows(&child)).await;
        let found = positions(&second);
        assert!(found[&child].waits);
        stream.split(&child);
        tokio::time::sleep(600 * SECOND).await;

        let mut third = reading(&stream, &clock, &found);
        until(&mut third, |reading| reading.listed.is_some()).await;
        let gaps = third.take().gaps;
        let gap = gaps.iter().find(|gap| gap.shard == child).unwrap();
        assert!((gap.times.0..=gap.times.1).contains(&lost.arrived_at), "{gaps:?} don't have {lost:?}");
    }
}
