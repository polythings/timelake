//! Reading the shards of a stream, each in its order, as far ahead of the table as there is room.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::kept::{Known, LastRead, Looks, Lost, Place};
use super::positions::{Clock, From, Pending, Position, Shards};
use super::stream::{Problem, Read, Record, Shard, Stream, millis};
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
/// How long a batch can be read again before the log says that it doesn't come, and how often it does.
const TOO_LONG: Duration = Duration::from_secs(600);

/// A record, and the shard it is from.
#[derive(Clone, Debug)]
pub(super) struct Arrived {
    pub shard: Arc<Shard>,
    pub record: Record,
    /// Its insertion time (µs): when the stream got it, but later than the one before it in the shard.
    /// It is the same whoever reads the record, so a record that is stored again replaces nothing.
    pub inserted: i64,
}

impl Arrived {
    fn size(&self) -> usize {
        self.record.data.len() + self.record.partition_key.len() + size_of::<Self>()
    }
}

/// Records that the stream had deleted before they were read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Gap {
    /// `None` if the whole stream was deleted.
    pub shard: Option<String>,
    /// They arrived between these times (ms), if there were any. Where nobody has seen when it began or ended, this is
    /// the widest range that is possible.
    pub times: (i64, i64),
    /// Whether they are deleted for certain. If not, it can't be known: the stream can have been told to keep its
    /// records for another time while nobody looked, or the shard closed before the time to begin at.
    pub certain: bool,
}

impl Gap {
    fn new(shard: &str, Lost { times, certain }: Lost) -> Self {
        Self { shard: Some(shard.into()), times, certain }
    }

    /// What is lost of a stream that was read until `from` (ms), if another one was made at `until`.
    pub(super) fn whole(from: i64, until: i64) -> Self {
        Self { shard: None, times: (from.min(until), until), certain: false }
    }

    /// Whether it says all that `other` does.
    pub(super) fn covers(&self, other: &Self) -> bool {
        self.shard == other.shard
            && self.times.0 <= other.times.0
            && self.times.1 >= other.times.1
            && self.certain >= other.certain
    }
}

impl fmt::Display for Gap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (from, to) = (time(self.times.0), time(self.times.1));
        let Some(shard) = &self.shard else {
            return write!(
                f,
                "the stream was deleted and created again. What nobody had read of the one before is lost. It arrived \
                 between {from} and {to}, the widest range that is possible"
            );
        };
        let (deleted, why) =
            if self.certain { ("had deleted", "") } else { ("may have deleted", ", which can't be told any more") };
        write!(
            f,
            "the stream {deleted} records of {shard} before they were read{why}. Any that are lost arrived between \
             {from} and {to}, the widest range that is possible"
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
    /// About what the records take in memory.
    pub bytes: usize,
}

impl Taken {
    /// When the first of the records had arrived, and the last one.
    pub(super) fn arrived(&self) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        let times = || self.records.iter().map(|arrived| arrived.record.arrived_at);
        let [first, last] = [times().min()?, times().max()?].map(DateTime::from_timestamp_millis);
        first.zip(last)
    }

    /// Two batches with all that this one has, which begins at `before`: the first half of its records, and the rest.
    pub(super) fn halves(&self, before: &Shards) -> (Self, Self) {
        let (first, rest) = self.records.split_at(self.records.len() / 2);
        let mut shards = Shards::new();
        for Arrived { shard, record, inserted } in first {
            let begins = shards.get(&shard.id).or_else(|| before.get(&shard.id));
            let until = |of: fn(&Position) -> i64| begins.map_or(i64::MIN, of).max(record.arrived_at);
            let position = Position {
                from: From::After(record.sequence_number.clone()),
                inserted: *inserted,
                complete_until: until(|begins| begins.complete_until),
                surely_until: until(|begins| begins.surely_until),
                ended: false,
                waits: false,
            };
            shards.insert(shard.id.clone(), position);
        }
        let bytes = |records: &[Arrived]| records.iter().map(Arrived::size).sum();
        // Where the shards were left is for the rest to say, also for those that have no records in it.
        (
            Self { records: first.to_vec(), gaps: self.gaps.clone(), shards, bytes: bytes(first) },
            Self { records: rest.to_vec(), gaps: vec![], shards: self.shards.clone(), bytes: bytes(rest) },
        )
    }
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
    Shards(Result<Listed, Problem>),
    /// From a shard, with the pointer that was used.
    Records(String, Option<String>, Result<Got, Problem>),
}

/// The shards of a stream.
struct Listed {
    shards: Vec<Shard>,
    /// Those that were read before, and not to their end, and that the stream doesn't have any more.
    gone: BTreeSet<String>,
}

/// What a shard had.
struct Got {
    /// When it was asked (ms), by this process's clock.
    asked_at: i64,
    read: Read,
    /// What the stream had deleted of it.
    lost: Vec<Lost>,
}

/// A call that has failed each time since then.
#[derive(Clone, Debug)]
struct Failing {
    problem: Problem,
    since: Instant,
}

impl Failing {
    fn again(before: &mut Option<Self>, problem: Problem) {
        let since = before.as_ref().map_or_else(Instant::now, |before| before.since);
        *before = Some(Self { problem, since });
    }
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
    failing: Option<Failing>,
    /// Until when (ms) what is lost of it was reported by this process. Those made from it have gaps of their own.
    reported_until: i64,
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
            failing: None,
            reported_until: i64::MIN,
        }
    }

    /// Until when (ms) all of its records were read or reported.
    fn settled_until(&self) -> i64 {
        self.position.read_until().max(self.reported_until)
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

/// Why a batch can't be read again.
#[derive(Debug)]
pub(super) enum Gone {
    /// The stream is another one by now.
    Replaced,
    /// This process doesn't get to it any more.
    CutOff(String),
}

/// All shards of a stream.
pub(super) struct Reading<S> {
    stream: Arc<S>,
    pace: Pace,
    clock: Clock,
    looks: Arc<Looks<S>>,
    /// When the stream was made (ms).
    created_at: i64,
    shards: BTreeMap<String, Open>,
    /// Where the first process began, or begins now. Nobody asked for what arrived before.
    start: From,
    /// Whether nobody has read the stream. Then every shard of the first list begins there.
    is_new: bool,
    /// Whether it only reads a batch again. That has nothing of the shards that weren't known then.
    again: bool,
    /// Whether there was a list of shards. Nothing is read before.
    listed: bool,
    /// When the next list is due, unless a call for one is under way.
    next_list: Instant,
    listing: bool,
    relist: Backoff,
    list_failing: Option<Failing>,
    /// The first and the last call that failed since one has worked. A list isn't enough if no shard can be read.
    cut_off: Option<(Instant, Instant)>,
    /// Whether a shard has answered.
    has_read: bool,
    /// How long to wait between two lists that are asked for because a shard can't be read, and until when.
    refused: Backoff,
    refused_until: Option<Instant>,
    calls: FuturesUnordered<BoxFuture<'static, Answer>>,
    found: Shards,
    taken: Taken,
    /// The shards with something in `taken`.
    touched: BTreeSet<String>,
}

/// Whether sequence number `a` is after `b`: both are whole numbers without leading zeros.
fn is_after(a: &str, b: &str) -> bool {
    (a.len(), a) > (b.len(), b)
}

impl<S: Stream> Reading<S> {
    /// Goes on from `positions` in the stream that is `known`. If there are none, nobody has read the stream. Shards
    /// that nobody has read begin at `start`.
    pub(super) fn new(
        stream: Arc<S>,
        pace: Pace,
        clock: Clock,
        known: Known,
        positions: &Shards,
        start: &From,
    ) -> Self {
        let open =
            |(id, position): (&String, &Position)| (id.clone(), Open::new(Shard::unknown(id), false, position.clone()));
        let created_at = known.stream.created_at;
        let looks = Arc::new(Looks::new(stream.clone(), clock.clone(), known));
        Self {
            stream,
            pace,
            clock,
            looks,
            created_at,
            shards: positions.iter().map(open).collect(),
            start: start.clone(),
            is_new: positions.is_empty(),
            again: false,
            listed: false,
            next_list: Instant::now(),
            listing: false,
            relist: Backoff::default(),
            list_failing: None,
            cut_off: None,
            has_read: false,
            refused: Backoff::default(),
            refused_until: None,
            calls: FuturesUnordered::new(),
            found: Shards::new(),
            taken: Taken::default(),
            touched: BTreeSet::new(),
        }
    }

    /// The records of `batch` once more, which begins where this reading does. If they don't come, the log says why,
    /// with the name of the `input`. Gives up when nothing could be read for as long as `limit`.
    pub(super) async fn again(mut self, input: String, batch: Pending, limit: Option<Duration>) -> Result<Taken, Gone> {
        for (id, open) in &mut self.shards {
            open.last = Some(batch.shards.get(id).unwrap_or(&open.position).clone());
        }
        self.again = true;
        self.pace.ahead = usize::MAX;
        let mut say = Instant::now() + TOO_LONG;
        // A shard that isn't in the list any more has to be found missing first.
        while !self.listed || self.shards.values().any(|open| !open.is_read()) {
            if self.looks.is_replaced() {
                return Err(Gone::Replaced);
            }
            if let Some(why) = self.cut_off(limit) {
                return Err(Gone::CutOff(why));
            }
            tokio::select! {
                () = self.read() => {}
                () = tokio::time::sleep_until(say) => {
                    for (shard, _) in self.shards.iter().filter(|(_, open)| !open.is_read()).take(3) {
                        let why = self.why(shard);
                        tracing::error!(%input, id = batch.id, "a batch can't be read again: {shard}: {why}");
                    }
                    say = Instant::now() + TOO_LONG;
                }
            }
        }
        // The stream can have deleted more since then, but what was missing stays missing.
        let mut gaps = self.taken.gaps;
        let before: Vec<_> = batch.gaps.into_iter().filter(|gap| !gaps.iter().any(|now| now.covers(gap))).collect();
        gaps.extend(before);
        Ok(Taken { shards: batch.shards, gaps, ..self.taken })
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

    /// The stream that there is now under the name, and what it has deleted.
    pub(super) fn known(&self) -> Known {
        self.looks.known()
    }

    /// Changes how many bytes may be read and not taken.
    pub(super) fn read_ahead(&mut self, bytes: usize) {
        self.pace.ahead = bytes;
    }

    /// Bytes that were read and not taken.
    pub(super) fn bytes(&self) -> usize {
        self.taken.bytes
    }

    /// Whether something was read that isn't taken.
    pub(super) fn has_more(&self) -> bool {
        !self.touched.is_empty()
    }

    /// Everything that was read since the last time.
    pub(super) fn take(&mut self) -> Taken {
        self.touched.clear();
        std::mem::take(&mut self.taken)
    }

    /// The call that has failed for the longest time, each time that it was made: of what, why, and for how long. That
    /// others read a shard as well is no failure.
    pub(super) fn failing(&self) -> Option<(&str, &Problem, Duration)> {
        let shards = self.shards.iter().filter_map(|(id, open)| Some((&**id, open.failing.as_ref()?)));
        let shards = shards.filter(|(_, failing)| failing.problem != Problem::Busy);
        let list = self.list_failing.as_ref().map(|failing| ("the list of shards", failing));
        let longest = shards.chain(list).min_by_key(|(_, failing)| failing.since);
        longest.map(|(what, failing)| (what, &failing.problem, failing.since.elapsed()))
    }

    /// Why nothing can be read of any shard, if that was tried again and again for as long as `limit`.
    pub(super) fn cut_off(&self, limit: Option<Duration>) -> Option<String> {
        let (first, last) = self.cut_off?;
        let (what, problem, _) = self.failing()?;
        limit.is_some_and(|limit| last - first >= limit).then(|| format!("can't read {what}: {problem}"))
    }

    fn fails_again(&mut self) {
        let now = Instant::now();
        self.cut_off = Some((self.cut_off.map_or(now, |(first, _)| first), now));
    }

    /// Whether a shard has answered since this reading began.
    pub(super) fn has_read(&self) -> bool {
        self.has_read
    }

    /// Whether the stream answered when it was asked last, for the list and for each shard.
    pub(super) fn is_connected(&self) -> bool {
        let fails = |open: &Open| matches!(&open.failing, Some(Failing { problem: Problem::Other(_), .. }));
        self.list_failing.is_none() && !self.shards.values().any(fails)
    }

    /// Why nothing more comes of a shard that isn't at its end.
    pub(super) fn why(&self, shard: &str) -> String {
        let Some(open) = self.shards.get(shard) else { return "nobody knows".into() };
        let before = || self.before(&open.shard).into_iter().find(|before| !before.is_read());
        if let Some(failing) = open.failing.as_ref().or(self.list_failing.as_ref()) {
            failing.problem.to_string()
        } else if !open.shard.is_known() {
            "the list of shards doesn't have it".into()
        } else if let Some(before) = before() {
            format!("{} has to be read first", before.shard.id)
        } else if open.asked.is_some() {
            "a call has no answer".into()
        } else {
            "what was read has to go to the table first".into()
        }
    }

    /// Asks for more, as far as there is room, and takes in the next answer. Doesn't end while there is
    /// nothing to ask for. Can be dropped at any time.
    pub(super) async fn read(&mut self) {
        let answer = loop {
            if !self.listing && self.next_list <= Instant::now() {
                self.list();
            }
            // Whatever is missing, a list or a shard is due at some time, or a call is under way.
            let list = if self.listing { Instant::now() + LIST_AGAIN } else { self.next_list };
            let due = self.ask().map_or(list, |due| due.min(list));
            tokio::select! {
                Some(answer) = self.calls.next() => break answer,
                () = tokio::time::sleep_until(due) => {}
            }
        };
        match answer {
            Answer::Shards(listed) => {
                self.listing = false;
                match listed {
                    Ok(listed) => {
                        (self.relist, self.list_failing) = (Backoff::default(), None);
                        if self.shards.values().all(|open| open.failing.is_none()) {
                            self.cut_off = None;
                        }
                        self.compare(listed);
                    }
                    Err(problem) => {
                        self.fails_again();
                        Failing::again(&mut self.list_failing, problem);
                        self.next_list = Instant::now() + self.relist.next();
                    }
                }
            }
            Answer::Records(id, pointer, answer) => self.answered(&id, pointer, answer),
        }
    }

    fn answered(&mut self, id: &str, pointer: Option<String>, answer: Result<Got, Problem>) {
        if matches!(answer, Err(Problem::Other(_))) {
            self.fails_again();
        } else {
            // Any other answer comes from the stream, too.
            (self.cut_off, self.has_read) = (None, true);
        }
        let Some(open) = self.shards.get_mut(id) else { return };
        open.asked = None;
        let now = Instant::now();
        match answer {
            Ok(got) => {
                let read = &got.read;
                let none = read.records.is_empty() && !read.behind.is_zero();
                let bytes: usize = read.records.iter().map(|record| record.data.len()).sum();
                // The shard gives nobody more until then.
                let refuses = Duration::from_millis(u64::try_from(bytes * 1_000 / READ_PER_SECOND).unwrap_or(0));
                open.due = now + if none { EMPTY.min(self.pace.every) } else { self.pace.every.max(refuses) };
                open.empty_at = read.behind.is_zero().then_some(now);
                (open.backoff, open.failing) = (Backoff::default(), None);
                self.take_in(id, got);
                if self.refused_until.is_some() && self.shards.values().all(|open| open.failing.is_none()) {
                    (self.refused, self.refused_until) = (Backoff::default(), None);
                }
            }
            Err(problem) => {
                let wait = open.backoff.next();
                match problem {
                    // Others read the shard too. It refuses reads for five seconds after the largest one that it
                    // allows.
                    Problem::Busy => {
                        open.pointer = pointer;
                        open.due = now + self.pace.every.max(wait.min(LONGEST_BUSY));
                    }
                    Problem::PointerExpired | Problem::NoShard | Problem::Other(_) => open.due = now + wait,
                }
                // The shard can be deleted, or the stream another one by now, which refuses the places in this one. The
                // list tells. If it's something else, it lasts, and then the list is asked for less and less often.
                let at = self.refused_until.map_or(now, |until| until.max(now));
                if matches!(problem, Problem::NoShard | Problem::Other(_)) && at < self.next_list {
                    (self.next_list, self.refused_until) = (at, Some(at + self.refused.next()));
                }
                Failing::again(&mut open.failing, problem);
            }
        }
    }

    /// Starts the calls that are due, as far as there is room. A shard is read once all those that it came
    /// from are at their end, so that the records of a key stay in their order. Which those are is known
    /// from the list, and also which of the records that are packed together belong to the shard: so one that
    /// isn't in the list yet has to wait. Returns when the next call is due.
    fn ask(&mut self) -> Option<Instant> {
        if !self.listed {
            return None;
        }
        let mut ready = vec![];
        let to_ask = |open: &Open| open.asked.is_none() && !open.is_read() && open.shard.is_known();
        for (id, open) in self.shards.iter().filter(|(_, open)| to_ask(open)) {
            // Not only its parents: when a batch is read again, one without records counts as read before those that it
            // was made from are.
            let before = self.before(&open.shard);
            if before.iter().all(|before| before.is_read()) {
                let latest = |of: fn(&Position) -> i64| before.iter().map(|before| of(&before.position)).max();
                // If one of them has come and gone while nobody read, nothing is known of what it had.
                let knows_all = open.shard.parents.iter().all(|parent| self.shards.contains_key(parent));
                let until = |of: fn(&Position) -> i64| if knows_all { latest(of) } else { None };
                let after = [
                    latest(|position| position.inserted),
                    until(|position| position.complete_until),
                    until(|position| position.surely_until),
                ];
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
            let held = self.taken.bytes.saturating_add(asked);
            if held > 0 && held.saturating_add(expected) > self.pace.ahead {
                return None;
            }
            if due > Instant::now() {
                return Some(due);
            }
            asked += expected;
            open.asked = Some(expected);
            let position = &mut open.position;
            if std::mem::take(&mut position.waits) {
                // What comes of a shard has insertion times after all of its own, and began when it ended.
                let mine = [&mut position.inserted, &mut position.complete_until, &mut position.surely_until];
                for (mine, after) in mine.into_iter().zip(after) {
                    *mine = after.unwrap_or(*mine).max(*mine);
                }
            }
            let (read_until, last_at, pointer) = (open.settled_until(), open.position.last_at(), open.pointer.take());
            let is_old = self.known().can_have_deleted(read_until, self.clock.now());
            let other = if is_old { self.last_read_before(read_until, &id) } else { None };
            let place = Place { from, read_until, last_at, other };
            let (stream, looks, clock) = (self.stream.clone(), self.looks.clone(), self.clock.clone());
            let call = async move {
                let pointer = match pointer {
                    Some(pointer) => pointer,
                    None => match looks.pointer(&id, &place.from).await {
                        Ok(pointer) => pointer,
                        Err(problem) => return Answer::Records(id, None, Err(problem)),
                    },
                };
                let got = async {
                    let asked_at = clock.now();
                    let read = stream.read(&pointer).await?;
                    let lost = looks.lost(&id, &place).await?;
                    Ok(Got { asked_at, read, lost })
                };
                let got = got.await;
                Answer::Records(id, Some(pointer), got)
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

    /// Of the records that were read last of each shard but `id`, the last one that arrived before `time` (ms).
    fn last_read_before(&self, time: i64, id: &str) -> Option<LastRead> {
        let last = |open: &Open| match &open.position.from {
            From::After(last) => {
                let (shard, sequence_number) = (open.shard.id.clone(), last.clone());
                Some(LastRead { shard, sequence_number, at: open.position.last_at() })
            }
            From::Oldest | From::Time(_) => None,
        };
        let others = self.shards.values().filter(|open| open.shard.id != id);
        others.filter_map(last).filter(|last| last.at <= time).max_by_key(|last| last.at)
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

    /// The shards that `shard` was made from, and so on, as far as they are known.
    pub(super) fn came_from(&self, shard: &str) -> Vec<&str> {
        let before = self.shards.get(shard).map(|open| self.before(&open.shard));
        before.unwrap_or_default().into_iter().map(|open| &*open.shard.id).collect()
    }

    /// Asks for the list of shards. One that was read before and isn't in it can be deleted, or the list is older
    /// than the shard. So the stream is asked for it, if it can be deleted by now.
    fn list(&mut self) {
        self.listing = true;
        let (stream, looks, clock) = (self.stream.clone(), self.looks.clone(), self.clock.clone());
        let known = self.known();
        let read = |(id, open): (&String, &Open)| {
            (!open.is_read()).then(|| (id.clone(), self.place(id), open.position.read_until()))
        };
        let to_read: Vec<_> = self.shards.iter().filter_map(read).collect();
        let listed = async move {
            let shards = stream.shards().await?;
            looks.now().await?;
            let mut gone = BTreeSet::new();
            for (id, from, read_until) in to_read {
                let is_listed = shards.iter().any(|shard| shard.id == id);
                let is_old = known.can_have_deleted(read_until, clock.now());
                if !is_listed && is_old && !looks.is_replaced() && looks.is_gone(&id, &from).await? {
                    gone.insert(id);
                }
            }
            // Another stream doesn't have them either.
            if !gone.is_empty() {
                looks.now().await?;
            }
            Ok(Listed { shards, gone })
        };
        self.calls.push(listed.map(Answer::Shards).boxed());
    }

    /// Adds the shards that aren't known yet, and forgets those that the stream has forgotten.
    fn compare(&mut self, Listed { mut shards, gone }: Listed) {
        self.next_list = Instant::now() + LIST_AGAIN;
        if self.looks.is_replaced() {
            // The other stream isn't to be read from these positions.
            self.listed = false;
            return;
        }
        if shards.is_empty() {
            // A stream always has a shard that is open, so the list is older than the stream.
            self.next_list = Instant::now() + EMPTY;
            return;
        }
        self.listed = true;
        for open in self.shards.values_mut() {
            open.listed = false;
        }
        let is_new = std::mem::take(&mut self.is_new);
        let begun = self.shards.values().map(|open| &open.position).filter(|position| !position.waits);
        let earliest = begun.map(|position| position.complete_until).min().unwrap_or(self.created_at);
        // Those that a shard was made from come before it.
        shards.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        // A list can be older than the one before it, and have shards again that were read, deleted, and forgotten.
        // Those that were made from them are in it, too, and have been read from since. If those still wait, nobody has
        // read it, and it had ended by the time that is known of them.
        let (mut were_read, mut ended_by) = (BTreeSet::new(), BTreeMap::new());
        for shard in shards.iter().rev() {
            let known = self.shards.get(&shard.id).map(|open| &open.position);
            if known.is_some_and(|position| !position.waits) || were_read.contains(&shard.id) {
                were_read.extend(shard.parents.iter().cloned());
            }
            let known = known.map(|position| position.complete_until);
            if let Some(until) = known.into_iter().chain(ended_by.get(&shard.id).copied()).min() {
                for parent in &shard.parents {
                    ended_by.entry(parent.clone()).and_modify(|by| *by = until.min(*by)).or_insert(until);
                }
            }
        }
        for shard in shards {
            if let Some(open) = self.shards.get_mut(&shard.id) {
                open.listed = true;
                if !open.shard.is_known() {
                    open.shard = Arc::new(shard);
                }
                continue;
            }
            if were_read.contains(&shard.id) {
                continue;
            }
            let parents: Option<Vec<_>> = shard.parents.iter().map(|parent| self.shards.get(parent)).collect();
            let parents = parents.and_then(|all| all.iter().map(|parent| parent.position.complete_until).max());
            let complete_until = if let Some(complete_until) = parents {
                // It began when they ended. Until they are read, `ask` moves this on.
                complete_until
            } else if is_new {
                let begins = if let From::Time(time) = self.start { time } else { i64::MIN };
                begins.max(self.created_at)
            } else {
                // Shards before it have come and gone since the last list, and nobody has read them.
                ended_by.get(&shard.id).map_or(earliest, |by| earliest.min(*by))
            };
            let position = Position::new(self.start.clone(), complete_until, self.created_at);
            self.found.insert(shard.id.clone(), position.clone());
            let last = self.again.then(|| position.clone());
            self.shards.insert(shard.id.clone(), Open { last, ..Open::new(shard, true, position) });
        }
        for id in gone {
            self.lose(&id);
        }
        let waiting = self.shards.values().filter(|open| open.position.waits).flat_map(|open| &open.shard.parents);
        let needed: BTreeSet<_> = waiting.cloned().collect();
        let (known, now) = (self.known(), self.clock.now());
        self.shards.retain(|id, Open { listed, position, .. }| {
            *listed || !position.ended || !known.can_have_deleted(position.complete_until, now) || needed.contains(id)
        });
        if self.lacks_shards() {
            self.next_list = Instant::now() + NO_SHARDS;
        }
    }

    /// The stream doesn't have the shard `id` any more. If it wasn't read to its end, there is a gap.
    fn lose(&mut self, id: &str) {
        let known = self.known();
        let Some(open) = self.shards.get_mut(id).filter(|open| !open.is_read()) else { return };
        let read_until = open.settled_until();
        // It can have been closed before the time to begin at. Then nothing is missing.
        let has_begun = !matches!(open.position.from, From::Time(begins) if begins >= read_until);
        let lost = known.whole_after(read_until, self.clock.now());
        let lost = Lost { certain: lost.certain && has_begun, ..lost };
        self.taken.gaps.push(Gap::new(id, lost));
        self.touched.insert(id.into());
        match &open.last {
            Some(last) => open.position = last.clone(),
            None => open.position.ended = true,
        }
        self.taken.shards.insert(id.into(), open.position.clone());
    }

    /// Whether the list has to have shards that it didn't have: one that is still to be read, or those that go on with
    /// the keys of a closed one. It may not have them at once, even if another process has read them already.
    pub(super) fn lacks_shards(&self) -> bool {
        let parents: BTreeSet<_> = self.shards.values().flat_map(|open| &open.shard.parents).collect();
        let lacks = |(id, open): (&String, &Open)| {
            let is_unknown = !open.is_read() && !open.shard.is_known();
            is_unknown || (!self.again && open.position.ended && !parents.contains(id))
        };
        self.shards.iter().any(lacks)
    }

    /// Takes in what the shard `id` had. It can be long ago that it was asked, if the process stood still.
    fn take_in(&mut self, id: &str, Got { asked_at, read, mut lost }: Got) {
        let Some(open) = self.shards.get_mut(id).filter(|open| !open.is_read()) else { return };
        let position = &mut open.position;
        // Whatever is lost arrived before the first record that is there.
        if let (Some(first), Some(last)) = (read.records.first(), lost.last())
            && first.arrived_at < last.times.1
        {
            lost.truncate(1);
            lost[0].times.1 = first.arrived_at.max(lost[0].times.0);
        }
        for lost in lost {
            open.reported_until = lost.times.1;
            self.taken.gaps.push(Gap::new(id, lost));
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
            for until in [&mut position.complete_until, &mut position.surely_until] {
                *until = record.arrived_at.max(*until);
            }
            let arrived = Arrived { shard: open.shard.clone(), record, inserted: position.inserted };
            self.taken.bytes += arrived.size();
            self.taken.records.push(arrived);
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
        if open.position.ended && open.last.is_none() && self.lacks_shards() {
            self.next_list = Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::fake::{FakeStream, Faults};
    use super::super::kept::{Described, Kept};
    use super::super::stream::Description;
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
        Reading::new(stream.clone(), pace, clock.clone(), known(stream, clock), positions, start)
    }

    /// What somebody knows who has never looked before.
    fn known(stream: &FakeStream, clock: &Clock) -> Known {
        let described = Described { stream: stream.describe().unwrap(), between: (clock.now(), clock.now()) };
        Known { kept: Kept::first(&described), stream: described.stream }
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

    /// Its records are in the order of the answers, and not of their times.
    #[tokio::test(start_paused = true)]
    async fn when_the_records_had_arrived() {
        let (stream, clock) = stream(2, 24 * 3_600 * SECOND);
        let now = clock.now();
        for (key, ms) in [("a", 30), ("b", 10), ("c", 90), ("d", 50)] {
            stream.put_at(key, "", now + ms);
        }
        let mut reading = reading(&stream, &clock, &Shards::new());
        until(&mut reading, |reading| reading.taken.records.len() == 4).await;
        let times = reading.take().arrived().map(|(first, last)| [first, last].map(|at| at.timestamp_millis() - now));
        assert_eq!((times, Taken::default().arrived()), (Some([10, 90]), None));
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
        let batch = Pending { id: "b".into(), number: 1, shards: taken.shards.clone(), gaps: vec![] };

        stream.put("a", "later");
        stream.split(&short);
        stream.put("a", "later");
        let again = reading(&stream, &clock, &before).again("s".into(), batch, None).await.unwrap();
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
            until(&mut second, |reading| reading.knows(&child) && reading.listed).await;
            assert_eq!(second.place(&child), From::Oldest, "known: {known}, gone: {gone}");
            until(&mut second, Reading::has_more).await;
            until(&mut second, |reading| !reading.taken.records.is_empty()).await;
            let taken = second.take();
            assert_eq!(data(&taken), [if gone { b"3" } else { b"2" }]);
            // The stream has deleted the record then, and that is told.
            assert_eq!(taken.gaps.iter().any(|gap| gap.shard.as_ref() == Some(&child)), gone, "{:?}", taken.gaps);
        }
    }

    /// The clocks of a stream's machines differ, so the first record of a shard can have an earlier time than the last
    /// one of the shard that it was made from. It counts as the later one all the same.
    #[tokio::test(start_paused = true)]
    async fn the_records_after_a_split_are_the_later_ones() {
        let (stream, clock) = stream(1, 24 * 3_600 * SECOND);
        let (parent, _) = stream.put_at("a", "1", clock.now());
        stream.split(&parent);
        stream.put_at("a", "2", clock.now() - 5);
        let mut reading = reading(&stream, &clock, &Shards::new());
        until(&mut reading, |reading| reading.taken.records.len() == 2).await;
        let taken = reading.take();
        assert_eq!(data(&taken), [b"1", b"2"]);
        assert!(taken.records[0].inserted < taken.records[1].inserted, "{:?}", taken.records);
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
        let batch = Pending { id: "b".into(), number: 1, shards: taken.shards.clone(), gaps: taken.gaps.clone() };
        let again = reading(&stream, &clock, &read).again("s".into(), batch, None).await.unwrap();
        assert_eq!((again.gaps, again.records.len()), (taken.gaps, taken.records.len()));
    }

    /// An insertion time follows that of the record before it. If the stream has deleted that one, the time is an earlier
    /// one when the batch is read again. It is still before those of all later records, so a correction counts.
    #[tokio::test(start_paused = true)]
    async fn a_record_behind_deleted_ones_can_get_an_earlier_time_but_none_after_later_records() {
        let (stream, clock) = stream(1, 240 * SECOND);
        let began = clock.now();
        for (value, arrived_at) in [("1", began + 10), ("2", began), ("3", began + 10)] {
            stream.put_at("a", value, arrived_at);
        }
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| reading.taken.records.len() == 3).await;
        let (before, taken) = (first.found(), first.take());
        let batch = Pending { id: "b".into(), number: 1, shards: taken.shards.clone(), gaps: vec![] };
        // The first two are deleted together by then, and the third one isn't.
        let passed = Duration::from_millis(u64::try_from(clock.now() - began).unwrap());
        tokio::time::sleep(240 * SECOND + Duration::from_millis(5) - passed).await;
        let again = reading(&stream, &clock, &before).again("s".into(), batch, None).await.unwrap();
        assert_eq!((data(&again), again.gaps.len()), (vec![&b"3"[..]], 1), "{:?}", again.gaps);
        let of_the_third = [&again.records[0], &taken.records[2]].map(|arrived| arrived.inserted);
        assert_eq!(of_the_third, [(began + 10) * 1_000, (began + 10) * 1_000 + 2]);

        stream.put_at("a", "4", began + 10);
        let mut next = reading(&stream, &clock, &again.shards);
        until(&mut next, |reading| !reading.taken.records.is_empty()).await;
        assert!(next.taken.records[0].inserted > of_the_third[1], "{:?}", next.taken.records);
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

        async fn has(&self, shard: &str, sequence_number: &str) -> Result<bool, Problem> {
            self.0.has(shard, sequence_number)
        }
    }

    /// What arrives while the answer is on its way isn't read.
    #[tokio::test(start_paused = true)]
    async fn an_answer_says_nothing_about_the_time_after_the_call() {
        let (stream, clock) = stream(1, 240 * SECOND);
        let (pace, slow) = (Pace { every: SECOND, ahead: 40 << 20 }, Arc::new(Slow(stream.clone())));
        let known = known(&stream, &clock);
        let mut reading = Reading::new(slow, pace, clock, known, &Shards::new(), &From::Oldest);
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

    /// A shard was split off and merged with another one while the lists were out of date, and is deleted when a list
    /// has the shard that it is in now. The gap of that one has all that nobody has read, although the other one of the
    /// two was read later.
    #[tokio::test(start_paused = true)]
    async fn the_gap_of_a_shard_that_nobody_saw_begins_where_the_last_list_did() {
        let (stream, clock) = stream(2, 240 * SECOND);
        // The lists always have the first shards.
        stream.set_list_age(90 * SECOND);
        tokio::time::advance(100 * SECOND).await;
        let [left, right] = &stream.open_shards()[..] else { panic!("two shards") };
        let is_in = |shard: &Shard, key: &String| stream.has_key(&shard.id, key);
        let key_of = |shard: &Shard| (0..100).map(|n| format!("key-{n}")).find(|key| is_in(shard, key)).unwrap();
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| reading.shards.values().filter(|open| open.empty_at.is_some()).count() == 2).await;
        stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        stream.split(&left.id);
        let unseen = stream.open_shards().into_iter().find(|shard| {
            let (_, last) = shard.hashes.unwrap();
            last.checked_add(1) == right.hashes.map(|(first, _)| first)
        });
        let unseen = unseen.unwrap();
        tokio::time::advance(20 * SECOND).await;
        let (_, lost) = stream.put(&key_of(&unseen), "lost");
        tokio::time::advance(30 * SECOND).await;
        stream.put(&key_of(right), "1");
        until(&mut first, |reading| reading.shards[&right.id].position.last_at() > lost.arrived_at).await;
        let read = positions(&first);
        assert_eq!(read.len(), 2);

        stream.merge(&unseen.id, &right.id);
        stream.set(1_000, Faults::default());
        tokio::time::sleep(600 * SECOND).await;
        let (merged, _) = stream.put(&key_of(right), "2");
        let mut second = reading(&stream, &clock, &read);
        until(&mut second, |reading| !reading.taken.records.is_empty()).await;
        let gaps = second.take().gaps;
        let is_reported = |gap: &Gap| gap.shard.as_ref() == Some(&merged) && gap.times.0 <= lost.arrived_at;
        assert!(gaps.iter().any(is_reported), "{gaps:?} don't have {lost:?}");
    }

    /// A stream deletes by age in all its shards. So if a record is still there, nothing after it is lost in a shard of
    /// which nothing was read either, however long nobody has looked. If it isn't, the stream can have kept its records
    /// for a shorter time meanwhile.
    #[tokio::test(start_paused = true)]
    async fn a_record_that_is_still_there_answers_for_all_shards() {
        for was_shorter in [false, true] {
            let (stream, clock) = stream(1, 240 * SECOND);
            stream.set_retention(2_400 * SECOND);
            stream.put("a", "1");
            // Nobody asks for that one again by itself, since its shard is read to the end.
            stream.split(&stream.open_shards()[0].id);
            let known = known(&stream, &clock);
            let is_open = |open: &&Open| !open.position.ended && open.empty_at.is_some();
            let empty = |reading: &Reading<_>| reading.shards.values().filter(is_open).count();
            let mut first = reading(&stream, &clock, &Shards::new());
            until(&mut first, |reading| empty(reading) == 2).await;
            tokio::time::sleep(600 * SECOND).await;
            if was_shorter {
                stream.set_retention(240 * SECOND);
                stream.set_retention(2_400 * SECOND);
            }
            let look = Described { stream: stream.describe().unwrap(), between: (clock.now(), clock.now()) };
            let known = Known { kept: known.kept.after(&look), ..known };
            let (pace, start) = (Pace { every: SECOND, ahead: 40 << 20 }, From::Oldest);
            let mut second = Reading::new(stream, pace, clock, known, &positions(&first), &start);
            until(&mut second, |reading| empty(reading) == 2).await;
            let gaps: Vec<_> = second.take().gaps.iter().map(|gap| gap.certain).collect();
            assert_eq!(gaps, if was_shorter { vec![false; 2] } else { vec![] });
        }
    }

    /// A list that is out of date has shards that were read, deleted, and forgotten. Nothing of them is lost.
    #[tokio::test(start_paused = true)]
    async fn an_old_list_does_not_bring_a_shard_back() {
        let (stream, clock) = stream(1, 240 * SECOND);
        stream.set_list_age(90 * SECOND);
        tokio::time::advance(100 * SECOND).await;
        stream.put("a", "1");
        let parent = stream.open_shards()[0].id.clone();
        stream.split(&parent);
        let read_until = |reading: &Reading<_>, time: i64| {
            let open = reading.shards.values().filter(|open| !open.position.ended);
            open.filter(|open| open.position.complete_until >= time).count() == 2
        };
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| read_until(reading, 0)).await;
        tokio::time::advance(200 * SECOND).await;
        until(&mut first, |reading| read_until(reading, clock.now() - 5_000)).await;
        tokio::time::advance(100 * SECOND).await;
        let mut read = positions(&first);
        assert!(read.remove(&parent).unwrap().ended);

        stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        assert!(FakeStream::shards(&stream).unwrap().iter().any(|shard| shard.id == parent));
        let mut second = reading(&stream, &clock, &read);
        until(&mut second, |reading| reading.listed && read_until(reading, clock.now() - 5_000)).await;
        assert_eq!((second.knows(&parent), second.take().gaps), (false, vec![]));
    }

    /// Such a list can also have a shard that was deleted before anybody looked. What was made of it was found, and
    /// still has to be read, while another one was read further. It isn't said to begin after records that it had.
    #[tokio::test(start_paused = true)]
    async fn a_shard_that_only_an_old_list_has_was_before_those_made_of_it() {
        let (stream, clock) = stream(2, 240 * SECOND);
        stream.set_list_age(90 * SECOND);
        let start = From::Time(clock.now() + 50_000);
        tokio::time::advance(100 * SECOND).await;
        let (old, lost) = stream.put("a", "lost");
        stream.split(&old);
        tokio::time::advance(245 * SECOND).await;
        let mut first = reading_from(&stream, &clock, &Shards::new(), &start);
        until(&mut first, |reading| reading.listed).await;
        let mut found = positions(&first);
        assert_eq!((found.len(), found.contains_key(&old)), (3, false));
        until(&mut first, |reading| reading.shards.values().filter(|open| open.empty_at.is_some()).count() == 3).await;
        let (other, _) = found.pop_first().filter(|(id, _)| first.before(&first.shards[id].shard).is_empty()).unwrap();
        found.insert(other.clone(), positions(&first)[&other].clone());

        stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        let mut second = reading_from(&stream, &clock, &found, &start);
        until(&mut second, |reading| reading.listed).await;
        assert!(second.knows(&old));
        stream.set(1_000, Faults::default());
        until(&mut second, |reading| reading.shards.values().filter(|open| open.empty_at.is_some()).count() == 3).await;
        let gaps = second.take().gaps;
        let is_reported = |gap: &Gap| gap.shard.as_ref() == Some(&old) && gap.times.0 <= lost.arrived_at;
        assert!(gaps.iter().any(is_reported), "{gaps:?}");
    }

    /// What a stream can have deleted of a shard was reported, and then the whole shard is deleted. That is no news,
    /// and nothing is lost for certain by it.
    #[tokio::test(start_paused = true)]
    async fn a_shard_that_is_deleted_after_its_loss_was_reported_is_no_other_loss() {
        let (stream, clock) = stream(1, 240 * SECOND);
        stream.set_retention(2_400 * SECOND);
        let (began, known) = (clock.now(), known(&stream, &clock));
        let mut first = reading(&stream, &clock, &Shards::new());
        until(&mut first, |reading| reading.shards.values().any(|open| open.empty_at.is_some())).await;
        tokio::time::advance(880 * SECOND).await;
        let (old, _) = stream.put("a", "1");
        tokio::time::advance(20 * SECOND).await;
        stream.split(&old);
        tokio::time::advance(200 * SECOND).await;
        stream.set_retention(240 * SECOND);
        stream.set_retention(600 * SECOND);
        tokio::time::advance(200 * SECOND).await;
        let now = clock.now();
        let look = Described { stream: stream.describe().unwrap(), between: (now, now) };
        let known = Known { kept: known.kept.after(&look), stream: look.stream };
        // The answers are empty, so nobody knows that the first record is still there.
        stream.set(1_000, Faults { empty: 1.0, ..Faults::default() });
        let pace = Pace { every: SECOND, ahead: 40 << 20 };
        let mut second = Reading::new(stream.clone(), pace, clock.clone(), known, &positions(&first), &From::Oldest);
        for seconds in [50, 100, 150, 202] {
            until(&mut second, |_| clock.now() >= now + seconds * 1_000).await;
        }
        second.shards.get_mut(&old).unwrap().pointer = None;
        until(&mut second, |reading| reading.shards.get(&old).is_none_or(|open| open.position.ended)).await;
        let gaps = second.take().gaps.into_iter().filter(|gap| gap.shard.as_ref() == Some(&old));
        let gaps: Vec<_> = gaps.map(|gap| (gap.times.0 - began, gap.times.1 - began, gap.certain)).collect();
        assert_eq!(gaps.iter().map(|gap| gap.2).collect::<Vec<_>>(), [true, false], "{gaps:?}");
    }

    /// The first process begins at a time at which a shard was closed already, or not: nobody has seen it. By the time
    /// that it is its turn, the stream has deleted it.
    #[tokio::test(start_paused = true)]
    async fn a_shard_that_was_deleted_unread_may_have_nothing_to_lose() {
        let (stream, clock) = stream(1, 240 * SECOND);
        let begins = clock.now() + 100_000;
        let old = stream.open_shards()[0].id.clone();
        tokio::time::advance(50 * SECOND).await;
        stream.split(&old);
        tokio::time::advance(60 * SECOND).await;
        let mut first = reading_from(&stream, &clock, &Shards::new(), &From::Time(begins));
        until(&mut first, |reading| reading.listed).await;
        let found = positions(&first);
        assert_eq!((found.len(), found[&old].ended), (3, false));
        tokio::time::sleep(600 * SECOND).await;

        let mut second = reading_from(&stream, &clock, &found, &From::Time(begins));
        until(&mut second, |reading| reading.shards.values().filter(|open| open.empty_at.is_some()).count() == 2).await;
        let gaps = second.take().gaps;
        assert!(gaps.iter().all(|gap| gap.times.0 >= begins - 10_000), "{gaps:?}");
        let of = |id: &str| {
            gaps.iter().filter(|gap| gap.shard.as_deref() == Some(id)).map(|gap| gap.certain).collect::<Vec<_>>()
        };
        assert_eq!((of(&old), gaps.len()), (vec![false], 3), "{gaps:?}");
    }

    /// Nobody reads for a while, and the stream is told a shorter time and a longer one meanwhile. What it had deleted
    /// for certain and what it can have deleted are one gap, which ends with the first record that is there. If an
    /// answer comes without that record, both are reported as they are, and not once more with the next answer.
    #[tokio::test(start_paused = true)]
    async fn a_loss_is_reported_once() {
        for is_empty in [false, true] {
            let (stream, clock) = stream(1, 240 * SECOND);
            stream.set_retention(2_400 * SECOND);
            let (began, known) = (clock.now(), known(&stream, &clock));
            let mut first = reading(&stream, &clock, &Shards::new());
            until(&mut first, |reading| reading.shards.values().any(|open| open.empty_at.is_some())).await;
            tokio::time::advance(100 * SECOND).await;
            stream.put("a", "lost");
            tokio::time::advance(700 * SECOND).await;
            let (shard, there) = stream.put("a", "there");
            tokio::time::advance(200 * SECOND).await;
            stream.set_retention(240 * SECOND);
            stream.set_retention(600 * SECOND);
            tokio::time::advance(200 * SECOND).await;
            let now = clock.now();
            let look = Described { stream: stream.describe().unwrap(), between: (now, now) };
            let known = Known { kept: known.kept.after(&look), stream: look.stream };
            stream.set(1_000, Faults { empty: if is_empty { 1.0 } else { 0.0 }, ..Faults::default() });
            let pace = Pace { every: SECOND, ahead: 40 << 20 };
            let mut second = Reading::new(stream.clone(), pace, clock, known, &positions(&first), &From::Oldest);
            until(&mut second, Reading::has_more).await;
            stream.set(1_000, Faults::default());
            until(&mut second, |reading| !reading.taken.records.is_empty()).await;
            let gap = |from, until, certain| Gap { shard: Some(shard.clone()), times: (from, until), certain };
            let expected = if is_empty {
                let (certain, perhaps) = (now - 590_000, now - 230_000);
                vec![gap(began, certain, true), gap(certain, perhaps, false)]
            } else {
                vec![gap(began, there.arrived_at, true)]
            };
            assert_eq!(second.take().gaps, expected);
        }
    }

    /// The stream is deleted and created again right before the first record is asked for. The other stream has a place
    /// for any time. Its records aren't taken for ones of the first one, also not when a batch is read again.
    #[tokio::test(start_paused = true)]
    async fn another_stream_is_not_read_as_this_one() {
        for start in [From::Oldest, From::Time(1_767_225_600_000)] {
            let (stream, clock) = stream(2, 24 * 3_600 * SECOND);
            let mut first = reading_from(&stream, &clock, &Shards::new(), &start);
            until(&mut first, |reading| reading.listed).await;
            let batch = Pending { id: "1".into(), number: 1, shards: positions(&first), gaps: vec![] };
            let mut second = reading(&stream, &clock, &batch.shards);
            until(&mut second, |reading| reading.listed).await;
            tokio::time::advance(SECOND).await;
            stream.replace();
            (0..9).for_each(|n| drop(stream.put(&format!("key-{n}"), "of the other one")));
            until(&mut first, |reading| reading.looks.is_replaced()).await;
            for _ in 0..20 {
                first.read().await;
            }
            assert!(!first.has_more() && first.positions().all(|(_, position, _)| position.from == start));
            let mut last = batch.clone();
            last.shards.values_mut().for_each(|position| position.from = From::After("98".into()));
            assert!(matches!(second.again("s".into(), last, None).await, Err(Gone::Replaced)));
        }
    }

    /// A shard can't be read for hours, or the whole stream is gone. The list, which could say why, is asked for at
    /// once, and then less and less often.
    #[tokio::test(start_paused = true)]
    async fn the_list_is_not_asked_for_all_the_time() {
        for is_deleted in [false, true] {
            let (stream, clock) = stream(24, 24 * 3_600 * SECOND);
            let mut reading = reading(&stream, &clock, &Shards::new());
            let empty = |reading: &Reading<_>| reading.shards.values().filter(|open| open.empty_at.is_some()).count();
            until(&mut reading, |reading| empty(reading) == 24).await;
            let before = stream.lists();
            let (shard, _) = stream.put("a", "1");
            if is_deleted {
                stream.delete();
            } else {
                stream.refuse(Some(&shard));
                // The pointers that it has go on.
                reading.shards.get_mut(&shard).unwrap().pointer = None;
            }
            until(&mut reading, |_| stream.lists() > before).await;
            let all = async {
                loop {
                    reading.read().await;
                }
            };
            assert!(tokio::time::timeout(3_600 * SECOND, all).await.is_err());
            let lists = stream.lists() - before;
            assert!((100..300).contains(&lists), "deleted: {is_deleted}: {lists}");
        }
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
        until(&mut third, |reading| reading.listed).await;
        let gaps = third.take().gaps;
        let gap = gaps.iter().find(|gap| gap.shard.as_ref() == Some(&child)).unwrap();
        assert!((gap.times.0..=gap.times.1).contains(&lost.arrived_at), "{gaps:?} don't have {lost:?}");
    }
}
