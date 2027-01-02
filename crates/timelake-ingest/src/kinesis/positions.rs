//! Which process reads a stream, and how far it was read. Both are in numbered files next to the table,
//! so that a process needs no disk of its own, and no other service.
//!
//! The process that wrote the newest file reads. Before a batch goes to the table, a file names it, with
//! where its records end. Whoever takes over sends the same records under the same id again, which writes
//! nothing if they are in the table:
//!
//! ```text
//! file: done up to a, batch b goes to c → batch b in the table → file: done up to c, batch d …
//! ```
//!
//! The batches of an input are numbered in the order in which they reach the table.
//!
//! The one that reads writes a file at least three times in `takeover_after`. Others only look, and take
//! over when they have seen no new file for that long. Nobody compares the clocks of two processes.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use object_store::{Error, Result};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::kept::{CLOCKS_DIFFER, Described, Kept};
use super::reading::Gap;
use super::stream::millis;
use crate::numbered::{Numbered, Version};

/// The version of the file's format.
const FORMAT: u32 = 1;
/// How long until something new is written if there is no batch to write it with, or twice as long if the next batch
/// is due by then, and how often a process looks for a file by which the other gives up, if `takeover_after` doesn't
/// say.
const SOON: Duration = Duration::from_secs(10);
/// How often a file is written if nothing is new and nobody waits for one. How far a shard without
/// records was read is known by it, too.
const SELDOM: Duration = Duration::from_secs(3600);

/// How much later than its oldest record a stream is read from: it deletes that one while the process
/// begins.
const BEGIN: Duration = Duration::from_secs(60);

/// How far each shard was read, by its id.
pub(super) type Shards = BTreeMap<String, Position>;

/// Where to go on in a shard.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Position {
    pub from: From,
    /// The insertion time (µs) of the last record that was read. Those of the next ones are later,
    /// whoever reads them and whenever.
    pub inserted: i64,
    /// Whatever arrived before this time (ms) was read. The clock of a machine can say so, which isn't the stream's.
    pub complete_until: i64,
    /// Until when that is so by the times that the stream gives its records.
    pub surely_until: i64,
    /// The shard was split or merged, and is read to its end.
    pub ended: bool,
    /// Nothing was asked of it yet. It goes on where those end that it was made from, also with the times
    /// above, of which these are only the least.
    pub waits: bool,
}

/// The place of the next record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum From {
    /// The oldest record that the stream still has.
    Oldest,
    /// The first one that arrived at this time (ms) or later. This is a place, and says nothing about the records
    /// behind it: the stream's times are approximate, and don't always rise from one record to the next.
    Time(i64),
    /// The one after this sequence number.
    After(String),
}

impl Position {
    /// A shard of which nothing was read, in a stream that was made at `created_at` (ms). Whatever arrived before
    /// `complete_until` isn't missed.
    pub(super) fn new(from: From, complete_until: i64, created_at: i64) -> Self {
        let surely_until = if let From::Time(time) = from { time } else { created_at };
        Self { from, inserted: 0, complete_until, surely_until, ended: false, waits: true }
    }

    /// When the last record that was read had arrived (ms), if there was one.
    pub(super) fn last_at(&self) -> i64 {
        self.inserted / 1_000
    }

    /// The time (ms) up to which it was read whatever the clocks say.
    pub(super) fn read_until(&self) -> i64 {
        self.complete_until.saturating_sub(millis(CLOCKS_DIFFER)).max(self.surely_until)
    }
}

/// What the table knows a batch by: the id for some time, and the number for good.
#[derive(Clone, Debug)]
pub(super) struct Name {
    pub id: String,
    pub number: u64,
}

/// A batch on its way to the table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Pending {
    pub id: String,
    /// One more than that of the batch before it.
    pub number: u64,
    /// The positions after it, of the shards that were read for it.
    pub shards: Shards,
    /// What was found missing. The positions don't tell.
    pub gaps: Vec<Gap>,
}

/// How far a stream is in the table, and what comes next.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct State {
    /// What is in the table. Empty if nobody has read the stream.
    pub shards: Shards,
    pub kept: Kept,
    /// The number of the last batch: `batch`, if there is one. The next one gets one more. No other batch of this
    /// input has it, since only one process can write the file that gives it.
    pub batches: u64,
    /// The batch on its way to the table.
    pub batch: Option<Pending>,
    /// Whether a shard was read to its end, and those that go on with its keys weren't found yet.
    pub lacks_shards: bool,
}

impl State {
    /// Of a stream that nobody has read.
    fn new(kept: Kept) -> Self {
        Self { shards: Shards::new(), kept, batches: 0, batch: None, lacks_shards: false }
    }

    /// An id and a number for the next batch.
    pub(super) fn name(&mut self) -> Name {
        self.batches += 1;
        Name { id: format!("{}-{}", self.batches, uuid::Uuid::new_v4()), number: self.batches }
    }
}

/// What a file says.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct File {
    format: u32,
    /// The id of the stream, since the input can be given another one.
    stream: String,
    /// When that was made (ms). What it got since then is lost with it if nobody has read any of its shards.
    made_at: i64,
    /// The process that reads. `None` if it has given up.
    reader: Option<String>,
    /// Where the shards began that were there when the stream was read for the first time.
    start: From,
    state: State,
}

impl File {
    /// The first file of the stream that was made after this one. It is read from the same time on as this one was, so
    /// all of it, unless it was made before that. The batches go to the same table, so their numbers go on. The first
    /// one has no records, and says what is missing for good: that is also the batch on its way, which can't be read
    /// again, whether it has reached the table or not.
    fn next(self, described: &Described) -> Self {
        let (made_at, kept) = (described.stream.created_at, Kept::of_the_next(described));
        let State { shards, batches, batch, lacks_shards, .. } = self.state;
        let mut state = State { batches, ..State::new(kept) };
        let (begins, start) = match self.start {
            From::Time(begins) if begins > made_at => (begins, self.start),
            From::Time(begins) => (begins, From::Oldest),
            _ => (self.made_at, From::Oldest),
        };
        let unread = shards.values().filter(|position| lacks_shards || !position.ended);
        let from = unread.map(Position::read_until).min().unwrap_or(begins);
        if from < made_at {
            let mut gaps = batch.map_or_default(|batch| batch.gaps);
            gaps.push(Gap::whole(from, made_at));
            let Name { id, number } = state.name();
            state.batch = Some(Pending { id, number, shards: Shards::new(), gaps });
        }
        Self { stream: described.stream.id.clone(), made_at, reader: None, start, state, ..self }
    }
}

/// The part of a file that every version of the format has.
#[derive(Deserialize)]
struct Format {
    format: u32,
}

/// The time of day (ms), which also goes on while the machine sleeps.
#[derive(Clone)]
pub(super) struct Clock(pub Arc<dyn Fn() -> i64 + Send + Sync>);

impl fmt::Debug for Clock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Clock")
    }
}

impl Clock {
    pub(super) fn system() -> Self {
        Self(Arc::new(|| chrono::Utc::now().timestamp_millis()))
    }

    pub(super) fn now(&self) -> i64 {
        (self.0)()
    }
}

/// A moment by both clocks.
#[derive(Clone, Copy, Debug)]
struct Moment {
    instant: Instant,
    time: i64,
}

impl Moment {
    fn now(clock: &Clock) -> Self {
        Self { instant: Instant::now(), time: clock.now() }
    }

    /// The longer time that one of the clocks has counted: one can stand still while the machine sleeps,
    /// and the other can be set back.
    fn elapsed(&self, clock: &Clock) -> Duration {
        let by_time = u64::try_from(clock.now().saturating_sub(self.time)).unwrap_or(0);
        self.instant.elapsed().max(Duration::from_millis(by_time))
    }
}

/// The files of one input.
#[derive(Debug)]
pub(super) struct Journal {
    files: Numbered,
    /// Where to begin if nobody has read the stream.
    start: From,
    /// Names this process, for as long as it runs.
    me: String,
    /// `takeover_after`, or `None` for `never`.
    takeover_after: Option<Duration>,
    clock: Clock,
}

/// What the process that reads has written last.
#[derive(Clone, Debug)]
pub(super) struct Held {
    version: Version,
    file: File,
    written: Moment,
    /// Whether this process had written the file before, too.
    goes_on: bool,
}

impl Held {
    pub(super) fn start(&self) -> &From {
        &self.file.start
    }

    pub(super) fn state(&self) -> &State {
        &self.file.state
    }

    /// Whether this process has read the stream before, and no other one since then.
    pub(super) fn goes_on(&self) -> bool {
        self.goes_on
    }
}

/// What a process that waits has seen of the files.
#[derive(Debug, Default)]
pub(super) struct Seen {
    /// The newest one, and since when.
    newest: Option<(Version, Instant, Option<File>)>,
    /// Whether it has looked at all.
    looked: bool,
}

/// What a look at the files says.
#[derive(Debug)]
pub(super) enum Look {
    Mine(Box<Held>),
    /// Somebody else reads. Look again then.
    Wait(Duration),
}

impl Journal {
    pub(super) fn new(files: Numbered, start: From, takeover_after: Option<Duration>, clock: Clock) -> Self {
        let me = uuid::Uuid::new_v4().to_string();
        Self { files, start, me, takeover_after, clock }
    }

    pub(super) fn takeover_after(&self) -> Option<Duration> {
        self.takeover_after
    }

    /// The newest file.
    pub(super) async fn newest(&self) -> Result<Version> {
        self.files.newest().await
    }

    /// Takes over if nobody reads the stream that is `described`. It was asked after `version` was the newest file, so
    /// that what it says is newer than what the file says of it.
    pub(super) async fn look(&self, version: Version, described: &Described, seen: &mut Seen) -> Result<Look> {
        let (version, since, file) = match seen.newest.take() {
            Some(known) if known.0.is(&version) => known,
            _ => {
                let file = self.read(&version).await?;
                // Not before the file is read: the time may be too short, but never too long.
                (version, Instant::now(), file)
            }
        };
        let first = !std::mem::replace(&mut seen.looked, true);
        let silent = self.takeover_after.map_or(first, |limit| since.elapsed() >= limit);
        let free = |file: &File| file.reader.as_ref().is_none_or(|reader| *reader == self.me);
        if silent || file.as_ref().is_none_or(free) {
            let goes_on = file.as_ref().is_some_and(|file| file.reader.as_ref() == Some(&self.me));
            let mut file = match file {
                Some(file) if file.stream == described.stream.id => file,
                Some(before) => before.next(described),
                None => self.first(described, Kept::first(described)),
            };
            file.state.kept = file.state.kept.after(described);
            return Ok(match self.write(version, File { reader: Some(self.me.clone()), ..file }).await? {
                Some(held) => Look::Mine(Box::new(Held { goes_on, ..held })),
                // Somebody else was faster.
                None => Look::Wait(Duration::ZERO),
            });
        }
        seen.newest = Some((version, since, file));
        Ok(Look::Wait(self.takeover_after.map_or(SOON, |limit| limit / 3)))
    }

    /// The first file of an input. It begins at a time if the stream has deleted records, so that those are missed that
    /// it deletes from now on.
    fn first(&self, Described { stream, .. }: &Described, kept: Kept) -> File {
        let from = kept.since.saturating_add(millis(BEGIN));
        let is_late = self.start == From::Oldest && from > stream.created_at;
        let start = if is_late { From::Time(from) } else { self.start.clone() };
        let (made_at, state) = (stream.created_at, State::new(kept));
        File { format: FORMAT, stream: stream.id.clone(), made_at, reader: None, start, state }
    }

    /// The file `version`, if it is there.
    async fn read(&self, version: &Version) -> Result<Option<File>> {
        let Some(bytes) = self.files.read(version).await? else { return Ok(None) };
        let unreadable = |why: String| {
            let why = format!("{} can't be read: {why}", self.files.path(version));
            Error::Generic { store: "positions", source: why.into() }
        };
        let Format { format } = serde_json::from_slice(&bytes).map_err(|e| unreadable(e.to_string()))?;
        if format != FORMAT {
            return Err(unreadable(format!(
                "its format is {format}, and this version of timelake-ingest knows {FORMAT}"
            )));
        }
        serde_json::from_slice(&bytes).map(Some).map_err(|e| unreadable(e.to_string()))
    }

    async fn write(&self, version: Version, file: File) -> Result<Option<Held>> {
        let written = Moment::now(&self.clock);
        let bytes = serde_json::to_vec(&file).map_err(|e| Error::Generic { store: "positions", source: e.into() })?;
        let version = self.files.write(version, bytes.into()).await?;
        Ok(version.map(|version| Held { version, file, written, goes_on: true }))
    }

    /// Says how far the table has the stream now, and which batch comes next. `None` if another process
    /// has taken over: then this one hasn't said anything.
    pub(super) async fn store(&self, held: &Held, state: State) -> Result<Option<Held>> {
        self.write(held.version.clone(), File { state, ..held.file.clone() }).await
    }

    /// Says how far the table has the stream, and lets another process take over at once.
    pub(super) async fn give_up(&self, held: &Held, state: State) -> Result<()> {
        self.write(held.version.clone(), File { state, reader: None, ..held.file.clone() }).await.map(drop)
    }

    /// How long until the next file has to be written, so that nobody takes over, and so that something
    /// `new` isn't lost. Each batch has a file, too, and the next one is due after `max_age`. So this waits a little
    /// longer than that, if there is time.
    pub(super) fn renew_in(&self, held: &Held, new: bool, max_age: Duration) -> Duration {
        let after_a_batch = max_age + max_age / 2;
        let limit = match self.takeover_after {
            Some(limit) => after_a_batch.clamp(limit / 3, limit / 2),
            None if new => after_a_batch.clamp(SOON, 2 * SOON),
            None => SELDOM,
        };
        limit.saturating_sub(held.written.elapsed(&self.clock))
    }

    /// Whether this process still reads the stream. It asks the store only if another one can have taken
    /// over since the last file.
    pub(super) async fn still_reads(&self, held: &Held) -> Result<bool> {
        let is_recent = |moment: &Moment| self.takeover_after.is_none_or(|limit| moment.elapsed(&self.clock) < limit);
        if self.takeover_after.is_some() && is_recent(&held.written) {
            return Ok(true);
        }
        loop {
            let asked = Moment::now(&self.clock);
            let newest = self.files.newest().await?;
            // It can be one that this process is about to know of.
            let reads = newest.is(&held.version)
                || self.read(&newest).await?.is_some_and(|file| file.reader.as_ref() == Some(&self.me));
            // An answer is old, too, if the process stood still while it waited for it.
            if !reads || is_recent(&asked) {
                return Ok(reads);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::super::stream::Description;
    use super::*;

    const TAKEOVER: Duration = Duration::from_secs(30);

    fn journal(objects: &Arc<InMemory>) -> Journal {
        let began = Instant::now();
        let clock = Clock(Arc::new(move || millis(began.elapsed())));
        let files = Numbered::new(objects.clone(), object_store::path::Path::from("positions"), "json");
        Journal::new(files, From::Oldest, Some(TAKEOVER), clock)
    }

    async fn look(journal: &Journal, stream: &str, seen: &mut Seen) -> Look {
        let day = Duration::from_hours(24);
        let created_at = if stream == "s" { 0 } else { 100_000 };
        let stream = Description { id: stream.into(), created_at, retention: day, shortest_retention: day };
        let now = journal.clock.now();
        let version = journal.newest().await.unwrap();
        journal.look(version, &Described { stream, between: (now, now) }, seen).await.unwrap()
    }

    /// Until it takes over.
    async fn waits(journal: &Journal, stream: &str) -> Held {
        let mut seen = Seen::default();
        loop {
            match look(journal, stream, &mut seen).await {
                Look::Mine(held) => return *held,
                Look::Wait(time) => tokio::time::sleep(time).await,
            }
        }
    }

    /// A process that stood still asks whether it still reads. If another one has taken over, it doesn't.
    #[tokio::test(start_paused = true)]
    async fn a_process_knows_that_another_one_has_taken_over() {
        let objects = Arc::new(InMemory::new());
        let (first, second) = (journal(&objects), journal(&objects));
        let held = waits(&first, "s").await;
        assert!(first.still_reads(&held).await.unwrap());
        tokio::time::advance(2 * TAKEOVER).await;
        assert!(first.still_reads(&held).await.unwrap());
        let by_second = waits(&second, "s").await;
        assert!(!first.still_reads(&held).await.unwrap() && second.still_reads(&by_second).await.unwrap());
        assert!(first.store(&held, held.state().clone()).await.unwrap().is_none());
    }

    /// The positions in a stream mean nothing in another one that has its name now. Its batches go to the same table,
    /// so their numbers go on, also after one that isn't known to be there.
    #[tokio::test(start_paused = true)]
    async fn another_stream_begins_anew_and_goes_on_with_the_numbers() {
        let objects = Arc::new(InMemory::new());
        let (first, second) = (journal(&objects), journal(&objects));
        let held = waits(&first, "s").await;
        let position = Position::new(From::After("7".into()), 50_000, 0);
        let shards = Shards::from([("shard".into(), position)]);
        let gaps = vec![Gap::whole(10_000, 20_000)];
        let batch = Pending { id: "8".into(), number: 8, shards: shards.clone(), gaps: gaps.clone() };
        let state = State { shards, batches: 8, batch: Some(batch), ..held.state().clone() };
        first.give_up(&held, state.clone()).await.unwrap();
        assert_eq!(waits(&first, "s").await.state().shards, state.shards);
        // Nobody can read the batch again that was on its way, and what comes before it may not be in the table, nor
        // what the batch says is missing.
        let state = waits(&second, "s again").await.file.state;
        assert_eq!((state.shards, state.batches), (Shards::new(), 9));
        let batch = state.batch.unwrap();
        let gaps = [gaps, vec![Gap::whole(40_000, 100_000)]].concat();
        assert_eq!((batch.number, batch.shards, batch.gaps), (9, Shards::new(), gaps));
    }
}
