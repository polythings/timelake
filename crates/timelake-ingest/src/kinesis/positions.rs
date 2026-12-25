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
//! The one that reads writes a file at least three times in `takeover_after`. Others only look, and take
//! over when they have seen no new file for that long. Nobody compares the clocks of two processes.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use object_store::{Error, Result};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::reading::Gap;
use super::stream::{Description, millis};
use crate::numbered::{Numbered, Version};

/// The version of the file's format.
const FORMAT: u32 = 1;
/// How long until something new is written if there is no batch to write it with, and how often a process
/// looks for a file by which the other gives up, if `takeover_after` doesn't say.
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
    /// Whatever arrived before this time (ms) was read.
    pub complete_until: i64,
    /// The shard was split or merged, and is read to its end.
    pub ended: bool,
    /// Nothing was asked of it yet. It goes on where those end that it was made from, also with `inserted`
    /// and `complete_until`, of which this is only the least.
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
    /// A shard of which nothing was read. Whatever arrived before `complete_until` isn't missed.
    pub(super) fn new(from: From, complete_until: i64) -> Self {
        Self { from, inserted: 0, complete_until, ended: false, waits: true }
    }
}

/// A batch on its way to the table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Pending {
    pub id: String,
    /// The positions after it, of the shards that were read for it.
    pub shards: Shards,
    /// What was found missing. The positions don't tell.
    pub gaps: Vec<Gap>,
}

/// What a file says.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct File {
    format: u32,
    /// The id of the table, since another one can get its name and its folder.
    table: String,
    /// The id of the stream, since the input can be given another one.
    stream: String,
    /// The process that reads. `None` if it has given up.
    reader: Option<String>,
    /// Where the shards began that were there when the stream was read for the first time.
    start: From,
    /// What is in the table.
    shards: Shards,
    batch: Option<Pending>,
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
    table: String,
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
}

impl Held {
    pub(super) fn start(&self) -> &From {
        &self.file.start
    }

    /// How far the table has the stream. Empty if nobody has read it.
    pub(super) fn shards(&self) -> &Shards {
        &self.file.shards
    }

    pub(super) fn batch(&self) -> Option<&Pending> {
        self.file.batch.as_ref()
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
    pub(super) fn new(
        files: Numbered,
        table: String,
        start: From,
        takeover_after: Option<Duration>,
        clock: Clock,
    ) -> Self {
        let me = uuid::Uuid::new_v4().to_string();
        Self { files, table, start, me, takeover_after, clock }
    }

    /// Takes over if nobody reads `stream`.
    pub(super) async fn look(&self, stream: &Description, seen: &mut Seen) -> Result<Look> {
        let version = self.files.newest().await?;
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
            let known = file.filter(|file| file.table == self.table && file.stream == stream.id);
            let file = known.unwrap_or_else(|| File {
                format: FORMAT,
                table: self.table.clone(),
                stream: stream.id.clone(),
                reader: None,
                start: self.begins(stream),
                shards: Shards::new(),
                batch: None,
            });
            return Ok(match self.write(version, File { reader: Some(self.me.clone()), ..file }).await? {
                Some(held) => Look::Mine(Box::new(held)),
                // Somebody else was faster.
                None => Look::Wait(Duration::ZERO),
            });
        }
        seen.newest = Some((version, since, file));
        Ok(Look::Wait(self.takeover_after.map_or(SOON, |limit| limit / 3)))
    }

    /// Where to begin in `stream`. It is a time if the stream has deleted records, so that those are
    /// missed that it deletes from now on.
    fn begins(&self, stream: &Description) -> From {
        let from = stream.kept_since(&self.clock).saturating_add(millis(BEGIN));
        if self.start == From::Oldest && from > stream.created_at { From::Time(from) } else { self.start.clone() }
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
        Ok(version.map(|version| Held { version, file, written }))
    }

    /// Says how far the table has the stream now, and which batch comes next. `None` if another process
    /// has taken over: then this one hasn't said anything.
    pub(super) async fn store(&self, held: &Held, shards: Shards, batch: Option<Pending>) -> Result<Option<Held>> {
        self.write(held.version.clone(), File { shards, batch, ..held.file.clone() }).await
    }

    /// Says how far the table has the stream, and lets another process take over at once.
    pub(super) async fn give_up(&self, held: &Held, shards: Shards, batch: Option<Pending>) -> Result<()> {
        self.write(held.version.clone(), File { shards, batch, reader: None, ..held.file.clone() }).await.map(drop)
    }

    /// How long until the next file has to be written, so that nobody takes over, and so that something
    /// `new` isn't lost.
    pub(super) fn renew_in(&self, held: &Held, new: bool) -> Duration {
        let limit = self.takeover_after.map_or(if new { SOON } else { SELDOM }, |limit| limit / 3);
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
