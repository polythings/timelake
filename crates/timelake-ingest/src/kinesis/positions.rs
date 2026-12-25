//! Which process reads a stream, and how far it was read. Both are in numbered files next to the table,
//! so that a process needs no disk of its own, and no other service.
//!
//! The process that wrote the newest file reads. Before a batch goes to the table, a file names it, with
//! where its records begin and end. Whoever takes over sends the same records under the same id again,
//! which writes nothing if they are in the table:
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

use object_store::Result;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::numbered::{Numbered, Version};

/// The version of the file's format.
const FORMAT: u32 = 1;
/// How often a process looks for a file by which the other gives up, or writes one, if nobody takes over
/// because of silence.
const LOOK_AGAIN: Duration = Duration::from_secs(10);
/// How often a file is written if nobody waits for one: how far a shard without records was read is
/// known by it, too.
const SELDOM: Duration = Duration::from_secs(3600);

/// How far each shard was read, by its id.
pub(super) type Shards = BTreeMap<String, Position>;

/// Where to go on in a shard.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Position {
    pub from: From,
    /// The insertion time (µs) of the last record that was read. Those of the next ones are later,
    /// whoever reads them and whenever.
    pub inserted: i64,
    /// Whatever arrived before this time (ms) was read. `None` if nobody can tell yet.
    pub complete_until: Option<i64>,
    /// The shard was split or merged, and is read to its end.
    pub ended: bool,
}

/// The place of the next record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum From {
    /// The oldest record that the stream still has.
    Oldest,
    /// The first one that arrived at this time (ms) or later.
    Time(i64),
    /// The one after this sequence number.
    After(String),
}

impl Position {
    pub(super) fn new(from: From) -> Self {
        Self { from, inserted: 0, complete_until: None, ended: false }
    }
}

/// A batch on its way to the table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Pending {
    pub id: String,
    /// The positions after it, of the shards that have records in it.
    pub shards: Shards,
}

/// What a file says.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct File {
    format: u32,
    /// The id of the table, since another one can get its name and its folder.
    table: String,
    stream: String,
    /// The process that reads. `None` if it has given up.
    reader: Option<String>,
    /// Where the shards began that were there when the stream was read for the first time.
    start: From,
    /// What is in the table.
    shards: Shards,
    batch: Option<Pending>,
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
    stream: String,
    /// Where to begin if nobody has read the stream.
    start: From,
    /// Names this process, for as long as it runs.
    me: String,
    /// `takeover_after`, or `None` for `never`.
    takeover_after: Option<Duration>,
    clock: Clock,
    /// Whether this process has looked before.
    looked: bool,
}

/// What the process that reads has written last.
#[derive(Debug)]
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

/// What a look at the files says.
enum Look {
    Mine(Held),
    /// Somebody else reads. Look again then.
    Wait(Duration),
}

/// The newest file that a process has seen, and since when.
#[derive(Debug, Default)]
pub(super) struct Seen(Option<(Version, Instant, Option<File>)>);

impl Journal {
    pub(super) fn new(
        files: Numbered,
        table: String,
        stream: String,
        start: From,
        takeover_after: Option<Duration>,
        clock: Clock,
    ) -> Self {
        let me = uuid::Uuid::new_v4().to_string();
        Self { files, table, stream, start, me, takeover_after, clock, looked: false }
    }

    /// Waits until this process is the one that reads.
    pub(super) async fn claim(&mut self, seen: &mut Seen) -> Result<Held> {
        loop {
            match self.look(seen).await? {
                Look::Mine(held) => return Ok(held),
                Look::Wait(wait) => tokio::time::sleep(wait).await,
            }
        }
    }

    async fn look(&mut self, seen: &mut Seen) -> Result<Look> {
        let version = self.files.newest().await?;
        let since = match seen.0.take() {
            Some(known) if known.0.is(&version) => known,
            _ => {
                let file = self.read(&version).await?;
                // Not before the file is read: the time may be too short, but never too long.
                (version, Instant::now(), file)
            }
        };
        let (version, since, file) = since;
        let first = !std::mem::replace(&mut self.looked, true);
        let silent = self.takeover_after.map_or(first, |limit| since.elapsed() >= limit);
        let mine = |reader: &Option<String>| reader.as_ref().is_none_or(|reader| *reader == self.me);
        if silent || file.as_ref().is_none_or(|file| mine(&file.reader)) {
            let file = file.unwrap_or_else(|| File {
                format: FORMAT,
                table: self.table.clone(),
                stream: self.stream.clone(),
                reader: None,
                start: self.start.clone(),
                shards: Shards::new(),
                batch: None,
            });
            if let Some(held) = self.write(version, File { reader: Some(self.me.clone()), ..file }).await? {
                return Ok(Look::Mine(held));
            }
            // Somebody else was faster.
            return Ok(Look::Wait(Duration::ZERO));
        }
        *seen = Seen(Some((version, since, file)));
        Ok(Look::Wait(self.takeover_after.map_or(LOOK_AGAIN, |limit| limit / 3)))
    }

    /// The file `version`. `None` if there is none, or if it is about another table or another stream.
    async fn read(&self, version: &Version) -> Result<Option<File>> {
        let Some(bytes) = self.files.read(version).await? else { return Ok(None) };
        let file: File = serde_json::from_slice(&bytes)
            .map_err(|e| object_store::Error::Generic { store: "positions", source: Box::new(e) })?;
        Ok(Some(file).filter(|file| file.table == self.table && file.stream == self.stream))
    }

    async fn write(&self, version: Version, file: File) -> Result<Option<Held>> {
        let written = Moment::now(&self.clock);
        let bytes = serde_json::to_vec(&file).unwrap_or_default();
        let version = self.files.write(version, bytes.into()).await?;
        Ok(version.map(|version| Held { version, file, written }))
    }

    /// Says how far the table has the stream now, and which batch comes next. `None` if another process
    /// has taken over: then this one hasn't said anything.
    pub(super) async fn store(&self, held: &Held, shards: Shards, batch: Option<Pending>) -> Result<Option<Held>> {
        self.write(held.version.clone(), File { shards, batch, ..held.file.clone() }).await
    }

    /// Lets another process take over at once.
    pub(super) async fn give_up(&self, held: &Held) -> Result<()> {
        self.write(held.version.clone(), File { reader: None, ..held.file.clone() }).await.map(drop)
    }

    /// How long until the next file has to be written, so that nobody takes over.
    pub(super) fn renew_in(&self, held: &Held) -> Duration {
        let limit = self.takeover_after.map_or(SELDOM, |limit| limit / 3);
        limit.saturating_sub(held.written.elapsed(&self.clock))
    }

    /// Whether this process still reads the stream. It asks the store only if another one can have taken
    /// over since the last file.
    pub(super) async fn still_reads(&self, held: &Held) -> Result<bool> {
        if self.takeover_after.is_some_and(|limit| held.written.elapsed(&self.clock) < limit) {
            return Ok(true);
        }
        Ok(self.files.newest().await?.is(&held.version))
    }
}
