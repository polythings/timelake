//! Taking a stream into the table, a batch at a time: which records are the next batch is in the files of
//! positions before any of them goes to the table.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::{self, BoxFuture, FusedFuture};
use tokio::time::Instant;

use super::positions::{Clock, From, Held, Journal, Look, Pending, Seen, Shards};
use super::reading::{Gap, Pace, Reading, Taken, time};
use super::stream::{Description, Stream};
use crate::commit;
use crate::stats::{Backoff, LONGEST_RETRY, StreamStatus};

/// How often the log says again that the table is far behind.
const SAY_AGAIN: Duration = Duration::from_secs(600);
/// How long a process has to read what is old by the time it begins, before it says so.
const SAY_FIRST: Duration = Duration::from_secs(60);

/// Where the records go.
pub(super) trait Output: Clone + Send + Sync + 'static {
    /// Stores what was read as the batch `id`, unless the table has that already. Before each attempt to
    /// write, `claim` says whether the batch is still this process's. Returns how many bytes it took as
    /// rows.
    fn commit(&self, id: String, taken: Taken, claim: Claim) -> BoxFuture<'static, Result<usize, Unsettled>>;
}

/// Why it isn't known whether a batch is in the table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Unsettled {
    /// Another process has taken over, and stores it.
    NotOurs,
    /// The pipeline has ended.
    Stopped,
    /// Records are missing in it, and the input is to stop then.
    Gap(Gap),
}

/// Whether this process may still write a batch.
#[derive(Clone, Debug)]
pub(super) struct Claim {
    holding: Arc<Holding>,
    batch: String,
}

#[async_trait]
impl commit::Claim for Claim {
    async fn holds(&self) -> object_store::Result<bool> {
        let held = self.holding.lock().clone();
        match held {
            Some(held) if held.batch().is_some_and(|batch| batch.id == self.batch) => {
                self.holding.journal.still_reads(&held).await
            }
            _ => Ok(false),
        }
    }
}

/// The files of positions, and what this process has written last, if it is the one that reads.
#[derive(Debug)]
struct Holding {
    journal: Journal,
    held: Mutex<Option<Held>>,
}

impl Holding {
    fn lock(&self) -> MutexGuard<'_, Option<Held>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Settings {
    /// Names the input in the log.
    pub name: String,
    pub pace: Pace,
    /// How long records wait for others to be in one batch with.
    pub max_age: Duration,
    /// Bytes that all batches together may take as rows.
    pub memory: usize,
    /// Whether the input stops at a gap, instead of going on after it.
    pub stop_at_gaps: bool,
}

/// How much to read ahead of the table: twice what makes a batch. Rows can take far more memory than the
/// records they are made of, and how much more shows only afterwards. So a process begins with little.
#[derive(Debug)]
struct Room {
    now: usize,
    most: usize,
    /// Bytes that a batch may take as rows.
    rows: usize,
}

impl Room {
    fn new(Settings { pace, memory, .. }: &Settings) -> Self {
        Self { now: pace.ahead.min(2 << 20), most: pace.ahead, rows: memory / 4 }
    }

    /// A batch of `read` bytes took `held` as rows.
    fn learn(&mut self, read: usize, held: usize) {
        let grew = held.div_ceil(read.max(1)).max(1);
        self.now = (self.rows / grew).min(self.now.saturating_mul(4)).max(64 << 10).min(self.most);
    }
}

/// Why a process doesn't read any more.
enum Left {
    Stopped,
    /// Another one has taken over.
    Lost,
    Gap(Gap),
    Failed(String),
}

/// Reads one stream.
pub(super) struct Follower<S, O> {
    stream: Arc<S>,
    output: O,
    holding: Arc<Holding>,
    settings: Settings,
    clock: Clock,
    status: Arc<StreamStatus>,
}

impl<S: Stream, O: Output> Follower<S, O> {
    pub(super) fn new(
        stream: Arc<S>,
        output: O,
        journal: Journal,
        settings: Settings,
        clock: Clock,
        status: Arc<StreamStatus>,
    ) -> Self {
        let holding = Arc::new(Holding { journal, held: Mutex::default() });
        Self { stream, output, holding, settings, clock, status }
    }

    /// Reads until `stop` resolves, and what was begun is in the table. Waits while another process
    /// reads. Errs with the reason if the input can't go on.
    pub(super) async fn run(self, stop: impl Future<Output = ()>) -> Result<(), String> {
        let mut stop = std::pin::pin!(stop.fuse());
        let (mut seen, mut backoff) = (Seen::default(), Backoff::default());
        loop {
            let (stream, held) = tokio::select! {
                biased;
                () = &mut stop => return Ok(()),
                claimed = self.claim(&mut seen) => claimed,
            };
            let began = Instant::now();
            *self.holding.lock() = Some(held.clone());
            self.status.lock().reads = true;
            tracing::info!(input = %self.settings.name, stream = %stream.id, "reading the stream");
            let left = self.follow(&stream, held, stop.as_mut()).await;
            *self.holding.lock() = None;
            {
                let mut now = self.status.lock();
                (now.reads, now.complete_until) = (false, BTreeMap::new());
            }
            match left {
                Left::Stopped => return Ok(()),
                Left::Gap(gap) => return Err(format!("{gap}; `on_gap: continue` goes on after it")),
                Left::Lost => tracing::info!(input = %self.settings.name, "another process reads the stream now"),
                // Whoever reads next sends the last batch again.
                Left::Failed(why) if stop.is_terminated() => {
                    tracing::error!(input = %self.settings.name, "{why}");
                }
                Left::Failed(why) => {
                    if began.elapsed() > LONGEST_RETRY {
                        backoff = Backoff::default();
                    }
                    let wait = backoff.next();
                    tracing::error!(input = %self.settings.name, "{why}; trying again in {wait:?}");
                    tokio::select! {
                        () = &mut stop => return Ok(()),
                        () = tokio::time::sleep(wait) => {}
                    }
                }
            }
            if stop.is_terminated() {
                return Ok(());
            }
        }
    }

    /// Waits until this process is the one that reads. It has to reach the stream first, or it would keep
    /// others from reading it.
    async fn claim(&self, seen: &mut Seen) -> (Description, Held) {
        let mut backoff = Backoff::default();
        let mut waits = false;
        loop {
            let failed = match self.stream.describe().await {
                Ok(stream) => {
                    self.status.lock().connected = true;
                    match self.holding.journal.look(&stream, seen).await {
                        Ok(Look::Mine(held)) => return (stream, *held),
                        Ok(Look::Wait(wait)) => {
                            if !std::mem::replace(&mut waits, true) {
                                tracing::info!(input = %self.settings.name, "waiting: another process reads the stream");
                            }
                            tokio::time::sleep(wait).await;
                            continue;
                        }
                        Err(e) => format!("can't read or write how far the stream was read: {e}"),
                    }
                }
                Err(problem) => {
                    self.status.lock().connected = false;
                    format!("can't reach the stream: {problem}")
                }
            };
            let wait = backoff.next();
            tracing::error!(input = %self.settings.name, "{failed}; trying again in {wait:?}");
            tokio::time::sleep(wait).await;
        }
    }

    fn reading(&self, stream: &Description, positions: &Shards, start: &From) -> Reading<S> {
        let (pace, clock) = (self.settings.pace, self.clock.clone());
        Reading::new(self.stream.clone(), pace, clock, stream.clone(), positions, start)
    }

    /// Stores what `taken` resolves to, unless there is a gap and the input stops at one.
    fn commit(
        &self,
        id: &str,
        taken: impl Future<Output = Taken> + Send + 'static,
    ) -> BoxFuture<'static, Result<usize, Unsettled>> {
        let claim = Claim { holding: self.holding.clone(), batch: id.into() };
        let (output, id, stops, status) =
            (self.output.clone(), id.into(), self.settings.stop_at_gaps, self.status.clone());
        async move {
            let taken = taken.await;
            if let Some(gap) = taken.gaps.first().filter(|_| stops) {
                return Err(Unsettled::Gap(gap.clone()));
            }
            status.lock().gaps += u64::try_from(taken.gaps.len()).unwrap_or(0);
            output.commit(id, taken, claim).await
        }
        .boxed()
    }

    /// Reads as long as this process is the one that does.
    async fn follow(&self, stream: &Description, mut held: Held, mut stop: Pin<&mut impl Future<Output = ()>>) -> Left {
        let journal = &self.holding.journal;
        // What the table has, and the batch that is on its way there.
        let (mut done, mut batch) = (held.shards().clone(), held.batch().cloned());
        let mut ahead = done.clone();
        ahead.extend(batch.iter().flat_map(|batch| batch.shards.clone()));
        let mut reading = self.reading(stream, &ahead, held.start());
        let mut room = Room::new(&self.settings);
        reading.read_ahead(room.now);
        // Bytes of the batch, if this process has read them for the first time.
        let mut read = None;
        // Whoever read before may not have got to it.
        let mut committing = match &batch {
            Some(batch) => self.commit(&batch.id, self.reading(stream, &done, held.start()).again(batch.clone())),
            None => future::pending().boxed(),
        };
        let mut since = None;
        let mut say = Instant::now() + SAY_FIRST;
        let mut stopping = false;
        loop {
            let due = since.map(|since: Instant| since + self.settings.max_age);
            let full = reading.bytes() >= room.now / 2 || due.is_some_and(|due| due <= Instant::now());
            let next = (batch.is_none() && !stopping && full && reading.has_more()).then(|| {
                read = Some(reading.bytes());
                reading.take()
            });
            if stopping && batch.is_none() {
                return self.give_up(&held, done, None, Left::Stopped).await;
            }
            if let Some(taken) = next {
                since = None;
                if let Some(gap) = taken.gaps.first().filter(|_| self.settings.stop_at_gaps) {
                    let gap = gap.clone();
                    return self.give_up(&held, done, None, Left::Gap(gap)).await;
                }
                for gap in &taken.gaps {
                    tracing::error!(input = %self.settings.name, "{gap}");
                }
                let (shards, gaps) = (taken.shards.clone(), taken.gaps.clone());
                let next = Pending { id: uuid::Uuid::new_v4().to_string(), shards, gaps };
                held = match self.store(&held, &done, Some(&next)).await {
                    Ok(held) => held,
                    Err(left) => return left,
                };
                committing = self.commit(&next.id, future::ready(taken));
                batch = Some(next);
            }
            let news = batch.is_none() && done != *held.shards();
            tokio::select! {
                settled = &mut committing, if batch.is_some() => match (settled, batch.take()) {
                    (Ok(rows), stored) => {
                        if let Some(read) = read.take() {
                            room.learn(read, rows);
                            reading.read_ahead(room.now);
                        }
                        done.extend(stored.map_or_default(|stored| stored.shards));
                        // A shard that waits needs those that it was made from, also if it begins in the next batch.
                        if !done.values().any(|position| position.waits) {
                            done.retain(|id, _| reading.knows(id));
                        }
                    }
                    (Err(Unsettled::NotOurs), _) => return Left::Lost,
                    (Err(Unsettled::Stopped), batch) => {
                        return self.give_up(&held, done, batch, Left::Stopped).await;
                    }
                    (Err(Unsettled::Gap(gap)), batch) => {
                        return self.give_up(&held, done, batch, Left::Gap(gap)).await;
                    }
                },
                () = reading.read(), if !stopping => {
                    if reading.stream().id != stream.id {
                        return Left::Failed("the stream was deleted and created again".into());
                    }
                    if reading.has_more() && since.is_none() {
                        since = Some(Instant::now());
                    }
                    done.extend(reading.found());
                }
                () = tokio::time::sleep_until(due.unwrap_or_else(Instant::now)),
                    if due.is_some() && batch.is_none() && !stopping => {}
                () = tokio::time::sleep(journal.renew_in(&held, news)) => {
                    if batch.is_none() {
                        // Nothing came in these, so they are as far as they were read.
                        let read = reading.positions().filter(|(.., more)| !more);
                        done.extend(read.map(|(id, position, _)| (id.clone(), position.clone())));
                    }
                    held = match self.store(&held, &done, batch.as_ref()).await {
                        Ok(held) => held,
                        Err(left) => return left,
                    };
                }
                () = &mut stop, if !stopping => stopping = true,
            }
            self.report(stream, &reading, &done, batch.as_ref(), &mut say);
        }
    }

    /// Writes the next file. Errs if this process doesn't read any more, or doesn't know: then it has to
    /// look again.
    async fn store(&self, held: &Held, done: &Shards, batch: Option<&Pending>) -> Result<Held, Left> {
        match self.holding.journal.store(held, done.clone(), batch.cloned()).await {
            Ok(Some(held)) => {
                *self.holding.lock() = Some(held.clone());
                Ok(held)
            }
            Ok(None) => Err(Left::Lost),
            Err(e) => Err(Left::Failed(format!("can't write how far the stream was read: {e}"))),
        }
    }

    /// Lets another process go on at once.
    async fn give_up(&self, held: &Held, done: Shards, batch: Option<Pending>, left: Left) -> Left {
        if let Err(e) = self.holding.journal.give_up(held, done, batch).await {
            tracing::warn!(input = %self.settings.name, "another process has to wait before it takes over: {e}");
        }
        left
    }

    /// Shows how far the table is, and says so when it is so far behind that records may be lost soon.
    fn report(
        &self,
        stream: &Description,
        reading: &Reading<S>,
        done: &Shards,
        batch: Option<&Pending>,
        say: &mut Instant,
    ) {
        let on_its_way = |id: &String| batch.is_some_and(|batch| batch.shards.contains_key(id));
        let complete_until: BTreeMap<_, _> = reading
            .positions()
            .filter_map(|(id, position, more)| {
                let table = if more || on_its_way(id) { done.get(id)? } else { position };
                (!table.ended && !table.waits).then(|| (id.clone(), table.complete_until))
            })
            .collect();
        let half = i64::try_from(stream.retention.as_millis() / 2).unwrap_or(i64::MAX);
        let last = complete_until.iter().min_by_key(|(_, until)| **until);
        let late = last.filter(|(_, until)| **until < self.clock.now().saturating_sub(half));
        match late {
            Some((shard, until)) if *say <= Instant::now() => {
                tracing::error!(
                    input = %self.settings.name,
                    "the table has records of {shard} only until {}, and the stream deletes them after {:?}: more than \
                     half of that has passed",
                    time(*until),
                    stream.retention,
                );
                *say = Instant::now() + SAY_AGAIN;
            }
            Some(_) => {}
            None => *say = (*say).min(Instant::now() + SAY_FIRST),
        }
        let mut now = self.status.lock();
        now.connected = reading.problem.is_none();
        now.complete_until = complete_until;
    }
}
