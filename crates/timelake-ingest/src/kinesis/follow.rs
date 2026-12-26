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

use super::kept::{Described, Known};
use super::positions::{Clock, From, Held, Journal, Look, Name, Pending, Seen, Shards, State};
use super::reading::{Gap, Gone, Pace, Reading, Taken};
use super::report::Reporter;
use super::stream::Stream;
use crate::commit;
use crate::stats::{Backoff, LONGEST_RETRY, StreamStatus};

/// Where the records go.
pub(super) trait Output: Clone + Send + Sync + 'static {
    /// The number of the last batch that the table has, 0 if there is none.
    fn last_number(&self) -> BoxFuture<'static, u64>;

    /// Stores what was read as `batch`, unless the table has that already. Before each attempt to
    /// write, `claim` says whether the batch is still this process's. Returns how many bytes it took as
    /// rows. Several records that take too much memory together are left alone, or those behind them would be
    /// refused, though each fits.
    fn commit(&self, batch: Name, taken: Arc<Taken>, claim: Claim) -> BoxFuture<'static, Result<usize, Unsettled>>;

    /// Another process has read the stream, or does. So what comes next can be any record that isn't in the table, and
    /// nothing has to be kept of those that came before.
    fn forget(&self) {}
}

/// Why this process hasn't stored a batch.
#[derive(Clone, Debug)]
pub(super) enum Unsettled {
    /// Another process has taken over, and stores it.
    NotOurs,
    /// The pipeline has ended. The batch may be in the table.
    Stopped,
    /// It has several records, which take too much memory together. Nobody has written any of them.
    TooLarge,
    /// The table's schema has changed since they were read. Nobody has written any of them.
    SchemaChanged,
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
            Some(held) if held.state().batch.as_ref().is_some_and(|batch| batch.id == self.batch) => {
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

impl Settings {
    /// The gap before which the input stops, if `taken` has one.
    fn stops_at(&self, taken: &Taken) -> Option<Gap> {
        taken.gaps.first().filter(|_| self.stop_at_gaps).cloned()
    }
}

/// How large a batch may be, in bytes of its records. Rows can take far more memory than the records they are made of,
/// and how much more shows only afterwards. So a process begins with little.
#[derive(Debug)]
struct Room {
    now: usize,
    most: usize,
    /// Bytes that a batch may take as rows.
    rows: usize,
    /// What was read already and has to come after the next batch: the last part first.
    later: Vec<Arc<Taken>>,
}

impl Room {
    fn new(Settings { pace, memory, .. }: &Settings) -> Self {
        Self { now: pace.ahead.min(4 << 20), most: pace.ahead, rows: memory / 4, later: vec![] }
    }

    /// A batch of `read` bytes took `held` as rows.
    fn learn(&mut self, read: usize, held: usize) {
        let grew = held.div_ceil(read.max(1)).max(1);
        self.now = (self.rows / grew).min(self.now.saturating_mul(4)).max(64 << 10).min(self.most);
    }

    /// `taken` can't be one batch.
    fn refuse(&mut self, taken: Arc<Taken>) {
        self.now = taken.bytes / 2;
        self.later.push(taken);
    }

    /// The next batch: what is left of those before, or what `read` has, as much of it as there is room for. The
    /// shards are at `before` until then.
    fn next(&mut self, before: &Shards, read: impl FnOnce() -> Option<Taken>) -> Option<Arc<Taken>> {
        let mut next = self.later.pop().or_else(|| read().map(Arc::new))?;
        while next.bytes > self.now && next.records.len() > 1 {
            let (first, rest) = next.halves(before);
            self.later.push(rest.into());
            next = first.into();
        }
        Some(next)
    }
}

/// A batch that was read, once more if another process had begun it, and what became of it.
type Settled = Result<(Arc<Taken>, Result<usize, Unsettled>), Left>;

/// Why a process doesn't read any more.
enum Left {
    Stopped,
    /// Another one has taken over.
    Lost,
    Gap(Gap),
    Failed(String),
    /// It can't read any of the shards for so long that another one may do better.
    CutOff(String),
    /// The stream is another one now.
    Replaced,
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
        let (mut seen, mut backoff, mut cut_off) = (Seen::default(), Backoff::default(), None);
        // The number of the last batch when this process stopped reading.
        let mut last = None;
        loop {
            let (stream, held) = tokio::select! {
                biased;
                () = &mut stop => return Ok(()),
                claimed = self.claim(&mut seen) => claimed,
            };
            if !held.goes_on() && last != Some(held.state().batches) {
                self.output.forget();
            }
            let began = Instant::now();
            *self.holding.lock() = Some(held.clone());
            {
                let mut now = self.status.lock();
                (now.reads, now.failing) = (true, cut_off.clone());
            }
            tracing::info!(input = %self.settings.name, stream = %stream.stream.id, "reading the stream");
            let left = self.follow(&stream, held, cut_off.take(), stop.as_mut()).await;
            last = self.holding.lock().take().map(|held| held.state().batches);
            {
                let mut now = self.status.lock();
                (now.reads, now.stalled, now.complete_until, now.failing) = (false, 0, BTreeMap::new(), None);
            }
            if began.elapsed() > LONGEST_RETRY {
                backoff = Backoff::default();
            }
            let mut wait = backoff.next();
            match left {
                Left::Stopped => return Ok(()),
                Left::Gap(gap) => return Err(format!("{gap}; `on_gap: continue` goes on after it")),
                Left::Lost => tracing::warn!(
                    input = %self.settings.name,
                    "this process reads the stream no more: another one has taken over, or its files are gone"
                ),
                Left::Replaced => {
                    tracing::warn!(input = %self.settings.name, "the stream was deleted and created again: reading it");
                }
                // Whoever reads next sends the last batch again.
                Left::Failed(why) => {
                    tracing::error!(input = %self.settings.name, "{why}; trying again in {wait:?}");
                    self.status.lock().failing = Some(why);
                }
                Left::CutOff(why) => {
                    // The others look three times in that time, so one that waits is there first.
                    wait = wait.max(self.holding.journal.takeover_after().unwrap_or_default() / 2);
                    tracing::error!(
                        input = %self.settings.name,
                        "{why}; another process may read the stream now, or this one tries again in {wait:?}"
                    );
                    cut_off = Some(why.clone());
                    self.status.lock().failing = Some(why);
                }
            }
            if stop.is_terminated() {
                return Ok(());
            }
            tokio::select! {
                () = &mut stop => return Ok(()),
                () = tokio::time::sleep(wait) => {}
            }
        }
    }

    /// Waits until this process is the one that reads. It has to reach the stream first, or it would keep
    /// others from reading it.
    async fn claim(&self, seen: &mut Seen) -> (Known, Held) {
        let mut backoff = Backoff::default();
        let mut waits = false;
        loop {
            let newest = self.holding.journal.newest().await;
            let failed = match Described::by(&*self.stream, &self.clock).await {
                Ok(described) => {
                    self.status.lock().connected = true;
                    let look = match newest {
                        Ok(newest) => self.holding.journal.look(newest, &described, seen).await,
                        Err(e) => Err(e),
                    };
                    if look.is_ok() {
                        self.status.lock().failing = None;
                    }
                    match look {
                        Ok(Look::Mine(held)) => {
                            return (Known { stream: described.stream, kept: held.state().kept }, *held);
                        }
                        Ok(Look::Wait(wait)) => {
                            if !std::mem::replace(&mut waits, true) {
                                let input = &self.settings.name;
                                tracing::info!(%input, "waiting: another process reads the stream");
                                self.output.forget();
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
            self.status.lock().failing = Some(failed);
            tokio::time::sleep(wait).await;
        }
    }

    fn reading(&self, stream: &Known, positions: &Shards, start: &From) -> Reading<S> {
        let (pace, clock) = (self.settings.pace, self.clock.clone());
        Reading::new(self.stream.clone(), pace, clock, stream.clone(), positions, start)
    }

    /// Stores what `taken` resolves to, if it is still there, unless there is a gap and the input stops at one.
    fn commit(
        &self,
        batch: Name,
        taken: impl Future<Output = Result<Arc<Taken>, Left>> + Send + 'static,
    ) -> BoxFuture<'static, Settled> {
        let claim = Claim { holding: self.holding.clone(), batch: batch.id.clone() };
        let (output, settings, status) = (self.output.clone(), self.settings.clone(), self.status.clone());
        async move {
            let taken = taken.await?;
            if let Some(gap) = settings.stops_at(&taken) {
                return Err(Left::Gap(gap));
            }
            for gap in &taken.gaps {
                tracing::error!(input = %settings.name, "{gap}");
            }
            let settled = output.commit(batch, taken.clone(), claim).await;
            if !matches!(settled, Err(Unsettled::TooLarge | Unsettled::SchemaChanged)) {
                status.lock().gaps += u64::try_from(taken.gaps.len()).unwrap_or(0);
            }
            Ok((taken, settled))
        }
        .boxed()
    }

    /// Stores the batch that `state` has on its way, if there is one: whoever read before may not have got to it.
    fn commit_again(&self, stream: &Known, state: &State, start: &From) -> BoxFuture<'static, Settled> {
        let Some(batch) = state.batch.clone() else { return future::pending().boxed() };
        let again = self.reading(stream, &state.shards, start);
        let name = Name { id: batch.id.clone(), number: batch.number };
        let again = again.again(self.settings.name.clone(), batch, self.holding.journal.takeover_after());
        let taken = again.map(|taken| match taken {
            Ok(taken) => Ok(Arc::new(taken)),
            Err(Gone::Replaced) => Err(Left::Replaced),
            Err(Gone::CutOff(why)) => Err(Left::CutOff(why)),
        });
        self.commit(name, taken)
    }

    /// The number of the last batch that the table has, or `None` if the process has to stop first: the table can be
    /// out of reach. Whoever reads next stores the batch that is on its way.
    async fn last_number(&self, stop: Pin<&mut impl Future<Output = ()>>) -> Option<u64> {
        tokio::select! {
            last = self.output.last_number() => Some(last),
            () = stop => None,
        }
    }

    /// Reads as long as this process is the one that does. It may have been `cut_off` until now.
    async fn follow(
        &self,
        stream: &Known,
        mut held: Held,
        cut_off: Option<String>,
        mut stop: Pin<&mut impl Future<Output = ()>>,
    ) -> Left {
        let mut state = held.state().clone();
        let mut ahead = state.shards.clone();
        ahead.extend(state.batch.iter().flat_map(|batch| batch.shards.clone()));
        let mut reading = self.reading(stream, &ahead, held.start());
        let mut room = Room::new(&self.settings);
        let mut committing = self.commit_again(stream, &state, held.start());
        // The table has a higher number if somebody has deleted the files, or put old ones back.
        let Some(last) = self.last_number(stop.as_mut()).await else {
            return self.give_up(&held, state, Left::Stopped).await;
        };
        state.batches = state.batches.max(last);
        let mut reporter = Reporter::new(self.settings.clone(), self.clock.clone(), self.status.clone(), cut_off);
        let (mut since, mut stopping, mut replaced) = (None, false, false);
        loop {
            let due = since.map(|since: Instant| since + self.settings.max_age);
            // What was read of a stream counts, also if somebody has deleted it since.
            if replaced && state.batch.is_none() && room.later.is_empty() && !reading.has_more() {
                state.shards.extend(reading.positions().map(|(id, position, _)| (id.clone(), position.clone())));
                return self.give_up(&held, state, Left::Replaced).await;
            }
            if state.batch.is_none() {
                let cut_off = || reading.cut_off(self.holding.journal.takeover_after()).map(Left::CutOff);
                if let Some(left) = stopping.then_some(Left::Stopped).or_else(cut_off) {
                    return self.give_up(&held, state, left).await;
                }
            }
            // One batch at a time, each with the next number. The table knows a batch by its number, too: one that came
            // after a later one would count as known, and its records would be missing.
            if state.batch.is_none() {
                let full = replaced || reading.bytes() >= room.now / 2 || due.is_some_and(|due| due <= Instant::now());
                let read = || {
                    (full && reading.has_more()).then(|| {
                        since = None;
                        reading.take()
                    })
                };
                if let Some(taken) = room.next(&state.shards, read) {
                    if let Some(gap) = self.settings.stops_at(&taken) {
                        return self.give_up(&held, state, Left::Gap(gap)).await;
                    }
                    let name = state.name();
                    let (shards, gaps) = (taken.shards.clone(), taken.gaps.clone());
                    state.batch = Some(Pending { id: name.id.clone(), number: name.number, shards, gaps });
                    held = match self.store(&held, &state).await {
                        Ok(held) => held,
                        Err(left) => return left,
                    };
                    committing = self.commit(name, future::ready(Ok(taken)));
                }
            }
            let waiting = room.later.iter().map(|taken| taken.bytes).sum();
            reading.read_ahead(self.settings.pace.ahead.saturating_sub(waiting));
            let is_new = state.shards != held.state().shards || state.kept.retention != held.state().kept.retention;
            let renew_in = self.holding.journal.renew_in(&held, state.batch.is_none() && is_new, self.settings.max_age);
            tokio::select! {
                settled = &mut committing, if state.batch.is_some() => match settled {
                    Ok((taken, Ok(rows))) => {
                        room.learn(taken.bytes, rows);
                        state.shards.extend(state.batch.take().map_or_default(|stored| stored.shards));
                        // A shard that waits needs those that it was made from, also if it begins in the next batch.
                        if !state.shards.values().any(|position| position.waits) {
                            state.shards.retain(|id, _| reading.knows(id));
                        }
                    }
                    Ok((taken, Err(Unsettled::TooLarge))) => {
                        room.refuse(taken);
                        state.batch = None;
                    }
                    Ok((taken, Err(Unsettled::SchemaChanged))) => {
                        if let Some(Pending { id, number, .. }) = state.batch.clone() {
                            committing = self.commit(Name { id, number }, future::ready(Ok(taken)));
                        }
                    }
                    Ok((_, Err(Unsettled::NotOurs))) => return Left::Lost,
                    Ok((_, Err(Unsettled::Stopped))) => return self.give_up(&held, state, Left::Stopped).await,
                    Err(left @ (Left::Gap(_) | Left::CutOff(_))) => return self.give_up(&held, state, left).await,
                    Err(left) => return left,
                },
                () = reading.read(), if !stopping && !replaced => {
                    if reading.has_more() && since.is_none() {
                        since = Some(Instant::now());
                    }
                    let known = reading.known();
                    replaced = known.stream.id != stream.stream.id;
                    if !replaced {
                        (state.kept, state.lacks_shards) = (known.kept, reading.lacks_shards());
                        state.shards.extend(reading.found());
                    }
                }
                () = tokio::time::sleep_until(due.unwrap_or_else(Instant::now)),
                    if due.is_some() && state.batch.is_none() && !stopping => {}
                () = tokio::time::sleep(renew_in) => {
                    if state.batch.is_none() && room.later.is_empty() {
                        // Nothing came in these, so they are as far as they were read.
                        let read = reading.positions().filter(|(.., more)| !more);
                        state.shards.extend(read.map(|(id, position, _)| (id.clone(), position.clone())));
                    }
                    held = match self.store(&held, &state).await {
                        Ok(held) => held,
                        Err(left) => return left,
                    };
                }
                () = &mut stop, if !stopping => stopping = true,
                () = reporter.due() => {}
            }
            let later = room.later.iter().map(|taken| &taken.shards);
            let on_its_way: Vec<_> = state.batch.iter().map(|batch| &batch.shards).chain(later).collect();
            reporter.report(&reading, &state, |shard| on_its_way.iter().any(|shards| shards.contains_key(shard)));
        }
    }

    /// Writes the next file. Errs if this process doesn't read any more, or doesn't know: then it has to
    /// look again.
    async fn store(&self, held: &Held, state: &State) -> Result<Held, Left> {
        match self.holding.journal.store(held, state.clone()).await {
            Ok(Some(held)) => {
                *self.holding.lock() = Some(held.clone());
                Ok(held)
            }
            Ok(None) => Err(Left::Lost),
            Err(e) => Err(Left::Failed(format!("can't write how far the stream was read: {e}"))),
        }
    }

    /// Lets another process go on at once.
    async fn give_up(&self, held: &Held, state: State, left: Left) -> Left {
        if let Err(e) = self.holding.journal.give_up(held, state).await {
            tracing::warn!(input = %self.settings.name, "another process has to wait before it takes over: {e}");
        }
        left
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The last batch tells how much memory the next one takes.
    #[test]
    fn a_batch_is_as_large_as_the_one_before_it_says() {
        const MIB: usize = 1 << 20;
        let settings = Settings {
            name: "s".into(),
            pace: Pace { every: Duration::from_secs(1), ahead: 40 * MIB },
            max_age: Duration::from_secs(1),
            memory: 256 * MIB,
            stop_at_gaps: false,
        };
        let mut room = Room::new(&settings);
        let mut after = |read, rows| {
            room.learn(read, rows);
            room.now
        };
        // It grows step by step to what may be read ahead, and shrinks at once.
        assert_eq!([after(MIB, MIB), after(MIB, MIB)], [16 * MIB, 40 * MIB]);
        assert_eq!([after(MIB, 32 * MIB), after(MIB, 10_000 * MIB)], [2 * MIB, 64 << 10]);
    }
}
