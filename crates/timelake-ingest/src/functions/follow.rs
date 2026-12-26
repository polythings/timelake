//! A function at work: it gets each row of the table once it is committed, whoever wrote it, and its results are stored
//! with how far it is.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use timelake::arrow::array::RecordBatch;
use timelake::{Lake, Table};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use super::FunctionStats;
use super::engine::{Engine, History, text};
use super::feed::{Commits, New, after};
use super::journal::{Journal, Position, Stored};
use super::outputs::{Made, Results, Tables};
use super::shape::{Kind, Order};
use crate::commit::on_blocking_thread;
use crate::config::FunctionConfig;
use crate::stats::{Backoff, Counters};

/// After how long another process that has gone on with the function counts as ended.
const STANDS_BY: Duration = Duration::from_secs(30);

/// How long to wait for a batch that is being committed when it is time to call a function.
const AGAIN: Duration = Duration::from_millis(50);

/// Up to when everything that has arrived is committed (µs). `None` once the pipeline has ended.
pub(crate) type CompleteUntil = Arc<dyn Fn() -> Option<i64> + Send + Sync>;

/// What a function's status is, for [`Stats`](crate::Stats).
#[derive(Debug, Default)]
pub(crate) struct Status(Mutex<FunctionStats>);

impl Status {
    pub(crate) fn get(&self) -> FunctionStats {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    fn change(&self, change: impl FnOnce(&mut FunctionStats)) {
        change(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner));
    }
}

/// A function that follows a table.
pub(crate) struct Follower {
    pub lake: Lake,
    pub tables: Tables,
    pub function: FunctionConfig,
    pub counters: Arc<Counters>,
    pub commits: Arc<Commits>,
    pub status: Arc<Status>,
    /// The table when the pipeline was opened.
    pub table: Table,
    pub complete_until: CompleteUntil,
    /// Is `true` once the pipeline has ended.
    pub ended: watch::Receiver<bool>,
}

/// Why a [`Session`] ended.
enum End {
    /// The pipeline has ended, and everything it committed has been seen.
    Closed,
    /// Another process has gone on with the function.
    Taken,
}

impl Follower {
    /// Runs until the pipeline has ended. A function that fails is tried again, and stops nothing else.
    pub(crate) async fn run(self) {
        let name = &self.function.name;
        let mut backoff = Backoff::default();
        loop {
            let begun = Instant::now();
            let why = match self.session().await {
                Ok(End::Closed) => return,
                Ok(End::Taken) => {
                    tracing::info!(function = %name, "another process has gone on with the function");
                    if self.stand_by().await {
                        return;
                    }
                    continue;
                }
                Err(why) => why,
            };
            if begun.elapsed() > STANDS_BY {
                backoff = Backoff::default();
            }
            let wait = backoff.next();
            tracing::error!(function = %name, "the function stands still: {why}; trying again in {wait:?}");
            self.counters.failed();
            self.status.change(|status| {
                status.failures += 1;
                status.failing = Some(why);
            });
            if self.sleep(wait).await {
                return;
            }
        }
    }

    /// Waits, and says whether the pipeline has ended meanwhile.
    async fn sleep(&self, wait: Duration) -> bool {
        let mut ended = self.ended.clone();
        tokio::time::timeout(wait, ended.wait_for(|ended| *ended)).await.is_ok()
    }

    /// Waits until the process that has gone on with the function stands still. Says whether the pipeline has ended.
    async fn stand_by(&self) -> bool {
        let mut last = None;
        loop {
            if self.sleep(STANDS_BY).await {
                return true;
            }
            let now = match Journal::of(&self.table, &self.counters.pipeline, &self.function.name) {
                Ok(journal) => journal.number().await.ok(),
                Err(_) => None,
            };
            if now.is_some() && now == last {
                return false;
            }
            last = now;
        }
    }

    async fn session(&self) -> Result<End, String> {
        let mut newest = self.commits.follow();
        let table = self.table.refresh().await.map_err(text)?;
        let mut journal = Journal::of(&table, &self.counters.pipeline, &self.function.name).map_err(text)?;
        let stored = journal.read().await?;
        let is_new = stored.is_none() && table.metadata().current_snapshot_id().is_none();
        let since = is_new.then_some(i64::MIN);
        let mut engine = Engine::start(&self.function, &table, Order::Arrival, since).await?;
        let results = Results::new(&self.lake, self.tables.clone(), &self.counters, &engine.shape, &table);
        let results = results.map_err(text)?;
        results.create_tables().await.map_err(text)?;
        let position = if let Some(stored) = stored {
            // The process that stored it may have ended before it got to this.
            results.append(stored.id, &stored.rows, &stored.events).await?;
            engine.restore(&stored)?;
            stored.position
        } else {
            let now = chrono::Utc::now().timestamp_micros();
            let position = Position { snapshot: table.metadata().current_snapshot_id(), clock: now, until: now };
            let [rows, events] = results.joined(&Made::default()).map_err(text)?;
            let stored = Stored { position, next: 1, id: Uuid::new_v4(), states: engine.states()?, rows, events };
            if !journal.write(&stored).await? {
                return Ok(End::Taken);
            }
            engine.next = 1;
            position
        };
        self.status.change(|status| status.failing = None);
        let mut session = Session { of: self, engine, results, journal, position, table };
        loop {
            // First, so that what was committed until then is seen.
            let is_last = *self.ended.borrow();
            let complete = (self.complete_until)().unwrap_or_else(|| chrono::Utc::now().timestamp_micros());
            let looked = Instant::now();
            session.look(&mut newest).await?;
            let settled = chrono::Utc::now().timestamp_micros() - micros(self.function.settle);
            if !session.catch_up(complete.min(settled)).await? {
                return Ok(End::Taken);
            }
            if is_last {
                return Ok(End::Closed);
            }
            let mut next = looked + self.function.look_every;
            if let Some(wake) = session.engine.groups.wakes_at() {
                let now = chrono::Utc::now().timestamp_micros() - micros(self.function.settle);
                let wait = Duration::from_micros(u64::try_from(wake - now).unwrap_or(0));
                next = next.min(Instant::now() + wait.max(AGAIN));
            }
            let mut ended = self.ended.clone();
            let changed = async {
                tokio::select! {
                    _ = newest.changed() => {}
                    _ = ended.wait_for(|ended| *ended) => {}
                }
            };
            // Whichever comes first.
            let _ = timeout_at(next, changed).await;
        }
    }
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// A function that is running.
struct Session<'f> {
    of: &'f Follower,
    engine: Engine,
    results: Results,
    journal: Journal,
    position: Position,
    table: Table,
}

impl Session<'_> {
    /// Finds out about new commits: this process's from memory, and from time to time those of others.
    async fn look(&mut self, newest: &mut watch::Receiver<Option<Table>>) -> Result<(), String> {
        let known = newest.borrow_and_update().clone();
        let table = match known {
            Some(table) if table.version() > self.table.version() => table,
            _ => self.table.refresh().await.map_err(text)?,
        };
        if table.metadata().uuid() != self.table.metadata().uuid() {
            return Err("its table was dropped and created again".into());
        }
        if table.version() > self.table.version() {
            self.table = table;
        }
        Ok(())
    }

    /// Calls the function for everything that is new, and for the times until `until` (µs) that it has asked for.
    /// `false` if another process has gone on with it.
    async fn catch_up(&mut self, until: i64) -> Result<bool, String> {
        loop {
            let new = after(&self.table, &self.of.commits, &self.position, self.of.function.max_rows).await?;
            let new = match new {
                Some(new) => new,
                None => self.after_a_gap().await?,
            };
            let is_all = new.left == 0;
            self.of.status.change(|status| status.commits_behind = new.left);
            // Rows that are still to come can have arrived before that.
            let until = if is_all { until.max(self.position.until) } else { self.position.until };
            let count = new.rows.iter().map(RecordBatch::num_rows).sum::<usize>();
            let is_due = self.engine.groups.wakes_at().is_some_and(|wake| wake <= until);
            if count == 0 && !is_due {
                // How far it is isn't worth a file.
                self.position.snapshot = new.snapshot;
            } else if !self.step(new, until).await? {
                return Ok(false);
            }
            if is_all {
                return Ok(true);
            }
        }
    }

    /// The rows that arrived after the last one that the function has seen, if the table's history doesn't go back to
    /// its commit.
    async fn after_a_gap(&self) -> Result<New, String> {
        tracing::warn!(
            function = %self.of.function.name,
            "the table's history doesn't have snapshot {:?} any more: going on with the rows that arrived after {:?}. \
             If other processes write to the table with clocks that are behind, some can be missing",
            self.position.snapshot,
            chrono::DateTime::from_timestamp_micros(self.position.clock),
        );
        let history = History::new(&self.of.lake, &self.engine.shape).await?;
        let rows = history.in_order(Some(self.position.clock), None)?.collect().await.map_err(text)?;
        Ok(New { rows, snapshot: self.table.metadata().current_snapshot_id(), ..New::default() })
    }

    /// Calls the function for `new` rows, stores what it came to, and then writes its results to their tables.
    async fn step(&mut self, new: New, until: i64) -> Result<bool, String> {
        let begun = Instant::now();
        let count = new.rows.iter().map(RecordBatch::num_rows).sum::<usize>();
        let arranged = self.engine.arrange(&new.rows)?;
        let (late, newest) = (arranged.late, arranged.newest);
        let read = self.engine.look_back(&self.of.lake, &arranged, self.position.clock).await?;
        let mut made = Made::default();
        let called = self.engine.seconds;
        self.engine.call(arranged, until, None, (&self.results, &mut made)).await?;
        let [rows, events] = self.results.joined(&made).map_err(text)?;
        let position = Position { snapshot: new.snapshot, clock: self.position.clock.max(newest), until };
        let states = self.engine.states()?;
        let stored = Stored { position, next: self.engine.next, id: Uuid::new_v4(), states, rows, events };
        if !self.journal.write(&stored).await? {
            return Ok(false);
        }
        self.position = position;
        self.results.append(stored.id, &stored.rows, &stored.events).await?;
        let now = chrono::Utc::now().timestamp_micros();
        self.of.status.change(|status| {
            status.rows += to_u64(count);
            status.late_rows += to_u64(late);
            status.rows_read_again += to_u64(read + new.from_files);
            status.results += to_u64(stored.rows.num_rows());
            status.events += to_u64(stored.events.num_rows());
            status.calls = to_u64(self.engine.calls);
            status.groups = if self.engine.shape.told.kind == Kind::Function { self.engine.groups.len() } else { 0 };
            status.in_program += Duration::from_secs_f64((self.engine.seconds - called).max(0.0));
            status.busy += begun.elapsed();
            if count > 0 {
                status.delay = Some(Duration::from_micros(u64::try_from(now - newest).unwrap_or(0)));
            }
        });
        Ok(true)
    }
}

fn to_u64(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Runs `follower` on a thread of its own pool, since it decodes and sorts.
pub(crate) async fn follow(follower: Follower) {
    let name = follower.function.name.clone();
    if on_blocking_thread(follower.run()).await.is_none() {
        tracing::error!(function = %name, "the function has ended: a bug in Timelake");
    }
}
