//! [`Pipeline`]: opened from a [`Config`], fed through its inputs.

#[cfg(feature = "kinesis")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use futures::future::{self, BoxFuture, FutureExt};
use timelake::{Lake, Table};
#[cfg(feature = "kinesis")]
use timelake_format::layout::ingest_dir;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;

#[cfg(feature = "kinesis")]
use crate::commit::numbered;
use crate::commit::{Committer, Seen};
use crate::config::{Config, InputConfig, TableConfig};
use crate::dead_letter::DeadLetters;
#[cfg(feature = "kinesis")]
use crate::destination::AppendError;
use crate::destination::{Destination, LakeTable};
use crate::error::{Error, PushError, Result, WaitError, panic_message};
use crate::functions::{Commits, Follower, Inputs, Tables, begin, follow};
use crate::gauge::{Gauge, Share};
use crate::payload::Batch;
use crate::prepare::{Accepted, Steps};
use crate::receipt::{InFlight, Key, Receipt};
use crate::rule_sets::RuleSets;
use crate::rules::{Opening, Otherwise, Rules};
use crate::stats::{Counters, Stats, add};
use crate::sweeps::{sweep_all, work_without_rows};
use crate::worker::{Command, Worker};

/// The longest batch id, in bytes: the table's history keeps one per commit.
pub(crate) const MAX_ID: usize = 256;

/// The longest name of a partition, in bytes: it is part of a file's name.
const MAX_PARTITION: usize = 128;

impl Config {
    /// Opens the lake at [`Config::warehouse`].
    pub(crate) fn lake(&self) -> Result<Lake> {
        let Some(warehouse) = &self.warehouse else {
            return Err(Error::config("warehouse: the pipeline needs one"));
        };
        let lake = Lake::open(warehouse, self.storage.0.clone())?;
        if let Some(warning) = lake.warning() {
            tracing::warn!("{warning}");
        }
        Ok(lake)
    }
}

/// A running pipeline. Cheap to clone; clones feed the same one.
///
/// Dropping every clone also ends it: what it holds is still committed, as long as the Tokio
/// runtime runs. [`Pipeline::close`] waits for that.
#[derive(Clone, Debug)]
pub struct Pipeline {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    inputs: Vec<Arc<str>>,
    steps: Arc<Steps>,
    /// `None` once the pipeline is closing.
    queue: Mutex<Option<Queue>>,
    /// Tells the worker that a batch was refused because the pipeline is full.
    wanted: Arc<Notify>,
    /// Stops the worker at once.
    worker: AbortHandle,
    ended: Ended,
    /// Stops the maintenance of the tables at once.
    maintenance: AbortHandle,
    /// Resolves once the worker has ended and nothing is left to maintain, or that was stopped.
    maintained: future::Shared<BoxFuture<'static, ()>>,
    /// Batches held when a `close` gave up and stopped the worker.
    abandoned: OnceLock<usize>,
    gauge: Arc<Gauge>,
    in_flight: Arc<InFlight>,
    counters: Arc<Counters>,
    /// Resolve once the functions have seen everything.
    functions: Mutex<Vec<JoinHandle<()>>>,
    #[cfg(feature = "kinesis")]
    place: Place,
}

/// What an input that keeps how far it is with its source needs to know.
#[cfg(feature = "kinesis")]
#[derive(Clone, Debug)]
pub(crate) struct Place {
    pub objects: Arc<dyn object_store::ObjectStore>,
    /// Where inputs keep how far they have read, each in a folder with its name:
    /// `<table>/ingest/<pipeline>/positions/<table id>`. With the id, a table that was dropped and created
    /// again begins without them.
    pub positions: object_store::path::Path,
    pub buffer: crate::config::BufferConfig,
    /// Bytes that a batch may take.
    pub memory: usize,
    pub pipeline: String,
    pub table: Arc<dyn Destination>,
}

/// Lets the rules of `config` look again at the commits that they failed on, as a pipeline does once when it starts: for
/// somebody who has removed the reason. Returns on how many a rule failed again. With `forget`, those aren't kept for
/// another time. Can run beside the pipeline.
pub async fn retry_rules(config: Config, forget: bool) -> Result<usize> {
    config.validate()?;
    let lake = config.lake()?;
    let table = open_table(&lake, &config.outputs.table).await?;
    let counters = Arc::new(Counters::new(&config.name, config.limits.max_commits_behind));
    let Some(rules) = Rules::new(&lake, &config, &counters, &table, Opening::Beside).await? else {
        return Ok(0);
    };
    let otherwise = if forget { Otherwise::Forget } else { Otherwise::Keep };
    // Boxed, or everything that calls this would have the large future in its own.
    Box::pin(counters.maintenance.beside(rules.retry_all(otherwise))).await.map_err(Error::from)
}

/// What `worker` comes to, or `None` if that takes longer than `limit`. `after` gets the rest of the time.
async fn within<T>(limit: Duration, worker: impl Future<Output = T>, after: impl Future<Output = ()>) -> Option<T> {
    let started = Instant::now();
    let ended = tokio::time::timeout(limit, worker).await.ok()?;
    // How the worker ended doesn't depend on whether this ends in time.
    let _ = tokio::time::timeout(limit.saturating_sub(started.elapsed()), after).await;
    Some(ended)
}

/// The way to the worker, and when the last batch on it arrived.
#[derive(Debug)]
struct Queue {
    sender: mpsc::UnboundedSender<Command>,
    last_received: i64,
}

/// The time a batch arrived (µs), after a batch that arrived at `last`. The copy of a row that
/// arrived later wins, so a clock that is set back doesn't set this back.
fn next_time(last: i64, now: i64) -> i64 {
    now.max(last.saturating_add(1))
}

/// Whether `name` can be the name of a file, and none that the rules give theirs.
fn names_a_partition(name: &str) -> bool {
    let plain = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-');
    name.len() <= MAX_PARTITION
        && name.bytes().all(plain)
        && name.bytes().next().is_some_and(|first| first.is_ascii_alphanumeric())
}

/// Why the worker ended before the pipeline was closed.
#[derive(Clone, Debug)]
enum Failed {
    /// It couldn't go on.
    Stopped(Arc<str>),
    Panicked(Arc<str>),
}

/// Resolves for everyone who waits for the worker once it ended.
type Ended = future::Shared<BoxFuture<'static, Result<(), Failed>>>;

fn ended(worker: JoinHandle<Result<(), String>>) -> Ended {
    let ended = async move {
        match worker.await {
            Ok(Err(why)) => Err(Failed::Stopped(why.into())),
            Err(e) if e.is_panic() => Err(Failed::Panicked(panic_message(&*e.into_panic()).into())),
            // Ended, or stopped by `close`, which knows what was left.
            _ => Ok(()),
        }
    };
    ended.boxed().shared()
}

impl Shared {
    fn functions(&self) -> MutexGuard<'_, Vec<JoinHandle<()>>> {
        self.functions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts the functions of `config` beside the commits to `table`. One that has never run begins with the rows that
    /// are committed from now on.
    async fn start_functions(
        self: &Arc<Self>,
        lake: &Lake,
        config: &Config,
        table: &Table,
        commits: &Arc<Commits>,
    ) -> Result<()> {
        // Nobody else has the pipeline yet, so nothing has arrived since then.
        let opened = self.counters.committed_until.load(Ordering::Acquire);
        for function in &config.functions {
            begin(table, &config.name, &function.name, opened).await?;
        }
        let (ended, is_ended) = watch::channel(false);
        let worker = self.ended.clone();
        tokio::spawn(async move {
            // The reason is for `close`.
            let _ = worker.await;
            ended.send_replace(true);
            // Whoever subscribes later sees it, too.
            ended.closed().await;
        });
        let streams = config.inputs.iter().filter(|input| matches!(input, InputConfig::Kinesis(_)));
        let streams: Vec<_> = streams.map(|input| input.name().to_string()).collect();
        for function in &config.functions {
            let (shared, streams) = (Arc::downgrade(self), streams.clone());
            let follower = Follower {
                lake: lake.clone(),
                tables: Tables::of(config, function)?,
                function: function.clone(),
                counters: self.counters.clone(),
                commits: commits.clone(),
                status: self.counters.function(&function.name),
                table: table.clone(),
                inputs: Arc::new(move || {
                    let Some(shared) = Weak::upgrade(&shared) else {
                        // Nobody reads the streams any more.
                        return (!streams.is_empty()).then_some(Inputs::Elsewhere);
                    };
                    let Some(streams) = shared.counters.streams_until(&streams) else { return Some(Inputs::Elsewhere) };
                    Some(Inputs::Complete { pushed: shared.complete_until(), streams })
                }),
                ended: is_ended.clone(),
            };
            self.functions().push(tokio::spawn(follow(follower)));
        }
        Ok(())
    }

    async fn functions_end(&self) {
        let running = std::mem::take(&mut *self.functions());
        let stop: Vec<_> = running.iter().map(JoinHandle::abort_handle).collect();
        // Whoever stops waiting stops them.
        let _stop = AbortOnDrop(stop);
        future::join_all(running).await;
    }

    /// Everything that arrived until this time (µs) is committed, and what arrives from now on gets a later one.
    fn complete_until(&self) -> i64 {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        // A batch is held before it gets its time, which needs the lock.
        if self.gauge.held().batches > 0 {
            return self.counters.committed_until.load(Ordering::Acquire);
        }
        let now = chrono::Utc::now().timestamp_micros();
        let Some(queue) = queue.as_mut() else { return now };
        queue.last_received = next_time(queue.last_received, now);
        queue.last_received
    }
}

/// Stops tasks when it is dropped. That does nothing to those that have ended.
struct AbortOnDrop(Vec<AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.iter().for_each(AbortHandle::abort);
    }
}

impl Pipeline {
    /// Opens the lake at `config.warehouse` and starts the pipeline.
    pub async fn open(config: Config) -> Result<Self> {
        let lake = config.lake()?;
        Self::open_in(&lake, config).await
    }

    /// Starts the pipeline in an open lake; `config.warehouse` and `config.storage` aren't used.
    pub async fn open_in(lake: &Lake, config: Config) -> Result<Self> {
        let table = open_table(lake, &config.outputs.table).await?;
        let counters = Arc::new(Counters::new(&config.name, config.limits.max_commits_behind));
        let when_replaced = config.outputs.table.when_replaced;
        let commits = (!config.functions.is_empty()).then(Arc::<Commits>::default);
        let destination = LakeTable::new(table.clone(), when_replaced, counters.clone());
        let destination = Arc::new(destination.with_commits(commits.clone()));
        let pipeline = Self::start(lake, config.clone(), &table, destination, counters).await?;
        if let Some(commits) = commits {
            pipeline.shared.start_functions(lake, &config, &table, &commits).await?;
        }
        Ok(pipeline)
    }

    /// Starts the pipeline for `table`, with its rows appended to `destination`.
    pub(crate) async fn start(
        lake: &Lake,
        config: Config,
        table: &Table,
        destination: Arc<dyn Destination>,
        counters: Arc<Counters>,
    ) -> Result<Self> {
        config.validate()?;
        let steps = Arc::new(Steps::new(lake.clone(), config.clone(), counters.clone(), table).await?);
        let dead_letters = DeadLetters::new(lake.clone(), config.dead_letter_table()?, &counters)?;
        dead_letters.check().await?;
        #[cfg(feature = "kinesis")]
        let place = {
            let (storage, id) = (table.lake().storage(), table.metadata().uuid());
            Place {
                objects: storage.object_store(),
                positions: storage.path(&ingest_dir(table.location(), &config.name, "positions", id))?,
                buffer: config.buffer.clone(),
                memory: config.limits.max_batch_bytes(),
                pipeline: config.name.clone(),
                table: destination.clone(),
            }
        };
        let (sender, queue) = mpsc::unbounded_channel();
        // What arrives from now on gets a later time.
        let opened = chrono::Utc::now().timestamp_micros();
        counters.committed_until.store(opened, Ordering::Release);
        let (wanted, gauge) = (Arc::new(Notify::new()), Gauge::new(config.limits.clone()));
        let committer = Committer {
            pipeline: config.name,
            destination,
            dead_letters: Arc::new(dead_letters),
            steps: steps.clone(),
            counters: counters.clone(),
            seen: Seen::default(),
        };
        let worker = Worker {
            buffer: config.buffer,
            limits: config.limits.clone(),
            gauge: gauge.clone(),
            steps: steps.clone(),
            committer: Arc::new(committer),
            queue,
            wanted: wanted.clone(),
        };
        let worker = tokio::spawn(worker.run());
        let stop = worker.abort_handle();
        let ended = ended(worker);
        let (sweeps, worker_ended) = (work_without_rows(steps.clone(), counters.clone()), ended.clone());
        tokio::spawn(async move {
            tokio::select! {
                _ = worker_ended => {}
                () = sweeps => {}
            }
        });
        let maintenance = tokio::spawn({
            let (maintenance, ended) = (counters.maintenance.clone(), ended.clone());
            // The reason why the worker ended is for `close`.
            async move { maintenance.beside(ended.map(drop)).await }
        });
        let shared = Shared {
            inputs: steps.current().inputs().collect(),
            steps,
            queue: Mutex::new(Some(Queue { sender, last_received: opened })),
            wanted,
            worker: stop,
            ended,
            maintenance: maintenance.abort_handle(),
            maintained: maintenance.map(drop).boxed().shared(),
            abandoned: OnceLock::new(),
            gauge,
            in_flight: Arc::default(),
            counters,
            functions: Mutex::default(),
            #[cfg(feature = "kinesis")]
            place,
        };
        Ok(Self { shared: Arc::new(shared) })
    }

    /// The rule sets of the pipeline, to read and to change while it runs.
    pub fn rule_sets(&self) -> RuleSets {
        RuleSets::of(self.shared.steps.clone())
    }

    /// The input named `name`.
    pub fn input(&self, name: &str) -> Option<Input> {
        let index = self.shared.inputs.iter().position(|n| n.as_ref() == name)?;
        Some(Input { pipeline: self.clone(), index })
    }

    /// Hands a batch to the first input: see [`Input::push`].
    pub fn push(&self, batch: impl Into<Batch>) -> Result<Receipt, PushError> {
        self.accept(0, batch.into())
    }

    /// Commits everything accepted before the call, without waiting for the buffer's limits. It is no error if a batch
    /// has to be sent again ([`WaitError::SchemaChanged`]): its receipt says that.
    pub async fn flush(&self) -> Result<(), WaitError> {
        let (sender, done) = oneshot::channel();
        self.send(|_| Command::Flush(sender)).map_err(|_| WaitError::Stopped)?;
        done.await.map_err(|_| WaitError::Stopped)
    }

    /// Looks for missing data now, and ends the waits of rules whose time is over, as the pipeline does by itself
    /// while it runs: for a process that a schedule starts for this. Every series counts whose newest row is too
    /// old, however long no pipeline ran.
    pub async fn sweep(&self) -> Result<()> {
        sweep_all(&self.shared.steps).await.map_err(Error::from)
    }

    /// Counts since the pipeline was opened, and what it holds now.
    pub fn stats(&self) -> Stats {
        let held = self.shared.gauge.held();
        Stats { held_batches: held.batches, held_bytes: held.bytes, ..self.shared.counters.snapshot() }
    }

    /// Refuses new batches, commits what the pipeline holds and stops it. After `limit` it stops
    /// at once: the batches left are not acknowledged, and the error says how many. Every caller
    /// waits for the end, whoever closed the pipeline first. If the pipeline has stopped by itself,
    /// the error says why ([`Error::Stopped`]).
    ///
    /// The maintenance of the tables after the last commits gets the rest of the time. It is no error if that isn't
    /// enough: it stops, and later appends do what is left.
    pub async fn close(&self, limit: Duration) -> Result<()> {
        // The worker ends once it has taken everything from the queue.
        drop(self.queue().take());
        // Whoever waits for room learns that there won't be any.
        self.shared.gauge.wake();
        // Once the worker has ended, the commits are done. The flushes are for readers' shortcuts, and maintenance
        // makes new ones.
        let rest = async {
            self.shared.functions_end().await;
            timelake::flush().await;
            self.shared.maintained.clone().await;
            timelake::flush().await;
        };
        let ended = within(limit, self.shared.ended.clone(), rest).await;
        self.shared.maintenance.abort();
        self.shared.functions().iter().for_each(JoinHandle::abort);
        match ended {
            Some(Ok(())) => {}
            Some(Err(Failed::Stopped(why))) => return Err(Error::Stopped(why.to_string())),
            Some(Err(Failed::Panicked(message))) => std::panic::resume_unwind(Box::new(message.to_string())),
            None => {
                // Counted before stopping, which gives the memory of what is left back.
                self.shared.abandoned.get_or_init(|| self.shared.gauge.held().batches);
                self.shared.worker.abort();
            }
        }
        match self.shared.abandoned.get() {
            None | Some(0) => Ok(()),
            Some(&batches) => Err(Error::Unfinished { batches, waited: limit }),
        }
    }

    /// Waits for the pipeline to end: it was closed, or it stopped by itself. [`Pipeline::close`] says
    /// which.
    pub async fn ended(&self) {
        // The reason is for `close`.
        let _ = self.shared.ended.clone().await;
    }

    fn queue(&self) -> MutexGuard<'_, Option<Queue>> {
        self.shared.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn accept(&self, input: usize, batch: Batch) -> Result<Receipt, PushError> {
        if batch.partition.as_deref().is_some_and(|name| !names_a_partition(name)) {
            return Err(PushError::BadPartition);
        }
        let key = key(input, batch.id.as_deref())?;
        if let Some(receipt) = key.as_ref().and_then(|key| self.shared.in_flight.receipt(key)) {
            return Ok(receipt);
        }
        // Before any work on the batch: refusing has to stay cheap when there is too much of it.
        let mut size = batch.size();
        if batch.claim.is_some() {
            // How large it is was decided before, maybe with another limit.
            size = size.min(self.shared.gauge.max_batch_bytes());
        }
        let share = self.admit(|gauge| gauge.admit(size))?;
        self.enqueue(input, batch, share)
    }

    /// The place for one more batch that `place` finds in the gauge.
    fn admit(&self, place: impl FnOnce(&Arc<Gauge>) -> Result<Share, PushError>) -> Result<Share, PushError> {
        // Not that it is full, which asks the sender to try again.
        if self.queue().is_none() {
            return Err(PushError::Closed);
        }
        place(&self.shared.gauge).inspect_err(|why| self.refused(why))
    }

    fn refused(&self, why: &PushError) {
        add(&self.shared.counters.refused, 1);
        if matches!(why, PushError::Full { .. }) {
            self.shared.wanted.notify_one();
        }
    }

    fn enqueue(&self, input: usize, batch: Batch, share: Share) -> Result<Receipt, PushError> {
        let (receipt, reply) = match self.shared.in_flight.enter(key(input, batch.id.as_deref())?) {
            Ok(entered) => entered,
            Err(first) => return Ok(first),
        };
        let (arrived, messages) = (Instant::now(), batch.messages.len());
        let batch = batch.compact();
        self.send(|received_at| {
            Command::Batch(Box::new(Accepted { input, batch, received_at, arrived, share, reply }))
        })?;
        add(&self.shared.counters.batches, 1);
        add(&self.shared.counters.messages, messages);
        Ok(receipt)
    }

    /// Sends the message made for the time it is sent at. Times ascend in the order of the queue.
    fn send(&self, message: impl FnOnce(i64) -> Command) -> Result<(), PushError> {
        let mut queue = self.queue();
        let Queue { sender, last_received } = queue.as_mut().ok_or(PushError::Closed)?;
        *last_received = next_time(*last_received, chrono::Utc::now().timestamp_micros());
        sender.send(message(*last_received)).map_err(|_| PushError::Closed)
    }
}

/// The name of the batch `id` of an input in the whole pipeline.
fn key(input: usize, id: Option<&str>) -> Result<Option<Key>, PushError> {
    match id {
        Some(id) if !(1..=MAX_ID).contains(&id.len()) => Err(PushError::BadId { bytes: id.len() }),
        id => Ok(id.map(|id| (input, id.into()))),
    }
}

/// One of a pipeline's inputs.
#[derive(Clone, Debug)]
pub struct Input {
    pipeline: Pipeline,
    index: usize,
}

impl Input {
    /// Hands a batch to the pipeline, without waiting. A full pipeline refuses it
    /// ([`PushError::Full`]). An accepted batch is in memory only: a crash loses it until
    /// [`Receipt::committed`] returns.
    pub fn push(&self, batch: impl Into<Batch>) -> Result<Receipt, PushError> {
        self.pipeline.accept(self.index, batch.into())
    }

    /// A place for a batch of about `bytes` that is still to be read, so that a full pipeline refuses it
    /// first. It takes no room yet, since the bytes may never come: [`Reservation::grow_to`] does.
    pub fn reserve(&self, bytes: usize) -> Result<Reservation, PushError> {
        Ok(Reservation { share: self.pipeline.admit(|gauge| gauge.expect_batch(bytes))?, input: self.clone() })
    }

    #[cfg(feature = "kinesis")]
    pub(crate) fn place(&self) -> &Place {
        &self.pipeline.shared.place
    }

    /// Waits for the pipeline to end.
    #[cfg(feature = "kinesis")]
    pub(crate) async fn ended(&self) {
        self.pipeline.ended().await;
    }

    /// The time that a decoder of somebody's own took.
    #[cfg(feature = "kinesis")]
    pub(crate) fn decoded(&self, time: Duration) {
        self.pipeline.shared.counters.decoding.add(time);
    }

    /// Where the input reports how far it is with its stream.
    #[cfg(feature = "kinesis")]
    pub(crate) fn stream(&self) -> Arc<crate::stats::StreamStatus> {
        let shared = &self.pipeline.shared;
        shared.counters.stream(&shared.inputs[self.index])
    }

    /// The number of the last of this input's batches that the table has, 0 if there is none. Tries until it works.
    #[cfg(feature = "kinesis")]
    pub(crate) async fn last_number(&self) -> u64 {
        let Shared { inputs, counters, place, .. } = &*self.pipeline.shared;
        let of = numbered(&place.pipeline, &inputs[self.index]);
        let mut retry = counters.retry("look for the last batch of an input");
        loop {
            match place.table.last_number(&of).await {
                Ok(number) => return number,
                Err(AppendError::Retry(e)) => retry.after(e).await,
                // The next append finds the same, and ends the pipeline.
                Err(AppendError::Never(_)) => return 0,
            }
        }
    }

    /// Commits a batch at once, without waiting for others. The first `Err` says that the pipeline has ended, and the
    /// second that nothing of the batch was written. If it can come `in_parts`, that is so when its messages take too
    /// much memory together, and the table doesn't have it.
    #[cfg(feature = "kinesis")]
    pub(crate) async fn commit(
        &self,
        batch: Batch,
        in_parts: bool,
    ) -> Result<Result<crate::Committed, LeftAlone>, PushError> {
        let too_large = in_parts.then(Arc::<AtomicBool>::default);
        let batch = Batch { too_large: too_large.clone(), ..batch };
        let receipt = self.push_when_ready(batch).await?;
        // The receipt says what comes of it.
        let _ = self.pipeline.flush().await;
        match receipt.committed().await {
            Ok(committed) => Ok(Ok(committed)),
            Err(WaitError::SchemaChanged) => Ok(Err(LeftAlone::SchemaChanged)),
            Err(_) if too_large.is_some_and(|too_large| too_large.load(Ordering::Acquire)) => {
                Ok(Err(LeftAlone::TooLarge))
            }
            Err(_) if self.pipeline.queue().as_ref().is_none_or(|queue| queue.sender.is_closed()) => {
                Err(PushError::Closed)
            }
            Err(_) => Ok(Err(LeftAlone::NotOurs)),
        }
    }

    /// The receipt of this input's batch `id`, if it is in the pipeline now.
    pub fn in_flight(&self, id: &str) -> Option<Receipt> {
        self.pipeline.shared.in_flight.receipt(&(self.index, id.into()))
    }

    /// Like [`Input::push`], but waits while the pipeline is full: for sources that can be read
    /// more slowly.
    pub async fn push_when_ready(&self, batch: impl Into<Batch>) -> Result<Receipt, PushError> {
        let batch = batch.into();
        loop {
            // Registered before trying, so a release in between isn't missed.
            let mut released = std::pin::pin!(self.pipeline.shared.gauge.released());
            released.as_mut().enable();
            match self.push(batch.clone()) {
                Err(PushError::Full { .. }) => released.await,
                done => return done,
            }
        }
    }
}

/// Why nothing of a batch was written.
#[cfg(feature = "kinesis")]
#[derive(Debug)]
pub(crate) enum LeftAlone {
    /// Another process writes it.
    NotOurs,
    TooLarge,
    /// Its rows don't fit the table any more. It has to be read again.
    SchemaChanged,
}

/// Room for one batch in a pipeline, given back when dropped.
#[derive(Debug)]
pub struct Reservation {
    input: Input,
    share: Share,
}

impl Reservation {
    /// Makes sure there is room for `bytes` in all.
    pub fn grow_to(&mut self, bytes: usize) -> Result<(), PushError> {
        let Self { input, share } = self;
        share.grow_to(bytes).inspect_err(|why| input.pipeline.refused(why))
    }

    /// Hands the batch to the pipeline, as [`Input::push`] does.
    pub fn push(mut self, batch: impl Into<Batch>) -> Result<Receipt, PushError> {
        let batch = batch.into();
        // What it takes now, which may be less than while it was read.
        self.grow_to(batch.size())?;
        self.share.resize(batch.size());
        self.input.pipeline.enqueue(self.input.index, batch, self.share)
    }
}

/// The output table, created if the configuration says how.
pub(crate) async fn open_table(lake: &Lake, config: &TableConfig) -> Result<Table> {
    let create = match (lake.table(&config.name).await, &config.create) {
        (Err(timelake::Error::NotFound(_)), Some(create)) => create,
        (Err(timelake::Error::NotFound(_)), None) => {
            let name = &config.name;
            return Err(Error::config(format!("outputs.table: {name} doesn't exist, and there is no `create`")));
        }
        (found, _) => return Ok(found?),
    };
    let schema = timelake::parse_schema(&create.schema)?;
    match lake.create_table(&config.name, &schema, create.options()).await {
        // Another instance created it first.
        Err(timelake::Error::AlreadyExists(_)) => Ok(lake.table(&config.name).await?),
        created => Ok(created?),
    }
}

#[cfg(test)]
pub(crate) mod tests;
