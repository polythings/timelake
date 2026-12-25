//! The task behind a pipeline: it decodes batches in the order they arrived, buffers them, and
//! hands them to the [`Committer`] when a buffer limit is reached.
//!
//! ```text
//! queue → decoding (a few at a time, in order) → buffer → commit (one at a time) → acknowledged
//! ```
//!
//! While a commit runs the next buffer fills; once it is full too, decoding stops, the queue
//! grows, and the [`Gauge`] refuses new batches. A write-ahead log (spec 14) would go between the
//! buffer and the commit, and acknowledge batches there.
//!
//! Batches in the queue are as small as they were sent. So decoding also stops while the pipeline
//! holds more than it may, and a batch that takes more than its share of the memory has its turn when
//! the buffer is empty ([`room`](crate::room)). Both cause a commit, since they would wait for it.

use std::collections::VecDeque;
use std::sync::Arc;

use futures::StreamExt;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::FuturesOrdered;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::commit::{Committer, Ready, on_blocking_thread};
use crate::config::{BufferConfig, LimitsConfig};
use crate::gauge::Gauge;
use crate::prepare::{Accepted, Steps};
use crate::room::{Room, Turn};

#[derive(Debug)]
pub(crate) enum Command {
    Batch(Box<Accepted>),
    /// Commit everything accepted before this, then answer.
    Flush(oneshot::Sender<()>),
}

/// A message after decoding, in the same order.
enum Step {
    Batch(Box<Ready>, Instant),
    Flush(oneshot::Sender<()>),
}

/// Decoded batches waiting for a commit.
#[derive(Default)]
struct Buffer {
    batches: Vec<Ready>,
    /// Rows and rejected records.
    records: usize,
    bytes: usize,
    /// When the oldest batch arrived.
    oldest: Option<Instant>,
    flushes: Vec<oneshot::Sender<()>>,
}

impl Buffer {
    fn add(&mut self, step: Step) {
        match step {
            Step::Batch(batch, arrived) => {
                self.records += batch.records();
                self.bytes += batch.share.bytes();
                self.oldest = Some(self.oldest.map_or(arrived, |o| o.min(arrived)));
                self.batches.push(*batch);
            }
            Step::Flush(done) => self.flushes.push(done),
        }
    }

    fn is_empty(&self) -> bool {
        self.batches.is_empty() && self.flushes.is_empty()
    }

    fn is_full(&self, limits: &BufferConfig, max_batches: usize) -> bool {
        self.records >= limits.max_rows || self.bytes >= limits.max_bytes || self.batches.len() >= max_batches
    }

    /// When the buffer is committed even if it isn't full.
    fn deadline(&self, limits: &BufferConfig) -> Option<Instant> {
        self.oldest.map(|oldest| oldest + limits.max_age)
    }
}

/// Batches that are being decoded, in the order in which they arrived.
struct Decoding {
    /// `None` if the runtime is shutting down.
    steps: FuturesOrdered<BoxFuture<'static, Option<Step>>>,
    /// For each of `steps`: its turn to take more memory than its share. A flush needs none.
    turns: VecDeque<Option<Turn>>,
    /// `limits.max_decoding_batches`.
    most: usize,
    /// The memory a batch may take.
    limit: usize,
}

impl Decoding {
    fn new(limits: &LimitsConfig) -> Self {
        let (most, limit) = (limits.max_decoding_batches, limits.max_batch_bytes());
        Self { steps: FuturesOrdered::new(), turns: VecDeque::new(), most, limit }
    }

    fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    fn is_full(&self) -> bool {
        self.steps.len() >= self.most
    }

    fn begin(&mut self, batch: Box<Accepted>, steps: &Steps) {
        let (arrived, preparer) = (batch.arrived, steps.current());
        let (room, turn) = Room::one_of(self.most, self.limit);
        let ready = on_blocking_thread(async move { preparer.prepare(*batch, room).await });
        self.steps.push_back(async move { Some(Step::Batch(ready.await?.into(), arrived)) }.boxed());
        self.turns.push_back(Some(turn));
    }

    fn flush(&mut self, done: oneshot::Sender<()>) {
        self.steps.push_back(std::future::ready(Some(Step::Flush(done))).boxed());
        self.turns.push_back(None);
    }

    /// The first one, once it is decoded, or `None` when it begins to wait for its turn.
    async fn next(&mut self) -> Option<Step> {
        let Self { steps, turns, .. } = self;
        let asked = async {
            match turns.front_mut() {
                Some(Some(turn)) => turn.asked_for().await,
                _ => std::future::pending().await,
            }
        };
        let step = tokio::select! {
            step = steps.next() => step?,
            () = asked => return None,
        };
        turns.pop_front();
        step
    }

    /// The turn of the first one, if it waits for that. The others have to wait for the first one.
    fn waiting(&mut self) -> Option<&mut Turn> {
        self.turns.front_mut()?.as_mut().filter(|turn| turn.is_wanted())
    }
}

pub(crate) struct Worker {
    pub buffer: BufferConfig,
    pub limits: LimitsConfig,
    pub gauge: Arc<Gauge>,
    pub steps: Arc<Steps>,
    pub committer: Arc<Committer>,
    pub queue: mpsc::UnboundedReceiver<Command>,
    /// Told when a batch was refused because the pipeline is full.
    pub wanted: Arc<Notify>,
}

impl Worker {
    /// Runs until the pipeline is closed and everything it accepted is committed. Errs with the
    /// reason if it can't go on; what it holds is dropped then, and not acknowledged.
    pub(crate) async fn run(self) -> Result<(), String> {
        let Self { buffer: when, limits, gauge, steps, committer, mut queue, wanted } = self;
        // Batches that fill the buffer: fewer than the pipeline may hold, or it would refuse new ones
        // while it waits for `when`.
        let max_batches = (limits.max_held_batches / 2).max(1);
        let mut decoding = Decoding::new(&limits);
        // The next batch, until there is room to decode it.
        let mut next: Option<Box<Accepted>> = None;
        let mut buffer = Buffer::default();
        // At most one task; it stops with this one.
        let mut committing: JoinSet<Result<(), String>> = JoinSet::new();
        // `make_room` is set when what is buffered keeps a batch out.
        let (mut open, mut make_room) = (true, false);
        loop {
            let idle = buffer.is_empty() && committing.is_empty();
            let over = gauge.is_over() && !(idle && decoding.is_empty());
            if let Some(batch) = next.take_if(|_| !over && !decoding.is_full()) {
                decoding.begin(batch, &steps);
                continue;
            }
            let waits = match decoding.waiting() {
                Some(turn) if idle => {
                    turn.give();
                    continue;
                }
                turn => turn.is_some(),
            };
            let deadline = buffer.deadline(&when);
            let last = !open && next.is_none() && decoding.is_empty();
            let full = buffer.is_full(&when, max_batches);
            let asked = make_room || waits || (over && next.is_some()) || !buffer.flushes.is_empty();
            let due = full || asked || deadline.is_some_and(|d| d <= Instant::now());
            if committing.is_empty() && !buffer.is_empty() && (due || last) {
                let Buffer { batches, flushes, .. } = std::mem::take(&mut buffer);
                make_room = false;
                let committer = committer.clone();
                committing.spawn(async move {
                    committer.commit(batches).await?;
                    for done in flushes {
                        // Whoever asked for the flush may have stopped waiting.
                        let _ = done.send(());
                    }
                    Ok(())
                });
                continue;
            }
            if last && buffer.is_empty() && committing.is_empty() {
                return Ok(());
            }
            tokio::select! {
                Some(done) = committing.join_next() => match done {
                    Ok(committed) => committed?,
                    // Whoever closes the pipeline gets it.
                    Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                    Err(e) => return Err(e.to_string()),
                },
                () = wanted.notified(), if !make_room => make_room = true,
                step = decoding.next(), if !full && !decoding.is_empty() => {
                    if let Some(step) = step { buffer.add(step) }
                }
                message = queue.recv(), if open && next.is_none() && !decoding.is_full() => match message {
                    Some(Command::Batch(batch)) => next = Some(batch),
                    Some(Command::Flush(done)) => decoding.flush(done),
                    None => open = false,
                },
                () = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)),
                    if committing.is_empty() && deadline.is_some() => {}
            }
        }
    }
}
