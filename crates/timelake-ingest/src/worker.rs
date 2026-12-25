//! The task behind a pipeline: it decodes batches in the order they arrived, buffers them, and
//! hands them to the [`Committer`] when a buffer limit is reached.
//!
//! ```text
//! queue → decoding (a few at a time, in order) → buffer → commit (one at a time) → acknowledged
//! ```
//!
//! While a commit runs the next buffer fills; once it is full too, decoding stops, the queue
//! grows, and the [`Gauge`](crate::gauge::Gauge) refuses new batches. A write-ahead log
//! (spec 14) would go between the buffer and the commit, and acknowledge batches there.

use std::sync::Arc;

use futures::StreamExt;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::FuturesOrdered;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::commit::{Committer, Ready, on_blocking_thread};
use crate::config::BufferConfig;
use crate::prepare::{Accepted, Steps};

/// Batches decoded at the same time.
const DECODING: usize = 4;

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

pub(crate) struct Worker {
    pub limits: BufferConfig,
    /// Batches that fill the buffer: fewer than the pipeline may hold, or it would refuse new ones
    /// while it waits for `limits`.
    pub max_batches: usize,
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
        let Self { limits, max_batches, steps, committer, mut queue, wanted } = self;
        let mut decoding: FuturesOrdered<BoxFuture<'static, Option<Step>>> = FuturesOrdered::new();
        let mut buffer = Buffer::default();
        // At most one task; it stops with this one.
        let mut committing: JoinSet<Result<(), String>> = JoinSet::new();
        // `make_room` is set when what is buffered keeps a batch out.
        let (mut open, mut make_room) = (true, false);
        loop {
            let deadline = buffer.deadline(&limits);
            let last = !open && decoding.is_empty();
            let full = buffer.is_full(&limits, max_batches);
            let asked = make_room || !buffer.flushes.is_empty();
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
                Some(step) = decoding.next(), if !full => {
                    // `None` if the runtime is shutting down.
                    if let Some(step) = step { buffer.add(step) }
                }
                message = queue.recv(), if open && decoding.len() < DECODING => match message {
                    Some(Command::Batch(batch)) => {
                        let (arrived, preparer) = (batch.arrived, steps.current());
                        let ready = on_blocking_thread(async move { preparer.prepare(*batch).await });
                        decoding.push_back(async move { Some(Step::Batch(ready.await?.into(), arrived)) }.boxed());
                    }
                    Some(Command::Flush(done)) => {
                        decoding.push_back(std::future::ready(Some(Step::Flush(done))).boxed());
                    }
                    None => open = false,
                },
                () = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)),
                    if committing.is_empty() && deadline.is_some() => {}
            }
        }
    }
}
