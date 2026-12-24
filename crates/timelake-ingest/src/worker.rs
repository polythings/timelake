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
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::commit::{Committer, Ready, on_blocking_thread};
use crate::config::BufferConfig;
use crate::prepare::{Accepted, Preparer};

/// Batches decoded at the same time.
const DECODING: usize = 4;

#[derive(Debug)]
pub(crate) enum Message {
    Batch(Accepted),
    /// Commit everything accepted before this, then answer.
    Flush(oneshot::Sender<()>),
}

/// A message after decoding, in the same order.
enum Step {
    Batch(Ready, Instant),
    Flush(oneshot::Sender<()>),
}

/// Decoded batches waiting for a commit.
#[derive(Default)]
struct Buffer {
    batches: Vec<Ready>,
    rows: usize,
    bytes: usize,
    /// When the oldest batch arrived.
    oldest: Option<Instant>,
    flushes: Vec<oneshot::Sender<()>>,
}

impl Buffer {
    fn add(&mut self, step: Step) {
        match step {
            Step::Batch(batch, arrived) => {
                self.rows += batch.row_count();
                self.bytes += batch.share.bytes();
                self.oldest = Some(self.oldest.map_or(arrived, |o| o.min(arrived)));
                self.batches.push(batch);
            }
            Step::Flush(done) => self.flushes.push(done),
        }
    }

    fn is_empty(&self) -> bool {
        self.batches.is_empty() && self.flushes.is_empty()
    }

    fn is_full(&self, limits: &BufferConfig, max_batches: usize) -> bool {
        self.rows >= limits.max_rows || self.bytes >= limits.max_bytes || self.batches.len() >= max_batches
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
    pub preparer: Arc<Preparer>,
    pub committer: Arc<Committer>,
    pub queue: mpsc::UnboundedReceiver<Message>,
}

impl Worker {
    /// Runs until the pipeline is closed and everything it accepted is committed.
    pub(crate) async fn run(self) {
        let Self { limits, max_batches, preparer, committer, mut queue } = self;
        let mut decoding: FuturesOrdered<BoxFuture<'static, Option<Step>>> = FuturesOrdered::new();
        let mut buffer = Buffer::default();
        // At most one task; it stops with this one.
        let mut committing: JoinSet<()> = JoinSet::new();
        let mut open = true;
        loop {
            let deadline = buffer.deadline(&limits);
            let last = !open && decoding.is_empty();
            let full = buffer.is_full(&limits, max_batches);
            let due = full || !buffer.flushes.is_empty() || deadline.is_some_and(|d| d <= Instant::now());
            if committing.is_empty() && !buffer.is_empty() && (due || last) {
                let Buffer { batches, flushes, .. } = std::mem::take(&mut buffer);
                let committer = committer.clone();
                committing.spawn(async move {
                    committer.commit(batches).await;
                    for done in flushes {
                        // Whoever asked for the flush may have stopped waiting.
                        let _ = done.send(());
                    }
                });
                continue;
            }
            if last && buffer.is_empty() && committing.is_empty() {
                return;
            }
            tokio::select! {
                Some(_) = committing.join_next() => {}
                Some(step) = decoding.next(), if !full => {
                    // `None` when decoding panicked: the batch's receipt says it wasn't settled.
                    if let Some(step) = step { buffer.add(step) }
                }
                message = queue.recv(), if open && decoding.len() < DECODING => match message {
                    Some(Message::Batch(batch)) => {
                        let (arrived, preparer) = (batch.arrived, preparer.clone());
                        let ready = on_blocking_thread(async move { preparer.prepare(batch).await });
                        decoding.push_back(async move { Some(Step::Batch(ready.await?, arrived)) }.boxed());
                    }
                    Some(Message::Flush(done)) => {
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
