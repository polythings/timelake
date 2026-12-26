//! Acknowledgements: what became of a batch, and the batches still on their way.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use tokio::sync::oneshot;

use crate::error::WaitError;

/// A batch that is settled: its rows were committed to the table and its other records to the
/// dead-letter table. The [crate's documentation](crate#what-is-guaranteed) says when that is
/// enough to forget the batch, and when it isn't yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Committed {
    /// Rows written. Rows with the same `(series key, time)` count each, though a table with
    /// `dedup` on keeps one.
    pub rows: usize,
    /// Records in the dead-letter table.
    pub rejected: usize,
    /// Why the first of them were rejected (at most 20 reasons). One can be about several records.
    pub rejections: Vec<Rejection>,
    /// Lines of line protocol left out because none of their fields has a column, with
    /// `unknown_fields: ignore`.
    pub ignored: usize,
    /// The batch was in the table already, so its rows were not written again.
    pub duplicate: bool,
    /// Bytes it took in memory once it was read.
    pub(crate) bytes: usize,
}

/// Why a record isn't in the table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rejection {
    /// The position of its message in the batch, from 0.
    pub message: usize,
    /// The record's position in the message, from 0 (its line, for newline-delimited JSON), if it
    /// could be told.
    pub record: Option<usize>,
    /// What is wrong with it.
    pub reason: String,
}

type Outcome = Shared<BoxFuture<'static, Result<Arc<Committed>, WaitError>>>;

/// An accepted batch. It is only in memory until [`Receipt::committed`] says otherwise.
#[derive(Clone, Debug)]
pub struct Receipt {
    outcome: Outcome,
}

impl Receipt {
    /// Waits until the batch is settled.
    pub async fn committed(&self) -> Result<Committed, WaitError> {
        self.outcome.clone().await.map(|c| c.as_ref().clone())
    }

    /// Waits at most `limit`. After [`WaitError::TimedOut`] the pipeline still has the batch.
    pub async fn committed_within(&self, limit: Duration) -> Result<Committed, WaitError> {
        tokio::time::timeout(limit, self.committed()).await.unwrap_or(Err(WaitError::TimedOut(limit)))
    }
}

/// A batch's name in the pipeline: the input it came to, and the id its sender gave it.
pub(crate) type Key = (usize, String);

/// Batches with an id that are in the pipeline: one sent again meanwhile shares the first one's
/// outcome instead of being decoded and buffered twice.
#[derive(Debug, Default)]
pub(crate) struct InFlight {
    outcomes: Mutex<HashMap<Key, Outcome>>,
}

impl InFlight {
    /// The receipt of the batch `key` that is in the pipeline, if there is one.
    pub(crate) fn receipt(&self, key: &Key) -> Option<Receipt> {
        self.lock().get(key).map(|outcome| Receipt { outcome: outcome.clone() })
    }

    /// A receipt for a new batch, and the pipeline's end of it. Errs with the receipt of the batch
    /// with the same key if one got in first: it is never in the pipeline twice.
    pub(crate) fn enter(self: &Arc<Self>, key: Option<Key>) -> Result<(Receipt, Reply), Receipt> {
        let (sender, receiver) = oneshot::channel();
        let outcome = receiver.map(|outcome| outcome.unwrap_or(Err(WaitError::Stopped))).boxed().shared();
        if let Some(key) = &key {
            match self.lock().entry(key.clone()) {
                Entry::Occupied(first) => return Err(Receipt { outcome: first.get().clone() }),
                Entry::Vacant(free) => drop(free.insert(outcome.clone())),
            }
        }
        Ok((Receipt { outcome }, Reply { sender: Some(sender), key, in_flight: self.clone() }))
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Key, Outcome>> {
        self.outcomes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Settles a batch. Dropped without an answer, its receipts say the pipeline stopped, and the id is free to be sent
/// again.
#[derive(Debug)]
pub(crate) struct Reply {
    sender: Option<oneshot::Sender<Result<Arc<Committed>, WaitError>>>,
    key: Option<Key>,
    in_flight: Arc<InFlight>,
}

impl Reply {
    pub(crate) fn send(self, committed: Committed) {
        self.answer(Ok(Arc::new(committed)));
    }

    /// Says that the batch has to be sent again, since the table's schema changed.
    pub(crate) fn give_back(mut self) {
        // First, or a sender that is fast would get this answer once more.
        self.leave();
        self.answer(Err(WaitError::SchemaChanged));
    }

    fn answer(mut self, outcome: Result<Arc<Committed>, WaitError>) {
        if let Some(sender) = self.sender.take() {
            // The sender may have stopped waiting.
            let _ = sender.send(outcome);
        }
    }

    /// The batch isn't in the pipeline any more.
    fn leave(&mut self) {
        if let Some(key) = self.key.take() {
            self.in_flight.lock().remove(&key);
        }
    }
}

impl Drop for Reply {
    fn drop(&mut self) {
        self.leave();
    }
}
