//! What a pipeline has done since it was opened.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

/// Counts since the pipeline was opened, and what it holds now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Batches accepted.
    pub batches: u64,
    /// Batches refused because the pipeline was full.
    pub refused: u64,
    /// Rows written to the output table.
    pub rows: u64,
    /// Records written to the dead-letter table.
    pub rejected: u64,
    /// Batches that were in the table already.
    pub duplicates: u64,
    /// Commits of rows to the output table.
    pub commits: u64,
    /// Attempts to write to a table that failed and were tried again.
    pub failures: u64,
    /// The failure being retried now, if any.
    pub failing: Option<String>,
    /// Batches accepted and not committed yet.
    pub held_batches: usize,
    /// Bytes of them.
    pub held_bytes: usize,
}

#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub batches: AtomicU64,
    pub refused: AtomicU64,
    pub rows: AtomicU64,
    pub rejected: AtomicU64,
    pub duplicates: AtomicU64,
    pub commits: AtomicU64,
    pub failures: AtomicU64,
    pub failing: Mutex<Option<String>>,
}

/// Adds `n` to a counter.
pub(crate) fn add(counter: &AtomicU64, n: usize) {
    counter.fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
}

impl Counters {
    pub(crate) fn set_failing(&self, failure: Option<String>) {
        *self.failing.lock().unwrap_or_else(PoisonError::into_inner) = failure;
    }

    pub(crate) fn snapshot(&self) -> Stats {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        Stats {
            batches: get(&self.batches),
            refused: get(&self.refused),
            rows: get(&self.rows),
            rejected: get(&self.rejected),
            duplicates: get(&self.duplicates),
            commits: get(&self.commits),
            failures: get(&self.failures),
            failing: self.failing.lock().unwrap_or_else(PoisonError::into_inner).clone(),
            ..Stats::default()
        }
    }
}
