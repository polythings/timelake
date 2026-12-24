//! Appending to the output table, each client batch at most once. This is the only place that
//! knows how the engine recognises a batch it has already committed.

use std::fmt;
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use timelake::arrow::array::RecordBatch;
use timelake::{AppendOptions, Table};

/// The rows of one client batch, or of all the batches without an id in a flush.
#[derive(Clone, Debug)]
pub(crate) struct Part {
    pub id: String,
    pub rows: Vec<RecordBatch>,
}

/// What an append did with its parts. It writes all of them or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Appended {
    /// Every part is in the table now, from this table version on.
    Written(u64),
    /// Every part was in the table already, so nothing was written.
    AllKnown(u64),
    /// These parts were in the table already, and nothing was written: append the others again.
    #[cfg_attr(not(test), expect(dead_code, reason = "the engine takes one batch id per append until #48"))]
    SomeKnown(Vec<String>),
}

/// A table that remembers the ids of the parts it holds.
#[async_trait]
pub(crate) trait Destination: fmt::Debug + Send + Sync {
    /// How many parts one append takes.
    fn parts_per_append(&self) -> usize;

    /// Appends `parts` in one commit, unless some are in the table already.
    async fn append(&self, parts: &[Part]) -> timelake::Result<Appended>;
}

/// A Timelake table. The engine records one batch id per commit and looks for it in the
/// snapshots the table still has, on every attempt to commit. So an append takes one part, and a
/// batch sent again after its snapshot expired is written again (#48).
#[derive(Debug)]
pub(crate) struct LakeTable {
    /// The newest version this process knows, to commit on top of.
    table: Mutex<Table>,
}

impl LakeTable {
    pub(crate) fn new(table: Table) -> Self {
        Self { table: Mutex::new(table) }
    }
}

#[async_trait]
impl Destination for LakeTable {
    fn parts_per_append(&self) -> usize {
        1
    }

    async fn append(&self, parts: &[Part]) -> timelake::Result<Appended> {
        let [part] = parts else {
            return Err(timelake::Error::Invalid(format!("{} batch ids in one append", parts.len())));
        };
        let table = self.table.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let options = AppendOptions { batch_id: Some(part.id.clone()), ..AppendOptions::default() };
        let appended = table.append(&part.rows, options).await;
        if matches!(appended, Err(timelake::Error::CommitUnknown(_))) {
            // The batch is appended again, which has to end otherwise.
            let table = table.caught_up().await;
            *self.table.lock().unwrap_or_else(PoisonError::into_inner) = table;
        }
        let (table, result) = appended?;
        if let Some(Err(e)) = &result.maintenance {
            // The rows are committed; the next append's maintenance picks up what this one left.
            tracing::warn!(table = %table.name(), error = %e, "maintenance after an append failed");
        }
        let version = table.version();
        *self.table.lock().unwrap_or_else(PoisonError::into_inner) = table;
        Ok(if result.commit.duplicate { Appended::AllKnown(version) } else { Appended::Written(version) })
    }
}
