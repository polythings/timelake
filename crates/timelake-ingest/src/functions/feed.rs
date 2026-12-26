//! What is new in a table since a [`Position`]: from memory if this process has committed it just now, and otherwise
//! from the files of the commit.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use timelake::Table;
use timelake::arrow::array::RecordBatch;
use tokio::sync::watch;

use super::engine::text;
use super::journal::Position;

/// How many bytes of rows are kept for the functions, which mostly take them at once.
const MOST_BYTES: usize = 128 << 20;

/// The last commits of this process to a table, with their rows.
#[derive(Debug)]
pub(crate) struct Commits {
    last: Mutex<Last>,
    /// The table after the last one.
    newest: watch::Sender<Option<Table>>,
}

#[derive(Debug, Default)]
struct Last {
    commits: VecDeque<(i64, Arc<[RecordBatch]>)>,
    bytes: usize,
}

fn bytes(rows: &[RecordBatch]) -> usize {
    rows.iter().map(RecordBatch::get_array_memory_size).sum()
}

impl Default for Commits {
    fn default() -> Self {
        Self { last: Mutex::default(), newest: watch::Sender::new(None) }
    }
}

impl Commits {
    fn lock(&self) -> MutexGuard<'_, Last> {
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `rows` were committed as `snapshot`, and this is the table then.
    pub(crate) fn add(&self, snapshot: i64, rows: Vec<RecordBatch>, table: Table) {
        let mut last = self.lock();
        last.bytes += bytes(&rows);
        last.commits.push_back((snapshot, rows.into()));
        while last.bytes > MOST_BYTES
            && let Some((_, rows)) = last.commits.pop_front()
        {
            last.bytes -= bytes(&rows);
        }
        drop(last);
        self.newest.send_replace(Some(table));
    }

    fn rows(&self, snapshot: i64) -> Option<Arc<[RecordBatch]>> {
        let last = self.lock();
        last.commits.iter().rev().find(|(id, _)| *id == snapshot).map(|(_, rows)| rows.clone())
    }

    /// The table after each commit from now on.
    pub(super) fn follow(&self) -> watch::Receiver<Option<Table>> {
        self.newest.subscribe()
    }
}

/// What came after a position.
#[derive(Debug, Default)]
pub(super) struct New {
    pub rows: Vec<RecordBatch>,
    /// The last snapshot of these.
    pub snapshot: Option<i64>,
    /// How many more there are.
    pub left: usize,
    /// Rows came from the files.
    pub from_files: usize,
}

/// The rows that `table` got after `position`, of so many commits that it's about `most`. `None` if nobody can tell,
/// since the table's history doesn't go back to it any more.
pub(super) async fn after(
    table: &Table,
    commits: &Commits,
    position: &Position,
    most: usize,
) -> Result<Option<New>, String> {
    let Some(mut snapshots) = since(table, position.snapshot) else { return Ok(None) };
    let mut new = New { snapshot: position.snapshot, ..New::default() };
    let mut count = 0;
    while let Some(id) = snapshots.pop() {
        let rows = if let Some(rows) = commits.rows(id) {
            rows.to_vec()
        } else {
            let Some(rows) = table.rows_of_append(id).await.map_err(text)? else { return Ok(None) };
            new.from_files += rows.iter().map(RecordBatch::num_rows).sum::<usize>();
            rows
        };
        count += rows.iter().map(RecordBatch::num_rows).sum::<usize>();
        new.rows.extend(rows);
        new.snapshot = Some(id);
        if count >= most {
            break;
        }
    }
    new.left = snapshots.len();
    if snapshots.is_empty() {
        new.snapshot = table.metadata().current_snapshot_id();
    }
    Ok(Some(new))
}

/// The snapshots of `table` after `known` that can have new rows, the newest first.
fn since(table: &Table, known: Option<i64>) -> Option<Vec<i64>> {
    let metadata = table.metadata();
    let (mut found, mut next) = (vec![], metadata.current_snapshot_id());
    while next != known {
        // `None` before the first one: then `known` was rolled back, or expired.
        let snapshot = metadata.snapshot_by_id(next?)?;
        // The others have rows that were there before.
        if !["replace", "delete"].contains(&snapshot.summary().operation.as_str()) {
            found.push(snapshot.snapshot_id());
        }
        next = snapshot.parent_snapshot_id();
    }
    Some(found)
}
