//! Maintenance of the pipeline's tables after its appends, beside its commits: whoever waits for a commit doesn't wait
//! for that, too. One table at a time, so that no two merges take memory at once.

use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use timelake::{Appended, Table};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::commit::on_blocking_thread;
use crate::stats::Timer;

/// The newest version of a table that this process knows, to append to.
#[derive(Debug)]
pub(crate) struct Newest(Mutex<Table>);

impl Newest {
    pub(crate) fn new(table: Table) -> Self {
        Self(Mutex::new(table))
    }

    fn lock(&self) -> MutexGuard<'_, Table> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn get(&self) -> Table {
        self.lock().clone()
    }

    pub(crate) fn set(&self, table: Table) {
        *self.lock() = table;
    }

    /// Goes on from `table`, unless a newer version is known, or another table with the name.
    fn advance(&self, table: Table) {
        let mut known = self.lock();
        if known.metadata().uuid() == table.metadata().uuid() && known.version() < table.version() {
            *known = table;
        }
    }
}

/// A table with appends that are to be followed by maintenance.
#[derive(Debug)]
struct Behind {
    table: Arc<Newest>,
    /// Those since the last run began.
    appended: Appended,
    /// How many commits that is.
    commits: usize,
    /// Those of the last run, if it failed. They are tried once more, and then left to the engine: another append takes
    /// over what is still due.
    failed: Appended,
    is_running: bool,
}

/// Runs the maintenance, one table after the other.
#[derive(Debug)]
pub(crate) struct Maintenance {
    /// How many commits may go to a table while its maintenance waits or runs.
    most: usize,
    /// In the order in which they are to be maintained.
    tables: Mutex<Vec<Behind>>,
    /// An append asks for maintenance, or a run has ended.
    changed: Notify,
    /// The time that all runs took.
    pub spent: Timer,
}

impl Default for Maintenance {
    /// One that nobody waits for.
    fn default() -> Self {
        Self::new(usize::MAX)
    }
}

impl Maintenance {
    pub(crate) fn new(most: usize) -> Self {
        Self { most, tables: Mutex::default(), changed: Notify::new(), spent: Timer::default() }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Behind>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The maintenance after an append to `table` is due. There is none if the table's settings say so.
    pub(crate) fn after(&self, table: &Arc<Newest>, appended: Appended) {
        if appended.is_empty() {
            return;
        }
        let mut tables = self.lock();
        let known = tables.iter_mut().find(|behind| Arc::ptr_eq(&behind.table, table));
        if let Some(behind) = known {
            behind.appended.join(appended);
            behind.commits += 1;
        } else {
            let (table, failed) = (table.clone(), Appended::default());
            tables.push(Behind { table, appended, commits: 1, failed, is_running: false });
        }
        drop(tables);
        self.changed.notify_waiters();
    }

    /// Waits while the maintenance of `table` is too far behind its commits. Without that, a table that gets files
    /// faster than they can be merged would have more and more of them.
    pub(crate) async fn keeps_up(&self, table: &Arc<Newest>) {
        let is_behind = |b: &Behind| Arc::ptr_eq(&b.table, table) && !b.is_idle() && b.commits >= self.most;
        self.until(|tables| (!tables.iter().any(is_behind)).then_some(())).await;
    }

    /// Waits until there is nothing to do.
    pub(crate) async fn is_done(&self) {
        self.until(|tables| tables.iter().all(Behind::is_idle).then_some(())).await;
    }

    /// The most commits that a table has got since its maintenance began last.
    pub(crate) fn commits_behind(&self) -> usize {
        self.lock().iter().map(|behind| behind.commits).max().unwrap_or(0)
    }

    /// Begins a run for `table` that never ends.
    #[cfg(test)]
    pub(crate) fn hangs(&self, table: Table) {
        let (table, none) = (Arc::new(Newest::new(table)), Appended::default());
        self.lock().push(Behind { table, appended: none.clone(), commits: 0, failed: none, is_running: true });
    }

    /// Waits until `found` finds something, and returns it.
    async fn until<T>(&self, found: impl Fn(&mut [Behind]) -> Option<T>) -> T {
        loop {
            // Registered before looking, so a change in between isn't missed.
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            let now = found(&mut self.lock());
            if let Some(now) = now {
                return now;
            }
            changed.await;
        }
    }

    /// Does `work`, and beside it the maintenance after its appends, until both are done.
    pub(crate) async fn beside<T>(&self, work: impl Future<Output = T>) -> T {
        let done = async {
            let value = work.await;
            self.is_done().await;
            value
        };
        tokio::select! {
            value = done => value,
            never = self.run() => match never {},
        }
    }

    /// Does what is due, for as long as somebody polls it.
    pub(crate) async fn run(&self) -> Infallible {
        loop {
            let (table, appended) = self.until(next).await;
            let (newest, todo) = (table.get(), [&appended.0, &appended.1].into_iter().cloned());
            let todo = todo.fold(Appended::default(), |mut all, some| {
                all.join(some);
                all
            });
            let name = newest.name().clone();
            let began = Instant::now();
            let done = on_blocking_thread(async move { newest.maintain_after(&todo).await }).await;
            self.spent.add(began.elapsed());
            let why = match done {
                Some(Ok((maintained, _))) => {
                    table.advance(maintained);
                    None
                }
                Some(Err(e)) => Some(e.to_string()),
                None => Some("it panicked".into()),
            };
            if let Some(why) = &why {
                // The rows are committed.
                tracing::warn!(table = %name, "maintenance after an append failed: {why}");
            }
            self.has_run(&table, why.map(|_| appended.0));
        }
    }

    /// The run for `table` has ended, and if it `failed`, that for these appends for the first time.
    fn has_run(&self, table: &Arc<Newest>, failed: Option<Appended>) {
        let mut tables = self.lock();
        let position = tables.iter().position(|behind| Arc::ptr_eq(&behind.table, table));
        if let Some(position) = position {
            // The others have their turn first.
            let mut behind = tables.remove(position);
            (behind.is_running, behind.failed) = (false, failed.unwrap_or_default());
            if !(behind.is_idle() && behind.failed.is_empty()) {
                tables.push(behind);
            }
        }
        drop(tables);
        self.changed.notify_waiters();
    }
}

impl Behind {
    fn is_idle(&self) -> bool {
        !self.is_running && self.appended.is_empty()
    }
}

/// Begins the next run: for which table, after which appends, and after which that failed before.
fn next(tables: &mut [Behind]) -> Option<(Arc<Newest>, (Appended, Appended))> {
    let behind = tables.iter_mut().find(|behind| !behind.is_running && !behind.appended.is_empty())?;
    (behind.is_running, behind.commits) = (true, 0);
    let todo = (std::mem::take(&mut behind.appended), std::mem::take(&mut behind.failed));
    Some((behind.table.clone(), todo))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use futures::FutureExt;
    use tempfile::TempDir;
    use timelake::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use timelake::{AppendOptions, Lake, TableOptions};

    use super::*;

    async fn append(table: &Arc<Newest>, maintenance: &Maintenance) {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let rows = RecordBatch::try_from_iter([("v", values)]).unwrap();
        let options = AppendOptions { maintain_later: true, ..AppendOptions::default() };
        let (newest, result) = table.get().append(&[rows], options).await.unwrap();
        table.set(newest);
        maintenance.after(table, result.appended);
    }

    async fn table(dir: &TempDir, name: &str) -> Arc<Newest> {
        let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
        let properties = [("timelake.compact-min-files".to_string(), "2".to_string())].into();
        let options = TableOptions { properties, ..TableOptions::default() };
        let schema = timelake::parse_schema("v:long").unwrap();
        Arc::new(Newest::new(lake.create_table(name, &schema, options).await.unwrap()))
    }

    /// Runs what is due, and nothing more.
    async fn run(maintenance: &Maintenance) {
        let done = async {
            tokio::select! {
                () = maintenance.is_done() => {}
                never = maintenance.run() => match never {},
            }
        };
        tokio::time::timeout(Duration::from_secs(15), done).await.expect("maintenance doesn't end");
    }

    /// Each table waits only for its own maintenance, and the pipeline goes on from what that made.
    #[tokio::test]
    async fn a_table_waits_only_if_its_own_maintenance_is_behind() {
        let dir = TempDir::new().unwrap();
        let maintenance = Maintenance::new(2);
        let (one, other) = (table(&dir, "a.one").await, table(&dir, "a.other").await);
        append(&one, &maintenance).await;
        append(&other, &maintenance).await;
        assert!(maintenance.keeps_up(&one).now_or_never().is_some());
        append(&one, &maintenance).await;
        assert_eq!(maintenance.commits_behind(), 2);
        assert!(maintenance.keeps_up(&one).now_or_never().is_none());
        assert!(maintenance.keeps_up(&other).now_or_never().is_some());
        let version = one.get().version();
        run(&maintenance).await;
        assert!(maintenance.keeps_up(&one).now_or_never().is_some());
        assert_eq!((maintenance.commits_behind(), one.get().version()), (0, version + 1));
        assert_eq!(one.get().info().await.unwrap().files, 1);
    }

    /// Maintenance of a table that is gone fails each time. Its commits go on, and what failed twice is left.
    #[tokio::test]
    async fn maintenance_that_fails_holds_nothing_up() {
        let dir = TempDir::new().unwrap();
        let maintenance = Maintenance::new(0);
        let table = table(&dir, "a.one").await;
        append(&table, &maintenance).await;
        assert!(maintenance.keeps_up(&table).now_or_never().is_none());
        let first = maintenance.lock()[0].appended.clone();
        table.get().lake().drop_table("a.one").await.unwrap();
        run(&maintenance).await;
        assert!(maintenance.keeps_up(&table).now_or_never().is_some());
        let failed = maintenance.lock()[0].failed.clone();
        assert_eq!(failed, first);
        let second = Appended::new(7, [None].into());
        maintenance.after(&table, second.clone());
        run(&maintenance).await;
        let failed = maintenance.lock()[0].failed.clone();
        assert_eq!(failed, second);
    }
}
