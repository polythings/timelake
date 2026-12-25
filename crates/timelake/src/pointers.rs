//! The two objects of a table that every commit overwrites: the version hint and the head.
//!
//! Both only save readers requests, so a commit doesn't wait for them. They are written in the background, each by one
//! task at a time, and a state that a newer commit has replaced by then is skipped. Some stores take about one write a
//! second to the same object, so there the task waits that long between two of them
//! ([`crate::storage::OVERWRITE_INTERVAL_OPTION`]).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use timelake_format::layout::hint_uri;
use tokio::time::Instant;

use crate::lake::Lake;
use crate::table::{Table, TableVersion};
use crate::{background, head};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Pointer {
    Hint,
    Head,
}

/// A pointer of the table at a location.
type Key = (String, Pointer);

/// The pointers of a lake's tables that this process has written, or is about to. Nothing in it may hold the lake.
#[derive(Debug, Default)]
pub(crate) struct Pointers(Mutex<HashMap<Key, Slot>>);

#[derive(Debug, Default)]
struct Slot {
    /// The version to write next.
    next: Option<TableVersion>,
    /// When the last write was done.
    written: Option<Instant>,
    /// Whether a task writes what is in `next`.
    has_writer: bool,
}

impl Pointers {
    fn slots(&self) -> MutexGuard<'_, HashMap<Key, Slot>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes `version` as the next to be written, unless a newer one of the same table is. Returns whether that needs a
    /// new task. Slots that nothing depends on any more are removed.
    fn put(&self, key: &Key, table: &Table, interval: Duration) -> bool {
        let mut slots = self.slots();
        let recent = |slot: &Slot| slot.written.is_some_and(|at| at.elapsed() < interval);
        slots.retain(|_, slot| slot.has_writer || recent(slot));
        let slot = slots.entry(key.clone()).or_default();
        if slot.next.as_ref().is_none_or(|next| !next.is_newer(table)) {
            slot.next = Some(table.without_lake());
        }
        !std::mem::replace(&mut slot.has_writer, true)
    }
}

/// Writes the version hint and the head of `table` in the background, once the store takes them.
pub(crate) fn update(table: &Table) {
    for pointer in [Pointer::Hint, Pointer::Head] {
        update_one(table, pointer);
    }
}

/// Writes the head of `table` in the background, once the store takes it.
pub(crate) fn update_head(table: &Table) {
    update_one(table, Pointer::Head);
}

fn update_one(table: &Table, pointer: Pointer) {
    let lake = table.lake();
    let key = (table.location().to_string(), pointer);
    if lake.pointers().put(&key, table, lake.storage().overwrite_interval()) {
        let mut writer = Writer { lake: lake.clone(), key, done: false };
        background::spawn(async move {
            while let Some(table) = writer.next().await {
                writer.write(&table).await;
            }
        });
    }
}

/// The task that writes a pointer until nothing newer is there.
struct Writer {
    lake: Lake,
    key: Key,
    done: bool,
}

impl Writer {
    /// The newest version to write, when it is time to.
    async fn next(&mut self) -> Option<Table> {
        let written = {
            let mut slots = self.lake.pointers().slots();
            let slot = slots.get_mut(&self.key)?;
            if slot.next.is_none() {
                slot.has_writer = false;
                self.done = true;
                return None;
            }
            slot.written
        };
        if let Some(written) = written {
            tokio::time::sleep_until(written + self.lake.storage().overwrite_interval()).await;
        }
        let next = self.lake.pointers().slots().get_mut(&self.key).and_then(|slot| slot.next.take());
        next.map(|version| Table::cached(self.lake.clone(), version))
    }

    /// A failure is ignored: the commit is done, readers find the newest version without either, and the next commit
    /// writes both again.
    async fn write(&self, table: &Table) {
        match self.key.1 {
            Pointer::Hint => write_hint(table).await,
            Pointer::Head => {
                let _ = head::write(table).await;
            }
        }
        if let Some(slot) = self.lake.pointers().slots().get_mut(&self.key) {
            slot.written = Some(Instant::now());
        }
    }
}

/// A task that ends early, with its runtime, leaves the slot to the next commit.
impl Drop for Writer {
    fn drop(&mut self) {
        if !self.done {
            self.lake.pointers().slots().remove(&self.key);
        }
    }
}

async fn write_hint(table: &Table) {
    // The version committed after this one, by this process, writes its own.
    if table.lake().has_newer(table.name(), table.version()) {
        return;
    }
    let version = Bytes::from(table.version().to_string());
    let _ = table.lake().storage().write(&hint_uri(table.location()), version).await;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use timelake_format::layout::head_uri;

    use super::*;
    use crate::AppendOptions;
    use crate::storage::Storage;
    use crate::testing::{FaultyStore, T0, batch, opts, reopen, schema};

    const SECOND: Duration = Duration::from_secs(1);

    /// A lake on a store that takes one write a second to the same object, with 40 ms for each request.
    fn slow_lake() -> (Lake, Arc<FaultyStore>) {
        let store = Arc::new(FaultyStore::default());
        store.set_latency(Duration::from_millis(40));
        let storage = Storage::from_store(store.clone(), "memory://test").with_overwrite_interval(SECOND);
        (Lake::with_storage(storage, "memory://test/wh"), store)
    }

    async fn append(table: Table, i: i64) -> Table {
        let options = AppendOptions { maintain: Some(false), ..Default::default() };
        table.append(&[batch(&[(T0 + i, 1, 1.0)])], options).await.unwrap().0
    }

    /// The versions that the hint and the head name.
    async fn named(table: &Table) -> (u64, u64) {
        let storage = table.lake().storage();
        let hint = storage.read(&hint_uri(table.location())).await.unwrap();
        let head = head::stored_version(table).await.unwrap();
        (std::str::from_utf8(&hint).unwrap().parse().unwrap(), head.unwrap())
    }

    /// #469: a table with several commits a second writes its hint and its head once a second, and doesn't wait for it.
    #[tokio::test(start_paused = true)]
    async fn the_hint_and_the_head_are_written_once_a_second() {
        let (lake, store) = slow_lake();
        let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        tokio::time::sleep(SECOND).await;

        let started = Instant::now();
        table = append(table, 0).await;
        let one = started.elapsed();
        for i in 1..40 {
            table = append(table, i).await;
        }
        let took = started.elapsed();
        assert!(took < one * 41, "none waits for the hint or the head: {one:?}, then {took:?}");
        assert!(took > 4 * SECOND && took < 40 * SECOND, "several commits a second: {took:?}");
        crate::flush().await;
        assert_eq!(named(&table).await, (41, 41), "the newest version, once the writes are done");

        for uri in [hint_uri(table.location()), head_uri(table.location())] {
            let name = uri.rsplit('/').next().unwrap();
            let written: Vec<_> = store.written_at(name).into_iter().filter(|at| *at > started).collect();
            // The append and the requests of one head take 240 ms.
            let first = written[0] - started;
            assert!(first < SECOND / 2, "{name}: the first one after a pause doesn't wait: {first:?}");
            assert!(written.windows(2).all(|two| two[1] - two[0] >= SECOND), "{name}: {written:?}");
            let most = usize::try_from(took.as_secs()).unwrap() + 2;
            assert!((most - 3..=most).contains(&written.len()), "{name}: {} in {took:?}", written.len());
        }
    }

    /// Without an interval, each state is written as soon as the one before is.
    #[tokio::test(start_paused = true)]
    async fn without_an_interval_nothing_waits() {
        let store = Arc::new(FaultyStore::default());
        let mut table = reopen(&store).create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let started = Instant::now();
        for i in 0..5 {
            table = append(table, i).await;
            crate::flush().await;
            assert_eq!(named(&table).await, (table.version(), table.version()));
        }
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(table.lake().pointers().slots().values().all(|slot| !slot.has_writer));
    }

    /// Two processes that commit in turns: the head of the one that was second is written, too, a second later.
    #[tokio::test(start_paused = true)]
    async fn another_writers_head_doesnt_stop_this_ones() {
        let (lake, store) = slow_lake();
        lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let storage = Storage::from_store(store.clone(), "memory://test").with_overwrite_interval(SECOND);
        let lakes = [lake, Lake::with_storage(storage, "memory://test/wh")];
        for i in 0..20 {
            let table = lakes[i % 2].table("iot.r").await.unwrap();
            append(table, i64::try_from(i).unwrap()).await;
        }
        crate::flush().await;
        let table = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!((table.version(), named(&table).await.1), (21, 21));
    }

    /// A process can use one runtime after another. What waited in the first one is left to the next commit.
    #[test]
    fn a_writer_that_ends_with_its_runtime_leaves_the_next_one_to_others() {
        let runtime = || tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        let (lake, _) = slow_lake();
        let table = runtime().block_on(async {
            let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            for i in 0..3 {
                table = append(table, i).await;
            }
            table
        });
        assert!(lake.pointers().slots().is_empty(), "the task is gone");
        runtime().block_on(async {
            let table = append(table, 3).await;
            crate::flush().await;
            assert_eq!(named(&table).await, (5, 5));
        });
    }
}
