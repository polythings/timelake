//! The two objects of a table that every commit overwrites: the version hint and the head.
//!
//! Both only save readers requests, so a commit doesn't wait for them, unless its lake says so
//! ([`crate::storage::BACKGROUND_WRITES_OPTION`]). They are written in the background, each by one task at a time, and a
//! state that a newer commit has replaced by then is skipped. Some stores take about one write a
//! second to the same object, so there the task waits that long between two of them
//! ([`crate::storage::OVERWRITE_INTERVAL_OPTION`]).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use timelake_format::layout::{head_uri, hint_uri};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::error::Result;
use crate::lake::Lake;
use crate::table::{Table, TableVersion};
use crate::{background, head};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Pointer {
    Hint,
    Head,
}

/// How a write ended, with the error's message.
type Written = std::result::Result<(), String>;

/// A pointer of the table at a location.
type Key = (String, Pointer);

/// The pointers of a lake's tables that this process has written, or is about to. Nothing in it may hold the lake.
#[derive(Debug, Default)]
pub(crate) struct Pointers(Mutex<HashMap<Key, Slot>>);

#[derive(Debug, Default)]
struct Slot {
    /// The version to write next.
    next: Option<TableVersion>,
    /// Those who hear how that write ended: one for each commit that waited for it.
    waiting: Vec<oneshot::Sender<Written>>,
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
    /// new task, and what tells how the write ended. Slots that nothing depends on any more are removed.
    fn put(&self, key: &Key, table: &Table, interval: Duration) -> (bool, oneshot::Receiver<Written>) {
        let mut slots = self.slots();
        let recent = |slot: &Slot| slot.written.is_some_and(|at| at.elapsed() < interval);
        slots.retain(|_, slot| slot.has_writer || recent(slot));
        let slot = slots.entry(key.clone()).or_default();
        if slot.next.as_ref().is_none_or(|next| !next.is_newer(table)) {
            slot.next = Some(table.without_lake());
        }
        let (waits, written) = oneshot::channel();
        slot.waiting.push(waits);
        (!std::mem::replace(&mut slot.has_writer, true), written)
    }
}

/// Writes the version hint and the head of `table` in the background, once the store takes them. The commit is done:
/// readers find the newest version without either, so a failure isn't one of the commit. [`background::flush`] reports it,
/// and the next commit writes both again.
pub(crate) fn update(table: &Table) -> [JoinHandle<()>; 2] {
    [update_one(table, Pointer::Hint), update_one(table, Pointer::Head)]
}

/// Writes the head of `table` in the background, once the store takes it.
pub(crate) fn update_head(table: &Table) -> JoinHandle<()> {
    update_one(table, Pointer::Head)
}

/// Each commit has a background write of its own, which ends with the write that has its version or a newer one. So a
/// flush waits for the commits before it, and not for those that come later.
fn update_one(table: &Table, pointer: Pointer) -> JoinHandle<()> {
    let lake = table.lake();
    let key = (table.location().to_string(), pointer);
    let (needs_writer, written) = lake.pointers().put(&key, table, lake.storage().overwrite_interval());
    if needs_writer {
        let mut writer = Writer { lake: lake.clone(), key, done: false };
        tokio::spawn(background::part_of_writes(async move {
            while let Some((table, waiting)) = writer.next().await {
                let written = writer.write(&table).await;
                for commit in waiting {
                    let _ = commit.send(written.clone());
                }
            }
        }));
    }
    let uri = match pointer {
        Pointer::Hint => hint_uri(table.location()),
        Pointer::Head => head_uri(table.location()),
    };
    background::spawn(uri, async move {
        written.await.unwrap_or_else(|_| Err("the runtime that was writing it has ended".to_string()))
    })
}

/// The task that writes a pointer until nothing newer is there.
struct Writer {
    lake: Lake,
    key: Key,
    done: bool,
}

impl Writer {
    /// The newest version to write, when it is time to, and those who wait for it.
    async fn next(&mut self) -> Option<(Table, Vec<oneshot::Sender<Written>>)> {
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
        let mut slots = self.lake.pointers().slots();
        let slot = slots.get_mut(&self.key)?;
        let version = slot.next.take()?;
        Some((Table::cached(self.lake.clone(), version), std::mem::take(&mut slot.waiting)))
    }

    async fn write(&self, table: &Table) -> Written {
        let written = match self.key.1 {
            Pointer::Hint => write_hint(table).await,
            Pointer::Head => head::write(table).await,
        };
        if let Some(slot) = self.lake.pointers().slots().get_mut(&self.key) {
            slot.written = Some(Instant::now());
        }
        written.map_err(|e| e.to_string())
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

async fn write_hint(table: &Table) -> Result<()> {
    // The version committed after this one, by this process, writes its own. One of another process may have done so.
    if table.lake().has_newer(table.name(), table.version()) {
        return Ok(());
    }
    table.lake().raise_hint_to(table).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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

    /// A commit that waits for its hint and head also waits until the store takes them again.
    #[tokio::test(start_paused = true)]
    async fn a_commit_that_waits_for_both_waits_for_the_interval() {
        let store = Arc::new(FaultyStore::default());
        let storage = Storage::from_store(store.clone(), "memory://test").with_overwrite_interval(SECOND);
        let lake = Lake::with_storage(storage.without_background_writes(), "memory://test/wh");
        let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for i in 0..4 {
            let started = Instant::now();
            table = append(table, i).await;
            assert_eq!(named(&table).await, (table.version(), table.version()));
            assert!(started.elapsed() <= SECOND, "{:?}", started.elapsed());
        }
        // Two at once: both return when the newer one's state is written.
        let started = Instant::now();
        let (one, other) = futures::join!(append(table.clone(), 5), append(table.clone(), 6));
        let newest = one.version().max(other.version());
        assert_eq!(named(&table).await, (newest, newest));
        assert!(started.elapsed() <= 2 * SECOND, "{:?}", started.elapsed());
    }

    /// The writer of a table that gets commits all the time never ends, but a flush waits only for those before it.
    #[tokio::test(start_paused = true)]
    async fn a_flush_ends_while_commits_go_on() {
        let (lake, _store) = slow_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let busy = {
            let table = table.clone();
            tokio::spawn(async move {
                for i in 0..200 {
                    append(table.clone(), i).await;
                }
            })
        };
        tokio::time::sleep(SECOND).await;
        let before = lake.table("iot.r").await.unwrap().version();
        crate::flush().await;
        assert!(!busy.is_finished());
        let (hint, head) = named(&table).await;
        assert!(hint >= before && head >= before, "{before} {hint} {head}");
        busy.await.unwrap();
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

    /// A store without `ETag`s takes the write that comes last. That of an older commit of this process isn't sent beside
    /// that of a newer one, so it can't come last. On other stores, many at once could keep the newest one out until it
    /// gave up (#690).
    #[tokio::test]
    async fn a_late_write_of_an_older_commit_is_not_the_last() {
        for (name, e_tags) in [
            ("version-hint.text", false),
            ("version-hint.text", true),
            ("timelake-head", false),
            ("timelake-head", true),
        ] {
            let store = Arc::new(FaultyStore::default());
            if !e_tags {
                store.forget_e_tags();
            }
            let mut table = reopen(&store).create_table("iot.r", &schema(), opts()).await.unwrap();
            crate::flush().await;
            let mut late = store.hold(crate::testing::Op::Put, name);
            table = append(table, 0).await;
            late.arrived().await;
            for i in 1..12 {
                table = append(table, i).await;
            }
            // Long enough for a write that doesn't wait for the held one.
            tokio::time::sleep(Duration::from_millis(50)).await;
            late.release();
            crate::flush().await;
            assert_eq!(named(&table).await, (13, 13), "{name}, with ETags: {e_tags}");
        }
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
