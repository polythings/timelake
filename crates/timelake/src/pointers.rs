//! The two objects of a table that every commit overwrites: the version hint and the head.
//!
//! Both only save readers requests, so a commit doesn't wait for them, unless its lake says so
//! ([`crate::storage::BACKGROUND_WRITES_OPTION`]). They are written in the background, each by one task at a time, and a
//! state that a newer commit has replaced by then is skipped. Some stores take about one write a
//! second to the same object, so there the task waits that long between two of them
//! ([`crate::storage::OVERWRITE_INTERVAL_OPTION`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use timelake_format::layout::{head_uri, hint_uri};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};

use crate::error::Result;
use crate::lake::Lake;
use crate::table::{Table, TableVersion};
use crate::{background, head};

/// How often a task that writes a pointer shows that its runtime runs, and how often a commit that waits for it looks.
const BEAT: Duration = Duration::from_secs(1);

/// A task that hasn't shown it for this long is replaced: a program can have several runtimes, and stop driving one
/// without dropping it. The queue of commits gives up on such a runtime as soon.
///
/// A process that was paused as a whole for longer can have two such tasks for a moment. Where writes are conditional,
/// neither replaces a newer state. In a store without `ETag`s, a request that the old one had sent can come last.
const GONE_AFTER: Duration = Duration::from_secs(6);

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
    /// The task that writes what is in `next`.
    writer: Option<OnDuty>,
}

#[derive(Debug)]
struct OnDuty {
    number: u64,
    /// When it last showed that its runtime runs.
    seen: Instant,
}

impl Slot {
    fn has_running_writer(&self) -> bool {
        self.writer.as_ref().is_some_and(|writer| writer.seen.elapsed() < GONE_AFTER)
    }
}

impl Pointers {
    fn slots(&self) -> MutexGuard<'_, HashMap<Key, Slot>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes `table`'s version as the next to be written, unless a newer one is. Returns the number of the task that has
    /// to be started for it, if none runs, and what tells how the write ended. Slots that nothing depends on any more are
    /// removed.
    fn put(&self, key: &Key, table: &Table, interval: Duration) -> (Option<u64>, oneshot::Receiver<Written>) {
        static STARTED: AtomicU64 = AtomicU64::new(0);
        let mut slots = self.slots();
        let recent = |slot: &Slot| slot.written.is_some_and(|at| at.elapsed() < interval);
        slots.retain(|_, slot| slot.writer.is_some() || recent(slot));
        let slot = slots.entry(key.clone()).or_default();
        if slot.next.as_ref().is_none_or(|next| !next.is_newer(table)) {
            slot.next = Some(table.without_lake());
        }
        let (waits, written) = oneshot::channel();
        slot.waiting.push(waits);
        let number = (!slot.has_running_writer()).then(|| STARTED.fetch_add(1, Ordering::Relaxed));
        if let Some(number) = number {
            slot.writer = Some(OnDuty { number, seen: Instant::now() });
        }
        (number, written)
    }

    fn has_running_writer(&self, key: &Key) -> bool {
        self.slots().get(key).is_some_and(Slot::has_running_writer)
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
    let key = (table.location().to_string(), pointer);
    let uri = match pointer {
        Pointer::Hint => hint_uri(table.location()),
        Pointer::Head => head_uri(table.location()),
    };
    let written = hand_over(table, &key);
    let table = table.clone();
    background::spawn(uri, async move { outcome(&table, &key, written).await })
}

/// Leaves `table`'s version to the task that writes the pointer, and starts one if none runs. Returns what tells how the
/// write ended.
fn hand_over(table: &Table, key: &Key) -> oneshot::Receiver<Written> {
    let lake = table.lake();
    let (number, written) = lake.pointers().put(key, table, lake.storage().overwrite_interval());
    if let Some(number) = number {
        let writer = Writer { lake: lake.clone(), key: key.clone(), number };
        tokio::spawn(background::part_of_writes(writer.run()));
    }
    written
}

/// How the write of `table`'s version ended. If the task that had it is gone, or its runtime stands still, another one
/// gets it.
async fn outcome(table: &Table, key: &Key, mut written: oneshot::Receiver<Written>) -> Written {
    let mut ended = false;
    loop {
        match timeout(BEAT, &mut written).await {
            Ok(Ok(written)) => return written,
            Ok(Err(_)) if ended => return Err("the tasks that were writing it have ended".to_string()),
            Ok(Err(_)) => ended = true,
            Err(_) if table.lake().pointers().has_running_writer(key) => continue,
            Err(_) => {}
        }
        written = hand_over(table, key);
    }
}

/// The task that writes a pointer until nothing newer is there, or another task has replaced it.
struct Writer {
    lake: Lake,
    key: Key,
    number: u64,
}

impl Writer {
    async fn run(self) {
        while let Some((table, waiting)) = self.next().await {
            let written = self.seen_during(self.write(&table)).await;
            for commit in waiting {
                let _ = commit.send(written.clone());
            }
        }
    }

    /// Its slot, unless another task has it by now.
    fn own<'s>(&self, slots: &'s mut HashMap<Key, Slot>) -> Option<&'s mut Slot> {
        slots.get_mut(&self.key).filter(|slot| slot.writer.as_ref().is_some_and(|writer| writer.number == self.number))
    }

    /// Does `work`, and shows meanwhile that this runtime runs.
    async fn seen_during<T>(&self, work: impl Future<Output = T>) -> T {
        let mut work = std::pin::pin!(work);
        loop {
            if let Some(writer) = self.own(&mut self.lake.pointers().slots()).and_then(|slot| slot.writer.as_mut()) {
                writer.seen = Instant::now();
            }
            if let Ok(done) = timeout(BEAT, &mut work).await {
                return done;
            }
        }
    }

    /// The newest version to write, when it is time to, and those who wait for it.
    async fn next(&self) -> Option<(Table, Vec<oneshot::Sender<Written>>)> {
        let written = {
            let mut slots = self.lake.pointers().slots();
            let slot = self.own(&mut slots)?;
            if slot.next.is_none() {
                slot.writer = None;
                return None;
            }
            slot.written
        };
        if let Some(written) = written {
            let time = written + self.lake.storage().overwrite_interval();
            self.seen_during(tokio::time::sleep_until(time)).await;
        }
        let mut slots = self.lake.pointers().slots();
        let slot = self.own(&mut slots)?;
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
        let mut slots = self.lake.pointers().slots();
        if self.own(&mut slots).is_some() {
            slots.remove(&self.key);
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

    use tokio::runtime::Runtime;

    use super::*;
    use crate::AppendOptions;
    use crate::background::OtherProcess;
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
        assert!(table.lake().pointers().slots().values().all(|slot| slot.writer.is_none()));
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

    /// A runtime that nobody drives any more. An append of version 2 on it is done, and its task has begun to write the
    /// head. Its writes stay open, which a flush of another test isn't to wait for.
    fn idle_writer(store: &FaultyStore, table: &Table) -> Runtime {
        let mut held = store.hold(crate::testing::Op::Put, "timelake-head");
        let table = table.clone();
        let appends = move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.spawn(OtherProcess::new().run(append(table, 0)));
            runtime.block_on(held.arrived());
            held.release();
            runtime
        };
        std::thread::spawn(appends).join().unwrap()
    }

    /// Drives `runtime` for long enough to do all it can.
    fn go_on(runtime: Runtime) {
        let wait = async { tokio::time::sleep(Duration::from_millis(50)).await };
        std::thread::spawn(move || runtime.block_on(wait)).join().unwrap();
    }

    /// A program can have two runtimes, one of which nobody drives any more. If the task that writes the hint or the head
    /// is on that one, commits on the other don't leave their states to it for good.
    #[tokio::test(start_paused = true)]
    async fn a_writer_whose_runtime_does_not_run_is_replaced() {
        for waits in [false, true] {
            let store = Arc::new(FaultyStore::default());
            let storage = Storage::from_store(store.clone(), "memory://test");
            let storage = if waits { storage.without_background_writes() } else { storage };
            let lake = Lake::with_storage(storage, "memory://test/wh");
            let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            crate::flush().await;
            let idle = idle_writer(&store, &table);
            // A flush would also wait for the writes of the runtime that stands still.
            let commits = async {
                let mut table = lake.table("iot.r").await.unwrap();
                assert_eq!(table.version(), 2);
                for i in 1..4 {
                    let started = Instant::now();
                    table = append(table, i).await;
                    crate::flush().await;
                    assert_eq!(named(&table).await, (table.version(), table.version()));
                    let limit = if i == 1 { GONE_AFTER + 2 * BEAT } else { SECOND };
                    assert!(started.elapsed() <= limit, "commit {i}: {:?}", started.elapsed());
                }
            };
            OtherProcess::new().run(commits).await;
            go_on(idle);
            assert_eq!(named(&table).await, (5, 5), "waits: {waits}");
        }
    }

    /// A task that was replaced while its runtime stood still takes nothing that the new one is to write.
    #[tokio::test(start_paused = true)]
    async fn a_writer_that_was_replaced_ends() {
        let store = Arc::new(FaultyStore::default());
        let table = reopen(&store).create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let idle = idle_writer(&store, &table);
        let commits = async {
            let table = append(table.lake().table("iot.r").await.unwrap(), 1).await;
            crate::flush().await;
            let mut held = store.hold(crate::testing::Op::Put, "timelake-head");
            let table = append(table, 2).await;
            held.arrived().await;
            let table = append(table, 3).await;
            go_on(idle);
            assert_eq!(named(&table).await.1, 3, "the new task still writes version 4");
            held.release();
            crate::flush().await;
            assert_eq!(named(&table).await, (5, 5));
        };
        OtherProcess::new().run(commits).await;
    }

    /// If the runtime of the task ends, commits on another one that wait for it start a new one at once.
    #[tokio::test(start_paused = true)]
    async fn a_writer_whose_runtime_ends_is_replaced_for_those_who_wait() {
        let store = Arc::new(FaultyStore::default());
        let table = reopen(&store).create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let idle = idle_writer(&store, &table);
        let commits = async {
            let table = append(table.lake().table("iot.r").await.unwrap(), 1).await;
            let started = Instant::now();
            idle.shutdown_background();
            assert_eq!(crate::flush().await, crate::Flushed::default());
            assert!(started.elapsed() < GONE_AFTER, "{:?}", started.elapsed());
            assert_eq!(named(&table).await, (3, 3));
        };
        OtherProcess::new().run(commits).await;
    }

    /// A write that takes long isn't a runtime that stands still: nobody writes the same beside it.
    #[tokio::test(start_paused = true)]
    async fn a_slow_write_is_not_replaced() {
        let store = Arc::new(FaultyStore::default());
        let table = reopen(&store).create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let before = ["version-hint.text", "timelake-head"].map(|name| store.written_at(name).len());
        let held = ["version-hint.text", "timelake-head"].map(|name| store.hold(crate::testing::Op::Put, name));
        let table = append(table, 0).await;
        tokio::time::sleep(5 * GONE_AFTER).await;
        for held in held {
            held.release();
        }
        crate::flush().await;
        assert_eq!(named(&table).await, (2, 2));
        let after = ["version-hint.text", "timelake-head"].map(|name| store.written_at(name).len());
        assert_eq!(after, before.map(|n| n + 1));
    }
}
