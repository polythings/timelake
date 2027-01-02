//! What a flush waits for in tests. [`crate::flush`] waits for the background writes that the whole test process has
//! started before. So a test that holds one of them at the store and flushes waits for itself, and so does every other
//! test that flushes. Only the test with the mistake fails, and its writes end with it. The others go on: on a loaded
//! machine, a flush can wait long for their writes though nobody made a mistake.

use std::collections::BTreeMap;
use std::panic::Location;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, Once, PoisonError};
use std::time::{Duration, Instant};

use tokio::runtime::{Handle, Id};

/// How long a flush waits for one write of its own test.
const LIMIT: Duration = Duration::from_secs(20);

/// What is written in the background or held at a store now.
static OPEN: Mutex<BTreeMap<usize, Entry>> = Mutex::new(BTreeMap::new());

struct Entry {
    test: (Test, u32),
    what: String,
    in_background: bool,
    since: Instant,
}

/// Which test it is: the one with this runtime. The threads of a runtime that has several are called the same in every
/// test.
#[derive(PartialEq, Eq)]
enum Test {
    Runtime(Id),
    /// Without a runtime, the thread's name.
    Thread(String),
}

fn open() -> MutexGuard<'static, BTreeMap<usize, Entry>> {
    OPEN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The test that runs on this thread, and which of its processes.
fn this_test() -> (Test, u32) {
    let thread = || std::thread::current().name().unwrap_or_default().to_string();
    let test = Handle::try_current().map_or_else(|_| Test::Thread(thread()), |runtime| Test::Runtime(runtime.id()));
    (test, crate::background::process())
}

/// One entry of [`OPEN`], until it is dropped.
pub(crate) struct Open(usize);

impl Open {
    fn new(what: String, in_background: bool) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT.fetch_add(1, Ordering::SeqCst);
        open().insert(id, Entry { test: this_test(), what, in_background, since: Instant::now() });
        Self(id)
    }

    /// A write in the background, started at `at`.
    pub(crate) fn write(at: &Location<'_>) -> Self {
        Self::new(format!("the background write of {}:{}", at.file(), at.line()), true)
    }

    /// A request that waits at a store until its test releases it.
    pub(crate) fn held(request: impl std::fmt::Debug, path: &str) -> Self {
        Self::new(format!("the held request {request:?} {path}"), false)
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        open().remove(&self.0);
    }
}

/// Whether a background write that this test started isn't finished yet.
pub(crate) fn writes_in_background() -> bool {
    let test = this_test();
    open().values().any(|entry| entry.in_background && entry.test == test)
}

/// The time that a flush has waited. It's the real one: the clock of a test can stand still.
pub(crate) struct Watch(Instant);

impl Watch {
    /// `wake` is called every second from now on, so that a flush that nothing else wakes looks at the time.
    pub(crate) fn new(wake: fn()) -> Self {
        static TICKER: Once = Once::new();
        TICKER.call_once(|| {
            std::thread::spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                    wake();
                }
            });
        });
        Self(Instant::now())
    }

    /// Fails the test if its flush has waited for too long.
    pub(crate) fn check(&self) {
        if let Some(message) = too_long(self.0, Instant::now()) {
            panic!("{message}");
        }
    }
}

/// What to say about a flush of this test that waits since `start`, if it has waited too long for a write of its own.
fn too_long(start: Instant, now: Instant) -> Option<String> {
    let (test, open) = (this_test(), open());
    // A write that began before the flush can be held after that.
    let counts = |entry: &&Entry| entry.test == test && (!entry.in_background || entry.since <= start);
    let own: Vec<_> = open.values().filter(counts).collect();
    let waited = own.iter().map(|entry| now.saturating_duration_since(start.max(entry.since))).max()?;
    let list: Vec<_> = own.iter().map(|entry| format!("- {}", entry.what)).collect();
    (waited >= LIMIT).then(|| {
        format!(
            "timelake::flush() has waited for {} s. It waits for every background write that this process started \
             before, also for one that the test holds: release the request first, or don't flush. Not finished yet in \
             this test:\n{}",
            waited.as_secs(),
            list.join("\n")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Op, faulty_lake};

    /// Two tests with several threads each, whose names are the same.
    #[test]
    fn a_flush_fails_only_for_a_write_of_its_own_test() {
        let runtime = || tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
        let (own, other) = (runtime(), runtime());
        let too_long = |runtime: &tokio::runtime::Runtime, start: Instant, waited: Duration| {
            runtime.block_on(runtime.spawn(async move { too_long(start, start + waited) })).unwrap()
        };
        let before = Instant::now();
        let held = own.block_on(own.spawn(async { Open::held("Put", "iot/r/metadata/timelake-head") })).unwrap();
        let start = Instant::now();

        assert_eq!(too_long(&own, start, LIMIT / 2), None);
        let message = too_long(&own, start, LIMIT).expect("it waits for itself");
        let what = "Not finished yet in this test:\n- the held request \"Put\" iot/r/metadata/timelake-head";
        assert!(message.ends_with(what), "{message}");
        assert_eq!(too_long(&other, start, 100 * LIMIT), None, "it waits for another test");
        assert_eq!(too_long(&own, before, LIMIT), None, "the write is newer than the flush");

        assert!(!own.block_on(async { writes_in_background() }), "it is no background write");
        drop(held);
        assert_eq!(too_long(&own, start, LIMIT), None);

        let write = own.block_on(own.spawn(async { Open::write(Location::caller()) })).unwrap();
        assert_eq!(too_long(&own, start, 100 * LIMIT), None, "a flush doesn't wait for a write that began after it");
        assert!(too_long(&own, Instant::now(), LIMIT).is_some());
        drop(write);
    }
    /// If another test keeps the flush waiting, a request that this one holds isn't to blame: no flush waits for it.
    #[tokio::test]
    async fn a_held_request_in_the_foreground_fails_no_flush() {
        let (lake, store) = faulty_lake();
        let mut held = store.hold(Op::Get, "none");
        let read = tokio::spawn(async move { lake.storage().read("memory://test/wh/none").await });
        held.arrived().await;
        let start = Instant::now();
        assert_eq!(too_long(start, start + 100 * LIMIT), None);
        held.release();
        assert!(read.await.unwrap().is_err());
    }
}
