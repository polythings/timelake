//! What a flush waits for in tests. [`crate::flush`] waits for the background writes of the whole test process. So a
//! test that holds one of them at the store and flushes waits for itself, and so does every other test that flushes.

use std::collections::BTreeMap;
use std::panic::Location;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, Once, PoisonError};
use std::time::{Duration, Instant};

/// How long a flush waits for writes of its own test. For those of others it waits twice as long, so that only the test
/// with the mistake fails: its writes end with it.
const LIMIT: Duration = Duration::from_secs(20);

/// What is written in the background or held at a store now.
static OPEN: Mutex<BTreeMap<usize, Entry>> = Mutex::new(BTreeMap::new());

struct Entry {
    test: String,
    what: String,
    in_background: bool,
}

fn open() -> MutexGuard<'static, BTreeMap<usize, Entry>> {
    OPEN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The test that runs on this thread.
fn this_test() -> String {
    std::thread::current().name().unwrap_or("a thread without a name").to_string()
}

/// One entry of [`OPEN`], until it is dropped.
pub(crate) struct Open(usize);

impl Open {
    fn new(what: String, in_background: bool) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT.fetch_add(1, Ordering::SeqCst);
        open().insert(id, Entry { test: this_test(), what, in_background });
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
        if let Some(message) = too_long(self.0.elapsed()) {
            panic!("{message}");
        }
    }
}

/// What to say about a flush of this test that has `waited` for so long, if that is too long.
fn too_long(waited: Duration) -> Option<String> {
    let (test, open) = (this_test(), open());
    let limit = if open.values().any(|entry| entry.test == test) { LIMIT } else { 2 * LIMIT };
    let list: Vec<_> = open.values().map(|entry| format!("- {}, of {}", entry.what, entry.test)).collect();
    (waited >= limit).then(|| {
        format!(
            "timelake::flush() has waited for {} s. It waits for every background write of this process, also for one \
             that a test holds: release the request first, or don't flush. Not finished yet:\n{}",
            waited.as_secs(),
            list.join("\n")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_flush_that_waits_too_long_says_for_what() {
        let name = "testing::waits::tests::a_flush_that_waits_too_long_says_for_what";
        assert_eq!(too_long(LIMIT), None, "waits for others only");
        assert!(too_long(2 * LIMIT).is_some());

        let held = Open::held("Put", "wh/iot/r/metadata/timelake-head");
        assert_eq!(too_long(LIMIT / 2), None);
        let message = too_long(LIMIT).expect("waits for itself");
        assert!(message.contains(&format!("the held request \"Put\" wh/iot/r/metadata/timelake-head, of {name}")));
        assert!(!writes_in_background());
        drop(held);
        assert_eq!(too_long(LIMIT), None);
    }
}
