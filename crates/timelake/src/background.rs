//! Writes that finish after the call that started them returns. A commit is done once its
//! metadata is written; updating the version hint and the head after that are only shortcuts for
//! readers, so a commit doesn't wait for them (spec 2, P4).

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;

/// The background writes of this process.
static WRITES: Mutex<Writes> = Mutex::new(Writes { started: 0, open: BTreeSet::new() });
static FINISHED: Notify = Notify::const_new();

struct Writes {
    started: u64,
    /// The [`process`] and number of those that haven't finished, and weren't dropped.
    open: BTreeSet<(u32, u64)>,
}

fn writes() -> MutexGuard<'static, Writes> {
    WRITES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The process that runs this: always this one, except in tests, which can have [others](OtherProcess).
#[cfg(not(test))]
const fn process() -> u32 {
    0
}

#[cfg(test)]
pub(crate) fn process() -> u32 {
    PROCESS.try_get().unwrap_or(0)
}

/// A write that is open until it completes or is dropped with its runtime.
struct Open {
    process: u32,
    number: u64,
    /// For the message of a test's flush that waits for this one too long.
    #[cfg(test)]
    _entry: crate::testing::waits::Open,
}

impl Open {
    #[track_caller]
    fn start() -> Self {
        let mut writes = writes();
        let (process, number) = (process(), writes.started);
        writes.started += 1;
        writes.open.insert((process, number));
        Self {
            process,
            number,
            #[cfg(test)]
            _entry: crate::testing::waits::Open::write(std::panic::Location::caller()),
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        writes().open.remove(&(self.process, self.number));
        FINISHED.notify_waiters();
    }
}

#[cfg(test)]
tokio::task_local! {
    static PROCESS: u32;
    /// Set in a background write.
    static IN_BACKGROUND: ();
}

/// Work of another process, as far as a test goes. A [`flush`] in one process doesn't wait for the background writes of
/// another. They can wait for a request that the test holds.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct OtherProcess(u32);

#[cfg(test)]
impl OtherProcess {
    pub(crate) fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);
        Self(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }

    pub(crate) async fn run<T>(self, work: impl Future<Output = T>) -> T {
        PROCESS.scope(self.0, work).await
    }
}

/// Whether a background write runs this.
#[cfg(test)]
pub(crate) fn is_current() -> bool {
    IN_BACKGROUND.try_with(|()| ()).is_ok()
}

/// Runs `task` on the current Tokio runtime without waiting for it.
#[track_caller]
pub(crate) fn spawn(task: impl Future<Output = ()> + Send + 'static) {
    let open = Open::start();
    #[cfg(test)]
    let task = IN_BACKGROUND.scope((), PROCESS.scope(open.process, task));
    tokio::spawn(async move {
        task.await;
        drop(open);
    });
}

/// Waits for the background writes that this process has started so far, but not for those of commits that
/// come later. Call it after the last commit and before the process exits, or that commit's version hint and
/// head may not be updated: readers still find the newest version, but need extra requests to do so. After an
/// earlier commit, they may not be either, since a write leaves its work to a newer commit of the same table.
/// The CLI and the Python package call it for you.
pub async fn flush() {
    let (process, started) = (process(), writes().started);
    #[cfg(test)]
    let watch = crate::testing::waits::Watch::new(|| FINISHED.notify_waiters());
    loop {
        let finished = FINISHED.notified();
        if writes().open.range((process, 0)..(process, started)).next().is_none() {
            return;
        }
        #[cfg(test)]
        watch.check();
        finished.await;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::oneshot;

    use super::*;

    /// A write that goes on until the sender is used or dropped.
    fn held() -> oneshot::Sender<()> {
        let (done, wait) = oneshot::channel();
        spawn(async move { drop(wait.await) });
        done
    }

    /// In a process that commits all the time, there is always one that has just started.
    #[tokio::test]
    async fn a_flush_waits_for_the_writes_before_it_only() {
        let before = held();
        let mut flushed = std::pin::pin!(flush());
        let early = tokio::time::timeout(Duration::from_millis(50), &mut flushed).await;
        assert!(early.is_err(), "a write from before the flush is open");
        let after = held();
        before.send(()).unwrap();
        let limit = Duration::from_secs(60);
        tokio::time::timeout(limit, flushed).await.expect("the flush waits for a write that started after it");
        drop(after);
    }

    #[tokio::test]
    async fn a_flush_waits_for_no_other_process() {
        let (own, other) = (OtherProcess::new(), OtherProcess::new());
        let write = other.run(async { held() }).await;
        let limit = Duration::from_secs(60);
        tokio::time::timeout(limit, own.run(flush())).await.expect("the flush waits for another process's write");
        let early = tokio::time::timeout(Duration::from_millis(50), other.run(flush())).await;
        assert!(early.is_err(), "its own write is open");
        write.send(()).unwrap();
        tokio::time::timeout(limit, other.run(flush())).await.unwrap();
    }
}
