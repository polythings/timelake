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
    /// The numbers of those that haven't finished, and weren't dropped.
    open: BTreeSet<u64>,
}

fn writes() -> MutexGuard<'static, Writes> {
    WRITES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A write that is open until it completes or is dropped with its runtime.
struct Open {
    number: u64,
    /// For the message of a test's flush that waits for this one too long.
    #[cfg(test)]
    _open: crate::testing::waits::Open,
}

impl Open {
    #[track_caller]
    fn start() -> Self {
        let mut writes = writes();
        let number = writes.started;
        writes.started += 1;
        writes.open.insert(number);
        Self {
            number,
            #[cfg(test)]
            _open: crate::testing::waits::Open::write(std::panic::Location::caller()),
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        writes().open.remove(&self.number);
        FINISHED.notify_waiters();
    }
}

/// Runs `task` on the current Tokio runtime without waiting for it.
#[track_caller]
pub(crate) fn spawn(task: impl Future<Output = ()> + Send + 'static) {
    let open = Open::start();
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
    let started = writes().started;
    #[cfg(test)]
    let watch = crate::testing::waits::Watch::new(|| FINISHED.notify_waiters());
    loop {
        let finished = FINISHED.notified();
        if writes().open.first().is_none_or(|&oldest| oldest >= started) {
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
}
