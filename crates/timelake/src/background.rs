//! Writes that finish after the call that started them returns. A commit is done once its
//! metadata is written; updating the version hint and the head after that are only shortcuts for
//! readers, so a commit doesn't wait for them (spec 2, P4).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// The background writes of this process.
static WRITES: Mutex<Writes> = Mutex::new(Writes { started: 0, open: BTreeMap::new(), failed: BTreeMap::new() });
static FINISHED: Notify = Notify::const_new();

struct Writes {
    started: u64,
    /// The objects of those that haven't finished, and weren't dropped, by [`process`] and number.
    open: BTreeMap<(u32, u64), String>,
    /// The objects whose last write failed, by [`process`], with the number of that write and its error.
    failed: BTreeMap<(u32, String), (u64, String)>,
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

/// What [`flush`] has found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Flushed {
    /// The URIs of the objects whose writes from before the call aren't finished: none unless the time was up. They go
    /// on.
    pub unfinished: Vec<String>,
    /// The objects whose last write failed, by their URI, with the error. The commits are safe: a version hint or a head
    /// is behind until the next commit of its table writes it again.
    pub failed: BTreeMap<String, String>,
}

impl Flushed {
    /// Whether everything is written.
    pub fn complete(&self) -> bool {
        self.unfinished.is_empty() && self.failed.is_empty()
    }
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
    fn start(uri: String) -> Self {
        let mut writes = writes();
        let (process, number) = (process(), writes.started);
        writes.started += 1;
        writes.open.insert((process, number), uri);
        Self {
            process,
            number,
            #[cfg(test)]
            _entry: crate::testing::waits::Open::write(std::panic::Location::caller()),
        }
    }

    /// Notes how the write of `uri` ended, unless a later one of it has failed.
    fn end<E: ToString>(self, uri: String, result: Result<(), E>) {
        let (failed, object) = (&mut writes().failed, (self.process, uri));
        if failed.get(&object).is_some_and(|(later, _)| *later > self.number) {
            return;
        }
        match result {
            Ok(()) => failed.remove(&object),
            Err(e) => failed.insert(object, (self.number, e.to_string())),
        };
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

/// `work` of background writes that a task of its own does: tests see it as part of them.
#[cfg(not(test))]
pub(crate) fn part_of_writes<F: Future>(work: F) -> F {
    work
}

/// `work` of background writes that a task of its own does: tests see it as part of them.
#[cfg(test)]
pub(crate) fn part_of_writes<F: Future>(work: F) -> impl Future<Output = F::Output> {
    IN_BACKGROUND.scope((), PROCESS.scope(process(), work))
}

/// Runs `write`, which writes the object `uri`, on the current Tokio runtime, without waiting for it. A caller that does
/// want to wait can: the write goes on if it stops.
#[track_caller]
pub(crate) fn spawn<E: ToString + Send + 'static>(
    uri: String,
    write: impl Future<Output = Result<(), E>> + Send + 'static,
) -> JoinHandle<()> {
    let open = Open::start(uri.clone());
    let write = part_of_writes(write);
    tokio::spawn(async move {
        let result = write.await;
        open.end(uri, result);
    })
}

/// Waits for the background writes that this process has started so far, but not for those of commits that
/// come later. Call it after the last commit and before the process exits, or before its host stops it for a while, as
/// AWS Lambda does when a handler returns. Otherwise that commit's version hint and head may not be updated: readers
/// still find the newest version, but need extra requests to do so. After an earlier commit, they may not be either,
/// since a write leaves its work to a newer commit of the same table.
/// The CLI and the Python package call it for you when the process ends.
pub async fn flush() -> Flushed {
    let started = writes().started;
    finished(started).await;
    found(started)
}

/// Like [`flush`], for at most `limit`.
pub async fn flush_within(limit: Duration) -> Flushed {
    let started = writes().started;
    let _ = tokio::time::timeout(limit, finished(started)).await;
    found(started)
}

/// What there is to say about the writes with a number below `started`.
fn found(started: u64) -> Flushed {
    let (process, writes) = (process(), writes());
    let failed = writes.failed.iter().filter(|((of, _), _)| *of == process);
    Flushed {
        unfinished: writes.open.range((process, 0)..(process, started)).map(|(_, uri)| uri.clone()).collect(),
        failed: failed.map(|((_, uri), (_, error))| (uri.clone(), error.clone())).collect(),
    }
}

/// Waits until no write with a number below `started` is open.
async fn finished(started: u64) {
    let process = process();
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

/// What isn't written below `location`, by URI, with the reason: a write that failed, or one that still goes on.
pub(crate) fn unwritten(location: &str) -> BTreeMap<String, String> {
    let (process, writes) = (process(), writes());
    let failed = writes.failed.iter().filter(|((of, _), _)| *of == process);
    let failed = failed.map(|((_, uri), (_, error))| (uri.clone(), error.clone()));
    let open = writes.open.iter().filter(|((of, _), _)| *of == process);
    let open = open.map(|(_, uri)| (uri.clone(), "not finished yet".to_string()));
    failed.chain(open).filter(|(uri, _)| is_below(uri, location)).collect()
}

fn is_below(uri: &str, location: &str) -> bool {
    uri.strip_prefix(location).is_some_and(|rest| rest.starts_with('/'))
}

/// Leaves out what is known of failed writes below `location`, whose table is being dropped.
pub(crate) fn forget(location: &str) {
    let process = process();
    writes().failed.retain(|(of, uri), _| *of != process || !is_below(uri, location));
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::oneshot;

    use super::*;

    /// A write that goes on until the sender is used or dropped.
    fn held() -> oneshot::Sender<()> {
        let (done, wait) = oneshot::channel();
        spawn("held".to_string(), async move {
            drop(wait.await);
            Ok::<_, String>(())
        });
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

    /// When the time is up, a flush names the writes before it that are still open.
    #[tokio::test]
    async fn a_flush_ends_when_its_time_is_up() {
        let open = held();
        let limit = Duration::from_millis(20);
        assert!(flush_within(limit).await.unfinished.contains(&"held".to_string()));
        open.send(()).unwrap();
        assert_eq!(flush().await.unfinished, Vec::<String>::new());
    }

    /// An earlier write that ends later says nothing about the object any more.
    #[tokio::test]
    async fn the_last_write_of_an_object_counts() {
        let write = |ok: bool| {
            let (go, wait) = oneshot::channel::<()>();
            let done = spawn("mem://last/object".to_string(), async move {
                let _ = wait.await;
                if ok { Ok(()) } else { Err(crate::Error::invalid("refused")) }
            });
            (go, done)
        };
        let failed = || writes().failed.contains_key(&(process(), "mem://last/object".to_string()));
        let ((first, first_done), (second, second_done)) = (write(true), write(false));
        second.send(()).unwrap();
        second_done.await.unwrap();
        assert!(failed());
        first.send(()).unwrap();
        first_done.await.unwrap();
        assert!(failed(), "the later one failed");
        forget("mem://las");
        assert!(failed());
        forget("mem://last");
        assert!(!failed());
    }
}
