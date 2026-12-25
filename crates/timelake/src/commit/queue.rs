//! The commits that a lake makes to one table wait in a queue (spec 2). Of two that race, one loses an attempt, for a race
//! that the process can settle by itself: a commit that waits for its turn starts from the version that the one before it
//! made. Other processes don't take part, so a commit can still lose to one of theirs.
//!
//! An append whose turn comes commits those that wait right behind it, too ([`super::joint`]).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::{Instant, timeout};
use uuid::Uuid;

use super::Attempts;
use super::joint::{Offer, Seat};
use crate::error::Result;
use crate::storage::{CommitQueue, Uploads};
use crate::table::Table;

/// If a queue doesn't move for this long, those who wait in it form a new one. The commit whose turn it is then races with
/// them, as with those of other processes. It can be a slow one, or belong to a runtime that nobody drives any more.
pub(super) const STUCK_AFTER: Duration = Duration::from_secs(5);

/// A commit whose data files have this many bytes uploads them before it joins the queue, or many small ones would wait for
/// them. Those of a smaller one go out with the commit's own files, which saves a round trip, or while it waits.
const LARGE_BYTES: u64 = 1 << 20;

/// A table's location and uuid: one that was created again has a queue of its own.
type Key = (String, Uuid);

/// The queues in which a lake's commits wait, one for each table.
#[derive(Debug, Default)]
pub(crate) struct Queues(Mutex<HashMap<Key, Weak<Queue>>>);

/// The commits to one table, in the order in which they came.
#[derive(Debug, Default)]
struct Queue {
    line: Mutex<Line>,
    /// How many have been called to have their turn.
    served: AtomicU64,
}

#[derive(Debug, Default)]
struct Line {
    /// Whether somebody has their turn. If not, nobody waits.
    busy: bool,
    waiting: VecDeque<Waiting>,
}

/// A commit that waits.
#[derive(Debug)]
struct Waiting {
    /// What it commits, if another one may do that for it.
    offer: Option<Arc<Offer>>,
    call: oneshot::Sender<Call>,
}

/// What ends a commit's wait.
#[derive(Debug)]
pub(super) enum Call {
    /// It is its turn.
    Turn(Turn),
    /// The append whose turn it is commits this one, too.
    Joined(Seat),
}

/// A commit's turn. The next one in the queue gets it when this is dropped, also if the commit failed, panicked, or was
/// cancelled.
#[derive(Debug)]
pub(super) struct Turn(Option<Arc<Queue>>);

impl Queue {
    fn line(&self) -> MutexGuard<'_, Line> {
        self.line.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The turn, if nobody has it.
    fn free(self: &Arc<Self>) -> Option<Turn> {
        let busy = std::mem::replace(&mut self.line().busy, true);
        (!busy).then(|| self.serve())
    }

    /// The turn, if nobody has it, or else a place at the end.
    fn join(self: &Arc<Self>, offer: Option<&Arc<Offer>>) -> Result<Turn, oneshot::Receiver<Call>> {
        let mut line = self.line();
        if !std::mem::replace(&mut line.busy, true) {
            return Ok(self.serve());
        }
        let (call, called) = oneshot::channel();
        line.waiting.push_back(Waiting { offer: offer.cloned(), call });
        Err(called)
    }

    fn serve(self: &Arc<Self>) -> Turn {
        self.served.fetch_add(1, Ordering::Relaxed);
        Turn(Some(self.clone()))
    }
}

impl Turn {
    /// Takes the appends that wait right behind this turn out of the queue, in their order, up to the first one that
    /// doesn't `fit`, or that is another kind of commit. Each comes with where it waits for its call.
    pub(super) fn those_behind(
        &self,
        mut fits: impl FnMut(&Arc<Offer>) -> bool,
    ) -> Vec<(Arc<Offer>, oneshot::Sender<Call>)> {
        let Some(queue) = &self.0 else { return vec![] };
        let (mut line, mut taken) = (queue.line(), vec![]);
        while let Some(Waiting { offer, call }) = line.waiting.pop_front() {
            // Its caller has left.
            if call.is_closed() {
                continue;
            }
            match offer {
                Some(offer) if fits(&offer) => taken.push((offer, call)),
                offer => {
                    line.waiting.push_front(Waiting { offer, call });
                    break;
                }
            }
        }
        taken
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        while let Some(queue) = self.0.take() {
            let next = {
                let mut line = queue.line();
                let next = line.waiting.pop_front();
                line.busy = next.is_some();
                next
            };
            // If the next one's caller has left, it's the turn of the one after it.
            if let Some(next) = next
                && let Err(Call::Turn(mut turn)) = next.call.send(Call::Turn(queue.serve()))
            {
                self.0 = turn.0.take();
            }
        }
    }
}

impl Queues {
    /// The turn of the table `key`, if nobody has it.
    fn free(&self, key: &Key) -> Option<Turn> {
        self.queue(key).free()
    }

    /// Waits for the next turn of the table `key`, first come, first served, or until another append commits what is in the
    /// `offer`. `None` if there was neither for `limit`.
    async fn next(&self, key: &Key, limit: Duration, offer: Option<&Arc<Offer>>) -> Option<Call> {
        let started = Instant::now();
        loop {
            let queue = self.queue(key);
            let mut called = match queue.join(offer) {
                Ok(turn) => return Some(Call::Turn(turn)),
                Err(called) => called,
            };
            loop {
                let served = queue.served.load(Ordering::Relaxed);
                let wait = STUCK_AFTER.min(limit.saturating_sub(started.elapsed()));
                if let Ok(Ok(call)) = timeout(wait, &mut called).await {
                    return Some(call);
                }
                if started.elapsed() >= limit || queue.served.load(Ordering::Relaxed) == served {
                    break;
                }
            }
            // The call may have come just now. After this, none can.
            called.close();
            if let Ok(call) = called.try_recv() {
                return Some(call);
            }
            if started.elapsed() >= limit {
                return None;
            }
            self.close(key, &queue);
        }
    }

    /// The queue of the table `key`. It is there as long as somebody has their turn in it or waits.
    fn queue(&self, key: &Key) -> Arc<Queue> {
        let mut queues = self.queues();
        queues.retain(|_, queue| queue.strong_count() > 0);
        let queue = queues.get(key).and_then(Weak::upgrade).unwrap_or_default();
        queues.insert(key.clone(), Arc::downgrade(&queue));
        queue
    }

    /// Nobody joins `queue` any more.
    fn close(&self, key: &Key, queue: &Arc<Queue>) {
        let mut queues = self.queues();
        if queues.get(key).is_some_and(|there| std::ptr::eq(there.as_ptr(), Arc::as_ptr(queue))) {
            queues.remove(key);
        }
    }

    fn queues(&self) -> MutexGuard<'_, HashMap<Key, Weak<Queue>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
impl Queues {
    /// The turn of `table`, which nobody has.
    pub(super) fn turn_of(&self, table: &Table) -> Turn {
        self.free(&key_of(table)).expect("nobody has it")
    }

    /// How many appends wait to go into the next commit of `table`, their data files uploaded.
    pub(super) fn ready(&self, table: &Table) -> usize {
        let queue = self.queue(&key_of(table));
        let line = queue.line();
        line.waiting.iter().filter(|w| w.offer.as_ref().is_some_and(|o| o.uploaded()) && !w.call.is_closed()).count()
    }
}

fn key_of(table: &Table) -> Key {
    (table.location().to_string(), table.metadata().uuid())
}

/// Waits for the turn of a commit to `table` that adds `bytes` of data files, which are in `data`, or for another one that
/// commits what is in the `offer`. Returns the call, and the version that the commit is made on: the one before it may have
/// made a newer one than the caller has. The wait counts for the time that the commit has. If it's up, there is no call,
/// and the commit makes one attempt without a turn. There is none either if this lake's commits don't wait in a queue.
pub(super) async fn take(
    table: &Table,
    bytes: u64,
    data: &Uploads,
    attempts: &mut Attempts,
    offer: Option<&Arc<Offer>>,
) -> Result<(Option<Call>, Table)> {
    let lake = table.lake();
    if lake.storage().commit_queue() == CommitQueue::Off {
        return Ok((None, table.clone()));
    }
    let send = async || {
        let sent = data.send().await;
        if let Some(offer) = offer.filter(|_| sent.is_ok()) {
            offer.set_uploaded();
        }
        sent
    };
    if bytes >= LARGE_BYTES {
        send().await?;
    }
    let key = key_of(table);
    let mut call = lake.commit_queues().free(&key).map(Call::Turn);
    if call.is_none() {
        let asked = Instant::now();
        let left = attempts.limit.saturating_sub(attempts.started.elapsed());
        let (next, sent) = tokio::join!(lake.commit_queues().next(&key, left, offer), send());
        attempts.queued += asked.elapsed();
        sent?;
        call = next;
    }
    Ok((call, lake.newer(table).unwrap_or_else(|| table.clone())))
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;
    use crate::testing::{Op, T0, batch, faulty_lake, no_maintenance, opts, reopen, reopen_with_queue, schema};
    use crate::{AppendOptions, BatchId, BatchNumber, Error};

    const LONG: Duration = Duration::from_secs(3600);

    fn key(name: &str) -> Key {
        (name.to_string(), Uuid::nil())
    }

    /// Lets the tasks that can go on do so.
    async fn settle() {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }

    /// Commits come `n` at a time to `queues`, and each keeps its turn for `work`. Returns when each had its turn, in the
    /// order in which that was.
    async fn queue_of(queues: &Arc<Queues>, n: usize, work: Duration) -> Vec<(usize, Duration)> {
        let (started, (said, had)) = (Instant::now(), mpsc::channel());
        let mut tasks = vec![];
        for i in 0..n {
            let (queues, said) = (queues.clone(), said.clone());
            tasks.push(tokio::spawn(async move {
                let turn = queues.next(&key("a"), LONG, None).await.unwrap();
                said.send((i, started.elapsed())).unwrap();
                tokio::time::sleep(work).await;
                drop(turn);
            }));
            settle().await;
        }
        for task in tasks {
            task.await.unwrap();
        }
        had.try_iter().collect()
    }

    /// First come, first served, one at a time, however long the queue is: it moves. Other tables have their own.
    #[tokio::test(start_paused = true)]
    async fn commits_have_their_turns_in_the_order_they_came() {
        let queues = Arc::new(Queues::default());
        let first = queues.free(&key("a")).unwrap();
        assert!(queues.free(&key("a")).is_none());
        assert!(queues.free(&key("b")).is_some());
        assert!(queues.free(&("a".to_string(), Uuid::max())).is_some());
        drop(first);

        let work = Duration::from_secs(3);
        let had = queue_of(&queues, 10, work).await;
        assert_eq!(had, (0..10).map(|i| (i, work * u32::try_from(i).unwrap())).collect::<Vec<_>>());
        assert!(queues.free(&key("a")).is_some());
        assert_eq!(queues.queues().len(), 1, "a queue that nobody is in is forgotten");
    }

    /// A commit that ends without a result gives its turn back.
    #[tokio::test(start_paused = true)]
    async fn a_turn_ends_with_its_commit() {
        let (queues, started) = (Arc::new(Queues::default()), Instant::now());
        for panics in [false, true] {
            let holder = queues.clone();
            let commit = tokio::spawn(async move {
                let _turn = holder.next(&key("a"), LONG, None).await.unwrap();
                assert!(!panics, "as the test wants");
                std::future::pending::<()>().await;
            });
            settle().await;
            let next = tokio::spawn({
                let queues = queues.clone();
                async move { queues.next(&key("a"), LONG, None).await.is_some() }
            });
            settle().await;
            commit.abort();
            assert_eq!(commit.await.unwrap_err().is_panic(), panics);
            assert!(next.await.unwrap());
        }
        // One that is cancelled while it waits is passed over.
        let first = queues.free(&key("a")).unwrap();
        let waits = tokio::time::timeout(Duration::from_secs(1), queues.next(&key("a"), LONG, None)).await;
        assert!(waits.is_err());
        drop(first);
        assert!(queues.free(&key("a")).is_some());
        assert_eq!(started.elapsed(), Duration::from_secs(1));
    }

    /// Those behind a commit that doesn't end go on without it, still one after another.
    #[tokio::test(start_paused = true)]
    async fn a_stuck_commit_does_not_hold_up_the_others() {
        let queues = Arc::new(Queues::default());
        let stuck = queues.free(&key("a")).unwrap();
        let work = Duration::from_secs(1);
        let had = queue_of(&queues, 4, work).await;
        assert_eq!(had, (0..4).map(|i| (i, STUCK_AFTER + work * u32::try_from(i).unwrap())).collect::<Vec<_>>());
        drop(stuck);
        assert!(queues.free(&key("a")).is_some());
    }

    /// A runtime that nobody drives keeps its place in the queue, and one that has ended leaves it.
    #[tokio::test(start_paused = true)]
    async fn a_turn_passes_a_runtime_that_does_not_run() {
        for ended in [false, true] {
            let (queues, first) = (Arc::new(Queues::default()), Instant::now());
            let held = queues.free(&key("a")).unwrap();
            let waits = queues.clone();
            let other = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
                runtime.spawn(async move { waits.next(&key("a"), LONG, None).await });
                runtime.block_on(settle());
                (!ended).then_some(runtime)
            });
            let runtime = other.join().unwrap();
            drop(held);
            assert!(queues.next(&key("a"), LONG, None).await.is_some());
            assert_eq!(first.elapsed(), if ended { Duration::ZERO } else { STUCK_AFTER });
            if let Some(runtime) = runtime {
                runtime.shutdown_background();
            }
        }
    }

    /// Threads with a runtime each append to one table: no append loses a race.
    #[test]
    fn turns_pass_between_runtimes() {
        let runtime = || tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let lake = reopen_with_queue(&faulty_lake().1, CommitQueue::OneByOne);
        runtime().block_on(async { lake.create_table("iot.r", &schema(), opts()).await.unwrap() });
        std::thread::scope(|threads| {
            for device in 0..4 {
                let lake = lake.clone();
                threads.spawn(move || {
                    runtime().block_on(async {
                        for n in 0..5 {
                            let table = lake.table("iot.r").await.unwrap();
                            let done =
                                table.append(&[batch(&[(T0 + n, device, 1.0)])], no_maintenance()).await.unwrap();
                            assert_eq!(done.1.commit.attempts, 1);
                        }
                    });
                });
            }
        });
        let table = runtime().block_on(async { lake.table("iot.r").await.unwrap() });
        assert_eq!(table.version(), 21);
    }

    /// Eight appends at once, on a store with a round trip of 10 ms. Returns the most attempts one took, and how many
    /// versions they made.
    async fn attempts_of_eight(queue: CommitQueue) -> (usize, u64) {
        let (lake, store) = faulty_lake();
        lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        store.set_latency(Duration::from_millis(10));
        let table = reopen_with_queue(&store, queue).table("iot.r").await.unwrap();
        let rows: Vec<_> = (0..8).map(|device| [batch(&[(T0, device, 1.0)])]).collect();
        let appends = rows.iter().map(|rows| table.append(rows, no_maintenance()));
        let done = futures::future::join_all(appends).await;
        let table = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(table.files().await.unwrap().len(), 8);
        (done.into_iter().map(|done| done.unwrap().1.commit.attempts).max().unwrap(), table.version() - 1)
    }

    /// With the queue, no append of a process loses to another one, and those that wait for the first one go into one
    /// commit.
    #[tokio::test(start_paused = true)]
    async fn appends_of_one_process_race_only_without_the_queue() {
        assert_eq!(attempts_of_eight(CommitQueue::On).await, (1, 2));
        assert_eq!(attempts_of_eight(CommitQueue::OneByOne).await, (1, 8));
        let (attempts, versions) = attempts_of_eight(CommitQueue::Off).await;
        assert!(attempts > 1 && versions == 8, "{attempts} attempts, {versions} versions");
    }

    /// A commit waits for those to its own table only, and not for those to an earlier one of the name.
    #[tokio::test(start_paused = true)]
    async fn commits_to_other_tables_do_not_wait() {
        let (lake, _store) = faulty_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (_stuck, started) = (lake.commit_queues().free(&key_of(&table)).unwrap(), Instant::now());
        let rows = [batch(&[(T0, 1, 1.0)])];
        let other = lake.create_table("iot.other", &schema(), opts()).await.unwrap();
        other.append(&rows, no_maintenance()).await.unwrap();
        lake.drop_table("iot.r").await.unwrap();
        let again = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        again.append(&rows, no_maintenance()).await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    /// The wait counts for the time a commit has. It makes one attempt when that is up, and the error of one that
    /// fails says where the time went.
    #[tokio::test(start_paused = true)]
    async fn a_commit_waits_for_its_turn_as_long_as_commit_timeout_says() {
        let (lake, store) = faulty_lake();
        let mut options = opts();
        options.properties.insert("timelake.commit-timeout".into(), "3s".into());
        let table = lake.create_table("iot.r", &schema(), options).await.unwrap();
        let (_stuck, started) = (lake.commit_queues().free(&key_of(&table)).unwrap(), Instant::now());
        let (rows, others) = ([batch(&[(T0, 1, 1.0)])], [batch(&[(T0, 2, 1.0)])]);
        let (table, done) = table.append(&rows, no_maintenance()).await.unwrap();
        assert_eq!((done.commit.attempts, started.elapsed()), (1, Duration::from_secs(3)));

        crate::flush().await;
        let other = reopen(&store).table("iot.r").await.unwrap();
        other.append(&others, no_maintenance()).await.unwrap();
        let error = table.append(&rows, no_maintenance()).await.unwrap_err();
        assert!(matches!(error, Error::Conflict(_)), "{error:?}");
        let why = "iot.r: nothing was committed, as other writers kept committing first for 3.0 s (commit-timeout), 3.0 \
                   s of it behind other commits of this process";
        assert!(error.to_string().ends_with(why), "{error}");
        assert_eq!(started.elapsed(), Duration::from_secs(6));
        let data = store.paths().await.into_iter().filter(|path| path.contains("/data/")).count();
        assert_eq!(data, 2, "the files of the append that failed are gone");
    }

    /// A commit that waits sends its data files meanwhile, so that its turn is shorter.
    #[tokio::test]
    async fn data_files_go_out_while_their_commit_waits() {
        let (lake, store) = faulty_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let turn = lake.commit_queues().free(&key_of(&table)).unwrap();
        let mut file = store.hold(Op::Put, "/data/");
        let append = tokio::spawn({
            let table = table.clone();
            async move { table.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await }
        });
        file.arrived().await;
        file.release();
        settle().await;
        assert!(!append.is_finished());
        assert!(!store.paths().await.iter().any(|path| path.contains("/v2.metadata.json")));
        drop(turn);
        assert_eq!(append.await.unwrap().unwrap().0.version(), 2);
    }

    /// Only the commit has a turn: other appends go on while one uploads a large file, and while a compaction reads and
    /// writes the files it merges.
    #[tokio::test]
    async fn long_work_before_a_commit_holds_up_nobody() {
        let (lake, store) = faulty_lake();
        let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let mut state = 1_u64;
        let mut noise = || {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            f64::from_bits((state >> 12) | 0x3FF0_0000_0000_0000)
        };
        let large: Vec<_> = (0..200_000).map(|i| (T0 + i, 1, noise())).collect();
        let large = [batch(&large)];
        for compacts in [false, true] {
            let mut held = store.hold(Op::Put, "/data/");
            let work = tokio::spawn({
                let (table, large) = (table.clone(), large.clone());
                async move {
                    if compacts {
                        table.maintain(crate::MaintainOptions::default()).await.map(|done| done.0)
                    } else {
                        table.append(&large, no_maintenance()).await.map(|done| done.0)
                    }
                }
            });
            held.arrived().await;
            let started = std::time::Instant::now();
            let small = lake.table("iot.r").await.unwrap();
            let (small, done) = small.append(&[batch(&[(T0, 2, 1.0)])], no_maintenance()).await.unwrap();
            assert_eq!(done.commit.attempts, 1);
            assert!(started.elapsed() < STUCK_AFTER, "it waited for {}", if compacts { "a merge" } else { "a file" });
            assert!(!work.is_finished());
            held.release();
            table = work.await.unwrap().unwrap();
            assert!(table.version() > small.version());
        }
    }

    /// An append that waits looks at the version of the one before it: that has its batch's number already.
    #[tokio::test]
    async fn a_batch_sent_twice_at_once_is_written_once() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let send = async |number, id: &str, device| {
            let number = Some(BatchNumber { of: "input".into(), number });
            let options = AppendOptions { batch_ids: vec![BatchId { id: id.into(), number }], ..no_maintenance() };
            t.append(&[batch(&[(T0, device, 1.0)])], options).await.unwrap()
        };
        let mut put = store.hold(Op::Put, "/v2.metadata.json");
        let sent = futures::future::join3(send(1, "a", 1), send(1, "b", 2), send(2, "c", 3));
        let ((one, again, next), ()) = tokio::join!(sent, async {
            put.arrived().await;
            put.release();
        });
        assert_eq!([&one, &again, &next].map(|(_, report)| report.commit.duplicate), [false, true, false]);
        assert_eq!((again.0.batch_number("input"), next.0.batch_number("input")), (Some(1), Some(2)));
        assert_eq!(next.1.commit.attempts, 1);
        assert_eq!(crate::testing::commits::devices(&store).await, [1, 3]);
    }
}
