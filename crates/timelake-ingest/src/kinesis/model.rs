//! Processes that read one stream into one table, of which each can end or stand still at any step, for
//! longer than the table remembers what it was sent. Whatever happens, every record is stored, and of two
//! for the same key the later one counts.
//!
//! The processes run the files of positions, the reading, and what holds them together as they are. Only
//! the stream, the store, the table, and the clock are made up, and the hours pass at once.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{BoxFuture, Shared};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as StoreError, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{RngExt, SeedableRng};
use tokio::sync::Notify;
use tokio::time::{Instant, Sleep};

use super::fake::{FakeStream, Faults};
use super::follow::{Claim, Follower, Output, Settings, Unsettled};
use super::positions::{Clock, From, Journal};
use super::reading::{Arrived, Gap, Pace, Taken};
use super::stream::{Description, Problem, Read, Record, Shard, Stream};
use crate::commit::Claim as _;
use crate::numbered::Numbered;
use crate::stats::StreamStatus;

const SECOND: Duration = Duration::from_secs(1);
const TAKEOVER: Duration = Duration::from_secs(30);
/// How long the table remembers the id of a batch.
const REMEMBERED: Duration = Duration::from_mins(5);
/// 2026-01-01, in ms.
const START: i64 = 1_767_225_600_000;

/// What befalls a process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Harm {
    Ends,
    /// It does nothing for this long, and then goes on as if no time had passed.
    Stands(Duration),
}

/// What a process does, one step after the other: each call to something outside is one step before it
/// has an effect, and one before its answer is there.
#[derive(Debug, Default)]
struct Steps {
    done: AtomicUsize,
    /// What happens at which step.
    harms: Mutex<Vec<(usize, Harm)>>,
    until: Mutex<Option<Instant>>,
    ended: AtomicBool,
    /// Whether a batch is between the last look at the files and the table, and whether the process stood still
    /// at such a moment.
    before_the_table: AtomicBool,
    stood_before_the_table: AtomicBool,
    random: Mutex<Option<StdRng>>,
    /// How often the store doesn't say whether it did as told.
    store_fails: Mutex<f64>,
}

impl Steps {
    async fn step(&self) -> Option<Harm> {
        let n = self.done.fetch_add(1, Ordering::SeqCst);
        let harm = self.harms.lock().unwrap().iter().find(|(at, _)| *at == n).map(|(_, harm)| *harm);
        match harm {
            Some(Harm::Ends) => self.ended.store(true, Ordering::SeqCst),
            Some(Harm::Stands(time)) => {
                *self.until.lock().unwrap() = Some(Instant::now() + time);
            }
            None => {}
        }
        let ms = self.random.lock().unwrap().as_mut().map_or(1, |random| random.random_range(1..30));
        tokio::time::sleep(Duration::from_millis(ms)).await;
        harm
    }

    fn store_fails(&self) -> bool {
        let chance = *self.store_fails.lock().unwrap();
        self.random.lock().unwrap().as_mut().is_some_and(|random| chance > 0.0 && random.random_bool(chance))
    }
}

type Settled = Shared<BoxFuture<'static, Result<usize, Unsettled>>>;

/// The batches of one process on their way to the table, which go on whether somebody waits or not.
type Jobs = Arc<Mutex<Vec<(String, Settled)>>>;

/// A process. It ends when its work does, or when something ends it.
struct Process {
    steps: Arc<Steps>,
    work: BoxFuture<'static, Result<(), String>>,
    jobs: Jobs,
    asleep: Option<Pin<Box<Sleep>>>,
}

impl Future for Process {
    type Output = Result<(), String>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            if self.steps.ended.load(Ordering::SeqCst) {
                return Poll::Ready(Ok(()));
            }
            let until = *self.steps.until.lock().unwrap();
            if let Some(until) = until.filter(|until| *until > Instant::now()) {
                let asleep = self.asleep.get_or_insert_with(|| Box::pin(tokio::time::sleep_until(until)));
                if asleep.as_mut().poll(context).is_pending() {
                    return Poll::Pending;
                }
            }
            self.asleep = None;
            *self.steps.until.lock().unwrap() = None;
            let jobs = self.jobs.lock().unwrap().clone();
            for (id, mut job) in jobs {
                if job.poll_unpin(context).is_ready() {
                    self.jobs.lock().unwrap().retain(|(other, _)| *other != id);
                }
            }
            let done = self.work.poll_unpin(context);
            let stands = self.steps.until.lock().unwrap().is_some() || self.steps.ended.load(Ordering::SeqCst);
            if done.is_ready() || !stands {
                return done;
            }
            // Not when the harm is done: the process does what it can at the same moment before it stands still.
            let before = self.steps.before_the_table.load(Ordering::SeqCst);
            self.steps.stood_before_the_table.fetch_or(before, Ordering::SeqCst);
        }
    }
}

/// A process's way to the store.
#[derive(Debug)]
struct Store {
    steps: Arc<Steps>,
    objects: Arc<InMemory>,
}

impl fmt::Display for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a process's {}", self.objects)
    }
}

impl Store {
    async fn call<T>(&self, call: impl Future<Output = StoreResult<T>> + Send) -> StoreResult<T> {
        let lost = || StoreError::Generic { store: "model", source: "no answer".into() };
        self.steps.step().await;
        if self.steps.store_fails() {
            return Err(lost());
        }
        let done = call.await;
        self.steps.step().await;
        if self.steps.store_fails() { Err(lost()) } else { done }
    }
}

#[async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, path: &Path, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> {
        self.call(self.objects.put_opts(path, payload, options)).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.objects.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.call(self.objects.get_opts(path, options)).await
    }

    fn delete_stream(&self, paths: BoxStream<'static, StoreResult<Path>>) -> BoxStream<'static, StoreResult<Path>> {
        let (steps, objects) = (self.steps.clone(), self.objects.clone());
        let deleted = async move {
            let paths: Vec<_> = paths.collect().await;
            if paths.is_empty() {
                return vec![];
            }
            steps.step().await;
            let deleted = objects.delete_stream(futures::stream::iter(paths).boxed()).collect::<Vec<_>>().await;
            steps.step().await;
            deleted
        };
        futures::stream::once(deleted).flat_map(futures::stream::iter).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.call(self.objects.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.objects.copy_opts(from, to, options).await
    }
}

/// A process's way to the stream.
struct Way {
    steps: Arc<Steps>,
    stream: Arc<FakeStream>,
}

impl Way {
    async fn call<T>(&self, call: impl FnOnce(&FakeStream) -> Result<T, Problem> + Send) -> Result<T, Problem> {
        self.steps.step().await;
        let answer = call(&self.stream);
        self.steps.step().await;
        answer
    }
}

#[async_trait]
impl Stream for Way {
    async fn describe(&self) -> Result<Description, Problem> {
        self.call(FakeStream::describe).await
    }

    async fn shards(&self) -> Result<Vec<Shard>, Problem> {
        self.call(FakeStream::shards).await
    }

    async fn pointer(&self, shard: &str, from: &From) -> Result<String, Problem> {
        self.call(|stream| stream.pointer(shard, from)).await
    }

    async fn read(&self, pointer: &str) -> Result<Read, Problem> {
        self.call(|stream| stream.read(pointer)).await
    }
}

/// A row: its key, its value, its insertion time, and the commit and the batch it came with.
#[derive(Clone, Debug)]
struct Row {
    key: String,
    value: u32,
    inserted: i64,
    commit: usize,
    batch: String,
}

/// What a batch came with.
#[derive(Debug)]
struct Sent {
    /// The shard, the sequence number, the time of arrival (ms), and the insertion time of each record.
    records: BTreeSet<(String, String, i64, i64)>,
    gaps: Vec<Gap>,
}

impl Sent {
    fn new(taken: &Taken) -> Self {
        let one = |Arrived { shard, record, inserted }: &Arrived| {
            (shard.id.clone(), record.sequence_number.clone(), record.arrived_at, *inserted)
        };
        Self { records: taken.records.iter().map(one).collect(), gaps: taken.gaps.clone() }
    }

    /// Whether it says of all it lacks that it can be missing.
    fn accounts_for(&self, other: &Self) -> bool {
        other.records.difference(&self.records).all(|(shard, _, arrived_at, _)| {
            self.gaps.iter().any(|gap| gap.shard == *shard && covers(gap, *arrived_at))
        })
    }
}

/// Whether what arrived then can be missing because of the gap. The times of a shard's records are a little
/// apart from their order.
fn covers(gap: &Gap, arrived_at: i64) -> bool {
    (gap.times.0 - 50..=gap.times.1 + 50).contains(&arrived_at)
}

/// A table that remembers ids for some time only.
#[derive(Debug, Default)]
struct Table {
    rows: Mutex<Vec<Row>>,
    /// What came with each id the last time.
    sent: Mutex<HashMap<String, Sent>>,
    known: Mutex<Vec<(String, Instant)>>,
    gaps: Mutex<Vec<Gap>>,
}

impl Table {
    /// Adds the rows, unless it still knows the id. Whoever sends a batch has to send the same records each
    /// time, or some would be lost, or there twice. What the stream deletes meanwhile is a gap: for the one who
    /// reads the batch again, which can come before the one who read it first, and stood still since.
    fn append(&self, id: &str, taken: &Taken) {
        let now = Sent::new(taken);
        let mut sent = self.sent.lock().unwrap();
        if let Some(before) = sent.get(id) {
            let same = now.accounts_for(before) && before.accounts_for(&now);
            assert!(same, "batch {id} came as {before:?} before, and now as {now:?}");
        }
        sent.insert(id.into(), now);
        let mut known = self.known.lock().unwrap();
        known.retain(|(_, since)| since.elapsed() < REMEMBERED);
        if known.iter().any(|(other, _)| other == id) {
            return;
        }
        let mut rows = self.rows.lock().unwrap();
        let commit = rows.last().map_or(0, |last| last.commit + 1);
        rows.extend(taken.records.iter().map(|arrived| Row {
            key: arrived.record.partition_key.clone(),
            value: std::str::from_utf8(&arrived.record.data).unwrap().parse().unwrap(),
            inserted: arrived.inserted,
            commit,
            batch: id.into(),
        }));
        self.gaps.lock().unwrap().extend(taken.gaps.clone());
        known.push((id.into(), Instant::now()));
    }
}

/// A process's way to the table.
#[derive(Clone)]
struct Writer {
    steps: Arc<Steps>,
    table: Arc<Table>,
    jobs: Jobs,
}

impl Output for Writer {
    fn commit(&self, id: String, taken: Taken, claim: Claim) -> BoxFuture<'static, Result<usize, Unsettled>> {
        let mut jobs = self.jobs.lock().unwrap();
        if let Some((_, first)) = jobs.iter().find(|(other, _)| *other == id) {
            return first.clone().boxed();
        }
        let (steps, table, name) = (self.steps.clone(), self.table.clone(), id.clone());
        let job = async move {
            loop {
                match claim.holds().await {
                    Ok(true) => break,
                    Ok(false) => return Err(Unsettled::NotOurs),
                    Err(_) => tokio::time::sleep(SECOND).await,
                }
            }
            steps.before_the_table.store(true, Ordering::SeqCst);
            steps.step().await;
            table.append(&name, &taken);
            steps.before_the_table.store(false, Ordering::SeqCst);
            steps.step().await;
            Ok(taken.records.len() * 100)
        };
        let job = job.boxed().shared();
        jobs.push((id, job.clone()));
        job.boxed()
    }
}

/// A value that was put into the stream.
#[derive(Clone, Debug)]
struct Put {
    arrived_at: i64,
    /// The latest time of the records up to this one, of the shard and of those that it was made from. A start at a
    /// time is a place, the first record of that time or a later one, so this one lies behind it if this time isn't
    /// before the start.
    latest: i64,
}

struct World {
    began: Instant,
    stream: Arc<FakeStream>,
    objects: Arc<InMemory>,
    table: Arc<Table>,
    settings: Settings,
    takeover_after: Option<Duration>,
    start: From,
    /// Whether each process would begin at its own beginning, instead of at `start`.
    starts_at_the_newest: bool,
    /// For each key, the values it was given, in order.
    put: Mutex<BTreeMap<String, Vec<Put>>>,
    /// The time from which on the stream is read, once a process has decided it.
    begins: Mutex<Option<i64>>,
}

/// A clock that is some ms ahead. It shows [`START`] at the beginning of a test, whenever it is made.
fn clock(began: Instant, ahead: i64) -> Clock {
    Clock(Arc::new(move || START + ahead + i64::try_from(began.elapsed().as_millis()).unwrap()))
}

/// A process that runs, and what the test holds of it.
struct Running {
    steps: Arc<Steps>,
    status: Arc<StreamStatus>,
    stop: Arc<Notify>,
    task: tokio::task::JoinHandle<Result<(), String>>,
}

impl World {
    fn new(shards: u32, retention: Duration, seed: u64) -> Self {
        let settings = Settings {
            name: "s".into(),
            pace: Pace { every: SECOND, ahead: 40 << 20 },
            max_age: 3 * SECOND,
            memory: 256 << 20,
            stop_at_gaps: false,
        };
        let began = Instant::now();
        Self {
            began,
            stream: Arc::new(FakeStream::new(clock(began, 0), shards, retention, seed)),
            objects: Arc::new(InMemory::new()),
            table: Arc::default(),
            settings,
            takeover_after: Some(TAKEOVER),
            start: From::Oldest,
            starts_at_the_newest: false,
            put: Mutex::default(),
            begins: Mutex::default(),
        }
    }

    /// Gives `key` its next value.
    fn put(&self, key: &str) {
        self.put_with(key, |value| self.stream.put(key, value));
    }

    fn put_at(&self, key: &str, arrived_at: i64) {
        self.put_with(key, |value| self.stream.put_at(key, value, arrived_at));
    }

    fn put_with(&self, key: &str, put: impl FnOnce(String) -> (String, Record)) {
        let mut all = self.put.lock().unwrap();
        let values = all.entry(key.into()).or_default();
        let (shard, Record { arrived_at, .. }) = put(values.len().to_string());
        let latest = self.stream.latest(&shard).unwrap();
        values.push(Put { arrived_at, latest });
    }

    fn process(&self, harms: &[(usize, Harm)], random: Option<StdRng>, store_fails: f64) -> Running {
        // Its clock is up to 8 s from the stream's.
        let ahead = (harms.first().map_or(0, |(at, _)| i64::try_from(at % 400).unwrap()) - 200) * 40;
        let steps = Arc::new(Steps {
            harms: Mutex::new(harms.to_vec()),
            random: Mutex::new(random),
            store_fails: Mutex::new(store_fails),
            ..Steps::default()
        });
        let (clock, status, jobs) = (clock(self.began, ahead), Arc::<StreamStatus>::default(), Jobs::default());
        let objects = Arc::new(Store { steps: steps.clone(), objects: self.objects.clone() });
        let files = Numbered::new(objects, Path::from("ingest/p/positions/s"), "json");
        let start = if self.starts_at_the_newest { From::Time(clock.now()) } else { self.start.clone() };
        let journal = Journal::new(files, "t".into(), start, self.takeover_after, clock.clone());
        let output = Writer { steps: steps.clone(), table: self.table.clone(), jobs: jobs.clone() };
        let way = Arc::new(Way { steps: steps.clone(), stream: self.stream.clone() });
        let follower = Follower::new(way, output, journal, self.settings.clone(), clock, status.clone());
        let stop = Arc::new(Notify::new());
        let stopped = stop.clone();
        let work = async move { follower.run(async move { stopped.notified().await }).await }.boxed();
        let task = tokio::spawn(Process { steps: steps.clone(), work, jobs, asleep: None });
        Running { steps, status, stop, task }
    }

    /// The values that aren't in the table, as (key, value).
    fn missing(&self) -> Vec<(String, usize)> {
        let rows = self.table.rows.lock().unwrap();
        let there: BTreeSet<_> = rows.iter().map(|row| (&row.key, row.value)).collect();
        let put = self.put.lock().unwrap();
        let all = put.iter().flat_map(|(key, values)| (0..values.len()).map(move |n| (key, n)));
        all.filter(|(key, n)| !there.contains(&(key, u32::try_from(*n).unwrap())))
            .map(|(key, n)| (key.clone(), n))
            .collect()
    }

    /// Reads from the files of positions where the first process began.
    async fn learn_the_start(&self) {
        for file in self.objects.list(None).collect::<Vec<_>>().await {
            // Another one can take its place meanwhile, which says the same.
            let Ok(file) = self.objects.get(&file.unwrap().location).await else { continue };
            let file: serde_json::Value = serde_json::from_slice(&file.bytes().await.unwrap()).unwrap();
            *self.begins.lock().unwrap() = file["start"]["time"].as_i64();
        }
    }

    /// Waits until everything is in the table that somebody asked for and that wasn't deleted before.
    async fn settle(&self) {
        let left = || {
            let mut missing = self.missing();
            missing.retain(|(key, n)| !self.is_left_out(key, &self.put.lock().unwrap()[key][*n]));
            missing
        };
        let all = async {
            while !left().is_empty() {
                tokio::time::sleep(SECOND).await;
                self.learn_the_start().await;
            }
        };
        if tokio::time::timeout(Duration::from_mins(30), all).await.is_err() {
            let put = self.put.lock().unwrap().clone();
            let never: Vec<_> = left().into_iter().map(|(key, n)| (put[&key][n].clone(), key, n)).collect();
            let gaps = self.table.gaps.lock().unwrap().clone();
            let files: Vec<_> = self.objects.list(None).map(|file| file.unwrap().location).collect().await;
            for path in files {
                let file = self.objects.get(&path).await.unwrap().bytes().await.unwrap();
                println!("{path}: {}", String::from_utf8_lossy(&file));
            }
            panic!("these never came: {never:?}\ngaps: {gaps:?}\nshards: {:?}", self.stream.shards());
        }
    }

    /// Whether a value of `key` lies before the start, or was deleted before a process read it, and one has said so.
    fn is_left_out(&self, key: &str, put: &Put) -> bool {
        if self.begins.lock().unwrap().is_some_and(|begins| put.latest < begins) {
            return true;
        }
        let gaps = self.table.gaps.lock().unwrap();
        // The shard is the one that they were in, or one before or after it if nobody has seen that one.
        gaps.iter().any(|gap| covers(gap, put.arrived_at) && self.stream.has(&gap.shard, key))
    }

    /// Checks what a table with `dedup` returns, and returns how many rows are there twice. That may only be if
    /// their batch was sent again, and the table had forgotten it.
    fn check(&self) -> usize {
        let rows = self.table.rows.lock().unwrap();
        let put = self.put.lock().unwrap();
        let mut newest: HashMap<&str, &Row> = HashMap::new();
        for row in rows.iter() {
            let counts = newest.entry(&row.key).or_insert(row);
            if (row.inserted, row.commit) >= (counts.inserted, counts.commit) {
                *counts = row;
            }
        }
        for (key, row) in &newest {
            let last = put[*key].len() - 1;
            let mut after = put[*key][usize::try_from(row.value).unwrap() + 1..].iter();
            let lost = after.all(|put| self.is_left_out(key, put));
            assert!(lost, "{key} is {row:?}, and its last value {last}");
        }
        if let Some(begins) = *self.begins.lock().unwrap() {
            // Nobody asked for what came before, so it is neither stored nor missed.
            let early = rows.iter().find(|row| put[&row.key][usize::try_from(row.value).unwrap()].latest < begins);
            assert!(early.is_none(), "{early:?} came before {begins}");
            let gaps = self.table.gaps.lock().unwrap();
            assert!(gaps.iter().all(|gap| gap.times.0 >= begins), "begins at {begins}: {gaps:?}");
        }
        let once: BTreeSet<_> = rows.iter().map(|row| (&row.key, row.value)).collect();
        let by_batch: BTreeSet<_> = rows.iter().map(|row| (&row.key, row.value, &row.batch)).collect();
        assert_eq!(once.len(), by_batch.len(), "a row came with two batches: {rows:?}");
        rows.len() - once.len()
    }

    /// Stops the processes as somebody would who wants to, and looks that nothing is left to do.
    async fn stop(&self, processes: Vec<Running>) {
        for Running { stop, task, .. } in processes {
            stop.notify_one();
            let ended = tokio::time::timeout(Duration::from_mins(30), task).await.expect("a stop doesn't end");
            ended.unwrap().unwrap();
        }
        let files = self.objects.list(None).collect::<Vec<_>>().await;
        assert!(files.len() <= 4, "{files:?}");
    }
}

/// One process reads, and is harmed at the step `at`. A second one waits to take over. Meanwhile the values
/// change, and a shard is split. Returns how many steps the first one did, and whether rows are there twice.
async fn harmed(at: usize, harm: Harm) -> (usize, usize, bool) {
    let world = World::new(2, Duration::from_hours(24), 1);
    let keys = ["a", "b", "c", "d"];
    for key in keys {
        world.put(key);
    }
    let first = world.process(&[(at, harm)], None, 0.0);
    tokio::time::sleep(5 * SECOND).await;
    let second = world.process(&[], None, 0.0);
    for round in 0..12 {
        for key in keys {
            world.put(key);
        }
        if round == 2 {
            world.stream.split(&world.stream.open_shards()[0].id);
        }
        tokio::time::sleep(SECOND).await;
    }
    if let Harm::Stands(time) = harm {
        // While it stands, the values go on changing, and the table forgets the ids.
        for _ in 0..4 {
            tokio::time::sleep(time / 4).await;
            for key in keys {
                world.put(key);
            }
        }
    }
    // Long enough for a takeover, and for the one that stood still to do what it has begun.
    tokio::time::sleep(3 * TAKEOVER).await;
    world.settle().await;
    let twice = world.check();
    assert_eq!(world.table.gaps.lock().unwrap().clone(), []);
    let (steps, stood) = (first.steps.clone(), first.steps.stood_before_the_table.load(Ordering::SeqCst));
    // One that has ended can't say that it doesn't read any more.
    let now = [&first, &second].map(|process| (process.status.lock().reads, process.task.is_finished()));
    assert_eq!(now.iter().filter(|(reads, ended)| *reads && !ended).count(), 1, "{harm:?} at {at}: {now:?}");
    world.stop(vec![first, second]).await;
    world.settle().await;
    (steps.done.load(Ordering::SeqCst), twice, stood)
}

/// A process ends, stands still for a moment, for longer than another one waits, or for longer than the table
/// remembers ids, at each of its steps in 15 seconds.
#[tokio::test(start_paused = true)]
async fn a_process_can_be_harmed_at_any_step() {
    let mut twice_after = BTreeSet::new();
    let mut cases = 0;
    for harm in [Harm::Ends, Harm::Stands(TAKEOVER / 2), Harm::Stands(2 * TAKEOVER), Harm::Stands(2 * REMEMBERED)] {
        for at in 0..400 {
            let (steps, twice, stood) = harmed(at, harm).await;
            assert!(steps > at, "{steps} steps, and none was {at}");
            cases += 1;
            if twice > 0 {
                // Only what stood still right before it wrote to the table, until that had forgotten the id.
                assert!(stood && harm == Harm::Stands(2 * REMEMBERED), "step {at}, {harm:?}: {twice} rows twice");
                twice_after.insert(at);
            }
        }
    }
    println!("{cases} cases, rows twice after standing still at {twice_after:?}");
    assert!(!twice_after.is_empty(), "the window that the documentation names is never hit");
}

/// A stream of 4 minutes that is older than that has deleted records before anybody asked. That is no gap,
/// wherever the first process begins.
#[tokio::test(start_paused = true)]
async fn a_first_start_misses_nothing_that_was_deleted_before() {
    // Records come 5 s after each full minute, and the process 11 minutes after the stream.
    for (start, first) in [(From::Oldest, 8), (From::Time(START + 540_000), 9), (From::Time(START + 610_000), 11)] {
        let mut world = World::new(1, Duration::from_mins(4), 1);
        world.start = start.clone();
        for _ in 0..11 {
            tokio::time::sleep(5 * SECOND).await;
            world.put("a");
            tokio::time::sleep(55 * SECOND).await;
        }
        world.put("a");
        let process = world.process(&[], None, 0.0);
        world.settle().await;
        assert_eq!((world.check(), world.table.gaps.lock().unwrap().clone()), (0, vec![]), "{start:?}");
        let mut there: Vec<_> = world.table.rows.lock().unwrap().iter().map(|row| row.value).collect();
        there.sort_unstable();
        assert_eq!(there, (first..=11).collect::<Vec<_>>(), "{start:?}");
        world.stop(vec![process]).await;
    }
}

/// Splits the shard with the key `a`, or merges the first two shards.
fn change(stream: &FakeStream, change: char) {
    let mut open = stream.open_shards();
    if change == 's' {
        stream.split(&open.iter().find(|shard| stream.has(&shard.id, "a")).unwrap().id);
    } else {
        open.sort_unstable_by_key(|shard| shard.hashes);
        stream.merge(&open[0].id, &open[1].id);
    }
}

/// The shortest form of what history 6534 found. Of the records behind the first one that counts, some arrived a few
/// ms before the start by their own times. They belong to the batch each time it is read, in one answer or in several,
/// and also if shards were split and merged in between.
#[tokio::test(start_paused = true)]
async fn a_time_to_begin_at_is_a_place_in_the_stream() {
    // What happens to the shards before each record. All that come and go before the same one are empty.
    let all: [[&str; 4]; 10] = [
        ["", "", "", ""],
        ["", "s", "", ""],
        ["", "", "s", ""],
        ["", "", "ss", ""],
        ["", "", "", "s"],
        ["", "", "sm", ""],
        ["", "", "ssm", ""],
        ["", "", "ssmm", ""],
        ["", "s", "sm", "m"],
        ["", "", "sms", "m"],
    ];
    for (changes, (first, second)) in all.into_iter().flat_map(|all| [(all, (1, 1_000)), (all, (1_000, 1))]) {
        for at in 0..60 {
            let mut world = World::new(1, Duration::from_hours(24), 1);
            world.start = From::Time(START + 60_000);
            tokio::time::sleep(61 * SECOND).await;
            for (before, ms) in changes.into_iter().zip([-9, 5, -3, 7]) {
                before.chars().for_each(|one| change(&world.stream, one));
                world.put_at("a", START + 60_000 + ms);
            }
            world.stream.set(first, Faults::default());
            let one = world.process(&[(at, Harm::Ends)], None, 0.0);
            tokio::time::sleep(20 * SECOND).await;
            world.stream.set(second, Faults::default());
            let two = world.process(&[], None, 0.0);
            world.settle().await;
            assert_eq!((world.check(), world.table.gaps.lock().unwrap().clone()), (0, vec![]));
            let there: BTreeSet<_> = world.table.rows.lock().unwrap().iter().map(|row| row.value).collect();
            assert_eq!(there, BTreeSet::from([1, 2, 3]), "{changes:?}, ended at step {at}");
            world.stop(vec![one, two]).await;
        }
    }
}

/// The shards that others were made from are deleted before the next process comes, whether the first one has seen
/// them or not. Those are read then, and don't wait for what is gone.
#[tokio::test(start_paused = true)]
async fn a_shard_does_not_wait_for_deleted_ones() {
    for (changes, live) in ["s", "ss", "sm", "ssm", "ssmm"].into_iter().flat_map(|all| [(all, true), (all, false)]) {
        for at in 0..40 {
            let world = World::new(1, Duration::from_mins(4), 1);
            world.put("a");
            if live {
                changes.chars().for_each(|one| change(&world.stream, one));
            }
            let first = world.process(&[(at, Harm::Ends)], None, 0.0);
            tokio::time::sleep(20 * SECOND).await;
            // One that hasn't come that far stops as somebody wants it to.
            first.stop.notify_one();
            tokio::time::sleep(20 * SECOND).await;
            if !live {
                changes.chars().for_each(|one| change(&world.stream, one));
            }
            tokio::time::sleep(Duration::from_mins(5)).await;
            world.put("a");
            let open: BTreeSet<_> = world.stream.open_shards().into_iter().map(|shard| shard.id).collect();
            let listed = world.stream.shards().unwrap();
            assert!(listed.iter().all(|shard| open.contains(&shard.id)), "{listed:?}");
            let second = world.process(&[], None, 0.0);
            world.settle().await;
            assert_eq!(world.check(), 0);
            let newest = world.table.rows.lock().unwrap().iter().map(|row| row.value).max();
            assert_eq!(newest, Some(1), "{changes}, seen: {live}, ended at step {at}");
            world.stop(vec![first, second]).await;
        }
    }
}

/// The first process has decided to begin at the newest record, and ends. Then the shard is split, twice, before a
/// record was read, and the list has the new shards only some seconds later. They don't begin at their own newest
/// record, or what came before they were found would be missing.
#[tokio::test(start_paused = true)]
async fn what_arrives_after_a_start_at_the_newest_record_counts_also_in_new_shards() {
    for ends in [true, false] {
        let mut world = World::new(1, Duration::from_hours(24), 1);
        world.starts_at_the_newest = true;
        world.put("a");
        tokio::time::sleep(10 * SECOND).await;
        // After the first file, as in the next test.
        let harms = [(9, Harm::Ends)];
        let first = world.process(if ends { &harms } else { &[] }, None, 0.0);
        tokio::time::sleep(20 * SECOND).await;
        assert_eq!((first.task.is_finished(), world.table.rows.lock().unwrap().len()), (ends, 0));
        assert!(world.objects.list(None).count().await > 0);
        world.stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        for split in [true, false, true, false, false, false, false] {
            if split {
                change(&world.stream, 's');
            }
            world.put("a");
            tokio::time::sleep(SECOND).await;
        }
        let second = world.process(&[], None, 0.0);
        tokio::time::sleep(3 * TAKEOVER).await;
        world.settle().await;
        assert_eq!((world.check(), world.table.gaps.lock().unwrap().clone()), (0, vec![]));
        let there: Vec<_> = world.table.rows.lock().unwrap().iter().map(|row| row.value).collect();
        assert_eq!(there, (1..8).collect::<Vec<_>>(), "the first process has ended: {ends}");
        world.stop(vec![first, second]).await;
    }
}

/// The first process ends before it has read anything. What it was to read is deleted when the next one comes.
#[tokio::test(start_paused = true)]
async fn what_was_there_at_the_first_start_and_is_deleted_is_a_gap() {
    for (start, from) in [(From::Oldest, 0), (From::Time(START + 60_000), 60_000)] {
        let mut world = World::new(1, Duration::from_mins(4), 1);
        world.start = start.clone();
        world.put("a");
        tokio::time::sleep(90 * SECOND).await;
        world.put("a");
        // After the first file, and before the first record.
        let first = world.process(&[(9, Harm::Ends)], None, 0.0);
        tokio::time::sleep(500 * SECOND).await;
        assert!(first.task.is_finished());
        assert_eq!((world.objects.list(None).count().await, world.table.rows.lock().unwrap().len()), (1, 0));
        world.put("a");
        let second = world.process(&[], None, 0.0);
        world.settle().await;
        assert_eq!(world.check(), 0);
        let gaps = world.table.gaps.lock().unwrap().clone();
        assert_eq!(gaps.iter().map(|gap| gap.times.0 - START).collect::<Vec<_>>(), [from], "{start:?}: {gaps:?}");
        world.stop(vec![second]).await;
    }
}

/// Some minutes of up to four processes that come and go, with everything that can go wrong on the way.
async fn history(seed: u64) {
    let mut random = StdRng::seed_from_u64(seed);
    let short = random.random_bool(0.2);
    let retention = if short { Duration::from_mins(4) } else { Duration::from_hours(24) };
    let mut world = World::new(random.random_range(1..4), retention, seed);
    world.takeover_after = Some(TAKEOVER);
    // From the oldest record, from the newest one, or from some time, which can be one of which the stream has
    // nothing any more by the time that the first process comes.
    match random.random_range(0..10) {
        0 | 1 => world.starts_at_the_newest = true,
        2 | 3 => world.start = From::Time(START + random.random_range(-600_000..400_000)),
        _ => {}
    }
    if random.random_bool(0.2) {
        world.settings.pace.ahead = 1_000;
    }
    let faults = Faults {
        busy: *[0.0, 0.2].choose(&mut random).unwrap(),
        empty: *[0.0, 0.3].choose(&mut random).unwrap(),
        other: *[0.0, 0.05].choose(&mut random).unwrap(),
        expired: *[0.0, 0.1].choose(&mut random).unwrap(),
        old_list: *[0.0, 0.5].choose(&mut random).unwrap(),
    };
    world.stream.set(*[1, 3, 1_000].choose(&mut random).unwrap(), faults);
    let store_fails = *[0.0, 0.0, 0.02].choose(&mut random).unwrap();
    let keys: Vec<_> = (0..random.random_range(1..12)).map(|n| format!("key-{n}")).collect();
    let mut processes: Vec<Running> = vec![];
    for _ in 0..random.random_range(20..80) {
        for _ in 0..random.random_range(0..10) {
            world.put(keys.choose(&mut random).unwrap());
        }
        match random.random_range(0..10) {
            0 | 1 if processes.len() < 4 => {
                let mut harms = vec![];
                for _ in 0..random.random_range(0..3) {
                    let harm = match random.random_range(0..4) {
                        0 => Harm::Ends,
                        1 => Harm::Stands(Duration::from_secs(random.random_range(1..40))),
                        2 => Harm::Stands(Duration::from_secs(random.random_range(30..200))),
                        _ => Harm::Stands(2 * REMEMBERED),
                    };
                    harms.push((random.random_range(0..600), harm));
                }
                let process = world.process(&harms, Some(StdRng::seed_from_u64(random.random())), store_fails);
                processes.push(process);
            }
            // One that is told to stop, whether another one is there or not.
            2 if !processes.is_empty() => {
                let process = processes.swap_remove(random.random_range(0..processes.len()));
                process.stop.notify_one();
            }
            3 => {
                let open = world.stream.open_shards();
                if open.len() < 6 {
                    world.stream.split(&open.choose(&mut random).unwrap().id);
                }
            }
            4 => {
                let mut open = world.stream.open_shards();
                open.sort_by_key(|shard| shard.hashes);
                if open.len() > 1 {
                    let first = random.random_range(0..open.len() - 1);
                    world.stream.merge(&open[first].id, &open[first + 1].id);
                }
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(random.random_range(100..15_000))).await;
    }
    world.stream.set(1_000, Faults::default());
    // Whatever befell the others, one that nothing befalls gets everything into the table.
    let last = world.process(&[], None, 0.0);
    processes.push(last);
    world.settle().await;
    world.check();
    let gaps = world.table.gaps.lock().unwrap().clone();
    assert!(short || gaps.is_empty(), "nothing was deleted: {gaps:?}");
    for process in &processes {
        *process.steps.store_fails.lock().unwrap() = 0.0;
    }
    world.stop(processes).await;
}

/// Histories in which a mistake was found: a list without shards that counted, a batch that got the records of
/// later shards when it was read again, a gap that began too late, shards after a closed one that were never
/// found, and a gap that nobody told of because its batch was read again. In the last one, a process that
/// stood still comes with a record that the stream had deleted when the next process read the batch again. The mistake
/// that 6534 found was the model's: [`a_time_to_begin_at_is_a_place_in_the_stream`].
const TAUGHT: [u64; 9] = [1017, 6043, 2019, 4046, 5026, 266, 1111, 1547, 6534];

#[tokio::test(start_paused = true)]
async fn whatever_happens_every_record_is_stored_and_the_later_one_counts() {
    let histories = std::env::var("HISTORIES").map_or(300, |n| n.parse().unwrap());
    let first = std::env::var("FIRST").map_or(0, |n| n.parse().unwrap());
    for seed in TAUGHT.into_iter().chain(first..first + histories) {
        // Printed only if it fails.
        println!("history {seed}");
        history(seed).await;
    }
}
