//! Processes that read one stream into one table, of which each can end or stand still at any step, for
//! longer than the table remembers what it was sent. Whatever happens, every record is stored, and of two
//! for the same key the later one counts.
//!
//! The processes run the files of positions, the reading, and what holds them together as they are. Only
//! the stream, the store, the table, and the clock are made up, and the hours pass at once.

use std::cmp;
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

use super::fake::{Denied, FakeStream, Faults};
use super::follow::{Claim, Follower, Output, Settings, Unsettled};
use super::positions::{Clock, From, Journal, Name, State};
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

/// How a process has lost its way to the stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CutOff {
    Entirely,
    /// Only the shards can't be read, as with a role that has lost a part of its rights.
    FromShards,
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
    /// Which calls to the stream this process alone gets no answer to.
    cut_off: Mutex<Option<CutOff>>,
    /// Whether a batch is between the last look at the files and the table, and whether the process stood still
    /// at such a moment.
    before_the_table: AtomicBool,
    stood_before_the_table: AtomicBool,
    random: Mutex<Option<StdRng>>,
    /// How often the store doesn't say whether it did as told.
    store_fails: Mutex<f64>,
    /// The calls to the store that cost something, by their kinds.
    calls: Mutex<BTreeMap<&'static str, usize>>,
}

impl Steps {
    fn count(&self, call: &'static str) {
        *self.calls.lock().unwrap().entry(call).or_default() += 1;
    }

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
        self.steps.count("PUT");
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
        self.steps.count("GET");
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
        self.steps.count("LIST");
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.steps.count("LIST");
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
        self.call_unless(&[CutOff::Entirely], call).await
    }

    /// A call to a shard.
    async fn ask<T>(&self, call: impl FnOnce(&FakeStream) -> Result<T, Problem> + Send) -> Result<T, Problem> {
        self.call_unless(&[CutOff::Entirely, CutOff::FromShards], call).await
    }

    async fn call_unless<T>(
        &self,
        cut_off: &[CutOff],
        call: impl FnOnce(&FakeStream) -> Result<T, Problem> + Send,
    ) -> Result<T, Problem> {
        self.steps.step().await;
        let is_cut_off = self.steps.cut_off.lock().unwrap().is_some_and(|now| cut_off.contains(&now));
        let answer = if is_cut_off { Err(Problem::Other("no way there".into())) } else { call(&self.stream) };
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
        self.ask(|stream| stream.pointer(shard, from)).await
    }

    async fn read(&self, pointer: &str) -> Result<Read, Problem> {
        self.ask(|stream| stream.read(pointer)).await
    }

    async fn has(&self, shard: &str, sequence_number: &str) -> Result<bool, Problem> {
        self.ask(|stream| stream.has(shard, sequence_number)).await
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
    /// The insertion time of each record, by its shard, its sequence number, and its time of arrival (ms).
    records: BTreeMap<(String, String, i64), i64>,
    gaps: Vec<Gap>,
}

impl Sent {
    fn new(taken: &Taken) -> Self {
        let one = |Arrived { shard, record, inserted }: &Arrived| {
            ((shard.id.clone(), record.sequence_number.clone(), record.arrived_at), *inserted)
        };
        Self { records: taken.records.iter().map(one).collect(), gaps: taken.gaps.clone() }
    }

    /// Whether one of `others` says that all of this is lost with its stream.
    fn is_lost_by<'a>(&self, mut others: impl Iterator<Item = &'a Self>) -> bool {
        others.any(|other| {
            other.gaps.iter().filter(|gap| gap.shard.is_none()).any(|whole| {
                let records = self.records.keys().all(|(.., arrived_at)| covers(whole, *arrived_at));
                let is_there =
                    |gap| other.gaps.contains(gap) || [gap.times.0, gap.times.1].iter().all(|at| covers(whole, *at));
                records && self.gaps.iter().all(is_there)
            })
        })
    }

    /// Whether it says of all it lacks that it can be missing.
    fn accounts_for(&self, other: &Self) -> bool {
        other.records.keys().filter(|record| !self.records.contains_key(*record)).all(|(shard, _, arrived_at)| {
            self.gaps.iter().any(|gap| gap.shard.as_ref() == Some(shard) && covers(gap, *arrived_at))
        })
    }

    /// Whether the records of both have the same insertion times. One can be earlier behind a gap: it is later than that
    /// of the record before, which is missing there.
    fn has_the_times_of(&self, other: &Self) -> bool {
        let is_behind_a_gap = |of: &Self, (shard, _, arrived_at): &(String, String, i64)| {
            of.gaps.iter().any(|gap| gap.shard.as_ref() == Some(shard) && gap.times.0 <= arrived_at + 50)
        };
        self.records.iter().all(|(record, mine)| match other.records.get(record).map(|theirs| mine.cmp(theirs)) {
            None | Some(cmp::Ordering::Equal) => true,
            Some(cmp::Ordering::Less) => is_behind_a_gap(self, record),
            Some(cmp::Ordering::Greater) => is_behind_a_gap(other, record),
        })
    }
}

/// Whether what arrived then can be missing because of the gap. The times of a shard's records are a little
/// apart from their order.
fn covers(gap: &Gap, arrived_at: i64) -> bool {
    (gap.times.0 - 50..=gap.times.1 + 50).contains(&arrived_at)
}

/// The number of the batch `id`.
fn number(id: &str) -> u64 {
    id.split_once('-').unwrap().0.parse().unwrap()
}

/// A table that remembers ids for some time only, and the number of the last batch for good.
#[derive(Debug, Default)]
struct Table {
    /// Nobody can reach it.
    is_away: AtomicBool,
    /// Bytes that a record takes as a row, besides a few.
    row: AtomicUsize,
    /// The most records that fit in one batch, if there is a limit, and the least that this ever was.
    most: Mutex<Option<usize>>,
    least: Mutex<Option<usize>>,
    rows: Mutex<Vec<Row>>,
    /// What came with each id the last time.
    sent: Mutex<HashMap<String, Sent>>,
    known: Mutex<Vec<(String, Instant)>>,
    /// How many batches came again when the id was forgotten.
    known_by_number: AtomicUsize,
    gaps: Mutex<Vec<Gap>>,
}

impl Table {
    /// Changes how many records fit in one batch. Several processes needn't agree on it.
    fn limit(&self, most: Option<usize>) {
        *self.most.lock().unwrap() = most;
        let mut least = self.least.lock().unwrap();
        *least = least.into_iter().chain(most).min();
    }

    /// Adds the rows, unless it knows the batch. Whoever sends a batch has to send the same records each
    /// time, or some would be lost, or there twice. What the stream deletes meanwhile is a gap: for the one who
    /// reads the batch again, which can come before the one who read it first, and stood still since.
    ///
    /// Batches come the first time in the order of their numbers, each with one of its own: the table takes one that
    /// comes later for known, and its rows would be missing.
    fn append(&self, id: &str, taken: &Taken) {
        let now = Sent::new(taken);
        let mut sent = self.sent.lock().unwrap();
        if let Some(before) = sent.get(id) {
            let same = now.accounts_for(before) && before.accounts_for(&now) && now.has_the_times_of(before);
            assert!(same, "batch {id} came as {before:?} before, and now as {now:?}");
        } else {
            let last = sent.keys().map(|id| number(id)).max().unwrap_or(0);
            // Another process can have made smaller batches of one that was too large for it, while this one stood
            // still.
            let comes_in_parts = taken.records.len() > self.least.lock().unwrap().unwrap_or(usize::MAX);
            // Or it was given up because its stream is gone, and a later one says so.
            let is_given_up = now.is_lost_by(sent.values());
            assert!(number(id) > last || comes_in_parts || is_given_up, "batch {id} came after number {last}");
        }
        sent.insert(id.into(), now);
        if self.knows(id) {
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
        self.known.lock().unwrap().push((id.into(), Instant::now()));
    }

    /// Waits until it can be reached.
    async fn is_there(&self) {
        while self.is_away.load(Ordering::Relaxed) {
            tokio::time::sleep(SECOND).await;
        }
    }

    fn knows(&self, id: &str) -> bool {
        let mut known = self.known.lock().unwrap();
        known.retain(|(_, since)| since.elapsed() < REMEMBERED);
        if known.iter().any(|(other, _)| other == id) {
            return true;
        }
        let is_known = number(id) <= self.last();
        self.known_by_number.fetch_add(usize::from(is_known), Ordering::Relaxed);
        is_known
    }

    fn last(&self) -> u64 {
        self.rows.lock().unwrap().iter().map(|row| number(&row.batch)).max().unwrap_or(0)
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
    fn last_number(&self) -> BoxFuture<'static, u64> {
        let (steps, table) = (self.steps.clone(), self.table.clone());
        async move {
            steps.step().await;
            table.is_there().await;
            let last = table.last();
            steps.step().await;
            last
        }
        .boxed()
    }

    fn commit(&self, batch: Name, taken: Arc<Taken>, claim: Claim) -> BoxFuture<'static, Result<usize, Unsettled>> {
        let id = batch.id;
        assert_eq!(number(&id), batch.number);
        let is_too_large = taken.records.len() > self.table.most.lock().unwrap().unwrap_or(usize::MAX).max(1);
        let mut jobs = self.jobs.lock().unwrap();
        if let Some((_, first)) = jobs.iter().find(|(other, _)| *other == id) {
            return first.clone().boxed();
        }
        let (steps, table, name) = (self.steps.clone(), self.table.clone(), id.clone());
        let job = async move {
            table.is_there().await;
            loop {
                match claim.holds().await {
                    Ok(true) => break,
                    Ok(false) => return Err(Unsettled::NotOurs),
                    Err(_) => tokio::time::sleep(SECOND).await,
                }
            }
            if is_too_large {
                steps.step().await;
                return if table.knows(&name) { Ok(0) } else { Err(Unsettled::TooLarge) };
            }
            steps.before_the_table.store(true, Ordering::SeqCst);
            steps.step().await;
            table.append(&name, &taken);
            steps.before_the_table.store(false, Ordering::SeqCst);
            steps.step().await;
            Ok(taken.records.len() * (100 + table.row.load(Ordering::Relaxed)))
        };
        let job = job.boxed().shared();
        jobs.push((id, job.clone()));
        job.boxed()
    }
}

/// A value that was put into the stream.
#[derive(Clone, Debug)]
struct Put {
    /// When its stream was made (ms).
    created_at: i64,
    shard: String,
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
    /// Where the first stream is read from, once a process has decided it.
    begins: Mutex<Option<From>>,
    /// When the stream was last told to keep its records for another time.
    changed: Mutex<Option<Instant>>,
    /// How many processes have come.
    came: Mutex<usize>,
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
            changed: Mutex::default(),
            came: Mutex::default(),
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
        let (latest, created_at) = (self.stream.latest(&shard).unwrap(), *self.stream.created().last().unwrap());
        values.push(Put { created_at, shard, arrived_at, latest });
    }

    fn process(&self, harms: &[(usize, Harm)], random: Option<StdRng>, store_fails: f64) -> Running {
        *self.came.lock().unwrap() += 1;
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
        let journal = Journal::new(files, start, self.takeover_after, clock.clone());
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

    /// The newest file of positions. An older one can be of a process that came too late, and says nothing.
    async fn newest(&self) -> Option<serde_json::Value> {
        let files = self.files().await;
        let number = |path: &Path| path.filename()?.strip_prefix('v')?.strip_suffix(".json")?.parse::<u64>().ok();
        let newest = files.into_iter().max_by_key(number)?;
        let file = self.objects.get(&newest).await.ok()?.bytes().await.unwrap();
        Some(serde_json::from_slice(&file).unwrap())
    }

    /// Reads from it where the first process began, unless that is known. The files of a later stream don't tell.
    async fn learn_the_start(&self) {
        if let Some(file) = self.newest().await {
            let start = || serde_json::from_value(file["start"].clone()).unwrap();
            self.begins.lock().unwrap().get_or_insert_with(start);
        }
    }

    /// The time from which on it is read, if it isn't read from its beginning.
    fn begins(&self) -> Option<i64> {
        if let Some(From::Time(time)) = *self.begins.lock().unwrap() { Some(time) } else { None }
    }

    /// How far the stream that is there now was read, by that file.
    async fn stored(&self) -> Option<State> {
        let mut file = self.newest().await.filter(|file| file["stream"] == self.stream.id())?;
        Some(serde_json::from_value(file["state"].take()).unwrap())
    }

    /// Tells the stream to keep its records for `retention`, whether somebody has seen what it was told before or not.
    /// It doesn't do so within a short time of the last change, nor before the first look: what was deleted until then
    /// isn't anybody's loss.
    async fn change_the_retention(&self, retention: Duration) {
        let is_soon = self.changed.lock().unwrap().is_some_and(|changed| changed.elapsed() < 90 * SECOND);
        if !is_soon && self.newest().await.is_some() {
            *self.changed.lock().unwrap() = Some(Instant::now());
            self.stream.set_retention(retention);
        }
    }

    /// Now and then, all processes end, and nobody comes for a while.
    async fn nobody_reads(&self, random: &mut StdRng, processes: &mut Vec<Running>) {
        if random.random_bool(0.05) {
            processes.drain(..).for_each(|process| process.task.abort());
            tokio::time::sleep(Duration::from_secs(random.random_range(10..900))).await;
        }
    }

    /// Now and then, the stream is deleted and created again, at once or later, and once more after that. Or the
    /// processes may not make some of the calls from now on, or may make them again.
    async fn replace(&self, random: &mut StdRng, processes: &mut Vec<Running>) {
        self.nobody_reads(random, processes).await;
        if random.random_bool(0.1) {
            self.stream.deny(Denied { describe: random.random_bool(0.2), list: random.random_bool(0.6) });
        }
        self.learn_the_start().await;
        // Before the first look, nobody has asked for anything of the stream.
        if random.random_bool(0.05) && self.begins.lock().unwrap().is_some() {
            for _ in 0..random.random_range(1..3) {
                self.stream.delete();
                let pause = if random.random_bool(0.5) { 1 } else { random.random_range(1..60_000) };
                tokio::time::sleep(Duration::from_millis(pause)).await;
                self.stream.replace();
                if random.random_bool(0.5) {
                    self.put("key-0");
                    tokio::time::sleep(Duration::from_millis(random.random_range(100..500_000))).await;
                }
            }
        }
    }

    /// One of the changes that a history can have, or none.
    async fn change(&self, random: &mut StdRng, processes: &mut Vec<Running>) {
        self.nobody_reads(random, processes).await;
        if random.random_bool(0.05) {
            self.table.limit(*[None, Some(1), Some(3), Some(10)].choose(random).unwrap());
        }
        if random.random_bool(0.1) {
            self.change_the_retention(Duration::from_mins(*[4, 8, 20].choose(random).unwrap())).await;
        }
    }

    /// Waits until every shard that the stream has was read to its end. Whatever has happened before, this comes in
    /// bounded time once nothing goes wrong any more.
    async fn read_to_the_end(&self) {
        let now = clock(self.began, 0).now();
        let open: BTreeSet<_> = self.stream.open_shards().into_iter().map(|shard| shard.id).collect();
        let left = async || {
            let stored = self.stored().await;
            let shards = self.stream.shards().unwrap().into_iter().map(|shard| shard.id);
            let is_read = |shard: &String| {
                stored.as_ref().and_then(|state| state.shards.get(shard)).is_some_and(|position| {
                    if open.contains(shard) { position.complete_until >= now } else { position.ended }
                })
            };
            shards.filter(|shard| !is_read(shard)).collect::<Vec<_>>()
        };
        let all = async {
            while !left().await.is_empty() {
                tokio::time::sleep(SECOND).await;
            }
        };
        let ended = tokio::time::timeout(Duration::from_mins(30), all).await;
        assert!(ended.is_ok(), "{:?} aren't read to their end: {:?}", left().await, self.stored().await);
    }

    /// Waits until everything is in the table that somebody asked for and that wasn't deleted before.
    async fn settle(&self) {
        let left = || {
            let mut missing = self.missing();
            missing.retain(|(key, n)| !self.is_left_out(&self.put.lock().unwrap()[key][*n]));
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
            let files = self.files().await;
            for path in files {
                let file = self.objects.get(&path).await.unwrap().bytes().await.unwrap();
                println!("{path}: {}", String::from_utf8_lossy(&file));
            }
            panic!("these never came: {never:?}\ngaps: {gaps:?}\nshards: {:?}", self.stream.shards());
        }
    }

    /// When the last record of `shard` had arrived (ms) that the table has, of those that came until `time`.
    fn last_stored(&self, shard: &str, time: i64) -> Option<i64> {
        let (rows, put) = (self.table.rows.lock().unwrap(), self.put.lock().unwrap());
        let created_at = self.stream.created().into_iter().rfind(|created_at| *created_at <= time)?;
        let stored = rows.iter().map(|row| &put[&row.key][usize::try_from(row.value).unwrap()]);
        let stored = stored.filter(|put| put.shard == shard && put.created_at == created_at && put.arrived_at <= time);
        stored.map(|put| put.arrived_at).max()
    }

    /// Whether a value lies before the start, or was deleted before a process read it, and one has said so.
    fn is_left_out(&self, put: &Put) -> bool {
        if self.begins().is_some_and(|begins| put.latest < begins) {
            return true;
        }
        let gaps = self.table.gaps.lock().unwrap();
        // The shard is the one that it was in, or one after that if nobody has seen it.
        let came_from = |shard: &String| self.stream.comes_from(put.created_at, shard, &put.shard);
        let is_of = |gap: &Gap| gap.shard.as_ref().is_none_or(came_from);
        gaps.iter().any(|gap| covers(gap, put.arrived_at) && is_of(gap))
    }

    /// Checks what a table with `dedup` returns, and returns how many rows are there twice. That may only be if
    /// another process has made smaller batches of theirs, which was too large for it, when the one that had it stood
    /// still.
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
            let lost = after.all(|put| self.is_left_out(put));
            assert!(lost, "{key} is {row:?}, and its last value {last}");
        }
        if let Some(begins) = self.begins() {
            // Nobody asked for what came before, so it is neither stored nor missed.
            let early = rows.iter().find(|row| put[&row.key][usize::try_from(row.value).unwrap()].latest < begins);
            assert!(early.is_none(), "{early:?} came before {begins}");
            let gaps = self.table.gaps.lock().unwrap();
            assert!(gaps.iter().all(|gap| gap.times.0 >= begins), "begins at {begins}: {gaps:?}");
        }
        let mut batches: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
        for row in rows.iter() {
            batches.entry((&row.key, row.value)).or_default().insert(&row.batch);
        }
        let least = self.table.least.lock().unwrap().unwrap_or(usize::MAX);
        let sent = self.table.sent.lock().unwrap();
        for (row, batches) in &batches {
            // One that landed when the next process had looked for it already, and made parts of it.
            let large = batches.iter().filter(|id| sent[**id].records.len() > least).count();
            assert!(batches.len() <= 1 + large, "{row:?} came with {batches:?}");
        }
        rows.len() - batches.len()
    }

    /// Looks for gaps of which nothing can have been lost.
    fn check_the_gaps(&self, with: With) {
        let (created, begins) = (self.stream.created(), self.begins());
        for gap in &*self.table.gaps.lock().unwrap() {
            let Some(shard) = &gap.shard else {
                assert!(created[1..].contains(&gap.times.1), "no stream was made then: {gap:?}, {created:?}");
                continue;
            };
            // As long as the last record before it is still there, nothing after that is lost. A shard can have none,
            // and one that begins with a gap has none.
            let is_first = created.contains(&gap.times.0) || begins == Some(gap.times.0);
            // It is only doubtful whether something was lost if the retention was changed, or if nobody has seen when
            // a shard ended, which can have been before the time to begin at.
            assert!(gap.certain || with == With::Changes || is_first, "{gap:?}, begins at {begins:?}");
            let stored = || self.last_stored(shard, gap.times.0).filter(|_| !is_first);
            let before = if gap.certain { Some(gap.times.0) } else { stored() };
            let deleted = self.stream.kept_since() + 20_000;
            assert!(before.is_none_or(|before| before < deleted), "nothing was deleted then: {gap:?}, {before:?}");
        }
    }

    /// Stops the processes as somebody would who wants to, and looks that nothing is left to do.
    async fn stop(&self, processes: Vec<Running>) {
        for Running { stop, task, .. } in processes {
            stop.notify_one();
            let ended = tokio::time::timeout(Duration::from_mins(30), task).await.expect("a stop doesn't end");
            ended.unwrap().unwrap();
        }
        // The last two, and one of each other process that stood still and wrote after a newer one had gone on.
        let (files, came) = (self.files().await, *self.came.lock().unwrap());
        assert!(files.len() <= came + 1, "{files:?} of {came} processes");
    }

    /// Looks that the files that late processes have left are gone as soon as the next one reads, so that they don't
    /// get more with each stop and start.
    async fn check_the_files(&self) {
        // Those that were told to stop before can still stand, twice at most.
        tokio::time::sleep(5 * REMEMBERED).await;
        let next = self.process(&[], None, 0.0);
        while !next.status.lock().reads {
            tokio::time::sleep(SECOND).await;
        }
        self.stop(vec![next]).await;
        let files = self.files().await;
        assert!(files.len() <= 2, "{files:?}");
    }

    async fn files(&self) -> Vec<Path> {
        self.objects.list(None).map(|file| file.unwrap().location).collect().await
    }
}

/// One process reads, and is harmed at the step `at`. A second one waits to take over. Meanwhile the values
/// change, and a shard is split. Returns how many steps the first one did, and whether it stood still right before it
/// wrote to the table.
async fn harmed(at: usize, harm: Harm) -> (usize, bool) {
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
    assert_eq!(world.check(), 0, "{harm:?} at {at}: rows are there twice");
    assert_eq!(world.table.gaps.lock().unwrap().clone(), []);
    let (steps, stood) = (first.steps.clone(), first.steps.stood_before_the_table.load(Ordering::SeqCst));
    // One that has ended can't say that it doesn't read any more.
    let now = [&first, &second].map(|process| (process.status.lock().reads, process.task.is_finished()));
    assert_eq!(now.iter().filter(|(reads, ended)| *reads && !ended).count(), 1, "{harm:?} at {at}: {now:?}");
    world.stop(vec![first, second]).await;
    world.settle().await;
    (steps.done.load(Ordering::SeqCst), stood)
}

/// A process ends, stands still for a moment, for longer than another one waits, or for longer than the table
/// remembers ids, at each of its steps in 15 seconds. No row is there twice after any of this.
#[tokio::test(start_paused = true)]
async fn a_process_can_be_harmed_at_any_step() {
    let mut stood_before_the_table = 0;
    for harm in [Harm::Ends, Harm::Stands(TAKEOVER / 2), Harm::Stands(2 * TAKEOVER), Harm::Stands(2 * REMEMBERED)] {
        for at in 0..400 {
            let (steps, stood) = harmed(at, harm).await;
            assert!(steps > at, "{steps} steps, and none was {at}");
            stood_before_the_table += u32::from(stood && harm == Harm::Stands(2 * REMEMBERED));
        }
    }
    // It has looked whether the batch is still its own, and writes it when the table has forgotten the id.
    assert!(stood_before_the_table > 0);
}

/// A process is told to stop while it can't reach the table. It ends, and the next one goes on at once with the batch
/// that was on its way.
#[tokio::test(start_paused = true)]
async fn a_process_can_stop_while_the_table_is_out_of_reach() {
    let mut on_its_way = 0;
    for at in 0..40 {
        let world = World::new(1, Duration::from_hours(24), 1);
        world.put("a");
        world.process(&[(at, Harm::Ends)], None, 0.0);
        tokio::time::sleep(5 * SECOND).await;
        world.table.is_away.store(true, Ordering::Relaxed);
        let second = world.process(&[], None, 0.0);
        tokio::time::sleep(2 * TAKEOVER).await;
        second.stop.notify_one();
        let ended = tokio::time::timeout(5 * SECOND, second.task).await;
        ended.expect("it waits for the table").unwrap().unwrap();
        on_its_way += u32::from(!world.newest().await.unwrap()["state"]["batch"].is_null());
        world.table.is_away.store(false, Ordering::Relaxed);
        let (third, began) = (world.process(&[], None, 0.0), Instant::now());
        world.settle().await;
        assert!(began.elapsed() < TAKEOVER, "{at}: {:?}", began.elapsed());
        assert_eq!(world.check(), 0, "{at}");
        world.stop(vec![third]).await;
    }
    assert!(on_its_way > 0);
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
        stream.split(&open.iter().find(|shard| stream.has_key(&shard.id, "a")).unwrap().id);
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

/// A process finds that records are missing, and ends at some step. Whatever that is, the next one reports them if it
/// hasn't.
#[tokio::test(start_paused = true)]
async fn a_gap_is_reported_wherever_a_process_ends() {
    for at in 0..60 {
        let world = World::new(1, Duration::from_mins(4), 1);
        world.put("a");
        let first = world.process(&[], None, 0.0);
        world.settle().await;
        world.stop(vec![first]).await;
        world.put("a");
        tokio::time::sleep(500 * SECOND).await;
        world.put("a");
        let second = world.process(&[(at, Harm::Ends)], None, 0.0);
        tokio::time::sleep(10 * SECOND).await;
        let third = world.process(&[], None, 0.0);
        world.settle().await;
        assert_eq!(world.check(), 0, "ended at step {at}");
        assert_eq!(world.table.rows.lock().unwrap().len(), 2, "ended at step {at}");
        world.stop(vec![second, third]).await;
    }
}

/// A process asks what the stream keeps, and stands still before it has the newest file. Meanwhile the stream is told
/// to keep less, another process sees that, and the stream is told to keep more again. What the first one was told is
/// older than what the file says.
#[tokio::test(start_paused = true)]
async fn what_a_process_was_told_before_the_newest_file_does_not_count() {
    for at in 0..7 {
        let world = World::new(1, Duration::from_mins(4), 1);
        world.stream.set_retention(Duration::from_mins(40));
        let first = world.process(&[], None, 0.0);
        tokio::time::sleep(300 * SECOND).await;
        world.stop(vec![first]).await;
        tokio::time::sleep(10 * SECOND).await;
        world.put("a");
        tokio::time::sleep(210 * SECOND).await;
        let stands = world.process(&[(at, Harm::Stands(40 * SECOND))], None, 0.0);
        tokio::time::sleep(2 * SECOND).await;
        world.stream.set_retention(Duration::from_mins(4));
        world.stream.refuse(Some(&world.stream.open_shards()[0].id));
        let sees = world.process(&[], None, 0.0);
        tokio::time::sleep(5 * SECOND).await;
        world.stop(vec![sees]).await;
        tokio::time::sleep(28 * SECOND).await;
        world.stream.set_retention(Duration::from_mins(40));
        world.stream.refuse(None);
        world.put("a");
        world.settle().await;
        assert_eq!(world.check(), 0, "stood still at step {at}");
        assert!(!world.table.gaps.lock().unwrap().is_empty(), "stood still at step {at}");
        world.stop(vec![stands]).await;
    }
}

/// The stream is deleted, and created again at once or later, and the process that reads ends at some step. What was
/// read of the first one is stored, what wasn't is reported, and the second one is read from its beginning. All of it
/// is there once, though the numbers of its records and the names of its shards begin anew.
#[tokio::test(start_paused = true)]
async fn a_stream_that_was_replaced_is_read_from_its_beginning() {
    for (pause, at) in [0, 40].into_iter().flat_map(|pause| (10..90).map(move |at| (pause * SECOND, at))) {
        let mut world = World::new(2, Duration::from_hours(24), 1);
        world.settings.max_age = 5 * SECOND;
        let first = world.process(&[(at, Harm::Ends)], None, 0.0);
        let put = async || {
            for n in 0..12 {
                world.put(&format!("key-{}", n % 4));
                tokio::time::sleep(SECOND).await;
            }
        };
        put().await;
        world.stream.delete();
        tokio::time::sleep(pause).await;
        world.stream.replace();
        let second = world.process(&[], None, 0.0);
        put().await;
        world.settle().await;
        world.read_to_the_end().await;
        world.stop(vec![first, second]).await;
        put().await;
        let third = world.process(&[], None, 0.0);
        world.settle().await;
        assert_eq!(world.check(), 0, "{pause:?}, ended at step {at}");
        let gaps = world.table.gaps.lock().unwrap().clone();
        let created_at = world.stream.describe().unwrap().created_at;
        assert!(matches!(&gaps[..], [Gap { shard: None, times: (_, until), .. }] if *until == created_at), "{gaps:?}");
        world.stop(vec![third]).await;
    }
}

/// A shard was split, and the list doesn't have the new ones for long. What was in them is lost with the stream, and
/// that they were missing is known, while the other shard was read further.
#[tokio::test(start_paused = true)]
async fn what_was_in_shards_that_nobody_had_found_is_reported() {
    for ends in [false, true] {
        let world = World::new(2, Duration::from_hours(24), 1);
        world.put("a");
        let first = world.process(&[], None, 0.0);
        tokio::time::sleep(100 * SECOND).await;
        world.stream.set_list_age(90 * SECOND);
        world.stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        let mut shards = world.stream.open_shards();
        shards.retain(|shard| !world.stream.has_key(&shard.id, "a"));
        let key = (0..100).map(|n| format!("key-{n}")).find(|key| world.stream.has_key(&shards[0].id, key)).unwrap();
        change(&world.stream, 's');
        for n in 0..60 {
            world.put(if n % 2 == 0 { "a" } else { &key });
            tokio::time::sleep(SECOND).await;
        }
        if ends {
            first.task.abort();
            tokio::time::sleep(SECOND).await;
        }
        world.stream.replace();
        world.stream.set(1_000, Faults::default());
        tokio::time::sleep(SECOND).await;
        world.put("a");
        let second = world.process(&[], None, 0.0);
        world.settle().await;
        let rows = world.table.rows.lock().unwrap().len();
        assert!((25..33).contains(&rows), "{rows}");
        assert_eq!(world.table.gaps.lock().unwrap().len(), 1);
        world.stop(if ends { vec![second] } else { vec![first, second] }).await;
    }
}

/// A stream is deleted before anybody has found a shard of it, and long after it has deleted its first records: nobody
/// was allowed to list the shards, or the only process that came ended at some step, and the stream before it had been
/// deleted, too. All of it is lost, from its beginning, however often a process has begun to read it.
#[tokio::test(start_paused = true)]
async fn a_stream_of_which_no_shard_was_found_is_a_gap_from_its_beginning() {
    let put = async |world: &World| {
        for _ in 0..70 {
            world.put("a");
            tokio::time::sleep(10 * SECOND).await;
        }
    };
    let ended = async |world: World, made_at: i64, what: String| {
        world.put("a");
        let last = world.process(&[], None, 0.0);
        world.settle().await;
        world.read_to_the_end().await;
        assert_eq!(world.check(), 0, "{what}");
        let gaps = world.table.gaps.lock().unwrap().clone();
        let [.., Gap { shard: None, times, .. }] = gaps[..] else { panic!("{what}: {gaps:?}") };
        assert_eq!(times, (made_at, *world.stream.created().last().unwrap()), "{what}: {gaps:?}");
        world.stop(vec![last]).await;
    };
    for restarts in [0, 1, 6] {
        let world = World::new(1, Duration::from_mins(4), 1);
        world.stream.deny(Denied { list: true, ..Denied::default() });
        for _ in 0..=restarts {
            let process = world.process(&[], None, 0.0);
            put(&world).await;
            process.task.abort();
        }
        world.stream.replace();
        world.stream.deny(Denied::default());
        ended(world, START, format!("{restarts} restarts")).await;
    }
    // At step 8, the second process has written that it reads the second stream.
    for at in 8..40 {
        let world = World::new(1, Duration::from_mins(4), 1);
        world.put("a");
        let first = world.process(&[], None, 0.0);
        world.settle().await;
        world.stop(vec![first]).await;
        world.stream.replace();
        put(&world).await;
        let second = world.process(&[(at, Harm::Ends)], None, 0.0);
        tokio::time::sleep(2 * SECOND).await;
        second.task.abort();
        world.stream.replace();
        let made_at = world.stream.created()[1];
        ended(world, made_at, format!("ended at step {at}")).await;
    }
}

/// Nobody reads for a while, in which the stream is deleted and created again, and the second one deletes records, too:
/// after the time that it keeps them for now, or after a shorter one that it had before. All that is missing is
/// reported, also if the first process was to begin at the newest record.
#[tokio::test(start_paused = true)]
async fn what_the_next_stream_has_deleted_is_reported() {
    for (is_raised, starts_at_the_newest) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut world = World::new(2, Duration::from_mins(4), 1);
        world.starts_at_the_newest = starts_at_the_newest;
        let put = async |times: u32| {
            for n in 0..times {
                world.put(&format!("key-{}", n % 4));
                tokio::time::sleep(10 * SECOND).await;
            }
        };
        let first = world.process(&[], None, 0.0);
        tokio::time::sleep(20 * SECOND).await;
        put(6).await;
        world.stop(vec![first]).await;
        put(6).await;
        world.stream.replace();
        put(40).await;
        if is_raised {
            world.stream.set_retention(Duration::from_hours(1));
        }
        put(6).await;
        let second = world.process(&[], None, 0.0);
        world.settle().await;
        world.read_to_the_end().await;
        assert_eq!(world.check(), 0);
        let gaps = world.table.gaps.lock().unwrap().clone();
        assert_eq!(gaps.iter().filter(|gap| gap.shard.is_none()).count(), 1, "{gaps:?}");
        assert_eq!(gaps.iter().filter(|gap| gap.shard.is_some() && gap.certain != is_raised).count(), 2, "{gaps:?}");
        let rows = world.table.rows.lock().unwrap().len();
        assert!((25..40).contains(&rows), "raised: {is_raised}: {rows}");
        world.stop(vec![second]).await;
    }
}

/// A process that is told to stop at gaps stops when the stream was deleted and created again, and so does the next
/// one, until one is told to go on. How far the first stream was read is known to a few seconds.
#[tokio::test(start_paused = true)]
async fn a_stream_that_was_replaced_is_a_gap() {
    let mut world = World::new(1, Duration::from_hours(24), 1);
    world.settings.stop_at_gaps = true;
    world.put("a");
    let first = world.process(&[], None, 0.0);
    tokio::time::sleep(Duration::from_mins(50)).await;
    let created_at = clock(world.began, 0).now();
    world.stream.replace();
    world.put("a");
    let why = |ended: Result<Result<(), String>, _>| ended.unwrap().unwrap_err();
    let reason = why(first.task.await);
    let second = world.process(&[], None, 0.0);
    assert_eq!(why(second.task.await), reason);
    assert!(reason.starts_with("the stream was deleted and created again") && reason.contains("on_gap"), "{reason}");
    assert_eq!(world.table.rows.lock().unwrap().len(), 1);
    world.settings.stop_at_gaps = false;
    let third = world.process(&[], None, 0.0);
    world.settle().await;
    let gaps = world.table.gaps.lock().unwrap().clone();
    let [Gap { shard: None, times: (from, until), .. }] = gaps[..] else { panic!("{gaps:?}") };
    assert_eq!(until, created_at);
    assert!((1..25_000).contains(&(until - from)), "{gaps:?}");
    world.stop(vec![third]).await;
}

/// A process ends after a commit and before the next file, and the next one comes when the table has forgotten the id
/// of that batch. The table knows it by its number.
#[tokio::test(start_paused = true)]
async fn a_batch_that_is_sent_again_after_the_table_has_forgotten_its_id_is_there_once() {
    let mut sent_again = 0;
    for at in 0..120 {
        let world = World::new(1, Duration::from_hours(24), 1);
        let first = world.process(&[(at, Harm::Ends)], None, 0.0);
        for _ in 0..15 {
            world.put("a");
            tokio::time::sleep(SECOND).await;
        }
        first.stop.notify_one();
        tokio::time::sleep(2 * REMEMBERED).await;
        let second = world.process(&[], None, 0.0);
        world.settle().await;
        assert_eq!(world.check(), 0, "ended at step {at}");
        sent_again += world.table.known_by_number.load(Ordering::Relaxed);
        world.stop(vec![first, second]).await;
    }
    assert!(sent_again > 0);
}

/// Somebody deletes the files, so that the stream is read once more. The next batches have higher numbers than those
/// that the table has, or it would take them for known.
#[tokio::test(start_paused = true)]
async fn the_numbers_go_on_without_the_files() {
    for at in 0..60 {
        let world = World::new(1, Duration::from_hours(24), 1);
        for _ in 0..5 {
            world.put("a");
        }
        let first = world.process(&[], None, 0.0);
        world.settle().await;
        world.stop(vec![first]).await;
        let files: Vec<_> = world.objects.list(None).map(|file| file.unwrap().location).collect().await;
        for file in &files {
            world.objects.delete(file).await.unwrap();
        }
        world.put("a");
        // The first one to come can end at any step.
        let second = world.process(&[(at, Harm::Ends)], None, 0.0);
        tokio::time::sleep(20 * SECOND).await;
        let third = world.process(&[], None, 0.0);
        world.settle().await;
        let mut there: Vec<_> = world.table.rows.lock().unwrap().iter().map(|row| row.value).collect();
        there.sort_unstable();
        assert_eq!(there, [0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5], "ended at step {at}");
        world.stop(vec![second, third]).await;
    }
}

/// Nobody reads for two days. The stream had been told to keep its records for one day, and is told a week at some time
/// meanwhile, when some that nobody has read are deleted. The shard was split before or not. Whatever is lost is
/// reported as something that may be, and everything else is stored soon.
#[tokio::test(start_paused = true)]
async fn records_that_were_deleted_before_the_retention_was_raised_are_reported() {
    let hour = Duration::from_hours(1);
    for (split, raised_after) in [false, true].into_iter().flat_map(|split| [0, 12, 30, 47].map(|after| (split, after)))
    {
        let world = World::new(1, 24 * hour, 1);
        world.put("a");
        let first = world.process(&[], None, 0.0);
        tokio::time::sleep(60 * SECOND).await;
        world.stop(vec![first]).await;
        tokio::time::sleep(hour).await;
        world.put("a");
        if split {
            change(&world.stream, 's');
        }
        for after in 1..48 {
            if after == raised_after {
                world.stream.set_retention(168 * hour);
            }
            tokio::time::sleep(hour).await;
        }
        if raised_after == 0 {
            world.stream.set_retention(168 * hour);
        }
        world.put("a");
        let began = Instant::now();
        let second = world.process(&[], None, 0.0);
        world.settle().await;
        world.read_to_the_end().await;
        assert!(began.elapsed() < Duration::from_mins(2), "split: {split}: {:?}", began.elapsed());
        world.check();
        let there: BTreeSet<_> = world.table.rows.lock().unwrap().iter().map(|row| row.value).collect();
        let gaps = world.table.gaps.lock().unwrap().clone();
        let is_lost = raised_after == 0 || raised_after > 24;
        assert_eq!(there.contains(&1), !is_lost, "split: {split}, raised after {raised_after} h: {there:?}");
        assert_eq!(
            gaps.iter().any(|gap| !gap.certain),
            is_lost,
            "split: {split}, raised after {raised_after} h: {gaps:?}"
        );
        assert!(is_lost || gaps.is_empty(), "{gaps:?}");
        world.stop(vec![second]).await;
    }
}

/// A process is a day and more behind, and goes on, when the stream is told to keep its records for a shorter time.
#[tokio::test(start_paused = true)]
async fn records_that_are_deleted_since_the_retention_was_lowered_are_reported() {
    let hour = Duration::from_hours(1);
    let world = World::new(1, 24 * hour, 1);
    world.stream.set_retention(168 * hour);
    world.stream.set(1, Faults::default());
    for _ in 0..100 {
        world.put("a");
        tokio::time::sleep(hour).await;
    }
    let process = world.process(&[], None, 0.0);
    tokio::time::sleep(20 * SECOND).await;
    let read = world.table.rows.lock().unwrap().len();
    assert!((5..50).contains(&read), "{read}");
    world.stream.set_retention(24 * hour);
    world.settle().await;
    let gaps = world.table.gaps.lock().unwrap().clone();
    assert!(matches!(gaps[..], [Gap { certain: true, .. }]), "{gaps:?}");
    assert_eq!(world.check(), 0);
    assert!(world.table.rows.lock().unwrap().len() < 60);
    world.stop(vec![process]).await;
}

/// Of a shard that can't be read, the metrics say so, also while the others can be. It doesn't count as failing before
/// it has lasted, since a call can fail now and then.
#[tokio::test(start_paused = true)]
async fn a_shard_that_can_not_be_read_is_named() {
    let world = World::new(2, Duration::from_hours(24), 1);
    let [shard, _] = &world.stream.open_shards()[..] else { panic!("two shards") };
    world.stream.refuse(Some(&shard.id));
    let process = world.process(&[], None, 0.0);
    let status = || {
        let now = process.status.lock();
        (now.connected, now.failing.clone())
    };
    for second in 0..120_u32 {
        (0..10).for_each(|n| world.put(&format!("key-{n}")));
        tokio::time::sleep(SECOND).await;
        let (connected, failing) = status();
        assert!(second < 5 || !connected);
        assert!(second < 5 || failing.is_some() == (second > 60) || second.abs_diff(60) < 5, "{second}: {failing:?}");
    }
    let why = format!("can't read {}: GetShardIterator: AccessDeniedException not authorized (HTTP 400)", shard.id);
    assert_eq!(status().1, Some(why));
    assert!(!world.table.rows.lock().unwrap().is_empty());
    world.stream.refuse(None);
    world.settle().await;
    tokio::time::sleep(2 * SECOND).await;
    assert_eq!(status(), (true, None));
    world.stop(vec![process]).await;
}

/// A reader that goes on writing its files, and gets nothing into the table, says so. Without records there is nothing
/// to say.
#[tokio::test(start_paused = true)]
async fn a_reader_that_gets_nowhere_says_so() {
    // It would let another one try otherwise.
    let world = World { takeover_after: None, ..World::new(2, Duration::from_hours(24), 1) };
    let process = world.process(&[], None, 0.0);
    let stalled = || process.status.lock().stalled;
    world.put("a");
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_mins(1)).await;
        assert_eq!(stalled(), 0);
    }
    world.stream.set(1_000, Faults { other: 1.0, ..Faults::default() });
    world.put("a");
    tokio::time::sleep(Duration::from_mins(9)).await;
    assert_eq!(stalled(), 0);
    tokio::time::sleep(Duration::from_mins(3)).await;
    assert_eq!(stalled(), 2);
    world.stream.set(1_000, Faults::default());
    world.settle().await;
    tokio::time::sleep(Duration::from_mins(1)).await;
    assert_eq!(stalled(), 0);
    world.stop(vec![process]).await;
}

/// How large the rows are decides how much is stored at a time, and not how many shards are read.
#[tokio::test(start_paused = true)]
async fn large_rows_let_no_shard_wait_for_another() {
    let world = World::new(16, Duration::from_hours(24), 1);
    world.table.row.store(1 << 20, Ordering::Relaxed);
    let shards = world.stream.open_shards();
    let key_of =
        |shard: &Shard| (0..1_000).map(|n| n.to_string()).find(|key| world.stream.has_key(&shard.id, key)).unwrap();
    let keys: Vec<_> = shards.iter().map(key_of).collect();
    let process = world.process(&[], None, 0.0);
    for second in 0..120 {
        for key in &keys {
            world.put(key);
        }
        tokio::time::sleep(SECOND).await;
        let complete_until = process.status.lock().complete_until.clone();
        let behind = complete_until.values().map(|until| clock(world.began, 0).now() - until).max();
        // A record waits for the next read, then for others, and then the batch before has to be done.
        assert!(second < 20 || (complete_until.len(), behind < Some(9_000)) == (16, true), "{complete_until:?}");
    }
    world.settle().await;
    world.stop(vec![process]).await;
}

/// A process that is told to stop says that it reads no more. So the next one doesn't have to find out.
#[tokio::test(start_paused = true)]
async fn the_next_process_goes_on_soon_after_a_stop() {
    let world = World::new(1, Duration::from_hours(24), 1);
    world.put("a");
    let first = world.process(&[], None, 0.0);
    world.settle().await;
    let second = world.process(&[], None, 0.0);
    tokio::time::sleep(5 * SECOND).await;
    world.stop(vec![first]).await;
    let stopped = Instant::now();
    while !second.status.lock().reads {
        tokio::time::sleep(SECOND / 10).await;
    }
    assert!(stopped.elapsed() <= TAKEOVER / 3 + SECOND, "{:?}", stopped.elapsed());
    world.stop(vec![second]).await;
}

/// A process that has lost its way to the stream lets another one read, and goes on itself once it can.
#[tokio::test(start_paused = true)]
async fn a_process_that_is_cut_off_gives_up_its_place() {
    for how in [CutOff::Entirely, CutOff::FromShards] {
        let world = World::new(3, Duration::from_hours(24), 1);
        let first = world.process(&[], None, 0.0);
        let put = || (0..20).for_each(|n| world.put(&format!("key-{n}")));
        put();
        world.settle().await;
        let second = world.process(&[], None, 0.0);
        let reads = |process: &Running| process.status.lock().reads;
        // An outage that is shorter than that changes nothing.
        *first.steps.cut_off.lock().unwrap() = Some(how);
        put();
        tokio::time::sleep(Duration::from_secs(25)).await;
        *first.steps.cut_off.lock().unwrap() = None;
        tokio::time::sleep(4 * TAKEOVER).await;
        assert_eq!((reads(&first), reads(&second), world.missing()), (true, false, vec![]), "{how:?}");

        *first.steps.cut_off.lock().unwrap() = Some(how);
        put();
        let since = Instant::now();
        world.settle().await;
        // The last call that fails can come up to 30 s later than that, as long as it waits between two.
        let limit = TAKEOVER + 30 * SECOND + TAKEOVER / 3 + 15 * SECOND;
        assert!(since.elapsed() < limit, "{how:?}: {:?}", since.elapsed());
        assert_eq!((reads(&first), reads(&second)), (false, true), "{how:?}");

        // It is there again for when the other one ends.
        tokio::time::sleep(4 * TAKEOVER).await;
        *first.steps.cut_off.lock().unwrap() = None;
        *second.steps.cut_off.lock().unwrap() = Some(how);
        put();
        world.settle().await;
        assert_eq!((reads(&first), reads(&second)), (true, false), "{how:?}");
        world.stop(vec![first, second]).await;
        world.check();
    }
}

/// It first finishes the batch that is on its way to the table.
#[tokio::test(start_paused = true)]
async fn a_process_that_is_cut_off_keeps_its_place_for_a_batch() {
    let world = World::new(2, Duration::from_hours(24), 1);
    let first = world.process(&[], None, 0.0);
    world.put("a");
    world.settle().await;
    let second = world.process(&[], None, 0.0);
    world.table.is_away.store(true, Ordering::Relaxed);
    world.put("b");
    tokio::time::sleep(20 * SECOND).await;
    assert!(!world.newest().await.unwrap()["state"]["batch"].is_null());
    *first.steps.cut_off.lock().unwrap() = Some(CutOff::Entirely);
    tokio::time::sleep(4 * TAKEOVER).await;
    let reads = |process: &Running| process.status.lock().reads;
    assert_eq!((reads(&first), reads(&second)), (true, false));
    world.table.is_away.store(false, Ordering::Relaxed);
    world.put("c");
    world.settle().await;
    assert_eq!((reads(&first), reads(&second)), (false, true));
    world.stop(vec![first, second]).await;
    assert_eq!(world.check(), 0);
}

/// Without another process, one that was cut off goes on soon after it finds the way. Until then, it says what is
/// wrong.
#[tokio::test(start_paused = true)]
async fn a_process_that_was_cut_off_goes_on_by_itself() {
    let world = World::new(2, Duration::from_hours(24), 1);
    let process = world.process(&[], None, 0.0);
    for how in [CutOff::Entirely, CutOff::FromShards] {
        *process.steps.cut_off.lock().unwrap() = Some(how);
        world.put("a");
        let failing = || process.status.lock().failing.clone();
        tokio::time::sleep(Duration::from_mins(2)).await;
        for second in 0..1_200 {
            assert!(failing().is_some(), "{how:?}, {second}");
            tokio::time::sleep(SECOND).await;
        }
        *process.steps.cut_off.lock().unwrap() = None;
        let since = Instant::now();
        world.settle().await;
        assert!(since.elapsed() < Duration::from_mins(1), "{how:?}: {:?}", since.elapsed());
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(failing(), None, "{how:?}");
    }
    world.stop(vec![process]).await;
}

/// What the documentation says about the cost of the files, for a stream in which something arrives all the time: a
/// file for each batch, and a listing for each file.
#[tokio::test(start_paused = true)]
async fn the_files_of_a_batch_cost_as_much_as_the_documentation_says() {
    let mut world = World::new(1, Duration::from_hours(24), 1);
    world.settings.max_age = 10 * SECOND;
    let process = world.process(&[], None, 0.0);
    tokio::time::sleep(60 * SECOND).await;
    let calls = || process.steps.calls.lock().unwrap().clone();
    let batches = || world.table.sent.lock().unwrap().len();
    let (calls_before, before) = (calls(), batches());
    for _ in 0..3600 {
        world.put("a");
        tokio::time::sleep(SECOND).await;
    }
    let calls: BTreeMap<_, _> = calls().into_iter().map(|(call, n)| (call, n - calls_before[call])).collect();
    let batches = batches() - before;
    println!("{batches} batches in an hour: {calls:?}");
    assert!((355..=365).contains(&batches));
    assert!(calls["PUT"].abs_diff(batches) <= 2 && calls["LIST"].abs_diff(batches) <= 2);
    world.settle().await;
    world.stop(vec![process]).await;
}

/// The next process gets a list of shards that is older than the ones of the batch that it reads again. It asks for a
/// newer one then.
#[tokio::test(start_paused = true)]
async fn an_old_list_only_delays_a_batch_that_is_read_again() {
    for at in 0..160 {
        let mut world = World::new(1, Duration::from_hours(24), 1);
        world.takeover_after = None;
        world.put("a");
        tokio::time::sleep(10 * SECOND).await;
        let first = world.process(&[(at, Harm::Ends)], None, 0.0);
        tokio::time::sleep(SECOND / 2).await;
        change(&world.stream, 's');
        world.put("a");
        tokio::time::sleep(4 * SECOND).await;
        first.task.abort();
        world.stream.set(1_000, Faults { old_list: 1.0, ..Faults::default() });
        let second = world.process(&[], None, 0.0);
        tokio::time::sleep(6 * SECOND).await;
        world.stream.set(1_000, Faults::default());
        world.put("a");
        let began = Instant::now();
        world.settle().await;
        world.read_to_the_end().await;
        assert!(began.elapsed() < Duration::from_mins(1), "ended at step {at}: {:?}", began.elapsed());
        world.stop(vec![second]).await;
    }
}

/// What a history can have besides processes, shards, and faults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum With {
    Nothing,
    /// The stream is told to keep its records for longer or for shorter, there are times in which nobody reads, lists
    /// of shards can be old, and few records fit in one batch.
    Changes,
    /// The stream is deleted and created again, some calls are denied for a while, and there are times in which nobody
    /// reads.
    Replacements,
    /// Processes lose their way to the stream, each for itself, and can find it again.
    CutOffs,
}

/// What befalls a process, and at which steps.
fn harms(random: &mut StdRng) -> Vec<(usize, Harm)> {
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
    harms
}

/// Some minutes of up to four processes that come and go, with everything that can go wrong on the way.
async fn history(seed: u64, with: With) {
    let mut random = StdRng::seed_from_u64(seed);
    let mut changes = StdRng::seed_from_u64(seed.wrapping_mul(7919));
    let short =
        random.random_bool(0.2) || with == With::Changes || (with == With::Replacements && changes.random_bool(0.6));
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
    if with == With::Changes {
        world.stream.set_list_age(Duration::from_secs(changes.random_range(5..90)));
        world.table.limit(*[None, Some(1), Some(3), Some(10)].choose(&mut changes).unwrap());
        world.stream.set_retention(Duration::from_mins(*[4, 8, 20].choose(&mut changes).unwrap()));
    }
    let store_fails = *[0.0, 0.0, 0.02].choose(&mut random).unwrap();
    let keys: Vec<_> = (0..random.random_range(1..12)).map(|n| format!("key-{n}")).collect();
    let mut processes: Vec<Running> = vec![];
    for _ in 0..random.random_range(20..80) {
        for _ in 0..random.random_range(0..10) {
            world.put(keys.choose(&mut random).unwrap());
        }
        match random.random_range(0..10) {
            0 | 1 if processes.len() < 4 => {
                let harms = harms(&mut random);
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
        match with {
            With::Nothing | With::CutOffs => {}
            With::Changes => world.change(&mut changes, &mut processes).await,
            With::Replacements => world.replace(&mut changes, &mut processes).await,
        }
        if with == With::CutOffs
            && let Some(process) = processes.choose(&mut changes)
        {
            let how = [None, None, Some(CutOff::Entirely), Some(CutOff::FromShards)].choose(&mut changes).unwrap();
            *process.steps.cut_off.lock().unwrap() = *how;
        }
        tokio::time::sleep(Duration::from_millis(random.random_range(100..15_000))).await;
    }
    world.stream.set(1_000, Faults::default());
    world.stream.deny(Denied::default());
    // Whatever befell the others, one that nothing befalls gets everything into the table.
    let last = world.process(&[], None, 0.0);
    processes.push(last);
    world.settle().await;
    world.read_to_the_end().await;
    world.check();
    let gaps = world.table.gaps.lock().unwrap().clone();
    assert!(short || gaps.iter().all(|gap| gap.shard.is_none()), "nothing was deleted: {gaps:?}");
    world.check_the_gaps(with);
    for process in &processes {
        *process.steps.store_fails.lock().unwrap() = 0.0;
    }
    world.stop(processes).await;
    world.check_the_files().await;
}

/// Histories in which a mistake was found: a list without shards that counted, a batch that got the records of
/// later shards when it was read again, a gap that began too late, shards after a closed one that were never
/// found, and a gap that nobody told of because its batch was read again. In the last one, a process that
/// stood still comes with a record that the stream had deleted when the next process read the batch again. The mistake
/// that 6534 found was the model's: [`a_time_to_begin_at_is_a_place_in_the_stream`]. So was that of 52500, where three
/// processes that stood still write a file each after the last one has stopped.
const TAUGHT: [u64; 10] = [1017, 6043, 2019, 4046, 5026, 266, 1111, 1547, 6534, 52500];

/// The same for those with changes. In the first one, a process looked at the stream, then at the files, and wrote what
/// it had seen, though the reader before it had seen something newer. In 10648, only an old list has a shard that
/// nobody had read. In 2526, the stream deletes a shard after its loss was reported, up to a time long after it was
/// closed. The others notice faults that were put in to try them: a file that doesn't say what is missing of the batch
/// on its way (131, 2265), and a gap from which on a shard counts as read (101).
const TAUGHT_BY_CHANGES: [u64; 6] = [53, 101, 131, 2265, 2526, 10648];

/// The histories to go through: those that `taught` something and the first ones, or others by the environment.
fn histories(taught: &[u64]) -> impl Iterator<Item = u64> {
    let number = |name| std::env::var(name).ok().map(|n| n.parse::<u64>().unwrap());
    let (first, all) = (number("FIRST"), number("HISTORIES").unwrap_or(100));
    let taught = if first.is_none() { taught } else { &[] };
    let first = first.unwrap_or(0);
    taught.iter().copied().chain(first..first + all)
}

#[tokio::test(start_paused = true)]
async fn whatever_happens_every_record_is_stored_and_the_later_one_counts() {
    for seed in histories(&TAUGHT) {
        // Printed only if it fails.
        println!("history {seed}");
        history(seed, With::Nothing).await;
    }
}

/// No seed is kept for these: about every tenth one notices a gap that begins too late.
#[tokio::test(start_paused = true)]
async fn whatever_goes_with_a_stream_is_reported_and_the_rest_is_stored() {
    for seed in histories(&[]) {
        println!("history {seed} with replacements");
        history(seed, With::Replacements).await;
    }
}

#[tokio::test(start_paused = true)]
async fn whatever_the_stream_deletes_is_reported_and_the_rest_is_stored() {
    for seed in histories(&TAUGHT_BY_CHANGES) {
        println!("history {seed} with changes");
        history(seed, With::Changes).await;
    }
}

#[tokio::test(start_paused = true)]
async fn whatever_a_process_can_not_reach_another_one_reads() {
    for seed in histories(&[]) {
        println!("history {seed} with cut-offs");
        history(seed, With::CutOffs).await;
    }
}
