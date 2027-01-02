//! Two processes with the same state, of which each can end or be held up at any step. Whatever happens,
//! every incident is raised once and cleared once.
//!
//! The processes run the rules and the journal as they are. Only their ways to the store and to the
//! events table have a gate, and a test decides who goes on next.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tempfile::TempDir;
use timelake::arrow::array::{ArrayRef, AsArray, Float64Array, StringArray, TimestampMicrosecondArray};
use timelake::arrow::datatypes::TimestampMicrosecondType;
use timelake::{AppendOptions, TableOptions};

use super::in_force::SetAside;
use super::journal::EventLog;
use super::variant::Which;
use super::*;

mod any_change;
mod changes;
mod histories;
mod kinds;
mod limits;
mod lost;
mod outcomes;
mod review;
mod skipped;

/// The id of the table, for the journals.
const TABLE: &str = "t";

/// Where a process waits before each step, and what the driver lets through.
#[derive(Debug, Default)]
struct Gate {
    waiting: AtomicUsize,
    /// Steps that were let through and aren't done.
    under_way: AtomicUsize,
    permits: AtomicUsize,
}

/// A step under way.
struct Step<'g>(&'g Gate);

impl Drop for Step<'_> {
    fn drop(&mut self) {
        self.0.under_way.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Gate {
    async fn pass(&self) -> Step<'_> {
        self.waiting.fetch_add(1, Ordering::SeqCst);
        // Nobody has to be woken: who gives a permit polls the process next.
        poll_fn(|_| {
            let taken = self.permits.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
            if taken.is_ok() { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
        self.under_way.fetch_add(1, Ordering::SeqCst);
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        Step(self)
    }

    /// Resolves when the process waits for the next step, and none is under way.
    async fn arrival(&self) {
        poll_fn(|_| {
            let at_rest = self.under_way.load(Ordering::SeqCst) == 0 && self.waiting.load(Ordering::SeqCst) > 0;
            if at_rest { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
    }
}

/// Runs `work` until its next step isn't let through, after `steps` that are.
async fn held_up_after(steps: usize, work: Pin<&mut impl Future>, gate: &Gate) {
    gate.permits.store(steps, Ordering::SeqCst);
    tokio::select! {
        biased;
        _ = work => panic!("nothing holds it up"),
        () = gate.arrival() => {}
    }
}

/// How often a process gets no answer from the store or the events table, in a random but repeatable way.
#[derive(Debug)]
struct Faults(Mutex<(StdRng, f64)>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    Comes,
    /// Nothing was done.
    Failed,
    /// It was done, and nobody learns of it.
    Lost,
}

impl Faults {
    fn new(seed: u64, rate: f64) -> Arc<Self> {
        Arc::new(Self(Mutex::new((StdRng::seed_from_u64(seed), rate))))
    }

    fn happens(&self) -> bool {
        let (rng, rate) = &mut *self.0.lock().unwrap();
        *rate > 0.0 && rng.random_bool(*rate)
    }

    fn next(&self) -> Answer {
        match self.happens() {
            false => Answer::Comes,
            true if self.0.lock().unwrap().0.random_bool(0.5) => Answer::Failed,
            true => Answer::Lost,
        }
    }

    fn check(&self) -> StoreResult<()> {
        if self.happens() { Err(no_answer()) } else { Ok(()) }
    }
}

fn no_answer() -> object_store::Error {
    object_store::Error::Generic { store: "faulty", source: "no answer".into() }
}

/// What a test sees of all processes.
#[derive(Debug, Default)]
struct Seen {
    /// Every state that was the newest one when it was stored: the time of the newest row of each
    /// device, and the ids of the events with it.
    states: Vec<(HashMap<String, i64>, Vec<String>)>,
    /// The ids of the events that somebody was told are in their table.
    written: HashSet<String>,
    /// What the process was doing that stored each of `states` ([`GatedStore::doing`]).
    looks: Vec<usize>,
}

/// A process's way to the store.
#[derive(Debug)]
struct GatedStore {
    /// The id of the table that the states are for.
    table: String,
    gate: Arc<Gate>,
    faults: Arc<Faults>,
    objects: Arc<dyn ObjectStore>,
    seen: Arc<Mutex<Seen>>,
    /// What its process is doing now, as a number that a test gives it.
    doing: Arc<AtomicUsize>,
}

impl fmt::Display for GatedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "gated: {}", self.objects)
    }
}

/// The number of a state's file.
fn number(path: &Path) -> u64 {
    path.filename().unwrap().trim_start_matches('v').trim_end_matches(".parquet").parse().unwrap()
}

fn column<'a>(rows: &'a RecordBatch, name: &str) -> &'a StringArray {
    rows[name].as_string()
}

#[async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(&self, path: &Path, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> {
        let _step = self.gate.pass().await;
        let answer = self.faults.next();
        if answer == Answer::Failed {
            return Err(no_answer());
        }
        let (folder, _) = path.as_ref().rsplit_once('/').unwrap();
        let there = self.objects.list_with_delimiter(Some(&Path::from(folder))).await?.objects;
        let is_newest = there.iter().all(|file| number(&file.location) < number(path));
        let stored = self.objects.put_opts(path, payload.clone(), options).await?;
        if is_newest {
            let (state, events) = State::decode(payload.into(), &self.table).unwrap().unwrap();
            let last = |(name, series): (&Arc<str>, &state::Series)| {
                let name: HashMap<String, String> = serde_json::from_str(name).unwrap();
                (name["device"].clone(), series.last)
            };
            self.seen.lock().unwrap().looks.push(self.doing.load(Ordering::SeqCst));
            let ids = events.iter().flat_map(|rows| column(rows, "id").iter().flatten().map(String::from));
            self.seen.lock().unwrap().states.push((state.series.iter().map(last).collect(), ids.collect()));
        }
        if answer == Answer::Lost { Err(no_answer()) } else { Ok(stored) }
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.objects.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        let _step = self.gate.pass().await;
        self.faults.check()?;
        self.objects.get_opts(path, options).await
    }

    fn delete_stream(&self, paths: BoxStream<'static, StoreResult<Path>>) -> BoxStream<'static, StoreResult<Path>> {
        let (gate, objects) = (self.gate.clone(), self.objects.clone());
        let deleted = async move {
            let _step = gate.pass().await;
            objects.delete_stream(paths).collect::<Vec<_>>().await
        };
        futures::stream::once(deleted).flat_map(futures::stream::iter).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        let _step = self.gate.pass().await;
        self.faults.check()?;
        self.objects.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.objects.copy_opts(from, to, options).await
    }
}

/// A process's way to the events table.
#[derive(Debug)]
struct GatedLog {
    gate: Arc<Gate>,
    faults: Arc<Faults>,
    log: Arc<dyn EventLog>,
    seen: Arc<Mutex<Seen>>,
}

#[async_trait]
impl EventLog for GatedLog {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        let _step = self.gate.pass().await;
        let answer = self.faults.next();
        if answer == Answer::Failed {
            return Err(timelake::Error::from(no_answer()).into());
        }
        let new = self.log.append(id, rows).await?;
        if answer == Answer::Lost {
            return Err(timelake::Error::from(no_answer()).into());
        }
        let ids = rows.iter().flat_map(|rows| column(rows, "id").iter().flatten().map(String::from));
        self.seen.lock().unwrap().written.extend(ids);
        Ok(new)
    }
}

/// An event: its device, when it was, whether it was raised, and since when (seconds).
type Told = (String, i64, bool, i64);

fn told(rows: &RecordBatch) -> impl Iterator<Item = Told> {
    let second = |name: &str, row| (rows[name].as_primitive::<TimestampMicrosecondType>().value(row) - START) / SECOND;
    (0..rows.num_rows()).map(move |row| {
        let raised = column(rows, "state").value(row) == "raised";
        (column(rows, "device").value(row).into(), second("time", row), raised, second("since", row))
    })
}

/// Two events tables in memory. One keeps every row, and knows the ids of its batches. The other has
/// forgotten them, and keeps one of the rows with the same key.
#[derive(Debug, Default)]
struct Memory {
    known: Mutex<HashSet<String>>,
    rows: Mutex<Vec<Told>>,
    deduplicated: Mutex<BTreeSet<Told>>,
}

#[async_trait]
impl EventLog for Memory {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        self.deduplicated.lock().unwrap().extend(rows.iter().flat_map(told));
        let new = self.known.lock().unwrap().insert(id.into());
        if new {
            self.rows.lock().unwrap().extend(rows.iter().flat_map(told));
        }
        Ok(new)
    }
}

const SECOND: i64 = 1_000_000;
/// 2026-01-01.
const START: i64 = 1_767_225_600 * SECOND;

/// A reading: device, second, and whether it is over the limit.
type Reading = (&'static str, i64, bool);

/// A table with a rule. What a process knows of the table is enough for its queries for an hour.
struct Fixture {
    _dir: TempDir,
    lake: Lake,
    table: Table,
    config: Config,
    rules: Rules,
}

impl Fixture {
    /// A value over 80 is hot.
    async fn new() -> Self {
        Self::with("{name: hot, range: {column: value, max: 80}}").await
    }

    async fn with(rule: &str) -> Self {
        let dir = TempDir::new().unwrap();
        let warehouse = dir.path().display().to_string();
        let lake = Lake::open(&warehouse, HashMap::new()).unwrap();
        let schema = timelake::parse_schema("time:timestamptz, device:string, value:double").unwrap();
        let options = TableOptions {
            time_column: Some("time".into()),
            series_key: vec!["device".into()],
            properties: [("timelake.version-check-interval".to_string(), "1h".to_string())].into(),
            ..TableOptions::default()
        };
        let table = lake.create_table("iot.r", &schema, options).await.unwrap();
        let config = Config::from_yaml(&format!(
            "name: p\nwarehouse: {warehouse}\noutputs: {{table: {{name: iot.r}}}}\nrules: [{rule}]"
        ))
        .unwrap();
        let rules = Self::rules(&lake, &config, &table).await;
        Self { _dir: dir, lake, table, config, rules }
    }

    async fn rules(lake: &Lake, config: &Config, table: &Table) -> Rules {
        Rules::new(lake, config, &Arc::default(), table, Opening::First).await.unwrap().unwrap()
    }

    /// The rules of another process, whose way to their state has the `gate`.
    async fn of_process(&self, gate: &Arc<Gate>) -> Rules {
        let lake = Lake::open(self.config.warehouse.as_deref().unwrap(), HashMap::new()).unwrap();
        let table = lake.table("iot.r").await.unwrap();
        let mut rules = Self::rules(&lake, &self.config, &table).await;
        let folder = lake.storage().path(&format!("{}/ingest/p/rules", table.location())).unwrap();
        let (gate, faults) = (gate.clone(), Faults::new(0, 0.0));
        let (id, objects) = (table.metadata().uuid().to_string(), lake.storage().object_store());
        let objects =
            GatedStore { table: id.clone(), gate, faults, objects, seen: Arc::default(), doing: Arc::default() };
        rules.journal = Journal::new(Arc::new(objects), folder, id, rules.events.log(), Arc::default());
        rules
    }

    async fn append(&self, reading: Reading) {
        let table = self.lake.table("iot.r").await.unwrap();
        table.append(&self.rows(&[reading]), AppendOptions::default()).await.unwrap();
    }

    /// The events table. Not with `lake`, which knows it as it was when it created it.
    async fn events(&self) -> Vec<Told> {
        let lake = Lake::open(self.config.warehouse.as_deref().unwrap(), HashMap::new()).unwrap();
        let sql = "SELECT device, time, state, since FROM iot.r_events ORDER BY time, device";
        let rows = Session::new(lake).sql(sql).await.unwrap().collect().await.unwrap();
        rows.iter().flat_map(told).collect()
    }

    fn rows(&self, readings: &[Reading]) -> [RecordBatch; 1] {
        let time = TimestampMicrosecondArray::from_iter_values(readings.iter().map(|r| START + r.1 * SECOND));
        let time: ArrayRef = Arc::new(time.with_timezone("UTC"));
        let columns: [(_, ArrayRef); 4] = [
            ("_ingest_ts", time.clone()),
            ("time", time),
            ("device", Arc::new(StringArray::from_iter_values(readings.iter().map(|r| r.0)))),
            ("value", Arc::new(Float64Array::from_iter_values(readings.iter().map(|r| if r.2 { 90.0 } else { 20.0 })))),
        ];
        [timelake::align_batch(&RecordBatch::try_from_iter(columns).unwrap(), &self.table.schema()).unwrap()]
    }
}

/// What the processes share. Batches are known by their position.
struct World<'f> {
    fixture: &'f Fixture,
    batches: Vec<Vec<Reading>>,
    objects: Arc<dyn ObjectStore>,
    folder: Path,
    seen: Arc<Mutex<Seen>>,
    faults: Arc<Faults>,
}

/// The batches that wait for whoever takes them.
type Queue = Mutex<VecDeque<usize>>;

/// A process that takes batches from a queue, until there are none.
struct Process<'w> {
    gate: Arc<Gate>,
    work: Pin<Box<dyn Future<Output = ()> + 'w>>,
    /// The batch that it has taken and not acknowledged.
    taken: Arc<Mutex<Option<usize>>>,
    ended: bool,
}

impl Process<'_> {
    /// Lets the process take its next step.
    async fn step(&mut self) {
        if self.ended {
            return;
        }
        self.gate.permits.fetch_add(1, Ordering::SeqCst);
        let step = async {
            tokio::select! {
                biased;
                () = &mut self.work => true,
                () = self.gate.arrival() => false,
            }
        };
        self.ended = tokio::time::timeout(Duration::from_secs(60), step).await.expect("a step doesn't end");
    }

    async fn finish(mut self) {
        while !self.ended {
            self.step().await;
        }
    }

    /// Ends the process where it is. Returns the batch that comes again.
    fn crash(self) -> Option<usize> {
        self.taken.lock().unwrap().take()
    }
}

/// The time of the clock.
fn now() -> i64 {
    Utc::now().timestamp_micros()
}

/// Tries until the events of the newest state are in their table.
async fn published(journal: &Journal) {
    while let Err(e) = journal.publish(WHOLE).await {
        assert!(matches!(e, AppendError::Retry(_)), "{e:?}");
    }
}

impl<'f> World<'f> {
    fn in_memory(fixture: &'f Fixture, batches: Vec<Vec<Reading>>) -> Self {
        Self::new(fixture, batches, Arc::new(InMemory::new()), Path::from("rules"))
    }

    fn new(fixture: &'f Fixture, batches: Vec<Vec<Reading>>, objects: Arc<dyn ObjectStore>, folder: Path) -> Self {
        Self { fixture, batches, objects, folder, seen: Arc::default(), faults: Faults::new(0, 0.0) }
    }

    /// Starts a process that writes events to `log`, and does what a pipeline does with rules.
    fn process<'w>(&'w self, log: Arc<dyn EventLog>, queue: &'w Queue) -> Process<'w> {
        let (gate, taken) = (Arc::<Gate>::default(), Arc::<Mutex<Option<usize>>>::default());
        let (objects, faults, seen) = (self.objects.clone(), self.faults.clone(), self.seen.clone());
        let table = TABLE.into();
        let (gate_of_store, faults_of_store, seen_by_store) = (gate.clone(), faults.clone(), seen.clone());
        let objects = GatedStore {
            table,
            gate: gate_of_store,
            faults: faults_of_store,
            objects,
            seen: seen_by_store,
            doing: Arc::default(),
        };
        let log = GatedLog { gate: gate.clone(), faults, log, seen };
        let journal = Journal::new(Arc::new(objects), self.folder.clone(), TABLE.into(), Arc::new(log), Arc::default());
        let work = {
            let (gate, taken) = (gate.clone(), taken.clone());
            async move {
                published(&journal).await;
                loop {
                    let Some(batch) = queue.lock().unwrap().pop_front() else { return };
                    *taken.lock().unwrap() = Some(batch);
                    let rows = self.fixture.rows(&self.batches[batch]);
                    let events = loop {
                        match self.fixture.rules.look(&journal, WHOLE, &rows, &[], now()).await {
                            Ok(Looked::Stored { events }) => break events,
                            Ok(Looked::Refused) | Err(AppendError::Retry(_)) => {}
                            Err(e) => panic!("{e:?}"),
                        }
                    };
                    if events > 0 {
                        published(&journal).await;
                    }
                    let _step = gate.pass().await;
                    self.acknowledged(batch);
                    *taken.lock().unwrap() = None;
                    // Its sender doesn't learn of it, and sends it again.
                    if self.faults.happens() {
                        queue.lock().unwrap().push_back(batch);
                    }
                }
            }
        };
        Process { gate, work: Box::pin(work), taken, ended: false }
    }

    /// Whoever sent the batch forgets it. So a state has seen its rows, and the events of that state and
    /// of all before it are in their table.
    fn acknowledged(&self, batch: usize) {
        let seen = self.seen.lock().unwrap();
        let has_seen = |last: &HashMap<String, i64>| {
            let is_in = |(device, second, _): &Reading| last.get(*device) >= Some(&(START + second * SECOND));
            self.batches[batch].iter().all(is_in)
        };
        let state = seen.states.iter().position(|(last, _)| has_seen(last)).expect("no state has seen its rows");
        for id in seen.states[..=state].iter().flat_map(|(_, ids)| ids) {
            assert!(seen.written.contains(id), "a batch is acknowledged, and an event isn't written");
        }
    }

    /// The events that there have to be: those of the rows that counted, in the order in which they did.
    fn expected(&self) -> Vec<Told> {
        let mut events = vec![];
        let (mut last, mut since) = (HashMap::<&str, i64>::new(), HashMap::<&str, i64>::new());
        for (newest, _) in &self.seen.lock().unwrap().states {
            // Every reading has a second of its own, so it says which batch it came with.
            let brought = |(device, second, _): &Reading| {
                newest.get(*device) == Some(&(START + second * SECOND)) && last.get(device) != Some(second)
            };
            let batch = self.batches.iter().find(|batch| batch.iter().any(brought)).expect("a state without new rows");
            for &(device, second, hot) in batch {
                if last.get(device).is_some_and(|last| second <= *last) {
                    continue;
                }
                last.insert(device, second);
                if hot && !since.contains_key(device) {
                    since.insert(device, second);
                    events.push((device.to_string(), second, true, second));
                } else if !hot && let Some(since) = since.remove(device) {
                    events.push((device.to_string(), second, false, since));
                }
            }
        }
        events.sort();
        events
    }

    /// Checks the events that are in both tables of `log`, once nobody works any more.
    fn check(&self, log: &Memory, what: &str) {
        let expected = self.expected();
        let mut rows = log.rows.lock().unwrap().clone();
        rows.sort();
        assert_eq!(rows, expected, "{what}: a table that knows the batches");
        let deduplicated: Vec<_> = log.deduplicated.lock().unwrap().iter().cloned().collect();
        assert_eq!(deduplicated, expected, "{what}: a table with dedup");
        let raised = expected.iter().filter(|event| event.2).count();
        assert_eq!(raised * 2, expected.len(), "{what}: not every incident has ended");
    }
}

/// A process ends, or is held up, after each of its steps, while another one has got to each of its own.
#[tokio::test]
async fn an_incident_is_raised_and_cleared_once_wherever_two_processes_meet() {
    let fixture = Fixture::new().await;
    let (mut cases, mut incidents, mut both) = (0, HashSet::new(), false);
    for ends in [true, false] {
        for steps in 0.. {
            let mut reached = true;
            for others in 0.. {
                // One device whose incident either process can find first, in a row of its own.
                let batches = vec![vec![("a", 1, true)], vec![("a", 2, true)], vec![("a", 3, false)]];
                let world = World::in_memory(&fixture, batches);
                let log = Arc::new(Memory::default());
                let (queue, of_other) = (Queue::new([0].into()), Queue::new([1].into()));
                let mut one = world.process(log.clone(), &queue);
                let mut other = world.process(log.clone(), &of_other);
                for _ in 0..steps {
                    reached &= !one.ended;
                    one.step().await;
                }
                let mut met = true;
                for _ in 0..others {
                    met &= !other.ended;
                    other.step().await;
                }
                if ends {
                    of_other.lock().unwrap().extend(one.crash());
                } else {
                    one.finish().await;
                }
                other.finish().await;
                // What the first process hadn't begun, and the end of the incident.
                queue.lock().unwrap().push_back(2);
                world.process(log.clone(), &queue).finish().await;
                let what = format!("after {steps} and {others} steps, {}", if ends { "ended" } else { "held up" });
                world.check(&log, &what);
                incidents.extend(world.expected());
                both |= world.seen.lock().unwrap().states.len() > 2;
                cases += 1;
                if !met {
                    break;
                }
            }
            if !reached {
                break;
            }
        }
    }
    // Each process has nine steps. Far fewer cases would mean that some of them have no gate any more.
    assert!(cases >= 150, "{cases}");
    // It did matter who came first.
    assert!(both && incidents.contains(&("a".into(), 1, true, 1)) && incidents.contains(&("a".into(), 2, true, 2)));
}

/// A process is held up for so long that the number of its file is free again. The file doesn't count,
/// for no one and at no time, and the next one that is stored takes it away.
#[tokio::test]
async fn a_process_that_was_held_up_does_not_bring_back_an_old_state() {
    let fixture = Fixture::new().await;
    let batches = [(1, false), (2, true), (3, true), (4, true), (5, true), (6, true), (7, false)];
    let world = World::in_memory(&fixture, batches.map(|(second, hot)| vec![("a", second, hot)]).into());
    let log = Arc::new(Memory::default());
    let files = async || {
        let files = world.objects.list_with_delimiter(Some(&Path::from("rules/_all"))).await.unwrap().objects;
        files.iter().map(|file| number(&file.location)).collect::<Vec<_>>()
    };
    let (own, others) = (Queue::new([0, 1].into()), Queue::new([].into()));
    let (mut held, mut other) = (world.process(log.clone(), &own), world.process(log.clone(), &others));
    // It has looked at the second batch, and is about to store what it found.
    while files().await != [1] || *held.taken.lock().unwrap() != Some(1) {
        held.step().await;
    }
    held.step().await;
    others.lock().unwrap().extend([2, 3, 4, 5]);
    while !other.ended {
        other.step().await;
    }
    assert_eq!(files().await, [4, 5]);
    held.step().await;
    assert_eq!(files().await, [2, 4, 5]);
    held.finish().await;
    others.lock().unwrap().push_back(6);
    world.process(log.clone(), &others).finish().await;
    assert_eq!(files().await, [5, 6]);
    // The second row was late by then, so the incident began with the third.
    assert_eq!(world.expected(), [("a".into(), 3, true, 3), ("a".into(), 7, false, 3)]);
    world.check(&log, "held up");
}

/// Batches of one to four readings, each later than all before it.
fn batches(rng: &mut StdRng) -> Vec<Vec<Reading>> {
    let mut second = 0;
    let mut reading = |rng: &mut StdRng| {
        second += 1;
        (if rng.random_bool(0.7) { "a" } else { "b" }, second, rng.random_bool(0.5))
    };
    let count = rng.random_range(4..14);
    let mut batches: Vec<Vec<_>> =
        (0..count).map(|_| (0..rng.random_range(1..=4)).map(|_| reading(rng)).collect()).collect();
    batches.push(vec![("a", 1000, false), ("b", 1001, false)]);
    batches
}

/// Batches in which some readings come after later ones, of the same batch or of one before.
fn out_of_order(rng: &mut StdRng) -> Vec<Vec<Reading>> {
    let mut batches = batches(rng);
    let last = batches.pop().unwrap();
    let sizes: Vec<_> = batches.iter().map(Vec::len).collect();
    let mut readings = batches.concat();
    for i in 0..readings.len() {
        if rng.random_bool(0.3) {
            let other = (i + rng.random_range(1..5)).min(readings.len() - 1);
            readings.swap(i, other);
        }
    }
    let mut readings = readings.into_iter();
    sizes.into_iter().map(|size| readings.by_ref().take(size).collect()).chain([last]).collect()
}

/// Two processes share the batches. At each step, one of them goes on, is held up for a while, or ends
/// and starts anew. A batch that wasn't acknowledged comes again, or never does.
async fn history(world: &World<'_>, rng: &mut StdRng, mut log: impl AsyncFnMut() -> Arc<dyn EventLog>) {
    let last = world.batches.len() - 1;
    let queue = Queue::new((0..last).collect());
    let mut processes = [world.process(log().await, &queue), world.process(log().await, &queue)];
    let (mut held, mut steps) = (0, 0);
    while !processes.iter().all(|process| process.ended) {
        // One of them is held up for `steps` more.
        let who = if steps > 0 { 1 - held } else { rng.random_range(0..2) };
        steps -= usize::from(steps > 0);
        if steps == 0 && rng.random_bool(0.05) {
            (held, steps) = (rng.random_range(0..2), rng.random_range(5..80));
        }
        if rng.random_bool(0.03) {
            let new = world.process(log().await, &queue);
            let again = std::mem::replace(&mut processes[who], new).crash();
            queue.lock().unwrap().extend(again.filter(|_| rng.random_bool(0.8)));
        } else {
            processes[who].step().await;
        }
    }
    queue.lock().unwrap().push_back(last);
    world.process(log().await, &queue).finish().await;
}

/// In every other one, readings are out of order. In two of three, the store and the events table don't always
/// answer.
async fn histories(seeds: std::ops::Range<u64>) {
    let fixture = Fixture::new().await;
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let batches = if seed % 2 == 0 { batches(&mut rng) } else { out_of_order(&mut rng) };
        let mut world = World::in_memory(&fixture, batches);
        world.faults = Faults::new(seed, [0.0, 0.05, 0.2][usize::try_from(seed % 3).unwrap()]);
        let log = Arc::new(Memory::default());
        history(&world, &mut rng, async || log.clone() as Arc<dyn EventLog>).await;
        world.check(&log, &format!("history {seed}"));
    }
}

#[tokio::test]
async fn whatever_happens_to_two_processes_every_incident_is_raised_and_cleared_once() {
    histories(0..600).await;
}

/// Parts that run side by side: `cargo test --release -p timelake-ingest --lib -- --ignored many_histories`
macro_rules! many_histories {
    ($($name:ident: $seeds:expr,)*) => {
        mod many_histories {
            $(
                #[tokio::test]
                #[ignore = "takes minutes"]
                async fn $name() {
                    super::histories($seeds).await;
                }
            )*
        }
    };
}

many_histories! {
    part_1: 1_000..7_000,
    part_2: 7_000..13_000,
    part_3: 13_000..19_000,
    part_4: 19_000..25_000,
    part_5: 25_000..31_000,
    part_6: 31_000..37_000,
    part_7: 37_000..43_000,
    part_8: 43_000..50_000,
}

/// The same with files on a disk, and with an events table that each process opens for itself.
#[tokio::test]
async fn the_events_table_has_every_incident_once() {
    for seed in 0..5 {
        let fixture = Fixture::new().await;
        let mut rng = StdRng::seed_from_u64(seed);
        let (objects, folder) = {
            let storage = fixture.lake.storage();
            (storage.object_store(), storage.path(&format!("{}/ingest/p/rules", fixture.table.location())).unwrap())
        };
        let world = World::new(&fixture, batches(&mut rng), objects, folder);
        let log = async || Fixture::rules(&fixture.lake, &fixture.config, &fixture.table).await.events.log();
        history(&world, &mut rng, log).await;
        let expected = world.expected();
        assert_ne!(expected, []);
        let mut rows = fixture.events().await;
        rows.sort();
        assert_eq!(rows, expected, "history {seed}");
    }
}

/// What a process has seen of the table before it reads the state can be older than what the state is about.
/// It would raise an incident again that is over, and end it again at another time.
#[tokio::test]
async fn a_sweep_looks_at_the_table_after_it_has_read_the_state() {
    let fixture = Fixture::with("{name: silent, missing_data: {after: 2h}}").await;
    let now = (Utc::now().timestamp_micros() - START) / SECOND;
    let minutes_ago = |device, minutes: i64| (device, now - minutes * 60, false);
    let (open, gate) = (Arc::<Gate>::default(), Arc::<Gate>::default());
    open.permits.store(1_000, Ordering::SeqCst);
    fixture.append(minutes_ago("a", 300)).await;
    let (one, two) = (fixture.of_process(&open).await, fixture.of_process(&gate).await);
    one.sweep(0).await.unwrap();

    // The second one is about to read the state while the first one learns that the device is back.
    let mut late = std::pin::pin!(two.sweep(0));
    held_up_after(0, late.as_mut(), &gate).await;
    fixture.append(minutes_ago("a", 60)).await;
    one.sweep(0).await.unwrap();
    gate.permits.store(1_000, Ordering::SeqCst);
    late.await.unwrap();

    // An event that is there already writes nothing if it comes alone, since the append has the same id again.
    fixture.append(minutes_ago("a", 20)).await;
    fixture.append(minutes_ago("b", 150)).await;
    one.sweep(0).await.unwrap();
    let ago = |minutes: i64| now - minutes * 60;
    let expected = [("a", ago(180), true, ago(300)), ("a", ago(60), false, ago(300)), ("b", ago(30), true, ago(150))];
    let expected = expected.map(|(device, time, raised, since)| (device.to_string(), time, raised, since));
    assert_eq!(fixture.events().await, expected);
}

/// Of two sweeps at the same time, the one that has seen less of the table stores its state first. The other one's
/// doesn't count then, and what only that one has seen has to be found again.
#[tokio::test]
async fn a_refused_sweep_looks_again() {
    let fixture = Fixture::with("{name: silent, missing_data: {after: 2h}}").await;
    let since = (Utc::now().timestamp_micros() - START) / SECOND - 300 * 60;
    let gates = [Arc::<Gate>::default(), Arc::<Gate>::default()];
    let (one, two) = (fixture.of_process(&gates[0]).await, fixture.of_process(&gates[1]).await);
    let (mut one, mut two) = (std::pin::pin!(one.sweep(0)), std::pin::pin!(two.sweep(0)));
    // Each looks for a state, reads the table, and is about to store what it found.
    fixture.append(("a", since, false)).await;
    held_up_after(1, one.as_mut(), &gates[0]).await;
    fixture.append(("b", since, false)).await;
    held_up_after(1, two.as_mut(), &gates[1]).await;
    for gate in &gates {
        gate.permits.store(1_000, Ordering::SeqCst);
    }
    one.await.unwrap();
    two.await.unwrap();
    assert_eq!(fixture.events().await, ["a", "b"].map(|device| (device.into(), since + 7_200, true, since)));
}
