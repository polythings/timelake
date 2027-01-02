//! Test support: an in-memory object store that fails chosen operations or adds latency, and table
//! fixtures.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::ready;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Write;
use std::ops::{Range, RangeInclusive};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use arrow::array::{AsArray, Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit, TimestampMicrosecondType};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::catalog::{CatalogProvider, MemTable, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionConfig;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, Extensions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use tokio::sync::oneshot;
use tokio::time::Instant;

use iceberg::spec::{DataFile, DataFileBuilder, Struct};
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::WriterProperties;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::{Value, json};
use timelake_format::file;
use timelake_format::layout::{metadata_uri, metadata_version};
use timelake_format::rows::{align_batch, sort_and_split, with_ingest_time};

use crate::commit::{Change, commit};
use crate::storage::{CommitQueue, Storage, Uploads};
use crate::write::{write_partition, writer_properties};
use crate::{AppendOptions, Contract, Lake, Result, Session, Table, TableOptions};

pub(crate) mod commits;
pub(crate) mod waits;

/// Which operation a [`Fault`] breaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    /// Reads (`get`, ranged reads, `head`).
    Get,
    /// Writes of any kind.
    Put,
    /// Another writer commits the version first: the one before it, a millisecond later.
    LoseCreate,
    /// Put-if-absent reaches the store twice, as something on the way, such as a load balancer, sent it
    /// again. The answer is that to the second request.
    SendTwice,
    /// Put-if-absent writes the object, then fails: a timeout after the write landed.
    LandThenFail,
    /// Put-if-absent overwrites, as on a store that ignores `If-None-Match`.
    IgnoreCreate,
    /// Put-if-absent is refused, as by a store that knows it has no conditional writes.
    RejectCreate,
    /// Writes to an object that exists.
    Rewrite,
    /// Writes, for lack of permission.
    Deny,
    /// Deletes, which leave the object.
    Delete,
    /// A part of a multipart upload.
    PutPart,
    /// Completing a multipart upload, which then stays open (as on S3).
    Complete,
    /// Listings, by the prefix they ask for.
    List,
}

/// Fails `op` on every path containing `pattern`.
#[derive(Clone, Debug)]
pub(crate) struct Fault {
    pub op: Op,
    pub pattern: String,
}

/// Fails a request by its number, whatever it is.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Cut {
    /// Which one, counting from 1 after [`FaultyStore::cut`]. Deleting several objects counts as a
    /// request each.
    pub request: usize,
    /// Whether it takes effect all the same: only its answer is lost.
    pub takes_effect: bool,
    /// Whether every request after it fails too.
    pub stays_down: bool,
}

/// What becomes of a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Works,
    Fails,
    LosesAnswer,
}

/// The requests so far, which of them fail, and one to hold.
#[derive(Debug, Default)]
struct Requests {
    made: usize,
    cut: Option<Cut>,
    /// Whether the last request that was cut writes or deletes.
    cut_a_write: bool,
    gate: Option<(usize, Gate)>,
}

impl Requests {
    /// Counts the request `op` on `path`, and waits at the gate if it is the one to hold.
    async fn next(requests: &Mutex<Self>, op: Op, path: &str) -> Fate {
        let (fate, gate) = {
            let mut requests = requests.lock().unwrap_or_else(PoisonError::into_inner);
            let fate = requests.count(op);
            let made = requests.made;
            (fate, requests.gate.take_if(|(n, _)| *n == made))
        };
        if let Some((_, gate)) = gate {
            gate.pass(op, path).await;
        }
        fate
    }

    fn count(&mut self, op: Op) -> Fate {
        self.made += 1;
        let requests = self;
        if requests.cut.is_some_and(|cut| cut.request == requests.made) {
            requests.cut_a_write = matches!(op, Op::Put | Op::Delete);
        }
        match requests.cut {
            Some(cut) if requests.made == cut.request && cut.takes_effect => Fate::LosesAnswer,
            Some(cut) if requests.made == cut.request || (cut.stays_down && requests.made > cut.request) => Fate::Fails,
            _ => Fate::Works,
        }
    }
}

/// The error of a request that the store had no time for.
fn injected(what: &str) -> object_store::Error {
    let source = format!("Server returned non-2xx status code: 503 Service Unavailable: {what}").into();
    object_store::Error::Generic { store: "faulty", source }
}

/// A request that waits at the store until the test lets it through (see [`FaultyStore::hold`]).
#[derive(Debug)]
pub(crate) struct Held {
    arrived: Option<oneshot::Receiver<(Op, String)>>,
    release: oneshot::Sender<()>,
    in_background: Arc<AtomicBool>,
}

impl Held {
    /// Waits until the request is at the store, and says which it is. Panics if it doesn't come.
    pub(crate) async fn arrived(&mut self) -> (Op, String) {
        let arrived = self.arrived.take().expect("asked for once");
        let arrived = tokio::time::timeout(Duration::from_secs(60), arrived).await;
        arrived.expect("the request comes").expect("the store keeps the gate until then")
    }

    /// Whether the request that has arrived is of a background write, which holds up nobody.
    pub(crate) fn is_in_background(&self) -> bool {
        self.in_background.load(Ordering::SeqCst)
    }

    /// Lets the request through.
    pub(crate) fn release(self) {
        self.release.send(()).expect("the request waits");
    }
}

/// The store's side of a [`Held`].
#[derive(Debug)]
struct Gate {
    op: Op,
    pattern: String,
    arrived: oneshot::Sender<(Op, String)>,
    release: oneshot::Receiver<()>,
    in_background: Arc<AtomicBool>,
}

impl Gate {
    async fn pass(self, op: Op, path: &str) {
        let in_background = crate::background::is_current();
        self.in_background.store(in_background, Ordering::SeqCst);
        // A flush waits for no other request.
        let _open = in_background.then(|| waits::Open::held(op, path));
        let _ = self.arrived.send((op, path.to_string()));
        let _ = self.release.await;
    }
}

/// A gate for `op` on a path containing `pattern`, and the test's side of it.
fn gate(op: Op, pattern: &str) -> (Held, Gate) {
    let ((arrived, on_arrival), (release, on_release)) = (oneshot::channel(), oneshot::channel());
    let in_background = Arc::<AtomicBool>::default();
    let gate = Gate {
        op,
        pattern: pattern.to_string(),
        arrived,
        release: on_release,
        in_background: Arc::clone(&in_background),
    };
    (Held { arrived: Some(on_arrival), release, in_background }, gate)
}

/// Waits at the gate for `op` on `path`, if there is one. A gate stops one request.
async fn pass(gates: &Mutex<Vec<Gate>>, op: Op, path: &str) {
    let gate = {
        let mut gates = gates.lock().unwrap_or_else(PoisonError::into_inner);
        let fits = |pattern: &str| match pattern.split_once('*') {
            Some((first, then)) => path.split_once(first).is_some_and(|(_, rest)| rest.contains(then)),
            None => path.contains(pattern),
        };
        let found = gates.iter().position(|g| g.op == op && fits(&g.pattern));
        found.map(|i| gates.remove(i))
    };
    if let Some(gate) = gate {
        gate.pass(op, path).await;
    }
}

/// What the engine gets by chance, in a test where the seed of a store's latency decides it.
struct Chance {
    random: StdRng,
    /// When this began, by Tokio's clock and in milliseconds since 1970.
    began: (Instant, i64),
}

thread_local! {
    static CHANCE: RefCell<Option<Chance>> = const { RefCell::new(None) };
}

/// The next number that the engine draws in this test, if a seed decides it.
pub(crate) fn random() -> Option<u64> {
    CHANCE.with_borrow_mut(|chance| chance.as_mut().map(|chance| chance.random.random()))
}

/// The time in milliseconds since 1970 for this test, if a seed decides the order of its requests: by the clock that
/// they go by. By the real one, it would be chance whether two of them are in the same millisecond.
pub(crate) fn now_ms() -> Option<i64> {
    CHANCE.with_borrow(|chance| {
        let (began, began_ms) = chance.as_ref()?.began;
        i64::try_from(began.elapsed().as_millis()).ok()?.checked_add(began_ms)
    })
}

/// Which paths a listing leaves out.
type Hidden = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// A store, in memory unless a test says otherwise, with switchable faults, gates and latency, which counts the
/// multipart uploads left open.
pub(crate) struct FaultyStore {
    inner: Arc<dyn ObjectStore>,
    /// The same, if it is in memory.
    memory: Option<Arc<InMemory>>,
    requests: Arc<Mutex<Requests>>,
    faults: Arc<Mutex<Vec<Fault>>>,
    gates: Arc<Mutex<Vec<Gate>>>,
    latency: Arc<Latency>,
    open_uploads: Arc<AtomicUsize>,
    deleted: Arc<Mutex<Vec<String>>>,
    read: Arc<Mutex<Vec<String>>>,
    /// How many bytes of each object were read.
    bytes_read: Arc<Mutex<HashMap<String, u64>>>,
    written: Arc<Mutex<Vec<(Instant, String)>>>,
    /// What the next listings leave out, one for each.
    hidden: Arc<Mutex<VecDeque<Hidden>>>,
    no_e_tags: Arc<AtomicBool>,
    states: Arc<States>,
}

impl fmt::Debug for FaultyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultyStore").field("faults", &self.faults).finish_non_exhaustive()
    }
}

impl Default for FaultyStore {
    fn default() -> Self {
        Self::in_memory(InMemory::new())
    }
}

impl FaultyStore {
    /// The objects of `inner`, with no faults, and nothing counted.
    pub(crate) fn on(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            memory: None,
            requests: Arc::default(),
            faults: Arc::default(),
            gates: Arc::default(),
            latency: Arc::default(),
            open_uploads: Arc::default(),
            deleted: Arc::default(),
            read: Arc::default(),
            bytes_read: Arc::default(),
            hidden: Arc::default(),
            no_e_tags: Arc::default(),
            written: Arc::default(),
            states: Arc::default(),
        }
    }

    fn in_memory(objects: InMemory) -> Self {
        let objects = Arc::new(objects);
        Self { memory: Some(objects.clone()), ..Self::on(objects) }
    }

    /// Remembers from now on what is in the store, each time that a version of a table comes or goes. Only of one in
    /// memory.
    pub(crate) fn remember_states(&self) {
        let memory = self.memory.clone().expect("the objects are in memory");
        let now = (Instant::now(), 0, memory.fork());
        *self.states.0.lock().unwrap_or_else(PoisonError::into_inner) = Some((memory, vec![now]));
    }

    /// When a version of a table came or went since [`Self::remember_states`], and which.
    pub(crate) fn changes(&self) -> Vec<(Instant, u64)> {
        let states = self.states.0.lock().unwrap_or_else(PoisonError::into_inner);
        states.iter().flat_map(|(_, states)| states).skip(1).map(|&(at, version, _)| (at, version)).collect()
    }

    /// What was in the store at some time in `during`, one store for each state, the oldest first.
    pub(crate) fn states(&self, during: &RangeInclusive<Instant>) -> Vec<Arc<Self>> {
        let states = self.states.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some((_, states)) = &*states else { return vec![] };
        let ends = states.iter().skip(1).map(|(next, ..)| Some(*next)).chain([None]);
        let was_there = |since: &Instant, end: Option<Instant>| {
            since <= during.end() && end.is_none_or(|end| end >= *during.start())
        };
        let then = states.iter().zip(ends).filter(|((since, ..), end)| was_there(since, *end));
        then.map(|((.., objects), _)| Arc::new(Self::in_memory(objects.fork()))).collect()
    }

    /// Every path a delete was asked for, in order (whether it existed or not).
    pub(crate) fn deleted(&self) -> Vec<String> {
        self.deleted.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// The path of every read request so far, in order.
    pub(crate) fn read(&self) -> Vec<String> {
        self.read.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Read requests so far.
    pub(crate) fn gets(&self) -> usize {
        self.read.lock().unwrap_or_else(PoisonError::into_inner).len()
    }

    /// When a write of a path that ends with `name` came to the store, for each so far.
    pub(crate) fn written_at(&self, name: &str) -> Vec<Instant> {
        let written = self.written.lock().unwrap_or_else(PoisonError::into_inner);
        written.iter().filter(|(_, path)| path.ends_with(name)).map(|(at, _)| *at).collect()
    }

    fn count_read(&self, path: &Path) {
        self.read.lock().unwrap_or_else(PoisonError::into_inner).push(path.to_string());
    }

    fn count_bytes(&self, path: &Path, bytes: u64) {
        *self.bytes_read.lock().unwrap_or_else(PoisonError::into_inner).entry(path.to_string()).or_default() += bytes;
    }

    /// How many bytes were read so far of the objects whose path starts with `prefix`.
    pub(crate) fn bytes_read(&self, prefix: &str) -> u64 {
        let read = self.bytes_read.lock().unwrap_or_else(PoisonError::into_inner);
        read.iter().filter(|(path, _)| path.starts_with(prefix)).map(|(_, bytes)| bytes).sum()
    }

    /// Multipart uploads started and neither completed nor aborted.
    pub(crate) fn open_uploads(&self) -> usize {
        self.open_uploads.load(Ordering::SeqCst)
    }

    /// Delays every request by `latency`, like a round trip to a remote store. With Tokio's clock
    /// paused, a test's elapsed time divided by `latency` is the number of requests made one after
    /// another.
    pub(crate) fn set_latency(&self, latency: Duration) {
        *self.latency.each.lock().unwrap_or_else(PoisonError::into_inner) = latency;
        *self.latency.random.lock().unwrap_or_else(PoisonError::into_inner) = None;
        CHANCE.set(None);
    }

    /// Like [`Self::set_latency`], with between half and one and a half times `latency` for each request, and
    /// with one round trip for a batch of deletes, as on S3.
    pub(crate) fn set_uneven_latency(&self, latency: Duration) {
        self.set_latency(latency);
        self.latency.uneven.store(true, Ordering::SeqCst);
    }

    /// Delays every request by a time of its own below `most`, and one in ten by up to ten times as much: with Tokio's
    /// clock paused, requests made at once get through in an order that `seed` decides. It also decides how long the
    /// engine waits before it tries again.
    pub(crate) fn set_random_latency(&self, most: Duration, seed: u64) {
        self.set_latency(most);
        let began = (Instant::now(), chrono::Utc::now().timestamp_millis());
        CHANCE.set(Some(Chance { random: StdRng::seed_from_u64(seed), began }));
        let random = Some(StdRng::seed_from_u64(seed));
        *self.latency.random.lock().unwrap_or_else(PoisonError::into_inner) = random;
    }

    /// Requests so far, where a batch of deletes is one.
    pub(crate) fn round_trips(&self) -> usize {
        self.latency.round_trips.load(Ordering::SeqCst)
    }

    async fn round_trip(&self) {
        self.latency.round_trip().await;
    }

    pub(crate) fn fail(&self, op: Op, pattern: &str) {
        self.faults().push(Fault { op, pattern: pattern.to_string() });
    }

    /// Holds the next `op` on a path containing `pattern`, which can have one `*`, before it takes effect, so a test can
    /// run other work in between without a clock. [`Op::Get`], [`Op::Put`], [`Op::Delete`] and
    /// [`Op::List`] only.
    pub(crate) fn hold(&self, op: Op, pattern: &str) -> Held {
        let (held, gate) = gate(op, pattern);
        self.gates.lock().unwrap_or_else(PoisonError::into_inner).push(gate);
        held
    }

    /// Forgets the gates of [`Self::hold`] that no request has come to.
    pub(crate) fn open_gates(&self) {
        self.gates.lock().unwrap_or_else(PoisonError::into_inner).clear();
    }

    /// Holds request `n`, whatever it is, counting from 1 from here.
    pub(crate) fn hold_request(&self, n: usize) -> Held {
        let (held, gate) = gate(Op::Get, "");
        let requests = Requests { gate: Some((n, gate)), ..Requests::default() };
        *self.requests.lock().unwrap_or_else(PoisonError::into_inner) = requests;
        held
    }

    /// Leaves the paths `hidden` says out of the next `listings`: with more objects than a page has,
    /// those written while the pages are read can be missing.
    pub(crate) fn hide(&self, listings: usize, hidden: impl Fn(&str) -> bool + Send + Sync + 'static) {
        let hidden: Hidden = Arc::new(hidden);
        *self.hidden.lock().unwrap_or_else(PoisonError::into_inner) = std::iter::repeat_n(hidden, listings).collect();
    }

    /// Answers without `ETag`s from now on.
    pub(crate) fn forget_e_tags(&self) {
        self.no_e_tags.store(true, Ordering::SeqCst);
    }

    fn e_tag(&self, e_tag: Option<String>) -> Option<String> {
        e_tag.filter(|_| !self.no_e_tags.load(Ordering::SeqCst))
    }

    pub(crate) fn heal(&self) {
        self.faults().clear();
    }

    /// Counts requests from here, and fails those `cut` says.
    pub(crate) fn cut(&self, cut: Option<Cut>) {
        let mut requests = self.requests.lock().unwrap_or_else(PoisonError::into_inner);
        let cut_a_write = cut.is_none() && requests.cut_a_write;
        *requests = Requests { cut, cut_a_write, ..Requests::default() };
    }

    /// Requests since [`Self::cut`].
    pub(crate) fn requests(&self) -> usize {
        self.requests.lock().unwrap_or_else(PoisonError::into_inner).made
    }

    /// Answers the next listings of table versions as they were at `versions`.
    pub(crate) fn list_as_at(&self, versions: impl IntoIterator<Item = u64>) {
        let newer = |than: u64| -> Hidden { Arc::new(move |path| metadata_version(path).is_some_and(|v| v > than)) };
        self.hidden.lock().unwrap_or_else(PoisonError::into_inner).extend(versions.into_iter().map(newer));
    }

    /// A store with the same objects, no faults, and nothing counted. Only of one in memory.
    pub(crate) fn fork(&self) -> Arc<Self> {
        Arc::new(Self::in_memory(self.memory.as_ref().expect("the objects are in memory").fork()))
    }

    /// The same store for processes that are closer to it, or farther away: their requests have a latency of their own,
    /// none at first.
    pub(crate) fn elsewhere(&self) -> Arc<Self> {
        Arc::new(Self {
            inner: self.inner.clone(),
            memory: self.memory.clone(),
            requests: self.requests.clone(),
            faults: self.faults.clone(),
            gates: self.gates.clone(),
            latency: Arc::default(),
            open_uploads: self.open_uploads.clone(),
            deleted: self.deleted.clone(),
            read: self.read.clone(),
            bytes_read: self.bytes_read.clone(),
            hidden: self.hidden.clone(),
            no_e_tags: self.no_e_tags.clone(),
            written: self.written.clone(),
            states: self.states.clone(),
        })
    }

    /// Every object path in the store.
    pub(crate) async fn paths(&self) -> Vec<String> {
        let mut out: Vec<String> = self.inner.list(None).map(|m| m.unwrap().location.to_string()).collect().await;
        out.sort();
        out
    }

    fn faults(&self) -> std::sync::MutexGuard<'_, Vec<Fault>> {
        self.faults.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn check(&self, op: Op, path: &Path) -> object_store::Result<()> {
        check(&self.faults, op, path)
    }

    /// The metadata file at `path` as another writer commits it that changes nothing.
    async fn others_version(&self, path: &Path) -> object_store::Result<Vec<u8>> {
        let version = metadata_version(path.as_ref()).unwrap();
        let before = path.as_ref().replace(&format!("/v{version}."), &format!("/v{}.", version - 1));
        let before = self.inner.get(&before.into()).await?.bytes().await?;
        let mut metadata: serde_json::Value = serde_json::from_slice(&before).unwrap();
        metadata["last-updated-ms"] = (metadata["last-updated-ms"].as_i64().unwrap() + 1).into();
        Ok(serde_json::to_vec(&metadata).unwrap())
    }
}

/// Since when something was in a store in memory, the version of a table that came or went then, and what it was.
type State = (Instant, u64, InMemory);

/// What was in a store after each change of a version, if a test wants to know ([`FaultyStore::remember_states`]).
#[derive(Debug, Default)]
struct States(Mutex<Option<(Arc<InMemory>, Vec<State>)>>);

impl States {
    /// The object at `path` has come or gone.
    fn add(&self, path: &str) {
        let mut states = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let (Some((now, states)), Some(version)) = (&mut *states, metadata_version(path)) {
            states.push((Instant::now(), version, now.fork()));
        }
    }
}

/// How long requests take.
#[derive(Debug, Default)]
struct Latency {
    each: Mutex<Duration>,
    uneven: AtomicBool,
    /// Where the part of it that a request takes comes from, if not all take as long.
    random: Mutex<Option<StdRng>>,
    round_trips: AtomicUsize,
}

impl Latency {
    async fn round_trip(&self) {
        self.round_trips.fetch_add(1, Ordering::SeqCst);
        let latency = self.next();
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }
    }

    fn next(&self) -> Duration {
        let latency = *self.each.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(random) = &mut *self.random.lock().unwrap_or_else(PoisonError::into_inner) {
            let most = if random.random_bool(0.1) { latency * 10 } else { latency };
            return random.random_range(Duration::ZERO..=most);
        }
        if self.uneven.load(Ordering::SeqCst) { latency.mul_f64(0.5 + rand::random::<f64>()) } else { latency }
    }

    /// The round trip of a batch of deletes. Tests that count with an even latency leave it out.
    async fn deletes(&self) {
        if self.uneven.load(Ordering::SeqCst) {
            self.round_trip().await;
        }
    }

    /// The time of a delete in a batch. With a random latency, each takes its own, so that others can come between them.
    async fn delete(&self) {
        if self.is_random() {
            self.round_trip().await;
        }
    }

    fn is_random(&self) -> bool {
        self.random.lock().unwrap_or_else(PoisonError::into_inner).is_some()
    }
}

/// The error `faults` inject for `op` on `path`, if any.
fn check(faults: &Mutex<Vec<Fault>>, op: Op, path: &Path) -> object_store::Result<()> {
    let faults = faults.lock().unwrap_or_else(PoisonError::into_inner);
    if !faults.iter().any(|f| f.op == op && path.as_ref().contains(&f.pattern)) {
        return Ok(());
    }
    let path = path.to_string();
    Err(match op {
        Op::LoseCreate => object_store::Error::AlreadyExists { path, source: "injected".into() },
        Op::RejectCreate => object_store::Error::Generic {
            store: "faulty",
            source: "Server returned non-2xx status code: 501 Not Implemented: <Code>NotImplemented</Code>".into(),
        },
        Op::Deny => object_store::Error::PermissionDenied { path, source: "AccessDenied".into() },
        _ => injected(&format!("{op:?} {path}")),
    })
}

/// A multipart upload of a [`FaultyStore`].
#[derive(Debug)]
struct FaultyUpload {
    inner: Box<dyn MultipartUpload>,
    path: Path,
    faults: Arc<Mutex<Vec<Fault>>>,
    latency: Arc<Latency>,
    open_uploads: Arc<AtomicUsize>,
    open: bool,
}

impl FaultyUpload {
    fn close(&mut self) {
        if std::mem::take(&mut self.open) {
            self.open_uploads.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl MultipartUpload for FaultyUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        match check(&self.faults, Op::PutPart, &self.path) {
            Ok(()) => self.inner.put_part(data),
            Err(e) => Box::pin(async move { Err(e) }),
        }
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.latency.round_trip().await;
        check(&self.faults, Op::Complete, &self.path)?;
        let result = self.inner.complete().await?;
        self.close();
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await?;
        self.close();
        Ok(())
    }
}

impl fmt::Display for FaultyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultyStore")
    }
}

#[async_trait]
impl ObjectStore for FaultyStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.round_trip().await;
        self.written.lock().unwrap_or_else(PoisonError::into_inner).push((Instant::now(), location.to_string()));
        pass(&self.gates, Op::Put, location.as_ref()).await;
        match Requests::next(&self.requests, Op::Put, location.as_ref()).await {
            Fate::Works => {}
            Fate::Fails => return Err(injected(location.as_ref())),
            Fate::LosesAnswer => {
                self.inner.put_opts(location, payload, opts).await?;
                return Err(injected(location.as_ref()));
            }
        }
        self.check(Op::Put, location)?;
        self.check(Op::Deny, location)?;
        if self.inner.head(location).await.is_ok() {
            self.check(Op::Rewrite, location)?;
        }
        if opts.mode == PutMode::Create {
            if let Err(lost) = self.check(Op::LoseCreate, location) {
                self.inner.put_opts(location, self.others_version(location).await?.into(), opts).await?;
                return Err(lost);
            }
            self.check(Op::RejectCreate, location)?;
            if let Err(e) = self.check(Op::LandThenFail, location) {
                self.inner.put_opts(location, payload, opts).await?;
                return Err(e);
            }
            if self.check(Op::SendTwice, location).is_err() {
                self.inner.put_opts(location, payload.clone(), opts.clone()).await?;
            }
            if self.check(Op::IgnoreCreate, location).is_err() {
                opts.mode = PutMode::Overwrite;
            }
        }
        let put = self.inner.put_opts(location, payload, opts).await?;
        self.states.add(location.as_ref());
        Ok(PutResult { e_tag: self.e_tag(put.e_tag), ..put })
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.round_trip().await;
        self.check(Op::Put, location)?;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        self.open_uploads.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(FaultyUpload {
            inner,
            path: location.clone(),
            faults: Arc::clone(&self.faults),
            latency: Arc::clone(&self.latency),
            open_uploads: Arc::clone(&self.open_uploads),
            open: true,
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.count_read(location);
        self.round_trip().await;
        pass(&self.gates, Op::Get, location.as_ref()).await;
        self.check(Op::Get, location)?;
        if Requests::next(&self.requests, Op::Get, location.as_ref()).await != Fate::Works {
            return Err(injected(location.as_ref()));
        }
        let mut found = self.inner.get_opts(location, options).await?;
        found.meta.e_tag = self.e_tag(found.meta.e_tag);
        self.count_bytes(location, found.range.end - found.range.start);
        Ok(found)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        self.count_read(location);
        self.round_trip().await;
        self.check(Op::Get, location)?;
        if Requests::next(&self.requests, Op::Get, location.as_ref()).await != Fate::Works {
            return Err(injected(location.as_ref()));
        }
        self.count_bytes(location, ranges.iter().map(|range| range.end - range.start).sum());
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let (deleted, faults) = (Arc::clone(&self.deleted), Arc::clone(&self.faults));
        let (requests, inner) = (Arc::clone(&self.requests), Arc::clone(&self.inner));
        let (gates, latency, states) = (Arc::clone(&self.gates), Arc::clone(&self.latency), Arc::clone(&self.states));
        let delete = move |path: object_store::Result<Path>| {
            let (deleted, faults, latency) = (Arc::clone(&deleted), Arc::clone(&faults), Arc::clone(&latency));
            let states = Arc::clone(&states);
            let (requests, inner, gates) = (Arc::clone(&requests), Arc::clone(&inner), Arc::clone(&gates));
            async move {
                let path = path?;
                latency.delete().await;
                pass(&gates, Op::Delete, path.as_ref()).await;
                deleted.lock().unwrap_or_else(PoisonError::into_inner).push(path.to_string());
                let fate = Requests::next(&requests, Op::Delete, path.as_ref()).await;
                check(&faults, Op::Delete, &path)?;
                if fate != Fate::Fails {
                    inner.delete(&path).await?;
                    states.add(path.as_ref());
                }
                if fate == Fate::Works { Ok(path) } else { Err(injected(path.as_ref())) }
            }
        };
        let latency = Arc::clone(&self.latency);
        let request = futures::stream::once(async move { latency.deletes().await });
        // As the `object_store` crate does it where each object takes a request of its own.
        request.filter_map(|()| async { None }).chain(locations.map(delete).buffered(10)).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let (inner, latency) = (Arc::clone(&self.inner), Arc::clone(&self.latency));
        let (faults, gates) = (Arc::clone(&self.faults), Arc::clone(&self.gates));
        let (hidden, no_e_tags) = (Arc::clone(&self.hidden), Arc::clone(&self.no_e_tags));
        let requests = Arc::clone(&self.requests);
        let prefix = prefix.cloned().unwrap_or_default();
        // Lists when the request is through, not when it is made.
        futures::stream::once(async move {
            latency.round_trip().await;
            pass(&gates, Op::List, prefix.as_ref()).await;
            if Requests::next(&requests, Op::List, prefix.as_ref()).await != Fate::Works {
                return futures::stream::once(async { Err(injected("a listing")) }).boxed();
            }
            match check(&faults, Op::List, &prefix) {
                Ok(()) => {
                    let hidden = hidden.lock().unwrap_or_else(PoisonError::into_inner).pop_front();
                    let shown = move |o: &ObjectMeta| hidden.as_ref().is_none_or(|h| !h(o.location.as_ref()));
                    let mut listed: Vec<_> = inner.list(Some(&prefix)).try_filter(|o| ready(shown(o))).collect().await;
                    if latency.is_random() {
                        // A drop deletes in this order, and the names have a UUID, which the seed doesn't decide.
                        listed.sort_by_key(|o| o.as_ref().ok().map(|o| o.last_modified));
                    }
                    let no_e_tags = no_e_tags.load(Ordering::SeqCst);
                    let e_tag = move |o: ObjectMeta| ObjectMeta { e_tag: o.e_tag.filter(|_| !no_e_tags), ..o };
                    futures::stream::iter(listed).map_ok(e_tag).boxed()
                }
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.round_trip().await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Lists a [`FaultyStore`] as an S3 directory bucket does: whole directories only, in no order, and not from a given
/// name on. A page has `page` objects. One written while the pages are read is on them or not.
struct DirectoryLister {
    store: Arc<FaultyStore>,
    page: usize,
}

/// Where an object comes in the listings of a [`DirectoryLister`].
fn place(o: &ObjectMeta) -> u64 {
    let mut hasher = DefaultHasher::new();
    o.location.as_ref().hash(&mut hasher);
    hasher.finish()
}

#[async_trait]
impl PaginatedListStore for DirectoryLister {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        opts: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        let prefix = prefix.unwrap_or_default();
        if !prefix.ends_with('/') || opts.offset.is_some() {
            return Err(injected(&format!("InvalidRequest: a listing of {prefix:?} from {:?}", opts.offset)));
        }
        let mut objects: Vec<_> = self.store.list(Some(&Path::parse(prefix)?)).try_collect().await?;
        let after = opts.page_token.map(|token| token.parse::<u64>().unwrap());
        objects.retain(|o| after.is_none_or(|after| place(o) > after));
        objects.sort_by_key(place);
        let more = objects.len() > self.page;
        objects.truncate(self.page);
        let page_token = objects.last().filter(|_| more).map(|last| place(last).to_string());
        Ok(PaginatedListResult {
            result: ListResult { objects, common_prefixes: vec![], extensions: Extensions::default() },
            page_token,
        })
    }
}

/// Appends rows the way another Iceberg writer would: without a last-value index.
pub(crate) async fn append_without_index(table: &Table, batches: &[RecordBatch]) -> Table {
    append_inserted_at(table, batches, 0).await
}

/// Like [`append_without_index`], with the insertion time `micros`.
pub(crate) async fn append_inserted_at(table: &Table, batches: &[RecordBatch], micros: i64) -> Table {
    let uploads = Uploads::default();
    let files = new_files(table, batches, micros, &uploads).await;
    commit(table, Change::Append { files, latest: None, batch_ids: vec![] }, HashMap::new(), uploads).await.unwrap().0
}

/// Data files of `table` with `batches`, inserted at `micros`, that no commit has.
pub(crate) async fn new_files(table: &Table, batches: &[RecordBatch], micros: i64, uploads: &Uploads) -> Vec<DataFile> {
    let props = writer_properties(table).unwrap();
    let mut files = vec![];
    for (partition, batches) in sort_and_split(&table.schema(), table.contract(), batches, micros).unwrap() {
        files.extend(write_partition(table, partition, batches, &props, uploads).await.unwrap());
    }
    files
}

/// `config` for the sessions of tests: they read a file in parts, in eight partitions, and each partition reads its own.
///
/// Please keep all three. By default, only files of 10 MiB and more are read in parts, and no test has any. Partitions also
/// take files from each other, and in a test, whose reads never wait, the first one has them all. So the rows of a query
/// were in one partition, whatever its plan said, and tests didn't notice an operator that lost those of the others (#548),
/// one that DataFusion refused for them (#556), or one that didn't bring them together.
pub(crate) fn in_parts(config: SessionConfig) -> SessionConfig {
    let mut config = config.with_target_partitions(8);
    config.options_mut().optimizer.repartition_file_min_size = 0;
    config.options_mut().execution.enable_file_stream_work_stealing = false;
    config
}

/// `rows` readings of four series, in the order of the value and the time. Each row has a time of its own.
pub(crate) fn readings(rows: i32) -> RecordBatch {
    let mut readings: Vec<_> = (0..rows).map(|i| (T0 + i64::from(i), i, f64::from(i % 4))).collect();
    readings.sort_by(|a, b| a.2.total_cmp(&b.2));
    batch(&readings)
}

/// `rows` as the output of an operator with that many `partitions`, to which batches of a few rows go in turns.
pub(crate) fn in_partitions(rows: &RecordBatch, partitions: usize) -> Arc<dyn ExecutionPlan> {
    let mut parts = vec![vec![]; partitions];
    for (i, first) in (0..rows.num_rows()).step_by(7).enumerate() {
        parts[i % partitions].push(rows.slice(first, 7.min(rows.num_rows() - first)));
    }
    MemorySourceConfig::try_new_exec(&parts, rows.schema(), None).unwrap()
}

/// Asserts that `operator` returns each of `rows` once if they come from its inputs with fewer partitions than those it
/// was made with, and with more. The optimizer changes that, and an operator can miss it.
pub(crate) async fn assert_rows_once(operator: Arc<dyn ExecutionPlan>, rows: &RecordBatch) {
    let times = |batches: &[RecordBatch]| {
        let times = batches.iter().flat_map(|b| b["time"].as_primitive::<TimestampMicrosecondType>().values().to_vec());
        let mut times: Vec<_> = times.collect();
        times.sort_unstable();
        times
    };
    let children = operator.children().len();
    for partitions in [1, 2, 3, 5, 16] {
        let inputs = (0..children).map(|_| in_partitions(rows, partitions)).collect();
        let changed = replace_children_if_necessary(Arc::clone(&operator), inputs).unwrap();
        let found = collect(changed, Arc::default()).await.unwrap();
        assert!(times(&found) == times(std::slice::from_ref(rows)), "{}, {partitions} partitions", operator.name());
    }
}

/// Appends rows as another Iceberg engine might: in the given order (unsorted, keys may repeat),
/// to one partition, without a sort order id or a last-value index.
pub(crate) async fn append_unsorted(table: &Table, partition: Option<i32>, batch: RecordBatch) -> Table {
    append_rewritten(table, partition, batch, Bytes::clone).await
}

/// Like [`append_unsorted`], a file of the bytes `rewrite` makes of the one Timelake would write.
pub(crate) async fn append_rewritten(
    table: &Table,
    partition: Option<i32>,
    batch: RecordBatch,
    rewrite: fn(&Bytes) -> Bytes,
) -> Table {
    append_as(table, partition, batch, Another { rewrite, ..Another::like(table) }).await
}

/// Like [`append_unsorted`], a file of rows in the order of the column `by` and the time, which says that it has the
/// table's sort order. Timelake 0.7.0 writes such files once the key's name is that of `by`.
pub(crate) async fn append_mistagged(table: &Table, partition: Option<i32>, batch: RecordBatch, by: &str) -> Table {
    let contract = Contract { series_key: vec![by.into()], key_ids: None, ..table.contract().clone() };
    append_sorted(table, partition, batch, &contract).await
}

/// Like [`append_unsorted`], a file that says that it has the table's sort order, by a writer that goes by `contract`.
/// Without its `key_ids`, the footer doesn't say which columns that are, as in files of Timelake 0.7.0.
pub(crate) async fn append_sorted(
    table: &Table,
    partition: Option<i32>,
    batch: RecordBatch,
    contract: &Contract,
) -> Table {
    let props = file::writer_properties(&table.schema(), contract, file::DATA_PAGE_ROWS).unwrap();
    append_as(table, partition, batch, Another { props, change: name_sort_order, ..Another::like(table) }).await
}

/// Like [`append_unsorted`], a file of another engine that says that it has the table's sort order, as Iceberg's Spark
/// writer does since 1.11. That order is the series and the time, so copies of a reading can come in any order. The footer
/// names it, too.
pub(crate) async fn append_by_sort_order(table: &Table, partition: Option<i32>, batch: RecordBatch) -> Table {
    let sorted = ["device", "time"].into_iter().filter_map(|name| batch.schema_ref().index_of(name).ok());
    let sorted =
        sorted.map(|i| SortingColumn { column_idx: i32::try_from(i).unwrap(), descending: false, nulls_first: false });
    let props = WriterProperties::builder()
        .set_created_by("parquet-mr version 1.16.0".into())
        .set_sorting_columns(Some(sorted.collect()))
        .build();
    append_as(table, partition, batch, Another { props, change: name_sort_order, ..Another::like(table) }).await
}

fn name_sort_order(file: &mut DataFileBuilder, table: &Table) {
    file.sort_order_id(table.contract().written_sort_order().unwrap());
}

/// Like [`append_unsorted`], and the manifest doesn't say how many values are NaN, as those of other engines may not.
pub(crate) async fn append_without_nan_counts(table: &Table, partition: Option<i32>, batch: RecordBatch) -> Table {
    let change = |file: &mut DataFileBuilder, _: &Table| {
        file.nan_value_counts(HashMap::new());
    };
    append_as(table, partition, batch, Another { change, ..Another::like(table) }).await
}

/// Like [`append_unsorted`], and the manifest doesn't say from when to when the rows are, or the bounds of any column.
pub(crate) async fn append_without_bounds(table: &Table, partition: Option<i32>, batch: RecordBatch) -> Table {
    let change = |file: &mut DataFileBuilder, _: &Table| {
        file.lower_bounds(HashMap::new()).upper_bounds(HashMap::new());
    };
    append_as(table, partition, batch, Another { change, ..Another::like(table) }).await
}

/// Like [`append_unsorted`], a file of `partition` that the manifest names no partition for.
pub(crate) async fn append_to_no_partition(table: &Table, partition: Option<i32>, batch: RecordBatch) -> Table {
    let change = |file: &mut DataFileBuilder, _: &Table| {
        file.partition(Struct::from_iter([None]));
    };
    append_as(table, partition, batch, Another { change, ..Another::like(table) }).await
}

/// How another program writes a file.
struct Another {
    props: WriterProperties,
    rewrite: fn(&Bytes) -> Bytes,
    change: fn(&mut DataFileBuilder, &Table),
}

impl Another {
    fn like(table: &Table) -> Self {
        Self { props: writer_properties(table).unwrap(), rewrite: Bytes::clone, change: |_, _| () }
    }
}

async fn append_as(table: &Table, partition: Option<i32>, batch: RecordBatch, another: Another) -> Table {
    let Another { props, rewrite, change } = another;
    let storage = table.lake().storage();
    let uploads = Uploads::default();
    let spec_id = table.metadata().default_partition_spec().spec_id();
    let batch = match &table.contract().ingest_time_column {
        Some(c) => with_ingest_time(&batch, c, 0).unwrap(),
        None => batch,
    };
    let batch = align_batch(&batch, &table.schema()).unwrap();
    let written = write_partition(table, partition, [batch], &props, &uploads).await.unwrap();
    uploads.send().await.unwrap();
    let mut files = vec![];
    for f in written {
        let bytes = rewrite(&storage.read(f.file_path()).await.unwrap());
        let size = bytes.len() as u64;
        storage.write(f.file_path(), bytes).await.unwrap();
        let mut file = builder_of(&f);
        file.partition_spec_id(spec_id).file_size_in_bytes(size);
        change(&mut file, table);
        files.push(file.build().unwrap());
    }
    commit(table, Change::Append { files, latest: None, batch_ids: vec![] }, HashMap::new(), uploads).await.unwrap().0
}

/// A builder of the manifest entry of `f`, without its partitioning and its sort order.
pub(crate) fn builder_of(f: &DataFile) -> DataFileBuilder {
    let mut file = DataFileBuilder::default();
    file.content(f.content_type())
        .file_path(f.file_path().to_string())
        .file_format(f.file_format())
        .partition(f.partition().clone())
        .record_count(f.record_count())
        .file_size_in_bytes(f.file_size_in_bytes())
        .column_sizes(f.column_sizes().clone())
        .value_counts(f.value_counts().clone())
        .null_value_counts(f.null_value_counts().clone())
        .nan_value_counts(f.nan_value_counts().clone())
        .lower_bounds(f.lower_bounds().clone())
        .upper_bounds(f.upper_bounds().clone());
    file
}

/// Commits table properties that nothing checks.
pub(crate) async fn write_properties(table: &Table, set: &[(String, String)], remove: &[String]) -> Result<Table> {
    crate::alter::update_properties(table, |_| Ok((set.to_vec(), remove.to_vec()))).await
}

/// Commits metadata made from that of `table`, its newest version, as another engine does.
pub(crate) async fn change_metadata(table: &Table, change: impl FnOnce(&mut Value)) {
    let storage = table.lake().storage();
    let uri = |version| metadata_uri(table.location(), version);
    let mut metadata: Value = serde_json::from_slice(&storage.read(&uri(table.version())).await.unwrap()).unwrap();
    change(&mut metadata);
    // The version before this one, which tells a writer who tried to take its place what became of it.
    let before = json!({"timestamp-ms": metadata["last-updated-ms"], "metadata-file": uri(table.version())});
    let log = metadata.as_object_mut().unwrap().entry("metadata-log").or_insert(json!([]));
    log.as_array_mut().unwrap().push(before);
    storage.write(&uri(table.version() + 1), metadata.to_string().into()).await.unwrap();
}

/// Commits a schema made from the fields that `table` has now.
pub(crate) async fn change_fields(table: &Table, change: impl FnOnce(&mut Vec<Value>)) {
    change_metadata(table, |metadata| {
        let current = metadata["current-schema-id"].clone();
        // They are written in any order.
        let schemas = metadata["schemas"].as_array_mut().unwrap();
        let mut schema = schemas.iter().find(|s| s["schema-id"] == current).unwrap().clone();
        let id = schemas.iter().filter_map(|s| s["schema-id"].as_i64()).max().unwrap() + 1;
        schema["schema-id"] = json!(id);
        change(schema["fields"].as_array_mut().unwrap());
        schemas.push(schema);
        metadata["current-schema-id"] = json!(id);
        metadata["last-column-id"] = json!(100);
    })
    .await;
}

/// In microseconds.
const DAY: i64 = 24 * 60 * 60 * 1_000_000;

/// When today (UTC) began, in microseconds since the epoch: what tests count days back from. If the day ends soon, it
/// waits for the next one first ([`away_from_midnight`]).
pub(crate) fn today() -> i64 {
    away_from_midnight();
    (chrono::Utc::now().timestamp_micros().div_euclid(DAY) - DAYS_BACK.get()) * DAY
}

thread_local! {
    /// How many days before the real one [`today`] is for this test.
    static DAYS_BACK: Cell<i64> = const { Cell::new(0) };
}

/// While this is there, [`today`] is another day than the real one. Only for a test that asks for the day on one thread.
pub(crate) struct AnotherToday;

impl AnotherToday {
    /// The same day of a bucket of seven days whenever the test runs: `day` days after its start, and at least a week
    /// before the real one, so that no partition of the test is the one of the real day.
    pub(crate) fn of_a_week(day: i64) -> Self {
        DAYS_BACK.set(0);
        DAYS_BACK.set(7 + (today() / DAY - day).rem_euclid(7));
        Self
    }

    /// 2026-12-30, for what depends on where both weeks and months begin. Not for a retention, which goes by the real day.
    pub(crate) fn fixed() -> Self {
        const DAY_OF_TEST: i64 = 20_817;
        DAYS_BACK.set(0);
        DAYS_BACK.set(today() / DAY - DAY_OF_TEST);
        Self
    }
}

impl Drop for AnotherToday {
    fn drop(&mut self) {
        DAYS_BACK.set(0);
    }
}

/// Waits for the next day (UTC) if the tests of this process began less than ten minutes before it. A test that counts
/// days back from today could see two of them otherwise, and so could the engine. All tests together take less than
/// that.
///
/// [`today`] calls it, so only a test that asks for the time in another way does as well. It blocks the thread, since a
/// test asks for the day in many places, also where nothing is awaited.
pub(crate) fn away_from_midnight() {
    static UNTIL: OnceLock<Option<i64>> = OnceLock::new();
    let now = || chrono::Utc::now().timestamp_micros();
    let until = UNTIL.get_or_init(|| {
        let midnight = (now() / DAY + 1) * DAY;
        let until = (midnight - now() < 10 * 60 * 1_000_000).then_some(midnight)?;
        // The test runner holds back what `eprintln!` prints.
        let _ = writeln!(std::io::stderr(), "tests that count days wait until 00:00 UTC, since the day ends soon");
        Some(until)
    });
    if let Some(left) = until.and_then(|until| u64::try_from(until - now()).ok()) {
        std::thread::sleep(Duration::from_micros(left + 1));
    }
}

/// How many runs a test has at a time if it has many: others work on this machine, too.
pub(crate) fn half_of_the_cores() -> usize {
    std::thread::available_parallelism().map_or(1, |cores| (cores.get() / 2).max(1))
}

/// Calls `run` with a fork of `healthy` for each way that `request` of a run can fail and that leaves something else.
///
/// A read has no effect, so it only fails and the run goes on. One that stops there leaves what one leaves that stopped
/// after the write before it. A write can also take effect without an answer, and the run goes on or stops.
pub(crate) async fn each_way<F: Future<Output = ()>>(
    healthy: &Arc<FaultyStore>,
    request: usize,
    run: impl Fn(Arc<FaultyStore>, Cut) -> F,
) {
    let store = healthy.fork();
    run(Arc::clone(&store), Cut { request, takes_effect: false, stays_down: false }).await;
    if store.requests.lock().unwrap_or_else(PoisonError::into_inner).cut_a_write {
        for stays_down in [true, false] {
            run(healthy.fork(), Cut { request, takes_effect: true, stays_down }).await;
        }
    }
}

/// A table that `make` makes once in this process, for each `key`: each test gets the store as it was then, and has it
/// alone. So `key` names all that `make` depends on, but for the day of [`today`].
pub(crate) async fn made_once(key: String, make: impl Future<Output = Arc<FaultyStore>>) -> Arc<FaultyStore> {
    type Made = Arc<tokio::sync::OnceCell<Arc<FaultyStore>>>;
    static MADE: LazyLock<Mutex<HashMap<String, Made>>> = LazyLock::new(Mutex::default);
    let key = format!("{key}, {} days back", DAYS_BACK.get());
    let made = Arc::clone(MADE.lock().unwrap_or_else(PoisonError::into_inner).entry(key).or_default());
    made.get_or_init(|| make).await.fork()
}

/// A lake on a [`FaultyStore`].
pub(crate) fn faulty_lake() -> (Lake, Arc<FaultyStore>) {
    let store = Arc::new(FaultyStore::default());
    (reopen(&store), store)
}

/// A query's rows as a text table.
pub(crate) async fn answer(s: &Session, sql: &str) -> Result<String> {
    let rows = s.sql(sql).await?.collect().await?;
    Ok(arrow::util::pretty::pretty_format_batches(&rows)?.to_string())
}

/// Makes `rows` the table `memory.t.<name>` of `s`, which isn't one of the lake.
pub(crate) fn memory_table(s: &Session, name: &str, rows: RecordBatch) {
    let catalog = s.context().catalog("memory").unwrap_or_else(|| {
        let catalog: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new());
        catalog.register_schema("t", Arc::new(MemorySchemaProvider::new())).unwrap();
        s.context().register_catalog("memory", Arc::clone(&catalog));
        catalog
    });
    let table = MemTable::try_new(rows.schema(), vec![vec![rows]]).unwrap();
    catalog.schema("t").unwrap().register_table(name.to_string(), Arc::new(table)).unwrap();
}

/// A query's rows as a text table, from a session on an empty lake: for SQL over literal rows.
pub(crate) async fn answer_on_empty_lake(sql: &str) -> Result<String> {
    answer(&Session::new(faulty_lake().0), sql).await
}

/// A lake on a [`FaultyStore`] that uploads files of more than 1 KiB in parts.
pub(crate) fn faulty_lake_multipart() -> (Lake, Arc<FaultyStore>) {
    let store = Arc::new(FaultyStore::default());
    let storage = Storage::from_store(store.clone(), "memory://test").upload_buffer(1 << 10);
    (Lake::with_storage(storage, "memory://test/wh"), store)
}

/// Another lake on the same store, with cold caches: what a new process sees.
pub(crate) fn reopen(store: &Arc<FaultyStore>) -> Lake {
    Lake::with_storage(Storage::from_store(store.clone(), "memory://test"), "memory://test/wh")
}

/// Like [`reopen`], across a network: a put of a version that has no clear answer is sent again.
pub(crate) fn reopen_remote(store: &Arc<FaultyStore>) -> Lake {
    Lake::with_storage(Storage::from_store(store.clone(), "memory://test").into_remote(), "memory://test/wh")
}

/// Like [`reopen`], with `timelake_commit_queue=<queue>`.
pub(crate) fn reopen_with_queue(store: &Arc<FaultyStore>, queue: CommitQueue) -> Lake {
    let storage = Storage::from_store(store.clone(), "memory://test").queue_commits(queue);
    Lake::with_storage(storage, "memory://test/wh")
}

/// Like [`reopen`], with `timelake_commit_requests=off`.
pub(crate) fn reopen_without_commit_requests(store: &Arc<FaultyStore>) -> Lake {
    let storage = Storage::from_store(store.clone(), "memory://test").without_commit_requests();
    Lake::with_storage(storage, "memory://test/wh")
}

/// Like [`reopen`], with `timelake_metadata_cache_bytes=<bytes>`.
pub(crate) fn reopen_caching_metadata(store: &Arc<FaultyStore>, bytes: u64) -> Lake {
    let storage = Storage::from_store(store.clone(), "memory://test").cache_metadata(bytes);
    Lake::with_storage(storage, "memory://test/wh")
}

/// Like [`reopen`], with `timelake_version_lookup=hint`.
pub(crate) fn reopen_hint_lookup(store: &Arc<FaultyStore>) -> Lake {
    Lake::with_storage(Storage::from_store(store.clone(), "memory://test").hint_lookup(), "memory://test/wh")
}

/// Like [`reopen`], in a store that lists whole directories only, with `page` objects per request, as an S3 directory
/// bucket does.
pub(crate) fn reopen_directory_bucket(store: &Arc<FaultyStore>, page: usize) -> Lake {
    let lister = Arc::new(DirectoryLister { store: store.clone(), page });
    let storage = Storage::from_store(store.clone(), "memory://test").directory_bucket(lister);
    Lake::with_storage(storage, "memory://test/wh")
}

pub(crate) const T0: i64 = 1_767_225_600_000_000; // 2026-01-01T00:00:00Z

pub(crate) fn schema() -> Schema {
    Schema::new(vec![
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("device", DataType::Int32, true),
        Field::new("value", DataType::Float64, true),
    ])
}

/// An append without inline maintenance, so a test controls the files.
pub(crate) fn no_maintenance() -> AppendOptions {
    AppendOptions { maintain: Some(false), ..AppendOptions::default() }
}

/// A time-series table keyed by device.
pub(crate) fn opts() -> TableOptions {
    TableOptions { time_column: Some("time".into()), series_key: vec!["device".into()], ..Default::default() }
}

/// Whether this process may have only `most` open files. If not, this runs the test `name` in one that may, for no other
/// test to run out of them, and the caller is done.
#[cfg(unix)]
pub(crate) fn has_few_open_files(most: usize, name: &str) -> bool {
    const IN_ITS_OWN: &str = "TIMELAKE_TEST_FEW_OPEN_FILES";
    if std::env::var_os(IN_ITS_OWN).is_some() {
        return true;
    }
    let run = format!("ulimit -n {most} && exec \"$0\" --exact \"$1\" --nocapture");
    let mut process = std::process::Command::new("sh");
    process.args(["-c", &run]).arg(std::env::current_exe().unwrap()).arg(name).env(IN_ITS_OWN, "1");
    let ended = process.output().unwrap();
    let said = [ended.stdout, ended.stderr].map(|said| String::from_utf8_lossy(&said).into_owned()).concat();
    assert!(ended.status.success() && said.contains("1 passed"), "{said}");
    false
}

/// `(time µs, device, value)` rows.
pub(crate) fn batch(rows: &[(i64, i32, f64)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(schema()),
        vec![
            Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.0)).with_timezone("UTC")),
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}
