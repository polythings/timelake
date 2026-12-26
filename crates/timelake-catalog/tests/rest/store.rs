//! An in-memory object store whose requests can be held back, and whose conditional writes of table metadata can go wrong.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use timelake::Lake;
use timelake_format::layout::metadata_version;
use tokio::sync::oneshot;

/// What happens to conditional writes of table metadata.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Fault {
    #[default]
    None,
    /// The object is written, and the answer is lost.
    LandThenFail,
    /// Nothing is written, and the answer is lost.
    Fail,
    /// The object is written, the answer is lost, and so is every answer after it.
    LandThenBreak,
    /// Nothing is written, the answer is lost, and so is every answer after it.
    Break,
}

/// A request that waits at the store: nothing of it has happened yet.
struct Gate {
    arrived: oneshot::Sender<()>,
    go_on: oneshot::Receiver<()>,
}

impl Gate {
    async fn pass(self) {
        self.arrived.send(()).unwrap();
        self.go_on.await.unwrap();
    }
}

/// The test's side of a gate.
pub(crate) struct Held {
    arrived: oneshot::Receiver<()>,
    go_on: oneshot::Sender<()>,
}

impl Held {
    /// Resolves once a request waits at the gate.
    pub(crate) async fn arrived(&mut self) {
        (&mut self.arrived).await.unwrap();
    }

    /// Lets the request go on.
    pub(crate) fn release(self) {
        self.go_on.send(()).unwrap();
    }
}

#[derive(Default)]
pub(crate) struct FaultyStore {
    inner: Arc<InMemory>,
    fault: Mutex<Fault>,
    broken: Mutex<bool>,
    /// How many requests arrive before one that fails.
    fails: Mutex<Option<usize>>,
    gate: Mutex<Option<Gate>>,
    /// How many requests go on before the one that waits at this gate.
    request_gate: Mutex<Option<(usize, Gate)>>,
    /// How long each request takes to arrive, if that is random.
    latency: Mutex<Option<StdRng>>,
    commits: AtomicUsize,
    /// Of all processes.
    requests: Arc<AtomicUsize>,
    written: Written,
    /// Whose requests these are.
    process: &'static str,
    /// What arrived so far, from all processes.
    order: Arc<Mutex<Vec<String>>>,
    /// The newest version of a table that this process knows of.
    newest_seen: Arc<AtomicU64>,
}

/// The versions among `objects`, sorted.
fn versions(objects: &[Result<ObjectMeta>]) -> Vec<u64> {
    let mut versions: Vec<u64> =
        objects.iter().flatten().filter_map(|object| metadata_version(object.location.as_ref())).collect();
    versions.sort_unstable();
    versions
}

/// When each object was written, by the store's clock. A minute passes with each request. An object that is deleted
/// leaves its time here, where the next one at its path has another.
type Times = HashMap<Path, DateTime<Utc>>;

#[derive(Clone, Debug, Default)]
struct Written(Arc<Mutex<Times>>);

impl Written {
    /// Sends `request` to the in-memory store, and lets `then` read or set the times. All that writes an object, or
    /// asks for when it was written, goes through here, one after the other. So nobody sees an object without its time,
    /// or with that of another version. A listing is made when it is asked for, so `request` isn't called before it is
    /// its turn.
    fn during<R: Future, T>(&self, request: impl FnOnce() -> R, then: impl FnOnce(&mut Times, R::Output) -> T) -> T {
        let mut times = self.0.lock().unwrap();
        let done = request().now_or_never().expect("the in-memory store answers at once");
        then(&mut times, done)
    }
}

fn date(times: &Times, object: ObjectMeta) -> ObjectMeta {
    ObjectMeta { last_modified: times[&object.location], ..object }
}

/// An upload in parts. Its object is there once it is complete, with the time at which it began, as on S3.
#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    path: Path,
    began: DateTime<Utc>,
    written: Written,
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let Self { inner, path, began, written } = self;
        written.during(
            || inner.complete(),
            |times, put| {
                let put = put?;
                times.insert(path.clone(), *began);
                Ok(put)
            },
        )
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

fn gate() -> (Gate, Held) {
    let ((arrived, has_arrived), (go, go_on)) = (oneshot::channel(), oneshot::channel());
    (Gate { arrived, go_on }, Held { arrived: has_arrived, go_on: go })
}

impl FaultyStore {
    /// A lake on this store with empty caches: what another process sees.
    pub(crate) fn lake(self: &Arc<Self>) -> Lake {
        Lake::on_store(self.clone(), "memory://test/wh").unwrap()
    }

    /// Another store with what is in this one.
    pub(crate) fn fork(&self) -> Arc<Self> {
        let (inner, times) = self.written.during(|| async { self.inner.fork() }, |times, inner| (inner, times.clone()));
        Arc::new(Self {
            inner: Arc::new(inner),
            requests: Arc::new(self.requests().into()),
            written: Written(Arc::new(times.into())),
            ..Self::default()
        })
    }

    /// This store as `process` uses it, whose name its requests have in the [`order`](Self::order).
    pub(crate) fn used_by(&self, process: &'static str) -> Arc<Self> {
        Arc::new(Self {
            inner: self.inner.clone(),
            requests: self.requests.clone(),
            written: self.written.clone(),
            order: self.order.clone(),
            process,
            ..Self::default()
        })
    }

    /// The requests so far, a line each, in the order in which they arrived.
    pub(crate) fn order(&self) -> String {
        self.order.lock().unwrap().join("\n")
    }

    /// The newest version of a table that this process knows of: from its last listing, and its requests for versions
    /// since. After one for a version that isn't there, it is the newest at that moment. For a store with one table.
    pub(crate) fn newest_seen(&self) -> u64 {
        self.newest_seen.load(Ordering::SeqCst)
    }

    /// Adds a line to the order.
    pub(crate) fn note(&self, what: &str) {
        self.order.lock().unwrap().push(format!("{} {what}", self.process));
    }

    pub(crate) fn set(&self, fault: Fault) {
        *self.fault.lock().unwrap() = fault;
        *self.broken.lock().unwrap() = false;
    }

    /// Lets the store say that it wrote the object at `uri` at another time.
    pub(crate) fn set_written(&self, uri: &str, at: DateTime<Utc>) {
        let path = Path::from(uri.strip_prefix("memory://test/").unwrap());
        assert!(self.written.0.lock().unwrap().insert(path, at).is_some(), "{uri}");
    }

    /// Lets the request after the next `requests` fail before it does anything, and only that one.
    pub(crate) fn fail_after(&self, requests: usize) {
        *self.fails.lock().unwrap() = Some(requests);
    }

    /// Takes that back. Whether the request has failed.
    pub(crate) fn has_failed(&self) -> bool {
        self.fails.lock().unwrap().take().is_none()
    }

    /// Holds the next conditional write of table metadata, and only that one.
    pub(crate) fn hold(&self) -> Held {
        let (gate, held) = gate();
        *self.gate.lock().unwrap() = Some(gate);
        held
    }

    /// Holds the request after the next `requests`, whatever it is but a delete, and only that one.
    pub(crate) fn hold_after(&self, requests: usize) -> Held {
        let (gate, held) = gate();
        *self.request_gate.lock().unwrap() = Some((requests, gate));
        held
    }

    /// Lets each request take up to 10 ms, at random. Only for tests that pause the clock.
    ///
    /// The order isn't the same each time that a test runs with this seed: a writer that lost a race waits for a time
    /// that the engine draws itself (`backoff_millis`). So a test that fails has to print the [`order`](Self::order).
    pub(crate) fn delay_each(&self, seed: u64) {
        *self.latency.lock().unwrap() = Some(StdRng::seed_from_u64(seed));
    }

    /// What the request that is sent now has to wait for before it arrives.
    fn on_its_way(&self) -> impl Future<Output = ()> + Send + 'static {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let mut next = self.request_gate.lock().unwrap();
        let gate = match next.as_mut() {
            Some((before @ 1.., _)) => {
                *before -= 1;
                None
            }
            _ => next.take().map(|(_, gate)| gate),
        };
        let delay = self.latency.lock().unwrap().as_mut().map(|random| random.random_range(0..=10));
        async move {
            if let Some(ms) = delay {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            if let Some(gate) = gate {
                gate.pass().await;
            }
        }
    }

    async fn arrive(&self) -> Result<()> {
        self.on_its_way().await;
        self.check()
    }

    /// Conditional writes of table metadata so far.
    pub(crate) fn commits(&self) -> usize {
        self.commits.load(Ordering::SeqCst)
    }

    /// Requests so far, but for deletes, of all processes.
    pub(crate) fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    /// Every object's path, sorted.
    pub(crate) async fn paths(&self) -> Vec<String> {
        let objects: Vec<ObjectMeta> = self.inner.list(None).try_collect().await.unwrap();
        let mut paths: Vec<String> = objects.into_iter().map(|o| o.location.to_string()).collect();
        paths.sort();
        paths
    }

    /// The object at `path`, one of [`paths`](Self::paths).
    pub(crate) async fn read(&self, path: &str) -> Vec<u8> {
        self.read_opt(path).await.unwrap()
    }

    /// The same, if it is there.
    pub(crate) async fn read_opt(&self, path: &str) -> Option<Vec<u8>> {
        Some(self.inner.get(&Path::from(path)).await.ok()?.bytes().await.unwrap().to_vec())
    }

    /// The time by the store's clock.
    fn now(&self) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + TimeDelta::minutes(i64::try_from(self.requests()).unwrap())
    }

    /// Sends `request` to the in-memory store, which writes the object at `path`.
    fn write<R: Future<Output = Result<T>>, T>(&self, path: &Path, request: impl FnOnce() -> R) -> Result<T> {
        self.written.during(request, |times, done| {
            let done = done?;
            times.insert(path.clone(), self.now());
            Ok(done)
        })
    }

    fn check(&self) -> Result<()> {
        let mut fails = self.fails.lock().unwrap();
        let fails_now = *fails == Some(0);
        *fails = fails.and_then(|before| before.checked_sub(1));
        if fails_now || *self.broken.lock().unwrap() { Err(lost()) } else { Ok(()) }
    }
}

impl fmt::Debug for FaultyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultyStore")
    }
}

impl fmt::Display for FaultyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultyStore")
    }
}

fn lost() -> object_store::Error {
    object_store::Error::Generic { store: "FaultyStore", source: "the connection broke".into() }
}

#[async_trait::async_trait]
impl ObjectStore for FaultyStore {
    async fn put_opts(&self, path: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.arrive().await?;
        if opts.mode != PutMode::Create || !path.as_ref().ends_with(".metadata.json") {
            return self.write(path, || self.inner.put_opts(path, payload, opts));
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.pass().await;
        }
        let fault = *self.fault.lock().unwrap();
        *self.broken.lock().unwrap() = matches!(fault, Fault::LandThenBreak | Fault::Break);
        let write = || self.write(path, || self.inner.put_opts(path, payload, opts));
        match fault {
            Fault::None => {
                let put = write();
                self.note(&format!("PUT {path}: {}", if put.is_ok() { "done" } else { "refused" }));
                put
            }
            Fault::LandThenFail | Fault::LandThenBreak => write().and(Err(lost())),
            Fault::Fail | Fault::Break => Err(lost()),
        }
    }

    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.arrive().await?;
        let inner = self.inner.put_multipart_opts(path, opts).await?;
        Ok(Box::new(Upload { inner, path: path.clone(), began: self.now(), written: self.written.clone() }))
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        self.arrive().await?;
        let method = if options.head { "HEAD" } else { "GET" };
        let got = self.written.during(
            || self.inner.get_opts(path, options),
            |times, got| got.map(|got| GetResult { meta: date(times, got.meta), ..got }),
        );
        self.note(&format!("{method} {path}: {}", if got.is_ok() { "there" } else { "not there" }));
        match (metadata_version(path.as_ref()), &got) {
            (Some(version), Ok(_)) => drop(self.newest_seen.fetch_max(version, Ordering::SeqCst)),
            (Some(_), Err(_)) => {
                let there: Vec<_> = self.inner.list(None).collect().await;
                self.newest_seen.store(versions(&there).last().copied().unwrap_or(0), Ordering::SeqCst);
            }
            (None, _) => {}
        }
        got
    }

    fn delete_stream(&self, paths: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        if let Err(e) = self.check() {
            return futures::stream::once(async move { Err(e) }).boxed();
        }
        // What is there when the request arrives.
        let (on_its_way, inner, prefix) = (self.on_its_way(), self.inner.clone(), prefix.cloned());
        let (process, order, newest_seen) = (self.process, self.order.clone(), self.newest_seen.clone());
        let written = self.written.clone();
        let listed = async move {
            on_its_way.await;
            let there: Vec<_> = written.during(
                || inner.list(prefix.as_ref()).collect(),
                |times, there: Vec<_>| {
                    there.into_iter().map(|object| object.map(|object| date(times, object))).collect()
                },
            );
            let versions = versions(&there);
            order.lock().unwrap().push(format!("{process} LIST: versions {versions:?}"));
            newest_seen.store(versions.last().copied().unwrap_or(0), Ordering::SeqCst);
            futures::stream::iter(there)
        };
        futures::stream::once(listed).flatten().boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.arrive().await?;
        self.written.during(
            || self.inner.list_with_delimiter(prefix),
            |times, listed| {
                let listed = listed?;
                let objects = listed.objects.into_iter().map(|object| date(times, object)).collect();
                Ok(ListResult { objects, ..listed })
            },
        )
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.write(to, || self.inner.copy_opts(from, to, options))
    }
}

/// While several threads write the same objects, others read them. Each version of an object, by its tag, is always
/// seen with the time at which it was written, and all versions have times.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_object_is_seen_with_its_time() {
    const THREADS: usize = 4;
    const ROUNDS: usize = 3000;
    let store = Arc::new(FaultyStore::default());
    // Some objects are new, and others are there already.
    let path = |i: usize| Path::from(format!("a/{}", if i.is_multiple_of(2) { i % 8 } else { i }));
    let mut tasks = tokio::task::JoinSet::new();
    for thread in 0..THREADS {
        let (writer, reader) = (store.clone(), store.clone());
        tasks.spawn(async move {
            for i in 0..ROUNDS {
                let (path, rows) = (path(i), PutPayload::from(vec![0; 8]));
                match (thread + i) % 4 {
                    0 => drop(writer.copy(&path, &Path::from("a/copy")).await),
                    1 => {
                        let mut upload = writer.put_multipart(&path).await.unwrap();
                        upload.put_part(rows).await.unwrap();
                        upload.complete().await.unwrap();
                    }
                    2 if i % 5 == 0 => drop(writer.delete(&path).await),
                    _ => drop(writer.put(&path, rows).await.unwrap()),
                }
            }
            vec![]
        });
        tasks.spawn(async move {
            let mut seen = vec![];
            for i in 0..ROUNDS {
                match (thread + i) % 16 {
                    0 => seen.extend(reader.list(None).try_collect::<Vec<_>>().await.unwrap()),
                    1 => seen.extend(reader.list_with_delimiter(Some(&Path::from("a"))).await.unwrap().objects),
                    2 => seen.extend(reader.head(&Path::from("a/copy")).await),
                    _ => seen.extend(reader.get(&path(i)).await.map(|got| got.meta)),
                }
            }
            seen
        });
    }
    let seen = tasks.join_all().await.concat();
    let mut times = HashMap::new();
    for ObjectMeta { location, last_modified, e_tag, .. } in seen {
        let first = *times.entry(e_tag.unwrap()).or_insert(last_modified);
        assert_eq!(first, last_modified, "{location}");
    }
    assert!(times.len() > ROUNDS / 10, "the readers saw only {} versions", times.len());
}
