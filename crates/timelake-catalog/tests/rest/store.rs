//! An in-memory object store whose requests can be held back, and whose conditional writes of table metadata can go wrong.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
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

/// When each object was written, by the store's clock. A minute passes with each request.
#[derive(Clone, Default)]
struct Written(Arc<Mutex<HashMap<Path, DateTime<Utc>>>>);

impl Written {
    fn now(&self, path: &Path, requests: usize) {
        let at = DateTime::UNIX_EPOCH + TimeDelta::minutes(i64::try_from(requests).unwrap());
        self.0.lock().unwrap().insert(path.clone(), at);
    }

    fn date(&self, object: ObjectMeta) -> ObjectMeta {
        let last_modified = self.0.lock().unwrap()[&object.location];
        ObjectMeta { last_modified, ..object }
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
        let written = Written(Arc::new(self.written.0.lock().unwrap().clone().into()));
        Arc::new(Self {
            inner: Arc::new(self.inner.fork()),
            requests: Arc::new(self.requests().into()),
            written,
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

    async fn write(&self, path: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let put = self.inner.put_opts(path, payload, opts).await?;
        self.written.now(path, self.requests());
        Ok(put)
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
            return self.write(path, payload, opts).await;
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.pass().await;
        }
        let fault = *self.fault.lock().unwrap();
        *self.broken.lock().unwrap() = matches!(fault, Fault::LandThenBreak | Fault::Break);
        match fault {
            Fault::None => {
                let put = self.write(path, payload, opts).await;
                self.note(&format!("PUT {path}: {}", if put.is_ok() { "done" } else { "refused" }));
                put
            }
            Fault::LandThenFail | Fault::LandThenBreak => self.write(path, payload, opts).await.and(Err(lost())),
            Fault::Fail | Fault::Break => Err(lost()),
        }
    }

    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.arrive().await?;
        self.written.now(path, self.requests());
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        self.arrive().await?;
        let method = if options.head { "HEAD" } else { "GET" };
        let got = self.inner.get_opts(path, options).await;
        self.note(&format!("{method} {path}: {}", if got.is_ok() { "there" } else { "not there" }));
        match (metadata_version(path.as_ref()), &got) {
            (Some(version), Ok(_)) => drop(self.newest_seen.fetch_max(version, Ordering::SeqCst)),
            (Some(_), Err(_)) => {
                let there: Vec<_> = self.inner.list(None).collect().await;
                self.newest_seen.store(versions(&there).last().copied().unwrap_or(0), Ordering::SeqCst);
            }
            (None, _) => {}
        }
        got.map(|got| GetResult { meta: self.written.date(got.meta), ..got })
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
            let there: Vec<_> = inner.list(prefix.as_ref()).map_ok(move |object| written.date(object)).collect().await;
            let versions = versions(&there);
            order.lock().unwrap().push(format!("{process} LIST: versions {versions:?}"));
            newest_seen.store(versions.last().copied().unwrap_or(0), Ordering::SeqCst);
            futures::stream::iter(there)
        };
        futures::stream::once(listed).flatten().boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.arrive().await?;
        let listed = self.inner.list_with_delimiter(prefix).await?;
        let objects = listed.objects.into_iter().map(|object| self.written.date(object)).collect();
        Ok(ListResult { objects, ..listed })
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await?;
        self.written.now(to, self.requests());
        Ok(())
    }
}
