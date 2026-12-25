//! An in-memory object store whose requests can be held back, and whose conditional writes of table metadata can go wrong.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use timelake::Lake;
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
    gate: Mutex<Option<Gate>>,
    /// How many requests go on before the one that waits at this gate.
    request_gate: Mutex<Option<(usize, Gate)>>,
    /// How long each request takes to arrive, if that is random.
    latency: Mutex<Option<StdRng>>,
    commits: AtomicUsize,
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
        Arc::new(Self { inner: Arc::new(self.inner.fork()), ..Self::default() })
    }

    pub(crate) fn set(&self, fault: Fault) {
        *self.fault.lock().unwrap() = fault;
        *self.broken.lock().unwrap() = false;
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
    pub(crate) fn delay_each(&self, seed: u64) {
        *self.latency.lock().unwrap() = Some(StdRng::seed_from_u64(seed));
    }

    /// What the request that is sent now has to wait for before it arrives.
    fn on_its_way(&self) -> impl Future<Output = ()> + Send + 'static {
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

    /// Every object's path, sorted.
    pub(crate) async fn paths(&self) -> Vec<String> {
        use futures::TryStreamExt;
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

    fn check(&self) -> Result<()> {
        if *self.broken.lock().unwrap() { Err(lost()) } else { Ok(()) }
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
            return self.inner.put_opts(path, payload, opts).await;
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.pass().await;
        }
        let fault = *self.fault.lock().unwrap();
        *self.broken.lock().unwrap() = matches!(fault, Fault::LandThenBreak | Fault::Break);
        match fault {
            Fault::None => self.inner.put_opts(path, payload, opts).await,
            Fault::LandThenFail | Fault::LandThenBreak => {
                self.inner.put_opts(path, payload, opts).await.and(Err(lost()))
            }
            Fault::Fail | Fault::Break => Err(lost()),
        }
    }

    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.arrive().await?;
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        self.arrive().await?;
        self.inner.get_opts(path, options).await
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
        let listed = async move {
            on_its_way.await;
            inner.list(prefix.as_ref())
        };
        futures::stream::once(listed).flatten().boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.arrive().await?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
