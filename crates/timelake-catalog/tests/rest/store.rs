//! An in-memory object store whose conditional writes of table metadata can be held back, or go wrong.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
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

/// A conditional write that waits at the store: nothing of it is there yet.
struct Gate {
    arrived: oneshot::Sender<()>,
    go_on: oneshot::Receiver<()>,
}

/// The test's side of a gate.
pub(crate) struct Held {
    arrived: oneshot::Receiver<()>,
    go_on: oneshot::Sender<()>,
}

impl Held {
    /// Resolves once a write waits at the gate.
    pub(crate) async fn arrived(&mut self) {
        (&mut self.arrived).await.unwrap();
    }

    /// Lets the write go on.
    pub(crate) fn release(self) {
        self.go_on.send(()).unwrap();
    }
}

#[derive(Default)]
pub(crate) struct FaultyStore {
    inner: InMemory,
    fault: Mutex<Fault>,
    broken: Mutex<bool>,
    gate: Mutex<Option<Gate>>,
    commits: AtomicUsize,
}

impl FaultyStore {
    /// A lake on this store with empty caches: what another process sees.
    pub(crate) fn lake(self: &Arc<Self>) -> Lake {
        Lake::on_store(self.clone(), "memory://test/wh").unwrap()
    }

    pub(crate) fn set(&self, fault: Fault) {
        *self.fault.lock().unwrap() = fault;
        *self.broken.lock().unwrap() = false;
    }

    /// Holds the next conditional write of table metadata, and only that one.
    pub(crate) fn hold(&self) -> Held {
        let ((arrived, has_arrived), (go, go_on)) = (oneshot::channel(), oneshot::channel());
        *self.gate.lock().unwrap() = Some(Gate { arrived, go_on });
        Held { arrived: has_arrived, go_on: go }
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
        self.check()?;
        if opts.mode != PutMode::Create || !path.as_ref().ends_with(".metadata.json") {
            return self.inner.put_opts(path, payload, opts).await;
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.arrived.send(()).unwrap();
            gate.go_on.await.unwrap();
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
        self.check()?;
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        self.check()?;
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(&self, paths: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        match self.check() {
            Ok(()) => self.inner.list(prefix),
            Err(e) => Box::pin(futures::stream::once(async move { Err(e) })),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.check()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
