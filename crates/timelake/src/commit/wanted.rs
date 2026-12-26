//! Writers that want the next version of a table, and don't get it (spec 2).
//!
//! A REST catalog that puts the appends of many clients on top of each other has the next version ready as soon as the
//! last one is there. Another process first has to read what is new in that one, which takes an expiry of snapshots a
//! second. So it can lose every race for minutes. It says so with a file beside the versions, `version-wanted-<uuid>`. The
//! listing that ends each commit has that file, too, and the catalog waits with its next version until it is gone
//! ([`Table::let_others_commit`]).
//!
//! Other writers don't look for these files. If all waited for each other, that would cost them more appends than it is
//! worth (decision record 10).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use timelake_format::layout::metadata_dir;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

use super::written;
use crate::background;
use crate::error::{Error, Result};
use crate::lake::Lake;
use crate::table::Table;

/// In the summary of a snapshot that a catalog put on top of a newer one than its client knew: the manifest list that the
/// client wrote. The writers of this engine take it as the mark of a catalog that lets others go first.
pub const REBASED_MANIFEST_LIST: &str = "timelake.rebased-manifest-list";

/// How the names of the files begin. The listing of a table's versions asks for names that begin with a "v".
const PREFIX: &str = "version-wanted-";

/// How long a catalog waits for others at most. Who asked and isn't done by then may have ended, or asks again.
const AT_MOST: Duration = Duration::from_secs(5);
const LOOK_EVERY: Duration = Duration::from_millis(50);

/// Whether the file at `uri` has the name of a writer's that wants a version.
pub(crate) fn is_request(uri: &str) -> bool {
    let id = uri.rsplit('/').next().and_then(|name| name.strip_prefix(PREFIX));
    id.is_some_and(|id| Uuid::try_parse(id).is_ok_and(|uuid| uuid.to_string() == id))
}

/// The requests that the last listing of each table had, by the table's location.
#[derive(Debug, Default)]
pub(crate) struct Requests(Mutex<HashMap<String, Vec<String>>>);

impl Requests {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Vec<String>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes which of the files `listed` in the metadata of the table at `location` are requests.
    pub(crate) fn note<'a>(&self, location: &str, listed: impl Iterator<Item = &'a str>) {
        let requests: Vec<String> = listed.filter(|uri| is_request(uri)).map(str::to_string).collect();
        if requests.is_empty() {
            self.lock().remove(location);
        } else {
            self.lock().insert(location.to_string(), requests);
        }
    }

    /// The requests noted for the table at `location`, once.
    fn take(&self, location: &str) -> Vec<String> {
        self.lock().remove(location).unwrap_or_default()
    }
}

/// A writer's request for the next version, made when it is first needed. It is taken back when the commit is
/// [done](Self::done), or when the last clone is dropped.
#[derive(Clone, Debug, Default)]
pub(crate) struct Wanted {
    file: Arc<OnceLock<File>>,
    never: bool,
}

#[derive(Debug)]
struct File {
    lake: Lake,
    uri: String,
    is_deleted: AtomicBool,
}

impl Wanted {
    /// For a commit that never asks: that of a catalog, which others ask.
    pub(crate) fn never() -> Self {
        Self { never: true, ..Self::default() }
    }

    /// Asks for the version after the newest one, if `base`, the version before one that another writer has got, is a
    /// catalog's that waits. If the request can't be written, the writer goes on without it.
    pub(crate) async fn ask(&self, base: &Table) {
        let storage = base.lake().storage();
        let is_catalogs = base.summary_value(REBASED_MANIFEST_LIST).is_some();
        if self.never || !storage.commit_requests() || !(is_catalogs || self.file.get().is_some()) {
            return;
        }
        let file = self.file.get_or_init(|| {
            let uri = format!("{}/{PREFIX}{}", metadata_dir(base.location()), Uuid::new_v4());
            File { lake: base.lake().clone(), uri, is_deleted: AtomicBool::new(false) }
        });
        // After each race that it lost, since a catalog that has waited long enough deletes it.
        let _ = storage.write(&file.uri, Bytes::from_static(b"1")).await;
    }

    /// Takes the request back after the commit that made `table`.
    pub(super) async fn done(&self, table: &Table) {
        if let Some(delete) = self.file.get().and_then(File::delete) {
            written(table, [delete]).await;
        }
    }
}

impl File {
    /// Deletes it in the background, once.
    fn delete(&self) -> Option<JoinHandle<()>> {
        // Without a runtime, as when the process ends, it stays, until the catalog deletes it.
        if Handle::try_current().is_err() || self.is_deleted.swap(true, Ordering::Relaxed) {
            return None;
        }
        let (lake, uri) = (self.lake.clone(), self.uri.clone());
        Some(background::spawn(uri.clone(), async move {
            // Nothing is wrong if it fails: no reader needs this, and the catalog deletes it.
            let _ = lake.storage().delete_many(vec![uri]).await;
            Ok::<_, Error>(())
        }))
    }
}

impl Drop for File {
    fn drop(&mut self) {
        drop(self.delete());
    }
}

impl Table {
    /// Waits until those have committed that lost a version of this table and asked for the next one, or for 5 seconds,
    /// and returns the newest version then. Returns `None` at once if the listing that ended this process's last commit
    /// had no request. Who asks meanwhile is waited for the next time.
    ///
    /// For a program that commits for many others all the time, such as a catalog, between two of its commits. Writers ask
    /// only if the current snapshot has [`REBASED_MANIFEST_LIST`].
    pub async fn let_others_commit(&self) -> Result<Option<Self>> {
        let (lake, location, started) = (self.lake(), self.location(), Instant::now());
        let mut waiting = lake.requests().take(location);
        if waiting.is_empty() || !lake.storage().commit_requests() {
            return Ok(None);
        }
        while !waiting.is_empty() && started.elapsed() < AT_MOST {
            sleep(LOOK_EVERY).await;
            lake.listed_versions(location).await?;
            let there = lake.requests().take(location);
            waiting.retain(|uri| there.contains(uri));
        }
        if !waiting.is_empty() {
            lake.storage().delete_many(waiting).await?;
        }
        self.refresh().await.map(Some)
    }
}

#[cfg(test)]
mod tests {
    use timelake_format::layout::metadata_uri;
    use tokio::time::timeout;

    use super::*;
    use crate::storage::Storage;
    use crate::testing::commits::{append, devices, table_with};
    use crate::testing::{
        FaultyStore, Held, Op, T0, append_without_index, batch, faulty_lake, no_maintenance, opts, reopen,
        reopen_without_commit_requests,
    };
    use crate::upgrade::build_index;
    use crate::{AppendOptions, MaintainOptions};

    /// Appends row `i` as a catalog does that puts appends on top of each other.
    async fn rebased(table: &Table, i: i32) -> Table {
        let properties = HashMap::from([(REBASED_MANIFEST_LIST.to_string(), format!("snap-{i}.avro"))]);
        let rows = [batch(&[(T0 + i64::from(i), i, f64::from(i))])];
        table.append(&rows, AppendOptions { properties, ..no_maintenance() }).await.unwrap().0
    }

    /// `iot.r` with row 0, as a catalog has it that has appended this row.
    async fn catalogs(lake: &Lake) -> Table {
        rebased(&table_with(lake, opts(), 0..0).await, 0).await
    }

    fn put(store: &FaultyStore, version: u64) -> Held {
        store.hold(Op::Put, &metadata_uri("", version))
    }

    async fn requests(store: &FaultyStore) -> Vec<String> {
        store.paths().await.into_iter().filter(|path| is_request(path)).collect()
    }

    /// Whether there was a request that has been deleted.
    fn had_requests(store: &FaultyStore) -> bool {
        store.deleted().iter().any(|path| is_request(path))
    }

    #[tokio::test]
    async fn a_catalog_lets_a_writer_go_first_that_lost_to_it() {
        let (lake, store) = faulty_lake();
        let mut catalog = catalogs(&lake).await;
        assert!(catalog.let_others_commit().await.unwrap().is_none(), "nobody has asked");
        let other = reopen(&store).table("iot.r").await.unwrap();
        let version = other.version();

        let mut first = put(&store, version + 1);
        let mut second = put(&store, version + 2);
        let writer = tokio::spawn(async move { append(&other, 100).await.unwrap() });
        first.arrived().await;
        assert_eq!(requests(&store).await, [""; 0], "it hasn't lost yet");
        catalog = rebased(&catalog, 1).await;
        first.release();
        second.arrived().await;
        assert_eq!(requests(&store).await.len(), 1);

        // The listing at the end of this commit has the request.
        catalog = rebased(&catalog, 2).await;
        let waiting = tokio::spawn(async move { catalog.let_others_commit().await.unwrap() });
        second.release();
        let done = writer.await.unwrap();
        assert_eq!(done.version(), version + 3);
        let newest = waiting.await.unwrap().expect("it has waited");
        assert_eq!(newest.version(), done.version(), "the next commit starts from there");
        crate::flush().await;
        assert_eq!(requests(&store).await, [""; 0]);
        assert_eq!(devices(&store).await, [0, 1, 2, 100]);
    }

    /// As one that was killed.
    #[tokio::test(start_paused = true)]
    async fn a_request_of_a_writer_that_has_ended_holds_a_catalog_up_once() {
        let (lake, store) = faulty_lake();
        let catalog = catalogs(&lake).await;
        let uri = format!("{}/{PREFIX}{}", metadata_dir(catalog.location()), Uuid::new_v4());
        lake.storage().write(&uri, Bytes::from_static(b"1")).await.unwrap();
        let started = Instant::now();
        assert!(catalog.let_others_commit().await.unwrap().is_none(), "it hasn't seen it yet");
        let catalog = rebased(&catalog, 1).await;
        assert!(started.elapsed() < AT_MOST);
        let catalog = catalog.let_others_commit().await.unwrap().expect("it has waited");
        assert!((AT_MOST..AT_MOST * 2).contains(&started.elapsed()), "{:?}", started.elapsed());
        assert_eq!(requests(&store).await, [""; 0]);
        assert!(catalog.let_others_commit().await.unwrap().is_none());
    }

    /// Runs an append that loses once to one more of `catalog`'s, and returns whether it asked.
    async fn asks(store: &Arc<FaultyStore>, writer: &Lake, more: impl AsyncFnOnce() -> Table) -> bool {
        let table = writer.table("iot.r").await.unwrap();
        let mut held = put(store, table.version() + 1);
        let commit = tokio::spawn(async move { append(&table, 100).await.unwrap() });
        held.arrived().await;
        more().await;
        held.release();
        commit.await.unwrap();
        crate::flush().await;
        assert_eq!(requests(store).await, [""; 0]);
        had_requests(store)
    }

    #[tokio::test]
    async fn only_a_catalog_that_waits_is_asked() {
        let (lake, store) = faulty_lake();
        let table = table_with(&lake, opts(), 0..1).await;
        assert!(!asks(&store, &reopen(&store), async || append(&table, 1).await.unwrap()).await);
        let table = rebased(&lake.table("iot.r").await.unwrap(), 2).await;
        assert!(asks(&store, &reopen(&store), async || rebased(&table, 3).await).await);
    }

    /// A host may stop the process as soon as the commit has returned.
    #[tokio::test]
    async fn a_commit_can_wait_until_its_request_is_gone() {
        for in_background in [true, false] {
            let (lake, store) = faulty_lake();
            let catalog = catalogs(&lake).await;
            let mut storage = Storage::from_store(store.clone(), "memory://test");
            if !in_background {
                storage = storage.without_background_writes();
            }
            let table = Lake::with_storage(storage, "memory://test/wh").table("iot.r").await.unwrap();
            let (mut first, mut delete) = (put(&store, table.version() + 1), store.hold(Op::Delete, PREFIX));
            let mut commit = tokio::spawn(async move { append(&table, 100).await.unwrap() });
            first.arrived().await;
            rebased(&catalog, 1).await;
            first.release();
            delete.arrived().await;
            let early = timeout(Duration::from_millis(100), &mut commit).await;
            assert_eq!(early.is_ok(), in_background);
            delete.release();
            if early.is_err() {
                commit.await.unwrap();
                assert_eq!(requests(&store).await, [""; 0]);
            }
            crate::flush().await;
            assert_eq!(requests(&store).await, [""; 0]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn with_requests_off_nobody_asks_and_nobody_waits() {
        let (lake, store) = faulty_lake();
        let catalog = catalogs(&lake).await;
        assert!(!asks(&store, &reopen_without_commit_requests(&store), async || rebased(&catalog, 1).await).await);

        let uri = format!("{}/{PREFIX}{}", metadata_dir(catalog.location()), Uuid::new_v4());
        lake.storage().write(&uri, Bytes::from_static(b"1")).await.unwrap();
        let catalog = reopen_without_commit_requests(&store).table("iot.r").await.unwrap();
        let catalog = rebased(&catalog, 2).await;
        assert!(catalog.let_others_commit().await.unwrap().is_none());
        assert_eq!(requests(&store).await.len(), 1);
    }

    /// The index has to be made of the rows that the newest version has, so each append is a lost race for it.
    #[tokio::test]
    async fn an_index_has_one_request_until_it_is_there() {
        let (lake, store) = faulty_lake();
        let catalog = catalogs(&lake).await;
        let mut catalog = append_without_index(&catalog, &[batch(&[(T0, 7, 1.0)])]).await;
        catalog = rebased(&catalog, 1).await;
        assert!(catalog.last_value_index().is_none());

        let other = reopen(&store).table("iot.r").await.unwrap();
        let version = other.version();
        let mut puts: Vec<_> = (1..=3).map(|n| put(&store, version + n)).collect();
        let index = tokio::spawn(async move { build_index(&other).await.unwrap().0 });
        let mut asked = vec![];
        for (i, mut held) in (2..).zip(puts.drain(..)) {
            held.arrived().await;
            asked.push(requests(&store).await);
            catalog = rebased(&catalog, i).await;
            held.release();
        }
        let indexed = index.await.unwrap();
        assert!(indexed.last_value_index().is_some());
        assert_eq!(indexed.version(), version + 4);
        assert_eq!(asked[0], [""; 0]);
        assert_eq!(asked[1].len(), 1);
        assert_eq!(asked[1], asked[2]);
        crate::flush().await;
        assert_eq!(requests(&store).await, [""; 0]);
        // Maintenance builds it in the same way.
        let (_, report) = indexed.maintain(MaintainOptions::default()).await.unwrap();
        assert!(!report.index_built, "it is there");
    }

    #[tokio::test]
    async fn a_request_is_none_of_another_program() {
        let (lake, store) = faulty_lake();
        let uri = |name: &str| format!("memory://test/wh/iot/r/metadata/{name}");
        let request = uri(&format!("{PREFIX}{}", Uuid::new_v4()));
        lake.storage().write(&request, Bytes::from_static(b"1")).await.unwrap();
        // Of a writer that asked just before the table was dropped.
        table_with(&lake, opts(), 0..1).await;
        assert_eq!(requests(&store).await.len(), 1);
        lake.drop_table("iot.r").await.unwrap();
        crate::flush().await;
        assert_eq!(requests(&store).await, [""; 0]);

        for other in ["version-wanted-", "version-wanted-1", "version-hint.txt", "v1.metadata.json"] {
            assert!(!is_request(&uri(other)), "{other}");
        }
        assert!(is_request(&request));
        assert!(!is_request(&request.to_uppercase()));
    }
}
