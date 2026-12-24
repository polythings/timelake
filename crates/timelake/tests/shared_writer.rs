//! The shared write path (`timelake_format::{append, commit}`, which the WASM writer uses) and the
//! engine write the same table in turn: each reads what the other committed, the engine queries
//! rows the shared writer appended (with dedup, the last-value index and the head), and compacts
//! them.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::VecDeque;
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common::{DAY, T0, batch, files_under, no_maintenance, opts, rows, scalar_i64, schema, temp_lake};
use lakekit_core::{SeededRng, StoreError};
use timelake::storage::Storage;
use timelake::{AppendOptions, Lake, MaintainOptions, MaintainReport, Session};
use timelake_format::append::{AppendOptions as SharedAppend, append};
use timelake_format::error::WriteError;
use timelake_format::layout::metadata_version;
use timelake_format::store::{Clock, Listed, Random, Store, Upload, WriteLimits};
use timelake_format::table::TableState;

/// The shared writer's host over the engine's storage.
struct EngineHost {
    storage: Storage,
    seed: AtomicU64,
    faults: Arc<Faults>,
    row_group_bytes: Option<usize>,
}

/// Failures to inject, and the multipart uploads still open.
#[derive(Default)]
struct Faults {
    /// The write of data (a PUT or an upload's part) that fails, counting from 1; 0 for none.
    fail_data_write: AtomicUsize,
    data_writes: AtomicUsize,
    open_uploads: AtomicI64,
    /// How the next metadata PUT fails (once): one of the `METADATA_*` constants.
    metadata_put: AtomicUsize,
    /// The next listings of table versions are answered as they were at these versions
    /// (`u64::MAX`: as it is).
    listings: Mutex<VecDeque<u64>>,
    /// Operations so far, and the one that fails, counting from 1; 0 for none.
    operations: AtomicUsize,
    fail_operation: AtomicUsize,
    /// Whether that one takes effect all the same (its answer is lost), and whether every one after
    /// it fails too (the run is cut short).
    takes_effect: AtomicBool,
    stays_down: AtomicBool,
    /// Every object read whole.
    read: Mutex<Vec<String>>,
    /// What other writers do right after the next version is published, and right before each of the
    /// next ones is written.
    after_publish: Mutex<Option<Meanwhile>>,
    before_publish: Mutex<VecDeque<Meanwhile>>,
    /// Refuses every delete, and counts them.
    refuse_deletes: AtomicBool,
    refused_deletes: AtomicUsize,
}

type Meanwhile = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

/// The metadata PUT lands, then reports "already exists" (a retry after a try that landed).
const METADATA_LANDS_THEN_LOSES: usize = 1;
/// The metadata PUT lands, then fails (a timeout).
const METADATA_LANDS_THEN_FAILS: usize = 2;
/// The metadata PUT fails without landing.
const METADATA_FAILS: usize = 3;
/// Every metadata PUT finds another writer's version there (until healed).
const METADATA_ALWAYS_LOSES: usize = 4;
/// The next metadata PUT finds another writer's version there.
const METADATA_LOSES_ONCE: usize = 5;

type StoreResult<T> = Result<T, StoreError>;

impl Faults {
    fn data_write(&self, uri: &str) -> StoreResult<()> {
        let n = if uri.contains("/data/") { self.data_writes.fetch_add(1, Ordering::Relaxed) + 1 } else { 0 };
        if n > 0 && n == self.fail_data_write.load(Ordering::Relaxed) {
            return Err(StoreError::Store(format!("injected failure writing {uri}")));
        }
        Ok(())
    }
}

fn err(e: &timelake::Error) -> StoreError {
    StoreError::Store(e.to_string())
}

struct BufferedUpload<'a> {
    storage: &'a Storage,
    uri: String,
    bytes: Vec<u8>,
    faults: Arc<Faults>,
}

impl Upload for BufferedUpload<'_> {
    fn put_part(&mut self, bytes: Vec<u8>) -> impl Future<Output = StoreResult<()>> {
        self.bytes.extend(bytes);
        std::future::ready(self.faults.data_write(&self.uri))
    }

    async fn complete(self) -> StoreResult<()> {
        self.faults.open_uploads.fetch_sub(1, Ordering::Relaxed);
        self.storage.write(&self.uri, Bytes::from(self.bytes)).await.map_err(|e| err(&e))
    }

    async fn abort(self) {
        self.faults.open_uploads.fetch_sub(1, Ordering::Relaxed);
    }
}

impl EngineHost {
    fn new(lake: &Lake) -> Self {
        Self { storage: lake.storage().clone(), seed: AtomicU64::new(7), faults: Arc::default(), row_group_bytes: None }
    }
}

impl Faults {
    /// Carries out an operation, unless it is one that fails.
    async fn run<T>(&self, operation: impl Future<Output = StoreResult<T>>) -> StoreResult<T> {
        let n = self.operations.fetch_add(1, Ordering::Relaxed) + 1;
        let fails = self.fail_operation.load(Ordering::Relaxed);
        if fails == 0 || n < fails || (n > fails && !self.stays_down.load(Ordering::Relaxed)) {
            return operation.await;
        }
        if n == fails && self.takes_effect.load(Ordering::Relaxed) {
            operation.await?;
        }
        Err(StoreError::Store(format!("injected failure of operation {n}")))
    }
}

impl Store for &EngineHost {
    type Upload = BufferedUpload<'static>;

    async fn get(&self, uri: &str) -> StoreResult<Option<Vec<u8>>> {
        self.faults.read.lock().unwrap().push(uri.to_string());
        let read = async { Ok(self.storage.read_opt(uri).await.map_err(|e| err(&e))?.map(|b| b.to_vec())) };
        self.faults.run(read).await
    }

    async fn get_range(&self, uri: &str, start: u64, len: u64) -> StoreResult<Vec<u8>> {
        let bytes = self.storage.read(uri).await.map_err(|e| err(&e))?;
        let start = usize::try_from(start).unwrap().min(bytes.len());
        let end = start.saturating_add(usize::try_from(len).unwrap()).min(bytes.len());
        Ok(bytes[start..end].to_vec())
    }

    async fn exists(&self, uri: &str) -> StoreResult<bool> {
        self.storage.exists(uri).await.map_err(|e| err(&e))
    }

    async fn put(&self, uri: &str, bytes: Vec<u8>) -> StoreResult<()> {
        self.faults.data_write(uri)?;
        let write = async { self.storage.write(uri, Bytes::from(bytes)).await.map_err(|e| err(&e)) };
        self.faults.run(write).await
    }

    async fn put_if_absent(&self, uri: &str, bytes: Vec<u8>) -> StoreResult<bool> {
        let fault =
            if uri.ends_with(".metadata.json") { self.faults.metadata_put.swap(0, Ordering::Relaxed) } else { 0 };
        match fault {
            METADATA_FAILS => return Err(StoreError::Store(format!("injected failure writing {uri}"))),
            METADATA_LOSES_ONCE => return Ok(false),
            METADATA_ALWAYS_LOSES => {
                self.faults.metadata_put.store(fault, Ordering::Relaxed);
                return Ok(false);
            }
            _ => {}
        }
        let metadata = uri.ends_with(".metadata.json");
        let first = if metadata { self.faults.before_publish.lock().unwrap().pop_front() } else { None };
        if let Some(first) = first {
            first.await;
        }
        let write = async { self.storage.write_if_absent(uri, Bytes::from(bytes)).await.map_err(|e| err(&e)) };
        let written = self.faults.run(write).await?;
        let meanwhile = if written { self.faults.after_publish.lock().unwrap().take() } else { None };
        if let Some(meanwhile) = meanwhile {
            meanwhile.await;
        }
        match fault {
            METADATA_LANDS_THEN_LOSES => Ok(false),
            METADATA_LANDS_THEN_FAILS => Err(StoreError::Store(format!("injected timeout writing {uri}"))),
            _ => Ok(written),
        }
    }

    fn upload(&self, uri: &str) -> impl Future<Output = StoreResult<BufferedUpload<'static>>> {
        let storage: &'static Storage = Box::leak(Box::new(self.storage.clone()));
        self.faults.open_uploads.fetch_add(1, Ordering::Relaxed);
        let faults = self.faults.clone();
        std::future::ready(Ok(BufferedUpload { storage, uri: uri.to_string(), bytes: vec![], faults }))
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<Listed>> {
        let dir = &prefix[..prefix.rfind('/').unwrap()];
        let list = async { self.storage.list(dir).await.map_err(|e| err(&e)) };
        let listed = self.faults.run(list).await?;
        let versions = prefix.ends_with("/metadata/v");
        let at = if versions { self.faults.listings.lock().unwrap().pop_front() } else { None };
        let newest = at.unwrap_or(u64::MAX);
        Ok(listed
            .into_iter()
            .filter(|o| o.uri.starts_with(prefix) && metadata_version(&o.uri).is_none_or(|v| v <= newest))
            .map(|o| Listed { uri: o.uri, size: o.size })
            .collect())
    }

    async fn delete(&self, uris: &[String]) -> StoreResult<()> {
        if self.faults.refuse_deletes.load(Ordering::Relaxed) && !uris.is_empty() {
            self.faults.refused_deletes.fetch_add(1, Ordering::Relaxed);
            return Err(StoreError::Store("injected refusal to delete".into()));
        }
        let delete = async { self.storage.delete_many(uris.to_vec()).await.map(drop).map_err(|e| err(&e)) };
        self.faults.run(delete).await
    }
}

impl Clock for &EngineHost {
    fn now(&self) -> std::time::SystemTime {
        std::time::SystemTime::now()
    }

    async fn sleep(&self, duration: std::time::Duration) {
        tokio::time::sleep(duration).await;
    }
}

impl Random for &EngineHost {
    type Rng = SeededRng;

    fn rng(&self) -> SeededRng {
        let s = self.seed.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
        SeededRng::new(s ^ (s >> 31) ^ chrono::Utc::now().timestamp_nanos_opt().unwrap().unsigned_abs())
    }
}

impl WriteLimits for &EngineHost {
    fn max_row_group_bytes(&self) -> Option<usize> {
        self.row_group_bytes
    }
}

fn shared_no_maintenance() -> SharedAppend {
    SharedAppend { maintain: Some(false), ..SharedAppend::default() }
}

/// A fresh lake on the same directory: what another process sees.
fn reopen(dir: &tempfile::TempDir) -> Lake {
    Lake::open(dir.path().to_str().unwrap(), std::collections::HashMap::new()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_and_shared_writer_take_turns() {
    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let location = t.location().to_string();
    // The engine appends one day of 10 devices.
    let (t, _) =
        t.append(&[batch(T0, 24, 3_600_000_000, 10, |d, i| f64::from(d) + i as f64)], no_maintenance()).await.unwrap();
    let host = EngineHost::new(&lake);
    timelake::flush().await;

    // The shared writer loads that version from the head, and appends the next day plus a rewrite
    // of the first hour of device 0 (a newer write of keys the engine wrote).
    let state = TableState::load(&&host, &location).await.unwrap();
    assert_eq!((state.version, state.files.as_ref().map(Vec::len)), (t.version(), Some(1)));
    assert_eq!(state.schema, t.schema(), "the same Arrow schema as iceberg-rust gives");
    let rewrite = batch(T0, 1, 3_600_000_000, 1, |_, _| -1.0);
    let next = batch(T0 + DAY, 24, 3_600_000_000, 10, |d, i| 100.0 + f64::from(d) + i as f64);
    let (_, report) = append(&&host, state, &[rewrite, next], &shared_no_maintenance()).await.unwrap();
    assert_eq!((report.rows, report.files, report.commit.version), (241, 2, t.version() + 1));

    // A new process reads it through the head the shared writer wrote, then through the chain.
    for lake in [reopen(&dir), reopen(&dir)] {
        let s = Session::new(lake);
        assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 480);
        let v = rows(&s, "SELECT value FROM iot.r WHERE device = 0 AND time = TIMESTAMP '2026-01-01T00:00:00Z'").await;
        assert_eq!(common::f64_values(&v), [-1.0], "the newer write wins");
        let latest = s.latest("iot.r").await.unwrap().collect().await.unwrap();
        assert_eq!(latest.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(), 10);
        assert!(common::f64_values(&latest).iter().all(|v| *v >= 123.0), "latest rows are the second day's");
    }

    // The engine appends on top of the shared writer's commit, the shared writer again (eight more
    // times, so it merges manifests), and the engine compacts everything.
    let t = reopen(&dir).table("iot.r").await.unwrap();
    let (t, _) = t.append(&[batch(T0 + 2 * DAY, 1, 1, 10, |_, _| 7.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    let mut state = TableState::load(&&host, &location).await.unwrap();
    assert_eq!(state.version, t.version());
    for i in 0..8 {
        let b = batch(T0 + 2 * DAY + 1 + i, 1, 1, 10, |_, _| 8.0);
        let opts = SharedAppend { batch_id: Some(format!("b{i}")), ..shared_no_maintenance() };
        state = append(&&host, state, &[b], &opts).await.unwrap().0;
    }
    // A batch id already committed is skipped.
    let again = SharedAppend { batch_id: Some("b3".into()), ..shared_no_maintenance() };
    let (state, report) = append(&&host, state, &[batch(T0, 1, 1, 1, |_, _| 0.0)], &again).await.unwrap();
    assert!(report.commit.duplicate);
    // 11 appends: the 9th merged the 8 manifests into one, next to its own; two more since.
    assert_eq!(state.manifests(&&host).await.unwrap().len(), 4, "manifests were merged");

    let t = reopen(&dir).table("iot.r").await.unwrap();
    assert_eq!(t.version(), state.version);
    let s = Session::new(reopen(&dir));
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 480 + 90);
    let (t, report) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
    assert_eq!(report.duplicates_removed, 1, "the engine's row the shared writer rewrote");
    assert_eq!(t.files().await.unwrap().len(), 3, "one file per day");
    assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 570);
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_maintenance_compacts_and_expires() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(timelake::property::COMPACT_MIN_FILES.into(), "4".into());
    o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let location = t.location().to_string();
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, &location).await.unwrap();
    // Six small appends to one day with inline maintenance: the size tier merges at four files.
    let mut merged = 0;
    for i in 0..6 {
        let b = batch(T0 + i * 3_600_000_000, 6, 600_000_000, 5, |d, j| f64::from(d) + j as f64);
        let (next, report) = append(&&host, state, &[b], &SharedAppend::default()).await.unwrap();
        state = next;
        if let Some(Ok(m)) = report.maintenance {
            merged += m.files_rewritten;
        }
    }
    assert_eq!(merged, 4, "one tier of four files merged");
    assert_eq!(reopen(&dir).table("iot.r").await.unwrap().files().await.unwrap().len(), 3);

    // A newer write of a reading, then a full compaction: one file, the newer value kept.
    let rewrite = batch(T0, 1, 1, 1, |_, _| -5.0);
    let (state, _) = append(&&host, state, &[rewrite], &shared_no_maintenance()).await.unwrap();
    let full = SharedMaintain { expire: false, ..SharedMaintain::default() };
    let (state, report) = maintain(&&host, state, &full).await.unwrap();
    assert_eq!((report.files_rewritten, report.files_written, report.duplicates_removed), (4, 1, 1));
    let s = Session::new(reopen(&dir));
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 180);
    let v = rows(&s, "SELECT value FROM iot.r WHERE device = 0 AND time = TIMESTAMP '2026-01-01T00:00:00Z'").await;
    assert_eq!(common::f64_values(&v), [-5.0]);
    let latest = s.latest("iot.r").await.unwrap().collect().await.unwrap();
    assert_eq!(latest.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(), 5);

    // Expiry keeps the current snapshot and deletes what only older ones used; the engine still
    // reads every row, and only the compacted data file is left.
    let expire_only = SharedMaintain { compact: false, retention: false, ..SharedMaintain::default() };
    let (_, report) = maintain(&&host, state, &expire_only).await.unwrap();
    assert!(report.snapshots_expired >= 7 && report.objects_deleted > 0, "{report:?}");
    let data = files_under(dir.path()).into_iter().filter(|p| p.to_string_lossy().contains("/data/")).count();
    assert_eq!(data, 1, "only the compacted data file is left");
    let s = Session::new(reopen(&dir));
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 180);
    // The engine appends and maintains on top of what the shared writer left.
    let t = reopen(&dir).table("iot.r").await.unwrap();
    let (t, _) = t.append(&[batch(T0 + DAY, 1, 1, 5, |_, _| 1.0)], AppendOptions::default()).await.unwrap();
    t.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 185);
}

/// Compaction reads its inputs a window of pages at a time: on a table without dedup (where a row
/// read twice would show), files large enough for many windows merge to exactly their rows.
#[tokio::test(flavor = "multi_thread")]
async fn windowed_compaction_reads_every_row_once() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.dedup = Some(false);
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let location = t.location().to_string();
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, &location).await.unwrap();
    // Noisy values, so 60,000-row files are a few MB and span several windows.
    for i in 0..3 {
        let b =
            batch(T0 + i, 6_000, 3_000_000, 10, |d, j| ((j * 7919 + i64::from(d) * 104_729) % 100_003) as f64 / 7.0);
        state = append(&&host, state, &[b], &shared_no_maintenance()).await.unwrap().0;
    }
    let s = Session::new(reopen(&dir));
    let before =
        rows(&s, "SELECT count(*) AS n, sum(device) AS d, sum(CAST(round(value * 7) AS BIGINT)) AS v FROM iot.r").await;
    let (_, report) =
        maintain(&&host, state, &SharedMaintain { expire: false, ..SharedMaintain::default() }).await.unwrap();
    assert_eq!((report.files_rewritten, report.files_written, report.rows_rewritten), (3, 1, 180_000));
    let s = Session::new(reopen(&dir));
    assert_eq!(
        rows(&s, "SELECT count(*) AS n, sum(device) AS d, sum(CAST(round(value * 7) AS BIGINT)) AS v FROM iot.r").await,
        before
    );
}

/// `batches`, each in the table's schema and order, as `append` gives them to `write_files`: all
/// in one partition.
fn aligned(
    state: &TableState,
    batches: Vec<arrow::array::RecordBatch>,
) -> (Option<i32>, Vec<arrow::array::RecordBatch>) {
    let mut out = (None, vec![]);
    for b in batches {
        for (partition, rows) in
            timelake_format::rows::sort_and_split(&state.schema, &state.contract, &[b], T0).unwrap()
        {
            out = (partition, [out.1, rows].concat());
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_deletes_the_files_it_finished() {
    use timelake_format::append::write_files;

    let (_dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(timelake::property::TARGET_FILE_SIZE.into(), "1".into());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let (day, batches) = aligned(&state, (0..3).map(|i| batch(T0 + i, 1, 1, 1, |_, _| 0.0)).collect());
    assert_eq!(write_files(&&host, &state, day, &batches).await.unwrap().len(), 3, "one file per batch");

    host.faults.fail_data_write.store(host.faults.data_writes.load(Ordering::Relaxed) + 3, Ordering::Relaxed);
    let before = (&&host).list(&format!("{}/data/", t.location())).await.unwrap();
    assert!(write_files(&&host, &state, day, &batches).await.is_err());
    assert_eq!(
        (&&host).list(&format!("{}/data/", t.location())).await.unwrap(),
        before,
        "the two finished files are gone"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_aborts_its_multipart_upload() {
    use timelake_format::append::write_files;

    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let mut host = EngineHost::new(&lake);
    host.row_group_bytes = Some(1 << 20);
    host.faults.fail_data_write.store(2, Ordering::Relaxed);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    // Values that don't compress, so the file outgrows one 8 MiB part.
    #[expect(clippy::cast_precision_loss, reason = "any values will do")]
    let rows = batch(T0, 150_000, 500_000, 10, |d, i| ((i64::from(d) * 7919 + i * 104_729) as f64).sin());
    let (day, rows) = aligned(&state, vec![rows]);
    assert!(write_files(&&host, &state, day, &rows).await.is_err());
    assert!(host.faults.data_writes.load(Ordering::Relaxed) >= 2, "an upload was started");
    assert_eq!(host.faults.open_uploads.load(Ordering::Relaxed), 0, "the upload was aborted");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shared_commit_whose_metadata_landed_is_the_commit() {
    for fault in [METADATA_LANDS_THEN_LOSES, METADATA_LANDS_THEN_FAILS] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        host.faults.metadata_put.store(fault, Ordering::Relaxed);
        let o = SharedAppend { batch_id: Some("b1".into()), ..shared_no_maintenance() };
        let (_, report) = append(&&host, state, &[batch(T0, 2, 1, 2, |_, _| 1.0)], &o).await.unwrap();
        let c = report.commit;
        assert_eq!((c.version, c.attempts, c.duplicate), (t.version() + 1, 1, false), "fault {fault}");
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4, "fault {fault}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_shared_commit_outcome_deletes_nothing() {
    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    host.faults.metadata_put.store(METADATA_FAILS, Ordering::Relaxed);
    let err = append(&&host, state, &[batch(T0, 2, 1, 2, |_, _| 1.0)], &shared_no_maintenance()).await.unwrap_err();
    assert!(matches!(err, WriteError::CommitUnknown(_)), "{err}");
    let data = (&&host).list(&format!("{}/data/", t.location())).await.unwrap();
    let lists = (&&host).list(&format!("{}/metadata/snap-", t.location())).await.unwrap();
    assert_eq!((data.len(), lists.len()), (1, 1), "the data file and the manifest list stay");
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_expiry_deletes_nothing_when_a_kept_snapshot_is_broken() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, t.location()).await.unwrap();
    for i in 0..3 {
        state = append(&&host, state, &[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], &shared_no_maintenance()).await.unwrap().0;
    }
    let data = || async { (&&host).list(&format!("{}/data/", t.location())).await.unwrap().len() };
    assert_eq!(data().await, 3);
    let current = reopen(&dir).table("iot.r").await.unwrap().metadata().current_snapshot().unwrap().clone();
    (&&host).delete(&[current.manifest_list().to_string()]).await.unwrap();

    let expire_only = SharedMaintain { compact: false, retention: false, ..SharedMaintain::default() };
    let err = maintain(&&host, state, &expire_only).await.unwrap_err().to_string();
    assert!(err.contains(&current.snapshot_id().to_string()), "names the broken snapshot: {err}");
    assert_eq!(data().await, 3, "every data file is still there");
    assert_eq!(reopen(&dir).table("iot.r").await.unwrap().metadata().snapshots().count(), 3, "nothing expired");
}

/// Compaction keeps the last-value index (its rows don't change), so later appends extend it and
/// `latest` keeps reading it instead of scanning every file.
#[tokio::test(flavor = "multi_thread")]
async fn shared_compaction_keeps_the_last_value_index() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, t.location()).await.unwrap();
    for i in 0..3 {
        state = append(&&host, state, &[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], &shared_no_maintenance()).await.unwrap().0;
    }
    let index = state.last_value_index();
    assert!(index.is_some());
    let compact = SharedMaintain { expire: false, retention: false, ..SharedMaintain::default() };
    let (state, report) = maintain(&&host, state, &compact).await.unwrap();
    assert_eq!(report.files_rewritten, 3);
    assert_eq!(state.last_value_index(), index, "the same index");
    let reloaded = TableState::load(&&host, t.location()).await.unwrap();
    assert_eq!(reloaded.last_value_index(), index);

    let (state, _) =
        append(&&host, reloaded, &[batch(T0 + 9, 1, 1, 2, |_, _| 2.0)], &shared_no_maintenance()).await.unwrap();
    assert!(state.last_value_index().is_some_and(|i| Some(&i) != index.as_ref()), "the next append extends it");
}

/// Snapshot counts and file sizes at the top of their range don't overflow the thresholds of
/// inline maintenance or compaction, in the engine or the shared writer.
#[tokio::test(flavor = "multi_thread")]
async fn the_largest_counts_and_sizes_dont_overflow() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (_dir, lake) = temp_lake();
    let mut o = opts();
    for key in [timelake::property::MAX_SNAPSHOTS, timelake::property::MIN_SNAPSHOTS] {
        o.properties.insert(key.into(), usize::MAX.to_string());
    }
    o.properties.insert(timelake::property::TARGET_FILE_SIZE.into(), u64::MAX.to_string());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let (t, _) = t.append(&[batch(T0, 1, 1, 2, |_, _| 1.0)], AppendOptions::default()).await.unwrap();
    let (t, _) = t.append(&[batch(T0 + 1, 1, 1, 2, |_, _| 1.0)], AppendOptions::default()).await.unwrap();
    let (t, report) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
    assert_eq!(report.files_rewritten, 2);

    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, t.location()).await.unwrap();
    for i in 2..4 {
        state = append(&&host, state, &[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], &SharedAppend::default()).await.unwrap().0;
    }
    let (_, report) =
        maintain(&&host, state, &SharedMaintain { expire: false, ..SharedMaintain::default() }).await.unwrap();
    assert_eq!(report.files_rewritten, 3);
}

/// Tags `snapshot` as `name` the way another engine would: a new metadata version with the ref.
fn tag(dir: &tempfile::TempDir, snapshot: i64, name: &str) {
    edit_metadata(dir, |metadata| {
        metadata["refs"][name] = serde_json::json!({ "snapshot-id": snapshot, "type": "tag" });
    });
}

/// Commits the newest metadata under `dir` with a change, as another engine might.
fn edit_metadata(dir: &tempfile::TempDir, change: impl FnOnce(&mut serde_json::Value)) {
    let mut versions: Vec<_> =
        files_under(dir.path()).into_iter().filter(|p| p.to_string_lossy().ends_with(".metadata.json")).collect();
    versions.sort_by_key(|p| {
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        name.trim_start_matches('v').trim_end_matches(".metadata.json").parse::<u64>().unwrap()
    });
    let newest = versions.last().unwrap();
    let mut metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(newest).unwrap()).unwrap();
    change(&mut metadata);
    let version = metadata_version(&newest.to_string_lossy()).unwrap() + 1;
    let next = newest.with_file_name(format!("v{version}.metadata.json"));
    std::fs::write(next, serde_json::to_vec(&metadata).unwrap()).unwrap();
}

/// Expiry keeps a snapshot another engine tagged, and the files it uses, in the engine and the
/// shared writer.
#[tokio::test(flavor = "multi_thread")]
async fn expiry_keeps_tagged_snapshots() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let location = t.location().to_string();
    let (t, _) = t.append(&[batch(T0, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
    let tagged = t.metadata().current_snapshot_id().unwrap();
    // A rewrite of the same keys, so compaction would leave the tagged snapshot's file unused.
    let (t, _) = t.append(&[batch(T0, 1, 1, 2, |_, _| 2.0)], no_maintenance()).await.unwrap();
    t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
    timelake::flush().await;
    tag(&dir, tagged, "audit");
    let snapshots = |lake: Lake| async move {
        let t = lake.table("iot.r").await.unwrap();
        t.metadata().snapshots().map(|s| s.snapshot_id()).collect::<Vec<_>>()
    };

    let t = reopen(&dir).table("iot.r").await.unwrap();
    let (_, report) = t.maintain(MaintainOptions { compact: false, ..MaintainOptions::default() }).await.unwrap();
    assert!(report.snapshots_expired >= 1, "{report:?}");
    assert!(snapshots(reopen(&dir)).await.contains(&tagged), "the engine keeps the tagged snapshot");

    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, &location).await.unwrap();
    let state =
        append(&&host, state, &[batch(T0 + DAY, 1, 1, 2, |_, _| 3.0)], &shared_no_maintenance()).await.unwrap().0;
    let expire_only = SharedMaintain { compact: false, retention: false, ..SharedMaintain::default() };
    let (_, report) = maintain(&&host, state, &expire_only).await.unwrap();
    assert!(report.snapshots_expired >= 1, "{report:?}");
    assert_eq!(snapshots(reopen(&dir)).await.len(), 2, "the current snapshot and the tagged one");
    assert!(snapshots(reopen(&dir)).await.contains(&tagged), "the shared writer keeps the tagged snapshot");

    // Every file the tagged snapshot uses is still there.
    let t = reopen(&dir).table("iot.r").await.unwrap();
    let list = t.metadata().snapshot_by_id(tagged).unwrap().manifest_list().to_string();
    let list = (&&host).get(&list).await.unwrap().expect("the tagged snapshot's manifest list");
    for m in timelake_format::iceberg::read_manifest_list(&list).unwrap() {
        let bytes = (&&host).get(&m.path).await.unwrap().expect("its manifest");
        for e in timelake_format::iceberg::read_manifest(&m, &bytes).unwrap() {
            assert!((&&host).exists(&e.file.path).await.unwrap(), "{} is gone", e.file.path);
        }
    }
}

/// A table with delete files (another engine's row-level deletes) is refused by the shared writer,
/// which would otherwise carry them over as data files.
#[tokio::test(flavor = "multi_thread")]
async fn the_shared_writer_refuses_tables_with_delete_files() {
    use timelake_format::iceberg::{ManifestContent, ManifestFile, read_manifest_list, write_manifest_list};

    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let (t, _) = t.append(&[batch(T0, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    let snapshot = t.metadata().current_snapshot().unwrap();
    let host = EngineHost::new(&lake);
    // Add a delete manifest to the current snapshot's manifest list, as Spark would.
    let list = (&&host).get(snapshot.manifest_list()).await.unwrap().unwrap();
    let mut manifests: Vec<ManifestFile> = read_manifest_list(&list).unwrap();
    let deletes = ManifestFile {
        path: format!("{}/metadata/d.avro", t.location()),
        content: ManifestContent::Deletes,
        ..manifests[0].clone()
    };
    manifests.push(deletes);
    let list = write_manifest_list(&manifests, snapshot.snapshot_id(), None, snapshot.sequence_number()).unwrap();
    (&&host).put(snapshot.manifest_list(), list).await.unwrap();

    // The head (written before the deletes) would answer without reading the manifest list.
    (&&host).delete(&[format!("{}/metadata/timelake-head", t.location())]).await.unwrap();

    let state = TableState::load(&&host, t.location()).await.unwrap();
    let err = append(&&host, state, &[batch(T0, 1, 1, 2, |_, _| 2.0)], &shared_no_maintenance()).await.unwrap_err();
    assert!(err.to_string().contains("delete files"), "{err}");

    // The engine refuses it too, for reads and writes: it would read the deleted rows back.
    let lake = reopen(&dir);
    let t = lake.table("iot.r").await.unwrap();
    let err = t.files().await.unwrap_err();
    assert!(err.to_string().contains("delete files"), "{err}");
    let err = t.append(&[batch(T0, 1, 1, 2, |_, _| 2.0)], no_maintenance()).await.unwrap_err();
    assert!(err.to_string().contains("delete files"), "{err}");
    let query = match Session::new(lake).sql("SELECT count(*) FROM iot.r").await {
        Ok(df) => df.collect().await.map(|_| ()),
        Err(e) => Err(e.into()),
    };
    let err = query.unwrap_err();
    assert!(err.to_string().contains("delete files"), "{err}");
}

/// A time column whose name isn't a valid Avro name (`event-time`) names the partition field
/// `event-time_day`: both writers write manifests the other reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_time_column_named_outside_avro_names() {
    use arrow::datatypes::{Field, Schema};

    let rename = |b: arrow::array::RecordBatch| {
        let fields: Vec<Field> = b
            .schema()
            .fields()
            .iter()
            .map(|f| if f.name() == "time" { f.as_ref().clone().with_name("event-time") } else { f.as_ref().clone() })
            .collect();
        arrow::array::RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec()).unwrap()
    };
    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.time_column = Some("event-time".into());
    let t = lake.create_table("iot.r", &rename(batch(T0, 1, 1, 1, |_, _| 0.0)).schema(), o).await.unwrap();
    let (t, _) = t.append(&[rename(batch(T0, 1, 1, 2, |_, _| 1.0))], no_maintenance()).await.unwrap();
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let rows = rename(batch(T0 + DAY, 1, 1, 2, |_, _| 2.0));
    let (state, _) = append(&&host, state, &[rows], &shared_no_maintenance()).await.unwrap();
    for m in state.manifests(&&host).await.unwrap() {
        assert_eq!(TableState::manifest(&&host, &m).await.unwrap().len(), 1, "each writer's manifest reads back");
    }
    // Without the head, the engine reads the manifests too.
    timelake::flush().await;
    for head in files_under(dir.path()).into_iter().filter(|p| p.ends_with("timelake-head")) {
        std::fs::remove_file(head).unwrap();
    }
    assert_eq!(reopen(&dir).table("iot.r").await.unwrap().files().await.unwrap().len(), 2);
    assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
    let t = reopen(&dir).table("iot.r").await.unwrap();
    let (t, _) = t.append(&[rename(batch(T0 + 2 * DAY, 1, 1, 2, |_, _| 3.0))], no_maintenance()).await.unwrap();
    t.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 6);
}

/// Both writers merge a partition of more files than one merge takes in parts, to the same
/// layout, and say there is more to do; the next run merges the parts.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_merge_large_groups_in_parts() {
    use timelake_format::maintain::{MAX_MERGE_INPUTS, maintain};

    let compact_only = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
    let mut layouts = vec![];
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for i in 0..=MAX_MERGE_INPUTS {
            let b = batch(T0 + i64::try_from(i).unwrap(), 1, 1, 2, |_, _| 1.0);
            t = t.append(&[b], no_maintenance()).await.unwrap().0;
        }
        let mut runs = vec![];
        for _ in 0..2 {
            let report = if shared {
                let host = EngineHost::new(&lake);
                let state = TableState::load(&&host, t.location()).await.unwrap();
                maintain(&&host, state, &compact_only).await.unwrap().1
            } else {
                t.maintain(compact_only.clone()).await.unwrap().1
            };
            t = reopen(&dir).table("iot.r").await.unwrap();
            runs.push((report.files_rewritten, report.files_written, report.more_to_compact));
        }
        assert_eq!(t.files().await.unwrap().len(), 1, "shared: {shared}");
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 50);
        layouts.push(runs);
    }
    assert_eq!(layouts[0], [(MAX_MERGE_INPUTS + 1, 2, true), (2, 1, false)]);
    assert_eq!(layouts[0], layouts[1], "the same layout from either writer");

    // The engine stops at max_bytes too.
    let (_dir, lake) = temp_lake();
    let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    for day in 0..2 {
        for i in 0..2 {
            t = t.append(&[batch(T0 + day * DAY + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
    }
    let capped = MaintainOptions { max_bytes: Some(1), ..compact_only };
    let (_, report) = t.maintain(capped).await.unwrap();
    assert_eq!((report.partitions_compacted, report.files_rewritten, report.more_to_compact), (1, 2, true));
}

/// An expiry interrupted after deleting some of an expired snapshot's manifests is finished by
/// the next one, by either writer; a manifest a kept snapshot needs stops it.
#[tokio::test(flavor = "multi_thread")]
async fn expiry_skips_what_an_interrupted_expiry_deleted() {
    use timelake_format::iceberg::read_manifest_list;
    use timelake_format::maintain::maintain;

    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
        o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
        o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..3 {
            t = t.append(&[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        let compact_only = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
        let (t, _) = t.maintain(compact_only).await.unwrap();
        // The first append's manifest: only expired snapshots use it now.
        let first_manifest = |list: String| {
            let storage = lake.storage().clone();
            async move { read_manifest_list(&storage.read(&list).await.unwrap()).unwrap()[0].path.clone() }
        };
        let first = t.metadata().snapshots().min_by_key(|s| s.sequence_number()).unwrap().clone();
        let manifest = first_manifest(first.manifest_list().to_string()).await;
        lake.storage().delete(&manifest).await.unwrap();

        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let report = if shared {
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            maintain(&&host, state, &expire_only).await.unwrap().1
        } else {
            reopen(&dir).table("iot.r").await.unwrap().maintain(expire_only.clone()).await.unwrap().1
        };
        assert_eq!(report.snapshots_expired, 3, "shared: {shared}");
        let t = reopen(&dir).table("iot.r").await.unwrap();
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 6);

        // A kept snapshot's manifest is missing: an error naming it, and nothing expires.
        let (t, _) = t.append(&[batch(T0 + DAY, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
        let current = t.metadata().current_snapshot().unwrap().clone();
        let manifest = first_manifest(current.manifest_list().to_string()).await;
        lake.storage().delete(&manifest).await.unwrap();
        let err = if shared {
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            maintain(&&host, state, &expire_only).await.unwrap_err().to_string()
        } else {
            reopen(&dir).table("iot.r").await.unwrap().maintain(expire_only).await.unwrap_err().to_string()
        };
        assert!(err.contains(&manifest) && err.contains(&current.snapshot_id().to_string()), "{err}");
        assert_eq!(reopen(&dir).table("iot.r").await.unwrap().metadata().snapshots().count(), 2, "shared: {shared}");
    }
}

/// An expiry that keeps losing the race to other writers gives up, as a commit does, and deletes
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn shared_expiry_gives_up_after_max_attempts() {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    for i in 0..3 {
        t = t.append(&[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    }
    timelake::flush().await;
    let before = files_under(dir.path());
    let host = EngineHost::new(&lake);
    host.faults.metadata_put.store(METADATA_ALWAYS_LOSES, Ordering::Relaxed);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    let err = maintain(&&host, state, &expire_only).await.unwrap_err();
    assert!(matches!(err, WriteError::Conflict(ref m) if m.contains("gave up")), "{err}");
    // Only the list of what it would have deleted is new, one for all its attempts.
    let (lists, others): (Vec<_>, Vec<_>) =
        files_under(dir.path()).into_iter().partition(|p| p.to_string_lossy().contains("timelake-expired-"));
    assert_eq!((others, lists.len()), (before, 1));
}

/// Files of a snapshot that `max-snapshots` expired minutes, not hours, after its commit stay for
/// queries that planned against it, until `expired-file-retention` has passed; then the next expiry
/// deletes them, and nothing a kept snapshot uses.
#[tokio::test(flavor = "multi_thread")]
async fn files_of_expired_snapshots_wait_for_running_queries() {
    use timelake_format::layout::{expired_files_due, expired_files_uri};
    use timelake_format::maintain::{ExpiredFiles, maintain};

    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
        o.properties.insert(timelake::property::MAX_SNAPSHOTS.into(), "2".into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..4 {
            t = t.append(&[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        // A query planned now reads these files.
        let planned: Vec<String> =
            t.files().await.unwrap().iter().map(|e| e.data_file.file_path().to_string()).collect();
        let compact = MaintainOptions { expire: false, ..MaintainOptions::default() };
        let (t, _) = t.maintain(compact).await.unwrap();
        let (t, _) = t.append(&[batch(T0 + 9, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;

        let expire = async || {
            let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
            if shared {
                let host = EngineHost::new(&lake);
                let state = TableState::load(&&host, t.location()).await.unwrap();
                maintain(&&host, state, &expire_only).await.unwrap().1
            } else {
                reopen(&dir).table("iot.r").await.unwrap().maintain(expire_only).await.unwrap().1
            }
        };
        let gone = async || {
            let exist = futures::future::try_join_all(planned.iter().map(|f| lake.storage().exists(f))).await.unwrap();
            exist.iter().filter(|e| !**e).count()
        };
        let report = expire().await;
        assert_eq!((report.snapshots_expired, report.objects_deleted), (4, 0), "shared: {shared}, {report:?}");
        assert!(report.objects_waiting >= planned.len(), "shared: {shared}, {report:?}");
        assert_eq!(gone().await, 0, "shared: {shared}");
        assert_eq!(expire().await.objects_deleted, 0, "not yet, shared: {shared}");

        // Their time comes. A live file on the list (which no Timelake puts there) survives too.
        let objects = lake.storage().list(t.location()).await.unwrap();
        let list = objects.iter().find(|o| expired_files_due(&o.uri).is_some()).unwrap().uri.clone();
        let mut waiting = ExpiredFiles::from_json(&list, &lake.storage().read(&list).await.unwrap()).unwrap();
        assert_eq!(waiting.files.len(), report.objects_waiting);
        let live: Vec<String> = t.files().await.unwrap().iter().map(|e| e.data_file.file_path().to_string()).collect();
        waiting.files.extend(live);
        let due = expired_files_uri(t.location(), 1, "u");
        lake.storage().write(&due, waiting.to_json().unwrap().into()).await.unwrap();
        lake.storage().delete(&list).await.unwrap();
        assert_eq!(expire().await.objects_deleted, report.objects_waiting, "shared: {shared}");
        assert_eq!(gone().await, planned.len(), "shared: {shared}");
        assert!(!lake.storage().exists(&due).await.unwrap());
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 10);
    }
}

/// Maintenance from a version whose snapshots another run has expired since, files and all, still
/// deletes the files that are due: what is in use is read from the newest version.
#[tokio::test(flavor = "multi_thread")]
async fn waiting_files_are_deleted_from_a_stale_version() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::{ExpiredFiles, maintain};

    for shared in [false, true] {
        let (_dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
        o.properties.insert(timelake::property::MAX_SNAPSHOTS.into(), "2".into());
        o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..2 {
            t = t.append(&[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        let stale = t.clone();
        let host = EngineHost::new(&lake);
        let stale_state = TableState::load(&&host, t.location()).await.unwrap();
        for i in 2..4 {
            t = t.append(&[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        assert_eq!(t.maintain(expire_only.clone()).await.unwrap().1.snapshots_expired, 2);

        let orphan = format!("{}/data/orphan.parquet", t.location());
        lake.storage().write(&orphan, vec![0u8].into()).await.unwrap();
        let list = ExpiredFiles { delete_after_ms: 1, files: vec![orphan.clone()] };
        let uri = expired_files_uri(t.location(), 1, "u");
        lake.storage().write(&uri, list.to_json().unwrap().into()).await.unwrap();
        let report = if shared {
            maintain(&&host, stale_state, &expire_only).await.unwrap().1
        } else {
            stale.maintain(expire_only).await.unwrap().1
        };
        assert_eq!((report.snapshots_expired, report.objects_deleted), (0, 1), "shared: {shared}, {report:?}");
        assert!(!lake.storage().exists(&orphan).await.unwrap() && !lake.storage().exists(&uri).await.unwrap());
        assert_eq!(scalar_i64(&Session::new(lake), "SELECT count(*) FROM iot.r").await, 8);
    }
}

/// Of the metadata files, expiry deletes only those older than the metadata log of the version it
/// commits, in the engine and the shared writer, and also with a log of one entry: commits rely on
/// the versions in the log having their files (see `pruned_metadata`).
#[tokio::test(flavor = "multi_thread")]
async fn expiry_keeps_every_version_in_the_metadata_log() {
    use timelake_format::maintain::maintain;

    for (shared, log_len) in [(false, 1), (false, 3), (true, 1), (true, 3)] {
        let (dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
        o.properties.insert(timelake::property::MAX_SNAPSHOTS.into(), "1".into());
        o.properties.insert("write.metadata.previous-versions-max".into(), log_len.to_string());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..6 {
            t = t.append(&[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let report = if shared {
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            maintain(&&host, state, &expire_only).await.unwrap().1
        } else {
            t.maintain(expire_only).await.unwrap().1
        };
        assert_eq!(report.snapshots_expired, 5);
        timelake::flush().await;

        let t = reopen(&dir).table("iot.r").await.unwrap();
        let files = files_under(&dir.path().join("iot/r/metadata"));
        let mut left: Vec<u64> = files.iter().filter_map(|p| metadata_version(&p.to_string_lossy())).collect();
        left.sort_unstable();
        let logged = t.metadata().metadata_log().iter().map(|m| metadata_version(&m.metadata_file).unwrap());
        let logged: Vec<u64> = logged.collect();
        assert_eq!(logged.len(), log_len, "shared: {shared}");
        assert!(logged.iter().all(|v| left.contains(v)), "shared: {shared}, log: {logged:?}, left: {left:?}");
        // The one before the log stays too, and nothing older.
        assert_eq!(left, (logged[0] - 1..=t.version()).collect::<Vec<_>>(), "shared: {shared}");
    }
}

/// Options of a table that keeps `max_snapshots` snapshots when expiry runs, and the files of the
/// others for `expired_file_retention`.
fn expiring(max_snapshots: usize, expired_file_retention: &str) -> timelake::TableOptions {
    let mut o = opts();
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    o.properties.insert(timelake::property::MAX_SNAPSHOTS.into(), max_snapshots.to_string());
    o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), expired_file_retention.into());
    o
}

/// Runs expiry on `iot.r` as another process would, by the shared writer or the engine.
async fn expire(dir: &tempfile::TempDir, shared: bool) -> Result<MaintainReport, String> {
    let lake = reopen(dir);
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    let table = lake.table("iot.r").await.map_err(|e| e.to_string())?;
    let report = if shared {
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, table.location()).await.map_err(|e| e.to_string())?;
        timelake_format::maintain::maintain(&&host, state, &expire_only).await.map_err(|e| e.to_string())?.1
    } else {
        table.maintain(expire_only).await.map_err(|e| e.to_string())?.1
    };
    timelake::flush().await;
    Ok(report)
}

/// Lets the time of every list of expired files come.
async fn make_lists_due(lake: &Lake, location: &str) {
    use timelake_format::layout::{expired_files_due, expired_files_uri};

    for (i, o) in lake.storage().list(location).await.unwrap().iter().enumerate() {
        if expired_files_due(&o.uri).is_some_and(|due| due > 1000) {
            let list = lake.storage().read(&o.uri).await.unwrap();
            lake.storage().write(&expired_files_uri(location, 1, format!("due-{i}")), list).await.unwrap();
            lake.storage().delete(&o.uri).await.unwrap();
        }
    }
}

/// Every object the current snapshot of `t` uses.
async fn used_by(t: &timelake::Table) -> Vec<String> {
    let mut used = vec![t.current_snapshot().unwrap().manifest_list().to_string()];
    used.extend(t.manifests().await.unwrap().iter().map(|m| m.manifest_path.clone()));
    used.extend(t.files().await.unwrap().iter().map(|e| e.data_file.file_path().to_string()));
    used.extend(t.last_value_index());
    used
}

/// The objects of `iot.r`, a table with one snapshot, that nothing uses: neither that snapshot nor a
/// reader looking for the newest version.
async fn leftovers(dir: &tempfile::TempDir) -> Vec<String> {
    let lake = reopen(dir);
    let t = lake.table("iot.r").await.unwrap();
    assert_eq!(t.metadata().snapshots().len(), 1);
    let used = used_by(&t).await;
    let objects = lake.storage().list(t.location()).await.unwrap().into_iter().map(|o| o.uri);
    let known = |uri: &String| {
        metadata_version(uri).is_some() || uri.ends_with("/version-hint.text") || uri.ends_with("/timelake-head")
    };
    objects.filter(|uri| !known(uri) && !used.contains(uri)).collect()
}

/// Commits a version of `iot.r` in which the first `n` snapshots were made two hours earlier.
fn age_snapshots(dir: &tempfile::TempDir, n: usize) {
    edit_metadata(dir, |metadata| {
        let log = metadata["snapshot-log"].as_array().unwrap();
        let first: Vec<i64> = log[..n].iter().map(|entry| entry["snapshot-id"].as_i64().unwrap()).collect();
        for list in ["snapshots", "snapshot-log"] {
            for entry in metadata[list].as_array_mut().unwrap() {
                if first.contains(&entry["snapshot-id"].as_i64().unwrap()) {
                    entry["timestamp-ms"] = (entry["timestamp-ms"].as_i64().unwrap() - 2 * 3_600_000).into();
                }
            }
        }
    });
}

/// Appends to `iot.r` until expiry has deleted the versions after the table's first append, all but
/// its newest snapshot, and nothing the newest version uses. Returns the table as that first append
/// left it, for the engine and the shared writer: what a writer that was idle since still has.
async fn leave_a_writer_behind(
    dir: &tempfile::TempDir,
    lake: &Lake,
    expired_file_retention: &str,
) -> (timelake::Table, TableState) {
    let mut o = opts();
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    o.properties.insert(timelake::property::MAX_SNAPSHOTS.into(), "2".into());
    o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), expired_file_retention.into());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    let (idle, _) = t.append(&[batch(T0, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    let state = TableState::load(&&EngineHost::new(lake), idle.location()).await.unwrap();
    let mut busy = reopen(dir).table("iot.r").await.unwrap();
    for i in 0..30 {
        busy = busy.append(&[batch(T0 + DAY + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    }
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    busy.maintain(expire_only).await.unwrap();
    timelake::flush().await;
    let next = timelake_format::layout::metadata_uri(idle.location(), idle.version() + 1);
    assert!(!lake.storage().exists(&next).await.unwrap(), "expiry deleted the version after the idle writer's");
    (idle, state)
}

/// A writer left behind by expiry can commit where a version was deleted, on a branch of versions
/// nobody else reads (#256). Nothing the newest version uses is deleted: not by that writer's
/// maintenance, also when the table moves on between its first look at the versions and its commit,
/// nor by a later run that works through the lists it wrote.
#[tokio::test(flavor = "multi_thread")]
async fn an_outdated_writer_deletes_no_file_in_use() {
    use timelake_format::maintain::maintain;

    for (shared, retention) in [(false, "off"), (false, "1h"), (true, "off"), (true, "1h")] {
        let (dir, lake) = temp_lake();
        let (mut table, mut state) = leave_a_writer_behind(&dir, &lake, retention).await;
        // It replaces the file of the first append, and commits often enough that only expired
        // snapshots of its branch use that file. Its commits may be refused: then there is nothing
        // it could delete.
        let host = EngineHost::new(&lake);
        let compact_only = MaintainOptions { expire: false, ..MaintainOptions::default() };
        for i in 1..6 {
            let rows = [batch(T0 + i, 1, 1, 1, |_, _| 2.0)];
            if shared {
                if let Ok((next, _)) = append(&&host, state.clone(), &rows, &shared_no_maintenance()).await {
                    state = next;
                }
                if i == 3
                    && let Ok((next, _)) = maintain(&&host, state.clone(), &compact_only).await
                {
                    state = next;
                }
            } else {
                if let Ok((next, _)) = table.append(&rows, no_maintenance()).await {
                    table = next;
                }
                if i == 3
                    && let Ok((next, _)) = table.maintain(compact_only.clone()).await
                {
                    table = next;
                }
            }
        }
        if shared {
            host.faults.listings.lock().unwrap().push_back(state.version);
            let _ = maintain(&&host, state, &MaintainOptions { compact: false, ..MaintainOptions::default() }).await;
        } else {
            let _ = table.maintain(MaintainOptions { compact: false, ..MaintainOptions::default() }).await;
        }
        timelake::flush().await;

        // The time of every list comes, and another process works through them.
        make_lists_due(&lake, table.location()).await;
        expire(&dir, false).await.unwrap();
        let s = Session::new(reopen(&dir));
        let count = "SELECT count(*) FROM iot.r WHERE value = 1";
        assert_eq!(scalar_i64(&s, count).await, 31, "shared: {shared}, expired-file-retention: {retention}");
    }
}

/// A due list that names files still in use, as an outdated writer's does: those the newest version
/// or a tag uses are kept and reported, the others deleted, and the list with them. Also when the
/// run starts from an outdated version, which doesn't have those files.
#[tokio::test(flavor = "multi_thread")]
async fn files_in_use_on_a_due_list_are_kept_and_reported() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::{ExpiredFiles, maintain};

    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let (outdated, state) = leave_a_writer_behind(&dir, &lake, "1h").await;
        // The newest snapshot is tagged, and its files then replaced in the current one.
        let tagged = reopen(&dir).table("iot.r").await.unwrap();
        let mut in_use = used_by(&tagged).await;
        tag(&dir, tagged.metadata().current_snapshot_id().unwrap(), "audit");
        let current = reopen(&dir).table("iot.r").await.unwrap();
        let compact = MaintainOptions { expire: false, ..MaintainOptions::default() };
        let (current, _) = current.maintain(compact).await.unwrap();
        timelake::flush().await;
        in_use.extend(used_by(&current).await);
        in_use.sort_unstable();
        in_use.dedup();

        let unused = format!("{}/data/unused%20file.parquet", current.location());
        lake.storage().write(&unused, vec![0u8].into()).await.unwrap();
        let list = ExpiredFiles { delete_after_ms: 1, files: [in_use.clone(), vec![unused.clone()]].concat() };
        let uri = expired_files_uri(current.location(), 1, "u");
        lake.storage().write(&uri, list.to_json().unwrap().into()).await.unwrap();

        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let report = if shared {
            maintain(&&EngineHost::new(&lake), state, &expire_only).await.unwrap().1
        } else {
            outdated.maintain(expire_only).await.unwrap().1
        };
        for file in &in_use {
            assert!(lake.storage().exists(file).await.unwrap(), "{file} is gone, shared: {shared}");
        }
        assert_eq!(report.objects_kept, in_use.len(), "shared: {shared}, {report:?}");
        assert!(!lake.storage().exists(&unused).await.unwrap(), "shared: {shared}");
        assert!(!lake.storage().exists(&uri).await.unwrap(), "shared: {shared}");
        let count = "SELECT count(*) FROM iot.r";
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), count).await, 31);
        // A rollback can go to any snapshot the metadata has, so all their files had to stay.
        let after = reopen(&dir).table("iot.r").await.unwrap();
        let kept: Vec<i64> = after.metadata().snapshots().map(|s| s.snapshot_id()).collect();
        for &snapshot in &kept {
            after.rollback(snapshot).await.unwrap();
            timelake::flush().await;
            assert_eq!(scalar_i64(&Session::new(reopen(&dir)), count).await, 31);
        }
        // To the one this run expired it can't, not even from the version before, which has it.
        let expired = current.metadata().snapshots().map(|s| s.snapshot_id()).find(|id| !kept.contains(id));
        let expired = expired.expect("the run expired a snapshot");
        let error = current.rollback(expired).await.err().map(|e| e.to_string());
        assert!(error.as_ref().is_some_and(|e| e.contains("snapshot")), "shared: {shared}, {error:?}");
    }
}

/// Without knowing what the newest version uses, a run deletes nothing and fails: when a manifest
/// list of it can't be read, and when the listing doesn't show the version the run has.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_deleted_when_what_is_in_use_is_unknown() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::{ExpiredFiles, maintain};

    for (shared, versions_missing) in [(false, false), (false, true), (true, false), (true, true)] {
        let (dir, lake) = temp_lake();
        leave_a_writer_behind(&dir, &lake, "1h").await;
        let current = reopen(&dir).table("iot.r").await.unwrap();
        let location = current.location();
        let state = TableState::load(&&EngineHost::new(&lake), location).await.unwrap();
        let unused = format!("{location}/data/unused.parquet");
        lake.storage().write(&unused, vec![0u8].into()).await.unwrap();
        let list = ExpiredFiles { delete_after_ms: 1, files: vec![unused.clone()] };
        let uri = expired_files_uri(location, 1, "u");
        lake.storage().write(&uri, list.to_json().unwrap().into()).await.unwrap();
        if versions_missing {
            let objects = lake.storage().list(location).await.unwrap().into_iter().map(|o| o.uri);
            lake.storage().delete_many(objects.filter(|o| metadata_version(o).is_some()).collect()).await.unwrap();
        } else {
            let manifests = current.current_snapshot().unwrap().manifest_list().to_string();
            lake.storage().delete(&manifests).await.unwrap();
        }
        let before = files_under(dir.path());

        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let error = if shared {
            maintain(&&EngineHost::new(&lake), state, &expire_only).await.err().map(|e| e.to_string())
        } else {
            current.maintain(expire_only).await.err().map(|e| e.to_string())
        };
        let expected = if versions_missing { "newest version" } else { "expiry deletes nothing" };
        assert!(error.as_ref().is_some_and(|e| e.contains(expected)), "shared: {shared}, {error:?}");
        assert_eq!(files_under(dir.path()), before, "shared: {shared}");
    }
}

/// An expiry whose check fails after its commit deletes nothing. What it would have deleted is on a
/// list, which a later run works through.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_that_cannot_check_leaves_its_files_to_the_next() {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    o.properties.insert(timelake::property::MAX_SNAPSHOTS.into(), "1".into());
    o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
    let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    for i in 0..3 {
        t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    }
    let files = t.files().await.unwrap();
    let replaced: Vec<String> = files.iter().map(|e| e.data_file.file_path().to_string()).collect();
    t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
    timelake::flush().await;

    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    // The listing the run starts with is right, the one after its commit isn't.
    host.faults.listings.lock().unwrap().extend([u64::MAX, 1]);
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    let error = maintain(&&host, state, &expire_only).await.err().map(|e| e.to_string());
    assert!(error.as_ref().is_some_and(|e| e.contains("newest version")), "{error:?}");
    for file in &replaced {
        assert!(lake.storage().exists(file).await.unwrap(), "{file} is gone");
    }

    let t = reopen(&dir).table("iot.r").await.unwrap();
    assert_eq!(t.metadata().snapshots().len(), 1, "the expiry was committed");
    make_lists_due(&lake, t.location()).await;
    let (_, report) = t.maintain(expire_only).await.unwrap();
    assert!(report.objects_deleted >= replaced.len() && report.objects_kept == 0, "{report:?}");
    for file in &replaced {
        assert!(!lake.storage().exists(file).await.unwrap(), "{file} is still there");
    }
    assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 3);
}

/// A list that can't be processed doesn't stop the others, nor the metadata files from being pruned:
/// one that is cut off, and one with a file that can't be deleted. Files in another store are left
/// out and counted. The run still fails, so that somebody looks at the lists that stay.
#[tokio::test(flavor = "multi_thread")]
async fn one_bad_list_does_not_stop_the_others() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::ExpiredFiles;

    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let mut o = expiring(1, "off");
        o.properties.insert("write.metadata.previous-versions-max".into(), "1".into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..5 {
            t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        let storage = lake.storage();
        let unused = |name: &str| format!("{}/data/{name}.parquet", t.location());
        for name in ["a", "b", "c", "directory.parquet/file"] {
            storage.write(&unused(name), vec![0u8].into()).await.unwrap();
        }
        // Deleting a directory as a file is an error on every system.
        let outside = "s3://elsewhere/data/x.parquet".to_string();
        let lists = [vec![outside, unused("a")], vec![], vec![unused("directory"), unused("b")], vec![unused("c")]];
        let uri = |i: usize| expired_files_uri(t.location(), 1, i);
        for (i, files) in lists.into_iter().enumerate() {
            let list = ExpiredFiles { delete_after_ms: 1, files }.to_json().unwrap();
            storage
                .write(&uri(i), if i == 1 { b"{\"delete-after-ms\":1,".to_vec() } else { list }.into())
                .await
                .unwrap();
        }
        let versions = |dir: &tempfile::TempDir| {
            files_under(dir.path()).iter().filter(|p| p.to_string_lossy().ends_with(".metadata.json")).count()
        };
        let before = versions(&dir);

        let error = expire(&dir, shared).await.unwrap_err();
        // The run starts at a random list, so either bad one can come first.
        let named = error.contains(&uri(1)) || error.contains("directory.parquet");
        assert!(named, "what the first bad list failed on, shared: {shared}, {error}");
        for name in ["a", "b", "c"] {
            assert!(!storage.exists(&unused(name)).await.unwrap(), "{name}, shared: {shared}");
        }
        let mut left = vec![];
        for i in 0..4 {
            left.push(storage.exists(&uri(i)).await.unwrap());
        }
        assert_eq!(left, [false, true, true, false], "shared: {shared}");
        assert!(versions(&dir) < before, "old metadata files are deleted, shared: {shared}");

        // Without the bad ones, the run counts what it left out.
        for i in [1, 2] {
            storage.delete(&uri(i)).await.unwrap();
        }
        let files = vec!["s3://elsewhere/data/x.parquet".into(), "s3://elsewhere/data/y.parquet".into()];
        let list = ExpiredFiles { delete_after_ms: 1, files }.to_json().unwrap();
        storage.write(&uri(4), list.into()).await.unwrap();
        let report = expire(&dir, shared).await.unwrap();
        assert_eq!((report.objects_outside, report.objects_deleted), (2, 0), "shared: {shared}, {report:?}");
        assert!(!storage.exists(&uri(4)).await.unwrap(), "shared: {shared}");
    }
}

/// A file another engine added from another store is counted and left alone when its snapshot
/// expires, and is on no list.
#[tokio::test(flavor = "multi_thread")]
async fn files_outside_the_store_expire_with_their_snapshot() {
    use timelake_format::append::write_files;
    use timelake_format::commit::{Change, commit};

    for (shared, retention) in [(false, "off"), (false, "1h"), (true, "off"), (true, "1h")] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), expiring(1, retention)).await.unwrap();
        let (t, _) = t.append(&[batch(T0, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;
        let first = t.metadata().current_snapshot_id().unwrap();
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let (day, rows) = aligned(&state, vec![batch(T0 + 1, 1, 1, 2, |_, _| 1.0)]);
        let mut files = write_files(&&host, &state, day, &rows).await.unwrap();
        let (mut file, _) = files.remove(0);
        lake.storage().delete(&file.path).await.unwrap();
        file.path = "s3://elsewhere/data/x.parquet".into();
        let added = Change::Append { files: vec![file], latest: None };
        commit(&&host, state, &added, &std::collections::HashMap::<String, String>::new()).await.unwrap();
        let t = reopen(&dir).table("iot.r").await.unwrap().rollback(first).await.unwrap();
        t.append(&[batch(T0 + 2, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;

        let report = expire(&dir, shared).await.unwrap();
        assert_eq!((report.snapshots_expired, report.objects_outside), (2, 1), "shared: {shared}, {report:?}");
        make_lists_due(&lake, t.location()).await;
        let report = expire(&dir, shared).await.unwrap();
        assert_eq!(report.objects_outside, 0, "shared: {shared}, {report:?}");
        assert_eq!(leftovers(&dir).await, Vec::<String>::new(), "shared: {shared}, {retention}");
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
    }
}

/// A rollback leaves snapshots behind that were current until then. Their files wait from that
/// moment, and what the snapshot rolled back to uses stays.
#[tokio::test(flavor = "multi_thread")]
async fn files_of_snapshots_a_rollback_left_wait_too() {
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let mut t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
        let mut snapshots = vec![];
        for i in 0..3 {
            t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
            snapshots.push(t.metadata().current_snapshot_id().unwrap());
        }
        timelake::flush().await;
        let left = t.files().await.unwrap();
        // All of them old, but the last was current until the rollback just now.
        age_snapshots(&dir, 3);
        let t = reopen(&dir).table("iot.r").await.unwrap().rollback(snapshots[0]).await.unwrap();
        let (t, _) = t.append(&[batch(T0 + 9, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;
        let used = used_by(&t).await;

        let report = expire(&dir, shared).await.unwrap();
        assert_eq!(report.snapshots_expired, 3, "shared: {shared}, {report:?}");
        assert!(report.objects_waiting > 0, "shared: {shared}, {report:?}");
        for file in left.iter().map(|e| e.data_file.file_path()) {
            assert!(lake.storage().exists(file).await.unwrap(), "{file}, shared: {shared}");
        }
        make_lists_due(&lake, t.location()).await;
        assert!(expire(&dir, shared).await.unwrap().objects_deleted > 0);
        assert_eq!(leftovers(&dir).await, Vec::<String>::new(), "shared: {shared}");
        for file in &used {
            assert!(lake.storage().exists(file).await.unwrap(), "{file}, shared: {shared}");
        }
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 2);
    }
}

/// Copies the files under `from` to `to`, which then has nothing else.
fn restore(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(to).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() { std::fs::remove_dir_all(path).unwrap() } else { std::fs::remove_file(path).unwrap() }
    }
    for file in files_under(from) {
        let copy = to.join(file.strip_prefix(from).unwrap());
        std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
        std::fs::copy(&file, copy).unwrap();
    }
}

/// An expiry can fail, or be cut short, at any operation, also when the operation took effect and
/// only its answer was lost (an unknown commit among them). What the table uses stays, and later
/// runs delete everything else. The files of some snapshots are due in that run, those of others
/// wait. The engine's own test is next to its code.
#[test]
fn a_shared_expiry_cut_short_anywhere_leaves_nothing_behind() {
    // Each on a thread of its own: compaction's futures aren't `Send`.
    std::thread::scope(|scope| {
        for (takes_effect, stays_down) in [(false, false), (true, false), (false, true), (true, true)] {
            scope.spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build();
                runtime.unwrap().block_on(cut_expiry_short(takes_effect, stays_down));
            });
        }
    });
}

/// Runs an expiry by the shared writer again and again, each time failing the next operation.
async fn cut_expiry_short(takes_effect: bool, stays_down: bool) {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let mut t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
    for i in 0..4 {
        t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        if i == 1 {
            t = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap().0;
        }
    }
    timelake::flush().await;
    age_snapshots(&dir, 3);
    let saved = tempfile::tempdir().unwrap();
    restore(dir.path(), saved.path());
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    for n in 1.. {
        let case = format!("operation {n}, takes effect: {takes_effect}, stays down: {stays_down}");
        restore(saved.path(), dir.path());
        let lake = reopen(&dir);
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let used = used_by(&lake.table("iot.r").await.unwrap()).await;
        host.faults.operations.store(0, Ordering::Relaxed);
        host.faults.fail_operation.store(n, Ordering::Relaxed);
        host.faults.takes_effect.store(takes_effect, Ordering::Relaxed);
        host.faults.stays_down.store(stays_down, Ordering::Relaxed);
        let result = maintain(&&host, state, &expire_only).await;
        for file in &used {
            assert!(lake.storage().exists(file).await.unwrap(), "{file}, {case}");
        }
        if host.faults.operations.load(Ordering::Relaxed) < n {
            let report = result.unwrap().1;
            assert!(report.objects_deleted > 0 && report.objects_waiting > 0, "due and waiting: {report:?}");
            assert!(n > 15, "{n} operations");
            break;
        }
        // One to commit if that failed, one for its lists.
        for _ in 0..2 {
            make_lists_due(&lake, t.location()).await;
            expire(&dir, true).await.unwrap_or_else(|e| panic!("{case}: {e}"));
        }
        assert_eq!(leftovers(&dir).await, Vec::<String>::new(), "{case}");
        for file in &used {
            assert!(lake.storage().exists(file).await.unwrap(), "{file}, {case}");
        }
    }
    assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
}

/// The first listing after which a version's snapshots turn out to be gone isn't the end: another
/// run expired them, and a newer version doesn't have them. But a run doesn't look for ever.
#[tokio::test(flavor = "multi_thread")]
async fn the_check_looks_again_when_the_newest_version_moved_on() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::{ExpiredFiles, maintain};

    for (outdated_listings, deletes) in [(vec![6], true), ((6..16).collect::<Vec<u64>>(), false)] {
        let (dir, lake) = temp_lake();
        let mut t = lake.create_table("iot.r", &schema(), expiring(20, "off")).await.unwrap();
        for i in 0..17 {
            t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        t.set_properties(&[(timelake::property::MAX_SNAPSHOTS, Some("1"))]).await.unwrap();
        timelake::flush().await;
        expire(&dir, false).await.unwrap();
        let unused = format!("{}/data/unused.parquet", t.location());
        lake.storage().write(&unused, vec![0u8].into()).await.unwrap();
        let list = ExpiredFiles { delete_after_ms: 1, files: vec![unused.clone()] };
        lake.storage().write(&expired_files_uri(t.location(), 1, "u"), list.to_json().unwrap().into()).await.unwrap();

        // The run starts from version 6, which has no snapshot to expire, and finds that version and
        // later ones again, whose snapshots are gone.
        let host = EngineHost::new(&lake);
        let state = TableState::load_version(&&host, t.location(), 6).await.unwrap();
        host.faults.listings.lock().unwrap().extend([6].into_iter().chain(outdated_listings));
        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let result = maintain(&&host, state, &expire_only).await;
        assert_eq!(result.is_ok(), deletes, "{:?}", result.err());
        assert_eq!(lake.storage().exists(&unused).await.unwrap(), !deletes);
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 17);
    }
}

/// Another writer compacts and expires between a run's publishing and its check, and leaves the
/// files it replaced on a due list. The version the run published still uses them, so they stay, and
/// so does the list, which may be the only thing that knows them: the next run deletes both. What
/// the run has read of the table isn't read again, neither after a lost race nor for the check.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_stays_while_the_version_just_published_uses_its_files() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::{ExpiredFiles, maintain};

    let (dir, lake) = temp_lake();
    let mut t = lake.create_table("iot.r", &schema(), expiring(1, "off")).await.unwrap();
    for i in 0..4 {
        t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    }
    timelake::flush().await;
    let replaced: Vec<String> = t.files().await.unwrap().iter().map(|e| e.data_file.file_path().to_string()).collect();
    let list = expired_files_uri(t.location(), 1, "u");
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let (other, files, uri) = (reopen(&dir), replaced.clone(), list.clone());
    *host.faults.after_publish.lock().unwrap() = Some(Box::pin(async move {
        let mut contents = vec![];
        for file in &files {
            contents.push(other.storage().read(file).await.unwrap());
        }
        other.table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
        timelake::flush().await;
        // As if that run had been cut short before deleting them.
        for (file, bytes) in files.iter().zip(contents) {
            other.storage().write(file, bytes).await.unwrap();
        }
        let list = ExpiredFiles { delete_after_ms: 1, files };
        other.storage().write(&uri, list.to_json().unwrap().into()).await.unwrap();
    }));
    host.faults.metadata_put.store(METADATA_LOSES_ONCE, Ordering::Relaxed);
    host.faults.read.lock().unwrap().clear();
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    let (published, report) = maintain(&&host, state, &expire_only).await.unwrap();
    assert_eq!((report.snapshots_expired, report.objects_kept), (3, replaced.len()), "{report:?}");
    assert!(reopen(&dir).table("iot.r").await.unwrap().version() > published.version, "the other writer committed");
    for uri in replaced.iter().chain([&list]) {
        assert!(lake.storage().exists(uri).await.unwrap(), "{uri}");
    }
    let mut read = host.faults.read.lock().unwrap().clone();
    read.retain(|uri| Path::new(uri).extension().is_some_and(|e| e == "avro"));
    let reads = read.len();
    read.sort_unstable();
    read.dedup();
    assert_eq!(reads, read.len(), "a manifest list or manifest was read twice");

    expire(&dir, true).await.unwrap();
    for uri in replaced.iter().chain([&list]) {
        assert!(!lake.storage().exists(uri).await.unwrap(), "{uri}");
    }
    assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
}

/// The lists of expired files in the table at `location`.
async fn lists(lake: &Lake, location: &str) -> Vec<String> {
    let objects = lake.storage().list(location).await.unwrap().into_iter().map(|o| o.uri);
    objects.filter(|uri| timelake_format::layout::expired_files_due(uri).is_some()).collect()
}

/// Of two expiries that find the same snapshots, one publishes. The other leaves nothing: its lists
/// go, and the winner's stay until their files are due, whichever writer it is.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_that_loses_the_race_takes_its_lists_back() {
    use timelake_format::maintain::maintain;

    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let mut t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
        for i in 0..3 {
            t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        // One snapshot's files are due at once, the others' wait.
        age_snapshots(&dir, 2);
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let (dir, winner) = (Arc::new(dir), Arc::new(Mutex::new(None)));
        let (at, won) = (Arc::clone(&dir), Arc::clone(&winner));
        host.faults.before_publish.lock().unwrap().push_back(Box::pin(async move {
            // On a thread of its own: the shared writer's futures stay on theirs.
            let run = move || tokio::runtime::Handle::current().block_on(expire(&at, shared));
            *won.lock().unwrap() = Some(tokio::task::spawn_blocking(run).await.unwrap().unwrap());
        }));
        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let (_, lost) = maintain(&&host, state, &expire_only).await.unwrap();
        let won = winner.lock().unwrap().take().unwrap();
        assert!(won.snapshots_expired == 2 && won.objects_deleted > 0 && won.objects_waiting > 0, "{won:?}");
        assert_eq!((lost.snapshots_expired, lost.objects_deleted, lost.objects_waiting), (0, 0, 0), "{lost:?}");
        assert_eq!(lists(&lake, t.location()).await.len(), 1, "the winner's, shared: {shared}");
        make_lists_due(&lake, t.location()).await;
        let last = expire(&dir, !shared).await.unwrap();
        assert_eq!(last.objects_deleted, won.objects_waiting, "shared: {shared}, {last:?}");
        assert_eq!(leftovers(&dir).await, Vec::<String>::new(), "shared: {shared}");
    }
}

/// On a busy table an expiry starts over again and again. It expires what its first attempt found,
/// and writes one list for it, not one for each attempt.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_that_starts_over_lists_its_files_once() {
    use timelake_format::maintain::maintain;
    use timelake_format::metadata::TimelakeMetadata;

    let (dir, lake) = temp_lake();
    let mut t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
    for i in 0..3 {
        t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    }
    timelake::flush().await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    for i in 10..13 {
        let other = reopen(&dir);
        host.faults.before_publish.lock().unwrap().push_back(Box::pin(async move {
            let t = other.table("iot.r").await.unwrap();
            t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
            timelake::flush().await;
        }));
    }
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    let (published, report) = maintain(&&host, state, &expire_only).await.unwrap();
    assert_eq!(report.snapshots_expired, 2, "those of the first attempt: {report:?}");
    assert_eq!(published.metadata.snapshot_list().len(), 4, "the others are for the next expiry");
    assert_eq!(lists(&lake, t.location()).await.len(), 1);
}

/// An expiry that wrote its lists and then failed to publish leaves files in use on them. After a
/// rollback to one of those snapshots they still are, and stay when the lists are due.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_to_a_snapshot_on_a_list_keeps_its_files() {
    use timelake_format::maintain::maintain;

    // To the oldest snapshot, whose files are due at once, and to the one after it.
    for (shared, target) in [(false, 0), (false, 1), (true, 0), (true, 1)] {
        let (dir, lake) = temp_lake();
        let mut t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
        let mut snapshots = vec![];
        for i in 0..4 {
            t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
            snapshots.push(t.metadata().current_snapshot_id().unwrap());
        }
        timelake::flush().await;
        age_snapshots(&dir, 2);
        let host = EngineHost::new(&lake);
        host.faults.metadata_put.store(METADATA_FAILS, Ordering::Relaxed);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        maintain(&&host, state, &expire_only).await.unwrap_err();
        assert_eq!(lists(&lake, t.location()).await.len(), 2, "due and waiting");

        let back = reopen(&dir).table("iot.r").await.unwrap().rollback(snapshots[target]).await.unwrap();
        timelake::flush().await;
        make_lists_due(&lake, t.location()).await;
        let report = expire(&dir, shared).await.unwrap();
        assert!(report.objects_kept > 0, "shared: {shared}, to {target}, {report:?}");
        for uri in used_by(&back).await {
            assert!(lake.storage().exists(&uri).await.unwrap(), "shared: {shared}, to {target}, {uri}");
        }
        let rows = i64::try_from(target).unwrap() + 1;
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, rows);

        // Once the table goes on without them, they go too.
        let t = reopen(&dir).table("iot.r").await.unwrap();
        t.append(&[batch(T0 + 9, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;
        expire(&dir, shared).await.unwrap();
        make_lists_due(&lake, t.location()).await;
        expire(&dir, !shared).await.unwrap();
        assert_eq!(leftovers(&dir).await, Vec::<String>::new(), "shared: {shared}, to {target}");
        assert_eq!(scalar_i64(&Session::new(reopen(&dir)), "SELECT count(*) FROM iot.r").await, rows + 1);
    }
}

/// A writer that may not delete tries a few lists, not all there are, and not the same ones each
/// time.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_stops_after_a_few_lists_it_cannot_delete() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::{ExpiredFiles, MAX_FAILED_LISTS, maintain};

    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
    let (t, _) = t.append(&[batch(T0, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    for i in 0..30 {
        let files = vec![format!("{}/data/unused-{i}.parquet", t.location())];
        let list = ExpiredFiles { delete_after_ms: 1, files }.to_json().unwrap();
        lake.storage().write(&expired_files_uri(t.location(), 1, i), list.into()).await.unwrap();
    }
    let host = EngineHost::new(&lake);
    host.faults.refuse_deletes.store(true, Ordering::Relaxed);
    let mut tried = std::collections::HashSet::new();
    for run in 1..=10 {
        host.faults.read.lock().unwrap().clear();
        let state = TableState::load(&&host, t.location()).await.unwrap();
        maintain(&&host, state, &MaintainOptions::default()).await.unwrap_err();
        assert_eq!(host.faults.refused_deletes.load(Ordering::Relaxed), run * MAX_FAILED_LISTS);
        let read = host.faults.read.lock().unwrap().clone();
        tried.extend(read.into_iter().filter(|uri| timelake_format::layout::expired_files_due(uri).is_some()));
    }
    assert!(tried.len() > MAX_FAILED_LISTS, "{tried:?}");
}
