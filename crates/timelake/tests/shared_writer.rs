//! The shared write path (`timelake_format::{append, commit}`, which the WASM writer uses) and the
//! engine write the same table in turn: each reads what the other committed, the engine queries
//! rows the shared writer appended (with dedup, the last-value index and the head), and compacts
//! them.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
use bytes::Bytes;
use common::{
    Change, DAY, T0, batch, change_fields, files_under, no_maintenance, opts, rows, scalar_i64, schema, temp_lake,
};
use futures::FutureExt;
use futures::future::BoxFuture;
use lakekit_core::{SeededRng, StoreError};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::json;
use timelake::storage::Storage;
use timelake::{AppendOptions, Lake, MaintainOptions, MaintainReport, Session, Table};
use timelake_format::append::{AppendOptions as SharedAppend, append};
use timelake_format::error::WriteError;
use timelake_format::head::built_in;
use timelake_format::head::content::{Contents, HeadBuilder};
use timelake_format::layout::{head_uri, metadata_uri};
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
    /// What others do before the next metadata PUT takes effect (once).
    before_metadata_put: Meanwhile,
    /// What others do once the next metadata PUT has landed, before it answers (once).
    after_metadata_put: Meanwhile,
    /// What others do before the next listing (once).
    before_listing: Meanwhile,
    /// What the next listings leave out (URIs with this part), and how many of them.
    hidden: Mutex<Option<(usize, &'static str)>>,
    /// What others do before the next GET of a URI with this end (once).
    before_get: Mutex<Option<(&'static str, BoxFuture<'static, ()>)>>,
}

/// Work of other writers that a test runs between two steps of a commit.
#[derive(Default)]
struct Meanwhile(Mutex<Option<BoxFuture<'static, ()>>>);

impl Meanwhile {
    fn set(&self, work: impl Future<Output = ()> + Send + 'static) {
        *self.0.lock().unwrap() = Some(work.boxed());
    }

    async fn run(&self) {
        let work = self.0.lock().unwrap().take();
        if let Some(work) = work {
            work.await;
        }
    }
}

/// The metadata PUT lands, then reports "already exists" (a retry after a try that landed).
const METADATA_LANDS_THEN_LOSES: usize = 1;
/// The metadata PUT lands, then fails (a timeout).
const METADATA_LANDS_THEN_FAILS: usize = 2;
/// The metadata PUT fails without landing.
const METADATA_FAILS: usize = 3;
/// Every metadata PUT finds another writer's version there (until healed).
const METADATA_ALWAYS_LOSES: usize = 4;

type StoreResult<T> = Result<T, StoreError>;

impl Faults {
    fn hide(&self, listings: usize, part: &'static str) {
        *self.hidden.lock().unwrap() = Some((listings, part));
    }

    fn before_get(&self, end: &'static str, work: impl Future<Output = ()> + Send + 'static) {
        *self.before_get.lock().unwrap() = Some((end, work.boxed()));
    }

    async fn get(&self, uri: &str) {
        let work = self.before_get.lock().unwrap().take_if(|(end, _)| uri.ends_with(*end));
        if let Some((_, work)) = work {
            work.await;
        }
    }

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

impl Store for &EngineHost {
    type Upload = BufferedUpload<'static>;

    async fn get(&self, uri: &str) -> StoreResult<Option<Vec<u8>>> {
        self.faults.get(uri).await;
        Ok(self.storage.read_opt(uri).await.map_err(|e| err(&e))?.map(|b| b.to_vec()))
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
        self.storage.write(uri, Bytes::from(bytes)).await.map_err(|e| err(&e))
    }

    async fn put_if_absent(&self, uri: &str, bytes: Vec<u8>) -> StoreResult<bool> {
        self.faults.before_metadata_put.run().await;
        let fault =
            if uri.ends_with(".metadata.json") { self.faults.metadata_put.swap(0, Ordering::Relaxed) } else { 0 };
        match fault {
            METADATA_FAILS => return Err(StoreError::Store(format!("injected failure writing {uri}"))),
            METADATA_ALWAYS_LOSES => {
                self.faults.metadata_put.store(fault, Ordering::Relaxed);
                return Ok(false);
            }
            _ => {}
        }
        let written = self.storage.write_if_absent(uri, Bytes::from(bytes)).await.map_err(|e| err(&e))?;
        self.faults.after_metadata_put.run().await;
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
        self.faults.before_listing.run().await;
        let dir = &prefix[..prefix.rfind('/').unwrap()];
        let listed = self.storage.list(dir).await.map_err(|e| err(&e))?;
        let hidden = {
            let mut next = self.faults.hidden.lock().unwrap();
            let hidden = next.take();
            *next = hidden.and_then(|(listings, part)| (listings > 1).then(|| (listings - 1, part)));
            hidden.map(|(_, part)| part)
        };
        Ok(listed
            .into_iter()
            .filter(|o| o.uri.starts_with(prefix) && hidden.is_none_or(|part| !o.uri.contains(part)))
            .map(|o| Listed { uri: o.uri, size: o.size })
            .collect())
    }

    async fn delete(&self, uris: &[String]) -> StoreResult<()> {
        self.storage.delete_many(uris.to_vec()).await.map(drop).map_err(|e| err(&e))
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
    let mut versions: Vec<_> =
        files_under(dir.path()).into_iter().filter(|p| p.to_string_lossy().ends_with(".metadata.json")).collect();
    versions.sort_by_key(|p| {
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        name.trim_start_matches('v').trim_end_matches(".metadata.json").parse::<u64>().unwrap()
    });
    let newest = versions.last().unwrap();
    let mut metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(newest).unwrap()).unwrap();
    metadata["refs"][name] = serde_json::json!({ "snapshot-id": snapshot, "type": "tag" });
    let version = versions.len() as u64 + 1;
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
    assert_eq!(files_under(dir.path()), before);
}

/// A table with one row, `a` = 1 and `b` = 2, whose head `codec` encodes.
async fn table_with_head(lake: &Lake, codec: &str) -> Table {
    let schema = timelake::parse_schema("time:timestamptz, device:int, a:double, b:double").unwrap();
    let mut options = opts();
    options.properties.insert(timelake::property::HEAD_FORMAT.into(), codec.into());
    let table = lake.create_table("iot.r", &schema, options).await.unwrap();
    let time = TimestampMicrosecondArray::from(vec![T0]).with_timezone("UTC");
    let columns: [(&str, ArrayRef); 4] = [
        ("time", Arc::new(time)),
        ("device", Arc::new(Int32Array::from(vec![1]))),
        ("a", Arc::new(Float64Array::from(vec![1.0]))),
        ("b", Arc::new(Float64Array::from(vec![2.0]))),
    ];
    let row = RecordBatch::try_from_iter(columns).unwrap();
    let table = table.append(&[row], no_maintenance()).await.unwrap().0;
    timelake::flush().await;
    table
}

/// The latest row of `iot.r` as the engine and the shared writer read it, each from storage.
async fn latest_rows(dir: &tempfile::TempDir, location: &str) -> [(&'static str, RecordBatch); 2] {
    let lake = reopen(dir);
    let sql = "SELECT * FROM iot.r WHERE device = 1 ORDER BY time DESC LIMIT 1";
    let engine = rows(&Session::new(lake.clone()), sql).await.remove(0);
    let host = EngineHost::new(&lake);
    let shared = TableState::load(&&host, location).await.unwrap().last_values(&&host).await.unwrap();
    [("engine", engine), ("shared writer", shared.unwrap())]
}

/// A Timelake up to 0.7 that commits on top of another program's schema change can write a head with
/// the new columns in its metadata and the old ones in its index. Each value belongs to the column
/// it was written to, whatever that is called now.
#[tokio::test(flavor = "multi_thread")]
async fn an_index_in_a_head_follows_the_table_schema() {
    /// Columns and their values in the latest row.
    type Values = &'static [(&'static str, f64)];
    let changes: [(&str, Change, Values); 3] = [
        ("drop", |fields| fields.retain(|f| f["name"] != "a"), &[("b", 2.0)]),
        ("rename", |fields| fields[2]["name"] = "c".into(), &[("c", 1.0), ("b", 2.0)]),
        (
            "swap",
            |fields| {
                fields[2]["name"] = "b".into();
                fields[3]["name"] = "a".into();
            },
            &[("b", 1.0), ("a", 2.0)],
        ),
    ];
    for (codec, (what, change, expected)) in ["arrow", "json"].into_iter().flat_map(|c| changes.map(|x| (c, x))) {
        let (dir, lake) = temp_lake();
        let table = table_with_head(&lake, codec).await;
        let (storage, uri, version) = (lake.storage(), head_uri(table.location()), table.version() + 1);
        let old = Contents::decode(&storage.read(&uri).await.unwrap(), built_in).unwrap();
        change_fields(&dir, &table, change);
        let metadata = storage.read(&metadata_uri(table.location(), version)).await.unwrap();
        let metadata = String::from_utf8(metadata.to_vec()).unwrap();
        let mut head = HeadBuilder::new(version, built_in(codec).unwrap(), metadata, &old.files, 1 << 20).unwrap();
        assert!(head.last_values(&old.last_values.unwrap()).unwrap());
        storage.write(&uri, head.finish().unwrap().into()).await.unwrap();
        // Only the head has the index now: a reader that can't use the head fails.
        storage.delete(&table.last_value_index().unwrap()).await.unwrap();

        for (who, latest) in latest_rows(&dir, table.location()).await {
            let value = |name: &str| latest.column_by_name(name).map(|c| c.as_primitive::<Float64Type>().value(0));
            let found: Vec<_> = expected.iter().map(|(name, _)| (*name, value(name).unwrap())).collect();
            assert_eq!(found, expected, "{codec}, {what}, {who}");
            assert_eq!(value("a").is_some(), what == "swap", "{codec}, {what}, {who}");
        }
    }
}

/// Four devices, of which two are at the same site: if the site's column passed for the series key,
/// one of the two readings would be lost.
#[tokio::test(flavor = "multi_thread")]
async fn key_columns_keep_their_field_ids_in_both_writers() {
    use timelake_format::maintain::maintain;

    /// The columns of a batch of readings under the names they have now.
    type Names = [&'static str; 4];
    let changes: [(&str, Change, Names); 3] = [
        ("device renamed", |f| f[1]["name"] = "dev".into(), ["time", "dev", "site", "value"]),
        ("time renamed", |f| f[0]["name"] = "ts".into(), ["ts", "device", "site", "value"]),
        (
            "device and site swapped",
            |f| (f[1]["name"], f[2]["name"]) = ("site".into(), "device".into()),
            ["time", "site", "device", "value"],
        ),
    ];
    for (what, change, names) in changes {
        let (dir, lake) = temp_lake();
        let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for i in 0..2 {
            table = table.append(&[batch(T0 + i, 1, 1, 4, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        change_fields(&dir, &table, change);

        let lake = reopen(&dir);
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, table.location()).await.unwrap();
        assert_eq!(state.contract.sort_columns(), [names[1], names[0]], "{what}");
        let engine = lake.table("iot.r").await.unwrap();
        assert_eq!(format!("{:?}", state.contract), format!("{:?}", engine.contract()), "{what}");

        let readings = batch(T0 + 9, 1, 1, 4, |device, _| f64::from(device));
        let readings = RecordBatch::try_from_iter(names.into_iter().zip(readings.columns().to_vec())).unwrap();
        let (mut state, appended) = append(&&host, state, &[readings], &shared_no_maintenance()).await.unwrap();
        assert_eq!(appended.rows, 4, "{what}");
        let latest = state.last_values(&&host).await.unwrap().unwrap();
        let values = latest.column_by_name("value").unwrap().as_primitive::<Float64Type>().values().to_vec();
        assert_eq!(values, [0.0, 1.0, 2.0, 3.0], "{what}");

        let (_, report) = maintain(&&host, state, &MaintainOptions::default()).await.unwrap();
        assert_eq!((report.files_rewritten, report.duplicates_removed), (3, 0), "{what}");
    }
}

/// The shared writer refuses such a table with the engine's words. The engine can't even open one
/// whose partition spec uses the column.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_refuse_a_table_without_a_key_column() {
    let changes: [(&str, Change); 3] = [
        ("time", |fields| fields.retain(|f| f["name"] != "time")),
        ("device", |fields| fields.retain(|f| f["name"] != "device")),
        ("_ingest_ts", |fields| fields.retain(|f| f["name"] != "_ingest_ts")),
    ];
    for (name, change) in changes {
        let (dir, lake) = temp_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        change_fields(&dir, &table, change);
        let lake = reopen(&dir);
        let host = EngineHost::new(&lake);
        let shared = TableState::load(&&host, table.location()).await.unwrap_err().to_string();
        let mut errors = vec![shared];
        if name != "time" {
            let table = lake.table("iot.r").await.unwrap();
            let appended = table.append(&[batch(T0, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await;
            errors.push(appended.unwrap_err().to_string());
        }
        for why in errors {
            assert!(why.contains(&format!("the column {name:?} (field id")), "{why}");
            assert!(why.contains("which another program has dropped"), "{why}");
        }
    }
}

/// Two readings each of two devices, in columns `names`: `a` is `sign` times a number of the
/// reading's own, and `b` ten times that.
fn two_devices(names: [&str; 4], minutes: std::ops::Range<i32>, sign: i32) -> RecordBatch {
    let readings: Vec<_> = minutes.flat_map(|minute| [(minute, 1), (minute, 2)]).collect();
    let time = readings.iter().map(|&(minute, _)| T0 + i64::from(minute) * 60_000_000);
    let number = |of: fn((i32, i32)) -> i32| Arc::new(Int32Array::from_iter_values(readings.iter().copied().map(of)));
    let a = Int32Array::from_iter_values(readings.iter().map(|&(minute, device)| sign * (10 * minute + device)));
    let columns: [ArrayRef; 4] = [
        Arc::new(TimestampMicrosecondArray::from_iter_values(time).with_timezone("UTC")),
        number(|(_, device)| device),
        Arc::new(a.clone()),
        Arc::new(a.unary::<_, arrow::datatypes::Int32Type>(|a| 10 * a)),
    ];
    let columns = names.into_iter().zip(columns).zip([false, false, true, true]);
    RecordBatch::try_from_iter_with_nullable(columns.map(|((name, c), nullable)| (name, c, nullable))).unwrap()
}

/// `iot.r` with two commits of [`two_devices`]; the second one writes a minute of the first again.
async fn numbers_table(lake: &Lake) -> Table {
    let names = ["time", "device", "a", "b"];
    let mut table = lake.create_table("iot.r", &two_devices(names, 0..1, 1).schema(), opts()).await.unwrap();
    for (minutes, sign) in [(0..2, 1), (1..3, -1)] {
        table = table.append(&[two_devices(names, minutes, sign)], no_maintenance()).await.unwrap().0;
    }
    timelake::flush().await;
    table
}

/// The rows in the data files of `iot.r`: the values of the columns with `ids`, found the way
/// another engine finds them. Every column has the name that `table` has for it.
async fn stored(table: &Table, ids: &[i32]) -> Vec<Vec<Option<i64>>> {
    let id = |f: &Field| f.metadata()["PARQUET:field_id"].parse::<i32>().unwrap();
    let mut stored = vec![];
    for file in table.files().await.unwrap().iter() {
        let bytes = table.lake().storage().read(file.data_file.file_path()).await.unwrap();
        for batch in ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().build().unwrap() {
            let batch = batch.unwrap();
            for field in batch.schema().fields() {
                assert_eq!(id(table.schema().field_with_name(field.name()).unwrap()), id(field));
            }
            let column = |of: &i32| {
                let i = batch.schema().fields().iter().position(|f| id(f) == *of)?;
                Some(arrow::compute::cast(batch.column(i), &DataType::Int64).unwrap())
            };
            let columns: Vec<_> = ids.iter().map(column).collect();
            stored.extend((0..batch.num_rows()).map(|row| {
                let value = |c: &Option<ArrayRef>| {
                    let c = c.as_ref()?.as_primitive::<Int64Type>();
                    c.is_valid(row).then(|| c.value(row))
                };
                columns.iter().map(value).collect::<Vec<_>>()
            }));
        }
    }
    stored.sort();
    stored
}

/// Compacts `iot.r` with the engine or the shared writer, as a process does that opens it now.
async fn compacted(dir: &tempfile::TempDir, engine: bool, opts: &MaintainOptions) -> (Table, MaintainReport) {
    let lake = reopen(dir);
    let table = lake.table("iot.r").await.unwrap();
    let report = if engine {
        table.maintain(opts.clone()).await.unwrap().1
    } else {
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, table.location()).await.unwrap();
        timelake_format::maintain::maintain(&&host, state, opts).await.unwrap().1
    };
    timelake::flush().await;
    (reopen(dir).table("iot.r").await.unwrap(), report)
}

/// Another engine changed the columns. Compaction leaves every value in the column it was written
/// to, whatever that is called now, and a new column is null.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_keeps_values_in_their_columns() {
    // Field ids: 1 `time`, 2 `device`, 3 `a`, 4 `b`, 5 `_ingest_ts`.
    let changes: [(&str, Change); 10] = [
        ("added", |f| f.push(json!({"id": 100, "name": "c", "required": false, "type": "int"}))),
        ("widened", |f| f[2]["type"] = "long".into()),
        ("dropped", |f| drop(f.remove(2))),
        ("renamed", |f| f[2]["name"] = "x".into()),
        ("swapped", |f| (f[2]["name"], f[3]["name"]) = ("b".into(), "a".into())),
        ("swapped and widened", |f| {
            (f[2]["name"], f[3]["name"]) = ("b".into(), "a".into());
            f[2]["type"] = "long".into();
        }),
        ("dropped and added again", |f| {
            f[2] = json!({"id": 100, "name": "a", "required": false, "type": "int"});
        }),
        ("renamed to a dropped one's name", |f| {
            f.remove(2);
            f[2]["name"] = "a".into();
        }),
        ("series key swapped", |f| (f[1]["name"], f[2]["name"]) = ("a".into(), "device".into())),
        ("keys renamed", |f| {
            (f[0]["name"], f[1]["name"], f[4]["name"]) = ("ts".into(), "dev".into(), "arrived".into());
        }),
    ];
    for ((what, change), engine) in changes.into_iter().flat_map(|c| [(c, true), (c, false)]) {
        let (dir, lake) = temp_lake();
        let table = numbers_table(&lake).await;
        change_fields(&dir, &table, change);
        let schema = reopen(&dir).table("iot.r").await.unwrap().schema();
        let ids: Vec<i32> = schema.fields().iter().map(|f| f.metadata()["PARQUET:field_id"].parse().unwrap()).collect();
        let (table, report) = compacted(&dir, engine, &MaintainOptions::default()).await;
        assert_eq!((report.files_rewritten, report.files_written), (2, 1), "{what}, {engine}");
        assert_eq!((report.duplicates_removed, report.files_unmatched.len()), (2, 0), "{what}, {engine}");

        let numbers: Vec<i32> = ids.into_iter().filter(|id| ![1, 5].contains(id)).collect();
        // The later write of minute 1 wins.
        let readings = [(0, 1), (1, -1), (2, -1)].into_iter().flat_map(|(m, sign)| [(m, 1, sign), (m, 2, sign)]);
        let mut expected: Vec<Vec<Option<i64>>> = readings
            .map(|(minute, device, sign)| {
                let a = sign * (10 * minute + device);
                let value = |id: &i32| [(2, device), (3, a), (4, 10 * a)].into_iter().find(|(i, _)| i == id);
                numbers.iter().map(|id| value(id).map(|(_, v)| v)).collect()
            })
            .collect();
        expected.sort();
        assert_eq!(stored(&table, &numbers).await, expected, "{what}, {engine}");
    }
}

/// Adds the rows of the oldest data file of `iot.r` again, in a file without field ids, as another
/// writer may leave them.
async fn add_file_without_ids(dir: &tempfile::TempDir) -> String {
    use timelake_format::commit::{Change, commit};

    let lake = reopen(dir);
    let location = lake.table("iot.r").await.unwrap().location().to_string();
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, &location).await.unwrap();
    let files = state.live_files(&&host).await.unwrap();
    let mut file = files.iter().min_by_key(|e| e.sequence_number).unwrap().file.as_ref().clone();
    let bytes = lake.storage().read(&file.path).await.unwrap();
    let rows = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().build().unwrap().next().unwrap().unwrap();
    let schema = rows.schema();
    let plain = schema.fields().iter().map(|f| f.as_ref().clone().with_metadata([].into()));
    let schema = Arc::new(Schema::new(plain.collect::<Vec<_>>()));
    let rows = RecordBatch::try_new(schema, rows.columns().to_vec()).unwrap();
    let mut writer = ArrowWriter::try_new(vec![], rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    let bytes = writer.into_inner().unwrap();
    (file.path, file.file_size) = (format!("{location}/data/without-ids.parquet"), bytes.len() as u64);
    lake.storage().write(&file.path, bytes.into()).await.unwrap();
    let path = file.path.clone();
    let change = Change::Append { files: vec![file], latest: None };
    commit(&&host, state, &change, &HashMap::<String, String>::new()).await.unwrap();
    path
}

/// After a swap, nothing says whether a file without field ids is from before or after it. It
/// stays, and the files on either side are merged on their own, also when a run may read little.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_leaves_a_file_that_it_cannot_match() {
    for engine in [true, false] {
        let (dir, lake) = temp_lake();
        let table = numbers_table(&lake).await;
        let odd = add_file_without_ids(&dir).await;
        let mut table = table.refresh().await.unwrap();
        for minute in 3..5 {
            let rows = two_devices(["time", "device", "a", "b"], minute..minute + 1, 1);
            table = table.append(&[rows], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        let before = lake.storage().read(&odd).await.unwrap();
        change_fields(&dir, &table, |f| (f[2]["name"], f[3]["name"]) = ("b".into(), "a".into()));

        let little = MaintainOptions { expire: false, max_bytes: Some(1), ..MaintainOptions::default() };
        for (files, more) in [(4, true), (3, false), (3, false)] {
            let (table, report) = compacted(&dir, engine, &little).await;
            let live = table.files().await.unwrap();
            assert_eq!((live.len(), report.more_to_compact), (files, more), "{engine}: {report:?}");
            assert!(live.iter().any(|f| f.data_file.file_path() == odd), "{engine}");
            assert_eq!(report.files_unmatched, [odd.as_str()], "{engine}");
        }
        assert_eq!(lake.storage().read(&odd).await.unwrap(), before);

        // Iceberg's name mapping says which columns the file has.
        let names = ["time", "device", "a", "b", "_ingest_ts"].iter().zip(1..);
        let mapping: Vec<_> = names.map(|(name, id)| json!({"field-id": id, "names": [name]})).collect();
        let table = reopen(&dir).table("iot.r").await.unwrap();
        let mapping = json!(mapping).to_string();
        table.set_properties(&[("schema.name-mapping.default", Some(mapping.as_str()))]).await.unwrap();
        let (table, report) = compacted(&dir, engine, &MaintainOptions::default()).await;
        assert_eq!((report.files_rewritten, report.files_unmatched.len()), (3, 0), "{engine}");
        // The odd file has the first commit's insertion times, so for minute 1 the second commit's values win.
        let values = [(0, 1), (1, -1), (2, -1), (3, 1), (4, 1)];
        let expected = values.iter().flat_map(|&(m, sign)| [1, 2].map(|d| (d, sign * (10 * m + d))));
        let mut expected: Vec<_> = expected.map(|(d, a)| [d, a, 10 * a].map(|v| Some(i64::from(v))).to_vec()).collect();
        expected.sort();
        assert_eq!(stored(&table, &[2, 3, 4]).await, expected, "{engine}");
    }
}

/// In a table whose columns never changed, a name can only mean one column.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_merges_a_file_without_field_ids() {
    for engine in [true, false] {
        let (dir, lake) = temp_lake();
        numbers_table(&lake).await;
        add_file_without_ids(&dir).await;
        let (table, report) = compacted(&dir, engine, &MaintainOptions::default()).await;
        assert_eq!((report.files_rewritten, report.files_unmatched.len()), (3, 0), "{engine}");
        assert_eq!(stored(&table, &[2, 3]).await.len(), 6, "{engine}");
    }
}

/// A head is a shortcut: with one that can't be read, a table is loaded from its metadata file.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_a_broken_head_is_read_without_it() {
    let (dir, lake) = temp_lake();
    let table = table_with_head(&lake, "arrow").await;
    let (storage, uri) = (lake.storage(), head_uri(table.location()));
    let good = storage.read(&uri).await.unwrap();
    let old = Contents::decode(&good, built_in).unwrap();
    // An index whose column `a` is text, which is no number.
    let index = old.last_values.unwrap();
    let mut fields: Vec<_> = index.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    let a = index.schema().index_of("a").unwrap();
    fields[a] = fields[a].clone().with_data_type(DataType::Utf8);
    let mut columns = index.columns().to_vec();
    columns[a] = Arc::new(StringArray::from(vec!["high"]));
    let index = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let codec = built_in("arrow").unwrap();
    let mut other = HeadBuilder::new(old.version, codec, old.metadata_json, &old.files, 1 << 20).unwrap();
    assert!(other.last_values(&index).unwrap());

    let half = good.slice(..good.len() / 2);
    for (what, head) in [("garbage", "garbage".into()), ("half", half), ("index", other.finish().unwrap().into())] {
        storage.write(&uri, head).await.unwrap();
        for (who, latest) in latest_rows(&dir, table.location()).await {
            let a = latest.column_by_name("a").unwrap().as_primitive::<Float64Type>().value(0);
            assert_eq!(a, 1.0, "{what}, {who}");
        }
    }
}

/// A table with `n` one-row appends (values 0 to `n` - 1, by the engine), which expires all but its
/// newest `min_snapshots` snapshots at every maintenance.
async fn expiring_table(lake: &Lake, min_snapshots: usize, n: i32) -> timelake::Table {
    let mut o = opts();
    o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), min_snapshots.to_string());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    append_values(t, 0..n).await
}

/// One append per value.
async fn append_values(mut t: timelake::Table, values: std::ops::Range<i32>) -> timelake::Table {
    for i in values {
        t = t.append(&[value(i)], no_maintenance()).await.unwrap().0;
    }
    timelake::flush().await;
    t
}

fn value(i: i32) -> arrow::array::RecordBatch {
    batch(T0 + i64::from(i), 1, 1, 1, |_, _| f64::from(i))
}

fn open(dir: &Path) -> Lake {
    Lake::open(dir.to_str().unwrap(), std::collections::HashMap::new()).unwrap()
}

/// What another process does while a writer stands still: appends values 100 to 129 and expires, so
/// that versions the writer knows are deleted.
async fn thirty_more(dir: PathBuf) {
    let t = append_values(open(&dir).table("iot.r").await.unwrap(), 100..130).await;
    t.maintain(expire_only()).await.unwrap();
    timelake::flush().await;
}

/// Drops the table in another process and creates it again, with values 200 to 200 + `n`.
async fn recreate(dir: PathBuf, n: i32) {
    let lake = open(&dir);
    lake.drop_table("iot.r").await.unwrap();
    append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 200..200 + n).await;
}

fn expire_only() -> MaintainOptions {
    MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() }
}

/// Appends value `i` with the shared writer.
async fn shared_append(host: &EngineHost, state: &TableState, i: i32) -> Result<TableState, WriteError> {
    Ok(append(&host, state.clone(), &[value(i)], &shared_no_maintenance()).await?.0)
}

/// Every value in the table, as a new process reads them. The files have no row twice.
async fn values(dir: &Path) -> Vec<f64> {
    let table = open(dir).table("iot.r").await.unwrap();
    let in_files: u64 = table.files().await.unwrap().iter().map(|f| f.data_file.record_count()).sum();
    let found = common::f64_values(&rows(&Session::new(open(dir)), "SELECT value FROM iot.r ORDER BY value").await);
    assert_eq!(in_files, found.len() as u64);
    found
}

fn expected(values: impl Iterator<Item = i32>) -> Vec<f64> {
    values.map(f64::from).collect()
}

fn has_version(dir: &Path, version: u64) -> bool {
    files_under(dir).iter().any(|p| p.ends_with(format!("metadata/v{version}.metadata.json")))
}

/// A writer that stood still until the version after its own was deleted goes on from the newest
/// one: appends, and maintenance, which deletes nothing the table uses.
#[tokio::test(flavor = "multi_thread")]
async fn shared_idle_writer_goes_on_from_the_newest_version() {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 1, 3).await;
    let host = EngineHost::new(&lake);
    let idle = TableState::load(&&host, t.location()).await.unwrap();
    thirty_more(dir.path().into()).await;
    let newest = open(dir.path()).table("iot.r").await.unwrap().version();

    let mut state = idle.clone();
    for i in 3..6 {
        state = shared_append(&host, &state, i).await.unwrap();
    }
    assert_eq!(state.version, newest + 3);
    assert_eq!(values(dir.path()).await, expected((0..6).chain(100..130)));
    assert!(!has_version(dir.path(), idle.version + 1));

    // It compacts the three files it knows, and expires on top of that.
    let (state, report) = maintain(&&host, idle, &MaintainOptions::default()).await.unwrap();
    assert_eq!((state.version, report.files_rewritten), (newest + 5, 3));
    assert_eq!(values(dir.path()).await, expected((0..6).chain(100..130)));
}

/// The version is there when the writer looks, and deleted before its PUT.
#[tokio::test(flavor = "multi_thread")]
async fn shared_commit_onto_a_deleted_version_is_taken_back() {
    use timelake_format::maintain::maintain;

    // Thirty snapshots stay, the one that took the writer's sequence number among them.
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 9).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert_eq!(state.version, 10);
    host.faults.before_metadata_put.set(thirty_more(dir.path().into()));
    let newest = shared_append(&host, &state, 9).await.unwrap().version;
    assert_eq!(values(dir.path()).await, expected((0..10).chain(100..130)));
    assert!(newest > 40 && !has_version(dir.path(), 11), "v{newest}");

    // An expiry has no snapshot of its own, and nothing tells of its version any more: the outcome
    // is unknown, and it deletes nothing.
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 5, 9).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    host.faults.before_metadata_put.set(thirty_more(dir.path().into()));
    let err = maintain(&&host, state, &expire_only()).await.unwrap_err();
    assert!(matches!(err, WriteError::CommitUnknown(_)), "{err}");
    assert_eq!(values(dir.path()).await, expected((0..9).chain(100..130)));
}

/// A commit whose check runs only after many more commits is the table's all the same.
#[tokio::test(flavor = "multi_thread")]
async fn shared_commit_is_found_many_versions_later() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 60, 4).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    host.faults.before_listing.set(thirty_more(dir.path().into()));
    assert_eq!(shared_append(&host, &state, 4).await.unwrap().version, 6);
    assert_eq!(values(dir.path()).await, expected((0..5).chain(100..130)));
}

/// A writer stops after putting a version nobody reads, and another one as far behind finds it.
#[tokio::test(flavor = "multi_thread")]
async fn shared_outdated_writers_do_not_build_on_each_other() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 9).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    host.faults.before_metadata_put.set(thirty_more(dir.path().into()));
    let (path, idle) = (dir.path().to_path_buf(), state.clone());
    host.faults.before_listing.set(async move {
        assert!(has_version(&path, 11));
        // The shared writer's futures stay on one thread, so another task can't run them.
        tokio::task::block_in_place(|| {
            let host = EngineHost::new(&open(&path));
            tokio::runtime::Handle::current().block_on(shared_append(&host, &idle, 10)).unwrap();
        });
        assert_eq!(values(&path).await, expected((0..9).chain(10..11).chain(100..130)));
    });
    shared_append(&host, &state, 9).await.unwrap();
    assert_eq!(values(dir.path()).await, expected((0..11).chain(100..130)));
    assert!(!has_version(dir.path(), 11));
}

/// Nothing of a dropped table is written to one created under its name, whatever its version, nor
/// left where a dropped table was.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_leaves_recreated_and_dropped_tables_alone() {
    for held in [false, true] {
        for n in [0, 1, 4, 5, 6, 20] {
            let (dir, lake) = temp_lake();
            let t = expiring_table(&lake, 30, 4).await;
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            if held {
                host.faults.before_metadata_put.set(recreate(dir.path().into(), n));
            } else {
                recreate(dir.path().into(), n).await;
            }
            let err = shared_append(&host, &state, 4).await.unwrap_err();
            let what = format!("held: {held}, {n} rows: {err}");
            assert!(matches!(&err, WriteError::Conflict(m) if m.contains("created again")), "{what}");
            assert_eq!(values(dir.path()).await, expected(200..200 + n), "{what}");
            let state = TableState::load(&&host, t.location()).await.unwrap();
            assert_eq!(state.version, u64::try_from(n).unwrap() + 1, "{what}");
            shared_append(&host, &state, 300).await.unwrap();
        }

        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 4).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let path = dir.path().to_path_buf();
        let drop = async move { open(&path).drop_table("iot.r").await.unwrap() };
        if held {
            host.faults.before_metadata_put.set(drop);
        } else {
            drop.await;
        }
        let err = shared_append(&host, &state, 4).await.unwrap_err();
        assert!(matches!(err, WriteError::NotFound(_)), "held: {held}: {err}");
        let left: Vec<_> =
            files_under(dir.path()).into_iter().filter(|p| p.starts_with(dir.path().join("iot"))).collect();
        assert_eq!(left, Vec::<PathBuf>::new(), "held: {held}");
    }
}

/// The version lands, the store says it was there already or fails, and by the time the writer
/// reads it back expiry has deleted it.
#[tokio::test(flavor = "multi_thread")]
async fn shared_commit_that_expired_before_it_was_read_back() {
    for fault in [METADATA_LANDS_THEN_LOSES, METADATA_LANDS_THEN_FAILS] {
        for snapshots in [60, 1] {
            let (dir, lake) = temp_lake();
            let t = expiring_table(&lake, snapshots, 4).await;
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            host.faults.metadata_put.store(fault, Ordering::Relaxed);
            host.faults.after_metadata_put.set(thirty_more(dir.path().into()));
            let what = format!("fault {fault}, {snapshots} snapshots");
            match shared_append(&host, &state, 4).await {
                Ok(state) => assert!(snapshots > 1 && state.version == 6, "{what}"),
                Err(e) => assert!(snapshots == 1 && matches!(e, WriteError::CommitUnknown(_)), "{what}: {e}"),
            }
            assert_eq!(values(dir.path()).await, expected((0..5).chain(100..130)), "{what}");
        }
    }
}

/// Drops the table, whose version 7 holds six rows, and creates it again with values 200 to 200 +
/// `n`. The content of that version 7 is what a writer that stopped on the way would leave.
async fn recreate_below_version_seven(dir: &Path, n: i32) -> Vec<u8> {
    let old = dir.join("iot/r/metadata/v7.metadata.json");
    let bytes = std::fs::read(&old).unwrap();
    recreate(dir.into(), n).await;
    assert!(!old.exists());
    bytes
}

/// A version of a dropped table lands on top of the new one's while a commit stands before its
/// check. That commit is the new table's, and versions are built on it.
#[tokio::test(flavor = "multi_thread")]
async fn shared_commit_is_not_undone_by_a_version_of_a_dropped_table() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 6).await;
    let old = recreate_below_version_seven(dir.path(), 3).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert_eq!(state.version, 4);
    let path = dir.path().to_path_buf();
    host.faults.before_listing.set(async move {
        append_values(open(&path).table("iot.r").await.unwrap(), 301..302).await;
        assert!(has_version(&path, 6));
        std::fs::write(path.join("iot/r/metadata/v7.metadata.json"), old).unwrap();
    });
    assert_eq!(shared_append(&host, &state, 300).await.unwrap().version, 5);
    assert_eq!(values(dir.path()).await, expected((200..203).chain(300..302)));
    assert!(!has_version(dir.path(), 7));
}

/// The file of a dropped table's writer that stopped before its check doesn't hide the new table,
/// and the new table's next commit removes it.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_ignores_and_removes_what_a_dropped_table_left() {
    for n in [0, 1, 3, 4, 5] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 6).await;
        let old = recreate_below_version_seven(dir.path(), n).await;
        let host = EngineHost::new(&lake);
        std::fs::write(dir.path().join("iot/r/metadata/v7.metadata.json"), old).unwrap();
        // Right below the file, the head says which table it is.
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        assert_eq!(state.version, u64::try_from(n).unwrap() + 1);
        for i in 300..310 {
            state = shared_append(&host, &state, i).await.unwrap();
        }
        assert_eq!(values(dir.path()).await, expected((200..200 + n).chain(300..310)), "{n} rows");
    }
}

/// Two writers of a dropped table: one leaves a version right after the new table's newest. The other
/// finds its own version gone, and must not go on from that one.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_does_not_go_on_from_a_leftover() {
    for head in [true, false] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 6).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load_version(&&host, t.location(), 6).await.unwrap();
        // With the files version 7 references, as a writer has them that uploads after the drop.
        let metadata = dir.path().join("iot/r/metadata");
        let is_avro = |path: &PathBuf| path.extension().is_some_and(|e| e == "avro");
        let avro = files_under(dir.path()).into_iter().map(|path| dir.path().join(path)).filter(is_avro);
        let kept: Vec<_> = avro.map(|path| (path.clone(), std::fs::read(path).unwrap())).collect();
        let old = recreate_below_version_seven(dir.path(), 5).await;
        for (path, bytes) in kept {
            std::fs::write(path, bytes).unwrap();
        }
        std::fs::write(metadata.join("v7.metadata.json"), old).unwrap();
        if !head {
            std::fs::remove_file(metadata.join("timelake-head")).unwrap();
        }
        let appended = shared_append(&host, &state, 6).await.map(|t| t.version);
        assert!(matches!(appended, Err(WriteError::Conflict(_))), "head: {head}, {appended:?}");
        assert_eq!(metadata_versions(dir.path()), (1..=7).collect::<Vec<_>>());
    }
}

/// The writer's own version isn't in the listing, though the one before it is: a listing that lags,
/// or another process deleted the version. Neither is a commit.
#[tokio::test(flavor = "multi_thread")]
async fn shared_commit_missing_from_the_listings_is_unknown() {
    let own = "/metadata/v5.metadata.json";
    for listings in [1, 3, 4] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 3).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        host.faults.hide(listings, own);
        let appended = shared_append(&host, &state, 3).await.map(|t| t.version);
        if listings < 4 {
            assert_eq!(appended.unwrap(), 5);
        } else {
            assert!(matches!(appended, Err(WriteError::CommitUnknown(_))), "{appended:?}");
        }
        assert_eq!(values(dir.path()).await, expected(0..4), "nothing was deleted");
    }

    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 3).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let path = dir.path().join("iot/r").join(&own[1..]);
    host.faults.before_listing.set(async move { std::fs::remove_file(path).unwrap() });
    let appended = shared_append(&host, &state, 3).await.map(|t| t.version);
    assert!(matches!(appended, Err(WriteError::CommitUnknown(_))), "{appended:?}");
    assert_eq!(values(dir.path()).await, expected(0..3));
}

/// Someone deleted the version before the newest one. The newest one is still the table's, and a
/// writer that has the one before both doesn't take the number between them.
#[tokio::test(flavor = "multi_thread")]
async fn shared_newest_version_without_the_one_before_it() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 9).await;
    assert_eq!(t.version(), 10);
    let host = EngineHost::new(&lake);
    let held = TableState::load_version(&&host, t.location(), 8).await.unwrap();
    let metadata = dir.path().join("iot/r/metadata");
    std::fs::remove_file(metadata.join("v9.metadata.json")).unwrap();
    assert_eq!(TableState::load(&&host, t.location()).await.unwrap().version, 10);
    std::fs::remove_file(metadata.join("timelake-head")).unwrap();
    assert_eq!(TableState::load(&&host, t.location()).await.unwrap().version, 10);

    let appended = shared_append(&host, &held, 9).await.map(|t| t.version);
    assert!(matches!(appended, Err(WriteError::CommitUnknown(_))), "{appended:?}");
    assert_eq!(values(dir.path()).await, expected(0..9));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert_eq!(shared_append(&host, &state, 9).await.unwrap().version, 11);
    assert_eq!(values(dir.path()).await, expected(0..10));
}

/// Versions committed and expired while a listing's pages are read can hide every newer one.
#[tokio::test(flavor = "multi_thread")]
async fn shared_commit_with_a_listing_that_misses_the_newer_versions() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 60, 4).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let faults = host.faults.clone();
    let path = dir.path().to_path_buf();
    host.faults.before_listing.set(async move {
        thirty_more(path).await;
        faults.hide(1, "/metadata/v");
    });
    assert_eq!(shared_append(&host, &state, 4).await.unwrap().version, 6);
    assert_eq!(values(dir.path()).await, expected((0..5).chain(100..130)));
}

/// The versions whose metadata files are there.
fn metadata_versions(dir: &Path) -> Vec<u64> {
    let mut versions: Vec<u64> = std::fs::read_dir(dir.join("iot/r/metadata"))
        .unwrap()
        .filter_map(|entry| timelake_format::layout::metadata_version(entry.unwrap().path().to_str()?))
        .collect();
    versions.sort_unstable();
    versions
}

/// A table of three rows, and above it version 7 of the table dropped before, as often as `left`
/// says. With its writer, which has version 4.
async fn table_below_leftovers(left: &[u64]) -> (tempfile::TempDir, EngineHost, TableState) {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 6).await;
    let old = recreate_below_version_seven(dir.path(), 3).await;
    for version in left {
        std::fs::write(dir.path().join(format!("iot/r/metadata/v{version}.metadata.json")), &old).unwrap();
    }
    let host = EngineHost::new(&lake);
    let state = TableState::load_version(&&host, t.location(), 4).await.unwrap();
    (dir, host, state)
}

/// The table is dropped and created again after a commit is confirmed, and before its writer reads
/// the file above it. That number is a version of the newest table by then.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_keeps_the_versions_of_a_newer_table() {
    let (dir, host, state) = table_below_leftovers(&[7]).await;
    host.faults.before_get("/v7.metadata.json", recreate(dir.path().into(), 8));
    assert_eq!(shared_append(&host, &state, 300).await.unwrap().version, 5, "confirmed before the drop");
    assert_eq!(metadata_versions(dir.path()), (1..=9).collect::<Vec<_>>());
    assert_eq!(values(dir.path()).await, expected(200..208));
}

/// Before a writer deletes a leftover, the version it confirmed has to be there still, and not another
/// one of the same table and number.
#[tokio::test(flavor = "multi_thread")]
async fn shared_leftover_stays_if_the_table_is_another_one_by_now() {
    let (dir, host, state) = table_below_leftovers(&[7]).await;
    let metadata = dir.path().join("iot/r/metadata");
    host.faults.before_get("/v5.metadata.json", async move {
        std::fs::copy(metadata.join("v4.metadata.json"), metadata.join("v5.metadata.json")).unwrap();
    });
    assert_eq!(shared_append(&host, &state, 300).await.unwrap().version, 5, "confirmed before that");
    assert!(has_version(dir.path(), 7));
}

/// Several leftovers in a row are removed from the last to the first: whenever a writer stops, those
/// left are in a row still.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_removes_leftovers_from_the_last_to_the_first() {
    let (dir, host, state) = table_below_leftovers(&[7, 8, 9]).await;
    // The writer reads its own version before each deletion, and stops before the second.
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let faults = host.faults.clone();
    host.faults.before_get("/v5.metadata.json", async move {
        faults.before_get("/v5.metadata.json", async move {
            stop.send(()).unwrap();
            std::future::pending::<()>().await;
        });
    });
    tokio::select! {
        appended = shared_append(&host, &state, 300) => panic!("{:?}", appended.map(|t| t.version)),
        stopped = stopped => stopped.unwrap(),
    }
    assert_eq!(metadata_versions(dir.path()), [1, 2, 3, 4, 5, 7, 8]);
    assert_eq!(shared_append(&host, &state, 301).await.unwrap().version, 6);
    assert_eq!(metadata_versions(dir.path()), [1, 2, 3, 4, 5, 6]);
    assert_eq!(values(dir.path()).await, expected((200..203).chain(300..302)));
}

/// The writer of a dropped table goes on after the new table removed its version, and has one of its
/// own under that number.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_whose_version_was_removed_leaves_the_new_table_alone() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 5).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert_eq!(state.version, 6);
    host.faults.before_metadata_put.set(recreate(dir.path().into(), 3));
    let path = dir.path().to_path_buf();
    host.faults.after_metadata_put.set(async move {
        assert!(has_version(&path, 7));
        append_values(open(&path).table("iot.r").await.unwrap(), 300..304).await;
        assert!(has_version(&path, 8));
    });
    let appended = shared_append(&host, &state, 5).await.map(|t| t.version);
    assert!(matches!(appended, Err(WriteError::Conflict(_))), "{appended:?}");
    assert_eq!(metadata_versions(dir.path()), (1..=8).collect::<Vec<_>>());
    assert_eq!(values(dir.path()).await, expected((200..203).chain(300..304)));
}

/// A file above the table's newest version that can't be read may be a newer one, whose version
/// before it someone deleted. It is nobody's to delete, and loads and commits say what is there.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_reports_an_unreadable_file() {
    let (dir, host, state) = table_below_leftovers(&[]).await;
    let file = dir.path().join("iot/r/metadata/v6.metadata.json");
    std::fs::write(&file, "{}").unwrap();
    let loaded = TableState::load(&&host, &state.location).await.map(|t| t.version).unwrap_err();
    assert!(loaded.to_string().contains("v6.metadata.json"), "{loaded}");
    let err = shared_append(&host, &state, 300).await.map(|t| t.version).unwrap_err();
    assert!(matches!(&err, WriteError::CommitUnknown(e) if e.contains("v6.metadata.json")), "{err}");
    assert_eq!(std::fs::read(&file).unwrap(), b"{}");
    std::fs::remove_file(&file).unwrap();
    shared_append(&host, &state, 301).await.unwrap();
    assert_eq!(values(dir.path()).await, expected((200..203).chain(300..302)));
}
