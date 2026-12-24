//! The shared write path (`timelake_format::{append, commit}`, which the WASM writer uses) and the
//! engine write the same table in turn: each reads what the other committed, the engine queries
//! rows the shared writer appended (with dedup, the last-value index and the head), and compacts
//! them.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};

use arrow::array::{ArrayRef, AsArray, Float64Array, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Float64Type, Schema};
use bytes::Bytes;
use common::{
    Change, DAY, T0, batch, change_fields, files_under, no_maintenance, opts, rows, scalar_i64, schema, temp_lake,
};
use lakekit_core::{SeededRng, StoreError};
use timelake::storage::Storage;
use timelake::{AppendOptions, Lake, MaintainOptions, Session, Table};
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
        let listed = self.storage.list(dir).await.map_err(|e| err(&e))?;
        Ok(listed
            .into_iter()
            .filter(|o| o.uri.starts_with(prefix))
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
