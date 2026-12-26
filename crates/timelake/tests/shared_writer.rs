//! The shared write path (`timelake_format::{append, commit}`, which the WASM writer uses) and the
//! engine write the same table in turn: each reads what the other committed, the engine queries
//! rows the shared writer appended (with dedup, the last-value index and the head), and compacts
//! them.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, Float64Array, Int32Array, Int64Array, MapArray, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, TimestampMicrosecondType};
use bytes::Bytes;
use common::{
    Change, DAY, T0, batch, change_fields, change_metadata, files_under, no_maintenance, opts, rows, scalar_i64,
    schema, session, temp_lake,
};
use futures::FutureExt;
use futures::future::BoxFuture;
use lakekit_core::{SeededRng, StoreError};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};
use timelake::storage::Storage;
use timelake::{
    AppendOptions, BatchId, BatchNumber, Lake, MaintainOptions, MaintainReport, Table, TableOptions, UpgradeOptions,
    UpgradeStep, property,
};
use timelake_format::append::{AppendOptions as SharedAppend, append};
use timelake_format::commit::{Change as Commit, commit};
use timelake_format::error::WriteError;
use timelake_format::head::content::{Contents, HeadBuilder};
use timelake_format::head::{Header, built_in};
use timelake_format::iceberg::{Entry, Status, read_manifest_list, time_partition};
use timelake_format::layout::{head_uri, metadata_uri, metadata_version};
use timelake_format::store::{Clock, Listed, Random, Store, Upload, WriteLimits};
use timelake_format::table::TableState;
use timelake_format::{Contract, summary};

/// The shared writer's host over the engine's storage.
struct EngineHost {
    storage: Storage,
    /// Its clock goes on from here with Tokio's, which a test can pause.
    opened: (std::time::SystemTime, tokio::time::Instant),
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
    /// How a later one fails: after how many others, how, and what others do before it answers (once).
    later_metadata_put: Mutex<Option<(usize, usize, BoxFuture<'static, ()>)>>,
    /// The next listings of table versions are answered as they were at these versions
    /// (`u64::MAX`: as it is).
    listings: Mutex<VecDeque<u64>>,
    /// Operations so far, and the one that fails, counting from 1; 0 for none.
    operations: AtomicUsize,
    fail_operation: AtomicUsize,
    /// What each was, and what others do before one of them, by its number.
    operation_names: Mutex<Vec<String>>,
    before_operation: Mutex<Option<(usize, BoxFuture<'static, ()>)>>,
    /// Whether that one takes effect all the same (its answer is lost), and whether every one after
    /// it fails too (the run is cut short).
    takes_effect: AtomicBool,
    stays_down: AtomicBool,
    /// Every object read whole.
    read: Mutex<Vec<String>>,
    /// What others do before each of the next metadata PUTs takes effect.
    before_publish: Mutex<VecDeque<BoxFuture<'static, ()>>>,
    /// Refuses every delete, and counts them.
    refuse_deletes: AtomicBool,
    refused_deletes: AtomicUsize,
    /// The deletes of URIs with this part fail, and take effect or not, as `takes_effect` says.
    fail_delete_of: Mutex<Option<&'static str>>,
    /// What others do before the next metadata PUT takes effect (once).
    before_metadata_put: Meanwhile,
    /// What others do once the next metadata PUT has landed, before it answers (once).
    after_metadata_put: Meanwhile,
    /// What others do before the next listing (once).
    before_listing: Meanwhile,
    /// What the next listings leave out (URIs with this part), and how many of them.
    hidden: Mutex<Option<(usize, &'static str)>>,
    /// The end of URIs that no GET or no DELETE gets through to.
    unreadable: Mutex<Option<&'static str>>,
    undeletable: Mutex<Option<&'static str>>,
    /// How many seconds each request takes.
    seconds: AtomicU64,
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

/// The metadata PUT lands, then reports "already exists": the store, or something on the way to it, sent
/// it twice.
const METADATA_LANDS_THEN_LOSES: usize = 1;
/// The metadata PUT lands, then fails (a timeout).
const METADATA_LANDS_THEN_FAILS: usize = 2;
/// Every metadata PUT fails without landing (until healed).
const METADATA_FAILS: usize = 3;
/// Before every metadata PUT another writer commits the version (until healed).
const METADATA_ALWAYS_LOSES: usize = 4;
/// Before the next metadata PUT another writer commits the version.
const METADATA_LOSES_ONCE: usize = 5;
/// The next metadata PUT fails without landing.
const METADATA_FAILS_ONCE: usize = 6;

type StoreResult<T> = Result<T, StoreError>;

impl Faults {
    fn hide(&self, listings: usize, part: &'static str) {
        *self.hidden.lock().unwrap() = Some((listings, part));
    }

    fn data_write(&self, uri: &str) -> StoreResult<()> {
        let n = if uri.contains("/data/") { self.data_writes.fetch_add(1, Ordering::Relaxed) + 1 } else { 0 };
        if n > 0 && n == self.fail_data_write.load(Ordering::Relaxed) {
            return Err(StoreError::Store(format!("injected failure writing {uri}")));
        }
        Ok(())
    }
}

/// An error if `uri` ends with `end`.
fn refuse(end: &Mutex<Option<&'static str>>, uri: &str) -> StoreResult<()> {
    match *end.lock().unwrap() {
        Some(end) if uri.ends_with(end) => Err(StoreError::Store(format!("injected refusal of {uri}"))),
        _ => Ok(()),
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
        self.faults.takes_time().await;
        self.faults.open_uploads.fetch_sub(1, Ordering::Relaxed);
        self.storage.write(&self.uri, Bytes::from(self.bytes)).await.map_err(|e| err(&e))
    }

    async fn abort(self) {
        self.faults.open_uploads.fetch_sub(1, Ordering::Relaxed);
    }
}

impl EngineHost {
    fn new(lake: &Lake) -> Self {
        let opened = (std::time::SystemTime::now(), tokio::time::Instant::now());
        let (storage, seed) = (lake.storage().clone(), AtomicU64::new(7));
        Self { storage, opened, seed, faults: Arc::default(), row_group_bytes: None }
    }

    /// With a clock that is `days` ahead.
    fn with_clock(lake: &Lake, days: i64) -> Self {
        let mut host = Self::new(lake);
        let by = std::time::Duration::from_secs(days.unsigned_abs() * 86_400);
        host.opened.0 = if days < 0 { host.opened.0 - by } else { host.opened.0 + by };
        host
    }

    /// Another writer commits the version at `uri`: the one before it, a millisecond later.
    async fn commit_as_another(&self, uri: &str) {
        let version = timelake_format::layout::metadata_version(uri).unwrap();
        let before = uri.replace(&format!("/v{version}."), &format!("/v{}.", version - 1));
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&self.storage.read(&before).await.unwrap()).unwrap();
        metadata["last-updated-ms"] = (metadata["last-updated-ms"].as_i64().unwrap() + 1).into();
        assert!(self.storage.write_if_absent(uri, serde_json::to_vec(&metadata).unwrap().into()).await.unwrap());
    }
}

impl Faults {
    async fn takes_time(&self) {
        let seconds = self.seconds.load(Ordering::Relaxed);
        if seconds > 0 {
            tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
        }
    }

    /// Lets the metadata PUT after `puts` others fail as `fault` says. `landed` runs before its answer.
    fn fail_metadata_put(&self, puts: usize, fault: usize, landed: BoxFuture<'static, ()>) {
        *self.later_metadata_put.lock().unwrap() = Some((puts, fault, landed));
    }

    /// Carries out an operation, unless it is one that fails.
    async fn run<T>(&self, name: String, operation: impl Future<Output = StoreResult<T>>) -> StoreResult<T> {
        let operation = Box::pin(operation);
        let n = self.operations.fetch_add(1, Ordering::Relaxed) + 1;
        self.operation_names.lock().unwrap().push(name);
        let work = self.before_operation.lock().unwrap().take_if(|(at, _)| *at == n);
        if let Some((_, work)) = work {
            work.await;
        }
        let fails = self.fail_operation.load(Ordering::Relaxed);
        if fails == 0 || n < fails || (n > fails && !self.stays_down.load(Ordering::Relaxed)) {
            return operation.await;
        }
        // Those that began at the same time are on their way by then.
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        if n == fails && self.takes_effect.load(Ordering::Relaxed) {
            operation.await?;
        }
        Err(StoreError::Store(format!("injected failure of operation {n}")))
    }
}

impl Store for &EngineHost {
    type Upload = BufferedUpload<'static>;

    async fn get(&self, uri: &str) -> StoreResult<Option<Vec<u8>>> {
        self.faults.takes_time().await;
        refuse(&self.faults.unreadable, uri)?;
        self.faults.read.lock().unwrap().push(uri.to_string());
        let read = async { Ok(self.storage.read_opt(uri).await.map_err(|e| err(&e))?.map(|b| b.to_vec())) };
        self.faults.run(format!("get {uri}"), read).await
    }

    async fn get_range(&self, uri: &str, start: u64, len: u64) -> StoreResult<Vec<u8>> {
        refuse(&self.faults.unreadable, uri)?;
        self.faults.takes_time().await;
        let bytes = self.storage.read(uri).await.map_err(|e| err(&e))?;
        let start = usize::try_from(start).unwrap().min(bytes.len());
        let end = start.saturating_add(usize::try_from(len).unwrap()).min(bytes.len());
        Ok(bytes[start..end].to_vec())
    }

    async fn exists(&self, uri: &str) -> StoreResult<bool> {
        self.faults.takes_time().await;
        self.storage.exists(uri).await.map_err(|e| err(&e))
    }

    async fn put(&self, uri: &str, bytes: Vec<u8>) -> StoreResult<()> {
        self.faults.takes_time().await;
        self.faults.data_write(uri)?;
        let write = async { self.storage.write(uri, Bytes::from(bytes)).await.map_err(|e| err(&e)) };
        self.faults.run(format!("put {uri}"), write).await
    }

    async fn put_if_absent(&self, uri: &str, bytes: Vec<u8>) -> StoreResult<bool> {
        self.faults.takes_time().await;
        self.faults.before_metadata_put.run().await;
        if uri.ends_with(".metadata.json") {
            let mut later = self.faults.later_metadata_put.lock().unwrap();
            match later.take() {
                Some((0, fault, landed)) => {
                    self.faults.metadata_put.store(fault, Ordering::Relaxed);
                    self.faults.after_metadata_put.set(landed);
                }
                later_still => *later = later_still.map(|(puts, fault, landed)| (puts - 1, fault, landed)),
            }
        }
        let fault =
            if uri.ends_with(".metadata.json") { self.faults.metadata_put.swap(0, Ordering::Relaxed) } else { 0 };
        match fault {
            METADATA_FAILS | METADATA_FAILS_ONCE => {
                if fault == METADATA_FAILS {
                    self.faults.metadata_put.store(fault, Ordering::Relaxed);
                }
                return Err(StoreError::Store(format!("injected failure writing {uri}")));
            }
            METADATA_LOSES_ONCE | METADATA_ALWAYS_LOSES => {
                if fault == METADATA_ALWAYS_LOSES {
                    self.faults.metadata_put.store(fault, Ordering::Relaxed);
                }
                self.commit_as_another(uri).await;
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
        let written = self.faults.run(format!("put {uri}"), write).await?;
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
        self.faults.takes_time().await;
        self.faults.before_listing.run().await;
        let dir = &prefix[..prefix.rfind('/').unwrap()];
        let list = async { self.storage.list(dir).await.map_err(|e| err(&e)) };
        let listed = self.faults.run(format!("list {prefix}"), list).await?;
        let versions = prefix.ends_with("/metadata/v");
        let at = if versions { self.faults.listings.lock().unwrap().pop_front() } else { None };
        let newest = at.unwrap_or(u64::MAX);
        let hidden = {
            let mut next = self.faults.hidden.lock().unwrap();
            let hidden = next.take();
            *next = hidden.and_then(|(listings, part)| (listings > 1).then(|| (listings - 1, part)));
            hidden.map(|(_, part)| part)
        };
        Ok(listed
            .into_iter()
            .filter(|o| o.uri.starts_with(prefix) && hidden.is_none_or(|part| !o.uri.contains(part)))
            .filter(|o| metadata_version(&o.uri).is_none_or(|v| v <= newest))
            .map(|o| Listed { uri: o.uri, size: o.size })
            .collect())
    }

    async fn delete(&self, uris: &[String]) -> StoreResult<()> {
        self.faults.takes_time().await;
        if self.faults.refuse_deletes.load(Ordering::Relaxed) && !uris.is_empty() {
            self.faults.refused_deletes.fetch_add(1, Ordering::Relaxed);
            return Err(StoreError::Store("injected refusal to delete".into()));
        }
        let part = *self.faults.fail_delete_of.lock().unwrap();
        let fails = part.is_some_and(|part| uris.iter().any(|uri| uri.contains(part)));
        // One after the other, as `Store.delete` asks of stores without a request for several.
        let delete = async {
            if !fails || self.faults.takes_effect.load(Ordering::Relaxed) {
                for uri in uris {
                    refuse(&self.faults.undeletable, uri)?;
                    self.storage.delete_many(vec![uri.clone()]).await.map_err(|e| err(&e))?;
                }
            }
            if fails { Err(StoreError::Store("injected failure of a delete".into())) } else { Ok(()) }
        };
        self.faults.run(format!("delete {uris:?}"), delete).await
    }
}

impl Clock for &EngineHost {
    fn now(&self) -> std::time::SystemTime {
        self.opened.0 + self.opened.1.elapsed()
    }

    async fn sleep(&self, duration: std::time::Duration) {
        // Then waiting is of no use.
        if self.faults.metadata_put.load(Ordering::Relaxed) != METADATA_FAILS {
            tokio::time::sleep(duration).await;
        }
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
        let s = session(lake);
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
    let s = session(reopen(&dir));
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 480 + 90);
    let (t, report) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
    assert_eq!(report.duplicates_removed, 1, "the engine's row the shared writer rewrote");
    assert_eq!(t.files().await.unwrap().len(), 3, "one file per day");
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 570);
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
    let s = session(reopen(&dir));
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
    let s = session(reopen(&dir));
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 180);
    // The engine appends and maintains on top of what the shared writer left.
    let t = reopen(&dir).table("iot.r").await.unwrap();
    let (t, _) = t.append(&[batch(T0 + DAY, 1, 1, 5, |_, _| 1.0)], AppendOptions::default()).await.unwrap();
    t.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 185);
}

/// How many small files there are after each of `appends` that `writers` make in turn (`true`: the shared writer), if the
/// maintenance after those in `cut` ends before it has done anything.
async fn small_files(writers: &[bool], appends: usize, cut: &[usize], by: &str) -> Vec<usize> {
    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.into());
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    timelake::flush().await;
    let mut files = vec![];
    for (n, shared) in (1..=appends).zip(writers.iter().cycle()) {
        // Each is a process of its own, which knows nothing of the others but what the table says.
        let lake = reopen(&dir);
        let rows = value(i32::try_from(n).unwrap());
        if *shared {
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            if cut.contains(&n) {
                *host.faults.unreadable.lock().unwrap() = Some(".parquet");
            }
            let (_, report) = append(&&host, state, &[rows], &SharedAppend::default()).await.unwrap();
            assert_eq!(report.maintenance.is_some_and(|m| m.is_err()), cut.contains(&n), "append {n}");
        } else {
            let t = lake.table("iot.r").await.unwrap();
            let later = AppendOptions { maintain_later: cut.contains(&n), ..AppendOptions::default() };
            let (_, result) = t.append(&[rows], later).await.unwrap();
            assert!(result.maintenance.is_none_or(|m| m.is_ok()), "append {n}");
        }
        timelake::flush().await;
        files.push(reopen(&dir).table("iot.r").await.unwrap().files().await.unwrap().len());
    }
    let session = session(reopen(&dir));
    assert_eq!(scalar_i64(&session, "SELECT count(*) FROM iot.r").await, i64::try_from(appends).unwrap());
    files
}

/// The append with the eighth small file merges them. If its process ends before that, the 17th append from there on
/// does it, and then the 33rd, with either writer and with both (#443). The files after them are merged meanwhile. With
/// `every-append`, the next append does it.
#[tokio::test(flavor = "multi_thread")]
async fn small_files_are_merged_if_the_process_that_was_to_do_it_ends() {
    for writers in [vec![false], vec![true], vec![false, true]] {
        let run = async |appends, cut: &[usize], by| small_files(&writers, appends, cut, by).await;
        let all = run(9, &[], "one-append").await;
        assert_eq!(all, [1, 2, 3, 4, 5, 6, 7, 1, 2], "{writers:?}");
        let one = run(25, &[8], "one-append").await;
        let (first, later) = ((1..=15).collect::<Vec<_>>(), (9..=15).collect::<Vec<_>>());
        assert_eq!(one, [&first[..], &later, &[9, 1, 2]].concat(), "{writers:?}");
        let two = run(41, &[8, 24], "one-append").await;
        assert_eq!(two, [&first[..], &later, &later, &later, &[9, 10, 11, 1, 2]].concat(), "{writers:?}");
        let every = run(9, &[8], "every-append").await;
        assert_eq!(every, [1, 2, 3, 4, 5, 6, 7, 8, 1], "{writers:?}");
    }
}

/// One append drops what is past the retention. If its process ends before that, the shared writer leaves it alone until
/// it is the 17th. With `every-append`, the next one drops it.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_append_leaves_the_retention_to_the_one_whose_turn_it_is() {
    for (by, nth) in [("one-append", 17), ("every-append", 2)] {
        let (_dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let today = common::today();
        let rows = |time| [batch(time, 1, 1, 1, |_, _| 1.0)];
        let (t, _) = t.append(&rows(today - 60 * DAY), no_maintenance()).await.unwrap();
        let t = t.set_properties(&[("retention", Some("30d"))]).await.unwrap();
        let cut = AppendOptions { maintain_later: true, ..AppendOptions::default() };
        t.append(&rows(today), cut).await.unwrap();
        timelake::flush().await;

        let host = EngineHost::new(&lake);
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        let old = |e: &Entry| i64::from(time_partition(&e.file).unwrap()) < today / DAY - 30;
        let mut appends = 1;
        while state.live_files(&&host).await.unwrap().iter().any(old) {
            appends += 1;
            assert!(appends <= nth, "{by}");
            state = append(&&host, state, &rows(today + appends), &SharedAppend::default()).await.unwrap().0;
        }
        assert_eq!(appends, nth, "{by}");
    }
}

/// A device with a wrong clock sent a row from 100 years ahead. The partition of today still gets rows, so it isn't cold:
/// the shared writer merges its files in size tiers, as without that row.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_from_the_future_makes_no_partition_cold_for_the_shared_writer() {
    let today = chrono::Utc::now().timestamp_micros().div_euclid(DAY) * DAY;
    let rewritten = async |first: i64| {
        let (_dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        let mut files = vec![];
        for time in (0..7).chain([first]).chain(10..30) {
            let rows = [batch(today + time, 1, 1, 1, |_, _| 1.0)];
            let (next, report) = append(&&host, state, &rows, &SharedAppend::default()).await.unwrap();
            files.push(report.maintenance.map_or(0, |report| report.unwrap().files_rewritten));
            state = next;
        }
        files
    };
    let without = rewritten(-2 * DAY).await;
    assert!(without.contains(&8), "{without:?}");
    assert_eq!(rewritten(36_500 * DAY).await, without);
}

/// To a process with a clock that is behind, a partition isn't cold yet. It leaves its files, and another process merges
/// them: the 17th append, or with `every-append` the next one.
#[tokio::test(flavor = "multi_thread")]
async fn a_clock_that_is_behind_delays_the_merge_of_a_cold_partition() {
    for (by, nth) in [("one-append", 17), ("every-append", 2)] {
        let (_dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let today = chrono::Utc::now().timestamp_micros().div_euclid(DAY) * DAY;
        let rows = |time| [batch(time, 1, 1, 1, |_, _| 1.0)];
        for time in 0..2 {
            t.append(&rows(today - 5 * DAY + time), no_maintenance()).await.unwrap();
        }
        timelake::flush().await;
        let mut state = TableState::load(&&EngineHost::new(&lake), t.location()).await.unwrap();
        let old = |e: &&Entry| i64::from(time_partition(&e.file).unwrap()) == today / DAY - 5;
        let mut appends = 0;
        loop {
            // The first one's clock is 10 days behind.
            let host = if appends == 0 { EngineHost::with_clock(&lake, -10) } else { EngineHost::new(&lake) };
            appends += 1;
            state = append(&&host, state, &rows(today + appends), &SharedAppend::default()).await.unwrap().0;
            if state.live_files(&&host).await.unwrap().iter().filter(old).count() == 1 {
                break;
            }
            assert!(appends < nth, "{by}");
        }
        assert_eq!(appends, nth, "{by}");
    }
}

/// An append's snapshot says what the append does of the maintenance, and how late its rows go: the shared writer leaves
/// rollups to the engine. Without maintenance, or with `every-append`, it says nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_says_what_its_append_maintains() {
    for (by, says) in [("one-append", true), ("every-append", false)] {
        let (dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        timelake::flush().await;
        for (shared, maintain) in [(true, true), (false, true), (true, false), (false, false)] {
            let (lake, rows) = (reopen(&dir), [value(7)]);
            if shared {
                let (host, options) = (EngineHost::new(&lake), SharedAppend::default());
                let options = if maintain { options } else { shared_no_maintenance() };
                let state = TableState::load(&&host, t.location()).await.unwrap();
                append(&&host, state, &rows, &options).await.unwrap();
            } else {
                let options = if maintain { AppendOptions::default() } else { no_maintenance() };
                lake.table("iot.r").await.unwrap().append(&rows, options).await.unwrap();
            }
            timelake::flush().await;
            let t = reopen(&dir).table("iot.r").await.unwrap();
            let summary = &t.current_snapshot().unwrap().summary().additional_properties;
            let found = [summary::MAINTAINS, summary::NEWEST_TIME].map(|key| summary.get(key).cloned());
            let kind = if shared { "files" } else { "all" };
            let expected = [kind.to_string(), (T0 + 7).to_string()].map(|v| (says && maintain).then_some(v));
            assert_eq!(found, expected, "{by}, shared: {shared}, maintenance: {maintain}");
        }
    }
}

/// Rows whose maps and lists have other types than the table's, in the names, the kinds, and the sizes of other
/// programs: `value` for the map `m` and the list `l` of both devices.
fn nested_rows(second: i64, value: &ArrayRef, large: bool) -> RecordBatch {
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["k", "k"]));
    let keys = if large { arrow::compute::cast(&keys, &DataType::LargeUtf8).unwrap() } else { keys };
    let element = Arc::new(Field::new("item", value.data_type().clone(), true));
    let list = FixedSizeListArray::new(element, 1, value.clone(), None);
    let fields = [("keys", keys, false), ("values", value.clone(), true)];
    let fields = fields.map(|(name, a, nullable)| (Arc::new(Field::new(name, a.data_type().clone(), nullable)), a));
    let entries = StructArray::from(fields.to_vec());
    let entry = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    let map = MapArray::new(entry, OffsetBuffer::from_lengths([1, 1]), entries, None, false);
    let devices = batch(T0 + second * 1_000_000, 1, 1, 2, |_, _| 0.0);
    let columns: [(&str, ArrayRef); 4] = [
        ("time", devices.column(0).clone()),
        ("device", devices.column(1).clone()),
        ("m", Arc::new(map)),
        ("l", Arc::new(list)),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Both writers take rows whose maps and lists have other types than the table's, as long as every value fits, and
/// compact files from before another program gave them wider ones (#398).
#[tokio::test(flavor = "multi_thread")]
async fn maps_and_lists_of_other_types_are_converted() {
    let ints = |v: i32| Arc::new(Int32Array::from(vec![v, v + 1])) as ArrayRef;
    let longs = |v: i64| Arc::new(Int64Array::from(vec![v, v + 1])) as ArrayRef;
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &nested_rows(0, &ints(0), false).schema(), opts()).await.unwrap();
        let host = EngineHost::new(&lake);
        let add = async |rows: RecordBatch| {
            let table = reopen(&dir).table("iot.r").await.unwrap();
            let added = if shared {
                let state = TableState::load(&&host, table.location()).await.unwrap();
                append(&&host, state, &[rows], &shared_no_maintenance()).await.map(|_| ()).map_err(|e| e.to_string())
            } else {
                table.append(&[rows], no_maintenance()).await.map(|_| ()).map_err(|e| e.to_string())
            };
            timelake::flush().await;
            added
        };
        add(nested_rows(0, &ints(1), true)).await.unwrap();
        add(nested_rows(1, &longs(3), false)).await.unwrap();
        let too_large = add(nested_rows(2, &longs(3_000_000_000), false)).await.unwrap_err();
        assert!(too_large.contains("can't be cast to the table's"), "{too_large}");

        change_fields(&dir, &reopen(&dir).table("iot.r").await.unwrap(), |fields| {
            fields[2]["type"]["value"] = json!("long");
            fields[3]["type"]["element"] = json!("long");
        });
        add(nested_rows(2, &longs(3_000_000_000), true)).await.unwrap();
        add(nested_rows(3, &ints(5), true)).await.unwrap();
        let inexact: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 1.5]));
        let inexact = add(nested_rows(4, &inexact, true)).await.unwrap_err();
        assert!(inexact.contains("are not exactly"), "{inexact}");

        let sql = "SELECT m['k'], l[1] FROM iot.r ORDER BY time, device";
        let held = [1, 2, 3, 4, 3_000_000_000, 3_000_000_001, 5, 6];
        let mut files = vec![];
        for compacted in [false, true] {
            if compacted {
                let options = MaintainOptions { expire: false, ..MaintainOptions::default() };
                let report = if shared {
                    let state = TableState::load(&&host, t.location()).await.unwrap();
                    timelake_format::maintain::maintain(&&host, state, &options).await.unwrap().1
                } else {
                    reopen(&dir).table("iot.r").await.unwrap().maintain(options).await.unwrap().1
                };
                timelake::flush().await;
                assert_eq!((report.files_rewritten, report.files_written), (4, 1), "shared: {shared}, {report:?}");
            }
            let session = session(reopen(&dir));
            files.push(reopen(&dir).table("iot.r").await.unwrap().files().await.unwrap().len());
            let rows = rows(&session, sql).await;
            for column in 0..2 {
                let values = rows.iter().flat_map(|b| b.column(column).as_primitive::<Int64Type>().values().to_vec());
                assert_eq!(values.collect::<Vec<_>>(), held, "shared: {shared}, compacted: {compacted}");
            }
            let latest = session.latest("iot.r").await.unwrap().collect().await.unwrap();
            assert_eq!(latest.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        }
        assert_eq!(files, [4, 1]);
    }
}

/// The shared writer's maintenance leaves files to another process that replaced them first, and goes on with what is
/// left. If nothing is, it returns the version it was given (#337). The files can be gone from the store by then, with the
/// list of them, which the writer hasn't read (`unread`).
#[tokio::test(flavor = "multi_thread")]
async fn shared_maintenance_leaves_files_to_the_one_that_came_first() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    for (more, unread) in [(0, false), (2, false), (0, true), (2, true)] {
        let (dir, lake) = temp_lake();
        let options = if unread { expiring(1, "off") } else { opts() };
        let t = lake.create_table("iot.r", &schema(), options).await.unwrap();
        let host = EngineHost::new(&lake);
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        for i in 0..4 {
            let row = batch(T0 + i, 1, 1, 1, |_, _| 1.0);
            state = append(&&host, state, &[row], &shared_no_maintenance()).await.unwrap().0;
        }
        let host = EngineHost::new(&lake);
        if unread {
            state = TableState::load_version(&&host, t.location(), state.version).await.unwrap();
        }
        let other = reopen(&dir).table("iot.r").await.unwrap();
        let (mut newest, report) = other.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(report.objects_deleted > 0, unread, "{report:?}");
        for i in 0..more {
            let row = batch(T0 + 10 + i, 1, 1, 1, |_, _| 1.0);
            newest = newest.append(&[row], no_maintenance()).await.unwrap().0;
        }
        let given = state.version;
        let options = SharedMaintain { expire: false, ..SharedMaintain::default() };
        let (state, report) = maintain(&&host, state, &options).await.unwrap();
        if more == 0 {
            assert_eq!((state.version, report.is_noop()), (given, true), "{report:?}");
        } else {
            assert_eq!((state.version, report.files_rewritten), (newest.version() + 1, 3), "{report:?}");
        }
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4 + more);
    }
}

/// Recent rows in an old partition stay, in both writers, and so do their series in the last-value index: 0.7.0 went by
/// the name of the time column, which another program can have given to another column. The partition's other rows go.
#[tokio::test(flavor = "multi_thread")]
async fn retention_keeps_recent_rows_in_an_old_partition() {
    use timelake_format::append::write_files;
    use timelake_format::commit::{Change, commit};
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};
    use timelake_format::rows::{latest_of_sorted, sort_and_split};

    let today = common::today();
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        t.append(&[batch(today - 60 * DAY, 1, 1, 5, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let recent = batch(today - DAY, 1, 1, 3, |_, _| 2.0);
        let split = sort_and_split(&state.schema, &state.contract, &[recent], 0).unwrap();
        let latest = latest_of_sorted(&state.schema, &state.contract, &split).unwrap();
        let old = state.contract.chunk.unwrap().value(today - 60 * DAY).unwrap();
        let files = write_files(&&host, &state, Some(old), &split[0].1).await.unwrap();
        let files = files.into_iter().map(|(file, _)| file).collect();
        let none = std::collections::HashMap::<String, String>::new();
        commit(&&host, state, &Change::Append { files, latest, batch_ids: vec![] }, &none).await.unwrap();

        let t = reopen(&dir).table("iot.r").await.unwrap();
        t.set_properties(&[("retention", Some("30d"))]).await.unwrap();
        timelake::flush().await;
        let dropped = if shared {
            let state = TableState::load(&&host, t.location()).await.unwrap();
            let (_, report) = maintain(&&host, state, &SharedMaintain::default()).await.unwrap();
            (report.files_dropped, report.rows_dropped, report.partitions_dropped)
        } else {
            let t = reopen(&dir).table("iot.r").await.unwrap();
            let (_, report) = t.maintain(MaintainOptions::default()).await.unwrap();
            (report.files_dropped, report.rows_dropped, report.partitions_dropped)
        };
        timelake::flush().await;
        assert_eq!(dropped, (1, 5, 0), "shared: {shared}");
        let s = session(reopen(&dir));
        assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 3, "shared: {shared}");
        let latest = s.latest("iot.r").await.unwrap().collect().await.unwrap();
        assert_eq!(latest.iter().map(RecordBatch::num_rows).sum::<usize>(), 3, "shared: {shared}");
        let t = reopen(&dir).table("iot.r").await.unwrap();
        assert_eq!(t.contract().dropped_before, Some(today - 59 * DAY), "shared: {shared}");
    }
}

/// The shared writer's compaction leaves partitions past the retention as they are, until a longer one is set.
#[tokio::test(flavor = "multi_thread")]
async fn shared_compaction_leaves_partitions_past_the_retention() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let today = common::today();
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, t.location()).await.unwrap();
    for (i, age) in (0..).zip([60, 60, 2, 2]) {
        let rows = batch(today - age * DAY + i, 1, 1, 2, |_, _| 1.0);
        state = append(&&host, state, &[rows], &shared_no_maintenance()).await.unwrap().0;
    }
    for (retention, rewritten) in [("30d", 2), ("30d", 0), ("90d", 2)] {
        let t = reopen(&dir).table("iot.r").await.unwrap();
        t.set_properties(&[("retention", Some(retention))]).await.unwrap();
        timelake::flush().await;
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let options = SharedMaintain { retention: false, expire: false, ..SharedMaintain::default() };
        let (_, report) = maintain(&&host, state, &options).await.unwrap();
        assert_eq!((report.files_rewritten, report.more_to_compact), (rewritten, false), "{retention}: {report:?}");
    }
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
    let s = session(reopen(&dir));
    let before =
        rows(&s, "SELECT count(*) AS n, sum(device) AS d, sum(CAST(round(value * 7) AS BIGINT)) AS v FROM iot.r").await;
    let (_, report) =
        maintain(&&host, state, &SharedMaintain { expire: false, ..SharedMaintain::default() }).await.unwrap();
    assert_eq!((report.files_rewritten, report.files_written, report.rows_rewritten), (3, 1, 180_000));
    let s = session(reopen(&dir));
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

/// Twelve commits of one file each, then one of fourteen files, of which the last has later rows for the keys in all
/// the others. A run with a byte limit merges some of these files, and the next one the rest. Without the insertion
/// time, only the order of the files tells which row of a key is the later one (#362).
async fn compact_a_commit_of_many_files(shared: bool) {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let mut o = TableOptions { ingest_time: Some(false), ..opts() };
    for (setting, value) in [(property::TARGET_FILE_SIZE, "1"), (property::ROW_GROUP_ROWS, "10")] {
        o.properties.insert(setting.into(), value.into());
    }
    let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    for i in 0..12 {
        let earlier = batch(T0 + 130, 10, 1, 1, |_, _| f64::from(i));
        t = t.append(&[earlier], no_maintenance()).await.unwrap().0;
    }
    t = t.append(&[batch(T0, 140, 1, 1, |_, _| 100.0)], no_maintenance()).await.unwrap().0;
    assert_eq!(t.files().await.unwrap().len(), 12 + 14, "a file for each ten rows");
    // The files were large when they were written, and are small now.
    t.set_properties(&[("target-file-size-bytes", None)]).await.unwrap();

    let host = EngineHost::new(&lake);
    for (max_bytes, files) in [(Some(1), 1 + 14), (None, 1)] {
        if shared {
            let state = TableState::load(&&host, t.location()).await.unwrap();
            maintain(&&host, state, &SharedMaintain { max_bytes, ..SharedMaintain::default() }).await.unwrap();
        } else {
            let t = reopen(&dir).table("iot.r").await.unwrap();
            t.maintain(MaintainOptions { max_bytes, ..MaintainOptions::default() }).await.unwrap();
        }
        let lake = reopen(&dir);
        let s = session(lake.clone());
        assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r WHERE value < 100").await, 0, "earlier rows came back");
        assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r").await, 140);
        assert_eq!(lake.table("iot.r").await.unwrap().files().await.unwrap().len(), files);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_keeps_the_later_rows_of_a_commit_of_many_files() {
    compact_a_commit_of_many_files(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_compaction_keeps_the_later_rows_of_a_commit_of_many_files() {
    compact_a_commit_of_many_files(true).await;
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
async fn a_shared_commit_whose_metadata_landed_or_was_sent_again_is_the_commit() {
    for fault in [METADATA_LANDS_THEN_LOSES, METADATA_LANDS_THEN_FAILS, METADATA_FAILS_ONCE] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        host.faults.metadata_put.store(fault, Ordering::Relaxed);
        let o = SharedAppend { batch_id: Some("b1".into()), ..shared_no_maintenance() };
        let (_, report) = append(&&host, state, &[batch(T0, 2, 1, 2, |_, _| 1.0)], &o).await.unwrap();
        let c = report.commit;
        assert_eq!((c.version, c.attempts, c.duplicate), (t.version() + 1, 1, false), "fault {fault}");
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4, "fault {fault}");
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

/// An index that `timelake upgrade` 0.7.0 built isn't sorted, and an append to it could leave a series in it twice. The
/// shared writer's next append puts it right.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_append_repairs_an_index_that_an_old_upgrade_built() {
    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let of = |device: usize, time: i64, value: f64| batch(T0 + time, 1, 1, 10, |_, _| value).slice(device, 1);
    let rows = [of(4, 5, 4.0), of(3, 1, 0.0), of(2, 2, 2.0), of(3, 5, 3.0), of(1, 3, 1.0)];
    let (t, _) = t.append(&rows, no_maintenance()).await.unwrap();
    timelake::flush().await;
    let index = arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    let index = timelake_format::rows::with_ingest_time(&index, "_ingest_ts", T0).unwrap();
    let index = timelake_format::lvi::encode(&index).unwrap();
    lake.storage().write(&t.last_value_index().unwrap(), index.into()).await.unwrap();
    lake.storage().delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
    let latest = async || {
        let rows = session(reopen(&dir)).latest("iot.r").await.unwrap().collect().await.unwrap();
        let mut values = common::f64_values(&rows);
        values.sort_by(f64::total_cmp);
        values
    };
    assert_eq!(latest().await, [0.0, 1.0, 2.0, 3.0, 4.0]);
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    append(&&host, state, &[of(2, 6, 5.0)], &shared_no_maintenance()).await.unwrap();
    assert_eq!(latest().await, [1.0, 3.0, 4.0, 5.0]);
}

/// Commits a copy of the oldest data file of `iot.r` with Iceberg's Rust library.
async fn append_with_the_library(dir: &tempfile::TempDir) {
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};

    let table = reopen(dir).table("iot.r").await.unwrap();
    let files = table.files().await.unwrap();
    let oldest = &files.iter().min_by_key(|e| e.sequence_number).unwrap().data_file;
    let copy = oldest.file_path().replace(".parquet", "-copy.parquet");
    let storage = table.lake().storage();
    storage.write(&copy, storage.read(oldest.file_path()).await.unwrap()).await.unwrap();
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_format(DataFileFormat::Parquet)
        .file_path(copy)
        .partition(oldest.partition().clone())
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .record_count(oldest.record_count())
        .file_size_in_bytes(oldest.file_size_in_bytes())
        .build()
        .unwrap();

    let warehouse = HashMap::from([(MEMORY_CATALOG_WAREHOUSE.into(), dir.path().to_str().unwrap().into())]);
    let builder = MemoryCatalogBuilder::default().with_storage_factory(Arc::new(LocalFsStorageFactory));
    let catalog = builder.load("library", warehouse).await.unwrap();
    let id = TableIdent::new(NamespaceIdent::new("iot".into()), "r".into());
    catalog.create_namespace(id.namespace(), HashMap::new()).await.unwrap();
    // Its catalogs name the files of a table's metadata in another way.
    let named = format!("{}/metadata/00000-{}.metadata.json", table.location(), uuid::Uuid::nil());
    let metadata = storage.read(&metadata_uri(table.location(), table.version())).await.unwrap();
    storage.write(&named, metadata).await.unwrap();
    let registered = catalog.register_table(&id, named).await.unwrap();
    let transaction = Transaction::new(&registered);
    let transaction = transaction.fast_append().add_data_files([file]).apply(transaction).unwrap();
    let committed = transaction.commit(&catalog).await.unwrap();
    change_metadata(dir, &table, |metadata| *metadata = serde_json::to_value(committed.metadata()).unwrap());
}

/// Iceberg's `total-records` is optional, and the libraries go on without it, or count on from what is there. An append
/// doesn't take rows for none, which would start an index without their series, and has the right total again.
#[tokio::test(flavor = "multi_thread")]
async fn rows_that_no_total_counts_are_not_forgotten() {
    let totals = [None, Some("unknown"), Some("-5"), Some("0")];
    let cases = totals.into_iter().flat_map(|total| [(total, false), (total, true)]);
    for ((total, shared), library) in cases.map(|c| (c, false)).chain([((None, false), true), ((None, true), true)]) {
        let what = format!("total: {total:?}, shared writer: {shared}, library: {library}");
        let (dir, lake) = temp_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let table = table.append(&[batch(T0, 1, 1, 5, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        change_metadata(&dir, &table, |metadata| {
            let summary = metadata["snapshots"][0]["summary"].as_object_mut().unwrap();
            summary.retain(|key, _| !key.starts_with("total-") && !key.starts_with("timelake."));
            summary.extend(total.map(|total| ("total-records".into(), json!(total))));
        });
        if library {
            append_with_the_library(&dir).await;
            let table = reopen(&dir).table("iot.r").await.unwrap();
            let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
            assert_eq!((summary["added-records"].as_str(), summary.get("total-records")), ("5", None), "{what}");
        }

        let lake = reopen(&dir);
        let newer = [batch(T0 + 1, 1, 1, 2, |_, _| 2.0)];
        if shared {
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, table.location()).await.unwrap();
            append(&&host, state, &newer, &shared_no_maintenance()).await.unwrap();
        } else {
            lake.table("iot.r").await.unwrap().append(&newer, no_maintenance()).await.unwrap();
        }

        let lake = reopen(&dir);
        let latest = async || session(lake.clone()).latest("iot.r").await.unwrap().count().await.unwrap();
        assert_eq!(latest().await, 5, "{what}");
        let table = lake.table("iot.r").await.unwrap();
        assert_eq!(table.last_value_index(), None, "{what}");
        let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
        assert_eq!(summary["total-records"], if library { "12" } else { "7" }, "{what}");

        let (table, report) = table.upgrade(&UpgradeOptions::default()).await.unwrap();
        assert!(report.steps.contains(&UpgradeStep::BuildLastValueIndex), "{what}: {:?}", report.steps);
        assert!(table.last_value_index().is_some(), "{what}");
        assert_eq!(latest().await, 5, "{what}, after the upgrade");
    }
}

/// Without a total, an append starts an index in a table that retention emptied. If rows are left, `timelake upgrade`
/// builds it.
#[tokio::test(flavor = "multi_thread")]
async fn an_index_starts_where_no_rows_are() {
    for (shared, retained) in [(false, false), (false, true), (true, false), (true, true)] {
        let what = format!("shared writer: {shared}, rows left: {retained}");
        let (dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(timelake::property::RETENTION.into(), "30d".into());
        let table = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let now = chrono::Utc::now().timestamp_micros();
        let rows = |time, devices| batch(time, 1, 1, devices, |_, _| 1.0);
        let old = if retained { vec![rows(now - 90 * DAY, 5), rows(now, 1)] } else { vec![rows(now - 90 * DAY, 5)] };
        let table = table.append(&old, no_maintenance()).await.unwrap().0;
        let expire = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
        let (table, _) = table.maintain(expire).await.unwrap();
        change_metadata(&dir, &table, |metadata| {
            let current = metadata["current-snapshot-id"].clone();
            let mut snapshots = metadata["snapshots"].as_array_mut().unwrap().iter_mut();
            let snapshot = snapshots.find(|s| s["snapshot-id"] == current).unwrap();
            let summary = snapshot["summary"].as_object_mut().unwrap();
            assert_eq!(summary.remove("total-records"), Some(json!(if retained { "1" } else { "0" })), "{what}");
            summary.remove("timelake.last-value-index");
        });

        let lake = reopen(&dir);
        if retained {
            let (table, report) = lake.table("iot.r").await.unwrap().upgrade(&UpgradeOptions::default()).await.unwrap();
            assert!(report.steps.contains(&UpgradeStep::BuildLastValueIndex), "{what}: {:?}", report.steps);
            assert!(table.last_value_index().is_some(), "{what}");
        }
        if shared {
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, table.location()).await.unwrap();
            append(&&host, state, &[rows(now, 2)], &shared_no_maintenance()).await.unwrap();
        } else {
            lake.table("iot.r").await.unwrap().append(&[rows(now, 2)], no_maintenance()).await.unwrap();
        }
        let table = reopen(&dir).table("iot.r").await.unwrap();
        assert!(table.last_value_index().is_some(), "{what}");
        let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
        assert_eq!(summary["total-records"], if retained { "3" } else { "2" }, "{what}");
    }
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
    let query = match session(lake).sql("SELECT count(*) FROM iot.r").await {
        Ok(df) => df.collect().await.map(|_| ()),
        Err(e) => Err(e.into()),
    };
    let err = query.unwrap_err();
    assert!(err.to_string().contains("delete files"), "{err}");
}

/// A table that another program partitioned in its own way, or whose settings it changed so that they mean another
/// partitioning. Both writers say so (with `why`) and write nothing, and its rows can still be read.
async fn both_writers_refuse(options: TableOptions, change: impl FnOnce(&mut Value), why: &str) {
    let (dir, lake) = temp_lake();
    let mut t = lake.create_table("iot.r", &schema(), options).await.unwrap();
    for i in 0..3 {
        // Small files of one day, for a compaction.
        t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    }
    timelake::flush().await;
    change_metadata(&dir, &t, change);

    let lake = reopen(&dir);
    let t = lake.table("iot.r").await.unwrap();
    let files = || files_under(dir.path()).into_iter().collect::<HashSet<_>>();
    let before = files();
    let more = [batch(T0 + 9, 1, 1, 1, |_, _| 2.0)];
    let host = EngineHost::new(&lake);
    let shared = async {
        let state = TableState::load(&&host, t.location()).await?;
        append(&&host, state, &more, &shared_no_maintenance()).await
    };
    for error in [
        t.append(&more, no_maintenance()).await.unwrap_err().to_string(),
        t.maintain(MaintainOptions::default()).await.unwrap_err().to_string(),
        shared.await.unwrap_err().to_string(),
    ] {
        assert!(error.contains("iot") && error.contains(why), "{error}");
    }
    timelake::flush().await;
    assert_eq!(files(), before, "something was written");
    assert_eq!(scalar_i64(&session(lake), "SELECT count(*) FROM iot.r").await, 3);
}

/// Makes `fields` the table's partitioning, as another program does: `(source column's id, name, transform)`.
fn partition_by(metadata: &mut Value, fields: &[(i32, &str, &str)]) {
    let fields = fields.iter().zip(1001..).map(|((source, name, transform), id)| {
        json!({"source-id": source, "field-id": id, "name": name, "transform": transform})
    });
    let spec = json!({"spec-id": 1, "fields": fields.collect::<Vec<_>>()});
    metadata["partition-specs"].as_array_mut().unwrap().push(spec);
    metadata["default-spec-id"] = json!(1);
    metadata["last-partition-id"] = json!(1010);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_lost_its_partitions_is_not_written_to() {
    Box::pin(both_writers_refuse(opts(), |m| partition_by(m, &[]), "it is not partitioned")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_a_second_partition_field_is_not_written_to() {
    let fields = [(1, "time_day", "day"), (2, "device", "identity")];
    Box::pin(both_writers_refuse(opts(), |m| partition_by(m, &fields), "by day(time), identity(device)")).await;
}

/// The day would be written as the bucket's number, and readers would skip the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_partitioned_by_another_column_is_not_written_to() {
    Box::pin(both_writers_refuse(opts(), |m| partition_by(m, &[(2, "b", "bucket[16]")]), "by bucket[16](device)"))
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_partitioned_by_another_length_of_time_is_not_written_to() {
    Box::pin(both_writers_refuse(opts(), |m| partition_by(m, &[(1, "time_month", "month")]), "by month(time)")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_whose_chunk_setting_is_gone_is_not_written_to() {
    let remove = |m: &mut Value| {
        m["properties"].as_object_mut().unwrap().remove(property::CHUNK).unwrap();
    };
    Box::pin(both_writers_refuse(opts(), remove, "by day(time)")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_table_with_partitions_is_not_written_to() {
    let by_device = |m: &mut Value| partition_by(m, &[(2, "device", "identity")]);
    Box::pin(both_writers_refuse(TableOptions::default(), by_device, "by identity(device)")).await;
}

/// The partitioning is as it was again, but there are files of the other one, which a merge of manifests would list as
/// files of this one.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_files_of_another_partitioning_is_not_written_to() {
    use timelake_format::iceberg::{ManifestFile, read_manifest_list, write_manifest_list};

    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let (t, _) = t.append(&[batch(T0, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    let snapshot = t.metadata().current_snapshot().unwrap();
    let host = EngineHost::new(&lake);
    let list = (&&host).get(snapshot.manifest_list()).await.unwrap().unwrap();
    let mut manifests: Vec<ManifestFile> = read_manifest_list(&list).unwrap();
    manifests[0].partition_spec_id = 1;
    let list = write_manifest_list(&manifests, snapshot.snapshot_id(), None, snapshot.sequence_number()).unwrap();
    (&&host).put(snapshot.manifest_list(), list).await.unwrap();
    (&&host).delete(&[head_uri(t.location())]).await.unwrap();
    change_metadata(&dir, &t, |m| {
        partition_by(m, &[(1, "time_month", "month")]);
        m["default-spec-id"] = json!(0);
    });

    let lake = reopen(&dir);
    let t = lake.table("iot.r").await.unwrap();
    let before = files_under(dir.path()).len();
    let more = [batch(T0 + 9, 1, 1, 1, |_, _| 2.0)];
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    for error in [
        t.append(&more, no_maintenance()).await.unwrap_err().to_string(),
        append(&&host, state, &more, &shared_no_maintenance()).await.unwrap_err().to_string(),
    ] {
        assert!(error.contains("by month(time)"), "{error}");
    }
    timelake::flush().await;
    assert_eq!(files_under(dir.path()).len(), before, "something was written");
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
        assert_eq!(TableState::manifest(&&host, m).await.unwrap().len(), 1, "each writer's manifest reads back");
    }
    // Without the head, the engine reads the manifests too.
    timelake::flush().await;
    for head in files_under(dir.path()).into_iter().filter(|p| p.ends_with("timelake-head")) {
        std::fs::remove_file(head).unwrap();
    }
    assert_eq!(reopen(&dir).table("iot.r").await.unwrap().files().await.unwrap().len(), 2);
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
    let t = reopen(&dir).table("iot.r").await.unwrap();
    let (t, _) = t.append(&[rename(batch(T0 + 2 * DAY, 1, 1, 2, |_, _| 3.0))], no_maintenance()).await.unwrap();
    t.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 6);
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
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 50);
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
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 6);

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

/// Losing the race more than ten times isn't an error of an append: it goes in, once, when the others leave a gap.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_append_goes_in_after_many_lost_races() {
    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    timelake::flush().await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let races = 14;
    {
        let mut before = host.faults.before_publish.lock().unwrap();
        for _ in 0..races {
            let lake = reopen(&dir);
            before.push_back(Box::pin(async move {
                let t = lake.table("iot.r").await.unwrap();
                t.append(&[batch(T0 + DAY, 1, 1, 1, |_, _| 2.0)], no_maintenance()).await.unwrap();
            }));
        }
    }
    let (state, report) =
        append(&&host, state, &[batch(T0, 1, 1, 3, |_, _| 1.0)], &shared_no_maintenance()).await.unwrap();
    assert_eq!((report.commit.attempts, state.version), (races + 1, t.version() + races as u64 + 1));

    let lake = reopen(&dir);
    let t = lake.table("iot.r").await.unwrap();
    assert_eq!(t.files().await.unwrap().len(), races + 1);
    let s = session(lake);
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.r WHERE value = 1.0").await, 3);
}

/// An expiry that keeps losing the race to other writers gives up, as a commit does, and deletes
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn shared_expiry_gives_up_after_the_commit_timeout() {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(timelake::property::COMMIT_TIMEOUT.into(), "1s".into());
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
    assert!(matches!(err, WriteError::Conflict(ref m) if m.contains("kept committing first for 1.")), "{err}");
    // Besides the others' versions, only the list of what it would have deleted is new, one for all its attempts.
    let mut new = files_under(dir.path());
    new.retain(|path| !before.contains(path) && !path.to_string_lossy().ends_with(".metadata.json"));
    assert_eq!(new.len(), 1, "{new:?}");
    assert!(new[0].to_string_lossy().contains("timelake-expired-"), "{new:?}");
    assert!(before.iter().all(|path| path.exists()));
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
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 10);
    }
}

/// Maintenance from a version whose snapshots another run has expired since, files and all, still
/// deletes the files that are due: what is in use is read from the newest version.
#[tokio::test(flavor = "multi_thread")]
async fn waiting_files_are_deleted_from_a_stale_version() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::maintain;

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
        let list = due_list(&t, vec![orphan.clone()]);
        let uri = expired_files_uri(t.location(), 1, "u");
        lake.storage().write(&uri, list.to_json().unwrap().into()).await.unwrap();
        let report = if shared {
            maintain(&&host, stale_state, &expire_only).await.unwrap().1
        } else {
            stale.maintain(expire_only).await.unwrap().1
        };
        assert_eq!((report.snapshots_expired, report.objects_deleted), (0, 1), "shared: {shared}, {report:?}");
        assert!(!lake.storage().exists(&orphan).await.unwrap() && !lake.storage().exists(&uri).await.unwrap());
        assert_eq!(scalar_i64(&session(lake), "SELECT count(*) FROM iot.r").await, 8);
    }
}

/// Of the metadata files, expiry deletes only those older than the metadata log of the version it
/// commits, in the engine and the shared writer, and also with a log of one entry: commits rely on
/// the versions in the log having their files (see `Pruning`).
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

/// A list of `files` of `t` whose time has come.
fn due_list(t: &Table, files: Vec<String>) -> timelake_format::maintain::ExpiredFiles {
    let table_uuid = t.metadata().uuid().to_string();
    timelake_format::maintain::ExpiredFiles { table_uuid, delete_after_ms: 1, files }
}

/// Runs expiry on `iot.r` as another process would, by the shared writer or the engine.
async fn expire(dir: &tempfile::TempDir, shared: bool) -> Result<MaintainReport, String> {
    let lake = reopen(dir);
    let expire_only = expire_only();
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

    for o in lake.storage().list(location).await.unwrap() {
        if expired_files_due(&o.uri).is_some_and(|due| due > 1000) {
            let list = lake.storage().read(&o.uri).await.unwrap();
            lake.storage().write(&expired_files_uri(location, 1, uuid::Uuid::now_v7()), list).await.unwrap();
            lake.storage().delete(&o.uri).await.unwrap();
        }
    }
}

/// The files kept of a table that was dropped without them stay under the next one of the name, whose maintenance
/// deletes its own.
#[tokio::test(flavor = "multi_thread")]
async fn shared_maintenance_leaves_files_that_a_drop_kept() {
    let (dir, lake) = temp_lake();
    for first in [0, 100] {
        let mut o = expiring(1, "1h");
        o.properties.insert(timelake::property::METADATA_PREVIOUS_VERSIONS_MAX.into(), "2".into());
        // What the table before left, but for the head, which every table has under the same name.
        let mut kept = files_under(dir.path());
        kept.retain(|path| !path.ends_with("timelake-head"));
        let table = lake.create_table("iot.r", &schema(), o).await.unwrap();
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        for i in first..first + 8 {
            let state = TableState::load(&&host, table.location()).await.unwrap();
            shared_append(&host, &state, i).await.unwrap();
            let state = TableState::load(&&host, table.location()).await.unwrap();
            timelake_format::maintain::maintain(&&host, state, &MaintainOptions::default()).await.unwrap();
            make_lists_due(&lake, table.location()).await;
        }
        for file in &kept {
            assert!(file.exists(), "{} is gone", file.display());
        }
        assert_eq!(values(dir.path()).await, expected(first..first + 8));
        let versions = lake.storage().list(table.location()).await.unwrap().into_iter();
        let own = versions.filter_map(|o| metadata_version(&o.uri)).filter(|&version| version > table.version());
        assert!(own.count() < 8, "the table's own old versions are deleted");
        reopen(&dir).drop_table_keeping_files("iot.r").await.unwrap();
        timelake::flush().await;
    }
}

/// The values in the table that was dropped with a marker as version `marker`, and whose files were kept, after it is
/// taken back.
async fn taken_back(dir: &Path, marker: u64) -> Vec<f64> {
    let file = |version: u64| dir.join(format!("iot/r/metadata/v{version}.metadata.json"));
    let newest = files_under(dir).iter().filter_map(|path| metadata_version(path.to_str().unwrap())).max().unwrap();
    std::fs::copy(file(marker - 1), file(newest + 1)).unwrap();
    values(dir).await
}

/// A writer stands at any of its requests while another process appends value 50, or doesn't, drops the table without its
/// files, and creates the next one, or doesn't. If the writer's version was the table's by then, the files kept have
/// what it added, and it says so. If not, it says that the table is gone.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_leaves_what_a_drop_keeps() {
    use timelake_format::maintain::maintain;

    let compact = || MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
    for compacts in [false, true] {
        let (mut kept, mut lost) = ([0; 4], [0; 4]);
        for (request, case) in (1..).flat_map(|request| (0..4).map(move |case| (request, case))) {
            let (appends, creates) = (case & 1 == 1, case & 2 == 2);
            let (dir, lake) = temp_lake();
            let mut o = opts();
            o.properties.insert(timelake::property::COMPACT_MIN_FILES.into(), "2".into());
            let t = append_values(lake.create_table("iot.r", &schema(), o).await.unwrap(), 0..3).await;
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            host.faults.operations.store(0, Ordering::Relaxed);
            let (path, marker) = (dir.path().to_path_buf(), Arc::new(AtomicUsize::new(0)));
            let dropped = marker.clone();
            let beside = async move {
                let other = open(&path);
                let t = append_values(other.table("iot.r").await.unwrap(), 50..50 + i32::from(appends)).await;
                dropped.store(usize::try_from(t.version()).unwrap() + 1, Ordering::Relaxed);
                other.drop_table_keeping_files("iot.r").await.unwrap();
                if creates {
                    append_values(other.create_table("iot.r", &schema(), opts()).await.unwrap(), 200..202).await;
                }
            };
            *host.faults.before_operation.lock().unwrap() = Some((request, Box::pin(beside)));
            let result = if compacts {
                maintain(&&host, state, &compact()).await.map(drop)
            } else {
                shared_append(&host, &state, 3).await.map(drop)
            };
            let marker = u64::try_from(marker.load(Ordering::Relaxed)).unwrap();
            if marker == 0 {
                result.unwrap();
                break;
            }
            let what = format!("request {request}, compacts: {compacts}, appends: {appends}, creates: {creates}");
            let is_there = match &result {
                Ok(()) => true,
                Err(WriteError::CommitUnknown(e)) => {
                    assert!(e.contains("its files were kept. This version is one of them"), "{what}: {e}");
                    kept[case] += 1;
                    true
                }
                Err(WriteError::NotFound(_)) if !creates => false,
                Err(WriteError::Conflict(_)) if creates => false,
                Err(e) => panic!("{what}: {e}"),
            };
            lost[case] += usize::from(!is_there);
            if creates {
                assert_eq!(values(dir.path()).await, expected(200..202), "{what}");
            }
            let added = (is_there && !compacts).then_some(3);
            let left = expected((0..3).chain(added).chain(appends.then_some(50)));
            assert_eq!(taken_back(dir.path(), marker).await, left, "{what}: {result:?}");
        }
        assert!(kept.iter().chain(&lost).all(|&n| n > 0), "{kept:?}, {lost:?}");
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
        let s = session(reopen(&dir));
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
    use timelake_format::maintain::maintain;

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
        let list = due_list(&current, [in_use.clone(), vec![unused.clone()]].concat());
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
        assert_eq!(scalar_i64(&session(reopen(&dir)), count).await, 31);
        // The shared writer's version had no snapshot to expire. Its next run starts from the newest.
        expire(&dir, shared).await.unwrap();
        // A rollback can go to any snapshot the metadata has, so all their files had to stay.
        let after = reopen(&dir).table("iot.r").await.unwrap();
        let kept: Vec<i64> = after.metadata().snapshots().map(|s| s.snapshot_id()).collect();
        for &snapshot in &kept {
            after.rollback(snapshot).await.unwrap();
            timelake::flush().await;
            assert_eq!(scalar_i64(&session(reopen(&dir)), count).await, 31);
        }
        // To an expired one it can't, not even from a version that has it: the one before the run, and
        // the one of the writer left behind.
        let expired = current.metadata().snapshots().map(|s| s.snapshot_id()).find(|id| !kept.contains(id));
        let expired = expired.expect("the run expired a snapshot");
        let error = current.rollback(expired).await.err().map(|e| e.to_string());
        assert!(error.as_ref().is_some_and(|e| e.contains("snapshot")), "shared: {shared}, {error:?}");
        let expired = outdated.metadata().snapshots().map(|s| s.snapshot_id()).find(|id| !kept.contains(id));
        let error = outdated.rollback(expired.unwrap()).await.err().map(|e| e.to_string());
        assert!(error.is_some(), "shared: {shared}");
        assert_eq!(scalar_i64(&session(reopen(&dir)), count).await, 31);
    }
}

/// Without knowing what the newest version uses, a run deletes nothing and fails: when a manifest
/// list of it can't be read, and when no version of the table is there.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_deleted_when_what_is_in_use_is_unknown() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::maintain;

    for (shared, versions_missing) in [(false, false), (false, true), (true, false), (true, true)] {
        let (dir, lake) = temp_lake();
        leave_a_writer_behind(&dir, &lake, "1h").await;
        let current = reopen(&dir).table("iot.r").await.unwrap();
        let location = current.location();
        let state = TableState::load(&&EngineHost::new(&lake), location).await.unwrap();
        let unused = format!("{location}/data/unused.parquet");
        lake.storage().write(&unused, vec![0u8].into()).await.unwrap();
        let list = due_list(&current, vec![unused.clone()]);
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
        let expected = if versions_missing { "not found: " } else { "expiry deletes nothing" };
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
    // The listing that confirms its commit is right, and the ones before it deletes aren't.
    host.faults.listings.lock().unwrap().extend([u64::MAX, 1, 1]);
    let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    let error = maintain(&&host, state, &expire_only).await.err().map(|e| e.to_string());
    assert!(error.as_ref().is_some_and(|e| e.contains("can't tell which version is the table's newest")), "{error:?}");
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
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 3);
}

/// A list that can't be processed doesn't stop the others, nor the metadata files from being pruned:
/// one that is cut off, and one with a file that can't be deleted. Files in another store are left
/// out and counted. The run still fails, so that somebody looks at the lists that stay.
#[tokio::test(flavor = "multi_thread")]
async fn one_bad_list_does_not_stop_the_others() {
    use timelake_format::layout::expired_files_uri;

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
            let list = due_list(&t, files).to_json().unwrap();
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
        let list = due_list(&t, files).to_json().unwrap();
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
        let added = Change::Append { files: vec![file], latest: None, batch_ids: vec![] };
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
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
    }
}

/// Expiry takes the snapshots away that show what another program did to rows. Both writers write down the time of those
/// rows, in the commit that removes the snapshots. What Timelake's retention dropped isn't a change. A `delete` that
/// nothing tells from a drop by 0.7.0 is one of any time, since nobody can look at its files any more.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_record_what_expired_snapshots_changed() {
    use serde_json::{Value, json};

    const RECORD: &str = "timelake.changed-rows";
    let today = common::today() / DAY;
    let day = |age: i64| (today - age) * DAY;
    let time = json!({ "start": day(9) / 1000, "end": day(9) / 1000 + 60_001 });
    let (nothing, that_time) = (Value::Null, json!([{ "commit": 4, "time": time }]));
    // Whether the snapshot and the one before it keep what Timelake writes in summaries, its operation, and what is
    // recorded.
    for (own, parent, operation, want) in [
        (true, true, "delete", &nothing),
        (false, true, "delete", &that_time),
        (false, false, "delete", &json!([{ "commit": 4 }])),
        (false, true, "overwrite", &that_time),
        (true, true, "overwrite", &that_time),
        (false, true, "replace", &nothing),
    ] {
        let case = format!("{operation}, own: {own}, parent: {parent}");
        let mut records = vec![];
        for shared in [false, true] {
            let (dir, lake) = temp_lake();
            let mut options = expiring(1, "off");
            options.chunk = Some("1d".parse().unwrap());
            let mut t = lake.create_table("iot.r", &schema(), options).await.unwrap();
            for age in [9, 5, 1] {
                t = t.append(&[batch(day(age), 2, 60_000_000, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
            }
            let t = t.set_properties(&[("retention", Some("7d"))]).await.unwrap();
            let o = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
            assert_eq!(t.maintain(o).await.unwrap().1.partitions_dropped, 1);
            timelake::flush().await;
            edit_metadata(&dir, |metadata| {
                let snapshots = metadata["snapshots"].as_array_mut().unwrap();
                snapshots.sort_by_key(|s| std::cmp::Reverse(s["sequence-number"].as_i64()));
                snapshots[0]["summary"]["operation"] = json!(operation);
                for (snapshot, _) in snapshots.iter_mut().zip([own, parent]).filter(|(_, keep)| !keep) {
                    snapshot["summary"].as_object_mut().unwrap().retain(|key, _| !key.starts_with("timelake."));
                }
            });
            let t = reopen(&dir).table("iot.r").await.unwrap();
            t.append(&[batch(day(1), 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
            timelake::flush().await;
            let report = expire(&dir, shared).await.unwrap();
            assert_eq!(report.snapshots_expired, 4, "{case}, shared: {shared}");
            let t = reopen(&dir).table("iot.r").await.unwrap();
            // The version before has the snapshots, and no record yet.
            assert_eq!(t.metadata().snapshots().count(), 1);
            let mut record: Value = serde_json::from_str(&t.metadata().properties()[RECORD]).unwrap();
            assert!(record.as_object_mut().unwrap().remove("snapshot").is_some());
            assert_eq!(record["changes"], *want, "{case}, shared: {shared}");
            assert_eq!((&record["from"], &record["to"]), (&json!(0), &json!(4)), "{case}, shared: {shared}");
            records.push(record);
        }
        assert_eq!(records[0], records[1], "{case}");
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
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 2);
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
/// wait, and metadata files are old enough to go. The engine's own test is next to its code.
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
    let mut o = expiring(1, "1h");
    o.properties.insert("write.metadata.previous-versions-max".into(), "2".into());
    let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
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
            assert_eq!(metadata_versions(dir.path()).len(), 4);
            break;
        }
        // Those left lead up to the newest version.
        let there = metadata_versions(dir.path());
        assert!(there.len() >= 4 && there.windows(2).all(|two| two[0] + 1 == two[1]), "{case}: {there:?}");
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
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
}

/// The first listing after which a version's snapshots turn out to be gone isn't the end: another
/// run expired them, and a newer version doesn't have them. But a run doesn't look for ever.
#[tokio::test(flavor = "multi_thread")]
async fn the_check_looks_again_when_the_newest_version_moved_on() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::maintain;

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
        let list = due_list(&t, vec![unused.clone()]);
        lake.storage().write(&expired_files_uri(t.location(), 1, "u"), list.to_json().unwrap().into()).await.unwrap();

        // The run starts from version 6, which has no snapshot to expire, and takes that version and
        // later ones for the newest, whose snapshots are gone.
        let host = EngineHost::new(&lake);
        let state = TableState::load_version(&&host, t.location(), 6).await.unwrap();
        host.faults.listings.lock().unwrap().extend(outdated_listings);
        let expire_only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let result = maintain(&&host, state, &expire_only).await;
        assert_eq!(result.is_ok(), deletes, "{:?}", result.err());
        assert_eq!(lake.storage().exists(&unused).await.unwrap(), !deletes);
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 17);
    }
}

/// Another writer compacts and expires between a run's publishing and its check, and leaves the
/// files it replaced on a due list. The version the run published still uses them, so they stay, and
/// so does the list, which may be the only thing that knows them: the next run deletes both. What
/// the run has read of the table isn't read again, neither after a lost race nor for the check.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_stays_while_the_version_just_published_uses_its_files() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::maintain;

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
    let bytes = due_list(&t, files.clone()).to_json().unwrap();
    host.faults.after_metadata_put.set(async move {
        let mut contents = vec![];
        for file in &files {
            contents.push(other.storage().read(file).await.unwrap());
        }
        other.table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
        timelake::flush().await;
        // As if that run had been cut short before deleting them.
        for (file, bytes) in files.into_iter().zip(contents) {
            other.storage().write(&file, bytes).await.unwrap();
        }
        other.storage().write(&uri, bytes.into()).await.unwrap();
    });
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
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 4);
}

/// The lists of expired files in the table at `location`.
async fn lists(lake: &Lake, location: &str) -> Vec<String> {
    let objects = lake.storage().list(location).await.unwrap().into_iter().map(|o| o.uri);
    objects.filter(|uri| timelake_format::layout::expired_files_due(uri).is_some()).collect()
}

/// A table that expires all but its newest snapshot, with a metadata log of 2 entries, so that
/// expiry at version V deletes the metadata files below V - 3.
fn short_log() -> timelake::TableOptions {
    let mut o = expiring(1, "off");
    o.properties.insert("write.metadata.previous-versions-max".into(), "2".into());
    o
}

/// A writer with Timelake 0.7.0 that goes on with a dropped table writes its versions and its head beside
/// the new table, and a load by name can then give the old one. An expiry with nothing to commit, but
/// with a list of the old table to work through, can't tell what that uses, and deletes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_that_loaded_a_dropped_table_leaves_its_lists() {
    use timelake_format::layout::expired_files_uri;

    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let old = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..6).await;
        timelake::flush().await;
        let storage = lake.storage();
        let mut written = vec![];
        // Two versions in a row: a single one above a gap would be passed over.
        for uri in [head_uri(old.location()), metadata_uri(old.location(), 6), metadata_uri(old.location(), 7)] {
            written.push((storage.read(&uri).await.unwrap(), uri));
        }
        recreate_without_a_marker(dir.path(), opts(), 3).await;
        let (file, list) = (format!("{}/data/old.parquet", old.location()), expired_files_uri(old.location(), 1, "u"));
        let list_bytes = due_list(&old, vec![file.clone()]).to_json().unwrap();
        written.extend([(vec![0].into(), file.clone()), (list_bytes.into(), list.clone())]);
        for (bytes, uri) in written {
            storage.write(&uri, bytes).await.unwrap();
        }
        assert_eq!(reopen(&dir).table("iot.r").await.unwrap().version(), 7, "the old one");
        let result = expire(&dir, shared).await;
        assert!(result.as_ref().is_err_and(|e| e.contains("is missing")), "shared: {shared}, {result:?}");
        for uri in [&file, &list, &metadata_uri(old.location(), 4)] {
            assert!(storage.exists(uri).await.unwrap(), "shared: {shared}, {uri}");
        }
    }
}

/// The two files that each commit overwrites.
const POINTERS: [&str; 2] = ["version-hint.text", "timelake-head"];

fn pointer(dir: &Path, name: &str) -> Vec<u8> {
    std::fs::read(dir.join("iot/r/metadata").join(name)).unwrap()
}

/// Both writers, each as a new process, find the table with the values `there`, and append to it.
async fn both_writers_go_on(dir: &Path, location: &str, mut there: Vec<f64>, case: &str) {
    let host = EngineHost::new(&open(dir));
    let mut state = TableState::load(&&host, location).await.unwrap();
    let rows: u64 = state.live_files(&&host).await.unwrap().iter().map(|entry| entry.file.record_count).sum();
    assert_eq!(rows, there.len() as u64, "{case}");
    shared_append(&host, &state, 300).await.unwrap();
    append_values(open(dir).table("iot.r").await.unwrap(), 301..302).await;
    there.extend([300.0, 301.0]);
    assert_eq!(values(dir).await, there, "{case}");
}

/// #293 for the shared writer: right before each operation of an expiry in turn, the table is dropped
/// and created again, with fewer and with more versions than the old one. The new one keeps its rows, and all
/// its files. Without a marker, that isn't so if the operation is the one that deletes metadata files: nothing
/// can call that back. The expiry reads manifests several at a time, so the others go on meanwhile. It writes the version
/// hint and the head at the same time, too: the one that it was to write arrives beside the new table, where no reader or
/// writer may go by it.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_expiry_deletes_nothing_of_a_table_created_meanwhile() {
    use timelake_format::maintain::maintain;

    for (appends, marked) in [0, 3, 12].into_iter().flat_map(|n| [(n, true), (n, false)]) {
        let (mut too_late, mut manifests, mut while_reading) = (0, 0, 0);
        let mut late_pointers = vec![];
        for operation in 1.. {
            let (dir, lake) = temp_lake();
            let t = append_values(lake.create_table("iot.r", &schema(), short_log()).await.unwrap(), 0..6).await;
            let host = EngineHost::new(&lake);
            let state = TableState::load(&&host, t.location()).await.unwrap();
            host.faults.operation_names.lock().unwrap().clear();
            host.faults.operations.store(0, Ordering::Relaxed);
            let (path, there) = (dir.path().to_path_buf(), Arc::<Mutex<Vec<_>>>::default());
            let (files, recreated) = (there.clone(), Arc::new(AtomicBool::new(false)));
            let own_pointers = Arc::<Mutex<[Vec<u8>; 2]>>::default();
            let own = own_pointers.clone();
            let done = recreated.clone();
            let recreate = async move {
                if marked {
                    recreate(path.clone(), appends).await;
                } else {
                    recreate_without_a_marker(&path, opts(), appends).await;
                }
                timelake::flush().await;
                // Without those that the old process is writing: the local store gives a file its name once it is complete.
                let complete = |file: &PathBuf| !file.to_string_lossy().contains('#');
                files.lock().unwrap().extend(files_under(&path).into_iter().filter(complete));
                *own.lock().unwrap() = POINTERS.map(|name| pointer(&path, name));
                done.store(true, Ordering::Relaxed);
            };
            let recreate = recreate.boxed().shared();
            *host.faults.before_operation.lock().unwrap() = Some((operation, recreate.clone().boxed()));
            let result = maintain(&&host, state, &expire_only()).await;
            let names = host.faults.operation_names.lock().unwrap().clone();
            let Some(name) = names.get(operation - 1) else {
                result.unwrap();
                assert!(names.len() > 15 && too_late == 1, "{names:?}");
                assert!(manifests > 5 && while_reading > 0, "{while_reading} of {manifests}");
                assert_eq!(late_pointers, POINTERS);
                break;
            };
            if name.starts_with("get") && name.contains(".avro") {
                manifests += 1;
                while_reading += usize::from(recreated.load(Ordering::Relaxed));
            }
            // An expiry that fails drops the reads that it has started beside the one that failed. If the operation was
            // among them, the other process is only half done here.
            recreate.await;
            if !names[..operation].iter().any(|name| name.starts_with("delete")) {
                assert!(result.is_err(), "replaced before the first delete, before {name}: {result:?}");
            }
            if name.starts_with("delete") && name.contains(".metadata.json") {
                too_late += 1;
                if !marked {
                    continue;
                }
            }
            let expected: Vec<f64> = (200..200 + appends).map(f64::from).collect();
            let case = format!("{appends} appends, {marked}, before {name}, {result:?}");
            assert_eq!(values(dir.path()).await, expected, "{case}");
            let gone: Vec<_> = there.lock().unwrap().iter().filter(|file| !file.exists()).cloned().collect();
            assert_eq!(gone, Vec::<PathBuf>::new(), "{case}");
            let late = POINTERS.iter().position(|pointer| name.starts_with("put") && name.ends_with(pointer));
            if let Some(late) = late {
                assert_ne!(pointer(dir.path(), POINTERS[late]), own_pointers.lock().unwrap()[late], "{case}");
                late_pointers.push(POINTERS[late]);
                both_writers_go_on(dir.path(), t.location(), expected, &case).await;
            }
        }
    }
}

/// A manifest list or manifest that can't be read ends a shared expiry before it deletes anything, though others are
/// being read at the same time: those of its own version before it commits, and, if another writer has committed since,
/// those of the newest version after.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_expiry_that_fails_to_read_deletes_nothing() {
    use timelake_format::maintain::maintain;

    let (mut before, mut after) = (0, 0);
    for operation in 1.. {
        let (dir, lake) = temp_lake();
        let t = append_values(lake.create_table("iot.r", &schema(), short_log()).await.unwrap(), 0..6).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        host.faults.operation_names.lock().unwrap().clear();
        host.faults.operations.store(0, Ordering::Relaxed);
        host.faults.fail_operation.store(operation, Ordering::Relaxed);
        let path = dir.path().to_path_buf();
        // Two versions, as many as the newest one says it goes back to.
        host.faults.after_metadata_put.set(async move {
            append_values(open(&path).table("iot.r").await.unwrap(), 6..8).await;
        });
        let result = maintain(&&host, state, &expire_only()).await.map(|(_, report)| report);
        let names = host.faults.operation_names.lock().unwrap().clone();
        let deletes = names.iter().filter(|name| name.starts_with("delete")).count();
        let Some(name) = names.get(operation - 1) else {
            assert!(result.unwrap().objects_deleted > 0 && deletes > 0, "{names:?}");
            break;
        };
        if !(name.starts_with("get") && name.contains(".avro")) {
            continue;
        }
        assert!(result.as_ref().is_err_and(|e| e.to_string().contains("injected failure")), "{name}: {result:?}");
        assert_eq!(deletes, 0, "{name}: {names:?}");
        let committed =
            names[..operation].iter().any(|name| name.starts_with("put") && name.ends_with(".metadata.json"));
        let others = usize::from(names.len() > operation);
        if committed { after += others } else { before += others }
    }
    // How many there are depends on which file is there first: at least 4 and 1 in 40 runs side by side.
    assert!(before > 0 && after > 0, "failed while others were read: {before} before the commit, {after} after");
}

/// Writes the metadata file of version `from` of table `iot.<table>` as those of `iot.r`'s versions `to`.
fn copy_version(dir: &Path, table: &str, from: u64, to: std::ops::RangeInclusive<u64>) {
    let file = |table: &str, version: u64| dir.join(format!("iot/{table}/metadata/v{version}.metadata.json"));
    let from = std::fs::read(file(table, from)).unwrap();
    for version in to {
        std::fs::write(file("r", version), &from).unwrap();
    }
}

/// Each request to delete metadata files goes out only while the table is there: one that was dropped
/// without a marker and created again after the first keeps the files the second would name.
#[tokio::test(flavor = "multi_thread")]
async fn a_drop_between_two_shared_deletes_ends_the_pruning() {
    use timelake_format::maintain::maintain;

    let is_prune = |name: &String| name.starts_with("delete") && name.contains(".metadata.json");
    let mut after_first = None;
    for drops in [false, true] {
        let (dir, lake) = temp_lake();
        let t = append_values(lake.create_table("iot.r", &schema(), short_log()).await.unwrap(), 0..3).await;
        // As if it had 600 versions.
        copy_version(dir.path(), "r", 3, 5..=599);
        copy_version(dir.path(), "r", 4, 600..=600);
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        assert_eq!(state.version, 600);
        host.faults.operation_names.lock().unwrap().clear();
        host.faults.operations.store(0, Ordering::Relaxed);
        if drops {
            let path = dir.path().to_path_buf();
            let work = async move {
                recreate_without_a_marker(&path, opts(), 3).await;
                copy_version(&path, "r", 4, 251..=260);
            };
            *host.faults.before_operation.lock().unwrap() = Some((after_first.unwrap(), work.boxed()));
        }
        maintain(&&host, state, &expire_only()).await.unwrap();
        let names = host.faults.operation_names.lock().unwrap().clone();
        let prunes = names.iter().filter(|name| is_prune(name)).count();
        assert_eq!(prunes, if drops { 1 } else { 3 }, "{names:?}");
        assert_eq!((251..=260).filter(|v| has_version(dir.path(), *v)).count(), if drops { 10 } else { 0 });
        after_first = names.iter().position(is_prune).map(|first| first + 2);
        // The oldest go first: a process on an old version finds the way to the newest.
        let first = names.iter().find(|name| is_prune(name)).unwrap();
        assert!(first.contains("/v1.metadata.json") && !first.contains("/v251.metadata.json"), "{first}");
    }
}

/// Expiry keeps the newest marker: it says that the numbers up to its own are used up. What is below it
/// belongs to no table that is there, and goes, whoever wrote it: versions of the dropped table, and an
/// older marker. A writer that still has the dropped table open finds that out as before.
#[tokio::test(flavor = "multi_thread")]
async fn expiry_keeps_the_marker_of_the_table_before() {
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let old = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..6).await;
        let kept = |v: u64| dir.path().join(format!("iot/r/metadata/v{v}.metadata.json"));
        let version = std::fs::read(kept(7)).unwrap();
        lake.drop_table("iot.r").await.unwrap();
        assert_eq!(marker(dir.path()), Some(8));
        let new = open(dir.path()).create_table("iot.r", &schema(), short_log()).await.unwrap();
        let new = append_values(new, 200..210).await;
        assert_eq!(new.version(), 19);
        for late in [3, 5, 6, 7] {
            std::fs::write(kept(late), &version).unwrap();
        }
        std::fs::copy(kept(8), kept(4)).unwrap();
        expire(&dir, shared).await.unwrap();
        timelake::flush().await;
        assert_eq!(metadata_versions(dir.path()), [8, 17, 18, 19, 20], "shared: {shared}");
        assert_eq!(marker(dir.path()), Some(8));
        // Its own versions next to the marker are gone.
        let error = old.append(&[value(7)], no_maintenance()).await.unwrap_err();
        assert!(matches!(error, timelake::Error::Conflict(_)), "shared: {shared}, {error}");
        assert_eq!(values(dir.path()).await, (200..210).map(f64::from).collect::<Vec<_>>());
        expire(&dir, shared).await.unwrap();
        assert_eq!(marker(dir.path()), Some(8), "shared: {shared}");
    }
}

/// The lists of a table that was at the same place, which a writer still running can leave, stay with
/// their files. A run can't tell whether that table uses them.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_of_another_table_stays() {
    use timelake_format::layout::expired_files_uri;

    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let other = lake.create_table("iot.other", &schema(), opts()).await.unwrap();
        let t = lake.create_table("iot.r", &schema(), short_log()).await.unwrap();
        let t = append_values(t, 0..6).await;
        let file = |name: &str| format!("{}/data/{name}.parquet", t.location());
        for (i, (table, name)) in [(&other, "others"), (&t, "ours"), (&other, "more")].into_iter().enumerate() {
            lake.storage().write(&file(name), vec![0u8].into()).await.unwrap();
            let list = due_list(table, vec![file(name)]).to_json().unwrap();
            lake.storage().write(&expired_files_uri(t.location(), 1, i), list.into()).await.unwrap();
        }
        let report = expire(&dir, shared).await.unwrap();
        assert_eq!((report.objects_kept, report.objects_outside), (0, 0), "shared: {shared}, {report:?}");
        for (i, name, left) in [(0, "others", true), (1, "ours", false), (2, "more", true)] {
            let list = expired_files_uri(t.location(), 1, i);
            assert_eq!(lake.storage().exists(&file(name)).await.unwrap(), left, "{name}, shared: {shared}");
            assert_eq!(lake.storage().exists(&list).await.unwrap(), left, "{name}, shared: {shared}");
        }
    }
}

/// Files of two tables can be at one place: a writer of 0.7.0 goes on beside a new table with the
/// versions of the dropped one, and a newer Timelake from there (#256). Expiry deletes those of its
/// own table only, wherever the others are, and goes on doing so.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_deletes_metadata_files_of_its_own_table_only() {
    // The versions that another table has, and one that isn't there.
    let cases: [(&[u64], Option<u64>); 7] = [
        (&[], None),
        (&[1], None),
        (&[1, 2, 3, 4], Some(5)),
        (&[1, 2, 3, 4, 5, 6, 7, 8, 9], None),
        (&[4, 5, 6], None),
        (&[1, 2, 5, 9], None),
        (&[3, 4, 8, 9], Some(6)),
    ];
    for (shared, (others, missing)) in [false, true].into_iter().flat_map(|s| cases.map(|c| (s, c))) {
        let (dir, lake) = temp_lake();
        let other = lake.create_table("iot.other", &schema(), opts()).await.unwrap();
        let t = lake.create_table("iot.r", &schema(), short_log()).await.unwrap();
        assert_eq!(append_values(t, 1..12).await.version(), 12);
        let file = |version: u64| dir.path().join(format!("iot/r/metadata/v{version}.metadata.json"));
        // The appends expired nothing yet, so every version is there.
        for &version in others {
            copy_version(dir.path(), "other", other.version(), version..=version);
        }
        if let Some(version) = missing {
            std::fs::remove_file(file(version)).unwrap();
        }
        // The second time, the files of the other table are still there, and more of its own to delete.
        for (newest, rows) in [(13, 11), (17, 14)] {
            let report = expire(&dir, shared).await.unwrap();
            let case = format!("{others:?} of another table, without {missing:?}, shared: {shared}, {report:?}");
            assert!(report.snapshots_expired > 0, "{case}");
            let there: Vec<u64> = (1..=newest).filter(|v| file(*v).exists()).collect();
            assert_eq!(there, others.iter().copied().chain(newest - 3..=newest).collect::<Vec<_>>(), "{case}");
            assert_eq!(values(dir.path()).await.len(), rows, "{case}");
            append_values(reopen(&dir).table("iot.r").await.unwrap(), 20..23).await;
        }
    }
}

/// A file in the middle of the table's versions that says it is of another table stays, however
/// little else it says and however often expiry runs, and the table's own go on both sides of it. A
/// version that marks where a dropped table ended can count on that. So does a file that doesn't say
/// whose it is: one without a `table-uuid`, one cut short, or an empty one.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_of_another_table_among_the_own_ones_stays() {
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let t = append_values(lake.create_table("iot.r", &schema(), short_log()).await.unwrap(), 1..12).await;
        assert_eq!(t.version(), 12);
        let others = [
            (3, r#"{"table-uuid":"0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"}"#),
            (5, r#"{"format-version":2,"location":"somewhere"}"#),
            (6, r#"{"format-version":2,"table-uu"#),
            (8, r#"{"table-uuid":"0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d","form"#),
            (9, ""),
        ];
        let file = |version: u64| dir.path().join(format!("iot/r/metadata/v{version}.metadata.json"));
        for (version, content) in others {
            std::fs::write(file(version), content).unwrap();
        }
        for newest in [13, 17, 21] {
            expire(&dir, shared).await.unwrap();
            let there: Vec<u64> = others.iter().map(|(version, _)| *version).chain(newest - 3..=newest).collect();
            assert_eq!(metadata_versions(dir.path()), there, "shared: {shared}");
            for (version, content) in others {
                assert_eq!(std::fs::read_to_string(file(version)).unwrap(), content, "shared: {shared}");
            }
            append_values(reopen(&dir).table("iot.r").await.unwrap(), 20..23).await;
        }
    }
}

/// Processes with Timelake 0.7.0 go on with a table that was dropped with it and created again, and leave
/// versions of it below and above the new table's, with its hint and head. A process that opens the old
/// table there and maintains it, on its own or after an append, deletes nothing of the new one.
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_of_a_dropped_table_deletes_nothing_of_the_new_one() {
    for (shared, inline) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("shared: {shared}, inline: {inline}");
        let (dir, lake) = temp_lake();
        let old = append_values(lake.create_table("iot.r", &schema(), short_log()).await.unwrap(), 0..41).await;
        assert_eq!(old.version(), 42);
        let left: Vec<_> = files_under(dir.path())
            .into_iter()
            .filter(|f| metadata_version(f.to_str().unwrap()).is_none_or(|v| matches!(v, 5..=7 | 40..=42)))
            .map(|f| (std::fs::read(&f).unwrap(), f))
            .collect();
        let mut o = short_log();
        o.properties.insert("write.metadata.previous-versions-max".into(), "20".into());
        let new = recreate_without_a_marker(dir.path(), o, 27).await;
        let new = new.maintain(expire_only()).await.unwrap().0;
        timelake::flush().await;
        assert_eq!(metadata_versions(dir.path()), (8..=29).collect::<Vec<_>>(), "{case}");
        let own = files_under(dir.path());
        for (content, file) in left {
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        }

        let (version, report) = maintain_as_another_process(&dir, shared, inline).await;
        assert!(version > 42 && report.snapshots_expired > 0, "{case}: v{version}, {report:?}");
        let there = metadata_versions(dir.path());
        let kept = [8..=29, version - 3..=version].into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(there, kept, "{case}: the old table's own files go");
        let pointers = ["version-hint.text", "timelake-head"];
        let gone = own.iter().filter(|f| !f.exists() && !pointers.iter().any(|p| f.ends_with(p)));
        assert_eq!(gone.collect::<Vec<_>>(), Vec::<&PathBuf>::new(), "{case}");

        // The process that has the new table goes on without the versions of the old one above it.
        for version in there.into_iter().filter(|&v| v > new.version()) {
            std::fs::remove_file(dir.path().join(format!("iot/r/metadata/v{version}.metadata.json"))).unwrap();
        }
        let (t, report) = append_values(new, 227..228).await.maintain(expire_only()).await.unwrap();
        assert!(report.snapshots_expired > 0, "{case}: {report:?}");
        let ours: Vec<_> = (t.version() - 21..=t.version()).collect();
        assert_eq!(metadata_versions(dir.path()), ours, "{case}");
        assert_eq!(values(dir.path()).await, expected(200..228), "{case}");
    }
}

/// Opens `iot.r` as another process would, and expires its snapshots, after an append if `inline`.
/// Returns the version it is at then.
async fn maintain_as_another_process(dir: &tempfile::TempDir, shared: bool, inline: bool) -> (u64, MaintainReport) {
    use timelake_format::maintain::maintain;

    let lake = reopen(dir);
    let t = lake.table("iot.r").await.unwrap();
    let host = EngineHost::new(&lake);
    let done = match (shared, inline) {
        (false, false) => t.maintain(expire_only()).await.map(|(t, report)| (t.version(), report)).unwrap(),
        (false, true) => {
            let (t, result) = t.append(&[value(300)], AppendOptions::default()).await.unwrap();
            (t.version(), result.maintenance.unwrap().unwrap())
        }
        (true, _) => {
            let state = TableState::load(&&host, t.location()).await.unwrap();
            if inline {
                let (state, result) = append(&&host, state, &[value(300)], &SharedAppend::default()).await.unwrap();
                (state.version, result.maintenance.unwrap().unwrap())
            } else {
                let (state, report) = maintain(&&host, state, &expire_only()).await.unwrap();
                (state.version, report)
            }
        }
    };
    timelake::flush().await;
    done
}

/// #313: what a metadata file that can't be read or deleted leaves behind leads up to the newest
/// version in the shared writer too. The run reports the error, and a later one does the rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_metadata_file_that_cannot_go_keeps_those_above_it_from_the_shared_writer() {
    use timelake_format::maintain::maintain;

    for unreadable in [true, false] {
        let (dir, lake) = temp_lake();
        let t = append_values(lake.create_table("iot.r", &schema(), short_log()).await.unwrap(), 0..11).await;
        let host = EngineHost::new(&lake);
        let bad = if unreadable { &host.faults.unreadable } else { &host.faults.undeletable };
        *bad.lock().unwrap() = Some("/v5.metadata.json");
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let error = maintain(&&host, state, &expire_only()).await.unwrap_err();
        assert!(error.to_string().contains("injected refusal"), "unreadable: {unreadable}: {error}");
        assert_eq!(metadata_versions(dir.path()), (5..=13).collect::<Vec<_>>(), "unreadable: {unreadable}");
        *bad.lock().unwrap() = None;
        let t = append_values(reopen(&dir).table("iot.r").await.unwrap(), 11..12).await;
        let state = TableState::load(&&host, t.location()).await.unwrap();
        maintain(&&host, state, &expire_only()).await.unwrap();
        assert_eq!(metadata_versions(dir.path()), (12..=15).collect::<Vec<_>>(), "unreadable: {unreadable}");
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 12);
    }
}

/// An expiry of the shared writer reads a number of other tables' files, and leaves the rest of
/// them. They don't keep it from deleting its own.
#[tokio::test(flavor = "multi_thread")]
async fn many_files_of_another_table_do_not_stop_the_shared_pruning() {
    use timelake_format::maintain::{MAX_FOREIGN_VERSIONS, METADATA_READS, maintain};

    let (dir, lake) = temp_lake();
    lake.create_table("iot.other", &schema(), opts()).await.unwrap();
    let t = append_values(lake.create_table("iot.r", &schema(), short_log()).await.unwrap(), 0..3).await;
    copy_version(dir.path(), "r", 3, 5..=399);
    copy_version(dir.path(), "r", 4, 400..=400);
    copy_version(dir.path(), "other", 1, 1..=250);
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    host.faults.operation_names.lock().unwrap().clear();
    maintain(&&host, state, &expire_only()).await.unwrap();
    let file = |version: u64| dir.path().join(format!("iot/r/metadata/v{version}.metadata.json"));
    let there: Vec<u64> = (1..=401).filter(|v| file(*v).exists()).collect();
    assert_eq!(there, (1..=250).chain(398..=401).collect::<Vec<_>>());
    let names = host.faults.operation_names.lock().unwrap().clone();
    let read = |version: u64| {
        let file = format!("/v{version}.metadata.json");
        names.iter().any(|name| name.starts_with("get") && name.contains(&file))
    };
    assert!((251..398).all(read), "{names:?}");
    let others = (1..=250).filter(|v| read(*v)).count();
    assert!((MAX_FOREIGN_VERSIONS..=MAX_FOREIGN_VERSIONS + METADATA_READS).contains(&others), "{others}");
}

/// The shared writer refreshes no rollups. It reports how many of the rows that retention drops they never had, once.
#[tokio::test(flavor = "multi_thread")]
async fn the_shared_retention_counts_what_rollups_lack() {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let (t, _) = t.append(&[batch(T0, 60, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap();
    let s = session(lake.clone());
    for width in ["hour", "day"] {
        let sql = format!(
            "CREATE MATERIALIZED ROLLUP iot.r_{width} AS SELECT device, time_bucket(INTERVAL '1 {width}', time) AS bucket,
             count(*) AS n FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')"
        );
        rows(&s, &sql).await;
    }
    let (t, _) = t.append(&[batch(T0 + 100, 3, 1, 1, |_, _| 2.0)], no_maintenance()).await.unwrap();
    s.sql("REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap().collect().await.unwrap();
    // No rollup has these, and that of a day lacks the three before as well.
    let (t, _) = t.append(&[batch(T0 + 200, 5, 1, 1, |_, _| 3.0)], no_maintenance()).await.unwrap();
    t.set_properties(&[("retention", Some("30d"))]).await.unwrap();
    timelake::flush().await;
    let host = EngineHost::new(&lake);
    for lacking in [5 + 3 + 5, 0] {
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let (_, report) = maintain(&&host, state, &MaintainOptions::default()).await.unwrap();
        assert_eq!(report.rollup_rows_skipped, lacking, "{report:?}");
        // The engine finds up to where rows are gone, and has rollups keep their buckets from before.
        let dropped = lake.table("iot.r").await.unwrap().refresh().await.unwrap().contract().dropped_before;
        assert_eq!(dropped, Some(T0.div_euclid(DAY) * DAY + DAY));
    }
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 0);
}

/// What the shared writer read for plans that it lost counts for the limit of a run, so a process that loses every time
/// ends there and leaves the rest to the next run.
#[tokio::test(flavor = "multi_thread")]
async fn the_limit_of_a_shared_run_is_for_all_its_plans() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    // The first plan has 2 files, and each later one 3: what the other process made of the last ones, and its new ones.
    for (files, lost, read) in [(2, 1, 2), (4, 1, 2), (6, 2, 5), (100, 2, 8)] {
        let (dir, lake) = temp_lake();
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for i in 0..2 {
            t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        let size = t.files().await.unwrap()[0].data_file.file_size_in_bytes();
        let host = EngineHost::new(&lake);
        for plan in 1..=lost {
            let other = reopen(&dir);
            host.faults.before_publish.lock().unwrap().push_back(Box::pin(async move {
                let mut t = other.table("iot.r").await.unwrap();
                t = t.maintain(MaintainOptions::default()).await.unwrap().0;
                for i in 0..2 {
                    let row = batch(T0 + 10 * plan + i, 1, 1, 1, |_, _| 1.0);
                    t = t.append(&[row], no_maintenance()).await.unwrap().0;
                }
                timelake::flush().await;
            }));
        }
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let max_bytes = Some(files * size + size / 2);
        let options = SharedMaintain { expire: false, max_bytes, ..SharedMaintain::default() };
        let (after, report) = maintain(&&host, state, &options).await.unwrap();
        let case = format!("at most {files} files, lost {lost}: {report:?}");
        assert_eq!(report.bytes_rewritten.div_ceil(size + size / 8), read, "{case}");
        if files == 100 {
            assert_eq!((report.files_rewritten, report.more_to_compact), (3, false), "{case}");
        } else {
            assert_eq!((after.version, report.is_noop(), report.more_to_compact), (t.version(), true, true), "{case}");
        }
    }
}

/// A table that is dropped while the shared writer's compaction plans again ends the run, and the error says so. If
/// another table has the name by then, the run doesn't go on there. Nothing of the run stays, and it deletes nothing that
/// is there now.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_dropped_while_a_shared_run_plans_again_ends_it() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    for again in [false, true] {
        let (dir, lake) = temp_lake();
        let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..2).await;
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        let (path, before) = (dir.path().to_path_buf(), Arc::new(Mutex::new(vec![])));
        host.faults.before_publish.lock().unwrap().push_back(Box::pin({
            let path = path.clone();
            async move {
                let other = open(&path).table("iot.r").await.unwrap();
                append_values(other.maintain(MaintainOptions::default()).await.unwrap().0, 10..12).await;
                timelake::flush().await;
            }
        }));
        host.faults.before_publish.lock().unwrap().push_back(Box::pin({
            let before = Arc::clone(&before);
            async move {
                if again {
                    recreate(path.clone(), 3).await;
                } else {
                    open(&path).drop_table("iot.r").await.unwrap();
                }
                timelake::flush().await;
                *before.lock().unwrap() = files_under(&path);
            }
        }));
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let error = maintain(&&host, state, &SharedMaintain::default()).await.unwrap_err().to_string();
        timelake::flush().await;
        assert!(error.contains("the table was dropped"), "again: {again}: {error}");
        assert_eq!(error.contains("created again"), again, "{error}");
        assert_eq!(files_under(dir.path()), *before.lock().unwrap(), "again: {again}: {error}");
        if again {
            assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 3);
        }
    }
}

/// Retention goes by the newest version's settings. If that is another table's by now, the shared writer leaves its rows
/// alone.
#[tokio::test(flavor = "multi_thread")]
async fn shared_retention_leaves_the_next_table_alone() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let retaining = || {
        let mut o = opts();
        o.properties.insert("timelake.retention".into(), "30d".into());
        o
    };
    let t = append_values(lake.create_table("iot.r", &schema(), retaining()).await.unwrap(), 0..2).await;
    timelake::flush().await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let other = reopen(&dir);
    other.drop_table("iot.r").await.unwrap();
    append_values(other.create_table("iot.r", &schema(), retaining()).await.unwrap(), 200..203).await;
    timelake::flush().await;
    let before = files_under(dir.path());
    let error = maintain(&&host, state, &SharedMaintain::default()).await.unwrap_err().to_string();
    timelake::flush().await;
    assert!(error.contains("the table was dropped and created again"), "{error}");
    assert_eq!(files_under(dir.path()), before);
    assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, 3);
}

/// Expiry of either writer records what the snapshots show of a rollback by another program.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_record_what_was_rolled_back() {
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let mut t = lake.create_table("iot.r", &schema(), expiring(1, "0s")).await.unwrap();
        let mut ids = vec![];
        for i in 0..4 {
            t = t.append(&[batch(T0 + i, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
            ids.push(t.metadata().current_snapshot_id().unwrap());
        }
        timelake::flush().await;
        change_metadata(&dir, &t, |metadata| {
            metadata["current-snapshot-id"] = serde_json::json!(ids[1]);
            metadata["refs"]["main"]["snapshot-id"] = serde_json::json!(ids[1]);
            let log = metadata["snapshot-log"].as_array_mut().unwrap();
            let last = log.last().unwrap()["timestamp-ms"].clone();
            log.push(serde_json::json!({ "snapshot-id": ids[1], "timestamp-ms": last }));
        });
        let _ = std::fs::remove_file(dir.path().join("iot/r/metadata/timelake-head"));
        let t = reopen(&dir).table("iot.r").await.unwrap();
        t.append(&[batch(T0 + 9, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;
        assert!(expire(&dir, shared).await.unwrap().snapshots_expired > 0);
        let t = reopen(&dir).table("iot.r").await.unwrap();
        assert_eq!(t.metadata().snapshots().len(), 1);
        assert_eq!(t.contract().rolled_back.to_string(), "3-4", "by the shared writer: {shared}");
    }
}

/// On a table with rollups from an earlier release, which can have dropped partitions without a record, a drop by the
/// shared writer begins none: that would hide the others. The engine's next run finds both.
#[tokio::test(flavor = "multi_thread")]
async fn the_shared_retention_leaves_the_first_record_to_the_engine() {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let today = common::today();
    let dropped_before = async || reopen(&dir).table("iot.r").await.unwrap().contract().dropped_before;
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let sql = "CREATE MATERIALIZED ROLLUP iot.r_hour AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket,
               count(*) AS n FROM iot.r GROUP BY device, bucket";
    rows(&session(lake), sql).await;
    let t = t.append(&[batch(today - 60 * DAY, 60, DAY, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    let t = t.set_properties(&[("retention", Some("57d"))]).await.unwrap();
    let (t, report) = t.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!((report.partitions_dropped, dropped_before().await), (3, Some(today - 57 * DAY)));
    timelake::flush().await;
    change_metadata(&dir, &t, |metadata| {
        metadata["properties"].as_object_mut().unwrap().remove(timelake::property::DROPPED_BEFORE);
    });
    let _ = std::fs::remove_file(dir.path().join("iot/r/metadata/timelake-head"));
    let t = reopen(&dir).table("iot.r").await.unwrap();
    let t = t.set_properties(&[("retention", Some("90d"))]).await.unwrap();
    let old = batch(today - 100 * DAY, 1, 1, 1, |_, _| 2.0);
    let t = t.append(&[old], no_maintenance()).await.unwrap().0;
    timelake::flush().await;
    let host = EngineHost::new(&reopen(&dir));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let (_, report) = maintain(&&host, state, &MaintainOptions::default()).await.unwrap();
    assert_eq!((report.partitions_dropped, dropped_before().await), (1, None));
    reopen(&dir).table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(dropped_before().await, Some(today - 57 * DAY));
}

/// The same drop on a table whose first rollup is out of use, so that its record can't begin. A rollup that was created
/// then has the dropped rows, and nothing tells that they were dropped. Once another program has rewritten it, too, it's
/// not started over, which would delete them.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewritten_rollup_keeps_what_the_shared_retention_dropped() {
    use timelake_format::maintain::maintain;

    let (dir, lake) = temp_lake();
    let today = common::today();
    let create = |name: &str, width: &str| {
        format!(
            "CREATE MATERIALIZED ROLLUP iot.{name} AS SELECT device, time_bucket(INTERVAL '{width}', time) AS bucket,
             count(*) AS n FROM iot.r GROUP BY device, bucket"
        )
    };
    let another_program_writes = async |name: &str| {
        timelake::flush().await;
        let rollup = reopen(&dir).table(name).await.unwrap();
        change_metadata(&dir, &rollup, |metadata| {
            let current = metadata["current-snapshot-id"].clone();
            let snapshots = metadata["snapshots"].as_array_mut().unwrap();
            let newest = snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap();
            newest["summary"].as_object_mut().unwrap().retain(|key, _| !key.starts_with("timelake."));
        });
        let _ = std::fs::remove_file(dir.path().join(name.replace('.', "/")).join("metadata/timelake-head"));
    };
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    rows(&session(lake), &create("r_day", "1 day")).await;
    let t = t.append(&[batch(today - 60 * DAY, 60, DAY, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
    let (t, _) = t.maintain(MaintainOptions::default()).await.unwrap();
    timelake::flush().await;
    change_metadata(&dir, &t, |metadata| {
        metadata["properties"].as_object_mut().unwrap().remove(property::DROPPED_BEFORE);
    });
    let _ = std::fs::remove_file(dir.path().join("iot/r/metadata/timelake-head"));
    another_program_writes("iot.r_day").await;

    rows(&session(reopen(&dir)), &create("r_hour", "1 hour")).await;
    let t = reopen(&dir).table("iot.r").await.unwrap();
    t.set_properties(&[("retention", Some("57d"))]).await.unwrap();
    timelake::flush().await;
    let host = EngineHost::new(&reopen(&dir));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let (_, report) = maintain(&&host, state, &MaintainOptions::default()).await.unwrap();
    assert_eq!(report.partitions_dropped, 3);
    assert_eq!(reopen(&dir).table("iot.r").await.unwrap().contract().dropped_before, None);

    another_program_writes("iot.r_hour").await;
    let s = session(reopen(&dir));
    let refreshed = s.sql("REFRESH MATERIALIZED ROLLUP iot.r_hour").await;
    timelake::flush().await;
    let s = session(reopen(&dir));
    assert_eq!(scalar_i64(&s, "SELECT sum(n) FROM iot.r_hour").await, 120);
    assert!(refreshed.is_err_and(|e| e.to_string().contains("another program wrote to it last")));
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
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, rows);

        // Once the table goes on without them, they go too.
        let t = reopen(&dir).table("iot.r").await.unwrap();
        t.append(&[batch(T0 + 9, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;
        expire(&dir, shared).await.unwrap();
        make_lists_due(&lake, t.location()).await;
        expire(&dir, !shared).await.unwrap();
        assert_eq!(leftovers(&dir).await, Vec::<String>::new(), "shared: {shared}, to {target}");
        assert_eq!(scalar_i64(&session(reopen(&dir)), "SELECT count(*) FROM iot.r").await, rows + 1);
    }
}

/// A file that can't be deleted keeps none of the others of its list, and takes few requests to find: a Worker may only
/// send so many.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_cannot_be_deleted_keeps_none_of_its_list() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::maintain;

    for (name, bad) in [("unused-0.", 1), ("unused-61.", 1), ("unused-99.", 1), ("7.parquet", 10)] {
        let (_dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
        let (t, _) = t.append(&[batch(T0, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
        timelake::flush().await;
        let files: Vec<_> = (0..100).map(|i| format!("{}/data/unused-{i}.parquet", t.location())).collect();
        for uri in &files {
            lake.storage().write(uri, "a".into()).await.unwrap();
        }
        let list = expired_files_uri(t.location(), 1, 1);
        lake.storage().write(&list, due_list(&t, files.clone()).to_json().unwrap().into()).await.unwrap();
        let host = EngineHost::new(&lake);
        let is_bad = |uri: &String| uri.contains(name);
        *host.faults.undeletable.lock().unwrap() =
            Some(if bad == 1 { files.iter().find(|uri| is_bad(uri)).unwrap().clone().leak() } else { name });
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let error = maintain(&&host, state, &MaintainOptions::default()).await.unwrap_err().to_string();
        assert!(error.contains("injected refusal"), "{name}: {error}");
        let mut left = vec![];
        for uri in &files {
            if lake.storage().exists(uri).await.unwrap() {
                left.push(uri.clone());
            }
        }
        let sent = host.faults.operation_names.lock().unwrap().clone();
        let requests = sent.iter().filter(|o| o.starts_with("delete ") && o.contains("/unused-")).count();
        if bad == 1 {
            assert!(left.iter().all(is_bad) && left.len() == 1, "{name}: {left:?}");
            // The whole list, and two for each of at most seven halves.
            assert!(requests <= 1 + 2 * 7, "{name}: {requests}");
        } else {
            assert!(requests <= 3 * (1 + 2 * 7), "it gives up after three files: {requests}");
        }
        // The list stays, and with it what is left. Once the files can go, they do.
        assert!(lake.storage().exists(&list).await.unwrap(), "{name}");
        *host.faults.undeletable.lock().unwrap() = None;
        let state = TableState::load(&&host, t.location()).await.unwrap();
        maintain(&&host, state, &MaintainOptions::default()).await.unwrap();
        for uri in files.iter().chain([&list]) {
            assert!(!lake.storage().exists(uri).await.unwrap(), "{name}: {uri}");
        }
    }
}

/// A writer that may not delete tries a few lists, not all there are, and not the same ones each
/// time.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_stops_after_a_few_lists_it_cannot_delete() {
    use timelake_format::layout::expired_files_uri;
    use timelake_format::maintain::{MAX_FAILED_LISTS, maintain};

    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), expiring(1, "1h")).await.unwrap();
    let (t, _) = t.append(&[batch(T0, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    for i in 0..30 {
        let files = vec![format!("{}/data/unused-{i}.parquet", t.location())];
        let list = due_list(&t, files).to_json().unwrap();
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
    let engine = rows(&session(lake.clone()), sql).await.remove(0);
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

/// #532: with `max-time-ahead`, an append that has a row further ahead of the clock writes nothing, not even its other
/// rows. Without it, as before, every time is taken, and rows that are there already stay.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_refuse_rows_too_far_ahead_of_the_clock() {
    let (minute, year) = (60_000_000, 365 * DAY);
    for shared in [false, true] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let host = EngineHost::new(&lake);
        // One row of now, and one that is `ahead`.
        let append_at = async |ahead: i64| {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_micros();
            let rows = [0, ahead].map(|ahead| batch(i64::try_from(now).unwrap() + ahead, 1, 1, 1, |_, _| 0.0));
            if shared {
                let state = TableState::load(&&host, t.location()).await.unwrap();
                let done = append(&&host, state, &rows, &shared_no_maintenance()).await;
                done.map(|(_, report)| report.rows).map_err(|e| e.to_string())
            } else {
                let table = open(dir.path()).table("iot.r").await.unwrap();
                let done = table.append(&rows, no_maintenance()).await;
                done.map(|(_, report)| report.rows).map_err(|e| e.to_string())
            }
        };
        let set = async |value| {
            let table = open(dir.path()).table("iot.r").await.unwrap();
            table.set_properties(&[("max-time-ahead", value)]).await.unwrap();
            timelake::flush().await;
        };
        assert_eq!(append_at(100 * year).await, Ok(2), "shared: {shared}");

        set(Some("1h")).await;
        assert_eq!(append_at(50 * minute).await, Ok(2), "shared: {shared}");
        timelake::flush().await;
        let before = files_under(dir.path());
        for ahead in [70 * minute, 100 * year] {
            let refused = append_at(ahead).await.unwrap_err();
            assert!(refused.contains("more than 1h ahead of"), "shared: {shared}: {refused}");
            assert!(refused.contains("max-time-ahead, a setting of the table"), "shared: {shared}: {refused}");
        }
        timelake::flush().await;
        assert_eq!(files_under(dir.path()), before, "shared: {shared}");

        set(None).await;
        assert_eq!(append_at(70 * minute).await, Ok(2), "shared: {shared}");
        timelake::flush().await;
        assert_eq!(scalar_i64(&session(open(dir.path())), "SELECT count(*) FROM iot.r").await, 6);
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
    let mut stored = stored_in_order(table, ids).await;
    stored.sort();
    stored
}

async fn stored_in_order(table: &Table, ids: &[i32]) -> Vec<Vec<Option<i64>>> {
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

/// `rows` in a file without field ids, as another writer may leave them.
fn without_ids(rows: &RecordBatch) -> RecordBatch {
    let plain = rows.schema_ref().fields().iter().map(|f| f.as_ref().clone().with_metadata([].into()));
    let schema = Arc::new(Schema::new(plain.collect::<Vec<_>>()));
    RecordBatch::try_new(schema, rows.columns().to_vec()).unwrap()
}

/// Adds the rows of the oldest data file of `iot.r` again, in a file with `change` applied to them.
async fn add_file(dir: &tempfile::TempDir, change: fn(&RecordBatch) -> RecordBatch) -> String {
    use timelake_format::commit::{Change, commit};

    let lake = reopen(dir);
    let location = lake.table("iot.r").await.unwrap().location().to_string();
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, &location).await.unwrap();
    let files = state.live_files(&&host).await.unwrap();
    let mut file = files.iter().min_by_key(|e| e.sequence_number).unwrap().file.as_ref().clone();
    let bytes = lake.storage().read(&file.path).await.unwrap();
    let rows = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().build().unwrap().next().unwrap().unwrap();
    let rows = change(&rows);
    let mut writer = ArrowWriter::try_new(vec![], rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    let bytes = writer.into_inner().unwrap();
    (file.path, file.file_size) = (format!("{location}/data/added.parquet"), bytes.len() as u64);
    lake.storage().write(&file.path, bytes.into()).await.unwrap();
    let path = file.path.clone();
    let change = Change::Append { files: vec![file], latest: None, batch_ids: vec![] };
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
        let odd = add_file(&dir, without_ids).await;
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
            // The snapshot says so too: with it, the rest is the turn of the next append.
            let summary = &table.current_snapshot().unwrap().summary().additional_properties;
            assert_eq!(summary.contains_key(summary::MORE_TO_COMPACT), more, "{engine}: {summary:?}");
            assert!(live.iter().any(|f| f.data_file.file_path() == odd), "{engine}");
            assert_eq!(report.files_unmatched, [odd.as_str()], "{engine}");
        }
        assert_eq!(lake.storage().read(&odd).await.unwrap(), before);
        // An upgrade has nothing to merge either.
        let dry_run = UpgradeOptions { dry_run: true, ..UpgradeOptions::default() };
        let (_, upgrade) = reopen(&dir).table("iot.r").await.unwrap().upgrade(&dry_run).await.unwrap();
        assert!(!upgrade.steps.iter().any(|s| matches!(s, UpgradeStep::Compact { .. })), "{:?}", upgrade.steps);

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
        add_file(&dir, without_ids).await;
        let (table, report) = compacted(&dir, engine, &MaintainOptions::default()).await;
        assert_eq!((report.files_rewritten, report.files_unmatched.len()), (3, 0), "{engine}");
        assert_eq!(stored(&table, &[2, 3]).await.len(), 6, "{engine}");
    }
}

/// `rows` with a column that the table doesn't have, and without field ids to say so.
fn with_another_column(rows: &RecordBatch) -> RecordBatch {
    let rows = without_ids(rows);
    let named = rows.schema_ref().fields().iter().map(|f| f.name().clone()).zip(rows.columns().iter().cloned());
    let note: ArrayRef = Arc::new(Int32Array::from(vec![1; rows.num_rows()]));
    RecordBatch::try_from_iter(named.chain([("note".to_string(), note)])).unwrap()
}

/// Also there, another writer can leave a file that doesn't match. It stays, everything else is
/// merged, and a run that may read little gets on.
#[tokio::test(flavor = "multi_thread")]
async fn one_file_that_does_not_match_does_not_stop_the_others() {
    for (engine, max_bytes) in [(true, None), (false, None), (true, Some(1)), (false, Some(1))] {
        let what = format!("engine: {engine}, at most {max_bytes:?} bytes");
        let (dir, lake) = temp_lake();
        let table = numbers_table(&lake).await;
        let odd = add_file(&dir, with_another_column).await;
        let mut table = table.refresh().await.unwrap();
        // Two more files in this partition, and two in the next.
        for minute in [3, 4, 1441, 1442] {
            let rows = two_devices(["time", "device", "a", "b"], minute..minute + 1, 1);
            table = table.append(&[rows], no_maintenance()).await.unwrap().0;
        }
        timelake::flush().await;
        let before = lake.storage().read(&odd).await.unwrap();

        let opts = MaintainOptions { expire: false, max_bytes, ..MaintainOptions::default() };
        let (mut table, mut report) = compacted(&dir, engine, &opts).await;
        if max_bytes.is_none() {
            assert_eq!((report.partitions_compacted, report.files_rewritten), (2, 6), "{what}");
            assert_eq!((report.files_written, report.duplicates_removed), (3, 2), "{what}");
        }
        for _ in 0..3 {
            if !report.more_to_compact {
                break;
            }
            (table, report) = compacted(&dir, engine, &opts).await;
        }
        let live = table.files().await.unwrap();
        assert_eq!((live.len(), report.more_to_compact), (4, false), "{what}: {report:?}");
        assert!(live.iter().any(|f| f.data_file.file_path() == odd), "{what}");
        assert_eq!(report.files_unmatched, [odd.as_str()], "{what}");
        assert_eq!(lake.storage().read(&odd).await.unwrap(), before, "{what}");
    }
}

/// Such a file is found after a part of the run's bytes has been read. What is left of them can be
/// too little for the partition that comes next.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_finds_such_a_file_reads_no_more_than_it_may() {
    let names = ["time", "device", "a", "b"];
    for engine in [true, false] {
        let (dir, lake) = temp_lake();
        let schema = two_devices(names, 0..1, 1).schema();
        let mut table = lake.create_table("iot.r", &schema, opts()).await.unwrap();
        let mut odd = String::new();
        // The file stands between two others in the first day, the next has two, and the last four.
        for minute in [0, 1, 1441, 1442, 2881, 2882, 2883, 2884] {
            let rows = two_devices(names, minute..minute + 1, 1);
            table = table.append(&[rows], no_maintenance()).await.unwrap().0;
            timelake::flush().await;
            if minute == 0 {
                odd = add_file(&dir, with_another_column).await;
                table = table.refresh().await.unwrap();
            }
        }
        let mut files: Vec<_> = table.files().await.unwrap().to_vec();
        files.sort_by_key(|f| f.sequence_number);
        let max_bytes = files[..5].iter().map(|f| f.data_file.file_size_in_bytes()).sum();

        let opts = MaintainOptions { expire: false, max_bytes: Some(max_bytes), ..MaintainOptions::default() };
        for (merged, more) in [(2, true), (4, false), (0, false)] {
            let (_, report) = compacted(&dir, engine, &opts).await;
            assert_eq!((report.files_rewritten, report.more_to_compact), (merged, more), "{engine}: {report:?}");
            assert!(report.bytes_rewritten <= max_bytes, "{engine}: {} of {max_bytes}", report.bytes_rewritten);
            assert_eq!(report.files_unmatched, [odd.as_str()], "{engine}: {report:?}");
        }
    }
}

/// An upgrade has nothing to merge around such a file, however often it runs.
#[tokio::test(flavor = "multi_thread")]
async fn an_upgrade_does_not_plan_to_merge_a_file_that_does_not_match() {
    let (dir, lake) = temp_lake();
    let names = ["time", "device", "a", "b"];
    let table = lake.create_table("iot.r", &two_devices(names, 0..1, 1).schema(), opts()).await.unwrap();
    table.append(&[two_devices(names, 0..1, 1)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    add_file(&dir, with_another_column).await;
    let table = table.refresh().await.unwrap();
    let mut table = table.append(&[two_devices(names, 1..2, 1)], no_maintenance()).await.unwrap().0;
    timelake::flush().await;
    // The writer of the file left no last-value index.
    for steps in [vec![UpgradeStep::BuildLastValueIndex, UpgradeStep::WriteHead], vec![], vec![]] {
        let (upgraded, report) = table.upgrade(&UpgradeOptions::default()).await.unwrap();
        assert_eq!(report.steps, steps);
        table = upgraded;
    }
    assert_eq!(table.files().await.unwrap().len(), 3);
}

/// After a swap, Timelake 0.7.0 sorted by the column that has the key's name now, and still said
/// that the file is in the table's sort order. A merge that believes it leaves duplicates.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_sorts_a_file_that_only_claims_to_be_sorted() {
    let sorted_by_a = |rows: &RecordBatch| {
        let order = arrow::compute::sort_to_indices(rows.column_by_name("a").unwrap(), None, None).unwrap();
        arrow::compute::take_record_batch(rows, &order).unwrap()
    };
    // Without the first schema, and with the setting at today's name, nothing shows the swap.
    for (engine, traceless) in [(true, false), (true, true), (false, false), (false, true)] {
        let what = format!("engine: {engine}, traceless: {traceless}");
        let (dir, lake) = temp_lake();
        let table = numbers_table(&lake).await;
        change_fields(&dir, &table, |f| (f[1]["name"], f[2]["name"]) = ("a".into(), "device".into()));
        if traceless {
            change_metadata(&dir, &table.refresh().await.unwrap(), |m| {
                m["schemas"].as_array_mut().unwrap().retain(|s| s["schema-id"] != 0);
                m["properties"]["timelake.series-key"] = "a".into();
            });
        }
        add_file(&dir, sorted_by_a).await;
        let (table, report) = compacted(&dir, engine, &MaintainOptions::default()).await;
        // Three minutes of two devices: one was written twice, and two of them again by the file.
        assert_eq!((report.files_rewritten, report.files_written), (3, 1), "{what}");
        assert_eq!(report.duplicates_removed, 6, "{what}");
        let minutes = [0, 1, 2].map(|m| T0 + m * 60_000_000);
        let key = [1, 2].into_iter().flat_map(|device| minutes.map(|time| vec![Some(device), Some(time)]));
        assert_eq!(stored_in_order(&table, &[2, 1]).await, key.collect::<Vec<_>>(), "{what}");
        assert_eq!(compacted(&dir, engine, &MaintainOptions::default()).await.1.files_rewritten, 0, "{what}");
    }
}

/// The sort order of a table is the series and the time. Another engine's file that names it can have the newer copy of a
/// reading before the older one, and a merge that believes it keeps the older one.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_keeps_the_newer_copy_of_another_engines_file() {
    let newer_first = |rows: &RecordBatch| {
        let i = rows.schema().index_of("_ingest_ts").unwrap();
        let (a, mut newer) = (rows.schema().index_of("a").unwrap(), rows.columns().to_vec());
        let at = rows.column(i).as_primitive::<TimestampMicrosecondType>();
        let later = at.unary::<_, TimestampMicrosecondType>(|at| at + 3_600_000_000);
        newer[i] = Arc::new(later.with_timezone_opt(at.timezone().map(Arc::from)));
        newer[a] = Arc::new(Int32Array::from_value(7, rows.num_rows()));
        let newer = RecordBatch::try_new(rows.schema(), newer).unwrap();
        let order: Vec<_> = (0..rows.num_rows()).flat_map(|row| [(1, row), (0, row)]).collect();
        arrow::compute::interleave_record_batch(&[rows, &newer], &order).unwrap()
    };
    // After a change of another column, the plan reads the footers, and finds that the file isn't sorted.
    for (engine, changed) in [(true, false), (true, true), (false, false), (false, true)] {
        let what = format!("engine: {engine}, another column renamed: {changed}");
        let (dir, lake) = temp_lake();
        let table = numbers_table(&lake).await;
        if changed {
            change_fields(&dir, &table, |f| f[3]["name"] = "c".into());
        }
        add_file(&dir, newer_first).await;
        let (table, report) = compacted(&dir, engine, &MaintainOptions::default()).await;
        assert_eq!((report.files_rewritten, report.files_written), (3, 1), "{what}");
        let rows = [1, 2].into_iter().flat_map(|device| [(device, 0, 7), (device, 1, 7), (device, 2, -20 - device)]);
        let rows = rows.map(|(device, minute, a)| vec![Some(device), Some(T0 + minute * 60_000_000), Some(a)]);
        assert_eq!(stored_in_order(&table, &[2, 1, 3]).await, rows.collect::<Vec<_>>(), "{what}");
        assert_eq!(compacted(&dir, engine, &MaintainOptions::default()).await.1.files_rewritten, 0, "{what}");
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

/// The same, but the table is dropped as Timelake 0.7.0 does it, or by hand: without a marker.
async fn recreate_without_a_marker(dir: &Path, options: timelake::TableOptions, n: i32) -> timelake::Table {
    timelake::flush().await;
    remove_by_hand(&dir.join("iot/r"));
    append_values(open(dir).create_table("iot.r", &schema(), options).await.unwrap(), 200..200 + n).await
}

/// Deletes the folder of a table, as `rm -r` would. A shared writer that a test holds back at one request can have others
/// on their way, such as the version hint and the head, which it writes at the same time. The file of one that arrives
/// between the listing of a folder and its removal is in the way of that, so then it starts again.
fn remove_by_hand(table: &Path) {
    for _ in 0..100 {
        match std::fs::remove_dir_all(table) {
            Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty => {}
            removed => return removed.unwrap(),
        }
    }
    panic!("something keeps creating files in {}", table.display());
}

/// The version whose metadata file is the marker of a dropped table.
fn marker(dir: &Path) -> Option<u64> {
    let read = |v: &u64| std::fs::read(dir.join(format!("iot/r/metadata/v{v}.metadata.json"))).unwrap();
    metadata_versions(dir).into_iter().rfind(|v| timelake_format::commit::Dropped::read(&read(v)).is_some())
}

fn expire_only() -> MaintainOptions {
    MaintainOptions { compact: false, retention: false, index: false, ..MaintainOptions::default() }
}

/// Appends value `i` with the shared writer.
async fn shared_append(host: &EngineHost, state: &TableState, i: i32) -> Result<TableState, WriteError> {
    Ok(append(&host, state.clone(), &[value(i)], &shared_no_maintenance()).await?.0)
}

/// Every value in the table, as a new process reads them. The files have no row twice.
async fn values(dir: &Path) -> Vec<f64> {
    let table = open(dir).table("iot.r").await.unwrap();
    let in_files: u64 = table.files().await.unwrap().iter().map(|f| f.data_file.record_count()).sum();
    let found = common::f64_values(&rows(&session(open(dir)), "SELECT value FROM iot.r ORDER BY value").await);
    assert_eq!(in_files, found.len() as u64);
    found
}

fn expected(values: impl Iterator<Item = i32>) -> Vec<f64> {
    values.map(f64::from).collect()
}

fn has_version(dir: &Path, version: u64) -> bool {
    files_under(dir).iter().any(|p| p.ends_with(format!("metadata/v{version}.metadata.json")))
}

/// Iceberg's metadata doesn't name the last-value index, so a program that removes orphan files deletes it, with the
/// head. Then an append commits a version without one, since one with its own rows would leave out the other series.
#[tokio::test(flavor = "multi_thread")]
async fn shared_appends_go_on_without_a_deleted_index() {
    for head in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let lake = open(dir.path());
        let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..3).await;
        lake.storage().delete(&t.last_value_index().unwrap()).await.unwrap();
        if !head {
            lake.storage().delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
        }
        let host = EngineHost::new(&lake);
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        for i in 3..5 {
            state = shared_append(&host, &state, i).await.unwrap();
            assert_eq!(state.last_value_index().is_some(), head, "append {i}, with the head: {head}");
        }
        assert_eq!(values(dir.path()).await, expected(0..5), "with the head: {head}");
    }
}

/// The index of a version that has expired is gone as well. The table has a newer one then, which the append extends.
#[tokio::test(flavor = "multi_thread")]
async fn shared_append_extends_the_newest_index_if_its_own_has_expired() {
    let dir = tempfile::tempdir().unwrap();
    let lake = open(dir.path());
    let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..3).await;
    lake.storage().delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    thirty_more(dir.path().to_path_buf()).await;
    let appended = shared_append(&host, &state, 3).await.unwrap();
    assert!(appended.last_value_index().is_some());
    assert_eq!(values(dir.path()).await, expected((0..4).chain(100..130)));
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

/// The writer's version and the two after it are still there though they have expired: the deletes haven't
/// arrived yet, or failed. The last one was built on the version that refuses the put, so that is another writer's:
/// a lost race. Without the last one, nothing tells it from the file of a writer that is as far behind.
#[tokio::test(flavor = "multi_thread")]
async fn shared_idle_writer_whose_version_expiry_has_not_deleted_yet() {
    for (last_left, rows) in [(3, 0..2), (4, 0..4)] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 1, 1).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        append_values(append_values(t, 1..2).await, 50..51).await;
        let files: Vec<_> =
            (2..=last_left).map(|v| dir.path().join(format!("iot/r/metadata/v{v}.metadata.json"))).collect();
        let bytes: Vec<_> = files.iter().map(|file| std::fs::read(file).unwrap()).collect();
        thirty_more(dir.path().into()).await;
        for (file, bytes) in files.iter().zip(bytes) {
            assert!(!file.exists());
            std::fs::write(file, bytes).unwrap();
        }
        for i in 2..4 {
            let appended = shared_append(&host, &state, i).await.map(|t| t.version);
            if last_left == 4 {
                assert!(appended.as_ref().is_ok_and(|&version| version > 30), "{appended:?}");
            } else {
                assert!(matches!(appended, Err(WriteError::CommitUnknown(_))), "{appended:?}");
            }
        }
        assert_eq!(values(dir.path()).await, expected(rows.chain([50]).chain(100..130)));
    }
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
            assert_eq!(state.version, u64::try_from(n).unwrap() + 7, "{what}");
            shared_append(&host, &state, 300).await.unwrap();
        }

        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 4).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let path = dir.path().to_path_buf();
        let drop = async move { assert!(open(&path).drop_table("iot.r").await.unwrap()) };
        if held {
            host.faults.before_metadata_put.set(drop);
        } else {
            drop.await;
        }
        let err = shared_append(&host, &state, 4).await.unwrap_err();
        assert!(matches!(err, WriteError::NotFound(_)), "held: {held}: {err}");
        let left: Vec<_> =
            files_under(dir.path()).into_iter().filter(|p| p.starts_with(dir.path().join("iot"))).collect();
        assert_eq!((left.len(), marker(dir.path())), (2, Some(6)), "held: {held}, the marker and the hint: {left:?}");
        let loaded = TableState::load(&&host, t.location()).await.map(|t| t.version);
        assert!(matches!(&loaded, Err(WriteError::NotFound(e)) if e.contains("was dropped")), "{loaded:?}");
    }
}

/// A table was dropped without a marker while a commit was on its way, and the DELETE of the version has no
/// answer. If it worked all the same, the outcome is clear. It is sent once.
#[tokio::test]
async fn shared_writer_reads_back_whether_its_version_is_gone() {
    for worked in [false, true] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 3).await;
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let table = dir.path().join("iot/r");
        host.faults.before_metadata_put.set(async move { std::fs::remove_dir_all(table).unwrap() });
        host.faults.fail_delete_of.lock().unwrap().replace("/v5.metadata.json");
        host.faults.takes_effect.store(worked, Ordering::Relaxed);
        let appended = shared_append(&host, &state, 3).await.map(|t| t.version);
        if worked {
            assert!(matches!(&appended, Err(WriteError::NotFound(_))), "{appended:?}");
        } else {
            assert!(matches!(&appended, Err(WriteError::CommitUnknown(_))), "{appended:?}");
        }
        assert_eq!(has_version(dir.path(), 5), !worked);
        let names = host.faults.operation_names.lock().unwrap();
        assert_eq!(names.iter().filter(|n| n.starts_with("delete") && n.contains("/v5.metadata")).count(), 1);
    }
}

/// The versions right above the writer's are the last one of its table and the marker, and the drop has
/// deleted the one of its number. The put lands, and is no commit.
#[tokio::test(flavor = "multi_thread")]
async fn shared_put_below_the_marker_is_no_commit() {
    for created_again in [false, true] {
        for behind in 0..3 {
            let case = format!("created again: {created_again}, {behind} versions behind");
            let (dir, lake) = temp_lake();
            let t = expiring_table(&lake, 30, 4 + behind).await;
            let host = EngineHost::new(&lake);
            let state = TableState::load_version(&&host, t.location(), 5).await.unwrap();
            let path = dir.path().to_path_buf();
            host.faults.before_metadata_put.set(async move {
                if created_again {
                    recreate(path, 2).await;
                } else {
                    open(&path).drop_table("iot.r").await.unwrap();
                }
            });
            let appended = shared_append(&host, &state, 50).await.map(|t| t.version);
            assert_eq!(marker(dir.path()), Some(t.version() + 1), "{case}");
            if created_again {
                assert!(matches!(appended, Err(WriteError::Conflict(_))), "{case}: {appended:?}");
                assert_eq!(values(dir.path()).await, expected(200..202), "{case}");
                assert_eq!(metadata_versions(dir.path()).len(), 4, "{case}");
            } else {
                assert!(matches!(appended, Err(WriteError::NotFound(_))), "{case}: {appended:?}");
                assert_eq!(metadata_versions(dir.path()).len(), 1, "{case}");
            }
        }
    }
}

/// The marker is there, and the version before it still is: a writer that has this version open finds its
/// number taken by a file of no table. It must not delete that one.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_leaves_the_marker_alone() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 4).await;
    timelake::flush().await;
    let host = EngineHost::new(&lake);
    let opened = TableState::load(&&host, t.location()).await.unwrap();
    let loaded = TableState::load_version(&&host, t.location(), 5).await.unwrap();
    let uuid = t.metadata().uuid().to_string();
    let file = timelake_format::commit::Dropped::new(Some(uuid), 0).to_json();
    std::fs::write(dir.path().join("iot/r/metadata/v6.metadata.json"), file).unwrap();
    for state in [opened, loaded] {
        let appended = shared_append(&host, &state, 4).await.map(|t| t.version);
        assert!(matches!(appended, Err(WriteError::NotFound(_))), "{appended:?}");
        assert_eq!(marker(dir.path()), Some(6));
        assert_eq!(metadata_versions(dir.path()), (1..=6).collect::<Vec<_>>());
    }
}

/// A marker below the table's versions says nothing. Once the table is dropped, version 1 of a create that
/// began long before, and arrives below the marker, is no table.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_goes_by_the_newest_version() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 1, 6).await;
    timelake::flush().await;
    let metadata = dir.path().join("iot/r/metadata");
    let first = std::fs::read(metadata.join("v7.metadata.json")).unwrap();
    let host = EngineHost::new(&lake);

    thirty_more(dir.path().into()).await;
    let late = timelake_format::commit::Dropped::new(Some(t.metadata().uuid().to_string()), 0).to_json();
    std::fs::write(metadata.join("v8.metadata.json"), late).unwrap();
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert!(state.version > 30);
    shared_append(&host, &state, 300).await.unwrap();
    assert_eq!(values(dir.path()).await, expected((0..6).chain(100..130).chain([300])));

    lake.drop_table("iot.r").await.unwrap();
    std::fs::write(metadata.join("v1.metadata.json"), first).unwrap();
    let loaded = TableState::load(&&host, t.location()).await.map(|t| t.version);
    assert!(matches!(&loaded, Err(WriteError::NotFound(e)) if e.contains("was dropped")), "{loaded:?}");
}

/// The head of a commit is written in the background, and that of a dropped table can arrive late. The next
/// commit replaces it (#277).
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_ignores_the_head_of_a_dropped_table() {
    for n in [0, 3, 30] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 5).await;
        timelake::flush().await;
        let file = dir.path().join("iot/r/metadata/timelake-head");
        let head = std::fs::read(&file).unwrap();
        recreate(dir.path().into(), n).await;
        timelake::flush().await;
        std::fs::write(&file, &head).unwrap();
        let host = EngineHost::new(&lake);
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        assert_eq!(state.version, u64::try_from(n).unwrap() + 8);
        state.live_files(&&host).await.unwrap();
        shared_append(&host, &state, 300).await.unwrap().write_head(&&host).await.unwrap();
        assert_ne!(std::fs::read(&file).unwrap(), head);
        let version = TableState::load(&&host, t.location()).await.unwrap().version;
        assert_eq!(version, state.version + 1);
        assert_eq!(values(dir.path()).await, expected((200..200 + n).chain([300])), "{n} rows");
    }
}

/// The version lands, and the answer is lost. By the time the writer reads it back, expiry has deleted
/// it. A store that says that it was there already sent it twice: then only the snapshot tells.
#[tokio::test(flavor = "multi_thread")]
async fn shared_commit_that_expired_before_it_was_read_back() {
    for fault in [METADATA_LANDS_THEN_FAILS, METADATA_LANDS_THEN_LOSES] {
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

/// The store got the writer's version twice, and refused the second. Until the writer reads it back, others build
/// on it, and then the version and its snapshot expire. Nothing says any more what became of it, so the writer
/// deletes nothing: the newest version still has its manifest.
#[tokio::test(flavor = "multi_thread")]
async fn shared_version_put_twice_that_expired_is_an_unknown_outcome() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 1, 4).await;
    let t = t.set_properties(&[("write.metadata.previous-versions-max", Some("1"))]).await.unwrap();
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let ours = format!("v{}.metadata.json", state.version + 1);
    host.faults.metadata_put.store(METADATA_LANDS_THEN_LOSES, Ordering::Relaxed);
    let path = dir.path().to_path_buf();
    host.faults.after_metadata_put.set(async move {
        // Few appends, so that the manifests aren't merged.
        let mut t = append_values(open(&path).table("iot.r").await.unwrap(), 100..101).await;
        for retention in ["1000d", "2000d", "3000d"] {
            t = t.set_properties(&[("retention", Some(retention))]).await.unwrap();
        }
        t.maintain(expire_only()).await.unwrap();
        timelake::flush().await;
    });
    let appended = shared_append(&host, &state, 4).await.map(|state| state.version);
    assert!(matches!(appended, Err(WriteError::CommitUnknown(_))), "{appended:?}");
    let files = files_under(dir.path());
    assert!(!files.iter().any(|path| path.ends_with(&ours)), "{files:?}");
    let newest = open(dir.path()).table("iot.r").await.unwrap();
    let manifests = newest.manifests().await.unwrap();
    assert_eq!(manifests.len(), 6);
    for manifest in manifests.iter() {
        let name = manifest.manifest_path.rsplit('/').next().unwrap();
        assert!(files.iter().any(|path| path.ends_with(name)), "{name} is deleted");
    }
    assert_eq!(values(dir.path()).await, expected((0..5).chain([100])));
}

/// The store got the writer's version twice, and refused the second. Until the writer reads it back, the version has
/// expired, and a writer that was as far behind has put its own under the number. The newest version has the snapshot,
/// so the commit is done. That holds also if there is no time for another attempt.
#[tokio::test(flavor = "multi_thread")]
async fn shared_version_put_twice_whose_name_another_one_has_is_a_commit() {
    for timeout in ["1m", "0s"] {
        let (dir, lake) = temp_lake();
        // The first two of 35 snapshots expire, and all old metadata files with them.
        let t = expiring_table(&lake, 33, 4).await;
        let settings = [("commit-timeout", Some(timeout)), ("write.metadata.previous-versions-max", Some("1"))];
        let t = t.set_properties(&settings).await.unwrap();
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        host.faults.metadata_put.store(METADATA_LANDS_THEN_LOSES, Ordering::Relaxed);
        let ours = dir.path().join(format!("iot/r/metadata/v{}.metadata.json", state.version + 1));
        let (path, late) = (ours.clone(), ours.with_file_name("late"));
        std::fs::copy(ours.with_file_name(format!("v{}.metadata.json", state.version)), &late).unwrap();
        let more = thirty_more(dir.path().into());
        host.faults.after_metadata_put.set(async move {
            more.await;
            assert!(!path.exists(), "it has expired");
            std::fs::rename(late, path).unwrap();
        });
        let state = shared_append(&host, &state, 4).await.unwrap();
        assert!(state.version > 30, "the newest version, not {}", state.version);
        // The files of that commit are the table's, also those that only its own snapshot uses.
        for snapshot in open(dir.path()).table("iot.r").await.unwrap().metadata().snapshots() {
            lake.storage().read(snapshot.manifest_list()).await.unwrap();
        }
        std::fs::remove_file(ours).unwrap();
        assert_eq!(values(dir.path()).await, expected((0..5).chain(100..130)), "once, {timeout}");
        shared_append(&host, &state, 5).await.unwrap();
        assert_eq!(values(dir.path()).await, expected((0..6).chain(100..130)), "{timeout}");
    }
}

/// What others do once version `version` + 1 of `iot.r` has landed: they commit an append and four more versions, of which
/// the last one expires that version. Then the file of a writer that was as far behind gets its number: another change of
/// the same version.
fn others_after(dir: &Path, version: u64) -> impl Future<Output = ()> + Send + use<> {
    let (dir, file) = (dir.to_path_buf(), metadata_file(dir, version));
    async move {
        let behind = change_of(&file);
        let mut t = append_values(open(&dir).table("iot.r").await.unwrap(), 100..101).await;
        for retention in ["1000d", "2000d", "3000d"] {
            t = t.set_properties(&[("retention", Some(retention))]).await.unwrap();
        }
        t.maintain(expire_only()).await.unwrap();
        timelake::flush().await;
        let own = metadata_file(&dir, version + 1);
        assert!(!own.exists());
        std::fs::write(own, behind).unwrap();
    }
}

/// What another writer makes of the version in `file`.
fn change_of(file: &Path) -> Vec<u8> {
    let mut metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    metadata["last-updated-ms"] = (metadata["last-updated-ms"].as_i64().unwrap() + 7).into();
    serde_json::to_vec(&metadata).unwrap()
}

/// The metadata file of version `version` of `iot.r`.
fn metadata_file(dir: &Path, version: u64) -> PathBuf {
    dir.join(format!("iot/r/metadata/v{version}.metadata.json"))
}

/// Merges the small files of the table.
async fn shared_compact(host: &EngineHost, state: TableState) -> Result<TableState, WriteError> {
    let compact = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
    timelake_format::maintain::maintain(&host, state, &compact).await.map(|(state, _)| state)
}

/// The version was put twice, and expired in between, with its snapshot. Another writer's file has its number, and only
/// the version after it, whose file is still there, says that it was the table's. The commit is done: another attempt
/// would write the rows of an append again, and delete files that the table uses.
#[tokio::test(flavor = "multi_thread")]
async fn shared_version_put_twice_that_only_the_next_one_shows_is_a_commit() {
    for (compacts, timeout) in [(false, "1m"), (false, "0s"), (true, "1m"), (true, "0s")] {
        let case = format!("compaction: {compacts}, time limit: {timeout}");
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 1, 8).await;
        let settings = [("commit-timeout", Some(timeout)), ("write.metadata.previous-versions-max", Some("3"))];
        let t = t.set_properties(&settings).await.unwrap();
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let version = state.version;
        host.faults.metadata_put.store(METADATA_LANDS_THEN_LOSES, Ordering::Relaxed);
        host.faults.after_metadata_put.set(others_after(dir.path(), version));

        let written = if compacts { shared_compact(&host, state).await } else { shared_append(&host, &state, 8).await };
        let written = written.unwrap_or_else(|e| panic!("{case}: {e}"));

        // That is the situation: version + 1 is another writer's, version + 2 has the snapshot, and the newest one hasn't.
        let has_it = |version| {
            let metadata: Value =
                serde_json::from_slice(&std::fs::read(metadata_file(dir.path(), version)).unwrap()).unwrap();
            metadata["snapshots"].as_array().unwrap().iter().any(|snapshot| snapshot["sequence-number"] == 9)
        };
        let there = [version + 1, version + 2, version + 6].map(has_it);
        assert_eq!(there, [false, true, false], "{case}");

        let expected = expected((0..if compacts { 8 } else { 9 }).chain([100]));
        assert_eq!(values(dir.path()).await, expected, "{case}");
        std::fs::remove_file(metadata_file(dir.path(), version + 1)).unwrap();
        let newest = open(dir.path()).table("iot.r").await.unwrap();
        let mut manifests: Vec<_> =
            newest.manifests().await.unwrap().iter().map(|manifest| manifest.manifest_path.clone()).collect();
        manifests.sort();
        assert!(manifests.is_sorted_by(|a, b| a < b), "{case}: {manifests:?}");
        for manifest in manifests {
            assert!(lake.storage().exists(&manifest).await.unwrap(), "{case}: {manifest}");
        }
        assert_eq!((written.version, metadata_file(dir.path(), version + 7).exists()), (version + 6, false), "{case}");
        // The table can be written to after that.
        shared_append(&host, &written, 9).await.unwrap();
        assert_eq!(values(dir.path()).await.len(), expected.len() + 1, "{case}");
    }
}

/// "Already exists" and another writer's file look like a lost race. The outcome is unknown all the same if the snapshot
/// has expired as well (#518), or the newest version can't be read. A compaction would delete the only copy of its rows,
/// and an append write them again.
#[tokio::test(flavor = "multi_thread")]
async fn shared_version_put_twice_is_an_unknown_outcome_with_another_writers_in_its_place() {
    for (compacts, expired, down) in [false, true].into_iter().flat_map(|compacts| {
        [(true, false), (false, true), (false, false)].map(|(expired, down)| (compacts, expired, down))
    }) {
        let case = format!("compaction: {compacts}, the snapshot expired: {expired}, the store is down: {down}");
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, if expired { 1 } else { 3 }, 8).await;
        let t = t.set_properties(&[("write.metadata.previous-versions-max", Some("1"))]).await.unwrap();
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let others = others_after(dir.path(), state.version);
        host.faults.metadata_put.store(METADATA_LANDS_THEN_LOSES, Ordering::Relaxed);
        let faults = host.faults.clone();
        host.faults.after_metadata_put.set(async move {
            others.await;
            if down {
                // The next request reads the version back.
                faults.stays_down.store(true, Ordering::Relaxed);
                faults.fail_operation.store(faults.operations.load(Ordering::Relaxed) + 2, Ordering::Relaxed);
            }
        });
        let written = if compacts { shared_compact(&host, state).await } else { shared_append(&host, &state, 8).await };
        let written = written.map(|t| t.version);
        match written {
            Ok(_) => assert!(!expired && !down, "{case}: {written:?}"),
            Err(WriteError::CommitUnknown(_)) => assert!(expired || down, "{case}: {written:?}"),
            Err(e) => panic!("{case}: {e}"),
        }
        assert_eq!(values(dir.path()).await, expected((0..if compacts { 8 } else { 9 }).chain([100])), "{case}");
    }
}

/// The writer's own file refused its put, and then the check fails. The commit may be the table's, so nothing
/// that it references is deleted, whether or not the store works again right after.
#[tokio::test(flavor = "multi_thread")]
async fn shared_failed_check_of_a_version_put_twice_is_an_unknown_outcome() {
    for (id, stays_down) in [(Some("b1"), false), (Some("b1"), true), (None, false), (None, true)] {
        let case = format!("batch id: {id:?}, the store stays down: {stays_down}");
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 60, 1).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        host.faults.metadata_put.store(METADATA_LANDS_THEN_LOSES, Ordering::Relaxed);
        let faults = host.faults.clone();
        host.faults.before_listing.set(async move {
            faults.stays_down.store(stays_down, Ordering::Relaxed);
            faults.fail_operation.store(faults.operations.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
        });
        let one = SharedAppend { batch_id: id.map(Into::into), ..shared_no_maintenance() };
        let appended = append(&&host, state, &[value(1)], &one).await.map(|(state, _)| state.version);
        assert!(matches!(appended, Err(WriteError::CommitUnknown(_))), "{case}: {appended:?}");
        let names = host.faults.operation_names.lock().unwrap().clone();
        assert!(!names.iter().any(|name| name.starts_with("delete")), "{case}: {names:?}");
        assert_eq!(values(dir.path()).await, expected(0..2), "{case}");

        let host = EngineHost::new(&lake);
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        if id.is_some() {
            let (known, report) = append(&&host, state, &[value(1)], &one).await.unwrap();
            assert!(report.commit.duplicate, "{case}");
            state = known;
        }
        shared_append(&host, &state, 2).await.unwrap();
        assert_eq!(values(dir.path()).await, expected(0..3), "{case}");
    }
}

/// An expiry finds that its version is there, and not another run's: the lists that name the expired files
/// stay.
#[tokio::test(flavor = "multi_thread")]
async fn shared_expiry_put_twice_keeps_its_lists() {
    use timelake_format::layout::expired_files_prefix;
    use timelake_format::maintain::maintain;

    let (_dir, lake) = temp_lake();
    let t = expiring_table(&lake, 1, 3).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    host.faults.metadata_put.store(METADATA_LANDS_THEN_LOSES, Ordering::Relaxed);
    let (state, report) = maintain(&&host, state, &expire_only()).await.unwrap();
    assert_eq!((state.version, report.snapshots_expired), (5, 2), "{report:?}");
    assert!(report.objects_waiting > 0, "{report:?}");
    let objects = lake.storage().list(&format!("{}/metadata", t.location())).await.unwrap();
    let prefix = expired_files_prefix(t.location());
    assert_eq!(objects.iter().filter(|o| o.uri.starts_with(&prefix)).count(), 1);
}

/// A table was dropped without a marker, and the next one gets to the number of its last version. The head of
/// that version, written after the files were deleted, is another table's: a commit replaces it, and a process
/// that opened the table by it gets to the newest version.
#[tokio::test]
async fn shared_writer_and_a_late_head_of_the_same_version() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 5).await;
    timelake::flush().await;
    let head = dir.path().join("iot/r/metadata/timelake-head");
    let old = std::fs::read(&head).unwrap();
    let new = recreate_without_a_marker(dir.path(), opts(), 4).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert!(state.files.is_some(), "it has the files from the new table's head");
    std::fs::write(&head, &old).unwrap();
    let state = shared_append(&host, &state, 300).await.unwrap();
    assert_eq!(state.version, 6);
    assert_eq!(values(dir.path()).await, expected((200..204).chain(300..301)), "the commit replaced it");

    std::fs::write(&head, &old).unwrap();
    let opened = TableState::load(&&host, t.location()).await.unwrap();
    assert_ne!(opened.metadata.table_uuid().unwrap(), new.metadata().uuid().to_string());
    let first = shared_append(&host, &opened, 400).await.map(|t| t.version);
    assert!(matches!(&first, Err(WriteError::Conflict(e)) if e.contains("load it again")), "{first:?}");
    assert!(std::fs::read(&head).unwrap() != old, "the head is one of the table that is there");
    let opened = TableState::load(&&host, t.location()).await.unwrap();
    assert_eq!(opened.metadata.table_uuid().unwrap(), new.metadata().uuid().to_string());
    assert_eq!(shared_append(&host, &opened, 401).await.unwrap().version, 7);
    assert_eq!(values(dir.path()).await, expected((200..204).chain(300..301).chain(401..402)));
}

/// The data files of a version, by path.
async fn live_paths(host: &EngineHost, mut state: TableState) -> Vec<String> {
    let mut paths: Vec<_> = state.live_files(&host).await.unwrap().iter().map(|e| e.file.path.clone()).collect();
    paths.sort_unstable();
    paths
}

/// A writer that opens a table without a head, or with an older one, doesn't know its files. It reads them for the head
/// of its first commit, and that one has all of them. So a process that opens the table for each append, as a function
/// does, finds a head there the next time.
#[tokio::test]
async fn shared_writer_brings_the_head_back() {
    for (old_head, maintain) in [(false, false), (true, false), (false, true), (true, true)] {
        let case = format!("an old head: {old_head}, maintenance: {maintain}");
        let (dir, lake) = temp_lake();
        let head = dir.path().join("iot/r/metadata/timelake-head");
        let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..2).await;
        let old = std::fs::read(&head).unwrap();
        append_values(t.clone(), 2..5).await;
        std::fs::remove_file(&head).unwrap();
        if old_head {
            std::fs::write(&head, old).unwrap();
        }

        let host = EngineHost::new(&open(dir.path()));
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let options = SharedAppend { maintain: Some(maintain), ..SharedAppend::default() };
        let (appended, _) = append(&&host, state, &[value(5)], &options).await.unwrap();
        let stored = std::fs::read(&head).unwrap();
        assert_eq!(Header::parse(&stored).map(|h| h.version), Some(appended.version), "{case}");
        assert_eq!(values(dir.path()).await, expected(0..6), "{case}");

        // The files that the next process has from the head are those of the manifests.
        let read = host.faults.read.lock().unwrap().len();
        let opened = TableState::load(&&host, t.location()).await.unwrap();
        assert_eq!(opened.version, appended.version, "{case}");
        let from_head = live_paths(&host, opened).await;
        assert_eq!(host.faults.read.lock().unwrap()[read..], [head_uri(t.location())], "{case}: nothing else is read");
        let loaded = TableState::load_version(&&host, t.location(), appended.version).await.unwrap();
        assert_eq!(from_head, live_paths(&host, loaded).await, "{case}");
        assert_eq!(from_head.len(), 6, "{case}");
    }
}

/// A commit that merges the manifests has read them all, so the head that comes after it needs no more requests.
#[tokio::test]
async fn shared_writer_reads_the_manifests_it_merges_once() {
    use timelake_format::commit::MERGE_MANIFESTS_AT;

    let (dir, lake) = temp_lake();
    let head = dir.path().join("iot/r/metadata/timelake-head");
    let commits = i32::try_from(MERGE_MANIFESTS_AT).unwrap();
    let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..commits).await;
    timelake::flush().await;
    std::fs::remove_file(&head).unwrap();

    let host = EngineHost::new(&open(dir.path()));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let options = SharedAppend { maintain: Some(false), ..SharedAppend::default() };
    let (appended, _) = append(&&host, state, &[value(commits)], &options).await.unwrap();
    let read = host.faults.read.lock().unwrap().clone();
    let manifests = read.iter().filter(|uri| uri.ends_with("-m.avro")).count();
    assert_eq!(manifests, MERGE_MANIFESTS_AT, "{read:?}");
    assert_eq!(Header::parse(&std::fs::read(&head).unwrap()).map(|h| h.version), Some(appended.version));
    let loaded = TableState::load_version(&&host, t.location(), appended.version).await.unwrap();
    assert_eq!(live_paths(&host, appended).await, live_paths(&host, loaded).await);
}

/// The manifests that `host` has read since the last call.
fn manifests_read(host: &EngineHost) -> Vec<String> {
    let mut read = std::mem::take(&mut *host.faults.read.lock().unwrap());
    read.retain(|uri| uri.ends_with("-m.avro"));
    read
}

/// The live files of a version, with what orders them.
async fn live_entries(host: &EngineHost, mut state: TableState) -> Vec<(String, i64, i64, i64)> {
    let live = state.live_files(&host).await.unwrap().iter();
    let mut files: Vec<_> =
        live.map(|e| (e.file.path.clone(), e.sequence_number, e.file_sequence_number, e.snapshot_id)).collect();
    files.sort_unstable();
    files
}

/// With an outdated head there, a writer reads what the commits since have added and removed, however many manifests
/// the table has, and whether or not its manifests were merged since.
#[tokio::test]
async fn shared_writer_with_an_outdated_head_reads_what_is_new() {
    // The table has 8 manifests after 8 appends, and the ninth merges them.
    for (first, since, merged) in
        [(3, 1, false), (3, 4, false), (7, 1, false), (8, 1, true), (6, 5, true), (8, 5, true)]
    {
        let case = format!("{since} appends since the one after {first}");
        let (dir, lake) = temp_lake();
        let head = dir.path().join("iot/r/metadata/timelake-head");
        let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..first).await;
        let old = std::fs::read(&head).unwrap();
        append_values(t.clone(), first..first + since).await;
        std::fs::write(&head, old).unwrap();

        let host = EngineHost::new(&open(dir.path()));
        let state = TableState::load(&&host, t.location()).await.unwrap();
        assert!(state.files.is_none());
        let all = TableState::load_version(&&host, t.location(), state.version).await.unwrap();
        let all = live_entries(&host, all).await;
        let of_the_table = manifests_read(&host);
        assert_eq!(of_the_table.iter().any(|uri| uri.contains("-merged-")), merged, "{case}: {of_the_table:?}");

        assert_eq!(live_entries(&host, state.clone()).await, all, "{case}");
        let read = manifests_read(&host);
        assert_eq!(read.len(), usize::try_from(since).unwrap(), "{case}: {read:?}");
        assert!(read.iter().all(|uri| uri.contains("-added-")), "{case}: {read:?}");

        // The next append does the same for its head, unless it merges the manifests itself.
        let appended = shared_append(&host, &state, 100).await.unwrap();
        let read = manifests_read(&host);
        let needed = if of_the_table.len() == 8 { 8 } else { usize::try_from(since).unwrap() };
        assert_eq!(read.len(), needed, "{case}: {read:?}");
        let from_head = TableState::load(&&host, t.location()).await.unwrap();
        assert!(from_head.files.is_some() && from_head.version == appended.version, "{case}");
        let all = TableState::load_version(&&host, t.location(), appended.version).await.unwrap();
        assert_eq!(live_entries(&host, from_head).await, live_entries(&host, all).await, "{case}");
    }
}

/// How many requests an append waits for one after the other, which is most of its time on an object store: each takes a
/// second here, and nothing else takes any. "Request and byte counts" in CI has the number of all requests; one that is
/// sent beside another costs no time.
#[tokio::test(start_paused = true)]
async fn requests_in_a_row_of_an_append() {
    let (dir, lake) = temp_lake();
    let head = dir.path().join("iot/r/metadata/timelake-head");
    let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..3).await;
    // Until the table is open, until the version is written, and until the append is done; and the files merged.
    let append_one = async |i: i32, maintain: bool| {
        let host = EngineHost::new(&open(dir.path()));
        host.faults.seconds.store(1, Ordering::Relaxed);
        let began = tokio::time::Instant::now();
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let opened = began.elapsed().as_secs();
        let committed = Arc::new(AtomicU64::new(0));
        let at = committed.clone();
        host.faults.after_metadata_put.set(async move { at.store(began.elapsed().as_secs(), Ordering::Relaxed) });
        let options = SharedAppend { maintain: Some(maintain), ..SharedAppend::default() };
        let report = append(&&host, state, &[value(i)], &options).await.unwrap().1;
        let merged = report.maintenance.map_or(0, |done| done.unwrap().files_rewritten);
        ([opened, committed.load(Ordering::Relaxed), began.elapsed().as_secs()], merged)
    };
    // To the version: the data file, the manifest list and the last-value index of before, the new ones with the
    // manifest, and the version. After it: its check, the look at the stored head beside the hint, and the new head. To
    // go on from a head that isn't the newest, or without one, it reads manifests before that look.
    assert_eq!(append_one(10, false).await, ([1, 5, 8], 0));
    let outdated = std::fs::read(&head).unwrap();
    append_one(11, false).await;
    std::fs::write(&head, &outdated).unwrap();
    assert_eq!(append_one(12, false).await, ([2, 7, 11], 0), "a head that is one version behind");
    std::fs::remove_file(&head).unwrap();
    assert_eq!(append_one(13, false).await, ([2, 7, 11], 0), "no head");
    assert_eq!(append_one(14, true).await, ([1, 5, 29], 8), "a merge");
    assert_eq!(append_one(15, true).await, ([1, 5, 8], 0), "nothing to merge");
}

/// The manifests of all snapshots, which are 100 by default, are read several at a time. A request takes a second, as
/// above.
#[tokio::test(start_paused = true)]
async fn an_expiry_reads_manifests_at_once() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let mut o = opts();
    o.properties.insert(property::MAX_SNAPSHOTS.into(), "40".into());
    let t = append_values(lake.create_table("iot.r", &schema(), o).await.unwrap(), 0..64).await;
    let host = EngineHost::new(&open(dir.path()));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    host.faults.seconds.store(1, Ordering::Relaxed);
    let began = tokio::time::Instant::now();
    let expire_only = SharedMaintain { compact: false, retention: false, ..SharedMaintain::default() };
    let report = maintain(&&host, state, &expire_only).await.unwrap().1;
    // One after another, it took 150.
    assert_eq!((report.snapshots_expired, began.elapsed().as_secs()), (24, 31));
}

/// With a head from before a compaction, a writer reads the manifests that the compaction and later commits have
/// written, and not those of files that it left alone.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_with_a_head_from_before_a_compaction_reads_what_it_changed() {
    let (dir, lake) = temp_lake();
    let head = dir.path().join("iot/r/metadata/timelake-head");
    let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..3).await;
    // Another day's only file.
    let (t, _) = t.append(&[batch(T0 + 5 * DAY, 1, 1, 1, |_, _| 5.0)], no_maintenance()).await.unwrap();
    timelake::flush().await;
    let old = std::fs::read(&head).unwrap();
    let before: Vec<_> = t.manifests().await.unwrap().iter().map(|m| m.manifest_path.clone()).collect();
    let (t, report) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
    assert_eq!(report.files_rewritten, 3);
    let t = append_values(t, 10..11).await;
    let now: Vec<_> = t.manifests().await.unwrap().iter().map(|m| m.manifest_path.clone()).collect();
    let left: Vec<_> = now.iter().filter(|path| before.contains(path)).collect();
    assert_eq!(left.len(), 1, "{now:?}");
    std::fs::write(&head, old).unwrap();

    let host = EngineHost::new(&open(dir.path()));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert!(state.files.is_none());
    let all = TableState::load_version(&&host, t.location(), state.version).await.unwrap();
    let all = live_entries(&host, all).await;
    manifests_read(&host);
    assert_eq!(live_entries(&host, state).await, all);
    let read = manifests_read(&host);
    assert_eq!(read.len(), now.len() - 1, "{read:?} of {now:?}");
    assert!(!read.contains(left[0]), "{read:?}");
}

/// A writer that lost a race knows the files of the version it started from. For its head it only reads what the others
/// have added, also if their heads aren't there.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_reads_what_others_added_when_it_lost_a_race() {
    let (dir, lake) = temp_lake();
    let head = dir.path().join("iot/r/metadata/timelake-head");
    let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..3).await;
    let host = EngineHost::new(&open(dir.path()));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    assert!(state.files.is_some());
    host.faults.before_metadata_put.set({
        let (dir, head) = (dir.path().to_path_buf(), head.clone());
        async move {
            append_values(open(&dir).table("iot.r").await.unwrap(), 10..12).await;
            std::fs::remove_file(head).unwrap();
        }
    });
    let appended = shared_append(&host, &state, 3).await.unwrap();
    assert_eq!(manifests_read(&host).len(), 2);
    let stored = std::fs::read(&head).unwrap();
    assert_eq!(Header::parse(&stored).map(|h| h.version), Some(appended.version));
    let from_head = TableState::load(&&host, t.location()).await.unwrap();
    let all = TableState::load_version(&&host, t.location(), appended.version).await.unwrap();
    assert_eq!(live_entries(&host, from_head).await, live_entries(&host, all).await);
    assert_eq!(values(dir.path()).await, expected((0..4).chain(10..12)));
}

/// What another process commits while a shared writer is about to.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Other {
    Append,
    /// Enough of them to merge the manifests.
    Appends,
    /// Removes a file of a later day, and rewrites the manifest that has it.
    Remove,
    /// A version without a new snapshot.
    Setting,
    Expire,
    /// Goes back to the snapshot before the current one, if that hasn't expired.
    Rollback,
    /// Adds a column, as another program does.
    Schema,
    /// Merges all files of each day, if there are several.
    Compact,
}

impl Other {
    const ALL: [Self; 8] = [
        Self::Append,
        Self::Appends,
        Self::Remove,
        Self::Setting,
        Self::Expire,
        Self::Rollback,
        Self::Schema,
        Self::Compact,
    ];

    /// Whether it can change rows or files that were there before, or do nothing.
    fn replaces(self) -> bool {
        matches!(self, Self::Rollback | Self::Schema | Self::Compact)
    }
}

/// A table with one value (from 0) for each of the first day's files, and 100 to 103 in one file each on the days after.
struct Days(PathBuf);

impl Days {
    const LATER: std::ops::Range<i32> = 100..104;

    async fn create(lake: &Lake, first: i32) -> timelake::Table {
        let mut o = expiring(1, "off");
        o.properties.insert(property::SNAPSHOT_RETENTION.into(), "0s".into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in Self::LATER {
            let rows = batch(T0 + i64::from(i - 99) * DAY, 1, 1, 1, |_, _| f64::from(i));
            t = t.append(&[rows], no_maintenance()).await.unwrap().0;
        }
        append_values(t, 0..first).await
    }

    /// Commits `other`. Returns the values that it adds, and the one that it removes.
    async fn commit(&self, other: Other) -> (std::ops::Range<i32>, Option<i32>) {
        let t = open(&self.0).table("iot.r").await.unwrap();
        // Each version is higher than all before.
        let next = 1000 * i32::try_from(t.version()).unwrap();
        let mut removed = None;
        let added = match other {
            Other::Append => next..next + 1,
            Other::Appends => next..next + 9,
            _ => 0..0,
        };
        match other {
            Other::Append | Other::Appends => _ = append_values(t, added.clone()).await,
            Other::Remove => {
                let host = EngineHost::new(&open(&self.0));
                let state = TableState::load(&&host, t.location()).await.unwrap();
                removed = Some(Self::remove(&host, state, |i| Self::LATER.contains(&i)).await.unwrap());
            }
            Other::Setting => {
                let interval = format!("{next}s");
                t.set_properties(&[(property::VERSION_CHECK_INTERVAL, Some(&interval))]).await.unwrap();
            }
            Other::Expire => _ = t.maintain(expire_only()).await.unwrap(),
            Other::Rollback => {
                let parent = t.current_snapshot().unwrap().parent_snapshot_id();
                if let Some(parent) = parent.filter(|id| t.metadata().snapshot_by_id(*id).is_some()) {
                    t.rollback(parent).await.unwrap();
                }
            }
            Other::Schema => self.add_column(&t).await,
            Other::Compact => {
                let options = MaintainOptions { expire: false, retention: false, ..MaintainOptions::default() };
                t.maintain(options).await.unwrap();
            }
        }
        timelake::flush().await;
        (added, removed)
    }

    /// Commits a version of `t` with one more column.
    async fn add_column(&self, t: &timelake::Table) {
        let from = metadata_uri(t.location(), t.version());
        let file = t.lake().storage().read(&from).await.unwrap();
        let mut json: serde_json::Value = serde_json::from_slice(&file).unwrap();
        let (schemas, current) = (json["schemas"].as_array().unwrap(), &json["current-schema-id"]);
        let mut schema = schemas.iter().find(|s| s["schema-id"] == *current).unwrap().clone();
        let id = schemas.iter().map(|s| s["schema-id"].as_i64().unwrap()).max().unwrap() + 1;
        let field = json["last-column-id"].as_i64().unwrap() + 1;
        schema["schema-id"] = id.into();
        let column = json!({"id": field, "name": format!("c{field}"), "required": false, "type": "long"});
        schema["fields"].as_array_mut().unwrap().push(column);
        json["schemas"].as_array_mut().unwrap().push(schema);
        json["current-schema-id"] = id.into();
        json["last-column-id"] = field.into();
        let at = json["last-updated-ms"].as_i64().unwrap();
        json["metadata-log"].as_array_mut().unwrap().push(json!({"metadata-file": from, "timestamp-ms": at}));
        json["last-updated-ms"] = (at + 1).into();
        let path = self.0.join(format!("iot/r/metadata/v{}.metadata.json", t.version() + 1));
        std::fs::write(path, serde_json::to_vec(&json).unwrap()).unwrap();
    }

    /// Removes the first file with one of the `values`. Returns the value.
    async fn remove(host: &EngineHost, mut state: TableState, values: impl Fn(i32) -> bool) -> Result<i32, WriteError> {
        let day = |e: &Entry| time_partition(&e.file).unwrap() - i32::try_from(T0 / DAY).unwrap();
        // The first day's files all count as value 0 here.
        let value = |e: &Entry| if day(e) == 0 { 0 } else { 99 + day(e) };
        let files = state.live_files(&host).await.unwrap();
        let file = files.iter().filter(|e| values(value(e))).min_by_key(|e| e.sequence_number).unwrap().clone();
        let removed = value(&file);
        let change = Commit::Delete { removed: vec![file], lvi_cutoff: None, dropped_before: None };
        commit(&host, state, &change, &HashMap::<String, String>::new()).await?;
        Ok(removed)
    }
}

/// Checks what the manifests of `iot.r` say: the snapshot that has them first and its sequence number, and the same of a
/// file in each snapshot. No manifest and no data file is there that nothing uses.
async fn check_manifests(dir: &Path, case: &str) {
    let lake = open(dir);
    let (t, host) = (lake.table("iot.r").await.unwrap(), EngineHost::new(&lake));
    let (mut files, mut used) = (HashMap::new(), HashSet::new());
    let mut snapshots: Vec<_> = t.metadata().snapshots().collect();
    snapshots.sort_by_key(|s| s.sequence_number());
    for (i, snapshot) in snapshots.into_iter().enumerate() {
        let list = lake.storage().read(snapshot.manifest_list()).await.unwrap();
        used.insert(snapshot.manifest_list().to_string());
        used.extend(snapshot.summary().additional_properties.get(summary::LAST_VALUE_INDEX).cloned());
        for manifest in read_manifest_list(&list).unwrap() {
            let (by, number) = (manifest.added_snapshot_id, manifest.sequence_number);
            // The first snapshot can have some of snapshots that have expired.
            if by == snapshot.snapshot_id() || i > 0 && !used.contains(&manifest.path) {
                let first = (snapshot.snapshot_id(), snapshot.sequence_number());
                assert_eq!((by, number), first, "{case}: {}", manifest.path);
            }
            for e in TableState::manifest(&&host, &manifest).await.unwrap() {
                let numbers = (e.snapshot_id, e.sequence_number, e.file_sequence_number);
                match e.status {
                    Status::Deleted => assert_eq!(e.snapshot_id, by, "{case}: {}", manifest.path),
                    Status::Added => assert_eq!((numbers.0, numbers.2), (by, number), "{case}: {}", manifest.path),
                    Status::Existing => {}
                }
                if e.status != Status::Deleted {
                    used.insert(e.file.path.clone());
                    assert_eq!(*files.entry(e.file.path.clone()).or_insert(numbers), numbers, "{case}");
                }
            }
            used.insert(manifest.path);
        }
    }
    let objects = lake.storage().list(t.location()).await.unwrap().into_iter().map(|o| o.uri);
    let unused: Vec<_> = objects
        .filter(|uri| !used.contains(uri) && [".avro", ".parquet"].iter().any(|end| uri.ends_with(end)))
        .collect();
    assert_eq!(unused, Vec::<String>::new(), "{case}");
}

/// What a shared writer commits, on a table with this many files on the first day.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Own {
    /// An append that carries the manifests over.
    Append = 1,
    /// One that merges them.
    MergingAppend = 4,
    Compaction = 5,
    Removal = 6,
}

/// What happens while a shared writer commits.
#[derive(Clone, Debug)]
struct Meanwhiles {
    /// What others commit right before each of its attempts.
    others: Vec<Other>,
    /// The first of them commits before it begins.
    late: bool,
    /// The attempt after those lands, but its answer is that it didn't: an error, or that the file was there. What
    /// others commit before the writer looks.
    lost_answer: Option<(usize, Option<Other>)>,
}

/// Lets a shared writer commit `own`.
async fn commit_among_others(own: Own, meanwhile: Meanwhiles) {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let case = format!("{own:?}, {meanwhile:?}");
    let Meanwhiles { others, late, lost_answer } = meanwhile;
    let (dir, lake) = temp_lake();
    let t = Days::create(&lake, own as i32).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load_version(&&host, t.location(), t.version()).await.unwrap();
    let changes = Arc::<Mutex<Vec<_>>>::default();
    // What the table had after the last of the others, and whether the writer's commit had landed by then.
    let seen = Arc::new(Mutex::new((values(dir.path()).await, false)));
    let commits = |other: Other, landed: bool| {
        let (days, changes, seen) = (Days(dir.path().to_path_buf()), changes.clone(), seen.clone());
        async move {
            let change = days.commit(other).await;
            changes.lock().unwrap().push(change);
            let now = values(&days.0).await;
            *seen.lock().unwrap() = (now, landed);
        }
    };
    let races = others.len();
    let replaced = others.iter().chain(lost_answer.iter().flat_map(|(_, then)| then)).any(|other| other.replaces());
    let merged = others.contains(&Other::Compact);
    for (i, other) in others.into_iter().enumerate() {
        if late && i == 0 {
            commits(other, false).await;
        } else {
            host.faults.before_publish.lock().unwrap().push_back(Box::pin(commits(other, false)));
        }
    }
    if let Some((fault, then)) = lost_answer {
        let landed = then.map_or(async {}.boxed(), |other| commits(other, true).boxed());
        host.faults.fail_metadata_put(races, fault, landed);
    }
    let mut own_values: Vec<i32> = (0..own as i32).collect();
    match own {
        Own::Append | Own::MergingAppend => {
            shared_append(&host, &state, 50).await.unwrap();
            own_values.push(50);
        }
        Own::Compaction => {
            let options = SharedMaintain { expire: false, retention: false, ..SharedMaintain::default() };
            let (_, report) = maintain(&&host, state, &options).await.unwrap();
            assert!(replaced || report.files_rewritten >= 5, "{case}: {report:?}");
        }
        Own::Removal => match Days::remove(&host, state, |value| value == 0).await {
            Ok(_) => own_values.retain(|value| *value != 0),
            Err(WriteError::Conflict(e)) if merged => assert!(e.contains("no longer in the table"), "{case}: {e}"),
            Err(e) => panic!("{case}: {e}"),
        },
    }
    assert!(replaced || host.faults.before_publish.lock().unwrap().is_empty(), "{case}");
    timelake::flush().await;

    let (seen, landed) = seen.lock().unwrap().clone();
    let mut expected = if replaced {
        // A rollback can bring back what was removed. So it is what was there right before the commit, and the commit.
        let own_values = if landed { vec![] } else { own_values };
        let removes = !landed && own == Own::Removal && !own_values.contains(&0);
        let appended = own_values.iter().filter(|value| **value == 50).map(|value| f64::from(*value));
        seen.into_iter().filter(|value| !removes || *value != 0.0).chain(appended).collect()
    } else {
        let changes = changes.lock().unwrap().clone();
        let added = changes.iter().flat_map(|(added, _)| added.clone());
        let removed = |value: &i32| changes.iter().any(|(_, removed)| *removed == Some(*value));
        expected(own_values.into_iter().chain(Days::LATER).chain(added).filter(|value| !removed(value)))
    };
    expected.sort_by(f64::total_cmp);
    assert_eq!(values(dir.path()).await, expected, "{case}");
    check_manifests(dir.path(), &case).await;
}

/// A commit that lost a race uses the manifests that it has written again, if it can. Whatever others have committed,
/// once or twice, and also if the writer began with an old version, the table is the one that it is without a race: all
/// rows once, and each file with the numbers of its commit.
#[test]
fn a_shared_commit_that_lost_races_leaves_a_whole_table() {
    let twice = Other::ALL.into_iter().flat_map(|first| Other::ALL.map(|second| vec![first, second]));
    let races: Vec<Vec<Other>> = Other::ALL.into_iter().map(|other| vec![other]).chain(twice).collect();
    let race = |late| races.iter().map(move |others| Meanwhiles { others: others.clone(), late, lost_answer: None });
    // Both together would take long.
    let late = race(true).filter(|case| case.others.len() == 1 || !case.others.iter().any(|other| other.replaces()));
    whatever_happens(race(false).chain(late));
}

/// The same if the first or the second attempt lands without the writer being told so: it finds its commit, and deletes
/// nothing of it, whatever others commit before it looks.
#[test]
fn a_shared_commit_that_landed_without_an_answer_is_found() {
    let none_or_one = || std::iter::once(None).chain(Other::ALL.map(Some));
    let mut cases = vec![];
    for fault in [METADATA_LANDS_THEN_FAILS, METADATA_LANDS_THEN_LOSES] {
        for (before, after) in none_or_one().flat_map(|before| none_or_one().map(move |after| (before, after))) {
            let replaces = [before, after].into_iter().flatten().any(Other::replaces);
            if replaces && before.is_some() && after.is_some() {
                // They would take long.
                continue;
            }
            let others = before.into_iter().collect();
            cases.push(Meanwhiles { others, late: false, lost_answer: Some((fault, after)) });
        }
    }
    whatever_happens(cases);
}

/// The writer has lost a race, and keeps the manifests that it has written for its next attempt. Before that one, the
/// table is dropped, and created again or not. Nothing of the commit goes into the next table, or is left beside it.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_commit_that_lost_a_race_leaves_the_next_table_alone() {
    for (own, created_again) in
        [Own::Append, Own::MergingAppend].into_iter().flat_map(|own| [(own, false), (own, true)])
    {
        let case = format!("{own:?}, created again: {created_again}");
        let (dir, lake) = temp_lake();
        let t = Days::create(&lake, own as i32).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load_version(&&host, t.location(), t.version()).await.unwrap();
        let path = dir.path().to_path_buf();
        let race = async move { _ = Days(path).commit(Other::Append).await };
        let path = dir.path().to_path_buf();
        let gone = async move {
            if created_again {
                recreate(path, 2).await;
            } else {
                open(&path).drop_table("iot.r").await.unwrap();
            }
        };
        host.faults.before_publish.lock().unwrap().extend([race.boxed(), gone.boxed()]);
        let appended = shared_append(&host, &state, 50).await.map(|t| t.version);
        assert!(host.faults.before_publish.lock().unwrap().is_empty(), "{case}: it took one attempt");
        if created_again {
            assert!(matches!(appended, Err(WriteError::Conflict(_))), "{case}: {appended:?}");
            assert_eq!(values(dir.path()).await, expected(200..202), "{case}");
            check_manifests(dir.path(), &case).await;
        } else {
            assert!(matches!(appended, Err(WriteError::NotFound(_))), "{case}: {appended:?}");
            let left = files_under(&dir.path().join("iot")).into_iter();
            let left = left.filter(|p| !p.to_string_lossy().contains("/metadata/v"));
            assert_eq!(left.collect::<Vec<_>>(), Vec::<PathBuf>::new(), "{case}");
        }
    }
}

/// The writer's append has the eighth small file, so the merge is its turn. The store says that the append was refused,
/// though it wasn't, and others append before the writer finds it. If another writer's file has the number of its version
/// by then, it goes on with the newest version. The turn goes by its own commit, not by the newest.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_append_that_is_found_later_still_has_its_turn() {
    for (others, renumbered) in [(0, false), (3, false), (7, false), (3, true), (7, true)] {
        let what = format!("{others} others, another file: {renumbered}");
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let t = append_values(t, 0..7).await;
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let (path, version) = (dir.path().to_path_buf(), state.version);
        let after = async move {
            for i in 100..100 + others {
                let t = open(&path).table("iot.r").await.unwrap();
                let (_, report) = t.append(&[value(i)], AppendOptions::default()).await.unwrap();
                assert!(report.maintenance.is_none(), "{others} others: {i} merged");
            }
            timelake::flush().await;
            if renumbered {
                let behind = change_of(&metadata_file(&path, version));
                std::fs::write(metadata_file(&path, version + 1), behind).unwrap();
            }
        };
        host.faults.fail_metadata_put(0, METADATA_LANDS_THEN_LOSES, after.boxed());
        let (after, report) = append(&&host, state, &[value(7)], &SharedAppend::default()).await.unwrap();
        let merged = report.maintenance.map_or(0, |done| done.unwrap().files_rewritten);
        assert!(merged >= 8, "{what}: merged {merged}");
        assert!(after.version > t.version() + 1 + u64::try_from(others).unwrap(), "{what}");
        assert_eq!(values(dir.path()).await, expected((0..8).chain(100..100 + others)), "{what}");
    }
}

/// Runs each case with each kind of commit.
fn whatever_happens(cases: impl IntoIterator<Item = Meanwhiles>) {
    let cases: Vec<_> = cases.into_iter().collect();
    std::thread::scope(|threads| {
        for own in [Own::Append, Own::MergingAppend, Own::Compaction, Own::Removal] {
            for cases in cases.chunks(cases.len().div_ceil(2)) {
                threads.spawn(move || {
                    let runtime = tokio::runtime::Runtime::new().unwrap();
                    for case in cases {
                        runtime.block_on(commit_among_others(own, case.clone()));
                    }
                });
            }
        }
    });
}

/// A merge that lost a race to an append reads no manifest for its next attempt, and writes only a manifest list.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_merge_that_lost_a_race_keeps_its_manifests() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let t = Days::create(&lake, 5).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    for _ in 0..2 {
        let days = Days(dir.path().to_path_buf());
        let append = async move { _ = days.commit(Other::Append).await };
        host.faults.before_publish.lock().unwrap().push_back(Box::pin(append));
    }
    let options = SharedMaintain { expire: false, retention: false, ..SharedMaintain::default() };
    maintain(&&host, state, &options).await.unwrap();
    let names = host.faults.operation_names.lock().unwrap().clone();
    let attempts: Vec<_> = names.split_inclusive(|n| n.starts_with("put") && n.ends_with(".metadata.json")).collect();
    let (first, [second, third, _after]) = attempts.split_first().unwrap() else { panic!("{names:?}") };
    let count = |of: &[String], what: &str, part: &str| {
        of.iter().filter(|name| name.starts_with(what) && name.contains(part)).count()
    };
    assert_eq!((count(first, "get", "-m.avro"), count(first, "put", "-m.avro")), (2, 3), "{first:?}");
    for next in [second, third] {
        assert_eq!((count(next, "get", "-m.avro"), count(next, "put", "-m.avro")), (0, 0), "{next:?}");
        assert_eq!(count(next, "put", ".avro"), 1, "{next:?}");
    }
    check_manifests(dir.path(), "").await;
}

/// An attempt that ends before it has written its manifests keeps none: here the last-value index of the version that it
/// began with has expired, and that version's metadata file is still there.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_attempt_that_wrote_nothing_keeps_nothing() {
    let (dir, lake) = temp_lake();
    let t = Days::create(&lake, 4).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load_version(&&host, t.location(), t.version()).await.unwrap();
    let index = state.last_value_index().unwrap();
    Days(dir.path().to_path_buf()).commit(Other::Append).await;
    lake.storage().delete(&index).await.unwrap();
    let state = shared_append(&host, &state, 50).await.unwrap();
    assert_eq!(state.version, t.version() + 2);
    let reads = host.faults.operation_names.lock().unwrap().iter().filter(|name| name.contains("lvi-")).count();
    assert!(reads >= 2, "the first attempt has looked for the index");
    let mut uris: Vec<String> = lake.storage().list(t.location()).await.unwrap().into_iter().map(|o| o.uri).collect();
    uris.retain(|uri| uri.ends_with("-m.avro"));
    for manifest in state.manifests(&&host).await.unwrap() {
        assert!(uris.contains(&manifest.path), "{} is there", manifest.path);
    }
    assert_eq!(values(dir.path()).await.len(), 10);
}

/// Neither does one that ends because its version has expired, while the upload of a manifest failed: the next attempt
/// can't use a file that isn't there. Here each request of an idle writer's append fails once.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_attempt_keeps_no_manifest_that_was_not_written() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 1, 3).await;
    let idle = TableState::load(&&EngineHost::new(&lake), t.location()).await.unwrap();
    thirty_more(dir.path().into()).await;
    let mut there = expected((0..3).chain(100..130));
    let mut committed = 0;
    for n in 1.. {
        let host = EngineHost::new(&open(dir.path()));
        host.faults.fail_operation.store(n, Ordering::Relaxed);
        let own = 1000 + i32::try_from(n).unwrap();
        let result = shared_append(&host, &idle, own).await;
        timelake::flush().await;
        let now = values(dir.path()).await;
        // A failed request of the check after the commit leaves it unknown whether that is the table's.
        let landed = matches!(result, Err(WriteError::CommitUnknown(_))) && now.len() > there.len();
        if result.is_ok() || landed {
            there.push(f64::from(own));
            committed += 1;
        }
        assert_eq!(now, there, "request {n}: {result:?}");
        if host.faults.operations.load(Ordering::Relaxed) < n {
            break;
        }
    }
    assert!(committed > 5, "{committed}");
}

/// Whatever has happened since an outdated head was written, a writer that finds it gets the files that the manifests
/// have, and leaves a head with them: appends, compaction, retention, rollbacks, and expired snapshots.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_gets_the_files_from_any_outdated_head() {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    let now = chrono::Utc::now().timestamp_micros();
    let (mut fewer, mut all_read) = (0, 0);
    for seed in 0..40 {
        let mut rng = StdRng::seed_from_u64(seed);
        let (dir, lake) = temp_lake();
        let head = dir.path().join("iot/r/metadata/timelake-head");
        let mut options = opts();
        for (key, value) in [
            (timelake::property::RETENTION, "30d"),
            (timelake::property::SNAPSHOT_RETENTION, "0s"),
            (timelake::property::EXPIRED_FILE_RETENTION, "off"),
            (timelake::property::MIN_SNAPSHOTS, ["1", "3", "20"][rng.random_range(0..3)]),
        ] {
            options.properties.insert(key.into(), value.into());
        }
        let mut t = lake.create_table("iot.r", &schema(), options).await.unwrap();
        timelake::flush().await;
        let (mut heads, mut done) = (vec![std::fs::read(&head).unwrap()], vec![]);
        for i in 0..14 {
            let maintenance = |compact, retention, expire| MaintainOptions {
                compact,
                retention,
                expire,
                ..MaintainOptions::default()
            };
            let step = rng.random_range(0..20);
            t = match step {
                0..=2 => t.maintain(maintenance(true, false, false)).await.unwrap().0,
                3 => t.maintain(maintenance(false, true, false)).await.unwrap().0,
                4..=5 => t.maintain(maintenance(false, false, true)).await.unwrap().0,
                6 if t.metadata().snapshots().len() > 1 => {
                    let snapshots: Vec<_> = t.metadata().snapshots().map(|s| s.snapshot_id()).collect();
                    t.rollback(snapshots[rng.random_range(0..snapshots.len())]).await.unwrap()
                }
                // Rows of today, or old ones that retention drops.
                _ => {
                    let start = if step % 3 == 0 { T0 } else { now } + i;
                    t.append(&[batch(start, 1, 1, 1, |_, _| 1.0)], no_maintenance()).await.unwrap().0
                }
            };
            timelake::flush().await;
            done.push(step);
            heads.push(std::fs::read(&head).unwrap());
        }

        // The last one also gets an append.
        let last = heads.remove(rng.random_range(0..heads.len() - 1));
        heads.push(last);
        for (i, old) in heads.iter().enumerate() {
            let version = Header::parse(old).unwrap().version;
            std::fs::write(&head, old).unwrap();
            let host = EngineHost::new(&open(dir.path()));
            let state = TableState::load(&&host, t.location()).await.unwrap();
            let case = format!("seed {seed}, {done:?}, a head of version {version} at {}", state.version);
            let newest = TableState::load_version(&&host, t.location(), state.version).await.unwrap();
            let all = live_entries(&host, newest).await;
            let mut of_the_table = manifests_read(&host);
            let outdated = state.earlier.is_some();
            assert_eq!(live_entries(&host, state.clone()).await, all, "{case}");
            if outdated && !of_the_table.is_empty() {
                let mut read = manifests_read(&host);
                read.sort_unstable();
                of_the_table.sort_unstable();
                if read == of_the_table { all_read += 1 } else { fewer += 1 }
            }

            if i + 1 < heads.len() {
                continue;
            }
            let appended = shared_append(&host, &state, 100).await.unwrap();
            let from_head = TableState::load(&&host, t.location()).await.unwrap();
            assert!(from_head.files.is_some() && from_head.version == appended.version, "{case}");
            let newest = TableState::load_version(&&host, t.location(), appended.version).await.unwrap();
            assert_eq!(live_entries(&host, from_head).await, live_entries(&host, newest).await, "{case}");
        }
    }
    println!("{fewer} times fewer manifests than all, {all_read} times all");
    assert!(fewer > 150 && all_read > 50, "{fewer} times fewer manifests than all, {all_read} times all");
}

/// An outdated head with the right version and snapshot, but the wrong files: one is missing, one that compaction has
/// replaced is still there, or one has another number of rows. Only the counters of the manifest list show it. The
/// writer then reads all manifests, and the next head is right.
#[tokio::test]
async fn shared_writer_finds_a_head_with_the_wrong_files_by_the_counters() {
    for (wrong, merged) in ["missing", "left over", "other rows"].into_iter().flat_map(|w| [(w, false), (w, true)]) {
        let case = format!("{wrong}, merged since: {merged}");
        let (dir, lake) = temp_lake();
        let head = dir.path().join("iot/r/metadata/timelake-head");
        let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..3).await;
        let gone = t.files().await.unwrap()[0].data_file.file_path().to_string();
        let before = Contents::decode(&std::fs::read(&head).unwrap(), built_in).unwrap().files;
        let (compacted, _) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
        // With the one that compaction adds, the table has 4 files in 5 manifests, or in 8 for the ninth to merge.
        let t = append_values(compacted, 3..if merged { 9 } else { 6 }).await;
        let old = Contents::decode(&std::fs::read(&head).unwrap(), built_in).unwrap();
        let mut files = old.files;
        match wrong {
            "missing" => drop(files.pop()),
            "left over" => files.push(before.into_iter().find(|e| e.file.path == gone).unwrap()),
            _ => {
                let mut file = (*files[0].file).clone();
                file.record_count += 1;
                files[0].file = Arc::new(file);
            }
        }
        let codec = built_in("arrow").unwrap();
        let old = HeadBuilder::new(old.version, codec, old.metadata_json, &files, 0).unwrap().finish().unwrap();
        append_values(t.clone(), 10..12).await;
        std::fs::write(&head, &old).unwrap();

        let host = EngineHost::new(&open(dir.path()));
        let state = TableState::load(&&host, t.location()).await.unwrap();
        assert!(state.earlier.is_some(), "{case}: nothing else is wrong with the head");
        let newest = TableState::load_version(&&host, t.location(), state.version).await.unwrap();
        let all = live_entries(&host, newest).await;
        let mut of_the_table = manifests_read(&host);
        of_the_table.sort_unstable();
        assert_eq!(of_the_table.iter().any(|uri| uri.contains("-merged-")), merged, "{case}: {of_the_table:?}");
        assert_eq!(live_entries(&host, state.clone()).await, all, "{case}");
        let read = manifests_read(&host);
        assert!(of_the_table.iter().all(|uri| read.contains(uri)), "{case}: all are read, {read:?}");

        let appended = shared_append(&host, &state, 100).await.unwrap();
        let from_head = TableState::load(&&host, t.location()).await.unwrap();
        assert!(from_head.files.is_some() && from_head.version == appended.version, "{case}");
        let newest = TableState::load_version(&&host, t.location(), appended.version).await.unwrap();
        assert_eq!(live_entries(&host, from_head).await, live_entries(&host, newest).await, "{case}");
    }
}

/// A writer reads at most `head-read-bytes` of manifests for the head. If that isn't enough, it leaves no older head,
/// reads no manifest, and commits as fast as before. The next commit that merges the manifests brings the head back.
#[tokio::test]
async fn shared_writer_reads_no_more_than_allowed_for_the_head() {
    for (bytes, old_head) in [("0", true), ("0", false), ("1", true), ("1", false)] {
        let case = format!("{bytes} bytes, an old head: {old_head}");
        let (dir, lake) = temp_lake();
        let head = dir.path().join("iot/r/metadata/timelake-head");
        let mut options = opts();
        options.properties.insert(timelake::property::HEAD_READ_BYTES.into(), bytes.into());
        let t = append_values(lake.create_table("iot.r", &schema(), options).await.unwrap(), 0..2).await;
        let old = std::fs::read(&head).unwrap();
        append_values(t.clone(), 2..5).await;
        std::fs::remove_file(&head).unwrap();
        if old_head {
            std::fs::write(&head, old).unwrap();
        }

        let host = EngineHost::new(&open(dir.path()));
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        for i in 5..8 {
            state = shared_append(&host, &state, i).await.unwrap();
            assert!(!head.exists(), "{case}, value {i}");
            assert_eq!(manifests_read(&host), [""; 0], "{case}, value {i}");
        }
        for i in 8..10 {
            state = shared_append(&host, &state, i).await.unwrap();
            let stored = std::fs::read(&head).unwrap();
            assert_eq!(Header::parse(&stored).map(|h| h.version), Some(state.version), "{case}, value {i}");
        }
        assert_eq!(values(dir.path()).await, expected(0..10), "{case}");
        let all = TableState::load_version(&&host, t.location(), state.version).await.unwrap();
        assert_eq!(live_entries(&host, state).await, live_entries(&host, all).await, "{case}");
    }
}

/// If the files can't be read for the head, an older one goes, and the append is done all the same.
#[tokio::test]
async fn shared_writer_without_the_files_leaves_no_old_head() {
    let (dir, lake) = temp_lake();
    let head = dir.path().join("iot/r/metadata/timelake-head");
    let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..2).await;
    let old = std::fs::read(&head).unwrap();
    append_values(t.clone(), 2..3).await;
    std::fs::write(&head, old).unwrap();

    let host = EngineHost::new(&open(dir.path()));
    let state = TableState::load(&&host, t.location()).await.unwrap();
    *host.faults.unreadable.lock().unwrap() = Some("-m.avro");
    let appended = shared_append(&host, &state, 3).await.unwrap();
    assert!(!head.exists());
    assert_eq!(values(dir.path()).await, expected(0..4));

    *host.faults.unreadable.lock().unwrap() = None;
    let appended = shared_append(&host, &appended, 4).await.unwrap();
    let stored = std::fs::read(&head).unwrap();
    assert_eq!(Header::parse(&stored).map(|h| h.version), Some(appended.version));
}

/// The same with a head of a higher version than the next table has, whose metadata file is gone, or still there and
/// passed over. The writer opened the table before the head was there, or after.
#[tokio::test]
async fn shared_writer_and_a_late_head_of_a_higher_version() {
    for (file_left, opened_after) in [(false, false), (false, true), (true, false), (true, true)] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 5).await;
        timelake::flush().await;
        let metadata = dir.path().join("iot/r/metadata");
        let (head, file) = (metadata.join("timelake-head"), metadata.join("v6.metadata.json"));
        let (old_head, old_file) = (std::fs::read(&head).unwrap(), std::fs::read(&file).unwrap());
        let new = recreate_without_a_marker(dir.path(), opts(), 2).await;
        timelake::flush().await;
        let host = EngineHost::new(&lake);
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        std::fs::write(&head, &old_head).unwrap();
        if file_left {
            std::fs::write(&file, &old_file).unwrap();
        }
        if opened_after {
            state = TableState::load(&&host, t.location()).await.unwrap();
        }
        assert_eq!(state.metadata.table_uuid().unwrap(), new.metadata().uuid().to_string());

        let case = format!("file left: {file_left}, opened after: {opened_after}");
        assert_eq!(state.files.is_some(), !opened_after, "it has the files if it was opened by the right head, {case}");
        assert_eq!(shared_append(&host, &state, 300).await.unwrap().version, 4);
        let stored = std::fs::read(&head).unwrap();
        assert_eq!(Header::parse(&stored).map(|h| h.version), Some(4), "{case}");
        assert_eq!(values(dir.path()).await, expected((200..202).chain(300..301)), "{case}");
    }
}

/// Serves the files in `dir` over HTTP, where a reader can't list them, and gives the lake's address.
fn serve(dir: &Path) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let dir = dir.to_path_buf();
    std::thread::spawn(move || {
        for connection in listener.incoming() {
            let (dir, connection) = (dir.clone(), connection.unwrap());
            std::thread::spawn(move || answer(&dir, connection));
        }
    });
    address
}

/// Answers one GET or HEAD request, and closes the connection. Clients ask for the ranges `a-b`.
fn answer(dir: &Path, mut connection: std::net::TcpStream) {
    use std::io::{BufRead, BufReader, Write};

    let lines = BufReader::new(connection.try_clone().unwrap()).lines();
    let request: Vec<String> = lines.map_while(|line| line.ok().filter(|line| !line.is_empty())).collect();
    let Some((method, path)) = request.first().and_then(|line| line.split_once(" /")) else { return };
    let file = std::fs::read(dir.join(path.split(' ').next().unwrap()));
    let range =
        request.iter().find_map(|line| line.to_ascii_lowercase().strip_prefix("range: bytes=").map(String::from));
    let (status, range_header, body) = match (file, range) {
        (Err(_), _) => ("404 Not Found", String::new(), vec![]),
        (Ok(file), None) => ("200 OK", String::new(), file),
        (Ok(file), Some(range)) => {
            let (start, end) = range.split_once('-').unwrap();
            let (start, end) = (start.parse::<usize>().unwrap(), end.parse::<usize>().unwrap().min(file.len() - 1));
            let header = format!("Content-Range: bytes {start}-{end}/{}\r\n", file.len());
            ("206 Partial Content", header, file[start..=end].to_vec())
        }
    };
    let head =
        format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n{range_header}Connection: close\r\n\r\n", body.len());
    // The client may have gone away.
    let _ = connection.write_all(head.as_bytes());
    if method == "GET" {
        let _ = connection.write_all(&body);
    }
}

/// A shared writer that opened the table with an outdated head replaces it, whether or not the version after that head is
/// still there. If the hint is missing or too old, readers that can't list have nothing else, and would take a head whose
/// next version has expired for the newest one, and give its rows, also those of a table that was dropped.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_replaces_an_outdated_head() {
    for (dropped, stored) in [(false, 8), (false, 7), (true, 8), (true, 7)] {
        let (dir, lake) = temp_lake();
        let metadata = dir.path().join("iot/r/metadata");
        let (head, hint) = (metadata.join("timelake-head"), metadata.join("version-hint.text"));
        let mut t = lake.create_table("iot.r", &schema(), short_log()).await.unwrap();
        let mut heads = HashMap::new();
        for i in 0..10 {
            t = append_values(t, i..i + 1).await;
            heads.insert(t.version(), std::fs::read(&head).unwrap());
        }
        if dropped {
            t = recreate_without_a_marker(dir.path(), short_log(), 10).await;
        }
        let newest = t.maintain(expire_only()).await.unwrap().0;
        timelake::flush().await;
        assert_eq!((newest.version(), metadata_versions(dir.path())), (12, vec![9, 10, 11, 12]));
        std::fs::write(&head, &heads[&stored]).unwrap();

        let host = EngineHost::new(&reopen(&dir));
        let state = TableState::load(&&host, newest.location()).await.unwrap();
        assert_eq!(shared_append(&host, &state, 300).await.unwrap().version, 13);
        let case = format!("of a dropped table: {dropped}, of version {stored}");
        let left = std::fs::read(&head).unwrap();
        assert_eq!(Header::parse(&left).map(|h| h.version), Some(13), "{case}");
        // The writes of the hint have failed, or it never had one.
        for old_hint in [Some("3"), None] {
            match old_hint {
                Some(version) => std::fs::write(&hint, version).unwrap(),
                None => std::fs::remove_file(&hint).unwrap(),
            }
            let read = Lake::open(&serve(dir.path()), HashMap::new()).unwrap().table("iot.r").await;
            let found = read.ok().map(|t| (t.version(), t.metadata().uuid() == newest.metadata().uuid()));
            assert_eq!(found, Some((13, true)), "{case}, hint: {old_hint:?}");
        }
    }
}

/// Expiry deletes many versions with one request, in no order that is known. So the version of a head can be gone while
/// an older one is still there. No table was dropped then, and the slow writer of the older one leaves the head.
#[tokio::test]
async fn shared_writer_keeps_a_head_whose_version_has_expired() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 4).await;
    timelake::flush().await;
    let host = EngineHost::new(&lake);
    let mut slow = TableState::load(&&host, t.location()).await.unwrap();
    let metadata = dir.path().join("iot/r/metadata");
    let newer = append_values(open(dir.path()).table("iot.r").await.unwrap(), 4..8).await;
    timelake::flush().await;
    let head = std::fs::read(metadata.join("timelake-head")).unwrap();
    assert_eq!(Header::parse(&head).unwrap().version, newer.version());
    let newest = append_values(newer.clone(), 8..11).await;
    timelake::flush().await;
    assert!(slow.version < newer.version() && newer.version() < newest.version());
    std::fs::write(metadata.join("timelake-head"), &head).unwrap();
    std::fs::remove_file(metadata.join(format!("v{}.metadata.json", newer.version()))).unwrap();

    slow.write_head(&&host).await.unwrap();
    assert!(std::fs::read(metadata.join("timelake-head")).unwrap() == head);
}

/// Drops the table, whose version 7 holds six rows, without a marker, and creates it again with values 200 to
/// 200 + `n`. The content of that version 7 is what a writer that stopped on the way would leave.
async fn recreate_below_version_seven(dir: &Path, n: i32) -> Vec<u8> {
    let old = dir.join("iot/r/metadata/v7.metadata.json");
    let bytes = std::fs::read(&old).unwrap();
    recreate_without_a_marker(dir, opts(), n).await;
    assert!(!old.exists());
    bytes
}

/// Timelake 0.7.0, other engines, and deleting the files leave no marker. What a writer of the old table left
/// above the new one's versions is passed over, as long as no other version is right before it. It is in the
/// way of the version of its number then. Nothing is deleted, and the error says what to do.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_below_a_file_of_a_table_that_was_dropped_without_a_marker() {
    for n in [0, 3] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 30, 6).await;
        let old = recreate_below_version_seven(dir.path(), n).await;
        let host = EngineHost::new(&lake);
        let file = dir.path().join("iot/r/metadata/v7.metadata.json");
        std::fs::write(&file, old).unwrap();
        let mut state = TableState::load(&&host, t.location()).await.unwrap();
        assert_eq!(state.version, u64::try_from(n).unwrap() + 1);
        for i in 300..304 - n {
            state = shared_append(&host, &state, i).await.unwrap();
        }
        assert_eq!(state.version, 5);
        // The version right before it is there, but for others the file is the newest version now.
        let error = shared_append(&host, &state, 400).await.map(|t| t.version).unwrap_err();
        assert!(
            matches!(&error, WriteError::CommitUnknown(e) if e.contains("/v7.metadata.json is of another")),
            "{error}"
        );
        assert_eq!(metadata_versions(dir.path()), (1..=7).collect::<Vec<_>>());
        std::fs::remove_file(&file).unwrap();
        let state = TableState::load(&&host, t.location()).await.unwrap();
        shared_append(&host, &state, 401).await.unwrap();
        assert_eq!(values(dir.path()).await, expected((200..200 + n).chain(300..304 - n).chain(400..402)), "{n} rows");
    }
}

/// Two writers of such a table: one leaves a version right after the new table's newest. The other finds
/// another table under the number of its own version, and that one as the newest. Its files are gone.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_does_not_go_on_from_a_leftover() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 6).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load_version(&&host, t.location(), 6).await.unwrap();
    let old = recreate_below_version_seven(dir.path(), 5).await;
    std::fs::write(dir.path().join("iot/r/metadata/v7.metadata.json"), old).unwrap();
    let appended = shared_append(&host, &state, 6).await.map(|t| t.version);
    assert!(matches!(appended, Err(WriteError::NotFound(_))), "{appended:?}");
    assert_eq!(metadata_versions(dir.path()), (1..=7).collect::<Vec<_>>());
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

/// A process with Timelake 0.7.0 doesn't notice that its table was dropped and created again. Its
/// versions, here 5 to 7, end up right above the new table's, or below them, under numbers that expiry
/// has freed, and with each it writes the hint and the head. Two such processes can leave some below
/// and some above, here 40 to 42. Whichever table the shared writer opens then, its append deletes no
/// version of the new one. That one goes on once the files right above it are deleted, as the error says.
#[tokio::test(flavor = "multi_thread")]
async fn shared_versions_of_a_dropped_table_beside_those_of_the_new_one() {
    for (below, above) in [(false, true), (true, false), (true, true)] {
        for pointers in [false, true] {
            Box::pin(shared_beside(below, above, pointers)).await;
        }
    }
}

async fn shared_beside(below: bool, above: bool, pointers: bool) {
    let left = |v: u64| (5..=7).contains(&v) || below && above && (40..=42).contains(&v);
    let case = format!("below: {below}, above: {above}, with its hint and head: {pointers}");
    let (dir, lake) = temp_lake();
    expiring_table(&lake, 60, if below && above { 41 } else { 6 }).await;
    let files: Vec<_> = files_under(dir.path()).into_iter().map(|f| (std::fs::read(&f).unwrap(), f)).collect();
    let n = if below { 27 } else { 3 };
    let mut o = opts();
    o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
    let mut new = recreate_without_a_marker(dir.path(), o, n).await;
    if below {
        new = new.maintain(expire_only()).await.unwrap().0;
        timelake::flush().await;
    }
    let own = metadata_versions(dir.path());
    assert_eq!(own, if below { 8..=29 } else { 1..=4 }.collect::<Vec<_>>(), "{case}");
    for (content, file) in files {
        let pointer = file.ends_with("timelake-head") || file.ends_with("version-hint.text");
        let version = timelake_format::layout::metadata_version(file.to_str().unwrap());
        if version.map_or(pointers || !pointer, left) {
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        }
    }

    let host = EngineHost::new(&lake);
    let found = TableState::load(&&host, new.location()).await.unwrap();
    // Several versions right above the new table's look like the table that is there (#51).
    let misled = above;
    let new_uuid = new.metadata().uuid().to_string();
    assert_eq!(found.metadata.table_uuid() == Some(new_uuid.as_str()), !misled, "{case}");
    let _ = shared_append(&host, &found, 300).await;
    let there = metadata_versions(dir.path());
    assert!(own.iter().all(|version| there.contains(version)), "{case}: {there:?}");

    let state = TableState::load_version(&&host, new.location(), *own.last().unwrap()).await.unwrap();
    let appended = shared_append(&host, &state, 301).await.map(|t| t.version);
    let there = metadata_versions(dir.path());
    assert!(own.iter().all(|version| there.contains(version)), "{case}: {there:?}");
    if above {
        // The last one is what was appended to the old table above.
        let last = there.last().unwrap();
        let error = appended.unwrap_err().to_string();
        assert!(error.contains(&format!("/v{last}.metadata.json is of another table")), "{case}: {error}");
        for version in there {
            let file = dir.path().join(format!("iot/r/metadata/v{version}.metadata.json"));
            if timelake_format::commit::is_table(&new_uuid, &std::fs::read(&file).unwrap()) == Some(false) {
                std::fs::remove_file(file).unwrap();
            }
        }
    } else {
        appended.unwrap();
    }
    // Above files that aren't right after the table's versions, the put found its number free, and is one of them.
    let ours = (200..200 + n).chain((!misled).then_some(300)).chain((!above || below).then_some(301));
    assert_eq!(values(dir.path()).await, expected(ours), "{case}");
}

/// A file above the table's newest version that can't be read may be a newer one, whose version
/// before it someone deleted. It is nobody's to delete, and loads and commits say what is there.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_reports_an_unreadable_file() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 30, 3).await;
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let file = dir.path().join("iot/r/metadata/v6.metadata.json");
    std::fs::write(&file, "{}").unwrap();
    let loaded = TableState::load(&&host, &state.location).await.map(|t| t.version).unwrap_err();
    assert!(loaded.to_string().contains("v6.metadata.json"), "{loaded}");
    let err = shared_append(&host, &state, 300).await.map(|t| t.version).unwrap_err();
    assert!(matches!(&err, WriteError::CommitUnknown(e) if e.contains("v6.metadata.json")), "{err}");
    assert_eq!(std::fs::read(&file).unwrap(), b"{}");
    std::fs::remove_file(&file).unwrap();
    shared_append(&host, &state, 301).await.unwrap();
    assert_eq!(values(dir.path()).await, expected((0..3).chain(300..302)));
}

// --- Batch ids (spec 2, #48) ---

/// The rows and the ids of the batches `ids`: each is the row of its number.
fn batches(ids: &[i32]) -> (Vec<RecordBatch>, Vec<BatchId>) {
    (ids.iter().map(|i| value(*i)).collect(), ids.iter().map(|id| id.to_string().into()).collect())
}

/// The engine appends the batches `ids`, as a process of its own. Whether they were known, or which of them.
async fn engine_sends(dir: &Path, ids: &[i32]) -> Result<bool, Vec<String>> {
    let table = open(dir).table("iot.r").await.unwrap();
    let (rows, batch_ids) = batches(ids);
    let sent = table.append(&rows, AppendOptions { batch_ids, ..no_maintenance() }).await;
    timelake::flush().await;
    match sent {
        Ok((_, report)) => Ok(report.commit.duplicate),
        Err(timelake::Error::BatchesKnown(ids)) => Err(ids),
        Err(e) => panic!("{e}"),
    }
}

/// The same with the shared writer, on top of `state`.
async fn shared_sends(host: &EngineHost, state: TableState, ids: &[i32]) -> Result<(TableState, bool), Vec<String>> {
    let (rows, batch_ids) = batches(ids);
    match append(&host, state, &rows, &SharedAppend { batch_ids, ..shared_no_maintenance() }).await {
        Ok((state, report)) => Ok((state, report.commit.duplicate)),
        Err(WriteError::BatchesKnown(ids)) => Err(ids),
        Err(e) => panic!("{e}"),
    }
}

/// A shared writer has a version with the batches, and another process has taken them out of the table since, or the table
/// is gone. The writer doesn't say that they are in it.
#[tokio::test]
async fn shared_writer_knows_only_the_batches_of_the_newest_version() {
    for ids in [&[1, 2][..], &[1, 5]] {
        let (dir, lake) = temp_lake();
        let t = append_values(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), 0..1).await;
        let to = t.current_snapshot().unwrap().snapshot_id();
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let (old, _) = shared_sends(&host, state, &[1, 2]).await.unwrap();
        assert!(shared_sends(&host, old.clone(), &[1, 2]).await.unwrap().1);

        open(dir.path()).table("iot.r").await.unwrap().rollback(to).await.unwrap();
        timelake::flush().await;
        let (old, duplicate) = shared_sends(&host, old, ids).await.unwrap();
        assert!(!duplicate, "{ids:?}");
        assert_eq!(values(dir.path()).await, expected(std::iter::once(0).chain(ids.iter().copied())));

        open(dir.path()).drop_table("iot.r").await.unwrap();
        let (rows, batch_ids) = batches(ids);
        let options = SharedAppend { batch_ids, ..shared_no_maintenance() };
        let e = append(&&host, old.clone(), &rows, &options).await.unwrap_err();
        assert!(matches!(e, WriteError::NotFound(_)), "{ids:?}: {e}");
        open(dir.path()).create_table("iot.r", &schema(), opts()).await.unwrap();
        let e = append(&&host, old, &rows, &options).await.unwrap_err();
        assert!(e.to_string().contains("created again"), "{ids:?}: {e}");
    }
}

/// How often something is in the metadata directory whose name has `part`.
fn count_metadata(dir: &Path, part: &str) -> usize {
    files_under(&dir.join("iot/r/metadata")).iter().filter(|p| p.to_string_lossy().contains(part)).count()
}

/// Each knows the batches of the other: from the snapshots, and from the record after either of them expired those.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_know_each_others_batches() {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    for engine_expires in [true, false] {
        let (dir, lake) = temp_lake();
        let mut o = opts();
        o.properties.insert(timelake::property::SNAPSHOT_RETENTION.into(), "0s".into());
        o.properties.insert(timelake::property::EXPIRED_FILE_RETENTION.into(), "off".into());
        o.properties.insert(timelake::property::MIN_SNAPSHOTS.into(), "1".into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let host = EngineHost::new(&lake);
        let load = async || TableState::load(&&host, t.location()).await;
        for round in 0..3 {
            let first = 10 * round;
            assert_eq!(engine_sends(dir.path(), &[first, first + 1]).await, Ok(false));
            let (state, duplicate) = shared_sends(&host, load().await.unwrap(), &[first + 2, first + 3]).await.unwrap();
            assert!(!duplicate);
            // The writer's own next append, on the state that it has.
            let (state, duplicate) = shared_sends(&host, state, &[first + 4]).await.unwrap();
            assert!(!duplicate);
            let expected: Vec<i32> = (0..=round).flat_map(|r| 10 * r..10 * r + 5).collect();
            for expired in [false, true] {
                if expired && engine_expires {
                    let table = open(dir.path()).table("iot.r").await.unwrap();
                    table.maintain(MaintainOptions::default()).await.unwrap();
                    timelake::flush().await;
                } else if expired {
                    maintain(&&host, load().await.unwrap(), &SharedMaintain::default()).await.unwrap();
                }
                let fresh = load().await.unwrap();
                if expired {
                    assert_eq!(count_metadata(dir.path(), "/batch-ids-"), 1, "the record alone");
                }
                for known in [&expected[..], &[first, first + 2], &[first + 1, first + 4], &[first + 3]] {
                    assert_eq!(engine_sends(dir.path(), known).await, Ok(true), "{known:?}, expired {expired}");
                    for state in [&fresh, &state] {
                        let (_, duplicate) = shared_sends(&host, state.clone(), known).await.unwrap();
                        assert!(duplicate, "{known:?}, expired {expired}");
                    }
                }
                let some = Err(vec![(first + 2).to_string(), first.to_string()]);
                assert_eq!(engine_sends(dir.path(), &[99, first + 2, first]).await, some);
                assert_eq!(shared_sends(&host, state.clone(), &[99, first + 2, first]).await.map(|_| true), some);
            }
        }
        let rows: Vec<f64> = (0..3).flat_map(|r| 10 * r..10 * r + 5).map(f64::from).collect();
        assert_eq!(values(dir.path()).await, rows);
    }
}

/// The engine commits all, some, or none of the batches between the shared writer's look and its commit.
#[tokio::test(flavor = "multi_thread")]
async fn shared_writer_looks_for_its_batches_after_a_lost_race() {
    for (theirs, expected) in [(&[1, 2][..], "all"), (&[2, 3], "some"), (&[3, 4], "none")] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        let path = dir.path().to_path_buf();
        host.faults.before_metadata_put.set(async move {
            assert_eq!(engine_sends(&path, theirs).await, Ok(false));
        });
        let ours = shared_sends(&host, state, &[1, 2]).await.map(|(state, duplicate)| (state.version, duplicate));
        let (outcome, more, files) = match expected {
            "all" => (Ok((2, true)), &[][..], 1),
            "some" => (Err(vec!["2".to_string()]), &[][..], 1),
            _ => (Ok((3, false)), &[1, 2][..], 2),
        };
        assert_eq!(ours, outcome, "{expected}");
        let mut rows: Vec<i32> = theirs.iter().chain(more).copied().collect();
        rows.sort_unstable();
        assert_eq!(values(dir.path()).await, crate::expected(rows.into_iter()), "{expected}");
        // What the lost attempt had written is gone.
        assert_eq!(count_metadata(dir.path(), "/batch-ids-"), files, "{expected}");
        assert_eq!(count_metadata(dir.path(), "/snap-"), files, "{expected}");
    }
}

/// The store got the writer's version twice, and refused the second. Until the writer reads it back, the version and its
/// snapshot have expired, and another writer has put its own under the number. The record has the batches, but doesn't
/// say whose they were: the outcome is unknown, and the data files stay, which the table uses. Sent again, they are known.
#[tokio::test(flavor = "multi_thread")]
async fn shared_batches_that_only_the_record_has_after_an_attempt_are_an_unknown_outcome() {
    for ids in [&[4][..], &[4, 5]] {
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 1, 4).await;
        let t = t.set_properties(&[("write.metadata.previous-versions-max", Some("1"))]).await.unwrap();
        let host = EngineHost::new(&lake);
        let state = TableState::load(&&host, t.location()).await.unwrap();
        host.faults.metadata_put.store(METADATA_LANDS_THEN_LOSES, Ordering::Relaxed);
        let ours = dir.path().join(format!("iot/r/metadata/v{}.metadata.json", state.version + 1));
        let (path, late) = (ours.clone(), ours.with_file_name("late"));
        std::fs::copy(ours.with_file_name(format!("v{}.metadata.json", state.version)), &late).unwrap();
        let more = thirty_more(dir.path().into());
        host.faults.after_metadata_put.set(async move {
            more.await;
            assert!(!path.exists(), "it has expired");
            std::fs::rename(late, path).unwrap();
        });
        let (rows, batch_ids) = batches(ids);
        let options = SharedAppend { batch_ids, ..shared_no_maintenance() };
        let sent = append(&&host, state, &rows, &options).await.map(|(state, _)| state.version);
        assert!(matches!(sent, Err(WriteError::CommitUnknown(_))), "{ids:?}: {sent:?}");
        std::fs::remove_file(ours).unwrap();
        let there = || expected((0..4).chain(ids.iter().copied()).chain(100..130));
        assert_eq!(values(dir.path()).await, there(), "{ids:?}");

        let state = TableState::load(&&host, t.location()).await.unwrap();
        let (_, report) = append(&&host, state, &rows, &options).await.unwrap();
        assert!(report.commit.duplicate, "{ids:?}");
        assert_eq!(values(dir.path()).await, there(), "{ids:?}, sent again");
    }
}

/// Another engine goes back to a tag. The batches since aren't in the table any more, although the record has those whose
/// snapshots had expired. Both writers write them again, also after an expiry by either. If the other engine has expired
/// the last of those snapshots as well, no log says that it was the table's, so the record of rollbacks doesn't have it.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_forget_batches_that_another_engine_rolled_back() {
    let expiries = ["none", "by the engine", "by the shared writer"];
    for (expiry, theirs) in expiries.into_iter().flat_map(|expiry| [(expiry, false), (expiry, true)]) {
        let case = format!("expiry: {expiry}, after one by the other engine: {theirs}");
        let (dir, lake) = temp_lake();
        let t = expiring_table(&lake, 1, 0).await;
        let host = EngineHost::new(&lake);
        let load = async || TableState::load(&&host, t.location()).await.unwrap();
        let newest = async || open(dir.path()).table("iot.r").await.unwrap();
        for id in 1..5 {
            assert_eq!(engine_sends(dir.path(), &[id]).await, Ok(false));
            if id == 1 {
                change_metadata(&dir, &newest().await, |metadata| {
                    let snapshot = metadata["current-snapshot-id"].clone();
                    metadata["refs"]["backup"] = json!({"snapshot-id": snapshot, "type": "tag"});
                });
            }
        }
        newest().await.maintain(expire_only()).await.unwrap();
        timelake::flush().await;
        let before = newest().await;
        assert_eq!(before.metadata().snapshots().count(), 2, "the tag's and the last one");
        change_metadata(&dir, &before, |metadata| {
            let snapshot = metadata["refs"]["backup"]["snapshot-id"].clone();
            metadata["refs"]["main"]["snapshot-id"] = snapshot.clone();
            metadata["current-snapshot-id"] = snapshot.clone();
            let log = json!({"snapshot-id": snapshot, "timestamp-ms": metadata["last-updated-ms"]});
            metadata["snapshot-log"].as_array_mut().unwrap().push(log.clone());
            if theirs {
                metadata["snapshots"].as_array_mut().unwrap().retain(|s| s["snapshot-id"] == snapshot);
                metadata["snapshot-log"] = json!([log]);
            }
        });
        if expiry != "none" {
            let after = append_values(newest().await, 10..11).await;
            change_metadata(&dir, &after, |metadata| {
                metadata["refs"].as_object_mut().unwrap().remove("backup");
            });
        }
        match expiry {
            "none" => {}
            "by the engine" => {
                newest().await.maintain(expire_only()).await.unwrap();
                timelake::flush().await;
            }
            _ => {
                timelake_format::maintain::maintain(&&host, load().await, &expire_only()).await.unwrap();
            }
        }
        assert_eq!(newest().await.metadata().snapshots().count(), if expiry == "none" && !theirs { 2 } else { 1 });
        for id in 1..5 {
            // Each writer sends two of them first.
            let new = Ok(id == 1);
            let ours = async || shared_sends(&host, load().await, &[id]).await.map(|(_, duplicate)| duplicate);
            let (first, second) = if id % 2 == 0 {
                (ours().await, engine_sends(dir.path(), &[id]).await)
            } else {
                (engine_sends(dir.path(), &[id]).await, ours().await)
            };
            assert_eq!((first, second), (new, Ok(true)), "{id}, {case}");
        }
        let more = if expiry == "none" { 0..0 } else { 10..11 };
        assert_eq!(values(dir.path()).await, expected((1..5).chain(more)), "{case}");

        // They are in the record once, with the snapshot that has their rows.
        append_values(newest().await, 11..12).await;
        if expiry == "by the shared writer" {
            timelake_format::maintain::maintain(&&host, load().await, &expire_only()).await.unwrap();
        } else {
            newest().await.maintain(expire_only()).await.unwrap();
        }
        for id in 1..5 {
            let ours = shared_sends(&host, load().await, &[id]).await.map(|(_, duplicate)| duplicate);
            assert_eq!((ours, engine_sends(dir.path(), &[id]).await), (Ok(true), Ok(true)), "{id}, again, {case}");
        }
    }
}

/// Another program deletes a file of batch ids. Neither writer can tell then whether the table has a batch, but by its
/// number, until maintenance by either has put an empty file in its place.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_replace_a_lost_file_of_batch_ids() {
    for by_engine in [true, false] {
        for the_record in [true, false] {
            let case = format!("maintained by the engine: {by_engine}, the record: {the_record}");
            let (dir, lake) = temp_lake();
            let t = expiring_table(&lake, 1, 0).await;
            let t = t.set_properties(&[(timelake::property::EXPIRED_FILE_RETENTION, Some("off"))]).await.unwrap();
            timelake::flush().await;
            let host = EngineHost::new(&lake);
            let load = async || TableState::load(&&host, t.location()).await.unwrap();
            let batch_ids = |number| {
                let of = BatchNumber { of: "line 1".into(), number };
                vec![BatchId { id: format!("n{number}"), number: Some(of) }]
            };
            let numbered = async |number: u64| {
                let options = SharedAppend { batch_ids: batch_ids(number), ..shared_no_maintenance() };
                let row = value(20 + i32::try_from(number).unwrap());
                append(&&host, load().await, &[row], &options).await.map(|(_, report)| report.commit.duplicate)
            };
            assert!(!numbered(1).await.unwrap());
            assert_eq!(engine_sends(dir.path(), &[1, 2]).await, Ok(false));
            if the_record {
                assert_eq!(engine_sends(dir.path(), &[3]).await, Ok(false));
                open(dir.path()).table("iot.r").await.unwrap().maintain(expire_only()).await.unwrap();
                timelake::flush().await;
            }
            let files = files_under(dir.path());
            let [lost] = files.iter().filter(|p| p.to_string_lossy().contains("/batch-ids-")).collect::<Vec<_>>()[..]
            else {
                panic!("{files:?}")
            };
            std::fs::remove_file(lost).unwrap();

            let (rows, ids) = batches(&[9]);
            let options = SharedAppend { batch_ids: ids.clone(), ..shared_no_maintenance() };
            let e = append(&&host, load().await, &rows, &options).await.unwrap_err();
            let WriteError::BatchIdsLost(uri) = &e else { panic!("{case}: {e}") };
            assert!(lost.ends_with(uri.rsplit('/').next().unwrap()) && e.to_string().contains(uri), "{case}: {e}");
            let table = open(dir.path()).table("iot.r").await.unwrap();
            let e = table.append(&rows, AppendOptions { batch_ids: ids, ..no_maintenance() }).await.unwrap_err();
            assert!(matches!(e, timelake::Error::BatchIdsLost(_)), "{case}: {e}");
            assert!(!numbered(2).await.unwrap() && numbered(2).await.unwrap() && numbered(1).await.unwrap(), "{case}");

            let mut replaced = vec![];
            for _ in 0..2 {
                let report = if by_engine {
                    open(dir.path()).table("iot.r").await.unwrap().maintain(expire_only()).await.unwrap().1
                } else {
                    timelake_format::maintain::maintain(&&host, load().await, &expire_only()).await.unwrap().1
                };
                timelake::flush().await;
                replaced.push(report.batch_id_files_lost);
            }
            assert_eq!(replaced, [1, 0], "{case}");
            assert_eq!(engine_sends(dir.path(), &[9]).await, Ok(false), "{case}");
            assert_eq!(shared_sends(&host, load().await, &[8]).await.map(|(_, duplicate)| duplicate), Ok(false));
            // The batches of that file count as new now, and those of others don't.
            assert_eq!(shared_sends(&host, load().await, &[1, 2]).await.map(|(_, duplicate)| duplicate), Ok(false));
            assert!(numbered(1).await.unwrap(), "{case}");
        }
    }
}

/// While the shared writer's maintenance looks for a lost file, an expiry takes it out of use. None is left in its place.
#[tokio::test(flavor = "multi_thread")]
async fn shared_maintenance_leaves_no_file_of_batch_ids_that_expired_meanwhile() {
    let (dir, lake) = temp_lake();
    let t = expiring_table(&lake, 1, 0).await;
    t.set_properties(&[(timelake::property::EXPIRED_FILE_RETENTION, Some("off"))]).await.unwrap();
    assert_eq!(engine_sends(dir.path(), &[1, 2]).await, Ok(false));
    assert_eq!(engine_sends(dir.path(), &[3]).await, Ok(false));
    let files = files_under(dir.path());
    let lost = files.iter().find(|p| p.to_string_lossy().contains("/batch-ids-")).unwrap();
    std::fs::remove_file(lost).unwrap();
    let host = EngineHost::new(&lake);
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let path = dir.path().to_path_buf();
    host.faults.before_listing.set(async move {
        open(&path).table("iot.r").await.unwrap().maintain(expire_only()).await.unwrap();
        timelake::flush().await;
    });
    let (state, report) = timelake_format::maintain::maintain(&&host, state, &expire_only()).await.unwrap();
    assert_eq!((report.batch_id_files_lost, count_metadata(dir.path(), "/batch-ids-")), (0, 0));
    assert_eq!(shared_sends(&host, state, &[1, 2]).await.map(|(_, duplicate)| duplicate), Ok(false));
}

/// What an ingestion keeps in the summary goes from writer to writer.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_carry_an_ingestions_state_on() {
    let (dir, lake) = temp_lake();
    let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let host = EngineHost::new(&lake);
    let set = |shard: &str, offset: &str| {
        [(format!("timelake.ingest.offset.{shard}"), offset.to_string())].into_iter().collect()
    };
    let o = AppendOptions { properties: set("a", "1"), ..no_maintenance() };
    t.append(&[value(1)], o).await.unwrap();
    timelake::flush().await;
    let state = TableState::load(&&host, t.location()).await.unwrap();
    let o = SharedAppend { properties: set("b", "2"), ..shared_no_maintenance() };
    let state = append(&&host, state, &[value(2)], &o).await.unwrap().0;
    shared_append(&host, &state, 3).await.unwrap();
    assert_eq!(engine_sends(dir.path(), &[4]).await, Ok(false));
    let newest = open(dir.path()).table("iot.r").await.unwrap();
    let mut snapshots: Vec<_> = newest.metadata().snapshots().cloned().collect();
    snapshots.sort_by_key(|s| s.sequence_number());
    let offsets = snapshots.iter().map(|s| {
        ["a", "b"].map(|shard| {
            s.summary().additional_properties.get(&format!("timelake.ingest.offset.{shard}")).map_or("", String::as_str)
        })
    });
    assert_eq!(offsets.collect::<Vec<_>>(), [["1", ""], ["1", "2"], ["1", "2"], ["1", "2"]]);
}

fn numbered(number: u64) -> Vec<BatchId> {
    vec![BatchId { id: format!("b{number}"), number: Some(BatchNumber { of: "plant/line 1".into(), number }) }]
}

/// A table that keeps nothing of a batch but its number once the next snapshot is there and an expiry has run.
fn forgetful() -> timelake::TableOptions {
    let mut o = opts();
    for (key, value) in [
        (timelake::property::SNAPSHOT_RETENTION, "0s"),
        (timelake::property::MIN_SNAPSHOTS, "1"),
        (timelake::property::BATCH_ID_RETENTION, "off"),
    ] {
        o.properties.insert(key.into(), value.into());
    }
    o
}

/// Appends `values` as another engine does: the new snapshots don't have the state of an ingestion, and the property
/// stays as it was.
async fn append_as_another_engine(dir: &tempfile::TempDir, values: std::ops::Range<i32>) {
    let before = open(dir.path()).table("iot.r").await.unwrap();
    let last = before.metadata().last_sequence_number();
    let state = before.metadata().properties()[timelake::property::INGEST_STATE].clone();
    let newest = append_values(before, values).await;
    change_metadata(dir, &newest, |metadata| {
        for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
            if snapshot["sequence-number"].as_i64() > Some(last) {
                let summary = snapshot["summary"].as_object_mut().unwrap();
                summary.retain(|key, _| !key.starts_with("timelake."));
            }
        }
        metadata["properties"][timelake::property::INGEST_STATE] = state.into();
    });
}

/// What the other writer does after a batch with a number.
#[derive(Clone, Copy, Debug)]
enum After {
    Append,
    Merge,
    Expiry,
    Maintain,
}

/// One writer commits a batch with a number. Whatever the other one does then, the number is still known, also once the
/// snapshot of that batch has expired, and also if another engine has committed between the two.
#[tokio::test(flavor = "multi_thread")]
async fn each_writer_carries_the_numbers_of_the_other_on() {
    use After::{Append, Expiry, Maintain, Merge};
    let steps = [vec![Append], vec![Append, Merge, Expiry, Append], vec![Merge], vec![Maintain], vec![Expiry, Append]];
    for ((engine_first, another_engine), steps) in [(true, true), (true, false), (false, true), (false, false)]
        .into_iter()
        .flat_map(|c| steps.iter().map(move |s| (c, s)))
    {
        let case = format!("the engine first: {engine_first}, another engine: {another_engine}, then {steps:?}");
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), forgetful()).await.unwrap();
        let host = EngineHost::new(&lake);
        let newest = async || open(dir.path()).table("iot.r").await.unwrap();
        let send = async |engine: bool, i: i32, batch_ids: Vec<BatchId>| {
            let duplicate = if engine {
                let options = AppendOptions { batch_ids, ..no_maintenance() };
                newest().await.append(&[value(i)], options).await.unwrap().1.commit.duplicate
            } else {
                let options = SharedAppend { batch_ids, ..shared_no_maintenance() };
                let state = TableState::load(&&host, t.location()).await.unwrap();
                append(&&host, state, &[value(i)], &options).await.unwrap().1.commit.duplicate
            };
            timelake::flush().await;
            duplicate
        };
        assert!(!send(engine_first, 1, numbered(1)).await && !send(engine_first, 2, vec![]).await, "{case}");
        let mut rows = vec![1, 2];
        if another_engine {
            append_as_another_engine(&dir, 3..5).await;
            rows.extend([3, 4]);
        }
        for (i, step) in (10..).zip(steps) {
            let all = MaintainOptions::default();
            let maintained = match step {
                Append => {
                    assert!(!send(!engine_first, i, vec![]).await, "{case}");
                    rows.push(i);
                    None
                }
                Merge => Some(MaintainOptions { retention: false, expire: false, ..all }),
                Expiry => Some(MaintainOptions { compact: false, retention: false, ..all }),
                Maintain => Some(all),
            };
            if let Some(options) = maintained {
                if engine_first {
                    let state = TableState::load(&&host, t.location()).await.unwrap();
                    timelake_format::maintain::maintain(&&host, state, &options).await.unwrap();
                } else {
                    newest().await.maintain(options).await.unwrap();
                    timelake::flush().await;
                }
            }
            assert_eq!(newest().await.batch_number("plant/line 1"), Some(1), "{case}: after step {step:?}");
        }
        // Whoever expires it, the snapshot with the number goes.
        for engine in [false, true] {
            let options = expire_only();
            if engine {
                newest().await.maintain(options).await.unwrap();
                timelake::flush().await;
            } else {
                let state = TableState::load(&&host, t.location()).await.unwrap();
                timelake_format::maintain::maintain(&&host, state, &options).await.unwrap();
            }
            assert_eq!(newest().await.metadata().snapshots().count(), 1, "{case}");
            assert!(send(engine, 1, numbered(1)).await && send(!engine, 1, numbered(1)).await, "{case}: {engine}");
        }
        assert_eq!(values(dir.path()).await, expected(rows.into_iter()), "{case}");
    }
}

/// The number of a batch is known to both writers when nothing else of the batch is left, also after other engines
/// committed: their snapshots don't have it, and the last one that did has expired.
#[tokio::test(flavor = "multi_thread")]
async fn both_writers_know_a_batch_by_its_number() {
    for engine_expires in [true, false] {
        let (dir, lake) = temp_lake();
        let t = lake.create_table("iot.r", &schema(), forgetful()).await.unwrap();
        let host = EngineHost::new(&lake);
        let load = async || TableState::load(&&host, t.location()).await.unwrap();
        let shared = async |number: u64| {
            let options = SharedAppend { batch_ids: numbered(number), ..shared_no_maintenance() };
            let sent = append(&&host, load().await, &[value(i32::try_from(number).unwrap())], &options).await;
            sent.unwrap().1.commit.duplicate
        };
        let engine = async |number: u64| {
            let options = AppendOptions { batch_ids: numbered(number), ..no_maintenance() };
            let table = open(dir.path()).table("iot.r").await.unwrap();
            let sent = table.append(&[value(i32::try_from(number).unwrap())], options).await.unwrap();
            timelake::flush().await;
            sent.1.commit.duplicate
        };
        assert!(!engine(1).await && !shared(2).await);
        append_as_another_engine(&dir, 10..12).await;
        let expire = expire_only();
        if engine_expires {
            open(dir.path()).table("iot.r").await.unwrap().maintain(expire).await.unwrap();
            timelake::flush().await;
        } else {
            timelake_format::maintain::maintain(&&host, load().await, &expire).await.unwrap();
        }
        // Only the property has it now.
        let expired = open(dir.path()).table("iot.r").await.unwrap();
        let [last] = expired.metadata().snapshots().collect::<Vec<_>>()[..] else { panic!("one snapshot is kept") };
        assert!(last.summary().additional_properties.keys().all(|key| !key.starts_with("timelake.ingest.")));
        for number in [1, 2] {
            assert!(engine(number).await && shared(number).await, "{number}, engine: {engine_expires}");
        }
        assert!(!shared(3).await && engine(3).await && !engine(4).await && shared(4).await);
        assert_eq!(values(dir.path()).await, expected((1..5).chain(10..12)), "engine: {engine_expires}");
        // A rollback takes the last two out, also for a writer that holds the version that has them.
        let held = load().await;
        open(dir.path()).table("iot.r").await.unwrap().rollback(last.snapshot_id()).await.unwrap();
        timelake::flush().await;
        let options = SharedAppend { batch_ids: numbered(4), ..shared_no_maintenance() };
        let sent = append(&&host, held, &[value(4)], &options).await.unwrap().1;
        assert!(!sent.commit.duplicate);
        assert_eq!(values(dir.path()).await, expected([1, 2, 4, 10, 11].into_iter()), "engine: {engine_expires}");
    }
}

/// Where the two copies of a reading are.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Copies {
    /// A file each.
    TwoFiles,
    /// In one file, as compaction by 0.7.0 leaves them.
    Compacted,
    /// In one file, with the same insertion time: only their order tells which one is newer.
    OneAppend,
}

/// The table for a program that goes by `contract`, made from the table's own.
async fn as_another(dir: &tempfile::TempDir, contract: impl FnOnce(Contract) -> Contract) -> (EngineHost, TableState) {
    let lake = reopen(dir);
    let host = EngineHost::new(&lake);
    let mut state = TableState::load(&&host, lake.table("iot.r").await.unwrap().location()).await.unwrap();
    state.contract = contract(state.contract.clone());
    (host, state)
}

/// Another program makes an order by time alone the table's default, with the id 2. That of the key is still there, with
/// the id 1.
fn change_default_order(dir: &tempfile::TempDir, table: &Table) {
    change_metadata(dir, table, |metadata| {
        let time = json!({"transform": "identity", "source-id": 1, "direction": "asc", "null-order": "nulls-first"});
        metadata["sort-orders"].as_array_mut().unwrap().push(json!({"order-id": 2, "fields": [time]}));
        metadata["default-sort-order-id"] = json!(2);
    });
}

/// A table with the same 3,000 readings written twice (the value 1, then 2) by another program, in the order of
/// [`change_default_order`].
async fn sorted_by_time(copies: Copies) -> tempfile::TempDir {
    use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

    let (dir, lake) = temp_lake();
    let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    change_default_order(&dir, &table);
    let by_time = |c: Contract| Contract { series_key: vec![], dedup: false, key_sort_orders: vec![2], ..c };
    let rows = [readings(0, 1.0), readings(0, 2.0)];
    for written in rows.chunks(if copies == Copies::OneAppend { 2 } else { 1 }) {
        let (host, state) = as_another(&dir, by_time).await;
        append(&&host, state, written, &shared_no_maintenance()).await.unwrap();
    }
    if copies == Copies::Compacted {
        let (host, state) = as_another(&dir, by_time).await;
        maintain(&&host, state, &SharedMaintain::default()).await.unwrap();
    }
    // It keeps no last-value index.
    change_metadata(&dir, &reopen(&dir).table("iot.r").await.unwrap(), |metadata| {
        for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
            snapshot["summary"].as_object_mut().unwrap().remove("timelake.last-value-index");
        }
    });
    dir
}

/// 600 readings of 5 devices on a day.
fn readings(day: i64, value: f64) -> RecordBatch {
    batch(T0 + day * DAY, 600, 1_000_000, 5, |_, _| value)
}

/// Which readings queries return, by both ways to find duplicates: how many, and how many of the newest value.
async fn assert_readings(dir: &tempfile::TempDir, expected: [i64; 2], what: &str) {
    for strategy in ["merge", "keys-first"] {
        let session = session(reopen(dir));
        session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
        let newest = "SELECT count(*) FROM iot.r WHERE value = (SELECT max(value) FROM iot.r)";
        let found = [scalar_i64(&session, "SELECT count(*) FROM iot.r").await, scalar_i64(&session, newest).await];
        assert_eq!(found, expected, "{what}, {strategy}");
    }
}

/// One of the two writers of this file, on the newest version of a table.
#[derive(Clone, Copy, Debug)]
enum Writer {
    Engine,
    Shared,
}

impl Writer {
    async fn append(self, dir: &tempfile::TempDir, batch: RecordBatch) {
        let lake = reopen(dir);
        let table = lake.table("iot.r").await.unwrap();
        match self {
            Self::Engine => drop(table.append(&[batch], no_maintenance()).await.unwrap()),
            Self::Shared => {
                let host = EngineHost::new(&lake);
                let state = TableState::load(&&host, table.location()).await.unwrap();
                drop(append(&&host, state, &[batch], &shared_no_maintenance()).await.unwrap());
            }
        }
        timelake::flush().await;
    }

    /// Appends with the maintenance that an append brings: how many files it merged.
    async fn append_and_maintain(self, dir: &tempfile::TempDir, batch: RecordBatch) -> usize {
        let lake = reopen(dir);
        let table = lake.table("iot.r").await.unwrap();
        let report = match self {
            Self::Engine => {
                let (_, result) = table.append(&[batch], AppendOptions::default()).await.unwrap();
                result.maintenance.map(|report| report.unwrap().files_rewritten)
            }
            Self::Shared => {
                let host = EngineHost::new(&lake);
                let state = TableState::load(&&host, table.location()).await.unwrap();
                let (_, result) = append(&&host, state, &[batch], &SharedAppend::default()).await.unwrap();
                result.maintenance.map(|report| report.unwrap().files_rewritten)
            }
        };
        timelake::flush().await;
        report.unwrap_or_default()
    }

    /// Compacts everything there is to: how many files, and duplicates in them.
    async fn compact(self, dir: &tempfile::TempDir) -> (usize, u64) {
        use timelake_format::maintain::{MaintainOptions as SharedMaintain, maintain};

        let lake = reopen(dir);
        let table = lake.table("iot.r").await.unwrap();
        let report = match self {
            Self::Engine => table.maintain(MaintainOptions::default()).await.unwrap().1,
            Self::Shared => {
                let host = EngineHost::new(&lake);
                let state = TableState::load(&&host, table.location()).await.unwrap();
                maintain(&&host, state, &SharedMaintain::default()).await.unwrap().1
            }
        };
        timelake::flush().await;
        (report.files_rewritten, report.duplicates_removed)
    }
}

/// The sort orders that the table's files name, oldest file first.
async fn file_orders(dir: &tempfile::TempDir) -> Vec<Option<i32>> {
    let files = reopen(dir).table("iot.r").await.unwrap().files().await.unwrap();
    let mut files: Vec<_> = files.iter().collect();
    files.sort_by_key(|f| f.sequence_number);
    files.iter().map(|f| f.data_file.sort_order_id()).collect()
}

/// Another program can give a table a default sort order that isn't its key's, and write files in it. Those are sorted
/// before they are merged, by queries and by compaction. Files that Timelake wrote name the key's order.
#[tokio::test(flavor = "multi_thread")]
async fn files_in_the_order_of_another_program_are_sorted_first() {
    for writer in [Writer::Engine, Writer::Shared] {
        let dir = sorted_by_time(Copies::TwoFiles).await;
        assert_eq!(file_orders(&dir).await, [Some(2); 2]);
        assert_readings(&dir, [3000, 3000], "in the order of time").await;

        writer.append(&dir, readings(1, 3.0)).await;
        assert_eq!(file_orders(&dir).await, [Some(2), Some(2), Some(1)], "{writer:?}");
        assert_readings(&dir, [6000, 3000], "with a file by the key").await;

        assert_eq!(writer.compact(&dir).await, (2, 3000), "{writer:?}");
        assert_eq!(file_orders(&dir).await, [Some(1); 2], "{writer:?}");
        // Merged with a file that is in order: this one has to be.
        writer.append(&dir, readings(0, 3.0)).await;
        assert_readings(&dir, [6000, 6000], "compacted, and written again").await;
        assert_eq!(writer.compact(&dir).await, (2, 3000), "{writer:?}");
        assert_eq!(writer.compact(&dir).await, (0, 0), "{writer:?}");
    }
}

/// Compaction by 0.7.0 merged such files as if they were in order, which leaves duplicates in one file.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_with_duplicates_is_put_right() {
    for writer in [Writer::Engine, Writer::Shared] {
        for copies in [Copies::Compacted, Copies::OneAppend] {
            let dir = sorted_by_time(copies).await;
            assert_eq!(file_orders(&dir).await, [Some(2)]);
            assert_readings(&dir, [3000, 3000], &format!("{copies:?}")).await;
            assert_eq!(writer.compact(&dir).await, (1, 3000), "{writer:?}, {copies:?}");
            assert_eq!(file_orders(&dir).await, [Some(1)], "{writer:?}, {copies:?}");
            assert_readings(&dir, [3000, 3000], "compacted").await;
        }
    }
}

/// Timelake 0.7.0 names the table's default order in its files, also if another program has made it one that isn't the
/// key's. That could be every file of the table, so an append rewrites none for it, however old the partition is. `maintain`
/// does, and once.
#[tokio::test(flavor = "multi_thread")]
async fn an_append_rewrites_no_file_for_its_order_alone() {
    for writer in [Writer::Engine, Writer::Shared] {
        let (dir, lake) = temp_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        change_default_order(&dir, &table);
        for day in 0..4 {
            let by_key = |c: Contract| Contract { key_ids: None, key_sort_orders: vec![2], ..c };
            let (host, state) = as_another(&dir, by_key).await;
            append(&&host, state, &[readings(day, 1.0)], &shared_no_maintenance()).await.unwrap();
        }
        for day in [20, 21] {
            assert_eq!(writer.append_and_maintain(&dir, readings(day, 2.0)).await, 0, "{writer:?}, day {day}");
        }
        assert_eq!(file_orders(&dir).await, [Some(2), Some(2), Some(2), Some(2), Some(1), Some(1)], "{writer:?}");
        assert_readings(&dir, [18000, 6000], "appended").await;

        assert_eq!(writer.compact(&dir).await, (4, 0), "{writer:?}");
        assert_eq!(file_orders(&dir).await, [Some(1); 6], "{writer:?}");
        assert_eq!(writer.compact(&dir).await, (0, 0), "{writer:?}: once");
        assert_readings(&dir, [18000, 6000], "compacted").await;
    }
}

/// If the metadata has no sort order for the key, no file says that it is in order, and compaction doesn't rewrite its
/// own files for it over and over.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_an_order_for_its_key_can_be_compacted() {
    for writer in [Writer::Engine, Writer::Shared] {
        let dir = sorted_by_time(Copies::TwoFiles).await;
        change_metadata(&dir, &reopen(&dir).table("iot.r").await.unwrap(), |metadata| {
            metadata["sort-orders"] = json!([{"order-id": 0, "fields": []}]);
            metadata["default-sort-order-id"] = json!(0);
        });
        writer.append(&dir, readings(1, 3.0)).await;
        assert_eq!(file_orders(&dir).await, [Some(2), Some(2), None], "{writer:?}");
        assert_eq!(writer.compact(&dir).await, (2, 3000), "{writer:?}");
        writer.append(&dir, readings(0, 3.0)).await;
        assert_readings(&dir, [6000, 6000], "compacted, and written again").await;
        assert_eq!(writer.compact(&dir).await, (2, 3000), "{writer:?}");
        assert_eq!(writer.compact(&dir).await, (0, 0), "{writer:?}");
        assert_readings(&dir, [6000, 6000], "compacted again").await;

        // More files than a merge takes.
        for _ in 0..26 {
            writer.append(&dir, readings(1, 3.0)).await;
        }
        let mut rewritten = vec![];
        for _ in 0..3 {
            rewritten.push(writer.compact(&dir).await.0);
        }
        assert_eq!(rewritten, [27, 2, 0], "{writer:?}");
        assert_readings(&dir, [6000, 6000], "compacted in parts").await;
    }
}

/// A reading of each of 40 devices at each of 75 minutes of a day, under these names. No two devices have one slot at once.
fn slots(names: [&str; 4], day: i64, value: i32) -> RecordBatch {
    let rows = || (0..40).flat_map(|device| (0..75).map(move |minute| (device, minute)));
    let time = rows().map(|(_, minute)| T0 + day * DAY + minute * 60_000_000);
    let time = TimestampMicrosecondArray::from_iter_values(time).with_timezone("UTC");
    let devices = Int32Array::from_iter_values(rows().map(|(device, _)| device));
    let slots = rows().map(|(device, minute)| (device * 7 + i32::try_from(minute).unwrap()) % 40);
    let columns: [ArrayRef; 4] = [
        Arc::new(time),
        Arc::new(devices),
        Arc::new(Int32Array::from_iter_values(slots)),
        Arc::new(Int32Array::from(vec![value; 3000])),
    ];
    RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap()
}

/// Appends `rows` as Timelake 0.7.0 and older do: the key columns are those with the names in the properties.
async fn append_by_names(dir: &tempfile::TempDir, rows: RecordBatch) {
    let properties = reopen(dir).table("iot.r").await.unwrap().metadata().properties().clone();
    let by_names =
        |_| Contract { key_ids: None, key_sort_orders: vec![1], ..Contract::from_properties(&properties).unwrap() };
    let (host, state) = as_another(dir, by_names).await;
    append(&&host, state, &[rows], &shared_no_maintenance()).await.unwrap();
}

/// Once two key columns have swapped names, Timelake 0.7.0 sorts by the wrong one, and its files name the key's order all
/// the same. They are sorted before they are merged, and written again once.
#[tokio::test(flavor = "multi_thread")]
async fn files_sorted_by_a_column_with_the_name_of_the_key_are_sorted_first() {
    for writer in [Writer::Engine, Writer::Shared] {
        let (dir, lake) = temp_lake();
        let rows = slots(["time", "device", "slot", "value"], 0, 1);
        let table = lake.create_table("iot.r", &rows.schema(), opts()).await.unwrap();
        let (table, _) = table.append(&[rows], no_maintenance()).await.unwrap();
        timelake::flush().await;
        change_fields(&dir, &table, |f| (f[1]["name"], f[2]["name"]) = ("slot".into(), "device".into()));
        assert_eq!(writer.compact(&dir).await, (0, 0), "{writer:?}: the file from before is in order");

        for (day, value) in [(0, 2), (0, 3), (1, 3)] {
            append_by_names(&dir, slots(["time", "slot", "device", "value"], day, value)).await;
        }
        assert_eq!(file_orders(&dir).await, [Some(1); 4]);
        let session = session(reopen(&dir));
        session.sql("SET timelake.window_series_order = 'true'").await.unwrap();
        let before = "SELECT time, lag(time) OVER (PARTITION BY slot ORDER BY time) AS before FROM iot.r";
        for (condition, rows) in [("before IS NULL", 40), ("before >= time", 0), ("before < time", 5960)] {
            let found = scalar_i64(&session, &format!("SELECT count(*) FROM ({before}) WHERE {condition}")).await;
            assert_eq!(found, rows, "{writer:?}: {condition}");
        }
        assert_readings(&dir, [6000, 6000], "sorted by the wrong column").await;

        assert_eq!(writer.compact(&dir).await, (4, 6000), "{writer:?}");
        assert_readings(&dir, [6000, 6000], "compacted").await;
        assert_eq!(writer.compact(&dir).await, (0, 0), "{writer:?}: its own files are in order");
        writer.append(&dir, slots(["time", "slot", "device", "value"], 2, 3)).await;
        assert_eq!(writer.compact(&dir).await, (0, 0), "{writer:?}: also those that it appends");
    }
}
