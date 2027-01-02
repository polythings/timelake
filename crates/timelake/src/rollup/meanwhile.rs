//! Another writer commits while maintenance runs, between what one of its steps reads and that step's commit. A step
//! that goes on with what it has planned can take rows out of a rollup that nothing else has, or leave some in that are
//! gone.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use lakekit_core::{Clock, Listed, Random, SeededRng, Store, StoreError, Upload};
use timelake_format::store::WriteLimits;
use timelake_format::table::TableState;

use super::deleted_rows::{HOUR, Parent, change_rows, created_now, expired_by_others, of_day, refresh_only, refreshed};
use super::tests::{DAY, WIDTHS, check_answers, days_ago, maintain, maintain_with, stored};
use super::*;
use crate::background::OtherProcess;
use crate::commit::{Change, commit};
use crate::ranges::FAR;
use crate::storage::{Storage, Uploads};
use crate::testing::{
    FaultyStore, Held, Op, append_without_index, batch, change_metadata, half_of_the_cores, new_files, no_maintenance,
    reopen,
};
use crate::{MaintainOptions, MaintainReport, Session};

/// What the other one does. The days 12 and 11 are past the retention.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meanwhile {
    LateReadings,
    LateReadingsByAnotherProgram,
    Delete,
    DeleteOfAnOldDay,
    Overwrite,
    ExpiryByAnotherProgram,
    Compaction,
    Refresh,
    Maintenance,
    Rollback,
    /// 0.7.0 had begun to drop the days before.
    DropByAnEarlierRelease,
    /// 0.7.0 finds the new files, and not that rows are gone.
    RefreshByAnEarlierRelease,
}

const ALL: [Meanwhile; 12] = [
    Meanwhile::LateReadings,
    Meanwhile::LateReadingsByAnotherProgram,
    Meanwhile::Delete,
    Meanwhile::DeleteOfAnOldDay,
    Meanwhile::Overwrite,
    Meanwhile::ExpiryByAnotherProgram,
    Meanwhile::Compaction,
    Meanwhile::Refresh,
    Meanwhile::Maintenance,
    Meanwhile::Rollback,
    Meanwhile::DropByAnEarlierRelease,
    Meanwhile::RefreshByAnEarlierRelease,
];

async fn raw(store: &Arc<FaultyStore>) -> Table {
    reopen(store).table("iot.r").await.unwrap()
}

/// The files of the two days that the retention drops.
async fn past_retention(raw: &Table) -> Vec<LiveEntry> {
    let files = raw.files().await.unwrap();
    let old = |f: &&LiveEntry| {
        let times = file_partition(&f.data_file).and_then(|p| partition_times(raw, p));
        times.is_some_and(|t| t.end <= days_ago(10))
    };
    files.iter().filter(old).cloned().collect()
}

impl Meanwhile {
    /// `planned` is what [`Self::DropByAnEarlierRelease`] takes.
    async fn run(self, store: &Arc<FaultyStore>, planned: Vec<LiveEntry>) {
        let late = batch(&[12, 11, 5].map(|age| (days_ago(age) + HOUR / 2, 1, 1.0)));
        match self {
            Self::LateReadings => {
                raw(store).await.append(&[late], no_maintenance()).await.unwrap();
            }
            Self::LateReadingsByAnotherProgram => {
                append_without_index(&raw(store).await, &[late]).await;
            }
            Self::Delete => change_rows(store, |t, d| d == 2 && of_day(t, 4), &[]).await,
            Self::DeleteOfAnOldDay => {
                if !past_retention(&raw(store).await).await.is_empty() {
                    change_rows(store, |t, d| d == 1 && of_day(t, 12) && t < days_ago(12) + 5 * HOUR, &[]).await;
                }
            }
            Self::Overwrite => {
                let time = days_ago(5) + 9 * HOUR;
                change_rows(store, |t, d| d == 1 && t == time, &[(time, 1, 7.0)]).await;
            }
            Self::ExpiryByAnotherProgram => expired_by_others(store, Parent::Unnamed).await,
            Self::Compaction => {
                let rollups = RollupRefresh::Never;
                let o = MaintainOptions { retention: false, expire: false, rollups, ..MaintainOptions::default() };
                maintain_with(store, o).await.unwrap();
            }
            Self::Refresh => {
                refresh_only(store).await;
            }
            Self::Maintenance => {
                maintain(store).await.unwrap();
            }
            Self::Rollback => {
                let raw = raw(store).await;
                let before = crate::commit::history(&raw).nth(1).map(|s| s.snapshot_id());
                if let Some(before) = before {
                    raw.rollback(before).await.unwrap();
                }
            }
            Self::DropByAnEarlierRelease => dropped_by_an_earlier_release(store, planned).await,
            Self::RefreshByAnEarlierRelease => {
                for (name, width) in WIDTHS {
                    refreshed_by_an_earlier_release(store, name, width).await;
                }
            }
        }
        crate::flush().await;
    }
}

/// 0.7.0 drops `planned`, without a record. Its snapshot has a last-value index if the one before has it.
async fn dropped_by_an_earlier_release(store: &Arc<FaultyStore>, planned: Vec<LiveEntry>) {
    let raw = raw(store).await;
    let change = Change::Delete { removed: planned, lvi_cutoff: Some(days_ago(10)), dropped_before: None };
    match commit(&raw, change, HashMap::new(), Uploads::default()).await {
        Ok((raw, _)) => {
            change_newest(&raw, |entries| {
                entries.retain(|key, _| !key.starts_with("timelake.") || key == summary::LAST_VALUE_INDEX);
            })
            .await;
        }
        Err(e) => assert!(matches!(e, Error::Conflict(_)), "{e}"),
    }
}

/// 0.7.0 adds to `iot.<name>` the buckets of `width` that `iot.r` has new files for, from all rows that are there. Its
/// record has no field ids.
async fn refreshed_by_an_earlier_release(store: &Arc<FaultyStore>, name: &str, width: &str) {
    let (raw, rollup) = (raw(store).await, reopen(store).table(&format!("iot.{name}")).await.unwrap());
    let after = Reflects::of(&rollup).and_then(Reflects::sequence).unwrap();
    let files = raw.files().await.unwrap();
    let new = files.iter().filter(|f| f.sequence_number > after).filter_map(|f| {
        let (Some(oldest), Some(newest)) = f.time_bounds(raw.time_field_id()?) else { return None };
        let bucket = |time: i64| format!("time_bucket(INTERVAL '{width}', to_timestamp_micros({time}))");
        Some(format!("bucket BETWEEN {} AND {}", bucket(oldest), bucket(newest)))
    });
    let new: Vec<_> = new.collect();
    if new.is_empty() {
        return;
    }
    let s = Session::new(reopen(store));
    s.sql("SET timelake.rollup_routing = false").await.unwrap();
    let buckets = format!(
        "SELECT * FROM (SELECT time_bucket(INTERVAL '{width}', time) AS bucket, device, sum(value) AS total,
         count(*) AS n FROM iot.r GROUP BY 1, 2) WHERE {}",
        new.join(" OR ")
    );
    let rows = s.sql(&buckets).await.unwrap().collect().await.unwrap();
    let uploads = Uploads::default();
    let files = new_files(&rollup, &rows, days_ago(0) + DAY, &uploads).await;
    let newest = raw.current_snapshot().unwrap();
    let record = Reflects::Snapshot { id: newest.snapshot_id(), sequence: newest.sequence_number() }.record();
    let (rollup, _) =
        commit(&rollup, Change::Append { files, latest: None, batch_ids: vec![] }, record, uploads).await.unwrap();
    without_field_ids(&rollup).await;
}

/// Makes the newest commit of `table` one of 0.7.0, which knows no field ids.
pub(super) async fn without_field_ids(table: &Table) {
    change_newest(table, |entries| {
        for key in [summary::ROLLUP_FIELD_IDS, summary::BY_FIELD_ID_AFTER] {
            entries.remove(key);
        }
    })
    .await;
}

/// Changes the summary of the newest snapshot of `table`.
pub(super) async fn change_newest(table: &Table, change: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>)) {
    change_metadata(table, |metadata| {
        let current = metadata["current-snapshot-id"].clone();
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        let newest = snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap();
        change(newest["summary"].as_object_mut().unwrap());
    })
    .await;
    crate::flush().await;
}

/// How many readings the buckets of `iot.<name>` count that begin before `end`, by bucket and device.
async fn counted_before(store: &Arc<FaultyStore>, name: &str, end: i64) -> BTreeMap<(String, String), i64> {
    let end = crate::Chunk::Day.label(i32::try_from(end.div_euclid(DAY)).unwrap());
    let rows = stored(store, name).await;
    let cells = rows.lines().filter(|l| l.starts_with("| 2")).map(|l| l.split('|').map(str::trim).collect::<Vec<_>>());
    let rows = cells.filter(|c| c[1] < end.as_str());
    rows.map(|c| ((c[1].to_owned(), c[2].to_owned()), c[4].parse().unwrap())).collect()
}

/// Maintenance of `iot.r`, by the engine or the shared writer, which doesn't refresh rollups.
pub(super) async fn run(store: Arc<FaultyStore>, shared: bool) -> Result<()> {
    run_with(store, shared, MaintainOptions::default()).await.map(|_| ())
}

/// The steps that `options` says.
pub(crate) async fn run_with(
    store: Arc<FaultyStore>,
    shared: bool,
    options: MaintainOptions,
) -> Result<MaintainReport> {
    let done = without_flush(store, shared, options).await;
    crate::flush().await;
    done
}

/// The same, and what it writes in the background can go on after that.
async fn without_flush(store: Arc<FaultyStore>, shared: bool, options: MaintainOptions) -> Result<MaintainReport> {
    if !shared {
        return raw(&store).await.maintain(options).await.map(|(_, report)| report);
    }
    // On a thread of its own: the shared writer's futures stay on theirs.
    let work = move || {
        tokio::runtime::Handle::current().block_on(async {
            let raw = raw(&store).await;
            let host = SharedHost(raw.lake().storage().clone());
            let state = TableState::load(&host, raw.location()).await.unwrap();
            timelake_format::maintain::maintain(&host, state, &options).await.unwrap().1
        })
    };
    Ok(tokio::task::spawn_blocking(work).await.unwrap())
}

/// When a run waits for the other one: before its commit number `n`, to any table, or before its request number `n`.
#[derive(Clone, Copy, Debug)]
enum Before {
    Commit(usize),
    Request(usize),
}

impl Before {
    /// Goes on with a run, which has just begun on `store`, to that moment. `None` if it has `ended` before.
    async fn wait(self, store: &FaultyStore, ended: impl Future<Output = ()>, first: Held) -> Option<Held> {
        tokio::pin!(ended);
        let mut held = first;
        let commits = if let Self::Commit(n) = self { n } else { 1 };
        for i in 1..=commits {
            tokio::select! {
                biased;
                _ = held.arrived() => {}
                () = &mut ended => return None,
            }
            if i < commits {
                let next = store.hold(Op::Put, ".metadata.json");
                std::mem::replace(&mut held, next).release();
            }
        }
        Some(held)
    }
}

/// A run waits `at` that moment while the other one does its work. If it's a write in the background that waits, the run
/// ends first, and that write comes after the other one's. `false` if it ends before that moment.
async fn waits(at: Before, store: Arc<FaultyStore>, shared: bool, meanwhile: Meanwhile) -> bool {
    let case = format!("{meanwhile:?} before {at:?}, shared: {shared}, {:?}", raw(&store).await.last_value_index());
    let planned = past_retention(&raw(&store).await).await;
    let not_refreshed = store.fork();
    let first = match at {
        Before::Commit(_) => store.hold(Op::Put, ".metadata.json"),
        Before::Request(n) => store.hold_request(n),
    };
    let process = OtherProcess::new();
    let running = process.run(without_flush(Arc::clone(&store), shared, MaintainOptions::default()));
    let running = tokio::spawn(running).map(|done| Arc::new(done.unwrap())).shared();
    let run = running.clone();
    let ended = async move {
        let done = run.await;
        assert!(done.is_ok(), "{done:?}");
        process.run(crate::flush()).await;
    };
    let Some(held) = at.wait(&store, ended, first).await else { return false };
    let refreshed = not_refreshed.fork();
    refresh_only(&refreshed).await;
    if held.is_in_background() {
        // Unless it needs the same footer, and waits, too.
        let _ = tokio::time::timeout(Duration::from_secs(10), running.clone()).await;
    }
    Box::pin(meanwhile.run(&store, planned)).await;
    let refreshed_then = store.fork();
    refresh_only(&refreshed_then).await;
    held.release();
    let done = running.await;
    process.run(crate::flush()).await;
    assert!(matches!(*done, Ok(_) | Err(Error::Conflict(_) | Error::RollupNotRefreshed { .. })), "{case}: {done:?}");
    crate::flush().await;
    check_answers(&store, &case).await;
    maintain(&store).await.unwrap();
    check_answers(&store, &format!("{case}, and maintenance after that")).await;

    let recorded = raw(&store).await.contract().dropped_before.unwrap_or(-FAR);
    // 0.7.0 records nothing.
    let by_earlier = meanwhile == Meanwhile::DropByAnEarlierRelease;
    assert!(by_earlier || recorded >= days_ago(10), "{case}: {recorded}");
    let end = days_ago(10);
    // The shared writer drops rows without a refresh. And a late reading that is committed after a run has planned to
    // drop its day counts as one that comes after the drop: no rollup takes it.
    let late = matches!(meanwhile, Meanwhile::LateReadings | Meanwhile::LateReadingsByAnotherProgram);
    let without = shared || late;
    for (name, _) in &WIDTHS[..2] {
        let before = counted_before(&refreshed, name, end).await;
        let (then, now) = (counted_before(&refreshed_then, name, end).await, counted_before(&store, name, end).await);
        for bucket in before.keys().chain(then.keys()).chain(now.keys()) {
            let [before, then, now] = [&before, &then, &now].map(|counted| counted.get(bucket));
            let right = now == then || without && now == before;
            assert!(right, "{name}, {case}: {bucket:?} has {now:?} readings instead of {then:?}");
        }
    }
    // Once another program has expired the snapshots that tell of the deleted readings, their day can have been dropped
    // for all that is known. Then its buckets stay as they were.
    let expired = meanwhile == Meanwhile::ExpiryByAnotherProgram;
    let first_right = if expired { recorded.max(end) } else { end };
    let between = |rows: &str, from: i64, to: i64| -> Vec<String> {
        let [from, to] = [from, to].map(|time| crate::Chunk::Day.label(i32::try_from(time / DAY).unwrap()));
        let is_in = |l: &&str| l.starts_with("| 2") && l[2..] >= *from && l[2..] < *to;
        rows.lines().filter(is_in).map(String::from).collect()
    };
    for (name, _) in &WIDTHS[..2] {
        let (is, was) = (stored(&store, name).await, stored(&not_refreshed, name).await);
        let stays = |rows| between(rows, end, first_right);
        assert_eq!(stays(&is), stays(&was), "{name}, {case}: up to {first_right}");
        let left = |rows| between(rows, first_right, days_ago(-2));
        assert_eq!(left(&is), left(&created_now(&store, name).await), "{name}, {case}");
    }
    true
}

/// Two days that the retention drops, deleted readings, new ones, small files, and snapshots to expire that tell of all
/// that. The table has a last-value index, or not.
async fn much_to_do(indexed: bool) -> Arc<FaultyStore> {
    let store = refreshed(&[12, 11, 5, 4, 0]).await;
    if !indexed {
        append_without_index(&raw(&store).await, &[batch(&[(days_ago(0) + HOUR / 2, 1, 1.0)])]).await;
        crate::flush().await;
        refresh_only(&store).await;
    }
    raw(&store).await.append(&[batch(&[(days_ago(4) + HOUR / 4, 1, 1.0)])], no_maintenance()).await.unwrap();
    crate::flush().await;
    change_rows(&store, |t, d| d == 1 && (days_ago(5)..days_ago(5) + 5 * HOUR).contains(&t), &[]).await;
    let settings = [("retention", Some("8d")), ("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))];
    raw(&store).await.set_properties(&settings).await.unwrap();
    crate::flush().await;
    store
}

/// The last of `moments` that a run gets to, by the engine or the shared writer, on a table with a last-value index or
/// without one. The others do their work before those moments that `picked` says.
async fn last(
    moments: impl Iterator<Item = Before>,
    (shared, indexed): (bool, bool),
    picked: impl Fn(usize, usize) -> bool,
) -> usize {
    /// Only one that waits for something that never comes takes so long.
    const LIMIT: Duration = Duration::from_mins(5);
    let store = much_to_do(indexed).await;
    let runs = futures::stream::iter(moments.enumerate()).map(|(i, at)| {
        let others: Vec<_> = (0..ALL.len()).filter(|other| picked(i, *other)).map(|other| ALL[other]).collect();
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            for meanwhile in others {
                let run = waits(at, store.fork(), shared, meanwhile).boxed();
                let ended = tokio::time::timeout(LIMIT, run).await;
                if !ended.unwrap_or_else(|_| panic!("{meanwhile:?} before {at:?} doesn't end")) {
                    // Whatever the others do then, no run gets there.
                    return 0;
                }
            }
            i + 1
        })
    });
    let last = |most: usize, run: std::result::Result<usize, _>| std::future::ready(most.max(run.unwrap()));
    runs.buffer_unordered(half_of_the_cores()).fold(0, last).await
}

/// Maintenance drops two days, compacts the others, gives rollups new rows and takes deleted ones out, and expires the
/// snapshots that tell of those. Whatever another writer commits before any of its commits: queries on the raw table
/// give what its rows give, the next maintenance leaves the rollups with the rows of the days that are there, and no
/// reading of a dropped day is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_during_maintenance_is_not_missed() {
    // The drop, the compaction, and the expiry. The engine also has one for each rollup, and one more for those with small
    // files of an earlier month, which depends on the day.
    const MORE: usize = 3 + WIDTHS.len();
    for (shared, commits) in [(false, 3 + WIDTHS.len()), (true, 3)] {
        for indexed in [false, true] {
            // Each of them before each commit, once: the tests below have all of it.
            let picked = |commit, other| (commit + other) % 2 == usize::from(indexed);
            let most = last((1..=commits + MORE).map(Before::Commit), (shared, indexed), picked).await;
            assert!((commits..commits + MORE).contains(&most), "{most} commits, shared: {shared}");
        }
    }
}

/// The same with the other one's work before each of the requests. With `MOMENTS=1/4`, before the first of four, the
/// fifth, and so on.
async fn is_not_missed_at_any_time(shared: bool, indexed: bool) {
    const AT_ONCE: usize = 10;
    let part = std::env::var("MOMENTS").unwrap_or_else(|_| "1/1".into());
    let (first, parts) = part.split_once('/').map(|(i, n)| (i.parse().unwrap(), n.parse().unwrap())).unwrap();
    let mut requests = (first..).step_by(parts);
    let mut tried = 0;
    loop {
        let reached = last(requests.by_ref().take(AT_ONCE).map(Before::Request), (shared, indexed), |_, _| true).await;
        tried += reached;
        println!("{tried} moments");
        if reached < AT_ONCE {
            break;
        }
    }
    assert!((20..400).contains(&(tried * parts)), "{tried} requests");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes minutes"]
async fn a_commit_at_any_time_of_maintenance_is_not_missed() {
    is_not_missed_at_any_time(false, true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes minutes"]
async fn a_commit_at_any_time_of_maintenance_without_an_index_is_not_missed() {
    is_not_missed_at_any_time(false, false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes minutes"]
async fn a_commit_at_any_time_of_shared_maintenance_is_not_missed() {
    is_not_missed_at_any_time(true, true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes minutes"]
async fn a_commit_at_any_time_of_shared_maintenance_without_an_index_is_not_missed() {
    is_not_missed_at_any_time(true, false).await;
}

/// The shared writer's host over the engine's storage.
pub(crate) struct SharedHost(pub(crate) Storage);

type StoreResult<T> = std::result::Result<T, StoreError>;

fn err(e: &Error) -> StoreError {
    StoreError::Store(e.to_string())
}

impl Store for SharedHost {
    type Upload = Buffered;

    async fn get(&self, uri: &str) -> StoreResult<Option<Vec<u8>>> {
        Ok(self.0.read_opt(uri).await.map_err(|e| err(&e))?.map(|b| b.to_vec()))
    }

    async fn get_range(&self, uri: &str, start: u64, len: u64) -> StoreResult<Vec<u8>> {
        let bytes = self.0.read(uri).await.map_err(|e| err(&e))?;
        let start = usize::try_from(start).unwrap().min(bytes.len());
        let end = start.saturating_add(usize::try_from(len).unwrap()).min(bytes.len());
        Ok(bytes[start..end].to_vec())
    }

    async fn exists(&self, uri: &str) -> StoreResult<bool> {
        self.0.exists(uri).await.map_err(|e| err(&e))
    }

    async fn put(&self, uri: &str, bytes: Vec<u8>) -> StoreResult<()> {
        self.0.write(uri, Bytes::from(bytes)).await.map_err(|e| err(&e))
    }

    async fn put_if_absent(&self, uri: &str, bytes: Vec<u8>) -> StoreResult<bool> {
        self.0.write_if_absent(uri, Bytes::from(bytes)).await.map_err(|e| err(&e))
    }

    fn upload(&self, uri: &str) -> impl Future<Output = StoreResult<Buffered>> {
        std::future::ready(Ok(Buffered { storage: self.0.clone(), uri: uri.to_string(), bytes: vec![] }))
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<Listed>> {
        let listed = self.0.list(&prefix[..prefix.rfind('/').unwrap()]).await.map_err(|e| err(&e))?;
        let listed = listed.into_iter().filter(|o| o.uri.starts_with(prefix));
        Ok(listed.map(|o| Listed { uri: o.uri, size: o.size }).collect())
    }

    async fn delete(&self, uris: &[String]) -> StoreResult<()> {
        self.0.delete_many(uris.to_vec()).await.map(|_| ()).map_err(|e| err(&e))
    }
}

pub(crate) struct Buffered {
    storage: Storage,
    uri: String,
    bytes: Vec<u8>,
}

impl Upload for Buffered {
    fn put_part(&mut self, bytes: Vec<u8>) -> impl Future<Output = StoreResult<()>> {
        self.bytes.extend(bytes);
        std::future::ready(Ok(()))
    }

    async fn complete(self) -> StoreResult<()> {
        self.storage.write(&self.uri, Bytes::from(self.bytes)).await.map_err(|e| err(&e))
    }

    async fn abort(self) {}
}

impl Clock for SharedHost {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

impl Random for SharedHost {
    type Rng = SeededRng;

    fn rng(&self) -> SeededRng {
        SeededRng::new(uuid::Uuid::new_v4().as_u64_pair().0)
    }
}

impl WriteLimits for SharedHost {}
