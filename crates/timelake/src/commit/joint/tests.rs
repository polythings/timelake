//! Appends that wait for a turn that the test has, and what becomes of them when it ends.

use std::thread;

use arrow::array::AsArray;
use arrow::compute::concat_batches;
use arrow::datatypes::{Float64Type, Int32Type};
use serde_json::{Value, json};
use timelake_format::batch_ids::BatchNumber;
use timelake_format::layout::{head_uri, hint_uri};
use timelake_format::rows::with_ingest_time;
use timelake_format::{property, summary};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::*;
use crate::storage::Storage;
use crate::testing::commits::{devices, table_with};
use crate::testing::{
    Cut, FaultyStore, Op, T0, batch, builder_of, change_fields, change_metadata, faulty_lake, new_files,
    no_maintenance, opts, reopen, reopen_with_queue, schema,
};
use crate::{AppendOptions, AppendResult, Lake, MaintainOptions, Session, TableOptions, lvi};

mod random;

type Appending = JoinHandle<Result<(Table, AppendResult)>>;

/// A table, and the appends that wait for its turn, which the test has.
struct Line {
    store: Arc<FaultyStore>,
    table: Table,
    turn: Option<Turn>,
    appends: Vec<Appending>,
}

impl Line {
    async fn new(options: TableOptions) -> Self {
        let (lake, store) = faulty_lake();
        Self::of(lake.create_table("iot.r", &schema(), options).await.unwrap(), store).await
    }

    async fn of(table: Table, store: Arc<FaultyStore>) -> Self {
        crate::flush().await;
        let turn = Some(table.lake().commit_queues().turn_of(&table));
        Self { store, table, turn, appends: vec![] }
    }

    /// Appends these rows, once those before them wait with their data files uploaded.
    async fn append(&mut self, rows: &[(i64, i32, f64)], options: AppendOptions) {
        self.batch(batch(rows), options).await;
    }

    async fn batch(&mut self, rows: RecordBatch, options: AppendOptions) {
        let table = self.table.clone();
        self.appends.push(tokio::spawn(async move { table.append(&[rows], options).await }));
        self.ready(self.appends.iter().filter(|append| !append.is_finished()).count()).await;
    }

    /// Appends a row of `device`.
    async fn row(&mut self, device: i32, options: AppendOptions) {
        self.append(&[row(device)], options).await;
    }

    async fn ready(&self, appends: usize) {
        ready(&self.table, appends).await;
    }

    /// Ends the turn. Returns what became of the appends.
    async fn go(mut self) -> (Arc<FaultyStore>, Vec<Result<(Table, AppendResult)>>) {
        self.turn = None;
        let mut done = vec![];
        for append in self.appends {
            done.push(append.await.unwrap());
        }
        (self.store, done)
    }
}

/// Waits until so many appends to `table` wait with their data files uploaded.
async fn ready(table: &Table, appends: usize) {
    while table.lake().commit_queues().ready(table) < appends {
        tokio::task::yield_now().await;
    }
}

fn row(device: i32) -> (i64, i32, f64) {
    (T0 + i64::from(device), device, f64::from(device))
}

fn batch_id(id: &str) -> AppendOptions {
    AppendOptions { batch_id: Some(id.into()), ..no_maintenance() }
}

fn batch_ids(ids: &[&str]) -> AppendOptions {
    AppendOptions { batch_ids: ids.iter().map(|id| (*id).into()).collect(), ..no_maintenance() }
}

/// The batch with this number of the input `of`.
fn numbered(of: &str, number: u64) -> AppendOptions {
    let batch = BatchId { id: format!("{of}-{number}"), number: Some(BatchNumber { of: of.into(), number }) };
    AppendOptions { batch_ids: vec![batch], ..no_maintenance() }
}

fn versions(done: &[Result<(Table, AppendResult)>]) -> Vec<u64> {
    done.iter().map(|done| done.as_ref().unwrap().1.commit.version).collect()
}

async fn data_files(store: &FaultyStore) -> usize {
    store.paths().await.iter().filter(|path| path.contains("/data/")).count()
}

async fn newest(store: &Arc<FaultyStore>) -> Table {
    crate::flush().await;
    reopen(store).table("iot.r").await.unwrap()
}

/// Four appends make one version. Each has its own rows, files, and batches in its answer, and the table has all of them.
#[tokio::test]
async fn appends_that_wait_go_into_one_commit() {
    let mut line = Line::new(opts()).await;
    let mut named = batch_id("a");
    named.properties.insert("source".into(), "one".into());
    line.append(&[row(1), row(2)], named).await;
    line.row(3, no_maintenance()).await;
    line.row(4, batch_ids(&["b", "c"])).await;
    line.append(&[row(5), (T0 + 86_400_000_000, 5, 5.0)], numbered("input", 7)).await;
    let before = line.store.round_trips();
    let (store, done) = line.go().await;

    assert_eq!(versions(&done), [2; 4]);
    let results: Vec<_> = done.iter().map(|done| &done.as_ref().unwrap().1).collect();
    assert_eq!(results.iter().map(|r| (r.rows, r.files)).collect::<Vec<_>>(), [(2, 1), (1, 1), (1, 1), (2, 2)]);
    assert!(results.iter().all(|r| r.bytes > 0 && r.commit.attempts == 1 && !r.commit.duplicate));
    let snapshot = results[0].commit.snapshot_id;
    assert!(results.iter().all(|r| r.commit.snapshot_id == snapshot));
    let table = newest(&store).await;
    // Metadata and its check, the manifest, the list, the index, and the batch ids, besides what the background wrote.
    let requests = store.round_trips() - before;
    assert!(requests <= 20, "{requests} requests for four appends");

    assert_eq!(devices(&store).await, [1, 2, 3, 4, 5, 5]);
    let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
    assert_eq!((summary[APPENDS].as_str(), summary["source"].as_str()), ("4", "one"));
    assert_eq!((summary["added-data-files"].as_str(), summary["added-records"].as_str()), ("5", "6"));
    assert_eq!(table.info().await.unwrap().snapshots[0].appends, 4);
    let ids = ["a", "b", "c", "input-7"].map(String::from);
    let found = table.find_batches(&ids).await.unwrap();
    assert!(ids.iter().all(|id| found[id] == Some(snapshot)));
    assert_eq!(table.batch_number("input"), Some(7));
    assert_eq!(lvi::read(&table, &table.last_value_index().unwrap()).await.unwrap().num_rows(), 5);
}

/// The devices in the rows of the batch `id`.
async fn devices_of(table: &Table, id: &str) -> Option<Vec<i32>> {
    let rows = table.rows_of_batch(id).await.unwrap()?;
    let mut devices: Vec<_> =
        rows.iter().flat_map(|rows| rows["device"].as_primitive::<Int32Type>().values().to_vec()).collect();
    devices.sort_unstable();
    Some(devices)
}

/// The file with the ids says which data files are of which batch, also to another process, and once the files are merged.
#[tokio::test]
async fn the_rows_of_a_batch_are_told_from_those_of_other_appends() {
    let mut line = Line::new(opts()).await;
    line.append(&[row(1), row(2)], batch_id("a")).await;
    line.row(3, no_maintenance()).await;
    line.row(4, batch_ids(&["b", "c"])).await;
    line.append(&[row(5), (T0 + 86_400_000_000, 6, 5.0)], numbered("input", 7)).await;
    for (device, id) in [(7, "d"), (8, "e"), (9, "f")] {
        line.row(device, batch_id(id)).await;
    }
    let (store, done) = line.go().await;
    let snapshot = done[0].as_ref().unwrap().1.commit.snapshot_id;
    let table = newest(&store).await;
    let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
    assert_eq!(summary[APPENDS], "7");
    let mut merged = table.clone();
    for device in 10..14 {
        merged = merged.append(&[batch(&[row(device)])], no_maintenance()).await.unwrap().0;
    }
    let (merged, report) = merged.maintain(MaintainOptions::default()).await.unwrap();
    assert!(report.files_rewritten > 0, "{report:?}");
    for table in [table, merged] {
        assert_eq!(devices_of(&table, "a").await, Some(vec![1, 2]));
        assert_eq!(devices_of(&table, "input-7").await, Some(vec![5, 6]));
        for (device, id) in [(7, "d"), (8, "e"), (9, "f")] {
            assert_eq!(devices_of(&table, id).await, Some(vec![device]));
        }
        // Two batches of one append, and an append whose id nobody has given.
        assert_eq!((devices_of(&table, "b").await, devices_of(&table, "c").await), (None, None));
        assert!(table.rows_of_append(snapshot).await.unwrap().is_none());
    }
}

/// A commit loses a race, and one of its appends isn't part of the next attempt: another process has stored its batch, or
/// its caller has given up. The places are those of the appends that are left, one of which has no rows.
#[tokio::test]
async fn the_places_are_those_of_the_appends_that_are_left() {
    for gives_up in [false, true] {
        let mut line = Line::new(opts()).await;
        line.append(&[row(1), (T0 + 86_400_000_000, 2, 2.0)], batch_id("a")).await;
        line.append(&[row(3), (T0 + 86_400_000_000, 4, 4.0)], batch_id("b")).await;
        line.append(&[], batch_id("empty")).await;
        line.row(5, batch_id("c")).await;
        let mut held = line.store.hold(Op::Put, "v2.metadata.json");
        line.turn = None;
        held.arrived().await;
        let other = reopen(&line.store).table("iot.r").await.unwrap();
        other.append(&[batch(&[row(6)])], batch_id(if gives_up { "d" } else { "b" })).await.unwrap();
        if gives_up {
            give_up(line.appends.remove(1)).await;
        }
        held.release();
        let (store, done) = line.go().await;
        assert_eq!(done.iter().map(|done| done.as_ref().unwrap().1.commit.attempts).max(), Some(2));
        let table = newest(&store).await;
        let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
        assert_eq!((table.version(), summary[APPENDS].as_str()), (3, "3"));
        assert_eq!(devices_of(&table, "a").await, Some(vec![1, 2]));
        assert_eq!(devices_of(&table, "empty").await, Some(vec![]));
        assert_eq!(devices_of(&table, "c").await, Some(vec![5]));
        assert_eq!(devices_of(&table, "b").await, (!gives_up).then(|| vec![6]));
    }
}

/// It needn't be the first one. Its id is also where 0.7.0 looks for it: in the summary.
#[tokio::test]
async fn the_only_batch_of_a_commit_can_be_of_any_append() {
    let mut line = Line::new(opts()).await;
    line.row(1, no_maintenance()).await;
    line.row(2, batch_id("a")).await;
    line.row(3, no_maintenance()).await;
    let (store, _) = line.go().await;
    let table = newest(&store).await;
    let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
    assert_eq!((summary[APPENDS].as_str(), summary[summary::BATCH_ID].as_str()), ("3", "a"));
    assert!(summary.contains_key(summary::BATCH_IDS));
    assert_eq!(devices_of(&table, "a").await, Some(vec![2]));
    assert!(table.append(&[batch(&[row(2)])], batch_id("a")).await.unwrap().1.commit.duplicate);
}

/// An append that doesn't go with those before it has the next turn, and those behind it wait for that one: none
/// overtakes another.
#[tokio::test]
async fn an_append_that_does_not_fit_has_the_next_turn() {
    let property = |value: &str| AppendOptions { properties: [("p".into(), value.into())].into(), ..no_maintenance() };
    for (first, second) in [
        (property("1"), property("2")),
        (numbered("input", 1), numbered("input", 2)),
        (AppendOptions { batch_ids: vec!["x".into(); 1], ..property("1") }, property("2")),
    ] {
        let mut line = Line::new(opts()).await;
        line.row(1, first).await;
        line.row(2, second).await;
        line.row(3, no_maintenance()).await;
        let (store, done) = line.go().await;
        assert_eq!(versions(&done), [2, 3, 3]);
        assert_eq!(devices(&store).await, [1, 2, 3]);
    }
    // Properties that say the same go together.
    let mut line = Line::new(opts()).await;
    line.row(1, property("1")).await;
    line.row(2, property("1")).await;
    assert_eq!(versions(&line.go().await.1), [2, 2]);
}

/// A table can say that its commits have more time than the clock can count.
#[tokio::test]
async fn an_append_has_time_without_end() {
    let mut options = opts();
    options.properties.insert(property::COMMIT_TIMEOUT.into(), "300000000000y".into());
    let mut line = Line::new(options).await;
    line.row(1, no_maintenance()).await;
    line.row(2, no_maintenance()).await;
    assert_eq!(versions(&line.go().await.1), [2, 2]);
}

/// An append that goes on alone counts the attempts of the commit with the others, too.
#[tokio::test]
async fn attempts_with_others_count() {
    let mut alone = 0;
    for request in 1..15 {
        let mut line = Line::new(opts()).await;
        line.row(1, no_maintenance()).await;
        line.row(2, no_maintenance()).await;
        line.store.cut(Some(Cut { request, takes_effect: false, stays_down: false }));
        let (_store, done) = line.go().await;
        let commits: Vec<_> = done.iter().flatten().map(|(_, result)| &result.commit).collect();
        if commits.len() == 2 && commits[0].version < commits[1].version {
            alone += 1;
            assert!(commits.iter().all(|commit| commit.attempts == 2), "request {request}: {commits:?}");
        }
    }
    assert!(alone > 0);
}

/// The same batch sent twice at once is written once, whether or not others wait with it.
#[tokio::test]
async fn a_batch_that_waits_twice_is_written_once() {
    let mut line = Line::new(opts()).await;
    line.row(1, batch_id("a")).await;
    line.row(1, batch_id("a")).await;
    line.row(2, batch_id("b")).await;
    let (store, done) = line.go().await;
    let duplicates: Vec<_> = done.iter().map(|done| done.as_ref().unwrap().1.commit.duplicate).collect();
    assert_eq!(duplicates, [false, true, false]);
    assert_eq!(devices(&store).await, [1, 2]);
    assert_eq!(data_files(&store).await, 2);
}

/// A batch that the table has already doesn't keep the others from their commit. Nor does an append of which it has a
/// part, which is an error for that one alone.
#[tokio::test]
async fn batches_that_the_table_has_are_taken_out() {
    let mut line = Line::new(opts()).await;
    let other = reopen(&line.store).table("iot.r").await.unwrap();
    other.append(&[batch(&[row(1)])], batch_ids(&["a", "x"])).await.unwrap();
    crate::flush().await;
    line.row(2, batch_id("b")).await;
    line.row(1, batch_id("a")).await;
    line.row(3, batch_ids(&["x", "c"])).await;
    line.row(4, no_maintenance()).await;
    let (store, done) = line.go().await;
    assert_eq!([0, 3].map(|i| done[i].as_ref().unwrap().1.commit.version), [3, 3]);
    assert!(done[1].as_ref().unwrap().1.commit.duplicate);
    assert!(matches!(&done[2], Err(Error::BatchesKnown(ids)) if ids == &["x"]), "{:?}", done[2]);
    assert_eq!(devices(&store).await, [1, 2, 4]);
    assert_eq!(data_files(&store).await, 3, "the files of the others are gone");
}

/// If nobody can tell whether the metadata landed, no append can.
#[tokio::test]
async fn an_unknown_outcome_is_unknown_for_each() {
    let mut line = Line::new(opts()).await;
    for device in 1..4 {
        line.row(device, batch_ids(&[&format!("{device}"), &format!("{device}b")])).await;
    }
    line.store.fail(Op::Put, "v2.metadata.json");
    let (store, done) = line.go().await;
    assert!(done.iter().all(|done| matches!(done, Err(Error::CommitUnknown(_)))), "{done:?}");
    let files = store.paths().await;
    let left = |part: &str| files.iter().filter(|path| path.contains(part)).count();
    assert_eq!((left("/data/"), left("batch-ids"), left("snap-")), (3, 1, 1), "{files:?}");
}

/// If the commit fails, nothing of it is in the table, and each append tries it alone: it gets the error that it has then.
#[tokio::test]
async fn after_a_failure_each_goes_on_alone() {
    let mut line = Line::new(opts()).await;
    for device in 1..4 {
        line.row(device, batch_ids(&[&format!("{device}"), &format!("{device}b")])).await;
    }
    line.store.fail(Op::Put, "-m.avro");
    let (store, done) = line.go().await;
    let of_the_store = |done: &Result<_>| done.as_ref().is_err_and(|e| e.to_string().contains("503"));
    assert!(done.iter().all(of_the_store), "{done:?}");
    let files = store.paths().await;
    let left =
        files.iter().filter(|p| ["/data/", "batch-ids", "snap-", "lvi-", "-m.avro"].iter().any(|k| p.contains(k)));
    assert_eq!(left.count(), 0, "{files:?}");
}

/// Those that failed together don't try it together again.
#[tokio::test]
async fn a_failure_of_one_does_not_reach_the_others_again() {
    let mut line = Line::new(opts()).await;
    for device in 1..4 {
        line.row(device, no_maintenance()).await;
    }
    let store = line.store.clone();
    let mut manifests = [(); 3].map(|()| store.hold(Op::Put, "-m.avro")).into_iter();
    store.fail(Op::Put, "-m.avro");
    line.turn = None;
    for _together_then_the_first_alone in 0..2 {
        let mut manifest = manifests.next().unwrap();
        manifest.arrived().await;
        manifest.release();
    }
    let mut second = manifests.next().unwrap();
    second.arrived().await;
    store.heal();
    second.release();
    let (store, done) = line.go().await;
    assert!(done[0].as_ref().unwrap_err().to_string().contains("503"), "{:?}", done[0]);
    assert_eq!(versions(&done[1..]), [2, 3]);
    assert_eq!(devices(&store).await, [2, 3]);
}

/// Whichever request fails, with or without an effect: an append that says it is committed is there once, one with an
/// error not at all, and one that can't tell has all its rows or none.
#[tokio::test(start_paused = true)]
async fn whichever_request_fails_each_append_knows_its_outcome() {
    for takes_effect in [false, true] {
        let mut failed = 0;
        for request in 1.. {
            let mut line = Line::new(opts()).await;
            for device in 1..4 {
                line.append(&[row(device), row(device + 10)], batch_id(&device.to_string())).await;
            }
            let store = line.store.clone();
            store.cut(Some(Cut { request, takes_effect, stays_down: false }));
            let made = store.requests();
            let (_, done) = line.go().await;
            crate::flush().await;
            let all = store.requests() - made;
            store.cut(None);

            let there = devices(&store).await;
            for (device, done) in (1..4).zip(&done) {
                let rows = [device, device + 10].map(|d| there.iter().filter(|&&there| there == d).count());
                match done {
                    Ok(_) => assert_eq!(rows, [1, 1], "request {request}"),
                    Err(Error::CommitUnknown(_)) => assert!(rows == [1, 1] || rows == [0, 0], "request {request}"),
                    Err(e) => assert_eq!(rows, [0, 0], "request {request}: {e}"),
                }
            }
            failed += usize::from(versions_differ(&done));
            if request > all {
                break;
            }
        }
        assert!(takes_effect || failed > 0, "no failure made them go on alone");
    }
}

/// An append that has to go on alone is still before those that came after it, whichever request fails: of batches with
/// numbers, the later one would make it a duplicate, and of two rows with the same key, the wrong one would count.
#[tokio::test(start_paused = true)]
async fn an_append_that_is_sent_back_keeps_its_place() {
    let on_day = |day: i64, device, value| [(T0 + day * 86_400_000_000, device, value)];
    for numbers in [true, false] {
        let mut sent_back = 0;
        for request in 1.. {
            let mut line = Line::new(TableOptions { ingest_time: Some(false), ..opts() }).await;
            line.append(&on_day(1, 8, 0.0), no_maintenance()).await;
            line.append(&on_day(2, 9, 0.0), no_maintenance()).await;
            // The commit takes the first of these, too. The second doesn't fit, and waits.
            for number in [1, 2] {
                let options = if numbers { numbered("input", number) } else { no_maintenance() };
                line.append(&on_day(0, 1, if number == 1 { 1.0 } else { 2.0 }), options).await;
            }
            line.append(&on_day(3, 10, 0.0), no_maintenance()).await;
            let store = line.store.clone();
            store.cut(Some(Cut { request, takes_effect: false, stays_down: false }));
            let (_, done) = line.go().await;
            crate::flush().await;
            let all = store.requests();
            store.cut(None);

            let committed: Vec<_> = done.iter().flatten().map(|(_, result)| &result.commit).collect();
            assert!(committed.iter().all(|commit| !commit.duplicate), "request {request}: {done:?}");
            assert!(committed.is_sorted_by_key(|commit| commit.version), "request {request}: {committed:?}");
            if done[3].is_ok() {
                assert_eq!(value(&store, T0).await, [2.0; 2], "request {request}");
            }
            if request > all {
                assert_eq!(versions(&done), [2, 2, 2, 3, 3], "without a failure");
                break;
            }
            sent_back += usize::from(done[..3].iter().all(Result::is_ok) && versions(&done[..3]) != [2; 3]);
        }
        assert!(sent_back > 0, "no failure made them go on alone");
    }
}

fn versions_differ(done: &[Result<(Table, AppendResult)>]) -> bool {
    let mut versions: Vec<_> = done.iter().flatten().map(|(_, result)| result.commit.version).collect();
    versions.dedup();
    versions.len() > 1
}

/// An append whose caller gives up isn't committed, whether it waits or is part of a commit, until the metadata is on
/// its way. Neither does the commit of the others end with it, also not with the caller of the append that began it.
#[tokio::test]
async fn a_caller_that_gives_up() {
    for (at, there) in [("/snap-", vec![4]), ("v2.metadata.json", vec![1, 3, 4])] {
        let mut line = Line::new(opts()).await;
        for device in 1..5 {
            line.row(device, no_maintenance()).await;
        }
        give_up(line.appends.remove(1)).await;
        let mut held = line.store.hold(Op::Put, at);
        line.turn = None;
        held.arrived().await;
        give_up(line.appends.remove(0)).await;
        give_up(line.appends.remove(0)).await;
        held.release();
        let (store, done) = line.go().await;
        assert_eq!(versions(&done), [2]);
        assert_eq!(devices(&store).await, there);
        let table = newest(&store).await;
        let summary = &table.metadata().current_snapshot().unwrap().summary().additional_properties;
        assert_eq!(summary.get(APPENDS).map(String::as_str), (there.len() > 1).then_some("3"));
        // The files of the attempt with those who left are gone.
        let files = store.paths().await;
        let left = ["snap-", "-m.avro", "lvi-"].map(|part| files.iter().filter(|path| path.contains(part)).count());
        assert_eq!(left, [1; 3], "{files:?}");
    }
}

/// A batch that is sent again after its caller gave up isn't taken for one that waits twice.
#[tokio::test]
async fn a_batch_whose_caller_gave_up_can_be_sent_again() {
    let mut line = Line::new(opts()).await;
    line.row(1, no_maintenance()).await;
    line.row(2, batch_id("a")).await;
    give_up(line.appends.pop().unwrap()).await;
    line.row(2, batch_id("a")).await;
    let (store, done) = line.go().await;
    assert_eq!(versions(&done), [2, 2]);
    assert_eq!(devices(&store).await, [1, 2]);
}

async fn give_up(append: Appending) {
    append.abort();
    assert!(append.await.unwrap_err().is_cancelled());
}

/// Appends a row of `device` on a runtime of its own, which stops once so many appends wait.
fn append_and_stop(table: &Table, device: i32, waiting: usize) -> (Runtime, Appending) {
    let table = table.clone();
    let stopped = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let own = table.clone();
        let options = batch_id(&device.to_string());
        let append = runtime.spawn(async move { own.append(&[batch(&[row(device)])], options).await });
        runtime.block_on(ready(&table, waiting));
        (runtime, append)
    });
    stopped.join().unwrap()
}

/// The first of three appends is on a runtime that stops during the commit of all three, at a request that is held.
struct Stopped {
    line: Line,
    runtime: Runtime,
    first: Appending,
    held: crate::testing::Held,
}

impl Stopped {
    /// Stops where the commit writes `at`.
    async fn new(at: &str) -> Self {
        Self::after(at, &[], Duration::ZERO).await
    }

    /// The same, with these batches behind the commit, one in each append, which have waited for some time then.
    async fn after(at: &str, behind: &[&str], waited: Duration) -> Self {
        let mut line = Line::new(opts()).await;
        let (runtime, first) = append_and_stop(&line.table, 1, 1);
        for device in 2..4 {
            let (table, rows) = (line.table.clone(), [batch(&[row(device)])]);
            let options = batch_id(&device.to_string());
            line.appends.push(tokio::spawn(async move { table.append(&rows, options).await }));
            line.ready(line.appends.len() + 1).await;
        }
        for (id, device) in behind.iter().zip(4..) {
            line.row(device, batch_id(id)).await;
        }
        tokio::time::sleep(waited).await;
        let mut held = line.store.hold(Op::Put, at);
        line.turn = None;
        let (runtime, held) = thread::spawn(move || {
            runtime.block_on(held.arrived());
            (runtime, held)
        })
        .join()
        .unwrap();
        Self { line, runtime, first, held }
    }

    /// Lets the runtime of the first append go on, until that append has its answer.
    fn goes_on(runtime: Runtime, first: Appending) -> Result<(Table, AppendResult)> {
        thread::spawn(move || runtime.block_on(first).unwrap()).join().unwrap()
    }
}

/// If the runtime that has the commit stands still before the metadata is on its way, the others go on without it. When
/// it runs again, it commits its own append alone.
#[tokio::test(start_paused = true)]
async fn the_others_leave_a_commit_that_stands_still() {
    let Stopped { line, runtime, first, held } = Stopped::new("/snap-").await;
    let started = Instant::now();
    let (store, done) = line.go().await;
    assert_eq!(versions(&done), [2, 3]);
    assert!(started.elapsed() <= 2 * STUCK_AFTER, "{:?}", started.elapsed());

    held.release();
    let (_, late) = Stopped::goes_on(runtime, first).unwrap();
    assert_eq!((late.commit.version, late.commit.attempts), (4, 2));
    assert_eq!(devices(&store).await, [1, 2, 3]);
}

/// An append that was committed with others needs no turn any more, so those behind don't wait for its runtime.
#[tokio::test(start_paused = true)]
async fn the_next_does_not_wait_for_those_that_are_committed() {
    let mut line = Line::new(opts()).await;
    line.row(1, batch_id("1")).await;
    let (runtime, stopped) = append_and_stop(&line.table, 2, 2);
    // The batch is in the commit already, so this one waits behind it.
    let (table, rows) = (line.table.clone(), [batch(&[row(3)])]);
    line.appends.push(tokio::spawn(async move { table.append(&rows, batch_id("1")).await }));
    line.ready(3).await;
    let started = Instant::now();
    let (store, done) = line.go().await;
    assert!(started.elapsed() < STUCK_AFTER, "{:?}", started.elapsed());
    assert!(done[1].as_ref().unwrap().1.commit.duplicate);
    assert_eq!(Stopped::goes_on(runtime, stopped).unwrap().1.commit.version, 2);
    assert_eq!(devices(&store).await, [1, 2]);
}

/// A commit whose turn has gone to another one takes nobody along who waits behind that.
#[tokio::test(start_paused = true)]
async fn without_the_turn_a_commit_takes_nobody_along() {
    let mut line = Line::new(opts()).await;
    line.row(1, no_maintenance()).await;
    let turn = line.turn.take().unwrap();
    let mut held = line.store.hold(Op::Put, "/snap-");
    held.arrived().await;
    let (table, rows) = (line.table.clone(), [batch(&[row(2)])]);
    line.appends.push(tokio::spawn(async move { table.append(&rows, no_maintenance()).await }));
    line.ready(1).await;
    assert!(turn.those_behind(|_| true).is_empty());
    held.release();
    let (store, done) = line.go().await;
    assert_eq!(versions(&done), [2, 3]);
    assert_eq!(devices(&store).await, [1, 2]);
}

/// Those that leave are still before an append that came after them, however long each has waited. It has a batch of
/// theirs, so it doesn't go with them, and finds that the table has it.
#[tokio::test(start_paused = true)]
async fn those_that_leave_keep_their_places() {
    for ended in [false, true] {
        for waited in [0, 1_000, 2_500, 4_000, 4_900].map(Duration::from_millis) {
            for id in ["2", "3"] {
                let Stopped { line, runtime, first, held } = Stopped::after("/snap-", &[id, "x"], waited).await;
                let mut stands_still = Some(runtime);
                if ended {
                    stands_still.take().unwrap().shutdown_background();
                }
                let (store, done) = line.go().await;
                let duplicates: Vec<_> = done.iter().map(|d| d.as_ref().unwrap().1.commit.duplicate).collect();
                assert_eq!(duplicates, [false, false, true, false], "{ended} {waited:?} {id}");
                assert!(versions(&done).is_sorted(), "{ended} {waited:?} {id}: {:?}", versions(&done));
                assert_eq!(devices(&store).await, [2, 3, 5]);
                drop((held, first));
                stands_still.into_iter().for_each(Runtime::shutdown_background);
            }
        }
    }
}

/// The same with a commit that moves until shortly before it loses its turn, which is after 10 seconds here: those behind
/// have waited since before it had the turn. The turn comes to one after the other then, before each has seen for 5 seconds
/// that the commit stands still.
#[tokio::test(start_paused = true)]
async fn those_that_leave_a_commit_that_moved_keep_their_places() {
    let Stopped { line, mut runtime, first, held } = Stopped::after("/snap-", &["3", "x"], Duration::ZERO).await;
    for wait in [3, 5].map(Duration::from_secs) {
        tokio::time::sleep(wait).await;
        let moves = thread::spawn(move || {
            runtime.block_on(async { tokio::time::sleep(BEAT + BEAT / 5).await });
            runtime
        });
        runtime = moves.join().unwrap();
    }
    let (store, done) = line.go().await;
    let duplicates: Vec<_> = done.iter().map(|d| d.as_ref().unwrap().1.commit.duplicate).collect();
    assert_eq!(duplicates, [false, false, true, false]);
    assert!(versions(&done).is_sorted(), "{:?}", versions(&done));
    assert_eq!(devices(&store).await, [2, 3, 5]);
    drop((held, first));
    runtime.shutdown_background();
}

/// If it stands still while the metadata is on its way, the others can't know what becomes of it, and hear that. When it
/// runs again, all are committed, and a batch sent once more is known.
#[tokio::test(start_paused = true)]
async fn the_others_hear_that_their_outcome_is_unknown() {
    let Stopped { line, runtime, first, held } = Stopped::new("v2.metadata.json").await;
    let started = Instant::now();
    let (store, done) = line.go().await;
    for done in &done {
        assert!(matches!(done, Err(Error::CommitUnknown(why)) if why.starts_with("iot.r: another append")), "{done:?}");
    }
    assert_eq!(started.elapsed(), STUCK_AFTER * GIVE_UP_AFTER);

    held.release();
    assert_eq!(Stopped::goes_on(runtime, first).unwrap().1.commit.version, 2);
    let again = newest(&store).await.append(&[batch(&[row(2)])], batch_id("2")).await.unwrap();
    assert!(again.1.commit.duplicate);
    assert_eq!(devices(&store).await, [1, 2, 3]);
}

/// Those who heard that don't wait any more. If the attempt loses in the end, it wasn't in the table, and the next one is
/// without them: they may have been sent again since.
#[tokio::test(start_paused = true)]
async fn who_heard_that_the_outcome_is_unknown_is_not_part_of_the_next_attempt() {
    let Stopped { line, runtime, first, held } = Stopped::new("v2.metadata.json").await;
    let (store, done) = line.go().await;
    assert!(done.iter().all(|done| matches!(done, Err(Error::CommitUnknown(_)))), "{done:?}");
    let other = reopen(&store).table("iot.r").await.unwrap();
    assert_eq!(other.append(&[batch(&[row(4)])], no_maintenance()).await.unwrap().0.version(), 2);
    held.release();
    assert_eq!(Stopped::goes_on(runtime, first).unwrap().1.commit.version, 3);
    assert_eq!(devices(&store).await, [1, 4]);
}

/// The same if the runtime ends, which the others notice at once.
#[tokio::test(start_paused = true)]
async fn the_runtime_with_the_commit_ends() {
    for (at, unknown) in [("/snap-", false), ("v2.metadata.json", true)] {
        let Stopped { line, runtime, first, held } = Stopped::new(at).await;
        let started = Instant::now();
        runtime.shutdown_background();
        assert!(first.await.unwrap_err().is_cancelled());
        drop(held);
        let (store, done) = line.go().await;
        assert_eq!(started.elapsed(), Duration::ZERO);
        if unknown {
            assert!(done.iter().all(|done| matches!(done, Err(Error::CommitUnknown(_)))), "{done:?}");
            assert_eq!(devices(&store).await, [0; 0], "the request never got to the store");
        } else {
            assert_eq!(versions(&done), [2, 3]);
            assert_eq!(devices(&store).await, [2, 3]);
        }
    }
}

/// With `timelake_background_writes=off`, none of them returns before the version hint and the head are written.
#[tokio::test]
async fn each_waits_for_the_hint_and_the_head() {
    for at in ["version-hint", "timelake-head"] {
        let (_, store) = faulty_lake();
        let storage = Storage::from_store(store.clone(), "memory://test").without_background_writes();
        let lake = Lake::with_storage(storage, "memory://test/each-waits");
        let mut line = Line::of(lake.create_table("iot.r", &schema(), opts()).await.unwrap(), store).await;
        for device in 1..4 {
            line.row(device, no_maintenance()).await;
        }
        let mut held = line.store.hold(Op::Put, at);
        line.turn = None;
        held.arrived().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(line.appends.iter().all(|append| !append.is_finished()), "{at}");
        held.release();
        let (_, done) = line.go().await;
        assert_eq!(versions(&done), [2; 3]);
        let table = &done[2].as_ref().unwrap().0;
        assert_eq!(lake.storage().read(&hint_uri(table.location())).await.unwrap().as_ref(), b"2");
        assert_eq!(crate::head::stored_version(table).await.unwrap(), Some(2));
    }
}

/// A commit that is slow, but goes on, keeps its appends: they wait for it as they would for a commit of their own. One
/// that comes later waits once until that is clear, and not once for each of them.
#[tokio::test(start_paused = true)]
async fn the_others_stay_with_a_commit_that_is_slow() {
    for at in ["/snap-", "v2.metadata.json"] {
        // Whether another append comes after them, which takes the turn from the slow commit.
        for overtaken in [false, true] {
            let mut line = Line::new(opts()).await;
            for device in 1..4 {
                line.row(device, no_maintenance()).await;
            }
            let mut held = line.store.hold(Op::Put, at);
            line.turn = None;
            held.arrived().await;
            if overtaken {
                let (table, began) = (line.table.clone(), Instant::now());
                line.appends.push(tokio::spawn(async move {
                    let done = table.append(&[batch(&[row(4)])], no_maintenance()).await;
                    assert_eq!(began.elapsed().as_secs(), (STUCK_AFTER + 2 * BEAT).as_secs());
                    done
                }));
            }
            let release = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(50)).await;
                held.release();
            });
            let (store, done) = line.go().await;
            release.await.unwrap();
            assert_eq!(versions(&done), if overtaken { vec![3, 3, 3, 2] } else { vec![2; 3] }, "{at}");
            let rows = if overtaken { 1..5 } else { 1..4 };
            assert_eq!(devices(&store).await, rows.collect::<Vec<_>>());
        }
    }
}

/// Another append that overtakes a slow commit is in the table before the appends of that one, whether that one succeeds
/// or fails and they go on alone. A batch that both have is there once.
#[tokio::test(start_paused = true)]
async fn a_slow_commit_that_was_overtaken() {
    for fails in [false, true] {
        let mut line = Line::new(opts()).await;
        for device in 1..4 {
            line.row(device, batch_id(&device.to_string())).await;
        }
        let mut held = line.store.hold(Op::Put, "/snap-");
        line.turn = None;
        let (_, path) = held.arrived().await;
        if fails {
            line.store.fail(Op::Put, &path);
        }
        let (table, began) = (line.table.clone(), Instant::now());
        let (_, later) = table.append(&[batch(&[row(4)])], batch_id("2")).await.unwrap();
        assert_eq!((later.commit.version, began.elapsed().as_secs()), (2, (STUCK_AFTER + 2 * BEAT).as_secs()));
        held.release();
        let (store, done) = line.go().await;
        let commits: Vec<_> = done.iter().map(|done| &done.as_ref().unwrap().1.commit).collect();
        assert_eq!(commits.iter().map(|commit| commit.duplicate).collect::<Vec<_>>(), [false, true, false], "{fails}");
        assert!(commits[0].version > 2 && commits[2].version > 2, "{fails} {commits:?}");
        assert_eq!(devices(&store).await, [1, 3, 4], "{fails}");
    }
}

/// The turn comes to an append whose commit another one has found slow. If that commit stands still from then on, the
/// append still finds out, by its own look at the commit.
#[tokio::test(start_paused = true)]
async fn a_slow_commit_that_stops_for_good() {
    for (sent, most) in [(false, STUCK_AFTER), (true, STUCK_AFTER * GIVE_UP_AFTER)] {
        for moved in [0, 1_000, 4_999].map(Duration::from_millis) {
            let (lake, _store) = faulty_lake();
            let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            let turn = lake.commit_queues().turn_of(&table);
            let joint = Arc::new(Joint { is_slow: true.into(), ..Joint::default() });
            joint.state().sent = sent;
            let (_task, answer) = oneshot::channel();
            let mut seat = Seat { joint: joint.clone(), number: 0, answer, place: Some(turn.next_place()) };
            let waits = tokio::spawn(async move { seat.answer().await });
            tokio::time::sleep(moved).await;
            joint.beats.fetch_add(1, Ordering::Relaxed);
            let stopped = Instant::now();
            drop(turn);
            let answer = waits.await.unwrap();
            assert!(matches!((sent, &answer), (true, Answer::Unknown(_)) | (false, Answer::Alone)), "{answer:?}");
            assert!(stopped.elapsed() <= most + STUCK_AFTER, "{sent} {moved:?}: {:?}", stopped.elapsed());
        }
    }
}

/// Another process commits first, with one of the batches. The others go on from its version, with a new file for their
/// batch ids.
#[tokio::test]
async fn a_commit_that_lost_a_race_goes_on_without_a_known_batch() {
    let mut line = Line::new(opts()).await;
    for device in 1..4 {
        line.row(device, batch_id(&device.to_string())).await;
    }
    let mut held = line.store.hold(Op::Put, "v2.metadata.json");
    line.turn = None;
    held.arrived().await;
    let other = reopen(&line.store).table("iot.r").await.unwrap();
    assert_eq!(other.append(&[batch(&[row(2)])], batch_id("2")).await.unwrap().0.version(), 2);
    held.release();
    let (store, done) = line.go().await;
    let results: Vec<_> = done.iter().map(|done| &done.as_ref().unwrap().1.commit).collect();
    assert_eq!(results.iter().map(|c| c.duplicate).collect::<Vec<_>>(), [false, true, false]);
    assert_eq!([results[0], results[2]].map(|c| (c.version, c.attempts)), [(3, 2), (3, 2)]);
    assert_eq!(devices(&store).await, [1, 2, 3]);
    let table = newest(&store).await;
    assert_eq!(table.metadata().current_snapshot().unwrap().summary().additional_properties[APPENDS], "2");
    let files = store.paths().await;
    let left = ["batch-ids", "snap-"].map(|part| files.iter().filter(|path| path.contains(part)).count());
    assert_eq!(left, [1, 2], "{files:?}");
}

/// Another program changes the table to one that this version of Timelake must not write to: while the appends wait, or
/// so that their commit loses the race. Each gets that error, as if it were alone, and nothing is written.
#[tokio::test]
async fn a_table_that_cannot_be_written_any_more() {
    let newer_format = |metadata: &mut Value| metadata["properties"][property::FORMAT_VERSION] = json!("99");
    let other_partitions = |metadata: &mut Value| {
        let field = json!({"source-id": 2, "field-id": 1001, "name": "device", "transform": "identity"});
        metadata["partition-specs"].as_array_mut().unwrap().push(json!({"spec-id": 1, "fields": [field]}));
        metadata["default-spec-id"] = json!(1);
        metadata["last-partition-id"] = json!(1001);
    };
    for (says, newer) in [("upgrade Timelake", true), ("it is partitioned by", false)] {
        let change = |metadata: &mut Value| if newer { newer_format(metadata) } else { other_partitions(metadata) };
        for race in [false, true] {
            let mut line = Line::new(opts()).await;
            for device in 1..4 {
                line.row(device, batch_ids(&[&format!("{device} a"), &format!("{device} b")])).await;
            }
            let mut held = line.store.hold(Op::Put, "v2.metadata.json");
            if race {
                line.turn = None;
                held.arrived().await;
                change_metadata(&line.table, change).await;
                held.release();
            } else {
                drop(held);
                change_metadata(&line.table, change).await;
                // This process sees it, so the commit begins there. Before 1.0, a newer format can't be read either.
                let seen = line.table.lake().table("iot.r").await.map(|table| table.version());
                assert_eq!(seen.is_ok(), !newer, "{seen:?}");
            }
            let (store, done) = line.go().await;
            for done in &done {
                assert!(matches!(done, Err(Error::Invalid(why)) if why.contains(says)), "{says}, {race}: {done:?}");
            }
            let written = |path: &String| [".parquet", ".avro", "batch-ids"].iter().any(|part| path.contains(part));
            crate::flush().await;
            let files = store.paths().await;
            assert!(!files.iter().any(|path| written(path) || path.contains("v3.")), "{says}, {race}: {files:?}");
        }
    }
}

/// Another program adds a column, while the appends wait, or so that their commit loses the race. They still go into one
/// commit, and the last-value index has the new column, empty in their rows.
#[tokio::test]
async fn a_column_that_another_program_adds() {
    let add = |fields: &mut Vec<Value>| {
        fields.push(json!({"id": 100, "name": "note", "required": false, "type": "string"}));
    };
    for race in [false, true] {
        let mut line = Line::new(opts()).await;
        for device in 1..4 {
            line.row(device, no_maintenance()).await;
        }
        let mut held = line.store.hold(Op::Put, "v2.metadata.json");
        if race {
            line.turn = None;
            held.arrived().await;
            change_fields(&line.table, add).await;
            held.release();
        } else {
            drop(held);
            change_fields(&line.table, add).await;
            line.table.lake().table("iot.r").await.unwrap();
        }
        let (store, done) = line.go().await;
        assert_eq!(versions(&done), [3; 3], "{race}");
        assert_eq!(devices(&store).await, [1, 2, 3], "{race}");
        let table = newest(&store).await;
        assert!(table.schema().column_with_name("note").is_some(), "{race}");
        let index = lvi::read(&table, &table.last_value_index().unwrap()).await.unwrap();
        assert_eq!((index.num_rows(), index["note"].null_count()), (3, 3), "{race}");
    }
}

/// After a lost race nothing of the commit is in the table. So a caller can give up until the next metadata is on its way.
#[tokio::test]
async fn a_caller_can_give_up_after_a_lost_race() {
    let mut line = Line::new(opts()).await;
    for device in 1..4 {
        line.row(device, no_maintenance()).await;
    }
    let mut held = line.store.hold(Op::Put, "v2.metadata.json");
    line.turn = None;
    held.arrived().await;
    let other = reopen(&line.store).table("iot.r").await.unwrap();
    assert_eq!(other.append(&[batch(&[row(4)])], no_maintenance()).await.unwrap().0.version(), 2);
    crate::flush().await;
    let mut again = line.store.hold(Op::Put, "/snap-");
    held.release();
    again.arrived().await;
    give_up(line.appends.remove(1)).await;
    again.release();
    let (store, done) = line.go().await;
    assert_eq!(versions(&done), [3, 3]);
    assert_eq!(devices(&store).await, [1, 3, 4]);
}

/// A caller that gives up while the metadata is on its way may have its rows in the table. But if that attempt loses, they
/// aren't there, and the next one is without them.
#[tokio::test]
async fn a_caller_that_gives_up_is_not_part_of_the_next_attempt() {
    for who in 0..3 {
        let mut line = Line::new(opts()).await;
        for device in 1..4 {
            line.row(device, no_maintenance()).await;
        }
        let mut held = line.store.hold(Op::Put, "v2.metadata.json");
        line.turn = None;
        held.arrived().await;
        let other = reopen(&line.store).table("iot.r").await.unwrap();
        assert_eq!(other.append(&[batch(&[row(4)])], no_maintenance()).await.unwrap().0.version(), 2);
        give_up(line.appends.remove(who)).await;
        held.release();
        let (store, done) = line.go().await;
        assert_eq!(versions(&done), [3, 3]);
        let mut there = vec![1, 2, 3, 4];
        there.remove(who);
        assert_eq!(devices(&store).await, there);
        assert_eq!(newest(&store).await.version(), 3);
    }
}

/// Each append has its own time for attempts. One whose time is up gets its error, and the others try on.
#[tokio::test(start_paused = true)]
async fn an_append_whose_time_is_up_leaves_the_others() {
    let mut options = opts();
    options.properties.insert(property::COMMIT_TIMEOUT.into(), "4s".into());
    let mut line = Line::new(options).await;
    let later = line.table.set_properties(&[(property::COMMIT_TIMEOUT, Some("1m"))]).await.unwrap();
    crate::flush().await;
    line.row(1, no_maintenance()).await;
    line.table = later;
    line.row(2, no_maintenance()).await;
    line.row(3, no_maintenance()).await;
    line.store.fail(Op::LoseCreate, ".metadata.json");
    let (store, started) = (line.store.clone(), Instant::now());
    let heal = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(12)).await;
        store.heal();
    });
    let (store, done) = line.go().await;
    heal.await.unwrap();
    let why = done[0].as_ref().unwrap_err().to_string();
    assert!(why.contains("nothing was committed") && why.contains("commit-timeout"), "{why}");
    // The store let another writer win each time.
    let others = versions(&done[1..]);
    assert!(others[0] > 10 && others[0] == others[1], "{others:?}");
    assert!(started.elapsed() < Duration::from_secs(30), "{:?}", started.elapsed());
    assert_eq!(devices(&store).await, [2, 3]);
    assert_eq!(data_files(&store).await, 2);
}

/// One append of a commit does the maintenance that it made due, for all of them: the last one that does any and whose
/// caller still waits. The others report none.
#[tokio::test]
async fn one_append_does_the_maintenance() {
    for by in ["one-append", "every-append"] {
        let mut options = opts();
        options.properties.insert(property::COMPACT_MIN_FILES.into(), "3".into());
        options.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.into());
        let mut line = Line::new(options).await;
        for device in 1..4 {
            line.row(device, AppendOptions::default()).await;
        }
        line.row(4, no_maintenance()).await;
        line.row(5, AppendOptions::default()).await;
        let mut held = line.store.hold(Op::Put, "v2.metadata.json");
        line.turn = None;
        held.arrived().await;
        give_up(line.appends.pop().unwrap()).await;
        held.release();
        let (store, done) = line.go().await;
        let mut merged = vec![];
        for (table, result) in done.into_iter().map(Result::unwrap) {
            assert_eq!(result.commit.version, 2);
            let report = result.maintenance.map(Result::unwrap);
            assert_eq!(result.appended.is_empty(), report.is_none());
            merged.push((table.version(), report.map(|report| report.files_rewritten)));
        }
        assert_eq!(merged, [(2, None), (2, None), (3, Some(5)), (2, None)], "{by}");
        assert_eq!(devices(&store).await, [1, 2, 3, 4, 5]);
    }
}

/// The caller of the append that does the maintenance gives up in the middle of it. The commit is there, nobody reports
/// maintenance, and a later append does it: the next one, or, if only one append does it, the one that takes over.
#[tokio::test]
async fn a_caller_that_gives_up_leaves_the_maintenance_to_later_appends() {
    for (by, takes_over_after) in [("every-append", 1), ("one-append", 17)] {
        let mut options = opts();
        options.properties.insert(property::COMPACT_MIN_FILES.into(), "2".into());
        options.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.into());
        let mut line = Line::new(options).await;
        line.row(1, AppendOptions::default()).await;
        line.row(2, AppendOptions::default()).await;
        let mut merge = line.store.hold(Op::Put, "/data/");
        line.turn = None;
        merge.arrived().await;
        give_up(line.appends.pop().unwrap()).await;
        let (store, done) = line.go().await;
        let (mut table, first) = done.into_iter().next().unwrap().unwrap();
        assert_eq!((first.commit.version, first.maintenance.is_none()), (2, true));
        assert_eq!(newest(&store).await.version(), 2);
        let files = async |table: &Table| -> HashSet<String> {
            table.files().await.unwrap().iter().map(|f| f.data_file.file_path().into()).collect()
        };
        let (left, mut appends) = (files(&table).await, 0);
        while left.is_subset(&files(&table).await) {
            appends += 1;
            assert!(appends <= takes_over_after, "{by}: nobody merges the files");
            table = table.append(&[batch(&[row(2 + appends)])], AppendOptions::default()).await.unwrap().0;
        }
        crate::flush().await;
        assert_eq!(devices(&store).await, (1..=2 + appends).collect::<Vec<_>>());
    }
}

/// If the file of the last-value index was deleted, the commit goes on without one, and each append hears that.
#[tokio::test]
async fn each_append_hears_that_the_index_was_deleted() {
    let (lake, store) = faulty_lake();
    let table = table_with(&lake, opts(), 0..1).await;
    crate::flush().await;
    for uri in [table.last_value_index().unwrap(), head_uri(table.location())] {
        table.lake().storage().delete(&uri).await.unwrap();
    }
    let mut line = Line::of(reopen(&store).table("iot.r").await.unwrap(), store).await;
    line.row(1, no_maintenance()).await;
    line.row(2, no_maintenance()).await;
    let (store, done) = line.go().await;
    let done: Vec<_> = done.into_iter().map(Result::unwrap).collect();
    let told: Vec<_> = done.iter().map(|(_, result)| (result.commit.version, result.commit.index_deleted)).collect();
    assert_eq!(told, [(3, true), (3, true)]);
    assert!(done[0].0.last_value_index().is_none());
    assert_eq!(devices(&store).await, [0, 1, 2]);
}

/// The append that is to do the maintenance can leave it to a later call, as one alone can. It is for the partitions that
/// any of them wrote to, and the commit says so to other writers.
#[tokio::test]
async fn the_maintenance_can_be_left_to_later() {
    for (by, says) in [("one-append", [Some("all"), Some("1767312000000000")]), ("every-append", [None, None])] {
        the_last_append_maintains_the_partitions_of_all(by, says).await;
    }
}

async fn the_last_append_maintains_the_partitions_of_all(by: &str, says: [Option<&str>; 2]) {
    let mut options = opts();
    options.properties.insert(property::COMPACT_MIN_FILES.into(), "2".into());
    options.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.into());
    let mut line = Line::new(options).await;
    let later = || AppendOptions { maintain_later: true, ..AppendOptions::default() };
    let next_day = |device: i32| (T0 + 86_400_000_000, device, f64::from(device));
    line.append(&[row(1), next_day(1)], later()).await;
    line.append(&[next_day(2)], no_maintenance()).await;
    line.row(3, later()).await;
    let (_store, done) = line.go().await;
    let done: Vec<_> = done.into_iter().map(Result::unwrap).collect();
    assert!(done[0].1.appended.is_empty() && done[1].1.appended.is_empty());
    let snapshot = &done[2].0.metadata().current_snapshot().unwrap().summary().additional_properties;
    assert_eq!([summary::MAINTAINS, summary::NEWEST_TIME].map(|name| snapshot.get(name).map(String::as_str)), says);
    let (table, report) = done[2].0.maintain_after(&done[2].1.appended).await.unwrap();
    assert_eq!((report.files_rewritten, table.files().await.unwrap().len()), (4, 2));
}

/// The value of device 1's row at `time`, its newest, by a scan and from the last-value index.
async fn value(store: &Arc<FaultyStore>, time: i64) -> [f64; 2] {
    let table = newest(store).await;
    let index = lvi::read(&table, &table.last_value_index().unwrap()).await.unwrap();
    let of_one = index.column_by_name("device").unwrap().as_primitive::<arrow::datatypes::Int32Type>();
    let i = of_one.values().iter().position(|&device| device == 1).unwrap();
    let indexed = index.column_by_name("value").unwrap().as_primitive::<Float64Type>().value(i);
    let sql = format!("SELECT value FROM iot.r WHERE device = 1 AND time = to_timestamp_micros({time})");
    let rows = Session::new(reopen(store)).sql(&sql).await.unwrap().collect().await.unwrap();
    let rows: Vec<f64> =
        rows.iter().flat_map(|b| b.column(0).as_primitive::<Float64Type>().values().to_vec()).collect();
    assert_eq!(rows.len(), 1);
    [rows[0], indexed]
}

/// Two appends have the same row. The one inserted later counts, for a scan, in the last-value index, and after a
/// compaction. If no insertion time says which that is, each has a commit of its own, unless they wrote to different days.
#[tokio::test]
async fn appends_with_the_same_row_leave_one_value() {
    // The insertion times that the two bring, whether the second one is of the next day, and the versions.
    for (inserted, next_day, expected) in [
        (Some([None, None]), false, [2, 2]),
        (Some([None, Some(T0)]), false, [2, 2]),
        (Some([Some(T0 + 1), Some(T0)]), false, [2, 2]),
        (Some([Some(T0), Some(T0)]), false, [2, 3]),
        (Some([Some(T0), Some(T0)]), true, [2, 2]),
        (None, false, [2, 3]),
        (None, true, [2, 2]),
    ] {
        let mut line = Line::new(TableOptions { ingest_time: Some(inserted.is_some()), ..opts() }).await;
        let times = [T0, if next_day { T0 + 86_400_000_000 } else { T0 }];
        let brings = inserted.unwrap_or_default();
        for i in 0..2 {
            let rows = batch(&[(times[i], 1, [7.0, 8.0][i])]);
            let rows = brings[i].map_or(rows.clone(), |time| with_ingest_time(&rows, "_ingest_ts", time).unwrap());
            line.batch(rows, no_maintenance()).await;
        }
        let (store, done) = line.go().await;
        assert_eq!(versions(&done), expected, "{inserted:?} {next_day}");
        // An insertion time that was brought is from long ago, compared with that of the append.
        let first_counts = !next_day && brings[1].is_some() && brings[0] != brings[1];
        let counts = if first_counts { 7.0 } else { 8.0 };
        assert_eq!(value(&store, times[1]).await, [counts; 2]);
        newest(&store).await.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(value(&store, times[1]).await, [counts; 2]);
    }
}

/// A table without an insertion time gets one commit for appends to different days. One without a time column has no rows
/// that replace others, so all of its appends go together.
#[tokio::test]
async fn appends_to_different_days_need_no_insertion_time() {
    let days = [0, 1, 1].map(|day| [(T0 + day * 86_400_000_000, 1, 1.0)]);
    let without = TableOptions { ingest_time: Some(false), ..opts() };
    for (options, expected) in [(without, [2, 2, 3]), (TableOptions::default(), [2, 2, 2])] {
        let mut line = Line::new(options).await;
        for rows in &days {
            line.append(rows, no_maintenance()).await;
        }
        assert_eq!(versions(&line.go().await.1), expected);
    }
}

/// Appends of batches that arrived at different times, as an ingestion makes them, go together.
#[tokio::test]
async fn insertion_times_that_the_rows_brought_are_compared() {
    let of = |device: i32, arrived: &[i64]| {
        let one = |time: &i64| {
            let rows = batch(&[(T0 + time, device, 1.0)]);
            with_ingest_time(&rows, "_ingest_ts", *time).unwrap()
        };
        let batches: Vec<_> = arrived.iter().map(one).collect();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    };
    let mut line = Line::new(opts()).await;
    line.batch(of(1, &[1, 5, 9]), no_maintenance()).await;
    line.batch(of(2, &[2, 6]), no_maintenance()).await;
    line.batch(of(3, &[3, 6]), no_maintenance()).await;
    line.batch(of(4, &[1]), no_maintenance()).await;
    // With 1,000 times each, they are compared. With one more, they aren't.
    line.batch(of(5, &(100..1_100).collect::<Vec<_>>()), no_maintenance()).await;
    line.batch(of(6, &(2_000..3_001).collect::<Vec<_>>()), no_maintenance()).await;
    line.row(7, no_maintenance()).await;
    assert_eq!(versions(&line.go().await.1), [2, 2, 3, 3, 3, 4, 5]);
}

/// How many of `offers` go into one commit.
fn taken(offers: impl IntoIterator<Item = Offer>) -> usize {
    let mut offers = offers.into_iter().map(Arc::new);
    let mut group = Group::new(&offers.next().unwrap());
    1 + offers.take_while(|offer| group.takes(offer)).count()
}

/// A commit has at most 1,000 files and 1,000 batches. An append that is larger goes alone.
#[tokio::test]
async fn a_commit_does_not_get_too_large() {
    let (lake, _store) = faulty_lake();
    let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let file = new_files(&table, &[batch(&[row(1)])], T0, &Uploads::default()).await.remove(0);
    let named = |name: usize| builder_of(&file).file_path(format!("d/{name:09}.parquet")).build().unwrap();
    let with = |i: usize, files: usize, batches: usize| {
        let files = (0..files).map(|n| named(i * 10_000 + n)).collect();
        let batch_ids = (0..batches).map(|n| format!("{i}-{n}").into()).collect();
        let append = Append { files, batch_ids, ..Append::default() };
        let offer = Offer::new(&table, append, Some(Instant::now()));
        offer.set_uploaded();
        offer
    };
    assert_eq!(taken((0..5).map(|i| with(i, 300, 1))), 3);
    assert_eq!(taken((0..5).map(|i| with(i, 1, 250))), 4);
    assert_eq!(taken((0..3).map(|i| with(i, 1_000, 1))), 1);
    assert_eq!(taken((0..3).map(|i| with(i, 1_001, 1_001))), 1);
    let not_uploaded = with(1, 1, 1);
    not_uploaded.uploaded.store(false, Ordering::Release);
    assert_eq!(taken([with(0, 1, 1), not_uploaded]), 1);
    assert_eq!(taken([with(0, 1, 1), Offer { schema: 7, ..with(1, 1, 1) }]), 1);
}

/// `one-by-one` leaves each append its own commit.
#[tokio::test]
async fn one_by_one_makes_a_commit_of_each_append() {
    let (_, store) = faulty_lake();
    let lake = reopen_with_queue(&store, CommitQueue::OneByOne);
    let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let turn = lake.commit_queues().turn_of(&table);
    let appends: Vec<_> = (1..4)
        .map(|device| {
            let table = table.clone();
            tokio::spawn(async move { table.append(&[batch(&[row(device)])], no_maintenance()).await })
        })
        .collect();
    while data_files(&store).await < 3 {
        tokio::task::yield_now().await;
    }
    drop(turn);
    let mut versions = vec![];
    for append in appends {
        versions.push(append.await.unwrap().unwrap().1.commit.version);
    }
    versions.sort_unstable();
    assert_eq!(versions, [2, 3, 4]);
    assert_eq!(devices(&store).await, [1, 2, 3]);
}

/// Two processes with six writers each. Some callers leave, and send the same batch again. Every batch is there once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_batch_is_there_once() {
    let (lake, store) = faulty_lake();
    table_with(&lake, opts(), 0..0).await;
    crate::flush().await;
    store.set_uneven_latency(Duration::from_millis(2));
    let lakes = [reopen(&store), reopen(&store)];
    let writers = (0..12).map(|writer| {
        let lake = lakes[usize::try_from(writer % 2).unwrap()].clone();
        tokio::spawn(async move {
            let mut together = 0;
            for n in 0..10 {
                let device = writer * 100 + n;
                let table = lake.table("iot.r").await.unwrap();
                let append = || async {
                    let options = AppendOptions { batch_id: Some(device.to_string()), ..AppendOptions::default() };
                    table.append(&[batch(&[row(device)])], options).await
                };
                if rand::random_ratio(1, 3) {
                    let _ = timeout(Duration::from_millis(rand::random_range(1..30)), append()).await;
                }
                let (table, done) = append().await.unwrap();
                let snapshot = table.metadata().snapshot_by_id(done.commit.snapshot_id);
                let several = snapshot.is_some_and(|s| s.summary().additional_properties.contains_key(APPENDS));
                together += usize::from(several && !done.commit.duplicate);
            }
            together
        })
    });
    let mut together = 0;
    for writer in writers.collect::<Vec<_>>() {
        together += writer.await.unwrap();
    }
    store.set_latency(Duration::ZERO);
    let all: Vec<_> = (0..12).flat_map(|writer| (0..10).map(move |n| writer * 100 + n)).collect();
    assert_eq!(devices(&store).await, all);
    assert!(together > 20, "{together} appends went into a commit with others");
}

/// A caller that gives up first ends its waiting, and then says that its append leaves. The other way round, the next
/// attempt could begin in between, and take an append that nobody waits for: the seat is held up between the two.
#[test]
fn a_caller_that_gives_up_ends_its_waiting_first() {
    let joint = Arc::new(Joint::default());
    joint.state().sent = true;
    let (answers, answer) = oneshot::channel();
    let seat = Seat { joint: Arc::clone(&joint), number: 0, answer, place: None };
    let held = joint.state();
    let gives_up = thread::spawn(move || drop(seat));
    let started = std::time::Instant::now();
    while !answers.is_closed() && started.elapsed() < Duration::from_secs(10) {
        thread::sleep(Duration::from_millis(1));
    }
    let closed = answers.is_closed();
    drop(held);
    gives_up.join().unwrap();
    assert!(closed, "the append left before its caller stopped waiting");
}

/// What another program does to the rows of a commit of two appends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Overwrites {
    /// It replaces those of the first append.
    One,
    /// It replaces all rows of the table, in a snapshot without a parent.
    All,
}

/// Another program replaces the rows of batch "a", or all rows, after "a" and "b" went into one commit. A rollup has the
/// rows that are there then. Its commit goes on from theirs in the first case, so both batches stay in the table's
/// history: "a" isn't written again, or the rows that were replaced would be back. In the second case, nothing of the
/// history is left, and each of them can be sent again. All that also goes after the snapshots have expired.
#[tokio::test]
async fn a_part_of_the_rows_of_a_joint_commit_is_replaced() {
    let rollup =
        "CREATE MATERIALIZED ROLLUP iot.r_1m AS SELECT time_bucket(INTERVAL '1 minute', time) AS bucket, device,
                  sum(value) AS total FROM iot.r GROUP BY 1, device";
    let totals = async |store: &Arc<FaultyStore>, table: &str, value: &str| {
        let s = Session::new(reopen(store));
        s.sql("SET timelake.rollup_routing = false").await.unwrap();
        let sql = format!("SELECT device, sum({value}) AS total FROM {table} GROUP BY device ORDER BY device");
        crate::testing::answer(&s, &sql).await.unwrap()
    };
    for (overwrites, expired) in
        [(Overwrites::One, false), (Overwrites::One, true), (Overwrites::All, false), (Overwrites::All, true)]
    {
        let case = format!("{overwrites:?}, expired: {expired}");
        let mut options = opts();
        options
            .properties
            .extend([(property::SNAPSHOT_RETENTION.into(), "0s".into()), (property::MIN_SNAPSHOTS.into(), "1".into())]);
        let mut line = Line::new(options).await;
        line.row(1, batch_id("a")).await;
        line.row(2, batch_id("b")).await;
        let (store, done) = line.go().await;
        assert_eq!(versions(&done), [2, 2], "{case}");
        crate::testing::answer(&Session::new(reopen(&store)), rollup).await.unwrap();

        let table = newest(&store).await;
        let mut removed = table.files().await.unwrap().to_vec();
        assert_eq!(removed.len(), 2, "{case}: each append has its own file");
        if overwrites == Overwrites::One {
            let first = done[0].as_ref().unwrap().1.commit.snapshot_id;
            assert_eq!(done[1].as_ref().unwrap().1.commit.snapshot_id, first, "{case}");
            let time = table.time_field_id().unwrap();
            removed.retain(|f| f.time_bounds(time).0 == Some(T0 + 1));
        }
        let uploads = Uploads::default();
        let (added, _) = table.write_files(&[batch(&[(T0 + 60_000_000, 1, 7.0)])], &uploads).await.unwrap();
        let change = Change::Overwrite { removed, added, latest: None };
        let (table, _) = super::super::commit(&table, change, HashMap::new(), uploads).await.unwrap();
        change_metadata(&table, |metadata| {
            let current = metadata["current-snapshot-id"].clone();
            let snapshots = metadata["snapshots"].as_array_mut().unwrap();
            let newest = snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap();
            newest["summary"].as_object_mut().unwrap().retain(|key, _| !key.starts_with("timelake."));
            if overwrites == Overwrites::All {
                newest.as_object_mut().unwrap().remove("parent-snapshot-id");
            }
        })
        .await;
        let there =
            if overwrites == Overwrites::One { [("1", "7.0"), ("2", "2.0")].to_vec() } else { vec![("1", "7.0")] };
        let check = async |when: &str| {
            for (table, value) in [("iot.r", "value"), ("iot.r_1m", "total")] {
                if when == "refreshed" || table == "iot.r" {
                    let answer = totals(&store, table, value).await;
                    let rows: Vec<_> =
                        answer.lines().filter(|l| l.starts_with("| ") && !l.contains("device")).collect();
                    assert_eq!(rows.len(), there.len(), "{case}, {when}, {table}:\n{answer}");
                    assert!(
                        rows.iter().zip(&there).all(|(row, (d, v))| row.contains(d) && row.contains(v)),
                        "{answer}"
                    );
                }
            }
        };
        check("replaced").await;
        let keep = MaintainOptions { compact: false, expire: expired, ..MaintainOptions::default() };
        newest(&store).await.maintain(keep).await.unwrap();
        check("refreshed").await;
        assert_eq!(newest(&store).await.metadata().snapshots().count() == 1, expired, "{case}");

        let mut table = newest(&store).await;
        for (id, device) in [("a", 1), ("b", 2)] {
            let (next, sent) = table.append(&[batch(&[row(device)])], batch_id(id)).await.unwrap();
            assert_eq!(sent.commit.duplicate, overwrites == Overwrites::One, "{case}: {id}");
            table = next;
        }
    }
}
