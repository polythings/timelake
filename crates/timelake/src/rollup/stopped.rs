//! Tests of refreshes that write several parts, and stop, or run while others change the raw table or the rollup
//! (#405).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::StreamExt;

use super::deleted_rows::{HOUR, change_rows, check_buckets, of_day, refresh_only, refreshed};
use super::rewritten::rewrite_with;
use super::tests::{after_rollback, before_retention, check_answers, create_rollup, days, days_ago, maintain, stored};
use super::*;
use crate::testing::{
    AnotherToday, Cut, FaultyStore, Op, answer, batch, change_metadata, each_way, faulty_lake, half_of_the_cores,
    no_maintenance, opts, reopen, schema,
};
use crate::{MaintainOptions, Session, TableOptions};

/// Refreshes `iot.r_hour`, and writes about `rows_at_once` rows at a time. A part has a day at least.
async fn hourly_in_parts(lake: &Lake, raw: Option<&Table>, rows_at_once: usize) -> Result<Refresh> {
    let limits = Limits::default();
    let (name, mut done) = (hourly(), Refresh::default());
    let (mode, creation) = (RollupRefresh::Always, Creation::TakenOver);
    let of = RefreshOf { lake, name: &name, mode, search: None, limits, rows_at_once, creation };
    of.run(raw, &mut done).await?;
    Ok(done)
}

/// The same by another process, with a part for each day.
async fn refresh_in_parts(store: Arc<FaultyStore>) -> Result<Refresh> {
    let done = hourly_in_parts(&reopen(&store), None, 1).await;
    crate::flush().await;
    done
}

/// Rollups that have to replace a day, whose rows another program deleted in part, and lack four others. Also the
/// snapshot of `iot.r` in which only the first of those four was there, and no row was deleted.
async fn behind() -> (Arc<FaultyStore>, i64) {
    let store = refreshed(&[6, 5, 0]).await;
    let raw = async || reopen(&store).table("iot.r").await.unwrap();
    let (t, _) = raw().await.append(&[days(&[4], 0, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    change_rows(&store, |t, d| d == 1 && (days_ago(5)..days_ago(5) + 5 * HOUR).contains(&t), &[]).await;
    raw().await.append(&[days(&[3, 2, 1], 0, &[3])], no_maintenance()).await.unwrap();
    crate::flush().await;
    (store, t.metadata().current_snapshot_id().unwrap())
}

async fn roll_back(store: &Arc<FaultyStore>, snapshot: i64) {
    reopen(store).table("iot.r").await.unwrap().rollback(snapshot).await.unwrap();
    crate::flush().await;
}

/// The files of `iot.r_hour` that were deleted.
fn deleted(store: &FaultyStore) -> usize {
    store.deleted().iter().filter(|path| path.contains("iot/r_hour/data")).count()
}

/// A refresh fails at any of its requests, whether that one takes effect or not, and whether the store works again
/// afterwards. The rollup has all of it or nothing, also if the refresh can't tell whether its commit got through, and
/// all files of the rollup are there. If the raw table goes back to an earlier version then, no query gets a row that
/// is gone, and the next refresh leaves no bucket of one.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_that_stops_leaves_no_part() {
    let (healthy, earlier) = behind().await;
    let whole = healthy.fork();
    whole.cut(None);
    assert!(refresh_in_parts(Arc::clone(&whole)).await.unwrap().replaced);
    let requests = whole.requests();
    let states = Arc::new([stored(&healthy, "r_hour").await, stored(&whole, "r_hour").await]);
    refresh_only(&whole).await;
    check_buckets(&whole, "a refresh in parts").await;

    let unknown = Arc::new(AtomicUsize::new(0));
    let runs = futures::stream::iter(1..=requests).map(|request| {
        let (healthy, states, unknown) = (Arc::clone(&healthy), Arc::clone(&states), Arc::clone(&unknown));
        let run = move |store: Arc<FaultyStore>, cut| {
            let (states, unknown) = (Arc::clone(&states), Arc::clone(&unknown));
            async move {
                store.cut(Some(cut));
                let done = refresh_in_parts(Arc::clone(&store)).await;
                store.cut(None);
                let state = stored(&store, "r_hour").await;
                assert!(states.contains(&state), "{cut:?} left {state}");
                check_answers(&store, &format!("after {cut:?}")).await;
                roll_back(&store, earlier).await;
                check_answers(&store, &format!("rolled back after {cut:?}")).await;
                refresh_only(&store).await;
                check_buckets(&store, &format!("refreshed after {cut:?}")).await;
                if matches!(done, Err(Error::CommitUnknown(_))) && state == states[1] {
                    unknown.fetch_add(1, Ordering::SeqCst);
                }
            }
        };
        tokio::spawn(async move { each_way(&healthy, request, run).await })
    });
    runs.buffer_unordered(half_of_the_cores()).for_each(|run| async { run.unwrap() }).await;
    let unknown = unknown.load(Ordering::SeqCst);
    assert!(unknown > 0, "no commit got through without an answer");
}

/// The first refresh of a rollup takes all rows, also those from before a recorded drop, which came again after it. If it
/// stops at any of its requests, the next one does the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_refresh_that_stopped_leaves_no_old_rows_out() {
    let healthy = before_retention(&[], "8d", &[12, 11, 1], &[0]).await;
    assert_eq!(maintain(&healthy).await.unwrap().partitions_dropped, 2);
    let t = reopen(&healthy).table("iot.r").await.unwrap();
    let t = t.set_properties(&[("retention", None)]).await.unwrap();
    assert!(t.contract().dropped_before.is_some());
    t.append(&[days(&[12, 11], 3, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    let create = async |store: &Arc<FaultyStore>| {
        let done = answer(&Session::new(reopen(store)), &create_rollup("r_hour", "1 hour")).await;
        crate::flush().await;
        done
    };
    let whole = healthy.fork();
    whole.cut(None);
    create(&whole).await.unwrap();
    let (requests, want) = (whole.requests(), stored(&whole, "r_hour").await);
    for request in 1..=requests {
        let cut = Cut { request, takes_effect: true, stays_down: true };
        let store = healthy.fork();
        store.cut(Some(cut));
        let created = create(&store).await;
        store.cut(None);
        let refreshed = answer(&Session::new(reopen(&store)), "REFRESH MATERIALIZED ROLLUP iot.r_hour").await;
        if refreshed.is_err() {
            assert!(created.is_err(), "{cut:?}");
            create(&store).await.unwrap();
        }
        crate::flush().await;
        assert_eq!(stored(&store, "r_hour").await, want, "{cut:?}");
    }
}

/// `CREATE` stopped before it added a rollup to the list of `iot.r`. The table then went back to before the last refresh,
/// and got late readings for dropped days. The buckets of those days stay, wherever the next refresh stops.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_is_in_no_list_keeps_dropped_days() {
    let (healthy, want) = Box::pin(after_rollback()).await;
    let t = reopen(&healthy).table("iot.r").await.unwrap();
    let t = t.append(&[days(&[12, 10], 7, &[1])], no_maintenance()).await.unwrap().0;
    update_properties(&t, |_| Ok((vec![], vec![property::ROLLUPS.into()]))).await.unwrap();
    crate::flush().await;
    let whole = healthy.fork();
    whole.cut(None);
    assert!(refresh_in_parts(Arc::clone(&whole)).await.unwrap().replaced);
    let requests = whole.requests();
    assert_eq!(stored(&whole, "r_hour").await, want[0]);
    for request in 1..=requests {
        let cut = Cut { request, takes_effect: true, stays_down: true };
        let store = healthy.fork();
        store.cut(Some(cut));
        let _ = refresh_in_parts(Arc::clone(&store)).await;
        store.cut(None);
        refresh_in_parts(Arc::clone(&store)).await.unwrap();
        assert_eq!(stored(&store, "r_hour").await, want[0], "{cut:?}");
    }
}

/// A refresh from before a rollback commits after one from after it. It has to begin again, from the raw table as it is
/// now, and finds nothing left to do.
#[tokio::test]
async fn a_refresh_from_before_a_rollback_gives_way() {
    let (store, earlier) = behind().await;
    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v");
    let late = tokio::spawn(refresh_in_parts(Arc::clone(&store)));
    held.arrived().await;
    roll_back(&store, earlier).await;
    refresh_only(&store).await;
    let version = reopen(&store).table("iot.r_hour").await.unwrap().version();
    held.release();
    let late = late.await.unwrap().unwrap();
    assert_eq!((late.rows, late.replaced), (0, false));
    assert_eq!(reopen(&store).table("iot.r_hour").await.unwrap().version(), version);
    assert!(deleted(&store) >= 4, "the parts that no version has: {:?}", store.deleted());
    check_answers(&store, "after both").await;
    check_buckets(&store, "after both").await;
}

/// Another process compacts the rollup during a refresh that replaces buckets. The computed buckets stay right, so only
/// those from the files that go are written again.
#[tokio::test]
async fn a_compaction_during_a_refresh_costs_no_computation() {
    let store = refreshed(&[6, 5, 0]).await;
    // A second file with buckets of today, to compact.
    reopen(&store).table("iot.r").await.unwrap().append(&[days(&[0], 30, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    refresh_only(&store).await;
    let t = reopen(&store).table("iot.r").await.unwrap();
    t.append(&[days(&[4, 3, 2, 1], 0, &[3])], no_maintenance()).await.unwrap();
    crate::flush().await;
    change_rows(&store, |t, d| d == 1 && of_day(t, 0) && t < days_ago(0) + 5 * HOUR, &[]).await;

    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v");
    let run = tokio::spawn(refresh_in_parts(Arc::clone(&store)));
    held.arrived().await;
    let rollup = reopen(&store).table("iot.r_hour").await.unwrap();
    let o = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
    let (rollup, report) = rollup.maintain(o).await.unwrap();
    assert!(report.files_rewritten > 1, "{report:?}");
    crate::flush().await;
    held.release();
    let done = run.await.unwrap().unwrap();
    assert!(done.replaced);
    // Four days that are new, and today.
    let written_again = deleted(&store);
    assert!(written_again < 5, "{written_again} files");
    assert!(reopen(&store).table("iot.r_hour").await.unwrap().version() > rollup.version());
    refresh_only(&store).await;
    check_buckets(&store, "after a compaction").await;
    check_answers(&store, "after a compaction").await;
}

/// Two refreshes in one process compute the same. While the first one commits, the second one waits for its turn. Then the
/// rollup has all of it, so the second one commits nothing.
#[tokio::test]
async fn a_refresh_looks_again_once_it_is_its_turn() {
    // In one month, or the small files of the older one are compacted, which is one more commit.
    let _today = AnotherToday::fixed();
    let (store, _) = behind().await;
    let lake = reopen(&store);
    let refresh = || {
        let lake = lake.clone();
        tokio::spawn(async move { hourly_in_parts(&lake, None, usize::MAX).await })
    };
    let before = lake.table("iot.r_hour").await.unwrap().version();
    let mut commits = store.hold(Op::Put, "iot/r_hour/metadata/v");
    let first = refresh();
    commits.arrived().await;
    // It sends its files while it waits.
    let mut sends = store.hold(Op::Put, "iot/r_hour/data");
    let second = refresh();
    sends.arrived().await;
    sends.release();
    commits.release();
    let (first, second) = (first.await.unwrap().unwrap(), second.await.unwrap().unwrap());
    assert!(first.rows > 0 && first.replaced);
    assert_eq!((second.rows, second.replaced), (0, false));
    crate::flush().await;
    assert_eq!(reopen(&store).table("iot.r_hour").await.unwrap().version(), before + 1);
    refresh_only(&store).await;
    check_buckets(&store, "after both").await;
    check_answers(&store, "after both").await;
}

/// A refresh first gives a column of the rollup the wider type that it has in the raw table. Meanwhile another process
/// finishes one from a newer version of the raw table. The first one leaves its buckets as they are.
#[tokio::test]
async fn a_refresh_looks_again_once_a_column_is_wider() {
    let (store, _) = behind().await;
    let raw = reopen(&store).table("iot.r").await.unwrap();
    let older = raw.widen_columns(&[("device", DataType::Int64)]).await.unwrap();
    crate::flush().await;
    let mut widens = store.hold(Op::Put, "iot/r_hour/metadata/v");
    let first = tokio::spawn({
        let (lake, older) = (reopen(&store), older.clone());
        async move { refresh(&lake, &hourly(), Some(&older), RollupRefresh::Always, None, Limits::default()).await }
    });
    widens.arrived().await;
    older.append(&[days(&[7], 0, &[4])], no_maintenance()).await.unwrap();
    crate::flush().await;
    refresh_only(&store).await;
    let version = reopen(&store).table("iot.r_hour").await.unwrap().version();
    widens.release();
    let first = first.await.unwrap().unwrap();
    assert_eq!((first.rows, first.replaced), (0, false));
    crate::flush().await;
    assert_eq!(reopen(&store).table("iot.r_hour").await.unwrap().version(), version);
    check_buckets(&store, "after both").await;
    check_answers(&store, "after both").await;
}

/// A refresh gets a version of the raw table from before one that the rollup already reflects. The rollup isn't the one
/// that is outdated, so it keeps its buckets.
#[tokio::test]
async fn a_refresh_with_an_older_version_of_the_raw_table_takes_nothing_out() {
    let (store, _) = behind().await;
    let older = reopen(&store).table("iot.r").await.unwrap();
    older.append(&[days(&[7], 0, &[4])], no_maintenance()).await.unwrap();
    crate::flush().await;
    refresh_only(&store).await;
    let lake = reopen(&store);
    let version = lake.table("iot.r_hour").await.unwrap().version();
    let done = refresh(&lake, &hourly(), Some(&older), RollupRefresh::Always, None, Limits::default()).await.unwrap();
    assert_eq!((done.rows, done.replaced), (0, false));
    assert_eq!(reopen(&store).table("iot.r_hour").await.unwrap().version(), version);
    check_buckets(&store, "after a refresh with an older version").await;
}

/// `iot.r` with three snapshots, and `iot.r_hour` as it was refreshed after `reflected` of them (1 to 3). The first
/// has rows of the last three days, the second one more of yesterday, and the third those of another device, of older
/// days and of the first of the three. Queries leave out buckets of days that `iot.r` has no rows of, but not the other
/// device's bucket of a day that it has.
async fn three_snapshots(reflected: usize) -> (Arc<FaultyStore>, Vec<i64>) {
    let (lake, store) = faulty_lake();
    let o = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
    lake.create_table("iot.r", &schema(), o).await.unwrap();
    answer(&Session::new(lake.clone()), &create_rollup("r_hour", "1 hour")).await.unwrap();
    let mut snapshots = vec![];
    for rows in [days(&[3, 2, 1], 0, &[1]), days(&[1], 1, &[1]), days(&[6, 5, 4, 3], 0, &[2])] {
        let raw = lake.table("iot.r").await.unwrap().append(&[rows], no_maintenance()).await.unwrap().0;
        snapshots.push(raw.metadata().current_snapshot_id().unwrap());
        if snapshots.len() == reflected {
            refresh(&lake, &hourly(), Some(&raw), RollupRefresh::Always, None, Limits::default()).await.unwrap();
        }
    }
    crate::flush().await;
    (store, snapshots)
}

fn hourly() -> TableName {
    "iot.r_hour".parse().unwrap()
}

/// Queries on `iot.r` give what its rows give, and after a refresh `iot.r_hour` has nothing else either.
async fn check_rollup(store: &Arc<FaultyStore>, case: &str) {
    check_answers(store, case).await;
    let session = Session::new(reopen(store));
    answer(&session, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
    crate::flush().await;
    check_answers(store, &format!("{case}, refreshed")).await;
    session.sql("SET timelake.rollup_routing = false").await.unwrap();
    let from_raw = "SELECT time_bucket(INTERVAL '1 hour', time) AS bucket, device, sum(value) AS total, count(*) AS n
         FROM iot.r GROUP BY 1, 2 ORDER BY 1, 2";
    assert_eq!(stored(store, "r_hour").await, answer(&session, from_raw).await.unwrap(), "{case}");
}

/// A refresh that only adds buckets, in several parts, stops at any of its requests. Then `iot.r` is rolled back to a
/// snapshot that the rollup's record fits: only the device that the third one added is gone (#405).
#[tokio::test]
async fn a_refresh_that_stops_leaves_no_rows_that_are_rolled_back_later() {
    let (healthy, snapshots) = three_snapshots(1).await;
    for request in 1.. {
        let store = healthy.fork();
        let lake = reopen(&store);
        let raw = lake.table("iot.r").await.unwrap();
        store.cut(Some(Cut { request, takes_effect: true, stays_down: true }));
        let done = hourly_in_parts(&lake, Some(&raw), 1).await;
        crate::flush().await;
        let requests = store.requests();
        store.cut(None);
        roll_back(&store, snapshots[1]).await;
        check_rollup(&store, &format!("stopped at request {request}")).await;
        if requests < request {
            assert_eq!(done.unwrap().rows, 6);
            break;
        }
    }
}

/// Two refreshes at once: `late` has `iot.r` as it was before a rollback, and writes about `rows_at_once` rows at a
/// time. The other one has it after the rollback to `back_to`, and waits before its commit number `held` while `late`
/// runs until its second commit, or its end. Then it goes on to its end, and `late` after it. Returns whether the other
/// one makes that many commits. For 0, it begins when `late` is at its second commit.
async fn both_sides_of_a_rollback(store: Arc<FaultyStore>, back_to: i64, held: u64, rows_at_once: usize) -> bool {
    let late = reopen(&store);
    let raw = late.table("iot.r").await.unwrap();
    roll_back(&store, back_to).await;
    let commit_after = |version: u64| format!("iot/r_hour/metadata/v{}.metadata.json", version + 1);
    let version = async || reopen(&store).table("iot.r_hour").await.unwrap().version();
    let lake = reopen(&store);
    let other = async move { hourly_in_parts(&lake, None, 1).await };
    let mut other = Box::pin(other);
    let mut waits = None;
    if held > 0 {
        let mut commit = store.hold(Op::Put, &commit_after(version().await + held - 1));
        tokio::select! {
            _ = commit.arrived() => waits = Some(commit),
            done = &mut other => { done.unwrap(); return false; }
        }
    }
    let mut second = store.hold(Op::Put, &commit_after(version().await + 1));
    let mut late = tokio::spawn(async move { hourly_in_parts(&late, Some(&raw), rows_at_once).await });
    let ended = tokio::select! { _ = second.arrived() => None, done = &mut late => Some(done.unwrap()) };
    let mut second = Some(second);
    if ended.is_some() {
        // Or it would hold the other one's commit.
        second.take().unwrap().release();
    }
    if let Some(commit) = waits {
        commit.release();
    }
    let case = format!("back to {back_to}, held at commit {held}, {rows_at_once} rows at once");
    // Either can find that the other one has changed what it started from.
    let check = |done: Result<Refresh>| assert!(matches!(done, Ok(_) | Err(Error::Conflict(_))), "{case}: {done:?}");
    check(other.await);
    ended.into_iter().for_each(&check);
    crate::flush().await;
    check_answers(&store, &format!("{case}, one refresh done")).await;
    if let Some(second) = second {
        second.release();
        check(late.await.unwrap());
    }
    crate::flush().await;
    check_rollup(&store, &case).await;
    true
}

/// Whatever the order of the commits, no bucket of rows that were rolled back stays (#405).
#[tokio::test]
async fn refreshes_from_before_and_after_a_rollback_leave_no_rolled_back_rows() {
    // The rollup has rows that the rollback takes out, and starts over; or it has none of them, and goes on.
    for (reflected, back_to) in [(2, 0), (1, 1)] {
        let (healthy, snapshots) = three_snapshots(reflected).await;
        for rows_at_once in [1, usize::MAX] {
            let mut held = 0;
            while both_sides_of_a_rollback(healthy.fork(), snapshots[back_to], held, rows_at_once).await {
                held += 1;
            }
            assert!(held > 1, "{held}");
        }
    }
}

/// A reading of device 1 in hour `hour` of yesterday.
fn yesterday(hour: i64) -> RecordBatch {
    batch(&[(days_ago(1) + hour * HOUR, 1, 1.0)])
}

/// Rows are only appended, and none of the refreshes stops. One that began earlier is late with its commit: the newer
/// one has computed the same bucket from more rows, and says so in its record (#405).
#[tokio::test]
async fn a_late_refresh_with_fewer_rows_gives_way() {
    let (store, _) = three_snapshots(2).await;
    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v");
    let late = tokio::spawn(refresh_in_parts(Arc::clone(&store)));
    held.arrived().await;
    reopen(&store).table("iot.r").await.unwrap().append(&[days(&[6, 1], 2, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    refresh_in_parts(Arc::clone(&store)).await.unwrap();
    held.release();
    late.await.unwrap().unwrap();
    check_rollup(&store, "a late refresh").await;
}

/// Maintenance has an outdated version of the raw table, and the refresh of an append is late with its commit. That one
/// has only computed the hours of a reading that came late and of the newest, which end up in one file. The hours
/// between them are in the raw table alone, unless another refresh leaves the older files where they are (#405).
#[tokio::test]
async fn an_outdated_maintenance_beside_a_late_refresh_hides_no_rows() {
    let (lake, store) = faulty_lake();
    let o = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
    let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    answer(&Session::new(lake.clone()), &create_rollup("r_hour", "1 hour")).await.unwrap();
    let outdated = t.append(&[yesterday(2), yesterday(3)], no_maintenance()).await.unwrap().0;
    let t = outdated.append(&[yesterday(4), yesterday(5)], no_maintenance()).await.unwrap().0;
    crate::flush().await;
    refresh_in_parts(Arc::clone(&store)).await.unwrap();
    let t = t.append(&[yesterday(1)], no_maintenance()).await.unwrap().0;
    t.append(&[yesterday(8)], no_maintenance()).await.unwrap();
    crate::flush().await;

    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v");
    let late = tokio::spawn(refresh_in_parts(Arc::clone(&store)));
    held.arrived().await;
    let maintenance = outdated.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await;
    assert_eq!(maintenance.unwrap().1.rollups_refreshed, 1);
    crate::flush().await;
    check_answers(&store, "one refresh done").await;
    held.release();
    late.await.unwrap().unwrap();
    check_rollup(&store, "both done").await;
}

/// During a refresh, a column of the rollup is renamed and gets its name back, and Timelake 0.7.0 compacts the rollup
/// in between. It goes by the names, and carries over all of the record but the field ids. The refresh can't give the
/// rollup new ones, which would say that its columns are sound: it begins again, and finds that nothing tells (#292).
#[tokio::test]
async fn a_refresh_leaves_a_rollup_out_of_use_that_an_earlier_release_compacts_meanwhile() {
    let (store, _) = behind().await;
    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v");
    let late = tokio::spawn(refresh_in_parts(Arc::clone(&store)));
    held.arrived().await;
    change_metadata(&reopen(&store).table("iot.r_hour").await.unwrap(), |metadata| {
        let mut renamed = metadata["schemas"][0].clone();
        renamed["schema-id"] = 1.into();
        let fields = renamed["fields"].as_array_mut().unwrap();
        fields.iter_mut().find(|f| f["name"] == "total").unwrap()["name"] = "sum".into();
        metadata["schemas"].as_array_mut().unwrap().push(renamed);
    })
    .await;
    rewrite_with(&store, "r_hour", &[summary::ROLLUP_SOURCE_SNAPSHOT, summary::ROLLUP_SOURCE_SEQUENCE]).await;
    held.release();
    let error = late.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("had another name before"), "{error}");
    let rollup = reopen(&store).table("iot.r_hour").await.unwrap();
    assert_eq!(rollup.summary_value(summary::ROLLUP_FIELD_IDS), None);
    check_answers(&store, "a compaction by an earlier release during a refresh").await;
}
