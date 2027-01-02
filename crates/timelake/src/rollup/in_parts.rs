//! Tests of refreshes that stop at a limit (spec 27). Whatever happens between two of them, no answer has a row that is
//! gone or lacks one that is there, and the rollups end up as if they were created then.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::compute::concat_batches;
use futures::StreamExt;
use lakekit_core::{Rng, SeededRng};

use super::deleted_rows::{HOUR, check_buckets, created_now, random_step, refresh_only, refreshed, unused};
use super::meanwhile::change_newest;
use super::taken::tests::replace_as;
use super::tests::{DAY, WIDTHS, check_answers, create_rollup, days, days_ago, maintain_with, stored};
use super::*;
use crate::commit::{Change, commit};
use crate::query::Session;
use crate::storage::{Storage, Uploads};
use crate::testing::{
    AnotherToday, FaultyStore, Held, Op, answer, append_without_index, batch, faulty_lake, new_files, no_maintenance,
    opts, reopen, schema,
};
use crate::{AppendOptions, MaintainOptions, MaintainReport, TableOptions};

/// Refreshes at most about `values` of `iot.r`, as after an append.
fn part(values: u64) -> MaintainOptions {
    MaintainOptions { compact: false, expire: false, max_values: Some(values), ..MaintainOptions::default() }
}

async fn table(store: &Arc<FaultyStore>, name: &str) -> Table {
    reopen(store).table(&format!("iot.{name}")).await.unwrap()
}

fn reflected(rollup: &Table) -> i64 {
    Reflects::of(rollup).and_then(Reflects::sequence).unwrap()
}

/// How far back a refresh of `iot.<name>` has come, in days before today. `None` if none is on its way.
async fn back_to(store: &Arc<FaultyStore>, name: &str) -> Option<i64> {
    let goal = progress(&table(store, "r").await, &table(store, name).await).goal;
    goal.map(|goal| (days_ago(0) - goal.from) / DAY)
}

/// Refreshes with a limit until nothing is left to do, and how often that was.
async fn finish(store: &Arc<FaultyStore>, values: u64, case: &str) -> usize {
    for run in 1..200 {
        if !maintain_with(store, part(values)).await.unwrap().more_to_refresh {
            return run;
        }
        check_answers(store, case).await;
    }
    panic!("no end, {case}");
}

/// Rollups of a year's first days, and then a load of nine others.
async fn loaded() -> Arc<FaultyStore> {
    let store = refreshed(&[20, 0]).await;
    let ages: Vec<i64> = (5..14).collect();
    table(&store, "r").await.append(&[days(&ages, 5, &[1, 2, 3])], no_maintenance()).await.unwrap();
    crate::flush().await;
    store
}

/// Three rows of three columns a day, and `_ingest_ts`.
const OF_A_DAY: u64 = 12;

#[tokio::test(flavor = "multi_thread")]
async fn a_load_is_refreshed_in_parts_from_the_newest_on() {
    let store = loaded().await;
    let before = reflected(&table(&store, "r_hour").await);
    let report = maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
    assert!(report.more_to_refresh && report.rollup_rows > 0, "{report:?}");
    assert_eq!((back_to(&store, "r_hour").await, back_to(&store, "r_day").await), (Some(8), None));
    let rollup = table(&store, "r_hour").await;
    assert_eq!(reflected(&rollup), before, "it says that it is behind until it has all");
    assert!(is_due(&rollup), "the next append goes on at once");
    check_answers(&store, "a part").await;

    let runs = finish(&store, 4 * OF_A_DAY, "the rest").await;
    assert!((3..=9).contains(&runs), "{runs}");
    check_buckets(&store, "all").await;
    check_answers(&store, "all").await;
    assert_eq!(unused(&store).await, Vec::<String>::new());
    for (name, _) in WIDTHS {
        let (raw, rollup) = (table(&store, "r").await, table(&store, name).await);
        assert_eq!(reflected(&rollup), raw.current_snapshot().unwrap().sequence_number());
        assert_eq!(progress(&raw, &rollup), Progress::default());
        assert_eq!(is_due(&rollup), is_due(&table(&store, "r_hour").await));
    }
}

/// The narrower rollups begin with a part of the limit, and the one that has waited longest gets the rest. A bucket that
/// has more than the limit is computed when its rollup's turn comes.
#[tokio::test(flavor = "multi_thread")]
async fn each_rollup_gets_a_turn() {
    // How many values the hours have is estimated by their files, which have a month each.
    let _today = AnotherToday::fixed();
    let store = loaded().await;
    let run = async || {
        let report = maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
        let mut now = vec![];
        for (name, _) in WIDTHS {
            now.push(back_to(&store, name).await);
        }
        (report.rollups_refreshed, now)
    };
    assert_eq!(run().await, (1, vec![Some(8), None, None]));
    // Days come from the hours that are done, which have more values here than the few readings.
    assert_eq!(run().await, (2, vec![Some(10), Some(5), None]));
    let (refreshed, now) = run().await;
    assert!(refreshed == 2 && now[..2] == [Some(12), Some(5)] && now[2].is_some_and(|back_to| back_to < 13), "{now:?}");
}

/// The narrowest rollup never has all, since history is loaded faster than a run computes it, and the widest one fails
/// each time. The one between them still gets its turns, and the one that failed goes on once it can.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_fails_takes_no_turns_of_others() {
    let _today = AnotherToday::fixed();
    let store = loaded().await;
    store.fail(Op::Put, "iot/r_week/data/");
    let mut failures = 0;
    for run in 0..8 {
        table(&store, "r").await.append(&[days(&[40 + run], 5, &[1, 2, 3])], no_maintenance()).await.unwrap();
        crate::flush().await;
        // Maintenance says so, and that is all that it is about.
        if let Err(e) = maintain_with(&store, part(4 * OF_A_DAY)).await {
            assert!(e.to_string().contains("r_week"), "{e}");
            failures += 1;
        }
    }
    assert!((1..=4).contains(&failures), "{failures}");
    assert!(back_to(&store, "r_day").await.is_some_and(|back_to| back_to > 5), "{:?}", back_to(&store, "r_day").await);
    check_answers(&store, "one fails").await;
    store.heal();
    finish(&store, 4 * OF_A_DAY, "none fails").await;
    check_buckets(&store, "none fails").await;
}

/// Maintenance with steps so small that each counts as a long one.
async fn maintain_in_short_steps(store: Arc<FaultyStore>, limit: Option<Duration>) -> Result<MaintainReport> {
    let storage = Storage::from_store(store, "memory://test").refresh_in(3);
    let raw = Lake::with_storage(storage, "memory://test/wh").table("iot.r").await?;
    let options = MaintainOptions { max_refresh_time: limit, compact: false, expire: false, ..Default::default() };
    Ok(raw.maintain(options).await?.1)
}

/// Maintenance is killed each time that it computes days, and writes nothing about that any more. The rollup that comes
/// after days still gets all rows, and days do once nothing kills it.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_kills_its_run_holds_up_no_other() {
    for limit in [None, Some(Duration::from_secs(600))] {
        let store = loaded().await;
        let run = |store: Arc<FaultyStore>| tokio::spawn(maintain_in_short_steps(store, limit));
        for age in [30, 31, 32] {
            table(&store, "r").await.append(&[days(&[age], 5, &[1, 2])], no_maintenance()).await.unwrap();
            crate::flush().await;
            let mut held = store.hold(Op::Put, "iot/r_day/data/");
            let killed = run(Arc::clone(&store));
            held.arrived().await;
            killed.abort();
            assert!(killed.await.unwrap_err().is_cancelled());
            std::mem::drop(held);
            crate::flush().await;
            check_answers(&store, "killed").await;
        }
        let newest = table(&store, "r").await.current_snapshot().unwrap().sequence_number();
        for name in ["r_hour", "r_week"] {
            assert_eq!(reflected(&table(&store, name).await), newest, "{name}, {limit:?}");
        }
        assert!(reflected(&table(&store, "r_day").await) < newest);
        run(Arc::clone(&store)).await.unwrap().unwrap();
        crate::flush().await;
        check_buckets(&store, "not killed").await;
    }
}

/// Merges the files of `iot.<name>`, as maintenance of that table does.
async fn merge_files(store: &Arc<FaultyStore>, name: &str) {
    let rollup = table(store, name).await;
    let mut rows = crate::query::rows_in(&rollup, -FAR..FAR).await.unwrap();
    let mut batches = vec![];
    while let Some(rows) = rows.next().await {
        batches.push(rows.unwrap());
    }
    let (removed, uploads) = (rollup.files().await.unwrap().to_vec(), Uploads::default());
    let added = new_files(&rollup, &batches, 0, &uploads).await;
    let newest = removed.iter().map(|f| f.sequence_number).max().unwrap();
    let sequence_numbers = vec![newest; added.len()];
    let change = Change::Replace { removed, added, sequence_numbers };
    commit(&rollup, change, HashMap::new(), uploads).await.unwrap();
    crate::flush().await;
}

/// The same while another run merges the files of each rollup after every kill. That makes newer snapshots, but no newer
/// buckets, so the rollup that kills still comes last.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_kills_its_run_comes_last_although_its_files_are_merged() {
    for limit in [None, Some(Duration::from_secs(600))] {
        let store = loaded().await;
        for age in [30, 31, 32] {
            table(&store, "r").await.append(&[days(&[age], 5, &[1, 2])], no_maintenance()).await.unwrap();
            crate::flush().await;
            let mut held = store.hold(Op::Put, "iot/r_day/data/");
            let killed = tokio::spawn(maintain_in_short_steps(Arc::clone(&store), limit));
            held.arrived().await;
            killed.abort();
            assert!(killed.await.unwrap_err().is_cancelled());
            std::mem::drop(held);
            crate::flush().await;
            for (name, _) in WIDTHS {
                merge_files(&store, name).await;
            }
            check_answers(&store, "killed, and merged").await;
        }
        let newest = table(&store, "r").await.current_snapshot().unwrap().sequence_number();
        for name in ["r_hour", "r_week"] {
            assert_eq!(reflected(&table(&store, name).await), newest, "{name}, {limit:?}");
        }
        assert_eq!(order::Tried::of(&table(&store, "r_day").await).times, 3);
        maintain_in_short_steps(Arc::clone(&store), limit).await.unwrap();
        crate::flush().await;
        assert_eq!(order::Tried::of(&table(&store, "r_day").await).times, 0);
        check_buckets(&store, "not killed").await;
    }
}

/// Weeks have waited longest. That their files were merged since doesn't change that, so the next append with a limit
/// computes some of them, and doesn't spend all on the hours.
#[tokio::test(flavor = "multi_thread")]
async fn merging_files_takes_no_turn() {
    let store = loaded().await;
    for name in ["r_hour", "r_day"] {
        let lake = reopen(&store);
        let name = format!("iot.{name}").parse().unwrap();
        refresh(&lake, &name, None, RollupRefresh::Always, None, Limits::default()).await.unwrap();
        crate::flush().await;
    }
    let before = refreshed_at(&table(&store, "r_week").await);
    merge_files(&store, "r_week").await;
    assert_eq!(refreshed_at(&table(&store, "r_week").await), before);
    let more: Vec<i64> = (30..40).collect();
    table(&store, "r").await.append(&[days(&more, 5, &[1, 2, 3])], no_maintenance()).await.unwrap();
    crate::flush().await;
    let report = maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
    assert!(report.more_to_refresh, "{report:?}");
    assert!(back_to(&store, "r_week").await.is_some(), "weeks had their turn");
    finish(&store, 4 * OF_A_DAY, "merged").await;
    check_buckets(&store, "merged").await;
}

/// Two rollups kill each run that computes them. From its second time on, neither keeps the other from being tried.
#[tokio::test(flavor = "multi_thread")]
async fn two_rollups_that_kill_their_runs_take_turns() {
    let store = loaded().await;
    let mut tried = vec![];
    for age in 30..36 {
        table(&store, "r").await.append(&[days(&[age], 5, &[1, 2])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let mut day = store.hold(Op::Put, "iot/r_day/data/");
        let mut week = store.hold(Op::Put, "iot/r_week/data/");
        let run = tokio::spawn(maintain_in_short_steps(Arc::clone(&store), None));
        tried.push(tokio::select! { _ = day.arrived() => "day", _ = week.arrived() => "week" });
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        std::mem::drop((day, week));
        store.open_gates();
        crate::flush().await;
    }
    assert_eq!(tried, ["day", "day", "week", "week", "day", "week"]);
}

/// One process fails to refresh days while another one is about to commit them. What the first one writes about that
/// doesn't stop the other, and means nothing once that has committed.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_beside_another_refresh_changes_nothing() {
    let store = loaded().await;
    let mut commit = store.hold(Op::Put, "iot/r_day/metadata/*.avro");
    let name = "iot.r_day".parse().unwrap();
    let other = {
        let lake = reopen(&store);
        tokio::spawn(async move { refresh(&lake, &name, None, RollupRefresh::Always, None, Limits::default()).await })
    };
    commit.arrived().await;
    store.fail(Op::Put, "iot/r_day/data/");
    assert!(maintain_with(&store, MaintainOptions::default()).await.is_err());
    store.heal();
    assert_eq!(order::Tried::of(&table(&store, "r_day").await).times, 1);
    commit.release();
    other.await.unwrap().unwrap();
    crate::flush().await;
    assert_eq!(order::Tried::of(&table(&store, "r_day").await).times, 0);
    refresh_only(&store).await;
    check_buckets(&store, "two at once").await;
}

/// No bucket is computed twice, except for those that got rows meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn parts_have_as_many_rows_as_the_whole() {
    let store = loaded().await;
    let whole = refresh_only(&store.fork()).await.rollup_rows;
    let mut rows = 0;
    // A bucket of a week alone has more than the limit.
    for run in 0.. {
        let report = maintain_with(&store, part(3 * OF_A_DAY)).await.unwrap();
        rows += report.rollup_rows;
        if !report.more_to_refresh {
            break;
        }
        assert!(run < 30, "no end");
    }
    assert_eq!(rows, whole);
}

/// Refreshes `iot.r_hour` in steps of about a day, by a process of its own, with queries that give about `rows_at_once`
/// rows: with few, each is for some of the series.
async fn in_steps(store: Arc<FaultyStore>, rows_at_once: usize) -> Result<Refresh> {
    let lake = Lake::with_storage(Storage::from_store(store, "memory://test").refresh_in(3), "memory://test/wh");
    let (name, mut done) = ("iot.r_hour".parse().unwrap(), Refresh::default());
    let (mode, limits, creation) = (RollupRefresh::Always, Limits::default(), Creation::TakenOver);
    let of = RefreshOf { lake: &lake, name: &name, mode, search: None, limits, rows_at_once, creation };
    let ended = of.run(None, &mut done).await;
    crate::flush().await;
    ended.map(|()| done)
}

/// A refresh is killed at any of its requests. No answer is wrong then, also with late rows and deletes that come before
/// the next one. That one goes on after the last step that got through, and ends with what a new rollup would have.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_that_is_killed_goes_on_after_its_last_step() {
    let store = loaded().await;
    let whole = in_steps(store.fork(), 1).await.unwrap().rows;
    let mut went_on = HashSet::new();
    let cases = futures::stream::iter(1..).map(|request| tokio::spawn(killed_at(request, store.fork(), whole)));
    let mut cases = cases.buffered(crate::testing::half_of_the_cores());
    while let Some(came) = cases.next().await.unwrap().unwrap() {
        went_on.extend(came);
    }
    assert!(went_on.len() >= 5, "steps to go on from: {went_on:?}");
}

/// Kills a refresh at its request number `request`, and lets others go on. Where it had come to, if anywhere, or `None`
/// if it was through before. A refresh in one go computes `whole` rows.
async fn killed_at(request: usize, store: Arc<FaultyStore>, whole: u64) -> Option<Option<i64>> {
    let mut held = store.hold_request(request);
    let run = tokio::spawn(in_steps(Arc::clone(&store), 1));
    let ended = async {
        while !run.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let killed = tokio::select! { _ = held.arrived() => true, () = ended => false };
    run.abort();
    let _ = run.await;
    std::mem::drop(held);
    store.cut(None);
    crate::flush().await;
    if !killed {
        return None;
    }
    let case = format!("killed at request {request}");
    check_answers(&store, &case).await;
    let came = back_to(&store, "r_hour").await;

    let changed = store.fork();
    let rows = in_steps(Arc::clone(&store), 1).await.unwrap().rows;
    assert!(rows <= whole && (came.is_none() || rows < whole), "{case}: {rows} of {whole} rows, from {came:?}");
    check_answers(&store, &case).await;
    assert_eq!(back_to(&store, "r_hour").await, None, "{case}");

    // Late rows and deletes, both in times that are done and in those that aren't.
    let late = days(&[12, 6], 7, &[1, 4]);
    table(&changed, "r").await.append(&[late], no_maintenance()).await.unwrap();
    crate::flush().await;
    let gone = |t: i64, d| d == 2 && [days_ago(5), days_ago(13)].iter().any(|day| (*day..day + DAY).contains(&t));
    super::deleted_rows::change_rows(&changed, gone, &[]).await;
    let case = format!("{case}, with changes");
    check_answers(&changed, &case).await;
    in_steps(Arc::clone(&changed), 1).await.unwrap();
    check_answers(&changed, &case).await;
    refresh_only(&changed).await;
    check_buckets(&changed, &case).await;
    Some(came)
}

/// While a rollup gets its first rows, queries already use the buckets that are there.
#[tokio::test(flavor = "multi_thread")]
async fn queries_use_the_steps_that_are_done() {
    let store = loaded().await;
    maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
    let (raw, rollup) = (table(&store, "r").await, table(&store, "r_hour").await);
    let done = segments(&raw, &rollup);
    assert_eq!(done.len(), 2);
    assert_eq!(done[0].reflects.sequence(), raw.current_snapshot().map(|s| s.sequence_number()));
    let session = Session::new(reopen(&store));
    let sql = format!(
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS b, count(*) FROM iot.r \
         WHERE time >= to_timestamp_micros({}) AND time < to_timestamp_micros({}) GROUP BY device, b",
        days_ago(7),
        days_ago(5)
    );
    let plan = session.sql(&sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
    assert!(plan.contains("r_hour"), "{plan}");
}

/// 2000 devices with a reading on each of nine days.
async fn with_many_series(store: &Arc<FaultyStore>) {
    let many: Vec<_> = (5..14).flat_map(|age| (100..2100).map(move |d| (days_ago(age) + 3 * HOUR, d, 1.0))).collect();
    table(store, "r").await.append(&[batch(&many)], no_maintenance()).await.unwrap();
    crate::flush().await;
}

/// One bucket with 40,000 devices.
async fn with_a_large_bucket(store: &Arc<FaultyStore>) {
    let many: Vec<_> = (0..40_000).map(|d| (days_ago(20) + 3 * HOUR, d, 1.0)).collect();
    table(store, "r").await.append(&[batch(&many)], no_maintenance()).await.unwrap();
    crate::flush().await;
}

/// `REFRESH` keeps to the memory limit of its session, and any refresh to the storage option: with little of it, a step
/// has more queries. It is one commit as before. If one bucket doesn't fit, both fail.
#[tokio::test(flavor = "multi_thread")]
async fn less_memory_makes_no_more_commits() {
    // In one month, or the small files of the older one are compacted, which is one more commit.
    let _today = AnotherToday::fixed();
    let store = loaded().await;
    with_many_series(&store).await;
    with_a_large_bucket(&store).await;
    let commits = async |store: &Arc<FaultyStore>| table(store, "r_hour").await.metadata().snapshots().count();
    let before = commits(&store).await;
    for limit in [1 << 30, 4 << 20, 64 << 10] {
        let (sql, option) = (store.fork(), store.fork());
        let session = Session::new(reopen(&sql));
        session.sql(&format!("SET timelake.memory_limit = '{limit}'")).await.unwrap();
        let refreshed = session.sql("REFRESH MATERIALIZED ROLLUP iot.r_hour").await;
        let storage = Storage::from_store(option.clone(), "memory://test").refresh_within(limit);
        let lake = Lake::with_storage(storage, "memory://test/wh");
        let name = "iot.r_hour".parse().unwrap();
        let with_option = refresh(&lake, &name, None, RollupRefresh::Always, None, Limits::default()).await;
        crate::flush().await;
        for (store, done) in [(&sql, refreshed.map(|_| ())), (&option, with_option.map(|_| ()))] {
            if limit == 64 << 10 {
                assert!(matches!(done, Err(Error::LimitExceeded(_))), "{done:?}");
                assert_eq!(commits(store).await, before);
                continue;
            }
            done.unwrap();
            assert_eq!(commits(store).await - before, 1, "{limit} bytes");
            check_answers(store, &format!("{limit} bytes")).await;
        }
    }
}

/// If a step fails, the ones before it are in the report, and count towards the limit of all rollups together.
#[tokio::test(flavor = "multi_thread")]
async fn the_steps_before_one_that_fails_count() {
    // How many values the hours have is estimated by their files, which have a month each.
    let _today = AnotherToday::fixed();
    let store = loaded().await;
    with_a_large_bucket(&store).await;
    let storage = Storage::from_store(store.clone(), "memory://test").refresh_in(3).refresh_within(64 << 10);
    let raw = Lake::with_storage(storage, "memory://test/wh").table("iot.r").await.unwrap();
    // Enough for the large bucket after the nine days, but only once.
    let limit = 4 * 40_000 + 300;
    let done = refresh_all(&raw, &part(limit), &[]).await;
    crate::flush().await;
    let failed: Vec<_> = done.failed.iter().map(|(name, _)| name.to_string()).collect();
    assert_eq!(failed, ["iot.r_hour"], "{:?}", done.failed);
    assert!(matches!(done.failed[0].1, Error::LimitExceeded(_)), "{:?}", done.failed);
    assert!(done.more && done.rollups >= 1 && done.rows >= 27, "{done:?}");
    assert!(back_to(&store, "r_hour").await.is_some());
    check_answers(&store, "a failed step").await;

    // The limit is for four days. The version that says that there are steps gets through, and so do two days, but no
    // commit after them. What is left is less than a day of the hours that the next rollup reads.
    let store = loaded().await;
    let begun = table(&store, "r_hour").await.version();
    store.fail(Op::Put, &format!("iot/r_hour/metadata/v{}.metadata.json", begun + 4));
    let storage = Storage::from_store(store.clone(), "memory://test").refresh_in(3);
    let raw = Lake::with_storage(storage, "memory://test/wh").table("iot.r").await.unwrap();
    let done = refresh_all(&raw, &part(4 * OF_A_DAY), &[]).await;
    crate::flush().await;
    store.heal();
    assert_eq!(done.failed.len(), 1, "{:?}", done.failed);
    assert_eq!(back_to(&store, "r_hour").await, Some(6), "{done:?}");
    assert!(done.more && done.rows == 6, "{done:?}");
    check_answers(&store, "a failed commit").await;
}

/// How many rows the queries for `part` give within `memory`, and how many of them were too large.
async fn computed_within(store: &Arc<FaultyStore>, memory: u64, part: Part) -> crate::Result<(usize, usize)> {
    let (raw, rollup) = (table(store, "r").await, table(store, "r_hour").await);
    let def = Definition::of(&rollup)?;
    let session = crate::query::refresh_session(&raw, rollup.name(), Some(memory)).await?;
    let work = Work::new(&raw, &def, session, ROWS_AT_ONCE, Some(memory));
    let (mut parts, mut rows, mut too_many) = (vec![part], 0, 0);
    while let Some(part) = parts.pop() {
        match work.compute(&part).await? {
            Computed::Rows(some) => rows += some.iter().map(RecordBatch::num_rows).sum::<usize>(),
            Computed::TooMany(first, others) => {
                parts.extend([others, first]);
                too_many += 1;
            }
        }
    }
    Ok((rows, too_many))
}

/// If a query needs more memory than there is, its buckets are computed in parts, down to a single one. If that is still
/// too much, the error says what to change.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_needs_too_much_memory_is_cut() {
    let store = loaded().await;
    with_many_series(&store).await;
    let part = || Part::whole(Some(days_ago(14)..days_ago(4)));
    let (rows, too_many) = computed_within(&store, 1 << 30, part()).await.unwrap();
    assert!(rows > 18_000 && too_many == 0, "{rows} rows, {too_many}");
    // Temporary files are enough at first.
    assert_eq!(computed_within(&store, 256 << 10, part()).await.unwrap(), (rows, 0));
    let few = computed_within(&store, 64 << 10, part()).await.unwrap();
    assert!(few.0 == rows && few.1 > 0, "{few:?}");
    assert_eq!(computed_within(&store, 1 << 10, part()).await.unwrap().0, rows);
    with_a_large_bucket(&store).await;
    let one = || Part::whole(Some(days_ago(20) + 3 * HOUR..days_ago(20) + 4 * HOUR));
    assert_eq!(computed_within(&store, 4 << 20, one()).await.unwrap(), (40_000, 0));
    let e = computed_within(&store, 64 << 10, one()).await.unwrap_err().to_string();
    assert!(e.contains("timelake_refresh_memory_bytes") && e.contains("timelake.memory_limit"), "{e}");
}

/// A file that is merged after the first step can have rows of the load and later ones, and it counts as the latest of
/// them. None is missed, whether its bucket is done or not.
#[tokio::test(flavor = "multi_thread")]
async fn files_that_are_merged_between_steps_lose_no_row() {
    let store = loaded().await;
    maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
    table(&store, "r").await.append(&[days(&[12, 6], 9, &[4])], no_maintenance()).await.unwrap();
    crate::flush().await;
    let compact = MaintainOptions { rollups: RollupRefresh::Never, ..MaintainOptions::default() };
    let (_, merged) = table(&store, "r").await.maintain(compact).await.unwrap();
    crate::flush().await;
    assert!(merged.partitions_compacted > 0);
    check_answers(&store, "merged").await;
    finish(&store, 4 * OF_A_DAY, "merged").await;
    check_buckets(&store, "merged").await;
}

/// Each append brings a reading of today and a late one, and all of them together compute less than half of what the
/// load brought: the rollups catch up nevertheless.
#[tokio::test(flavor = "multi_thread")]
async fn rollups_catch_up_with_a_load_while_appends_go_on() {
    let store = loaded().await;
    let load = table(&store, "r").await.current_snapshot().unwrap().sequence_number();
    let mut appends = 0;
    while reflected(&table(&store, "r_week").await) < load {
        let late = (days_ago(13 - appends % 9) + 7 * HOUR, 9, 1.0);
        let rows = batch(&[(days_ago(0) + HOUR + appends, 1, 2.0), late]);
        table(&store, "r").await.append(&[rows], no_maintenance()).await.unwrap();
        crate::flush().await;
        maintain_with(&store, part(2 * OF_A_DAY)).await.unwrap();
        check_answers(&store, &format!("append {appends}")).await;
        appends += 1;
        assert!(appends < 60);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_limit_is_for_all_rollups_together() {
    let store = loaded().await;
    // It has room for the first one, and for no more than a part of the next.
    let report = maintain_with(&store, part(10 * OF_A_DAY)).await.unwrap();
    assert!(report.more_to_refresh && report.rollups_refreshed <= 2, "{report:?}");
    assert!(finish(&store, 10 * OF_A_DAY, "").await <= 4);
    check_buckets(&store, "").await;
}

/// Without time, a run takes one step, and the runs after it all others.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_can_end_a_refresh_by_time() {
    let store = loaded().await;
    let options = MaintainOptions { max_refresh_time: Some(Duration::ZERO), max_values: None, ..part(0) };
    let mut steps = vec![];
    loop {
        let lake =
            Lake::with_storage(Storage::from_store(store.clone(), "memory://test").refresh_in(3), "memory://test/wh");
        let raw = lake.table("iot.r").await.unwrap();
        let (_, report) = raw.maintain(options.clone()).await.unwrap();
        crate::flush().await;
        check_answers(&store, &format!("{steps:?}")).await;
        steps.push(report.rollup_rows);
        if !report.more_to_refresh {
            break;
        }
        assert!(steps.len() < 40, "no end");
    }
    assert!(steps.len() > 9 && steps.iter().all(|rows| *rows < 60), "{steps:?}");
    check_buckets(&store, "all").await;
}

/// Without time, a refresh takes one step in all, also if another one commits right after it, so that it looks again
/// at what is left.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_that_lost_takes_no_step_after_its_time() {
    let store = loaded().await;
    let step = |store: &Arc<FaultyStore>| {
        let storage = Storage::from_store(store.clone(), "memory://test").refresh_in(3);
        tokio::spawn(async move {
            let lake = Lake::with_storage(storage, "memory://test/wh");
            let limits = Limits { until: Some(Instant::now()), ..Limits::default() };
            let name = "iot.r_hour".parse().unwrap();
            refresh(&lake, &name, None, RollupRefresh::Always, None, limits).await.unwrap()
        })
    };
    // The version before the first step says that there are steps.
    let first = table(&store, "r_hour").await.version() + 2;
    let mut commit = store.hold(Op::Put, &format!("iot/r_hour/metadata/v{first}.metadata.json"));
    let run = step(&store);
    commit.arrived().await;
    // After its commit, it looks for a newer version, and finds that of the other one.
    let mut look = store.hold(Op::Get, &format!("iot/r_hour/metadata/v{}.metadata.json", first + 1));
    commit.release();
    look.arrived().await;
    let other = step(&store).await.unwrap();
    assert!(other.more && other.rows == 3, "{other:?}");
    look.release();
    let done = run.await.unwrap();
    crate::flush().await;
    assert!(done.more && done.rows == 3, "{done:?}");
    assert_eq!(back_to(&store, "r_hour").await, Some(6));
    check_answers(&store, "two steps").await;
    finish(&store, 4 * OF_A_DAY, "the rest").await;
    check_buckets(&store, "the rest").await;
}

/// The steps of a day each add a file to it. They are merged once, after the last step.
#[tokio::test(flavor = "multi_thread")]
async fn the_rollup_is_compacted_once_for_all_steps() {
    let store = loaded().await;
    table(&store, "r_hour").await.set_properties(&[("compact-min-files", Some("2"))]).await.unwrap();
    let hours: Vec<_> = (0..12).map(|hour| (days_ago(7) + hour * HOUR, 1, 1.0)).collect();
    table(&store, "r").await.append(&[batch(&hours)], no_maintenance()).await.unwrap();
    crate::flush().await;
    let merges = async || {
        let rollup = table(&store, "r_hour").await;
        let of = |s: &&iceberg::spec::SnapshotRef| s.summary().operation == iceberg::spec::Operation::Replace;
        (rollup.metadata().snapshots().filter(of).count(), rollup.metadata().snapshots().count())
    };
    let before = merges().await;
    let lake =
        Lake::with_storage(Storage::from_store(store.clone(), "memory://test").refresh_in(3), "memory://test/wh");
    let name = "iot.r_hour".parse().unwrap();
    refresh(&lake, &name, None, RollupRefresh::Always, None, Limits::default()).await.unwrap();
    crate::flush().await;
    let after = merges().await;
    assert!(after.0 - before.0 == 1 && after.1 - before.1 > 5, "{before:?} {after:?}");
    check_answers(&store, "merged").await;
}

/// Nothing tells how long the first step will take. So with a limit of time, it has a single query, also if the usual step
/// has more.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_step_is_short_if_there_is_a_limit_of_time() {
    let store = loaded().await;
    with_many_series(&store).await;
    // With 4 MB, a query reads about 8000 rows.
    let storage = Storage::from_store(store.clone(), "memory://test").refresh_within(4 << 20);
    let lake = Lake::with_storage(storage, "memory://test/wh");
    let limits = Limits { until: Some(Instant::now()), ..Limits::default() };
    let name = "iot.r_hour".parse().unwrap();
    let first = refresh(&lake, &name, None, RollupRefresh::Always, None, limits).await.unwrap();
    // Of 18,000. How many rows a time has is an estimate.
    assert!(first.more && (1..=12_000).contains(&first.rows), "{} rows", first.rows);
    crate::flush().await;
    check_answers(&store, "after a step").await;
}

/// The setting is for each append, and the next one goes on without waiting for the refresh interval.
#[tokio::test(flavor = "multi_thread")]
async fn appends_go_on_until_a_load_is_refreshed() {
    let set = async |store: &Arc<FaultyStore>, name: &str, key: &str, value: &str| {
        table(store, name).await.set_properties(&[(key, Some(value))]).await.unwrap();
        crate::flush().await;
    };
    let append = async |store: &Arc<FaultyStore>, n: i64| {
        let row = batch(&[(days_ago(0) + 2 * HOUR + n, 1, 1.0)]);
        table(store, "r").await.append(&[row], AppendOptions::default()).await.unwrap();
        crate::flush().await;
    };
    for (limit, appends) in [("48", 2..12), ("off", 0..1)] {
        let store = loaded().await;
        set(&store, "r", "inline-maintenance-values", limit).await;
        for (name, _) in WIDTHS {
            set(&store, name, "rollup-refresh-interval", "0s").await;
        }
        append(&store, 0).await;
        for (name, _) in WIDTHS {
            set(&store, name, "rollup-refresh-interval", "1h").await;
        }
        let load = table(&store, "r").await.current_snapshot().unwrap().sequence_number() - 1;
        let mut more = 0;
        while reflected(&table(&store, "r_hour").await) < load {
            more += 1;
            append(&store, more).await;
            check_answers(&store, &format!("{limit}, append {more}")).await;
            assert!(more < 100);
        }
        assert!(appends.contains(&more), "{limit}: {more}");
    }
}

/// The refresh of an append waits before its commit until another one has done all. It reports what it computed for
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_that_loses_reports_what_it_threw_away() {
    let store = loaded().await;
    let held = store.hold(Op::Put, "iot/r_hour/metadata/*.metadata.json");
    let late = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { maintain_with(&store, part(10 * OF_A_DAY)).await.unwrap() })
    };
    let mut held = held;
    held.arrived().await;
    let first = refresh_only(&store).await;
    held.release();
    let late = late.await.unwrap();
    assert!(first.rows_lost == 0 && late.rollup_rows == 0 && !late.more_to_refresh, "{late:?}");
    assert!(late.rows_lost >= 27, "{late:?}");
    assert!(!late.is_noop());
    check_buckets(&store, "").await;
}

/// A refresh waits before its commit with rows of an older version, while another one makes a part from a newer one. A
/// file from between the two is in no bucket that the slow one wrote, and its rows aren't missed.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_refresh_does_not_pass_for_a_newer_one() {
    for values in [Some(4 * OF_A_DAY), None] {
        let store = loaded().await;
        let mut held = store.hold(Op::Put, "iot/r_hour/metadata/*.metadata.json");
        let slow = {
            let (store, options) = (Arc::clone(&store), MaintainOptions { max_values: values, ..part(0) });
            tokio::spawn(async move { maintain_with(&store, options).await })
        };
        held.arrived().await;
        // Late readings in the oldest and the newest days of the load.
        table(&store, "r").await.append(&[days(&[13, 5], 9, &[4])], no_maintenance()).await.unwrap();
        crate::flush().await;
        maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
        held.release();
        slow.await.unwrap().unwrap();
        let case = format!("limit {values:?}");
        check_answers(&store, &case).await;
        finish(&store, 4 * OF_A_DAY, &case).await;
        check_buckets(&store, &case).await;
    }
}

/// A refresh waits before its commit, while a later row comes, and another refresh takes a step with it. If the first one
/// committed, nothing would tell that the rollup has the row, and it would stay after a rollback.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_refresh_does_not_hide_the_rows_of_a_step() {
    for values in [Some(4 * OF_A_DAY), None] {
        let store = loaded().await;
        let before = table(&store, "r").await.current_snapshot().unwrap().snapshot_id();
        let options = MaintainOptions { max_values: values, ..part(0) };
        let (slow, gate) = waiting(&store, "r_hour", options).await;
        // Of today, where the slow one has nothing to compute.
        table(&store, "r").await.append(&[days(&[0], 9, &[4])], no_maintenance()).await.unwrap();
        crate::flush().await;
        maintain_with(&store, part(2 * OF_A_DAY)).await.unwrap();
        gate.expect("it has something to commit").release();
        slow.await.unwrap().unwrap();
        table(&store, "r").await.rollback(before).await.unwrap();
        crate::flush().await;
        let case = format!("limit {values:?}");
        check_answers(&store, &case).await;
        finish(&store, 4 * OF_A_DAY, &case).await;
        check_buckets(&store, &case).await;
    }
}

/// A reader that has loaded the raw table, and not yet its rollups, when a load comes and a part of it is refreshed.
/// Its answers are those of the version that it has.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_of_an_older_version_gets_no_newer_rows() {
    let store = refreshed(&[20, 0]).await;
    let session = Session::new(reopen(&store));
    let run = async |sql: &str| {
        let rows = session.sql(sql).await.unwrap().collect().await.unwrap();
        datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string()
    };
    // Only the rollup by hour gets a step.
    let hours_and_rows = "SELECT time_bucket(INTERVAL '1 hour', time) AS b, count(*) FROM iot.r GROUP BY b ORDER BY b";
    run("SET timelake.version_check_interval = '1h'").await;
    run("SET timelake.rollup_routing = false").await;
    let before = run(hours_and_rows).await;
    // Today is a day that the reader has rows of, so nothing but the versions tells that the rollup has others.
    let ages: Vec<i64> = [0].into_iter().chain(5..14).collect();
    table(&store, "r").await.append(&[days(&ages, 5, &[1, 2, 3])], no_maintenance()).await.unwrap();
    crate::flush().await;
    let report = maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
    assert!(report.more_to_refresh && report.rollup_rows > 0, "{report:?}");
    run("SET timelake.rollup_routing = true").await;
    assert_eq!(run(hours_and_rows).await, before);
}

/// Maintenance with `options` that waits at its first write of the metadata of `iot.<name>`. The gate is `None` if it
/// ended before.
async fn waiting(
    store: &Arc<FaultyStore>,
    name: &str,
    options: MaintainOptions,
) -> (tokio::task::JoinHandle<Result<MaintainReport>>, Option<Held>) {
    let mut held = store.hold(Op::Put, &format!("iot/{name}/metadata/*.metadata.json"));
    let run = {
        let store = Arc::clone(store);
        tokio::spawn(async move { maintain_with(&store, options).await })
    };
    let ended = async {
        while !run.is_finished() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let arrived = tokio::select! { _ = held.arrived() => true, () = ended => false };
    (run, arrived.then_some(held))
}

/// While a refresh waits for its commit, late readings come, another one makes parts with them, and a third one computes
/// the rest, `last`. Before that one commits, the first one brings its buckets, which lack the late readings.
async fn overtaken(store: &Arc<FaultyStore>, name: &str, late: &RecordBatch, last: Option<u64>) {
    let (first, gate) = waiting(store, name, part(4 * OF_A_DAY)).await;
    table(store, "r").await.append(std::slice::from_ref(late), no_maintenance()).await.unwrap();
    crate::flush().await;
    maintain_with(store, part(4 * OF_A_DAY)).await.unwrap();
    let (third, last_gate) = waiting(store, name, MaintainOptions { max_values: last, ..part(0) }).await;
    if let Some(gate) = gate {
        gate.release();
    }
    first.await.unwrap().unwrap();
    if let Some(gate) = last_gate {
        gate.release();
    }
    third.await.unwrap().unwrap();
    // A gate that nothing came to would hold the next one.
    store.open_gates();
}

#[tokio::test(flavor = "multi_thread")]
async fn older_buckets_that_come_before_the_commit_of_the_rest_are_computed_again() {
    let store = loaded().await;
    overtaken(&store, "r_hour", &days(&[13, 5], 9, &[4]), None).await;
    check_answers(&store, "").await;
    check_buckets(&store, "").await;
    let (raw, rollup) = (table(&store, "r").await, table(&store, "r_hour").await);
    assert_eq!(reflected(&rollup), raw.current_snapshot().unwrap().sequence_number());
}

/// Between two steps, another program corrects the oldest days, and deletes the next one, in commits that don't say who
/// made them. That isn't taken for a retention of 0.7.0, whose days a refresh would leave as they are: neither for days
/// that are done, nor for the others, nor if there is a step between the two.
#[tokio::test(flavor = "multi_thread")]
async fn a_correction_and_a_delete_between_two_steps_are_not_taken_for_a_retention() {
    // The first step goes back to day 8.
    for (corrected, deleted) in [(&[13][..], 12), (&[13, 12, 11, 10, 9, 8, 7], 6)] {
        for step_between in [false, true] {
            let case = format!("deleted: {deleted}, a step between: {step_between}");
            let store = refreshed(&[0]).await;
            // With the index of the snapshot before, a delete that loses it shows that it is another program's.
            let ages: Vec<i64> = (5..14).collect();
            append_without_index(&table(&store, "r").await, &[days(&ages, 5, &[1, 2, 3])]).await;
            crate::flush().await;
            let step = async || {
                let report = maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
                assert_eq!(report.partitions_taken_for_dropped, Vec::<String>::new(), "{case}");
                report
            };
            assert!(step().await.more_to_refresh, "{case}");
            assert_eq!(back_to(&store, "r_hour").await, Some(8), "{case}");

            for age in corrected {
                let rows = batch(&[1, 2].map(|device| (days_ago(*age), device, 1000.0)));
                replace_as(&store, &[*age], ("overwrite", false), |_| true, &[rows]).await;
            }
            check_answers(&store, &case).await;
            if step_between {
                step().await;
                check_answers(&store, &case).await;
            }
            replace_as(&store, &[deleted], ("delete", false), |_| true, &[]).await;
            check_answers(&store, &case).await;
            for run in 0.. {
                assert!(run < 200, "no end, {case}");
                let more = step().await.more_to_refresh;
                check_answers(&store, &case).await;
                if !more {
                    break;
                }
            }
            check_buckets(&store, &case).await;
        }
    }
}

/// Makes the newest commit of the rollups one of a Timelake that knows of no parts: 0.7.0.
async fn without_note(store: &Arc<FaultyStore>) {
    for (name, _) in WIDTHS {
        let rollup = table(store, name).await;
        if rollup.current_snapshot().is_some() {
            change_newest(&rollup, |entries| {
                entries.remove(summary::ROLLUP_PROGRESS);
            })
            .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_after_a_part_leaves_none_of_its_rows() {
    for note in [true, false] {
        let store = refreshed(&[20, 0]).await;
        let before = table(&store, "r").await.current_snapshot().unwrap().snapshot_id();
        let ages: Vec<i64> = (5..14).collect();
        table(&store, "r").await.append(&[days(&ages, 5, &[1, 2, 3])], no_maintenance()).await.unwrap();
        crate::flush().await;
        maintain_with(&store, part(4 * OF_A_DAY)).await.unwrap();
        if !note {
            without_note(&store).await;
        }
        table(&store, "r").await.rollback(before).await.unwrap();
        crate::flush().await;
        let case = format!("note: {note}");
        check_answers(&store, &case).await;
        assert!(!unused(&store).await.is_empty(), "{case}");
        finish(&store, 4 * OF_A_DAY, &case).await;
        check_buckets(&store, &case).await;
        check_answers(&store, &case).await;
        assert_eq!(unused(&store).await, Vec::<String>::new(), "{case}");
    }
}

/// A retention drops the partitions of `iot.r` that are older than `days`. No rollup is refreshed.
async fn drop_older(store: &Arc<FaultyStore>, days: i64) {
    let set = async |retention: Option<&str>| {
        table(store, "r").await.set_properties(&[("retention", retention)]).await.unwrap();
        crate::flush().await;
    };
    set(Some(&format!("{days}d"))).await;
    let o = MaintainOptions { rollups: RollupRefresh::Never, compact: false, expire: false, ..Default::default() };
    maintain_with(store, o).await.unwrap();
    set(None).await;
}

/// The day of [`new_rollups`] that was dropped, and has a late reading.
const DROPPED_AGE: i64 = 19;

/// Rollups that no refresh has seen yet, of a table with readings of the days `ages`. It has dropped older ones, and one
/// of those has got a late reading.
async fn new_rollups(ages: &[i64]) -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    let o = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
    let raw = lake.create_table("iot.r", &schema(), o).await.unwrap();
    for (name, width) in WIDTHS {
        answer(&Session::new(lake.clone()), &create_rollup(name, width)).await.unwrap();
    }
    let ages = [&[DROPPED_AGE + 1, DROPPED_AGE, DROPPED_AGE - 1], ages].concat();
    raw.append(&[days(&ages, 0, &[1, 2, 3])], no_maintenance()).await.unwrap();
    crate::flush().await;
    drop_older(&store, DROPPED_AGE - 3).await;
    table(&store, "r").await.append(&[days(&[DROPPED_AGE], 1, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    assert!(table(&store, "r").await.contract().dropped_before.is_some());
    store
}

/// Goes back to the version `to` of `iot.r`.
async fn go_back(store: &Arc<FaultyStore>, to: &Table) {
    table(store, "r").await.rollback(to.current_snapshot().unwrap().snapshot_id()).await.unwrap();
    crate::flush().await;
}

/// The first refresh takes the late readings of a dropped day. So it does if it stops halfway, and the raw table goes
/// back before the next part. A late reading that is gone then leaves no bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_in_a_first_refresh_leaves_no_bucket_out() {
    for goes_back in [false, true] {
        let store = new_rollups(&[6, 5, 4, 3, 2, 1]).await;
        let case = format!("goes back: {goes_back}");
        maintain_with(&store, part(2 * OF_A_DAY)).await.unwrap();
        let before = table(&store, "r").await;
        // Of a device that has no other reading there.
        let new = concat_batches(&days(&[0], 1, &[1]).schema(), &[days(&[0], 1, &[1]), days(&[DROPPED_AGE], 2, &[4])]);
        before.append(&[new.unwrap()], no_maintenance()).await.unwrap();
        crate::flush().await;
        maintain_with(&store, part(2 * OF_A_DAY)).await.unwrap();
        assert!(back_to(&store, "r_hour").await.is_some(), "halfway, {case}");
        if goes_back {
            go_back(&store, &before).await;
        }
        check_answers(&store, &case).await;
        finish(&store, 2 * OF_A_DAY, &case).await;
        check_answers(&store, &case).await;
        check_buckets(&store, &case).await;
    }
}

/// The raw table goes back in the middle of a first refresh, and then a retention drops days that the refresh was
/// through with. Their buckets stay: only late readings are left of those days, and what is left out is counted.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_refresh_keeps_the_buckets_of_days_dropped_since() {
    for note in [true, false] {
        let store = new_rollups(&[12, 11, 10, 9, 6, 2]).await;
        let end = crate::Chunk::Day.label(i32::try_from(days_ago(8) / DAY).unwrap());
        let of_dropped_days = async || {
            let rows = stored(&store, "r_hour").await;
            rows.lines().filter(|l| l.starts_with("| 2") && l[2..] < *end).map(String::from).collect::<BTreeSet<_>>()
        };
        let before = table(&store, "r").await;
        before.append(&[days(&[0], 1, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        while back_to(&store, "r_hour").await.is_none_or(|age| age < 10) {
            maintain_with(&store, part(2 * OF_A_DAY)).await.unwrap();
        }
        if !note {
            without_note(&store).await;
        }
        let done = of_dropped_days().await;
        assert!(done.len() >= 6, "{done:?}");
        go_back(&store, &before).await;
        drop_older(&store, 8).await;
        table(&store, "r").await.append(&[days(&[10], 0, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let case = format!("note: {note}");
        check_answers(&store, &case).await;
        let mut skipped = 0;
        for run in 0.. {
            let report = maintain_with(&store, part(9 * OF_A_DAY)).await.unwrap();
            skipped += report.rollup_rows_skipped;
            if !report.more_to_refresh {
                break;
            }
            assert!(run < 30, "no end, {case}");
        }
        check_answers(&store, &case).await;
        let now = of_dropped_days().await;
        assert!(done.is_subset(&now), "{case}: {:?}", done.difference(&now).collect::<Vec<_>>());
        assert!(skipped > 0, "{case}");
    }
}

/// Appends, loads, late readings, corrections, deletes, expiries, rollbacks, retention, compaction, programs that know
/// of no parts, two refreshes at once, and killed ones come in any order, and a part of what is due is refreshed in
/// between. In a third of the runs, the rollups are new, so that the first refresh is one of those.
#[tokio::test(flavor = "multi_thread")]
async fn parts_and_changes_agree_in_any_order() {
    // Others with `FIRST_HISTORY=1000`, and more with `TIMELAKE_TEST_SEEDS=300`.
    let var = |name: &str, or: u64| std::env::var(name).ok().and_then(|n| n.parse().ok()).unwrap_or(or);
    let first = var("FIRST_HISTORY", 0);
    let histories = first..first + var("TIMELAKE_TEST_SEEDS", 16);
    println!("histories {histories:?}");
    let mut seeds = futures::stream::StreamExt::buffer_unordered(
        futures::stream::iter(histories.map(|seed| tokio::spawn(any_order(seed)))),
        crate::testing::half_of_the_cores(),
    );
    while let Some(run) = futures::stream::StreamExt::next(&mut seeds).await {
        run.unwrap();
    }
}

async fn any_order(seed: u64) {
    let mut rng = SeededRng::new(seed ^ 0x9A27);
    let mut pick = move |n: usize| usize::try_from(rng.next_u64()).unwrap() % n;
    let mut firsts = (seed % 3 == 1).then(Firsts::default);
    let store = if firsts.is_some() { new_rollups(&[9, 8, 6, 0]).await } else { refreshed(&[9, 8, 6, 0]).await };
    super::deleted_rows::append_one(&store).await;
    let dropped = async || table(&store, "r").await.contract().dropped_before;
    let dropped_at_first = dropped().await;
    // Half of the runs are of a table that gets new and late rows before each refresh.
    let stream = pick(2) == 0;
    let mut case = format!("seed {seed}, appends before each refresh: {stream}");
    for n in 0..14 {
        let step = pick(if firsts.is_some() { 16 } else { 15 });
        let what = match step {
            0..=7 => random_step(&store, step, &mut pick).await,
            15 => {
                let age = i64::try_from(8 + pick(9)).unwrap();
                drop_older(&store, age).await;
                format!("dropped what is older than {age} days")
            }
            step => Box::pin(step_in_parts(&store, step, &mut pick)).await,
        };
        case = format!("{case}\n{step}: {what}");
        check_answers(&store, &case).await;
        if let Some(firsts) = &mut firsts {
            // Without the note, nothing tells that it was the first refresh.
            firsts.has_notes &= !matches!(step, 10 | 11);
            firsts.check(&store, dropped().await == dropped_at_first, &case).await;
        }
        if pick(3) > 0 {
            if stream {
                let late = (days_ago(i64::try_from(pick(12)).unwrap()) + 7 * HOUR + n, 9, 1.0);
                let rows = batch(&[(days_ago(0) + HOUR + n, 1, 2.0), late]);
                table(&store, "r").await.append(&[rows], no_maintenance()).await.unwrap();
                crate::flush().await;
            }
            let values = [1, 40, 400][pick(3)];
            let report = maintain_with(&store, part(values)).await.unwrap();
            case = format!("{case}\n   {values} values, {}", describe(&report));
            check_answers(&store, &case).await;
            if let Some(firsts) = &mut firsts {
                firsts.check(&store, dropped().await == dropped_at_first, &case).await;
            }
        }
    }
    finish(&store, [40, 400][pick(2)], &case).await;
    check_answers(&store, &case).await;
    if let Some(firsts) = &mut firsts {
        firsts.check(&store, dropped().await == dropped_at_first, &case).await;
    }
    assert_eq!(unused(&store).await, Vec::<String>::new(), "{case}");
    let from = table(&store, "r").await.contract().dropped_before.unwrap_or(-FAR);
    // A bucket of a week can have dropped days.
    let from = if from <= 0 { from } else { from + 7 * DAY };
    let first = if from <= 0 { String::new() } else { crate::Chunk::Day.label(i32::try_from(from / DAY).unwrap()) };
    for (name, _) in WIDTHS {
        let rest = |rows: String| -> Vec<String> {
            let rows = rows.lines().filter(|l| l.starts_with("| 2") && l[2..] >= *first);
            rows.map(|l| l.split_whitespace().collect::<Vec<_>>().join(" ")).collect()
        };
        assert_eq!(rest(stored(&store, name).await), rest(created_now(&store, name).await), "{name}, {case}");
    }
}

/// Which of the [`new_rollups`] have had their first refresh.
struct Firsts {
    done: HashSet<&'static str>,
    /// Whether the late reading of the dropped day has been there all the time.
    is_there: bool,
    has_notes: bool,
}

impl Default for Firsts {
    fn default() -> Self {
        Self { done: HashSet::new(), is_there: true, has_notes: true }
    }
}

impl Firsts {
    /// A rollup has the late reading of the day that was dropped before it was created, once its first refresh is through,
    /// if the table had the reading all the time and has dropped nothing else (`same_drop`).
    async fn check(&mut self, store: &Arc<FaultyStore>, same_drop: bool, case: &str) {
        let count = async |sql: String| {
            let s = Session::new(reopen(store));
            s.sql("SET timelake.rollup_routing = false").await.unwrap();
            let rows = s.sql(&sql).await.unwrap().collect().await.unwrap();
            super::tests::integers(&rows[0], 0)[0]
        };
        let end = days_ago(DROPPED_AGE - 1);
        let late = format!("SELECT count(*) FROM iot.r WHERE time < to_timestamp_micros({end})");
        self.is_there &= count(late).await == 1;
        for (name, _) in WIDTHS {
            let rollup = table(store, name).await;
            if self.done.contains(name) || Reflects::of(&rollup).and_then(Reflects::sequence).is_none() {
                continue;
            }
            self.done.insert(name);
            if self.is_there && self.has_notes && same_drop {
                let has = format!("SELECT count(*) FROM iot.{name} WHERE bucket < to_timestamp_micros({end})");
                assert!(count(has).await > 0, "{name} lacks the late reading, {case}");
            }
        }
    }
}

fn describe(report: &MaintainReport) -> String {
    let more = if report.more_to_refresh { ", more to do" } else { "" };
    format!("{} rows of {} rollups{more}", report.rollup_rows, report.rollups_refreshed)
}

/// One step of [`any_order`], and what it was.
async fn step_in_parts(store: &Arc<FaultyStore>, step: usize, pick: &mut impl FnMut(usize) -> usize) -> String {
    let raw = table(store, "r").await;
    let values = [1, 40, 400][pick(3)];
    match step {
        8 => {
            let (first, n) = (i64::try_from(1 + pick(9)).unwrap(), i64::try_from(1 + pick(9)).unwrap());
            let ages: Vec<i64> = (first..first + n).collect();
            let minute = i64::try_from(pick(3)).unwrap();
            raw.append(&[days(&ages, minute, &[1, 2, 3])], no_maintenance()).await.unwrap();
            crate::flush().await;
            format!("a load of the days {ages:?}, at minute {minute}")
        }
        9 => {
            let ids: Vec<i64> = raw.metadata().snapshots().map(|s| s.snapshot_id()).collect();
            let id = ids[pick(ids.len())];
            let done = raw.rollback(id).await.is_ok();
            crate::flush().await;
            format!("back to snapshot {id}: {done}")
        }
        10 => {
            // The rollups' files are merged, too, by a program that writes no note.
            refresh_only(store).await;
            without_note(store).await;
            "refreshed by a program that knows of no parts".into()
        }
        11 => {
            for (name, _) in WIDTHS {
                let o =
                    MaintainOptions { rollups: RollupRefresh::Never, retention: false, ..MaintainOptions::default() };
                table(store, name).await.maintain(o).await.unwrap();
            }
            crate::flush().await;
            let note = pick(2) == 0;
            if !note {
                without_note(store).await;
            }
            format!("rollups compacted, and the note stays: {note}")
        }
        12 => {
            let (a, b) = tokio::join!(maintain_with(store, part(values)), maintain_with(store, part(400)));
            format!("two at once, {values} and 400 values: {}, {}", describe(&a.unwrap()), describe(&b.unwrap()))
        }
        13 => {
            let (name, last) = (WIDTHS[pick(3)].0, [None, Some(400)][pick(2)]);
            let ages: Vec<i64> = (0..=pick(3)).map(|_| i64::try_from(pick(18)).unwrap()).collect();
            let minute = i64::try_from(4 + pick(3)).unwrap();
            overtaken(store, name, &days(&ages, minute, &[4]), last).await;
            format!(
                "late readings of the days {ages:?}, minute {minute}, while refreshes of {name} overtake each other, {last:?}"
            )
        }
        _ => {
            if pick(2) == 0 {
                // By a process with short steps, killed after some.
                let (request, rows_at_once) = (1 + pick(200), [1, 3, ROWS_AT_ONCE][pick(3)]);
                let mut held = store.hold_request(request);
                let run = tokio::spawn(in_steps(Arc::clone(store), rows_at_once));
                let ended = async {
                    while !run.is_finished() {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                };
                let killed = tokio::select! { _ = held.arrived() => true, () = ended => false };
                run.abort();
                let _ = run.await;
                std::mem::drop(held);
                store.cut(None);
                crate::flush().await;
                return format!(
                    "a refresh in steps, {rows_at_once} rows at once, killed at request {request}: {killed}"
                );
            }
            let request = 1 + pick(120);
            let mut held = store.hold_request(request);
            let run = {
                let store = Arc::clone(store);
                tokio::spawn(async move { maintain_with(&store, part(values)).await })
            };
            let ended = async {
                while !run.is_finished() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            };
            let killed = tokio::select! { _ = held.arrived() => true, () = ended => false };
            run.abort();
            let _ = run.await;
            // It can be one of a write in the background, which goes on.
            std::mem::drop(held);
            store.cut(None);
            crate::flush().await;
            format!("a refresh of {values} values, killed at request {request}: {killed}")
        }
    }
}
