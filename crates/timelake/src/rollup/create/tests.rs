//! Tests of creations that stop, that only define a rollup, and that others go on with (#777).

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use timelake_format::maintain::MaintainOptions;

use super::super::deleted_rows::{
    HOUR, Parent, change_rows, check_buckets, created_now, expired_by_others, expired_by_timelake, of_day,
    refresh_only, unused,
};
use super::super::tests::{
    WIDTHS, before_retention, check_answers, create_rollup, days, days_ago, maintain, maintain_with, stored,
};
use super::*;
use crate::storage::Storage;
use crate::testing::{
    Cut, FaultyStore, Op, answer, batch, each_way, half_of_the_cores, no_maintenance, reopen, write_properties,
};
use crate::{AppendOptions, MaintainReport, Session};

/// Whoever comes next goes on at once with a creation that was stopped.
const AT_ONCE: &str = "WITH (rollup_create_timeout = '0s')";

/// `iot.r` with readings of eight days in two appends, and without a rollup.
async fn raw() -> Arc<FaultyStore> {
    before_retention(&[], "3650d", &[20, 12, 11, 6], &[5, 2, 1, 0]).await
}

/// A process whose refreshes take a step for each day, or each bucket if that is longer.
fn in_steps(store: &Arc<FaultyStore>) -> Lake {
    Lake::with_storage(Storage::from_store(store.clone(), "memory://test").refresh_in(3), "memory://test/wh")
}

/// The rows that `sql` gives, run by a process whose refreshes have steps.
async fn run(store: &Arc<FaultyStore>, sql: &str) -> Result<String> {
    let done = answer(&Session::new(in_steps(store)), sql).await;
    crate::flush().await;
    done
}

fn if_not_exists(name: &str, width: &str) -> String {
    create_rollup(name, width).replace("ROLLUP iot", "ROLLUP IF NOT EXISTS iot")
}

async fn table(store: &Arc<FaultyStore>, name: &str) -> Table {
    reopen(store).table(&format!("iot.{name}")).await.unwrap()
}

/// The rollups that a maintenance of `iot.<name>` calls unfinished, without a refresh, and why.
async fn named(store: &Arc<FaultyStore>, name: &str) -> Vec<(String, String)> {
    let o = MaintainOptions { rollups: RollupRefresh::Never, compact: false, expire: false, ..Default::default() };
    let (_, report) = table(store, name).await.maintain(o).await.unwrap();
    crate::flush().await;
    report.rollups_unfinished.into_iter().map(|of| (of.rollup, of.reason)).collect()
}

/// What goes on with a creation that was stopped.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Next {
    Maintain,
    Create,
    Refresh,
}

/// What happens to `iot.r` before that.
#[derive(Clone, Copy, Debug)]
enum Meanwhile {
    Nothing,
    /// Late readings, some of them corrections, and deletes, whose snapshots expire.
    Changes,
    /// Its retention drops four days, and late readings come for one of them.
    Drops,
}

impl Meanwhile {
    async fn happen(self, store: &Arc<FaultyStore>) {
        let append = async |rows| {
            table(store, "r").await.append(&[rows], no_maintenance()).await.unwrap();
            crate::flush().await;
        };
        match self {
            Self::Nothing => {}
            Self::Changes => {
                append(days(&[12, 2], 7, &[1, 3])).await;
                append(batch(&[(days_ago(5), 1, 9.0)])).await;
                change_rows(store, |t, d| d == 2 && (of_day(t, 11) || of_day(t, 1)), &[]).await;
                append(days(&[0], 9, &[1])).await;
                expired_by_timelake(store).await;
            }
            Self::Drops => {
                let t = table(store, "r").await;
                t.set_properties(&[("retention", Some("8d"))]).await.unwrap();
                crate::flush().await;
                // This doesn't refresh, so it says that rows are lost to a rollup that is there.
                let o = MaintainOptions { rollups: RollupRefresh::Never, ..MaintainOptions::default() };
                assert_eq!(maintain_with(store, o).await.unwrap().partitions_dropped, 3);
                table(store, "r").await.set_properties(&[("retention", None)]).await.unwrap();
                crate::flush().await;
                append(days(&[11], 9, &[1])).await;
            }
        }
    }
}

/// Goes on with the creation of `iot.r_hour` that `cut` stopped. In every state, queries on `iot.r` give what its rows
/// give, and the rollup is either finished, not there, or named.
async fn goes_on(store: &Arc<FaultyStore>, meanwhile: Meanwhile, next: Next, case: &str) {
    check_answers(store, case).await;
    meanwhile.happen(store).await;
    let case = format!("{case}, then {meanwhile:?} and {next:?}");
    check_answers(store, &case).await;
    let there = reopen(store).table("iot.r_hour").await.is_ok();
    let is_listed = !table(store, "r").await.contract().rollups.is_empty();
    match next {
        Next::Maintain => {
            maintain(store).await.unwrap();
            if there && !is_listed {
                // Its raw table doesn't know of it.
                let named = named(store, "r_hour").await;
                assert_eq!(named.len(), 1, "{case}");
                assert!(named[0].0 == "iot.r_hour" && named[0].1.contains("doesn't list it"), "{case}: {named:?}");
                return;
            }
        }
        Next::Create => {
            if is_listed && named(store, "r").await.is_empty() {
                // It does nothing then.
                maintain(store).await.unwrap();
            }
            run(store, &format!("{} {AT_ONCE}", if_not_exists("r_hour", "1 hour"))).await.unwrap();
        }
        Next::Refresh if there => {
            run(store, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
        }
        Next::Refresh => {}
    }
    check_answers(store, &case).await;
    if !there && next != Next::Create {
        return;
    }
    assert_eq!(named(store, "r").await, [], "{case}");
    assert_eq!(named(store, "r_hour").await, [], "{case}");
    assert_eq!(unused(store).await, Vec::<String>::new(), "{case}");
    if !matches!(meanwhile, Meanwhile::Drops) {
        assert_eq!(stored(store, "r_hour").await, created_now(store, "r_hour").await, "{case}");
    }
    // The next readings get in, too.
    table(store, "r").await.append(&[days(&[4], 11, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    maintain(store).await.unwrap();
    check_answers(store, &case).await;
}

/// `CREATE` stops at any of its requests, whether that one takes effect or not, and whether the store works again
/// afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn a_creation_that_stops_is_finished_or_named() {
    let healthy = raw().await;
    let create = format!("{} {AT_ONCE}", create_rollup("r_hour", "1 hour"));
    let whole = healthy.fork();
    whole.cut(None);
    run(&whole, &create).await.unwrap();
    let requests = whole.requests();
    check_answers(&whole, "whole").await;
    let steps = table(&whole, "r_hour").await.metadata().snapshots().count();
    assert!(steps > 4 && requests > 30, "{steps} steps, {requests} requests");

    let runs = futures::stream::iter(1..=requests).map(|request| {
        let (healthy, create) = (Arc::clone(&healthy), create.clone());
        tokio::spawn(async move {
            let stopped = move |store: Arc<FaultyStore>, cut: Cut| {
                let create = create.clone();
                async move {
                    store.cut(Some(cut));
                    let _ = run(&store, &create).await;
                    store.cut(None);
                    // All nine after each cut would take minutes. The requests of each step get all of them.
                    let way = 2 * usize::from(cut.takes_effect) + usize::from(cut.stays_down);
                    let nth = cut.request + way * 2;
                    let meanwhile = [Meanwhile::Nothing, Meanwhile::Changes, Meanwhile::Drops][nth % 3];
                    let next = [Next::Maintain, Next::Create, Next::Refresh][nth / 3 % 3];
                    goes_on(&store, meanwhile, next, &format!("{cut:?}")).await;
                }
            };
            each_way(&healthy, request, stopped).await;
        })
    });
    runs.buffer_unordered(half_of_the_cores()).for_each(|run| async { run.unwrap() }).await;
}

/// Makes `iot.r` a table that doesn't list its rollups, and that has no record that it began with them, as `CREATE` left
/// it in earlier versions until it had computed all.
async fn unlist(store: &Arc<FaultyStore>) {
    let gone = [property::ROLLUPS, property::DROPPED_BEFORE, property::CHANGED_ROWS].map(String::from);
    write_properties(&table(store, "r").await, &[], &gone).await.unwrap();
    crate::flush().await;
}

/// A creation by an earlier version that stopped: the rollup isn't in the list, and has some of its steps, or all.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_an_earlier_version_left_out_is_added() {
    for steps in [0, 1, 3, 100] {
        let store = raw().await;
        run(&store, &format!("{} WITH NO DATA", create_rollup("r_hour", "1 hour"))).await.unwrap();
        for _ in 0..steps {
            let limits = Limits { until: Some(Instant::now()), ..Limits::default() };
            let name = "iot.r_hour".parse().unwrap();
            refresh(&in_steps(&store), &name, None, RollupRefresh::Always, None, limits).await.unwrap();
        }
        crate::flush().await;
        unlist(&store).await;
        for meanwhile in [Meanwhile::Nothing, Meanwhile::Changes, Meanwhile::Drops] {
            for next in [Next::Maintain, Next::Create, Next::Refresh] {
                goes_on(&store.fork(), meanwhile, next, &format!("{steps} steps")).await;
            }
        }
    }
}

/// Timelake 0.7.0 left no name of the raw table's version but that of its snapshot. While that is there, it is the same
/// table. Later, nothing tells.
#[tokio::test]
async fn a_rollup_from_0_7_0_is_added_while_its_snapshot_is_there() {
    let store = raw().await;
    run(&store, &create_rollup("r_hour", "1 hour")).await.unwrap();
    let gone = [property::ROLLUP_SOURCE_UUID, property::ROLLUP_CREATING, property::ROLLUP_CREATED_AFTER];
    write_properties(&table(&store, "r_hour").await, &[], &gone.map(String::from)).await.unwrap();
    crate::flush().await;
    unlist(&store).await;
    let refresh = "REFRESH MATERIALIZED ROLLUP iot.r_hour";
    let late = store.fork();
    run(&store, refresh).await.unwrap();
    assert_eq!(named(&store, "r_hour").await, []);
    check_answers(&store, "added").await;

    table(&late, "r").await.append(&[days(&[0], 3, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    expired_by_timelake(&late).await;
    let e = run(&late, refresh).await.unwrap_err().to_string();
    assert!(e.contains("doesn't list it") && e.contains("Drop the rollup"), "{e}");
    assert_eq!(named(&late, "r_hour").await, [("iot.r_hour".to_string(), e)]);
}

/// Another raw table has the name by now. A rollup of the old one isn't added to it.
#[tokio::test]
async fn a_rollup_of_another_table_is_not_added() {
    let store = raw().await;
    run(&store, &create_rollup("r_hour", "1 hour")).await.unwrap();
    reopen(&store).drop_table("iot.r").await.unwrap();
    let t = reopen(&store).create_table("iot.r", &crate::testing::schema(), crate::testing::opts()).await.unwrap();
    t.append(&[days(&[1], 0, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    for sql in ["REFRESH MATERIALIZED ROLLUP iot.r_hour", &if_not_exists("r_hour", "1 hour")] {
        let e = run(&store, sql).await.unwrap_err().to_string();
        assert!(e.contains("was dropped and created again"), "{e}");
    }
    assert_eq!(table(&store, "r").await.contract().rollups, Vec::<String>::new());
    check_answers(&store, "another table").await;
}

/// `CREATE … WITH NO DATA` reads no rows, and the runs of maintenance after it have a limit. Whatever they have done,
/// queries are right, and the rollups end up as if they were created at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_that_is_only_defined_is_filled_in_parts() {
    let store = raw().await;
    store.cut(None);
    for (name, width) in WIDTHS {
        let done = run(&store, &format!("{} WITH NO DATA", create_rollup(name, width))).await.unwrap();
        assert!(done.contains("| 0    | 0            | true "), "{done}");
    }
    assert!(!store.read().iter().any(|path| path.contains("iot/r/data")), "{:?}", store.read());
    let why = named(&store, "r").await;
    assert_eq!(
        why.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(),
        ["iot.r_hour", "iot.r_day", "iot.r_week"]
    );
    assert!(why.iter().all(|(_, why)| why.contains("left to maintenance")), "{why:?}");
    assert_eq!(unused(&store).await.len(), 3);
    check_answers(&store, "only defined").await;

    let limits = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
    for (what, options) in [
        ("values", MaintainOptions { max_values: Some(24), ..limits.clone() }),
        ("time", MaintainOptions { max_refresh_time: Some(Duration::ZERO), ..limits }),
    ] {
        let store = store.fork();
        let mut runs = 0;
        loop {
            let (_, report) = in_steps(&store).table("iot.r").await.unwrap().maintain(options.clone()).await.unwrap();
            crate::flush().await;
            runs += 1;
            let case = format!("{what}, run {runs}");
            check_answers(&store, &case).await;
            // Late rows can be left once each rollup has had all rows from before them.
            assert!(report.more_to_refresh || report.rollups_unfinished.is_empty(), "{case}: {report:?}");
            if !report.more_to_refresh {
                break;
            }
            let info = table(&store, "r").await.info().await.unwrap();
            assert_eq!(info.warnings.len(), report.rollups_unfinished.len(), "{case}: {:?}", info.warnings);
            if runs == 3 {
                table(&store, "r").await.append(&[days(&[12, 1], 5, &[1, 4])], no_maintenance()).await.unwrap();
                crate::flush().await;
            }
            assert!(runs < 100, "no end, {what}");
        }
        assert!(runs > 5, "{what}: {runs}");
        check_buckets(&store, what).await;
        assert_eq!(unused(&store).await, Vec::<String>::new());
    }

    // The statement itself fills it as well.
    for (name, width) in WIDTHS {
        let done = run(&store, &if_not_exists(name, width)).await.unwrap();
        assert!(done.contains("false"), "{done}");
    }
    check_buckets(&store, "CREATE IF NOT EXISTS").await;
}

/// The maintenance after an append fills a rollup that is only defined.
#[tokio::test]
async fn appends_fill_a_rollup_that_is_only_defined() {
    let store = raw().await;
    run(&store, &format!("{} WITH NO DATA", create_rollup("r_hour", "1 hour"))).await.unwrap();
    table(&store, "r").await.append(&[days(&[0], 5, &[1])], AppendOptions::default()).await.unwrap();
    crate::flush().await;
    assert_eq!(stored(&store, "r_hour").await, created_now(&store, "r_hour").await);
}

/// A rollup of an empty table lacks nothing, and one of a table that lost all of its rows neither.
#[tokio::test]
async fn a_rollup_of_an_empty_table_is_finished() {
    let store = raw().await;
    change_rows(&store, |_, _| true, &[]).await;
    for (sql, name) in [("", "r_hour"), ("WITH NO DATA", "r_day")] {
        let done = run(&store, &format!("{} {sql}", create_rollup(name, "1 hour"))).await.unwrap();
        assert!(done.contains("false"), "{done}");
    }
    assert_eq!(named(&store, "r").await, []);
    assert_eq!(unused(&store).await, Vec::<String>::new());
}

/// While `CREATE` computes a rollup, neither maintenance nor another `CREATE` computes the same. They say so. `REFRESH`
/// does it at once, and so do all once it counts as stopped.
#[tokio::test(flavor = "multi_thread")]
async fn others_leave_a_rollup_to_the_statement_that_creates_it() {
    let store = raw().await;
    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v4");
    let creates = tokio::spawn({
        let store = Arc::clone(&store);
        async move { run(&store, &create_rollup("r_hour", "1 hour")).await }
    });
    held.arrived().await;
    let version = table(&store, "r_hour").await.version();
    let report: MaintainReport = refresh_only(&store).await;
    assert!(!report.more_to_refresh && report.rollup_rows == 0, "{report:?}");
    assert!(report.rollups_unfinished[0].reason.contains("A statement computes them"), "{report:?}");
    let done = run(&store, &if_not_exists("r_hour", "1 hour")).await.unwrap();
    assert!(done.contains("| 0    | 0            | true "), "{done}");
    let t = table(&store, "r").await.append(&[days(&[0], 5, &[1])], AppendOptions::default()).await.unwrap().0;
    crate::flush().await;
    assert_eq!(table(&store, "r_hour").await.version(), version);
    check_answers(&store, "half done").await;
    let e = run(&store, &create_rollup("r_hour", "1 hour")).await.unwrap_err().to_string();
    assert!(e.contains("already exists: iot.r_hour, and its creation isn't finished"), "{e}");

    // It is taken for stopped, and is only slow: both go on, and the result is right.
    let other = store.fork();
    let rollup = table(&other, "r_hour").await;
    rollup.set_properties(&[("rollup-create-timeout", Some("0s"))]).await.unwrap();
    crate::flush().await;
    let report = refresh_only(&other).await;
    assert!(report.rollup_rows > 0 && report.rollups_unfinished.is_empty(), "{report:?}");
    check_buckets_of_hours(&other).await;

    run(&store, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
    check_buckets_of_hours(&store).await;
    held.release();
    creates.await.unwrap().unwrap();
    check_buckets_of_hours(&store).await;
    assert_eq!(t.contract().rollups, ["iot.r_hour"]);
}

/// The same while a `REFRESH` is at it.
#[tokio::test(flavor = "multi_thread")]
async fn others_leave_a_rollup_to_a_refresh() {
    let store = raw().await;
    run(&store, &format!("{} WITH NO DATA", create_rollup("r_hour", "1 hour"))).await.unwrap();
    let mut held = store.hold(Op::Put, "iot/r_hour/data/");
    let refreshes = tokio::spawn({
        let store = Arc::clone(&store);
        async move { run(&store, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await }
    });
    held.arrived().await;
    let report = refresh_only(&store).await;
    assert!(report.rollup_rows == 0 && report.rollups_unfinished.len() == 1, "{report:?}");
    held.release();
    refreshes.await.unwrap().unwrap();
    assert_eq!(named(&store, "r").await, []);
    check_buckets_of_hours(&store).await;
}

/// Another run takes the rollup over while a step of the `CREATE` is on its way, and has no step of its own yet. The
/// `CREATE` ends after that step, and the rollup stays the other one's.
#[tokio::test(flavor = "multi_thread")]
async fn a_creation_ends_once_another_run_has_taken_over() {
    let store = raw().await;
    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v4");
    let creates = tokio::spawn({
        let store = Arc::clone(&store);
        async move { run(&store, &create_rollup("r_hour", "1 hour")).await }
    });
    held.arrived().await;
    let (lake, name) = (reopen(&store), "iot.r_hour".parse().unwrap());
    let other = claim(&lake, &name, true).await.unwrap().unwrap();
    held.release();
    let done = creates.await.unwrap().unwrap();
    assert!(done.contains("true"), "{done}");
    let rollup = table(&store, "r_hour").await;
    assert_eq!(run_of(&rollup), Some(other.as_str()));
    assert!(is_being_created(&rollup));
    check_answers(&store, "taken over").await;
    fill(&in_steps(&store), &name, None, &other, Limits::default()).await.unwrap();
    check_buckets_of_hours(&store).await;
}

async fn check_buckets_of_hours(store: &Arc<FaultyStore>) {
    crate::flush().await;
    assert_eq!(stored(store, "r_hour").await, created_now(store, "r_hour").await);
    check_answers(store, "hours").await;
}

/// If the computation fails, the others needn't wait for it.
#[tokio::test(flavor = "multi_thread")]
async fn others_go_on_at_once_after_an_error() {
    let store = raw().await;
    store.fail(Op::Put, "iot/r_hour/data");
    run(&store, &create_rollup("r_hour", "1 hour")).await.unwrap_err();
    store.heal();
    assert!(!is_being_created(&table(&store, "r_hour").await));
    maintain(&store).await.unwrap();
    check_buckets_of_hours(&store).await;
}

/// The same if the raw table can't list the rollup.
#[tokio::test(flavor = "multi_thread")]
async fn others_go_on_at_once_if_the_list_failed() {
    let store = raw().await;
    // The first version that the statement writes says that the record begins.
    let version = table(&store, "r").await.version();
    store.fail(Op::Put, &format!("iot/r/metadata/v{}.metadata.json", version + 1));
    let failed = run(&store, &create_rollup("r_hour", "1 hour")).await;
    store.heal();
    failed.unwrap_err();
    assert!(!is_being_created(&table(&store, "r_hour").await));
    let done = run(&store, &if_not_exists("r_hour", "1 hour")).await.unwrap();
    assert!(done.contains("false"), "{done}");
    check_buckets_of_hours(&store).await;
}

/// `WITH NO DATA` computes nothing. If a rollup can't be added to the list without that, it says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_is_not_computed_with_no_data() {
    let store = raw().await;
    run(&store, &create_rollup("r_hour", "1 hour")).await.unwrap();
    unlist(&store).await;
    let statement = format!("{} WITH NO DATA", if_not_exists("r_hour", "1 hour"));
    let done = run(&store.fork(), &statement).await.unwrap();
    assert!(done.contains("false"), "it lacks nothing: {done}");

    // Another program deletes readings, and expires the snapshot that tells of it.
    change_rows(&store, |t, d| d == 2 && of_day(t, 11), &[]).await;
    table(&store, "r").await.append(&[days(&[0], 9, &[1])], no_maintenance()).await.unwrap();
    crate::flush().await;
    expired_by_others(&store, Parent::Named).await;
    let version = table(&store, "r_hour").await.version();
    let e = run(&store, &statement).await.unwrap_err().to_string();
    assert!(e.contains("REFRESH MATERIALIZED ROLLUP iot.r_hour"), "{e}");
    assert_eq!(table(&store, "r_hour").await.version(), version);
    assert_eq!(named(&store, "r_hour").await.len(), 1);
    // Both say how many rows they computed for that.
    for sql in ["REFRESH MATERIALIZED ROLLUP iot.r_hour", &if_not_exists("r_hour", "1 hour")] {
        let store = store.fork();
        let done = run(&store, sql).await.unwrap();
        assert!(!done.contains("| iot.r_hour | 0 ") && done.contains("false"), "{done}");
        check_buckets_of_hours(&store).await;
    }
}

/// All rows are deleted before the list has the rollup, so the statement has nothing to compute. The next rows needn't
/// wait for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_creation_without_rows_holds_up_nobody() {
    let store = raw().await;
    let version = table(&store, "r").await.version();
    let mut held = store.hold(Op::Put, &format!("iot/r/metadata/v{}.metadata.json", version + 1));
    let creates = tokio::spawn({
        let store = Arc::clone(&store);
        async move { run(&store, &create_rollup("r_hour", "1 hour")).await }
    });
    held.arrived().await;
    change_rows(&store, |_, _| true, &[]).await;
    held.release();
    let done = creates.await.unwrap().unwrap();
    assert!(done.contains("| iot.r_hour | 0 ") && done.contains("false"), "{done}");
    assert!(!is_being_created(&table(&store, "r_hour").await));
    table(&store, "r").await.append(&[days(&[0], 5, &[1])], AppendOptions::default()).await.unwrap();
    check_buckets_of_hours(&store).await;
}

/// A rollup was finished long ago, and then the raw table goes back, so that it is computed again in steps. That isn't
/// left to the statement that created it.
#[tokio::test(flavor = "multi_thread")]
async fn a_finished_creation_holds_up_nobody_after_a_rollback() {
    let store = raw().await;
    let sql = create_rollup("r_hour", "1 hour") + " WITH (rollup_create_timeout = 'off')";
    run(&store, &sql).await.unwrap();
    let before = table(&store, "r").await.current_snapshot().unwrap().parent_snapshot_id().unwrap();
    table(&store, "r").await.rollback(before).await.unwrap();
    crate::flush().await;
    let commits = table(&store, "r_hour").await.metadata().snapshots().count();
    let raw = in_steps(&store).table("iot.r").await.unwrap();
    let (_, report) = raw.maintain(MaintainOptions::default()).await.unwrap();
    crate::flush().await;
    let rollup = table(&store, "r_hour").await;
    assert!(rollup.metadata().snapshots().count() > commits + 1, "it takes steps");
    assert!(report.rollups_unfinished.is_empty(), "{:?}", report.rollups_unfinished);
    assert!(!has_first_to_end(&rollup) && run_of(&rollup).is_none());
    check_buckets_of_hours(&store).await;
}

/// Many processes begin with the same statement: one of them computes the rollup, and none fails.
#[tokio::test(flavor = "multi_thread")]
async fn processes_that_create_the_same_rollup_compute_it_once() {
    let store = raw().await;
    let whole = store.fork();
    whole.cut(None);
    run(&whole, &create_rollup("r_hour", "1 hour")).await.unwrap();
    let commits = table(&whole, "r_hour").await.metadata().snapshots().count();
    let runs = (0..6).map(|_| {
        let store = Arc::clone(&store);
        tokio::spawn(async move { run(&store, &if_not_exists("r_hour", "1 hour")).await })
    });
    let done: Vec<_> = futures::future::join_all(runs).await.into_iter().map(|run| run.unwrap().unwrap()).collect();
    assert!(done.iter().any(|rows| rows.contains("false")), "{done:?}");
    assert_eq!(table(&store, "r_hour").await.metadata().snapshots().count(), commits);
    check_buckets_of_hours(&store).await;
}

/// The same name with another definition isn't taken for the rollup, whatever state that is in.
#[tokio::test]
async fn another_definition_is_refused_until_the_rollup_is_finished() {
    let store = raw().await;
    run(&store, &format!("{} WITH NO DATA", create_rollup("r_hour", "1 hour"))).await.unwrap();
    let unlisted = store.fork();
    unlist(&unlisted).await;
    let other = if_not_exists("r_hour", "1 day");
    for store in [&store, &unlisted] {
        let e = run(store, &other).await.unwrap_err().to_string();
        assert!(e.contains("another definition") && e.contains("DROP MATERIALIZED ROLLUP iot.r_hour"), "{e}");
        assert_eq!(Definition::of(&table(store, "r_hour").await).unwrap().width, HOUR);
    }
    maintain(&store).await.unwrap();
    // As with any table that exists.
    assert!(run(&store, &other).await.unwrap().contains("false"));
    check_buckets_of_hours(&store).await;
}

/// A rollup is dropped before it is finished, listed or not, and the drop can stop, too.
#[tokio::test]
async fn an_unfinished_rollup_can_be_dropped() {
    let store = raw().await;
    run(&store, &format!("{} WITH NO DATA", create_rollup("r_hour", "1 hour"))).await.unwrap();
    let whole = store.fork();
    whole.cut(None);
    run(&whole, "DROP MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
    for request in 1..=whole.requests() {
        let store = store.fork();
        store.cut(Some(Cut { request, takes_effect: true, stays_down: true }));
        let _ = run(&store, "DROP MATERIALIZED ROLLUP iot.r_hour").await;
        store.cut(None);
        check_answers(&store, "a drop that stopped").await;
        if !table(&store, "r").await.contract().rollups.is_empty() {
            assert_eq!(named(&store, "r").await.len(), 1, "request {request}");
        } else if reopen(&store).table("iot.r_hour").await.is_ok() {
            // Maintenance of all tables doesn't bring it back.
            maintain(&store).await.unwrap();
            assert_eq!(named(&store, "r_hour").await.len(), 1, "request {request}");
        }
        run(&store, "DROP MATERIALIZED ROLLUP IF EXISTS iot.r_hour").await.unwrap();
        assert!(table(&store, "r").await.contract().rollups.is_empty(), "request {request}");
        run(&store, &create_rollup("r_hour", "1 hour")).await.unwrap();
        check_buckets_of_hours(&store).await;
    }
}

/// Retention keeps the days that a rollup lacks whose creation isn't finished, and drops them once it has them.
#[tokio::test]
async fn retention_waits_for_a_rollup_that_is_created() {
    let store = raw().await;
    table(&store, "r").await.set_properties(&[("retention", Some("8d"))]).await.unwrap();
    crate::flush().await;
    let want = created_now(&store, "r_hour").await;
    let mut held = store.hold(Op::Put, "iot/r_hour/metadata/v3");
    let creates = tokio::spawn({
        let store = Arc::clone(&store);
        async move { run(&store, &create_rollup("r_hour", "1 hour")).await }
    });
    held.arrived().await;
    assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 0);
    held.release();
    creates.await.unwrap().unwrap();
    assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
    assert_eq!(stored(&store, "r_hour").await, want);
    check_answers(&store, "after the retention").await;
}

/// A wider rollup is computed from a narrower one whose creation isn't finished, and from the rows where that has none.
#[tokio::test(flavor = "multi_thread")]
async fn a_wider_rollup_from_one_that_is_not_finished() {
    let store = raw().await;
    run(&store, &format!("{} WITH NO DATA", create_rollup("r_hour", "1 hour"))).await.unwrap();
    let options = MaintainOptions { max_refresh_time: Some(Duration::ZERO), ..MaintainOptions::default() };
    for _ in 0..3 {
        in_steps(&store).table("iot.r").await.unwrap().maintain(options.clone()).await.unwrap();
        crate::flush().await;
    }
    assert_eq!(named(&store, "r").await.len(), 1);
    run(&store, &create_rollup("r_day", "1 day")).await.unwrap();
    run(&store, &create_rollup("r_week", "7 days")).await.unwrap();
    check_answers(&store, "wider ones").await;
    for (name, _) in &WIDTHS[1..] {
        assert_eq!(stored(&store, name).await, created_now(&store, name).await, "{name}");
    }
    maintain(&store).await.unwrap();
    check_buckets(&store, "all").await;
}

/// `timelake info` says it, on the raw table and on the rollup.
#[tokio::test]
async fn info_names_a_rollup_that_is_not_finished() {
    let store = raw().await;
    run(&store, &format!("{} WITH NO DATA", create_rollup("r_hour", "1 hour"))).await.unwrap();
    let info = async |name: &str| {
        let info = table(&store, name).await.info().await.unwrap();
        (info.warnings, info.rollup.and_then(|rollup| rollup.problem))
    };
    for name in ["r", "r_hour"] {
        let (warnings, problem) = info(name).await;
        assert!(problem.is_none() && warnings.len() == 1 && warnings[0].starts_with("rollup iot.r_hour: it"));
    }
    unlist(&store).await;
    assert_eq!(info("r").await, (vec![], None));
    let (warnings, problem) = info("r_hour").await;
    assert!(warnings.is_empty() && problem.unwrap().contains("doesn't list it"), "{warnings:?}");
}
