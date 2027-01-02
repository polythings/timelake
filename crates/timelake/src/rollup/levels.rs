//! A refresh of several rollups of a table that gets rows meanwhile (spec 27).

use std::sync::Arc;
use std::time::Duration;

use super::deleted_rows::{HOUR, buckets_now, check_buckets, refresh_only, refreshed};
use super::tests::{WIDTHS, before_retention, check_answers, days, days_ago, maintain_with, stored};
use super::*;
use crate::testing::{FaultyStore, Op, answer, batch, no_maintenance, reopen};
use crate::{MaintainOptions, MaintainReport, Session};

async fn append(store: &Arc<FaultyStore>, rows: RecordBatch) {
    reopen(store).table("iot.r").await.unwrap().append(&[rows], no_maintenance()).await.unwrap();
    crate::flush().await;
}

/// Refreshes the rollups, and appends `late` rows each time that one is about to be committed. Returns which files were
/// read after the first commit.
pub(super) async fn refresh_while_rows_come(store: &Arc<FaultyStore>, late: &RecordBatch) -> Vec<String> {
    let gates = WIDTHS.map(|(name, _)| store.hold(Op::Put, &format!("iot/{name}/metadata/*.metadata.json")));
    let refresh = {
        let store = Arc::clone(store);
        tokio::spawn(async move { refresh_only(&store).await })
    };
    let mut first = None;
    for mut gate in gates {
        let ended = async {
            while !refresh.is_finished() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        };
        // Nothing may be due in a rollup.
        let arrived = tokio::select! { _ = gate.arrived() => true, () = ended => false };
        if arrived {
            append(store, late.clone()).await;
            first.get_or_insert(store.gets());
            gate.release();
        }
    }
    refresh.await.unwrap();
    store.open_gates();
    first.map_or_else(Vec::new, |first| store.read().split_off(first))
}

/// Each append brings a reading at the start and one at the end of each day, so that by the bounds of its files, all
/// buckets of the day have changed.
#[tokio::test(flavor = "multi_thread")]
async fn wider_rollups_come_from_narrower_ones_while_rows_come() {
    let store = refreshed(&[6, 5, 0]).await;
    for (name, _) in WIDTHS {
        // To find the series that changed, it would read the new files of the raw table.
        let rollup = reopen(&store).table(&format!("iot.{name}")).await.unwrap();
        rollup.set_properties(&[("rollup-refresh-by", Some("time"))]).await.unwrap();
    }
    append(&store, days(&[6, 5], 5, &[1, 2, 3])).await;
    let files = reopen(&store).table("iot.r").await.unwrap().files().await.unwrap();
    let late = [6, 5].map(|age| [(days_ago(age) + 1, 1, 1.0), (days_ago(age) + 24 * HOUR - 1, 2, 1.0)]).concat();
    let read = refresh_while_rows_come(&store, &batch(&late)).await;

    let raw = |path: &&String| files.iter().any(|f| f.data_file.file_path().ends_with(path.as_str()));
    assert_eq!(read.iter().filter(raw).collect::<Vec<_>>(), Vec::<&String>::new());
    assert!(read.iter().any(|path| path.contains("iot/r_hour/data/")), "{read:?}");
    check_answers(&store, "rows came meanwhile").await;
    refresh_only(&store).await;
    check_buckets(&store, "the next refresh").await;
}

/// The rollups are refreshed after a session has loaded their table, from rows that came later.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_with_an_older_version_gets_no_newer_rows() {
    let store = refreshed(&[6, 5, 0]).await;
    let session = Session::new(reopen(&store));
    let query = "SELECT time_bucket(INTERVAL '1 day', time) AS b, count(*) FROM iot.r GROUP BY b ORDER BY b";
    answer(&session, "SET timelake.version_check_interval = '1h'").await.unwrap();
    answer(&session, "SET timelake.rollup_routing = false").await.unwrap();
    let before = answer(&session, query).await.unwrap();
    append(&store, days(&[6, 5], 5, &[1, 2, 3])).await;
    refresh_only(&store).await;
    answer(&session, "SET timelake.rollup_routing = true").await.unwrap();
    assert_eq!(answer(&session, query).await.unwrap(), before);
    answer(&session, "SET timelake.version_check_interval = '0s'").await.unwrap();
    assert_ne!(answer(&session, query).await.unwrap(), before);
}

const LEVELS: [(&str, &str); 7] = [
    ("r_1m", "1 minute"),
    ("r_5m", "5 minutes"),
    ("r_15m", "15 minutes"),
    ("r_1h", "1 hour"),
    ("r_6h", "6 hours"),
    ("r_12h", "12 hours"),
    ("r_1d", "1 day"),
];

/// Readings of the whole of both days, so that all buckets of the days have changed.
fn through_the_days(n: i64) -> RecordBatch {
    let of_day = |age| (0..24).map(move |hour| (days_ago(age) + hour * HOUR + n * 1_000_000, 1, 1.0));
    batch(&[1, 0].into_iter().flat_map(of_day).collect::<Vec<_>>())
}

/// Maintenance with a `limit` that is enough, while an append comes before the first commit to each rollup. Also which files of the raw
/// table that are there before are read after that to the second one. An append reads its own. The commits have to come in the order of the widths.
async fn maintain_while_rows_come(
    store: &Arc<FaultyStore>,
    n: i64,
    limit: MaintainOptions,
) -> (crate::Result<MaintainReport>, Vec<String>) {
    let files = reopen(store).table("iot.r").await.unwrap().files().await.unwrap();
    let gates = LEVELS.map(|(name, _)| store.hold(Op::Put, &format!("iot/{name}/metadata/*.metadata.json")));
    let appends = gates.into_iter().zip(n..).map(|(mut gate, n)| {
        let store = Arc::clone(store);
        tokio::spawn(async move {
            gate.arrived().await;
            append(&store, through_the_days(n)).await;
            let read = store.gets();
            gate.release();
            read
        })
    });
    let appends: Vec<_> = appends.collect();
    let options = MaintainOptions { compact: false, ..limit };
    let done = maintain_with(store, options).await;
    store.open_gates();
    let mut first = vec![];
    for append in appends {
        first.push(append.await.unwrap());
    }
    assert!(first.is_sorted(), "{first:?}");
    let mut read = store.read().split_off(first[1]);
    read.retain(|path| files.iter().any(|f| f.data_file.file_path().ends_with(path.as_str())));
    (done, read)
}

async fn seven_levels() -> Arc<FaultyStore> {
    let store = before_retention(&LEVELS, "3650d", &[1, 0], &[]).await;
    for (name, _) in LEVELS {
        // To find the series that changed, it would read the new files of the raw table.
        let rollup = reopen(&store).table(&format!("iot.{name}")).await.unwrap();
        rollup.set_properties(&[("rollup-refresh-by", Some("time"))]).await.unwrap();
    }
    crate::flush().await;
    store
}

/// The narrowest rollup fails once, for a reason that passes. In the next run it still comes first, and the others are
/// computed from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_narrow_rollup_that_failed_once_keeps_its_place() {
    for max_refresh_time in [None, Some(Duration::from_secs(600))] {
        let limit = MaintainOptions { max_refresh_time, ..Default::default() };
        let store = seven_levels().await;
        append(&store, through_the_days(1)).await;
        store.fail(Op::Put, "iot/r_1m/data/");
        let failed = maintain_with(&store, MaintainOptions { compact: false, ..limit.clone() }).await;
        assert!(failed.unwrap_err().to_string().contains("r_1m"));
        store.heal();
        crate::flush().await;
        assert_eq!(order::Tried::of(&reopen(&store).table("iot.r_1m").await.unwrap()).times, 1);

        append(&store, through_the_days(2)).await;
        let (done, read) = maintain_while_rows_come(&store, 20, limit).await;
        assert_eq!(done.unwrap().rollups_refreshed, LEVELS.len());
        assert_eq!(read, Vec::<String>::new(), "only the narrowest one reads the rows, {max_refresh_time:?}");
        refresh_only(&store).await;
        for (name, width) in LEVELS {
            assert_eq!(stored(&store, name).await, buckets_now(&store, width).await, "{name}");
        }
    }
}

/// The widest rollup fails once, or stops after a step, and has waited longest from then on. It is still computed from
/// the narrower ones, after these got the rows that came meanwhile, and from the same version of the rows as they are.
#[tokio::test(flavor = "multi_thread")]
async fn a_wide_rollup_that_stopped_comes_after_the_narrower_ones() {
    for fails in [true, false] {
        let (case, limit) = if fails {
            ("failed", MaintainOptions { max_refresh_time: Some(Duration::from_secs(600)), ..Default::default() })
        } else {
            ("stopped", MaintainOptions { max_values: Some(1_000_000), ..Default::default() })
        };
        let store = seven_levels().await;
        append(&store, through_the_days(1)).await;
        if fails {
            store.fail(Op::Put, "iot/r_1d/data/");
            assert!(maintain_while_rows_come(&store, 10, limit.clone()).await.0.is_err());
            store.heal();
        } else {
            let limits = Limits { share: Some(Share { values: 1, one_at_least: true }), ..Limits::default() };
            let (lake, name) = (reopen(&store), "iot.r_1d".parse().unwrap());
            let step = refresh(&lake, &name, None, RollupRefresh::Always, None, limits).await.unwrap();
            crate::flush().await;
            assert!(step.more && step.rows > 0, "{step:?}");
        }

        append(&store, through_the_days(2)).await;
        let goal = reopen(&store).table("iot.r").await.unwrap().current_snapshot().unwrap().sequence_number();
        let (done, read) = maintain_while_rows_come(&store, 20, limit).await;
        assert_eq!(done.unwrap().rollups_refreshed, LEVELS.len());
        assert_eq!(read, Vec::<String>::new(), "only the narrowest one reads the rows, {case}");
        for (name, _) in LEVELS {
            let rollup = reopen(&store).table(&format!("iot.{name}")).await.unwrap();
            assert_eq!(reflected_sequence(&rollup), goal, "{name}, {case}");
        }

        refresh_only(&store).await;
        for (name, width) in LEVELS {
            assert_eq!(stored(&store, name).await, buckets_now(&store, width).await, "{name}, {case}");
        }
    }
}
