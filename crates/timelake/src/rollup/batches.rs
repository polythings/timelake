//! Tests of an expiry that takes away both what tells which batches a table has, and what tells of rows that another
//! program changed: it writes down both, in the commit without the snapshots.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::{Value, json};

use super::RollupRefresh;
use super::deleted_rows::{change_rows, check_buckets, of_day, refresh_only, refreshed};
use super::meanwhile::run_with;
use super::tests::{check_answers, days_ago};
use crate::testing::{FaultyStore, Op, batch, change_metadata, no_maintenance, reopen};
use crate::{AppendOptions, MaintainOptions, Table, property};

/// What another process does before the expiry, or while that is about to commit.
#[derive(Clone, Copy, Debug)]
enum Other {
    Nothing,
    /// Another program deletes the readings of a device on the day 3 days ago, and then it appends two batches.
    More,
    /// It rolls the table back to before batch 3 and the deletion 4 days ago.
    Rollback,
    /// The same by another program, which leaves no record of it.
    RollbackByOthers,
}

async fn raw(store: &Arc<FaultyStore>) -> Table {
    crate::flush().await;
    reopen(store).table("iot.r").await.unwrap()
}

/// Appends the batches `ids` in one commit, each with a reading of today. Whether the table had them.
async fn send(store: &Arc<FaultyStore>, ids: &[i32]) -> bool {
    let rows: Vec<_> = ids.iter().map(|i| batch(&[(days_ago(0) + i64::from(*i), *i, 1.0)])).collect();
    let batch_ids = ids.iter().map(|id| id.to_string().into()).collect();
    let options = AppendOptions { batch_ids, ..no_maintenance() };
    let duplicate = raw(store).await.append(&rows, options).await.unwrap().1.commit.duplicate;
    crate::flush().await;
    duplicate
}

/// Another program deletes the readings of device 2 on the day `age` days ago.
async fn delete(store: &Arc<FaultyStore>, age: i64) {
    change_rows(store, |time, device| device == 2 && of_day(time, age), &[]).await;
}

/// How many days ago the readings were that the table's record of changes tells of.
async fn recorded(store: &Arc<FaultyStore>) -> Vec<i64> {
    let raw = raw(store).await;
    let record: Value = serde_json::from_str(&raw.metadata().properties()[property::CHANGED_ROWS]).unwrap();
    let ages = |change: &Value| {
        let start = change["time"]["start"].as_i64().unwrap() * 1000;
        (0..10).find(|age| of_day(start, *age)).unwrap()
    };
    record["changes"].as_array().into_iter().flatten().map(ages).collect()
}

/// Which of the batches 1 to 5 the table has, as a new process finds them.
async fn known(store: &Arc<FaultyStore>) -> BTreeSet<String> {
    let ids: Vec<String> = (1..=5).map(|id| id.to_string()).collect();
    raw(store).await.find_batches(&ids).await.unwrap().into_keys().collect()
}

/// By the engine and by the shared writer: whatever another process commits before the expiry, or between its look and
/// its commit, which is then made again on the newer version.
#[tokio::test(flavor = "multi_thread")]
async fn one_expiry_writes_down_batches_and_changed_rows() {
    let others = [Other::Nothing, Other::More, Other::Rollback, Other::RollbackByOthers];
    let runs = others.map(|other| [(other, false), (other, true)]);
    for shared in [false, true] {
        for (other, meanwhile) in runs.into_iter().flatten() {
            let case = format!("{other:?}, shared: {shared}, meanwhile: {meanwhile}");
            let store = refreshed(&[5, 4, 3, 0]).await;
            delete(&store, 5).await;
            send(&store, &[1]).await;
            send(&store, &[2]).await;
            let before = raw(&store).await.metadata().current_snapshot_id().unwrap();
            delete(&store, 4).await;
            send(&store, &[3]).await;
            let only_newest = [("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))];
            raw(&store).await.set_properties(&only_newest).await.unwrap();
            crate::flush().await;

            let work = async {
                match other {
                    Other::Nothing => {}
                    Other::More => {
                        delete(&store, 3).await;
                        send(&store, &[4, 5]).await;
                    }
                    Other::Rollback => {
                        raw(&store).await.rollback(before).await.unwrap();
                        crate::flush().await;
                    }
                    Other::RollbackByOthers => {
                        change_metadata(&raw(&store).await, |metadata| {
                            let log = json!({"snapshot-id": before, "timestamp-ms": metadata["last-updated-ms"]});
                            metadata["snapshot-log"].as_array_mut().unwrap().push(log);
                            metadata["current-snapshot-id"] = before.into();
                            metadata["refs"]["main"]["snapshot-id"] = before.into();
                        })
                        .await;
                        crate::flush().await;
                    }
                }
            };
            let expire = || {
                // An index would be a commit of its own, and this is about how many snapshots stay.
                let (rollups, index) = (RollupRefresh::Never, false);
                let o = MaintainOptions { compact: false, retention: false, index, rollups, ..Default::default() };
                run_with(Arc::clone(&store), shared, o)
            };
            if meanwhile {
                let mut commit = store.hold(Op::Put, ".metadata.json");
                let running = tokio::spawn(expire());
                commit.arrived().await;
                work.await;
                commit.release();
                running.await.unwrap().unwrap();
            } else {
                work.await;
                expire().await.unwrap();
            }

            let (batches, days) = match other {
                Other::Nothing => (&["1", "2", "3"][..], &[5, 4][..]),
                Other::More => (&["1", "2", "3", "4", "5"][..], &[5, 4, 3][..]),
                Other::Rollback | Other::RollbackByOthers => (&["1", "2"][..], &[5][..]),
            };
            let back = matches!(other, Other::Rollback | Other::RollbackByOthers);
            let batches: BTreeSet<String> = batches.iter().map(ToString::to_string).collect();
            assert_eq!(known(&store).await, batches, "{case}");
            check_answers(&store, &case).await;
            // An expiry that lost against another commit leaves the snapshots since for the next one.
            expire().await.unwrap();
            let t = raw(&store).await;
            // The newest snapshot also stays if it was rolled back.
            let left = if back { 2 } else { 1 };
            assert_eq!(t.metadata().snapshots().count(), left, "{case}");
            assert!(t.metadata().properties().contains_key(property::BATCH_ID_RECORD), "{case}");
            assert_eq!(t.metadata().properties().contains_key(property::ROLLED_BACK), back, "{case}");
            assert_eq!(recorded(&store).await, days, "{case}");
            assert_eq!(known(&store).await, batches, "{case}");
            check_answers(&store, &format!("{case}, after the next expiry")).await;
            for id in 1..=5 {
                assert_eq!(send(&store, &[id]).await, batches.contains(&id.to_string()), "batch {id}, {case}");
            }
            refresh_only(&store).await;
            check_buckets(&store, &case).await;
        }
    }
}
