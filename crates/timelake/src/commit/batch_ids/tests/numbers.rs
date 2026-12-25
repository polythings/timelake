//! Batches with numbers: known for as long as the table is there.

use serde_json::{Value, json};

use timelake_format::layout::metadata_uri;

use super::*;
use crate::testing::change_metadata;
use crate::{BatchId, BatchNumber, TableOptions};

/// A table that forgets a batch's id with its snapshot, and keeps one snapshot.
fn forgetful() -> TableOptions {
    let mut o = expiring(1);
    o.properties.insert(property::BATCH_ID_RETENTION.into(), "off".into());
    o
}

/// The batches `numbers` of the input `of`, whose ids say so, such as `a7`.
fn numbered(of: &str, numbers: &[u64]) -> Vec<BatchId> {
    let batch = |&number| BatchId { id: format!("{of}{number}"), number: Some(BatchNumber { of: of.into(), number }) };
    numbers.iter().map(batch).collect()
}

/// Appends `batches` in one commit, as the row of device `device`. Whether it was a duplicate.
async fn send(table: &Table, batch_ids: Vec<BatchId>, device: i32) -> crate::Result<(Table, bool)> {
    let rows = [batch(&[(T0 + i64::from(device), device, 1.0)])];
    let (table, report) = table.append(&rows, AppendOptions { batch_ids, ..no_maintenance() }).await?;
    Ok((table, report.commit.duplicate))
}

/// The last snapshot is one of another engine: it has nothing of the state, and the property is as it was before.
async fn commit_as_another_engine(store: &Arc<FaultyStore>) -> Table {
    let before = table(store).await;
    let property = before.metadata().properties().get(property::INGEST_STATE).cloned();
    let t = append(&before, 90).await.unwrap();
    crate::flush().await;
    change_metadata(&t, |metadata| {
        let current = metadata["current-snapshot-id"].clone();
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        let snapshot = snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap();
        snapshot["summary"].as_object_mut().unwrap().retain(|key, _| !key.starts_with("timelake."));
        metadata["properties"][property::INGEST_STATE] = property.unwrap().into();
    })
    .await;
    table(store).await
}

/// The property that has the state for when no snapshot has it.
fn stored(table: &Table) -> Option<Value> {
    table.metadata().properties().get(property::INGEST_STATE).map(|json| serde_json::from_str(json).unwrap())
}

#[tokio::test]
async fn a_late_batch_is_known_when_its_id_is_forgotten() {
    let (lake, store) = faulty_lake();
    let first = table_with(&lake, forgetful(), 0..1).await;
    assert_eq!(first.batch_number("a"), None);
    let mut t = first.clone();
    for number in [1, 2, 4] {
        let sent = send(&t, numbered("a", &[number]), i32::try_from(number).unwrap()).await.unwrap();
        assert!(!sent.1);
        t = sent.0;
    }
    t = expire(&append(&t, 5).await.unwrap()).await;
    assert_eq!(t.metadata().snapshots().count(), 1);
    assert_eq!(t.find_batches(&["a1", "a2", "a4"].map(String::from)).await.unwrap(), HashMap::new());

    // A process that stood still since the start, one that did all that, and a new one. The number that was left out is
    // known like the others.
    let old = Table::cached(reopen(&store), first.without_lake());
    for t in [&old, &t, &table(&store).await] {
        for number in 1..=4 {
            let (newest, duplicate) = send(t, numbered("a", &[number]), 50).await.unwrap();
            assert!(duplicate, "{number}");
            assert_eq!(newest.batch_number("a"), Some(4));
        }
    }
    // The next one is new, and so is each of another input.
    let (t, duplicate) = send(&old, numbered("a", &[5]), 6).await.unwrap();
    assert!(!duplicate);
    let (t, duplicate) = send(&t, numbered("b", &[1]), 7).await.unwrap();
    assert!(!duplicate);
    assert_eq!((t.batch_number("a"), t.batch_number("b")), (Some(5), Some(1)));
    assert_eq!(devices(&store).await, [0, 1, 2, 4, 5, 6, 7]);
}

#[tokio::test]
async fn numbers_and_ids_go_together() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, forgetful(), 0..1).await;
    let batches = |a: &[u64], b: &[u64], ids: &[&str]| {
        [numbered("a", a), numbered("b", b), ids.iter().copied().map(BatchId::from).collect()].concat()
    };
    let (t, _) = send(&t, batches(&[1, 3, 2], &[7], &["x"]), 1).await.unwrap();
    assert_eq!((t.batch_number("a"), t.batch_number("b")), (Some(3), Some(7)));
    // By the id alone, by the number alone, and by both.
    assert!(send(&t, batches(&[3], &[], &["x"]), 2).await.unwrap().1);
    let named_anew = BatchId { id: "other".into(), ..numbered("b", &[7]).remove(0) };
    assert!(send(&t, vec![named_anew], 2).await.unwrap().1);
    // Those that the table knows are named by their ids, however it knows them.
    assert_eq!(known(send(&t, batches(&[3, 4], &[6, 8], &["x", "y"]), 2).await), ["a3", "b6", "x"]);
    let t = expire(&append(&t, 3).await.unwrap()).await;
    assert_eq!(known(send(&t, batches(&[4, 3], &[6], &["x"]), 2).await), ["a3", "b6"]);
    let (t, duplicate) = send(&t, batches(&[4], &[8], &["x"]), 4).await.unwrap();
    assert!(!duplicate && t.batch_number("b") == Some(8));
    assert_eq!(devices(&store).await, [0, 1, 3, 4]);
}

/// Two processes send the same batch. The one that is held looks again at what it lost to.
#[tokio::test]
async fn one_of_two_processes_writes_a_batch() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, forgetful(), 0..1).await;
    let mut put = store.hold(Op::Put, "/v3.metadata.json");
    let (ours, ()) = tokio::join!(send(&t, numbered("a", &[1]), 1), async {
        put.arrived().await;
        // It goes on for long enough that nothing else knows the batch.
        let mut t = table(&store).await;
        for number in 1..4 {
            t = send(&t, numbered("a", &[number]), 10 + i32::try_from(number).unwrap()).await.unwrap().0;
        }
        expire(&append(&t, 20).await.unwrap()).await;
        put.release();
    });
    let (t, duplicate) = ours.unwrap();
    assert!(duplicate && t.batch_number("a") == Some(3));
    assert_eq!(devices(&store).await, [0, 11, 12, 13, 20]);
}

/// A process still holds the version before a rollback, which has the number.
#[tokio::test]
async fn a_number_counts_only_in_the_newest_version() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, forgetful(), 0..1).await;
    let before = t.metadata().current_snapshot_id().unwrap();
    let (held, _) = send(&t, numbered("a", &[1]), 1).await.unwrap();
    table(&store).await.rollback(before).await.unwrap();
    assert_eq!(held.batch_number("a"), Some(1));
    let (t, duplicate) = send(&held, numbered("a", &[1]), 2).await.unwrap();
    assert!(!duplicate);
    assert_eq!(t.batch_number("a"), Some(1));
    assert_eq!(devices(&store).await, [0, 2]);
}

/// Other engines commit, and then every snapshot that has the number expires.
#[tokio::test]
async fn a_number_outlives_its_snapshots_after_commits_of_another_engine() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, forgetful(), 0..1).await;
    send(&t, numbered("a", &[1]), 1).await.unwrap();
    let t = commit_as_another_engine(&store).await;
    assert_eq!(t.batch_number("a"), Some(1), "the snapshot before has it");
    assert_eq!(stored(&t).unwrap()["sequence-number"], 2);
    let t = expire(&t).await;
    assert_eq!(t.metadata().snapshots().count(), 1);
    for t in [&t, &table(&store).await] {
        assert!(send(t, numbered("a", &[1]), 2).await.unwrap().1);
    }
    // The next commit puts it into its snapshot again, with one of another ingestion.
    let (t, _) = send(&t, numbered("b", &[9]), 3).await.unwrap();
    let summary = &t.metadata().current_snapshot().unwrap().summary().additional_properties;
    assert_eq!(summary["timelake.ingest.batch-number.a"], "1");
    let state = json!({"timelake.ingest.batch-number.a": "1", "timelake.ingest.batch-number.b": "9"});
    assert_eq!(stored(&t).unwrap(), json!({"sequence-number": 4, "state": state}));
}

/// The rows of the batches after the snapshot leave the table, and can be appended again.
#[tokio::test]
async fn a_rollback_takes_the_number_back() {
    for by_another_engine in [false, true] {
        for expired in [false, true] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, forgetful(), 0..1).await;
            let (t, _) = send(&t, numbered("a", &[1]), 1).await.unwrap();
            // Another engine's snapshot: only the property has the number, once the one before it is gone.
            let t = if by_another_engine { commit_as_another_engine(&store).await } else { t };
            let t = tag(&expire(&t).await, "backup").await;
            let to = t.metadata().current_snapshot_id().unwrap();
            let mut t = send(&t, numbered("a", &[2, 3]), 2).await.unwrap().0;
            if expired {
                t = expire(&append(&t, 3).await.unwrap()).await;
            }
            let case = format!("another engine: {by_another_engine}, expired: {expired}");
            let t = t.rollback(to).await.unwrap();
            // What the property says now is of a snapshot that the rollback took out.
            let left = if by_another_engine { None } else { Some(1) };
            for t in [&t, &table(&store).await] {
                assert_eq!(t.batch_number("a"), left, "{case}");
            }
            let (t, duplicate) = send(&t, numbered("a", &[2]), 2).await.unwrap();
            assert!(!duplicate, "{case}");
            assert_eq!(t.batch_number("a"), Some(2), "{case}");
        }
    }
}

/// The property goes with a rollback, too. After it, another engine commits, and the snapshot that was rolled back to
/// expires.
#[tokio::test]
async fn a_rollback_stores_the_state_that_is_left() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, forgetful(), 0..1).await;
    let (t, _) = send(&t, numbered("a", &[1]), 1).await.unwrap();
    let first = t.metadata().current_snapshot_id().unwrap();
    let (t, _) = send(&t, numbered("a", &[2]), 2).await.unwrap();
    let last = t.metadata().current_snapshot_id().unwrap();
    let t = t.rollback(first).await.unwrap();
    assert_eq!(stored(&t).unwrap()["sequence-number"], 2);
    // And forward again.
    let t = t.rollback(last).await.unwrap();
    assert_eq!((t.batch_number("a"), stored(&t).unwrap()["sequence-number"].as_i64()), (Some(2), Some(3)));

    t.rollback(first).await.unwrap();
    let t = expire(&commit_as_another_engine(&store).await).await;
    assert_eq!((t.metadata().snapshots().count(), t.batch_number("a")), (1, Some(1)));
    assert!(send(&t, numbered("a", &[1]), 3).await.unwrap().1);
    assert!(!send(&t, numbered("a", &[2]), 4).await.unwrap().1);
}

/// Every reader loads the metadata file, so a number has to be small there. The docs say how large it is.
#[tokio::test]
async fn a_number_takes_few_bytes_for_each_input_and_snapshot() {
    const INPUTS: usize = 100;
    let size = async |inputs: usize, snapshots: i32| {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, forgetful(), 0..1).await;
        let batches = (0..inputs).flat_map(|i| numbered(&format!("{i:020}"), &[1_000_000])).collect();
        let mut t = send(&t, batches, 1).await.unwrap().0;
        for i in 2..=snapshots {
            t = append(&t, i).await.unwrap();
        }
        reopen(&store).storage().read(&metadata_uri(t.location(), t.version())).await.unwrap().len()
    };
    // For each input: the ids of snapshots don't all have the same length.
    let more = async |snapshots| (size(INPUTS + 2, snapshots).await - size(2, snapshots).await + INPUTS / 2) / INPUTS;
    let (one, eleven) = (more(1).await, more(11).await);
    let in_a_snapshot = (eleven - one) / 10;
    // The name has 20 bytes, and the number 7.
    assert_eq!((in_a_snapshot, one - in_a_snapshot), (62, 66), "in each snapshot, and in the table's property");
}

/// Another engine rolls back, and commits. Then the newest snapshot has no number, and the property has one that was rolled
/// back. The snapshot before has the right one.
#[tokio::test]
async fn the_number_before_another_engines_rollback_counts() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, forgetful(), 0..1).await;
    let (t, _) = send(&t, numbered("a", &[1]), 1).await.unwrap();
    let first = t.metadata().current_snapshot_id().unwrap();
    let (t, _) = send(&t, numbered("a", &[2]), 2).await.unwrap();
    roll_back_as_another_engine(&t, first, None).await;
    let t = commit_as_another_engine(&store).await;
    assert_eq!(stored(&t).unwrap()["state"]["timelake.ingest.batch-number.a"], "2");
    for t in [&t, &table(&store).await] {
        assert_eq!(t.batch_number("a"), Some(1));
        assert!(send(t, numbered("a", &[1]), 1).await.unwrap().1);
    }
    let (t, duplicate) = send(&t, numbered("a", &[2]), 2).await.unwrap();
    assert!(!duplicate && t.batch_number("a") == Some(2));
}

#[tokio::test]
async fn a_new_table_has_no_number() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, forgetful(), 0..1).await;
    send(&t, numbered("a", &[5]), 1).await.unwrap();
    crate::flush().await;
    reopen(&store).drop_table("iot.r").await.unwrap();
    let t = reopen(&store).create_table("iot.r", &crate::testing::schema(), forgetful()).await.unwrap();
    assert_eq!((t.batch_number("a"), stored(&t)), (None, None));
    assert!(!send(&t, numbered("a", &[1]), 2).await.unwrap().1);
    assert_eq!(devices(&store).await, [2]);
}

/// A file of ids is missing. An input that numbers its batches goes on, as the number says that a batch is new.
#[tokio::test]
async fn a_number_answers_for_a_lost_file() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, expiring(1), 0..1).await;
    let (t, _) = send(&t, numbered("a", &[1]), 1).await.unwrap();
    let t = expire(&send(&t, numbered("a", &[2]), 2).await.unwrap().0).await;
    crate::flush().await;
    reopen(&store).storage().delete(super::super::record_uri(&t).unwrap()).await.unwrap();
    let new_process = async || table(&store).await;
    assert!(send(&new_process().await, numbered("a", &[1]), 9).await.unwrap().1);
    assert!(!send(&new_process().await, numbered("a", &[3]), 3).await.unwrap().1);
    // Nothing answers for the first batch of an input, or for one without a number.
    for batches in [numbered("b", &[1]), vec!["x".into()], [numbered("a", &[4]), vec!["x".into()]].concat()] {
        let e = send(&new_process().await, batches.clone(), 9).await.unwrap_err();
        assert!(matches!(e, Error::BatchIdsLost(_)), "{batches:?}: {e}");
    }
    new_process().await.maintain(MaintainOptions::default()).await.unwrap();
    assert!(!send(&new_process().await, numbered("b", &[1]), 4).await.unwrap().1);
    assert_eq!(devices(&store).await, [0, 1, 2, 3, 4]);
}
