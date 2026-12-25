//! Batches sent again: in a race, after their snapshots expired, and after a crash.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int32Type;
use futures::FutureExt;
use iceberg::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention};
use timelake_format::batch_ids::{Lost, Wanted};
use timelake_format::error::WriteError;
use timelake_format::property;

use crate::commit::publish_retrying;
use crate::testing::commits::{append, devices, expire, expiring, make_lists_due, table_with};
use crate::testing::{FaultyStore, Op, T0, batch, faulty_lake, no_maintenance, opts, reopen};
use crate::{AppendOptions, Error, MaintainOptions, Table, summary};

mod numbers;

/// Appends the batches `ids` in one commit, each of which is the row of its number. Whether it was a duplicate.
async fn send(table: &Table, ids: &[i32]) -> crate::Result<(Table, bool)> {
    let rows: Vec<_> = ids.iter().map(|i| batch(&[(T0 + i64::from(*i), *i, f64::from(*i))])).collect();
    let batch_ids = ids.iter().map(|id| id.to_string().into()).collect();
    let (table, report) = table.append(&rows, AppendOptions { batch_ids, ..no_maintenance() }).await?;
    Ok((table, report.commit.duplicate))
}

/// The batches an append found in the table, which kept it from being written.
fn known(sent: crate::Result<(Table, bool)>) -> Vec<String> {
    match sent {
        Err(Error::BatchesKnown(ids)) => ids,
        sent => panic!("{sent:?}"),
    }
}

/// The table as a new process finds it.
async fn table(store: &Arc<FaultyStore>) -> Table {
    crate::flush().await;
    reopen(store).table("iot.r").await.unwrap()
}

/// Tags the current snapshot, as another engine would.
async fn tag(table: &Table, name: &str) -> Table {
    let name = name.to_string();
    let tagged = publish_retrying(table, move |base| {
        let name = name.clone();
        async move {
            let snapshot = base.metadata().current_snapshot_id().unwrap();
            let reference = SnapshotReference::new(snapshot, SnapshotRetention::Tag { max_ref_age_ms: None });
            Ok(Some((base.next_metadata().set_ref(&name, reference)?.build()?.metadata, None, ())))
        }
        .boxed()
    });
    tagged.await.unwrap().0
}

/// The files of batch ids in the store, those of appends and records.
async fn id_files(store: &Arc<FaultyStore>) -> Vec<String> {
    store.paths().await.into_iter().filter(|path| path.contains("/batch-ids-")).collect()
}

#[tokio::test]
async fn an_append_of_several_batches_is_written_once() {
    let (lake, store) = faulty_lake();
    let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
    let (t, duplicate) = send(&t, &[1, 2, 3]).await.unwrap();
    assert!(!duplicate);
    for t in [t.clone(), table(&store).await] {
        for again in [&[1, 2, 3][..], &[3, 1], &[2], &[2, 2]] {
            let (same, duplicate) = send(&t, again).await.unwrap();
            assert!(duplicate && same.version() == t.version(), "{again:?}");
        }
        assert_eq!(known(send(&t, &[4, 3, 5, 1]).await), ["3", "1"]);
    }
    assert_eq!(table(&store).await.version(), t.version());
    let (t, duplicate) = send(&t, &[4, 5]).await.unwrap();
    assert!(!duplicate);
    // One id by itself, as before, and beside others.
    let one = |id: &str, ids: &[&str]| AppendOptions {
        batch_id: Some(id.into()),
        batch_ids: ids.iter().map(|id| (*id).into()).collect(),
        ..no_maintenance()
    };
    let row = [batch(&[(T0 + 6, 6, 6.0)])];
    let (t, report) = t.append(&row, one("6", &[])).await.unwrap();
    assert!(!report.commit.duplicate);
    assert!(t.append(&row, one("6", &["1", "5"])).await.unwrap().1.commit.duplicate);
    assert!(send(&t, &[6]).await.unwrap().1);
    assert_eq!(devices(&store).await, [1, 2, 3, 4, 5, 6]);
    let files = store.paths().await;
    assert_eq!(files.iter().filter(|p| p.contains("/data/")).count(), 3, "nothing is left of the others: {files:?}");
    assert_eq!(id_files(&store).await.len(), 2, "{files:?}");
}

/// Another process commits some, all, or none of the batches first. The loser looks at what it lost to.
#[tokio::test]
async fn two_writers_of_overlapping_batches_write_each_once() {
    for (theirs, expected) in [(&[1, 2][..], "all"), (&[2, 3], "some"), (&[3, 4], "none")] {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..1).await;
        let other = table(&store).await;
        let mut put = store.hold(Op::Put, "/v3.metadata.json");
        let (ours, ()) = tokio::join!(send(&t, &[1, 2]), async {
            put.arrived().await;
            assert!(!send(&other, theirs).await.unwrap().1);
            put.release();
        });
        let mut rows: Vec<i32> = [0].iter().chain(theirs).copied().collect();
        match expected {
            "all" => assert!(ours.unwrap().1),
            "some" => assert_eq!(known(ours), ["2"]),
            _ => {
                assert!(!ours.unwrap().1);
                rows.extend([1, 2]);
            }
        }
        rows.sort_unstable();
        assert_eq!(devices(&store).await, rows, "{expected}");
        // What the loser had written for its attempt is gone.
        let lost = usize::from(expected != "none");
        assert_eq!(id_files(&store).await.len(), 2 - lost, "{expected}");
    }
}

/// The ids are known after the snapshots that had them are gone, by this process and by a new one.
#[tokio::test]
async fn batches_are_known_after_their_snapshots_expired() {
    let (lake, store) = faulty_lake();
    let mut o = expiring(1);
    o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "off".into());
    let mut t = table_with(&lake, o, 0..1).await;
    for round in 0..3 {
        let first = 10 * round + 1;
        t = send(&t, &[first, first + 1, first + 2]).await.unwrap().0;
        t = send(&t, &[first + 3]).await.unwrap().0;
        t = append(&t, first + 4).await.unwrap();
        t = expire(&t).await;
        assert_eq!(t.metadata().snapshots().count(), 1);
        for t in [t.clone(), table(&store).await] {
            for round in 0..=round {
                let first = 10 * round + 1;
                for sent in [&[first, first + 1, first + 2][..], &[first + 3], &[first + 3, first]] {
                    let (same, duplicate) = send(&t, sent).await.unwrap();
                    assert!(duplicate && same.version() == t.version(), "{sent:?}");
                }
                assert_eq!(known(send(&t, &[100, first + 3]).await), [(first + 3).to_string()]);
            }
        }
    }
    let rows: Vec<i32> = (0..3).flat_map(|round| 10 * round + 1..10 * round + 6).collect();
    assert_eq!(devices(&store).await[1..], rows);
    // The table's record is the only one left: neither those before it nor the files of the appends.
    let record = super::record_uri(&t).unwrap();
    let files = id_files(&store).await;
    assert!(files.len() == 1 && record.ends_with(&files[0]), "{files:?}");
}

/// An ingestion's state is in every snapshot's summary, whatever made it, until an append sets it again.
#[tokio::test]
async fn an_ingestions_state_is_carried_on() {
    let (lake, store) = faulty_lake();
    let t = lake.create_table("iot.r", &crate::testing::schema(), expiring(1)).await.unwrap();
    let state = |t: &Table, name: &str| {
        t.metadata().current_snapshot().unwrap().summary().additional_properties.get(name).cloned()
    };
    let with = |i: i32, props: &[(&str, &str)]| {
        let o = AppendOptions {
            batch_ids: vec![i.to_string().into(), format!("{i}-2").into()],
            properties: props.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect(),
            ..no_maintenance()
        };
        (vec![batch(&[(T0 + i64::from(i), i, 1.0)])], o)
    };
    let (rows, o) = with(1, &[("timelake.ingest.offset.shard-1", "17"), ("app.note", "x")]);
    let t = t.append(&rows, o).await.unwrap().0;
    let (rows, o) = with(2, &[("timelake.ingest.offset.shard-2", "5")]);
    let t = t.append(&rows, o).await.unwrap().0;
    assert_eq!(state(&t, "app.note"), None);
    // Compaction rewrites the files, and expiry takes the snapshots that set the state.
    let (t, report) = t.maintain(MaintainOptions::default()).await.unwrap();
    assert!(report.partitions_compacted == 1 && report.snapshots_expired == 2, "{report:?}");
    let (rows, o) = with(3, &[("timelake.ingest.offset.shard-1", "18")]);
    let after = t.append(&rows, o).await.unwrap().0;
    for (t, shard_1) in [(&t, "17"), (&after, "18"), (&table(&store).await, "18")] {
        assert_eq!(state(t, "timelake.ingest.offset.shard-1").as_deref(), Some(shard_1));
        assert_eq!(state(t, "timelake.ingest.offset.shard-2").as_deref(), Some("5"));
    }
    // The batches of a snapshot are its own.
    assert_eq!(state(&t, summary::BATCH_IDS), None);
}

/// How much the record keeps.
#[tokio::test]
async fn the_record_has_limits() {
    let kept = async |settings: &[(&str, &str)]| {
        let (lake, store) = faulty_lake();
        let mut o = expiring(1);
        o.properties.extend(settings.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())));
        let mut t = lake.create_table("iot.r", &crate::testing::schema(), o).await.unwrap();
        for ids in [&[1, 2][..], &[3], &[4], &[5]] {
            t = send(&t, ids).await.unwrap().0;
        }
        t = append(&expire(&t).await, 6).await.unwrap();
        t = expire(&t).await;
        assert_eq!(super::record_uri(&t).is_some(), t.contract().batch_id_retention.is_some());
        let all = [1, 2, 3, 4, 5].map(|i| i.to_string());
        let wanted = all.clone().map(|id| Wanted { id, is_next: false });
        match super::known_ids(&table(&store).await, &wanted).await.unwrap().is_duplicate() {
            Ok(has_all) => {
                if has_all {
                    all.to_vec()
                } else {
                    vec![]
                }
            }
            Err(WriteError::BatchesKnown(ids)) => ids,
            Err(e) => panic!("{e}"),
        }
    };
    assert_eq!(kept(&[]).await, ["1", "2", "3", "4", "5"]);
    assert_eq!(kept(&[(property::MAX_BATCH_IDS, "2")]).await, ["4", "5"]);
    assert_eq!(kept(&[(property::BATCH_ID_RETENTION, "off")]).await, Vec::<String>::new());
}

/// An expiry that stops after any of its requests, for good or with the store back right away: every batch is
/// known, and the next expiry deletes what it left.
#[tokio::test]
async fn a_stopped_expiry_forgets_no_batch() {
    let (lake, base) = faulty_lake();
    let mut o = expiring(1);
    o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "off".into());
    let mut t = table_with(&lake, o, 0..1).await;
    t = send(&t, &[1, 2]).await.unwrap().0;
    t = expire(&send(&t, &[3]).await.unwrap().0).await;
    t = send(&t, &[4, 5]).await.unwrap().0;
    append(&t, 6).await.unwrap();
    crate::flush().await;
    let mut stops = 0;
    loop {
        let store = base.fork();
        let t = reopen(&store).table("iot.r").await.unwrap();
        let mut held = store.hold_request(stops + 1);
        let done = tokio::select! {
            t = expire(&t).boxed_local() => Some(t),
            _ = held.arrived() => None,
        };
        drop(held);
        store.heal();
        store.cut(None);
        for sent in [&[1, 2][..], &[3], &[4, 5], &[5, 1, 3]] {
            assert!(send(&table(&store).await, sent).await.unwrap().1, "stopped at request {}: {sent:?}", stops + 1);
        }
        assert_eq!(devices(&store).await, [0, 1, 2, 3, 4, 5, 6], "stopped at request {}", stops + 1);
        // One more commit, so that the next expiry has something to do.
        make_lists_due(&reopen(&store), t.location()).await;
        let t = expire(&append(&table(&store).await, 7).await.unwrap()).await;
        assert!(send(&table(&store).await, &[4, 1]).await.unwrap().1);
        let files = id_files(&store).await;
        let orphaned = files.iter().filter(|file| !super::record_uri(&t).unwrap().ends_with(*file)).count();
        assert_eq!(orphaned, 0, "stopped at request {}: {files:?}", stops + 1);
        if done.is_some() {
            break;
        }
        stops += 1;
    }
    assert!(stops > 15, "{stops} requests");
}

/// A writer has a version whose files of ids are gone. It goes on from the newest.
#[tokio::test]
async fn a_writer_with_an_expired_version_finds_the_batches() {
    let (lake, store) = faulty_lake();
    let mut o = expiring(1);
    o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "off".into());
    let t = table_with(&lake, o, 0..1).await;
    let old = send(&t, &[1, 2]).await.unwrap().0;
    crate::flush().await;
    // This process read none of the files itself.
    let old = Table::cached(reopen(&store), old.without_lake());
    let mut t = table(&store).await;
    t = expire(&send(&t, &[3]).await.unwrap().0).await;
    t = expire(&append(&t, 4).await.unwrap()).await;
    assert!(send(&old, &[1, 3]).await.unwrap().1);
    assert_eq!(known(send(&old, &[1, 5]).await), ["1"]);
    let (new, duplicate) = send(&old, &[5, 6]).await.unwrap();
    assert!(!duplicate && new.version() == t.version() + 1);
    assert_eq!(devices(&store).await, [0, 1, 2, 3, 4, 5, 6]);
}

/// The batches a rollback takes out of the table can be sent again, also those that the record had. Those before
/// stay known.
#[tokio::test]
async fn a_rollback_forgets_the_batches_it_takes_out() {
    let (lake, store) = faulty_lake();
    let mut t = lake.create_table("iot.r", &crate::testing::schema(), expiring(1)).await.unwrap();
    t = expire(&send(&send(&t, &[1, 2]).await.unwrap().0, &[3]).await.unwrap().0).await;
    let to = t.metadata().current_snapshot_id().unwrap();
    t = send(&t, &[4, 5]).await.unwrap().0;
    t = t.rollback(to).await.unwrap();
    for t in [t.clone(), table(&store).await] {
        assert!(send(&t, &[1, 2, 3]).await.unwrap().1);
        assert_eq!(known(send(&t, &[4, 3]).await), ["3"]);
    }
    t = send(&t, &[4, 5]).await.unwrap().0;
    // The snapshot that was rolled back expires, and says nothing about the table.
    t = expire(&append(&t, 6).await.unwrap()).await;
    assert!(send(&t, &[1, 2, 3, 4, 5]).await.unwrap().1);
    assert_eq!(devices(&store).await, [1, 2, 3, 4, 5, 6]);
}

/// A writer has a version with the batches, and another process has taken them out of the table since, or the table is
/// gone. The writer doesn't say that they are in it.
#[tokio::test]
async fn batches_are_known_only_if_the_newest_version_has_them() {
    for ids in [&[1, 2][..], &[1, 5]] {
        let (lake, store) = faulty_lake();
        let empty = table_with(&lake, opts(), 0..1).await;
        let to = empty.metadata().current_snapshot_id().unwrap();
        let old = send(&empty, &[1, 2]).await.unwrap().0;
        // The version is still the newest: one look, besides writing the rows and removing them.
        crate::flush().await;
        store.cut(None);
        assert!(send(&old, &[1, 2]).await.unwrap().1);
        assert_eq!(store.requests(), 3);

        table(&store).await.rollback(to).await.unwrap();
        assert!(!send(&old, ids).await.unwrap().1, "{ids:?}");
        assert_eq!(devices(&store).await, [&[0], ids].concat());

        for again in [false, true] {
            let old = table(&store).await;
            reopen(&store).drop_table("iot.r").await.unwrap();
            if again {
                reopen(&store).create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
            }
            let e = send(&old, ids).await.unwrap_err();
            let expected = if again { "created again" } else { "the table was dropped" };
            assert!(e.to_string().contains(expected), "{ids:?}: {e}");
            if !again {
                let new = reopen(&store).create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
                send(&new, ids).await.unwrap();
            }
        }
    }
}

/// A tag keeps an older snapshot than the newest ones that expired. The record has the batches of both.
#[tokio::test]
async fn batches_before_a_tag_are_known() {
    let (lake, store) = faulty_lake();
    let mut o = expiring(1);
    o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "off".into());
    let t = table_with(&lake, o, 0..1).await;
    let t = send(&t, &[1, 2]).await.unwrap().0;
    let mut t = tag(&t, "backup").await;
    for i in 3..6 {
        t = send(&t, &[i]).await.unwrap().0;
    }
    let t = expire(&t).await;
    assert_eq!(t.metadata().snapshots().count(), 2, "the tag's and the newest");
    assert!(send(&table(&store).await, &[1, 2, 3, 4, 5]).await.unwrap().1);
}

/// Makes `snapshot` the current one, and takes `expired` out, as another engine would: without a word in the properties.
async fn roll_back_as_another_engine(table: &Table, snapshot: i64, expired: Option<i64>) -> Table {
    let rolled_back = publish_retrying(table, move |base| {
        async move {
            let to = SnapshotReference::new(snapshot, SnapshotRetention::branch(None, None, None));
            let next = base.next_metadata().set_ref(MAIN_BRANCH, to)?.remove_snapshots(expired.as_slice());
            Ok(Some((next.build()?.metadata, None, ())))
        }
        .boxed()
    });
    rolled_back.await.unwrap().0
}

/// Back to a tag, by Timelake or another engine, when the record has batches from before and after it: those from after it
/// aren't in the table any more, and can be sent again. Nothing but the history says so after another engine's rollback.
#[tokio::test]
async fn a_rollback_to_a_tag_forgets_the_batches_since() {
    for (by_another_engine, their_expiry) in [(false, false), (true, false), (true, true)] {
        // Right away, after another commit, and after an expiry of the snapshot that shows it.
        for since in 0..3 {
            let case = format!("another engine: {by_another_engine}, its expiry: {their_expiry}, since: {since}");
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, expiring(1), 0..1).await;
            let t = tag(&send(&t, &[1, 2]).await.unwrap().0, "backup").await;
            let to = t.metadata().current_snapshot_id().unwrap();
            let mut t = t;
            for i in 3..6 {
                t = send(&t, &[i]).await.unwrap().0;
            }
            t = expire(&t).await;
            let last = t.metadata().current_snapshot_id().unwrap();
            t = if by_another_engine {
                roll_back_as_another_engine(&t, to, their_expiry.then_some(last)).await
            } else {
                t.rollback(to).await.unwrap()
            };
            if since > 0 {
                t = append(&t, 6).await.unwrap();
            }
            if since > 1 {
                let untagged = publish_retrying(&t, |base| {
                    async move { Ok(Some((base.next_metadata().remove_ref("backup").build()?.metadata, None, ()))) }
                        .boxed()
                });
                t = expire(&untagged.await.unwrap().0).await;
                assert_eq!(t.metadata().snapshots().count(), 1, "{case}");
            }
            for t in [&t, &table(&store).await] {
                assert!(send(t, &[1, 2]).await.unwrap().1, "{case}");
                let found = t.find_batches(&["1", "3", "4", "5"].map(String::from)).await.unwrap();
                assert_eq!(found.into_keys().collect::<Vec<_>>(), ["1"], "{case}");
            }
            for i in 3..6 {
                let sent = send(&t, &[i]).await.unwrap();
                assert!(!sent.1, "{case}: {i}");
                t = sent.0;
            }
            let rows = if since > 0 { vec![0, 1, 2, 3, 4, 5, 6] } else { vec![0, 1, 2, 3, 4, 5] };
            assert_eq!(devices(&store).await, rows, "{case}");
            // They are in the record once, with the snapshot that has their rows.
            t = expire(&append(&t, 7).await.unwrap()).await;
            assert!(send(&t, &[1, 2, 3, 4, 5]).await.unwrap().1, "{case}");
        }
    }
}

/// Another program deletes a file of batch ids, as one that removes orphan files does. Nobody can tell then whether the
/// table has a batch, until maintenance has put an empty file in its place.
#[tokio::test]
async fn maintenance_replaces_a_lost_file_of_ids() {
    for lost in ["the record", "an append's", "a tag's"] {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..1).await;
        let first = t.metadata().current_snapshot_id().unwrap();
        let mut t = send(&t, &[1, 2]).await.unwrap().0;
        let mut rows = vec![0, 1, 2, 3, 4, 5];
        if lost == "a tag's" {
            // A snapshot that isn't in the table's history. Its file matters if somebody goes back to it.
            t = tag(&t, "backup").await.rollback(first).await.unwrap();
            rows = vec![0, 3, 4, 5];
        }
        t = expire(&send(&t, &[3, 4]).await.unwrap().0).await;
        crate::flush().await;
        let current = t.metadata().current_snapshot_id();
        let mut snapshots = t.metadata().snapshots();
        let uri = if lost == "the record" {
            super::record_uri(&t).unwrap().clone()
        } else {
            let snapshot = snapshots.find(|s| (Some(s.snapshot_id()) == current) == (lost == "an append's"));
            snapshot.unwrap().summary().additional_properties[summary::BATCH_IDS].clone()
        };
        reopen(&store).storage().delete(&uri).await.unwrap();

        // Rows without a batch id go on. A batch that the table has by what is left is still a duplicate.
        append(&table(&store).await, 5).await.unwrap();
        let there = if lost == "an append's" { 1 } else { 3 };
        assert!(send(&table(&store).await, &[there]).await.unwrap().1, "{lost}");
        if lost != "a tag's" {
            let e = send(&table(&store).await, &[9]).await.unwrap_err();
            assert!(matches!(&e, Error::BatchIdsLost(file) if *file == uri), "{lost}: {e}");
            for part in ["nothing was written", &uri, "timelake maintain"] {
                assert!(e.to_string().contains(part), "{e}");
            }
            let e = table(&store).await.find_batches(&["9".into()]).await.unwrap_err();
            assert!(matches!(e, Error::BatchIdsLost(_)), "{lost}: {e}");
            assert_eq!(table(&store).await.rows_of_batch("9").await.unwrap(), None);
        }
        assert_eq!(devices(&store).await, rows, "{lost}");

        let only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let steps = MaintainOptions { expire: false, ..only.clone() };
        assert_eq!(table(&store).await.maintain(steps).await.unwrap().1.batch_id_files_lost, 0);
        let (_, report) = table(&store).await.maintain(only.clone()).await.unwrap();
        assert_eq!((report.batch_id_files_lost, report.is_noop()), (1, false), "{lost}");
        assert_eq!(table(&store).await.maintain(only).await.unwrap().1.batch_id_files_lost, 0, "{lost}");
        assert!(send(&table(&store).await, &[there]).await.unwrap().1, "{lost}");
        let t = send(&table(&store).await, &[9]).await.unwrap().0;
        rows.push(9);
        assert_eq!(devices(&store).await, rows, "{lost}");
        // The empty file goes as the one before would have: with its snapshot, or when another record takes its place.
        let t = expire(&append(&t, 10).await.unwrap()).await;
        make_lists_due(&reopen(&store), t.location()).await;
        expire(&append(&t, 11).await.unwrap()).await;
        let left = table(&store).await;
        let named = Lost::of(super::summaries(&left), left.metadata().properties(), []);
        let files = id_files(&store).await;
        assert!(
            files.iter().all(|file| named.files().iter().any(|uri| uri.ends_with(file))),
            "{lost}: {files:?}, {named:?}"
        );
    }
}

/// Maintenance finds a lost file also if nothing is there to expire.
#[tokio::test]
async fn a_lost_file_is_replaced_without_an_expiry() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, opts(), 0..1).await;
    let t = send(&t, &[1, 2]).await.unwrap().0;
    crate::flush().await;
    let named = Lost::of(super::summaries(&t), t.metadata().properties(), []);
    reopen(&store).storage().delete(&named.files()[0]).await.unwrap();
    let only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    let (after, report) = table(&store).await.maintain(only).await.unwrap();
    assert_eq!((report.batch_id_files_lost, report.snapshots_expired, after.version()), (1, 0, t.version()));
    assert!(!send(&table(&store).await, &[3]).await.unwrap().1);
}

/// While maintenance looks for a lost file, an expiry takes it out of use. Nothing is left in its place.
#[tokio::test]
async fn an_expiry_meanwhile_leaves_no_replaced_file() {
    // Before the listing, and before the write.
    for written in [false, true] {
        let (lake, store) = faulty_lake();
        let mut o = expiring(1);
        o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "off".into());
        let t = table_with(&lake, o, 0..1).await;
        let t = append(&send(&t, &[1, 2]).await.unwrap().0, 3).await.unwrap();
        crate::flush().await;
        let named = Lost::of(super::summaries(&t), t.metadata().properties(), []);
        let uri = named.files()[0].clone();
        reopen(&store).storage().delete(&uri).await.unwrap();
        let name = uri.rsplit('/').next().unwrap().to_string();
        let mut held = if written { store.hold(Op::Put, &name) } else { store.hold(Op::List, "/metadata") };
        let (lost, ()) = tokio::join!(super::replace_lost(&t), async {
            held.arrived().await;
            expire(&table(&store).await).await;
            held.release();
        });
        assert_eq!(lost.unwrap(), 0, "written: {written}");
        assert_eq!(table(&store).await.metadata().snapshots().count(), 1);
        assert!(store.paths().await.iter().all(|path| !path.ends_with(&name)), "written: {written}");
    }
}

/// The batches of a flush are asked for in one call, which reads each file once, and says which came in one append.
#[tokio::test]
async fn batches_are_found_with_their_append() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, expiring(1), 0..1).await;
    let (first, _) = send(&t, &[1, 2, 3]).await.unwrap();
    let (second, _) = send(&first, &[4]).await.unwrap();
    let (third, _) = send(&second, &[5, 6]).await.unwrap();
    let current = |t: &Table| t.metadata().current_snapshot_id();
    let ids = |range: std::ops::Range<i32>| range.map(|id| id.to_string()).collect::<Vec<_>>();
    let expected = [
        (1, current(&first)),
        (2, current(&first)),
        (3, current(&first)),
        (4, current(&second)),
        (5, current(&third)),
        (6, current(&third)),
    ];
    let expected = HashMap::from(expected.map(|(id, append)| (id.to_string(), append)));
    let reopened = table(&store).await;
    let before = store.gets();
    assert_eq!(reopened.find_batches(&ids(0..9)).await.unwrap(), expected);
    assert_eq!(store.gets() - before, 2);
    assert_eq!(reopened.find_batches(&ids(0..9)).await.unwrap(), expected);
    assert_eq!(store.gets() - before, 2);

    let devices = async |t: &Table, append: Option<i64>| {
        let rows = t.rows_of_append(append.unwrap()).await.unwrap()?;
        let mut devices: Vec<i32> =
            rows.iter().flat_map(|rows| rows.column(1).as_primitive::<Int32Type>().values().to_vec()).collect();
        devices.sort_unstable();
        Some(devices)
    };
    assert_eq!(devices(&reopened, current(&first)).await.unwrap(), [1, 2, 3]);
    // Of a batch that came with others, nobody can tell which rows are its own. No file says so.
    let before = store.gets();
    assert!(reopened.rows_of_batch("2").await.unwrap().is_none());
    assert!(reopened.rows_of_batch("7").await.unwrap().is_none());
    assert_eq!(store.gets(), before);
    let of_one = reopened.rows_of_batch("4").await.unwrap().unwrap();
    assert_eq!(of_one.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

    // The table still knows the batches of expired snapshots, but not which rows were theirs.
    let t = append(&reopened, 9).await.unwrap();
    let t = expire(&t).await;
    for t in [&t, &table(&store).await] {
        assert_eq!(
            t.find_batches(&ids(0..9)).await.unwrap(),
            HashMap::from_iter(ids(1..7).into_iter().map(|id| (id, None)))
        );
        assert!(devices(t, current(&first)).await.is_none() && t.rows_of_batch("2").await.unwrap().is_none());
    }
}

/// How many requests an append with ids makes, beside one without: its file goes out with the data, and nothing is
/// read for it.
#[tokio::test]
async fn ids_cost_one_request() {
    let (lake, store) = faulty_lake();
    let mut t = table_with(&lake, opts(), 0..1).await;
    let mut requests = async |ids: &[i32]| {
        crate::flush().await;
        store.cut(None);
        t = match ids {
            [] => append(&t, 50).await.unwrap(),
            ids => send(&t, ids).await.unwrap().0,
        };
        crate::flush().await;
        store.requests()
    };
    let without = requests(&[]).await;
    assert_eq!(requests(&[1]).await, without);
    // Two partitions of rows would be two files of data: these are all of one hour.
    let several = requests(&[2, 3, 4]).await;
    assert_eq!(several, without + 1);
    // The table has files of ids now, which this process wrote and has kept.
    assert_eq!(requests(&[5, 6, 7]).await, several);
    assert_eq!(requests(&[8]).await, without);
}
