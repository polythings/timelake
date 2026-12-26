//! Commits through the catalog beside commits and drops that go straight to the bucket. Each test holds one writer's
//! conditional write at the store until the other one is through, so the race is there every time.

use std::sync::Arc;

use chrono::{DateTime, TimeDelta};
use futures::FutureExt;
use iceberg::spec::{FormatVersion, ManifestList};
use serde_json::json;
use timelake::MaintainOptions;
use tokio::task::JoinHandle;

use crate::expiry::expire_all;
use crate::foreign::Writes;
use crate::store::{Fault, FaultyStore};
use crate::{Client, TABLE, append, error, foreign, message, options, rows, schema, setup};

/// A commit of `body` through the catalog, in a task of its own.
fn commit(client: &Client, body: &serde_json::Value) -> JoinHandle<(u16, serde_json::Value)> {
    let (client, body) = (client.clone(), body.clone());
    tokio::spawn(async move { client.post(TABLE, &body).await })
}

/// Both make version 2, and the direct one is first. The catalog's rows are not in the table, its client is told so, and
/// the same rows go in on top of the newer version.
#[tokio::test]
async fn a_direct_append_wins_and_the_client_is_told() {
    let (table, store, client) = setup().await;
    let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let mut held = store.hold();
    let catalogs = commit(&client, &body);
    held.arrived().await;
    let direct = append(&table, &[(0, 1, 1.0)]).await.unwrap();
    assert_eq!(direct.version(), 2, "the version that the catalog's commit is about to write");
    held.release();
    let (status, answer) = catalogs.await.unwrap();
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    assert_eq!(rows(&store).await, "|0|1|1.0|");

    let again = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    assert_eq!(client.post(TABLE, &again).await.0, 200);
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|");
}

/// Both make version 2, and the catalog's is first: the direct writer goes on top of it by itself.
#[tokio::test]
async fn a_direct_append_that_loses_goes_on_top_of_the_catalogs() {
    let (table, store, client) = setup().await;
    let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let mut held = store.hold();
    let direct = tokio::spawn(async move { append(&table, &[(0, 1, 1.0)]).await });
    held.arrived().await;
    let (status, answer) = client.post(TABLE, &body).await;
    assert_eq!(status, 200, "{answer}");
    assert!(answer["metadata-location"].as_str().unwrap().ends_with("/v2.metadata.json"), "{answer}");
    held.release();
    assert_eq!(direct.await.unwrap().unwrap().version(), 3);
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|");
}

/// A change that still holds on the newer version is made there: the client needn't send it again.
#[tokio::test]
async fn a_change_of_settings_is_made_again_on_the_newer_version() {
    let (table, store, client) = setup().await;
    let uuid = client.get(TABLE).await.1["metadata"]["table-uuid"].clone();
    let body = json!({
        "requirements": [{"type": "assert-table-uuid", "uuid": uuid}],
        "updates": [{"action": "set-properties", "updates": {"owner": "ada"}}],
    });
    let mut held = store.hold();
    let catalogs = commit(&client, &body);
    held.arrived().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    held.release();
    let (status, answer) = catalogs.await.unwrap();
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["metadata"]["properties"]["owner"], "ada");
    assert_eq!(answer["metadata"]["snapshots"].as_array().unwrap().len(), 1, "with the direct writer's snapshot");
    assert_eq!(rows(&store).await, "|0|1|1.0|");
}

/// Who drops the table: Timelake, straight in the bucket, or a client of the catalog, with its files or without.
const DROPS: [Option<&str>; 3] = [None, Some("?purgeRequested=true"), Some("")];

async fn drop_as(who: Option<&str>, store: &Arc<FaultyStore>, client: &Client) {
    match who {
        None => assert!(store.lake().drop_table("iot.r").await.unwrap()),
        Some(query) => assert_eq!(client.delete(&format!("{TABLE}{query}")).await.0, 204, "{query}"),
    }
}

/// Whether there is no table, and what is left of its data is what the drop was to leave.
async fn is_dropped(who: Option<&str>, store: &Arc<FaultyStore>, client: &Client) {
    assert_eq!(client.get(TABLE).await.0, 404, "{who:?}");
    let has_data = store.paths().await.iter().any(|path| path.ends_with(".parquet"));
    assert_eq!(has_data, who == Some(""), "{who:?}: {:?}", store.paths().await);
}

/// The table is dropped while a commit is about to be written: the commit doesn't bring it back.
#[tokio::test]
async fn a_drop_wins_over_a_commit() {
    for who in DROPS {
        let (_, store, client) = setup().await;
        let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
        let mut held = store.hold();
        let catalogs = commit(&client, &body);
        held.arrived().await;
        drop_as(who, &store, &client).await;
        held.release();
        let (status, answer) = catalogs.await.unwrap();
        assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{who:?}: {answer}");
        is_dropped(who, &store, &client).await;
    }
}

/// The commit is written while the drop is about to be: it was in the table, and goes with it.
#[tokio::test]
async fn a_commit_before_a_drop_goes_with_the_table() {
    for who in DROPS {
        let (_, store, client) = setup().await;
        let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
        let mut held = store.hold();
        let dropped = tokio::spawn({
            let (store, client) = (store.clone(), client.clone());
            async move { drop_as(who, &store, &client).await }
        });
        held.arrived().await;
        assert_eq!(client.post(TABLE, &body).await.0, 200);
        assert_eq!(rows(&store).await, "|1|1|2.0|");
        held.release();
        dropped.await.unwrap();
        is_dropped(who, &store, &client).await;
    }
}

/// Another table has the name by the time the commit is written: it gets none of the old one's rows.
#[tokio::test]
async fn a_commit_never_goes_to_another_table_with_the_name() {
    let (_, store, client) = setup().await;
    // Without the requirement that names the table.
    let mut body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    body["requirements"] = json!([]);
    let mut held = store.hold();
    let catalogs = commit(&client, &body);
    held.arrived().await;
    let lake = store.lake();
    lake.drop_table("iot.r").await.unwrap();
    let other = lake.create_table("iot.r", &schema(), options()).await.unwrap();
    append(&other, &[(5, 5, 5.0)]).await.unwrap();
    held.release();
    let (status, answer) = catalogs.await.unwrap();
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    assert_eq!(rows(&store).await, "|5|5|5.0|");
}

/// The write landed and its answer was lost: the version is read back, and the commit is confirmed. "Failed" would make
/// the client delete files that the table has.
#[tokio::test]
async fn a_commit_that_landed_is_confirmed() {
    let (_, store, client) = setup().await;
    let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    store.set(Fault::LandThenFail);
    let (status, answer) = client.post(TABLE, &body).await;
    assert_eq!(status, 200, "{answer}");
    store.set(Fault::None);
    assert_eq!(rows(&store).await, "|1|1|2.0|");
}

/// The write got no answer, and neither did the check afterwards, or it found nothing, though the write may still
/// arrive: the client learns that nobody knows, whether the commit is in the table or not. When the store is back, the same request is the way to find out: the rows are there once.
#[tokio::test]
async fn an_unknown_outcome_is_reported_as_unknown() {
    for (fault, landed) in [(Fault::Fail, false), (Fault::Break, false), (Fault::LandThenBreak, true)] {
        let (_, store, client) = setup().await;
        let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
        store.set(fault);
        let (status, answer) = client.post(TABLE, &body).await;
        assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{fault:?}: {answer}");
        store.set(Fault::None);
        assert_eq!(rows(&store).await, if landed { "|1|1|2.0|" } else { "" }, "{fault:?}");
        let (status, answer) = client.post(TABLE, &body).await;
        assert_eq!(status, 200, "{fault:?}: {answer}");
        assert_eq!(rows(&store).await, "|1|1|2.0|", "{fault:?}");
    }
}

/// A storage error before the write is no unknown outcome: nothing was committed, and the client may repeat it. But rows
/// can be there from a request before that one.
#[tokio::test]
async fn storage_that_doesnt_answer_is_unavailable() {
    let (_, store, client) = setup().await;
    let append = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let set = json!({
        "requirements": [],
        "updates": [{"action": "set-properties", "updates": {"owner": "ada"}}],
    });
    store.set(Fault::LandThenBreak);
    assert_eq!(client.post(TABLE, &append).await.0, 500);
    // The store is still broken: now the table can't even be read.
    let (status, answer) = client.post(TABLE, &set).await;
    assert_eq!((status, error(&answer)), (503, "ServiceUnavailableException"), "{answer}");
    let (status, answer) = client.post(TABLE, &append).await;
    assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{answer}");
    store.set(Fault::None);
    assert_eq!(client.post(TABLE, &append).await.0, 200);
    assert_eq!(rows(&store).await, "|1|1|2.0|");
}

/// An engine sends a commit again, whose answer got lost. The table doesn't have its snapshot any more, and can still
/// have its rows. Told that the commit failed, the engine would delete their files, or add them once more.
#[tokio::test]
async fn a_repeated_commit_isnt_told_that_it_failed() {
    for says_which in [true, false] {
        for what in ["expired", "compacted", "dropped", "dropped and created"] {
            let case = format!("{what}, says which table: {says_which}");
            let (table, store, client) = setup().await;
            let mut body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
            if !says_which {
                body["requirements"] = json!([]);
            }
            assert_eq!(client.post(TABLE, &body).await.0, 200, "{case}");
            match what {
                "expired" | "compacted" => {
                    let table = append(&table, &[(2, 1, 3.0)]).await.unwrap();
                    if what == "compacted" {
                        table.maintain(MaintainOptions::default()).await.unwrap();
                    }
                    expire_all(&store, &client).await;
                }
                _ => assert_eq!(client.delete(TABLE).await.0, 204, "{case}"),
            }
            if what == "dropped and created" {
                store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
            }
            let before = client.get(TABLE).await;
            let (status, answer) = client.post(TABLE, &body).await;
            assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{case}: {answer}");
            assert_eq!(client.get(TABLE).await, before, "{case}");
        }
    }
}

/// An engine that has had a table open for long appends to it. The snapshot with its number has expired, but it had been
/// there before the engine wrote its files. So it can be told that its commit failed, and try again.
#[tokio::test]
async fn a_late_commit_is_a_failure() {
    let (table, store, client) = setup().await;
    let (_, loaded) = client.get(TABLE).await;
    let mut table = table;
    for row in 0..3 {
        table = append(&table, &[(row, 1, 1.0)]).await.unwrap();
    }
    expire_all(&store, &client).await;
    let (before, metadata) = (rows(&store).await, serde_json::from_value(loaded["metadata"].clone()).unwrap());
    let snapshot = foreign::snapshot(&store.lake(), &metadata, &[(9, 9, 9.0)], "append", Writes::Data).await;
    for asserted in [true, false] {
        let uuid = json!({"type": "assert-table-uuid", "uuid": metadata.uuid()});
        let body = json!({
            "requirements": if asserted { vec![uuid] } else { vec![] },
            "updates": [
                {"action": "add-snapshot", "snapshot": snapshot},
                {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot["snapshot-id"]},
            ],
        });
        let (status, answer) = client.post(TABLE, &body).await;
        assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");

        // Once the versions before its files are gone, nothing tells any more.
        let later = store.fork();
        let version = store.lake().table("iot.r").await.unwrap().version();
        for old in 1..version {
            later
                .lake()
                .storage()
                .delete(&format!("memory://test/wh/iot/r/metadata/v{old}.metadata.json"))
                .await
                .unwrap();
        }
        let client = Client::new(later.lake());
        assert_eq!(client.post(TABLE, &body).await.0, 409, "the newest version is older, too");
        append(&later.lake().table("iot.r").await.unwrap(), &[(5, 1, 1.0)]).await.unwrap();
        later
            .lake()
            .storage()
            .delete(&format!("memory://test/wh/iot/r/metadata/v{version}.metadata.json"))
            .await
            .unwrap();
        let (status, answer) = client.post(TABLE, &body).await;
        assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{answer}");
        assert!(message(&answer).contains("Load the table again"), "{answer}");
    }
    assert_eq!(rows(&store).await, before);
}

/// What the times of the files say of a commit that is sent when the snapshot with its number has expired: 409 is right
/// only if the commit was never in the table.
#[tokio::test]
async fn what_the_times_of_files_say() {
    // The client writes its manifest 300 ms after a full second. When it was the turn of its manifest list, and of the
    // table's versions, in ms from that second:
    for (what, was_committed, list, versions, status) in [
        ("committed in the same second", true, 310, 900, 500),
        ("committed in the next one", true, 310, 1_100, 500),
        ("committed, and the list written again an hour later", true, 3_600_310, 900, 500),
        ("committed, by clocks that are 10 s apart", true, 310, -9_100, 500),
        // This is what the clocks of a store mustn't do.
        ("committed, by clocks that are an hour apart", true, 310, -3_599_100, 409),
        ("late by less than the clocks can be apart", false, 310, -9_100, 500),
        ("late by more", false, 310, -11_000, 409),
        ("late, and the list written again an hour later", false, 3_600_310, -11_000, 409),
    ] {
        for in_whole_seconds in [false, true] {
            let case = format!("{what}, in whole seconds: {in_whole_seconds}");
            let (table, store, client) = setup().await;
            let body = foreign::append(&client, &store.lake(), &[(9, 9, 9.0)]).await;
            if was_committed {
                assert_eq!(client.post(TABLE, &body).await.0, 200, "{case}");
            } else {
                append(&table, &[(1, 1, 1.0)]).await.unwrap();
            }
            append(&store.lake().table("iot.r").await.unwrap(), &[(2, 1, 1.0)]).await.unwrap();
            expire_all(&store, &client).await;
            let newest = store.lake().table("iot.r").await.unwrap().version();

            let at = |ms: i64| {
                let ms = if in_whole_seconds { ms.div_euclid(1000) * 1000 } else { ms };
                DateTime::UNIX_EPOCH + TimeDelta::days(1) + TimeDelta::milliseconds(ms)
            };
            let snapshot = &body["updates"][0]["snapshot"];
            let uri = snapshot["manifest-list"].as_str().unwrap();
            let path = uri.strip_prefix("memory://test/").unwrap();
            let read = ManifestList::parse_with_version(&store.read(path).await, FormatVersion::V2).unwrap();
            store.set_written(uri, at(list));
            store.set_written(&read.entries()[0].manifest_path, at(300));
            store.set_written("memory://test/wh/iot/r/metadata/v1.metadata.json", at(-7_200_000));
            for version in 2..=newest {
                store.set_written(&format!("memory://test/wh/iot/r/metadata/v{version}.metadata.json"), at(versions));
            }
            let (answered, answer) = client.post(TABLE, &body).await;
            assert_eq!(answered, status, "{case}: {answer}");
        }
    }
}

/// Another commit was first. Its snapshot has the number that this one was to get, so this one was never in the table:
/// also if the table was dropped since, and its files kept.
#[tokio::test]
async fn a_lost_race_is_a_failure() {
    let (table, store, client) = setup().await;
    let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    append(&table, &[(2, 1, 3.0)]).await.unwrap();
    timelake::flush().await;
    // In a process each that doesn't have the table yet.
    let before = store.requests();
    let (status, answer) = Client::new(store.lake()).post(TABLE, &body).await;
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    let requests = store.requests() - before;
    let before = store.requests();
    assert_eq!(Client::new(store.lake()).get(TABLE).await.0, 200);
    assert_eq!(requests, store.requests() - before, "as many requests as it takes to load the table");
    assert_eq!(client.delete(TABLE).await.0, 204);
    let (status, answer) = client.post(TABLE, &body).await;
    assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{answer}");
}

/// A client that stops waiting doesn't stop its commit halfway.
#[tokio::test]
async fn a_commit_finishes_without_its_client() {
    let (_, store, client) = setup().await;
    let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let mut held = store.hold();
    let mut request = Box::pin(client.post(TABLE, &body));
    // Polled until its write waits, then dropped.
    futures::select_biased! {
        () = held.arrived().fuse() => {}
        answer = (&mut request).fuse() => panic!("{answer:?}"),
    }
    drop(request);
    held.release();
    let done = async {
        while rows(&store).await.is_empty() {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), done).await.unwrap();
}

/// Timelake writers and engines commit at the same time: every row that was confirmed is there, once, and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_lose_nothing() {
    const WRITERS: i64 = 4;
    const COMMITS: i64 = 6;
    let (_, store, client) = setup().await;
    let mut tasks = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let (store, client) = (store.clone(), client.clone());
        tasks.spawn(async move {
            // Each with a lake of its own, as processes have.
            let lake = store.lake();
            for i in 0..COMMITS {
                let row = [(writer * 1000 + i, i32::try_from(writer).unwrap(), 1.0)];
                if writer % 2 == 0 {
                    append(&lake.table("iot.r").await.unwrap(), &row).await.unwrap();
                    continue;
                }
                loop {
                    let body = foreign::append(&client, &lake, &row).await;
                    match client.post(TABLE, &body).await {
                        (200, _) => break,
                        (409, answer) => assert_eq!(error(&answer), "CommitFailedException"),
                        (status, answer) => panic!("{status}: {answer}"),
                    }
                }
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
    let expected: Vec<String> =
        (0..WRITERS).flat_map(|w| (0..COMMITS).map(move |i| format!("|{}|{w}|1.0|", w * 1000 + i))).collect();
    assert_eq!(rows(&store).await, expected.join("\n"));
}
