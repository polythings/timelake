//! Commits through the catalog beside commits and drops that go straight to the bucket. Each test holds one writer's
//! conditional write at the store until the other one is through, so the race is there every time.

use std::sync::Arc;

use futures::FutureExt;
use serde_json::json;
use tokio::task::JoinHandle;

use crate::store::{Fault, FaultyStore};
use crate::{Client, TABLE, append, error, foreign, options, rows, schema, setup};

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

/// A storage error before the write is no unknown outcome: nothing was committed, and the client may repeat it.
#[tokio::test]
async fn storage_that_doesnt_answer_is_unavailable() {
    let (_, store, client) = setup().await;
    let body = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    store.set(Fault::Break);
    assert_eq!(client.post(TABLE, &body).await.0, 500);
    // The store is still broken: now the table can't even be read.
    let (status, answer) = client.post(TABLE, &body).await;
    assert_eq!((status, error(&answer)), (503, "ServiceUnavailableException"), "{answer}");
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
                    // The engine gives up after ten lost races, which is no loss: it says so.
                    while let Err(e) = append(&lake.table("iot.r").await.unwrap(), &row).await {
                        assert!(matches!(e, timelake::Error::Conflict(_)), "{e}");
                    }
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
