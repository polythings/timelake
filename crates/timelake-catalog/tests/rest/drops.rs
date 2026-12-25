//! Dropping tables: what goes, what stays, and that the client is told right. What the engine's drops do at each of their
//! steps is tested there.

use std::sync::Arc;

use serde_json::json;
use timelake::{Error, MaintainOptions};

use crate::store::{Fault, FaultyStore};
use crate::{Client, TABLE, append, error, foreign, message, options, rows, schema, setup};

/// The table's files, but for the head, which is written in the background.
async fn files(store: &Arc<FaultyStore>) -> Vec<String> {
    let mut paths = store.paths().await;
    paths.retain(|path| path.contains("/iot/r/") && !path.ends_with("/timelake-head"));
    paths
}

async fn drop(client: &Client, query: &str) -> (u16, serde_json::Value) {
    client.delete(&format!("{TABLE}{query}")).await
}

/// As `DROP TABLE` in most engines: the name is free, and every file is there, until the name is purged.
#[tokio::test]
async fn without_purge_every_file_stays() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    timelake::flush().await;
    let before = files(&store).await;
    assert_eq!(drop(&client, "").await.0, 204);
    let mut after = files(&store).await;
    after.retain(|path| !path.ends_with("/v3.metadata.json"));
    assert_eq!(after, before);

    assert_eq!(client.get(TABLE).await.0, 404);
    assert_eq!(client.head(TABLE).await, 404);
    assert_eq!(client.get("/v1/namespaces/iot/tables").await.1, json!({"identifiers": []}));
    assert_eq!(client.get("/v1/namespaces").await.1, json!({"namespaces": [["iot"]]}));
    assert!(matches!(store.lake().table("iot.r").await, Err(Error::NotFound(_))));
    // There is no table to drop, and there are files to purge.
    let (status, answer) = drop(&client, "?purgeRequested=false").await;
    assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{answer}");
    assert_eq!(drop(&client, "?purgeRequested=true").await.0, 204);
    assert_eq!(files(&store).await, ["wh/iot/r/metadata/v4.metadata.json", "wh/iot/r/metadata/version-hint.text"]);
    for purge in ["false", "true"] {
        let (status, answer) = drop(&client, &format!("?purgeRequested={purge}")).await;
        assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{answer}");
    }
}

/// The next table under the name reads none of the files kept, and its maintenance leaves them. Purging it deletes all.
#[tokio::test]
async fn a_table_created_beside_kept_files() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0), (1, 2, 2.0)]).await.unwrap();
    timelake::flush().await;
    assert_eq!(drop(&client, "").await.0, 204);
    let kept = files(&store).await;

    let next = store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    assert_eq!(rows(&store).await, "");
    append(&next, &[(5, 5, 5.0)]).await.unwrap();
    let commit = foreign::append(&client, &store.lake(), &[(6, 6, 6.0)]).await;
    assert_eq!(client.post(TABLE, &commit).await.0, 200);
    let next = store.lake().table("iot.r").await.unwrap();
    next.maintain(MaintainOptions::default()).await.unwrap();
    timelake::flush().await;
    assert_eq!(rows(&store).await, "|5|5|5.0|\n|6|6|6.0|");
    let now = files(&store).await;
    assert!(kept.iter().all(|path| now.contains(path)), "{kept:?}\n{now:?}");

    assert_eq!(drop(&client, "?purgeRequested=true").await.0, 204);
    assert_eq!(files(&store).await.len(), 2, "{:?}", files(&store).await);
}

#[tokio::test]
async fn a_purge_leaves_other_tables_alone() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    // A name that starts with the other's, and the same name in another namespace.
    for name in ["iot.r2", "lab.r"] {
        let other = store.lake().create_table(name, &schema(), options()).await.unwrap();
        append(&other, &[(0, 1, 1.0)]).await.unwrap();
    }
    timelake::flush().await;
    let others = |paths: Vec<String>| paths.into_iter().filter(|p| !p.contains("/iot/r/")).collect::<Vec<_>>();
    let before = others(store.paths().await);
    assert_eq!(drop(&client, "?purgeRequested=true").await.0, 204);
    assert_eq!(others(store.paths().await), before);
}

/// `PyIceberg` sends `True` and `False`, the others small letters. What is neither may mean either: nothing happens.
#[tokio::test]
async fn purge_is_asked_for_in_any_case() {
    for (purge, deletes) in [("true", true), ("True", true), ("TRUE", true), ("false", false), ("False", false)] {
        let (table, store, client) = setup().await;
        append(&table, &[(0, 1, 1.0)]).await.unwrap();
        assert_eq!(drop(&client, &format!("?purgeRequested={purge}")).await.0, 204);
        let is_kept = store.paths().await.iter().any(|path| path.ends_with(".parquet"));
        assert_eq!(is_kept, !deletes, "{purge}");
    }
    let (_, store, client) = setup().await;
    timelake::flush().await;
    let before = store.paths().await;
    for unclear in
        ["purgeRequested=yes", "purgeRequested=1", "purgeRequested=", "purgeRequested=false&purgeRequested=true"]
    {
        let (status, answer) = drop(&client, &format!("?{unclear}")).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{unclear}: {answer}");
    }
    assert_eq!((store.paths().await, client.get(TABLE).await.0), (before, 200));
}

/// Files that aren't Timelake's are nobody's table: a purge says so, as the engine does, and deletes nothing.
#[tokio::test]
async fn files_of_another_program_stay() {
    let (_, store, client) = setup().await;
    timelake::flush().await;
    let uri = "memory://test/wh/iot/other/data/readings.parquet";
    store.lake().storage().write(uri, "rows".into()).await.unwrap();
    let before = store.paths().await;
    let other = "/v1/namespaces/iot/tables/other";
    assert_eq!(client.delete(other).await.0, 404);
    let (status, answer) = client.delete(&format!("{other}?purgeRequested=true")).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    assert!(message(&answer).contains("files of another program, which stay, such as"), "{answer}");
    assert_eq!(store.paths().await, before);
}

/// A drop is a commit: if its answer is lost, it is read back. If that fails too, nobody knows, and the client is told
/// so. Asked again, the catalog finds the table dropped, or drops it.
#[tokio::test]
async fn a_drop_whose_answer_was_lost() {
    for purge in ["false", "true"] {
        for (fault, status, again) in [
            (Fault::LandThenFail, 204, None),
            (Fault::Fail, 500, Some(204)),
            (Fault::Break, 500, Some(204)),
            // Dropped: there is nothing for the second one but the files, if it is to delete them.
            (Fault::LandThenBreak, 500, Some(if purge == "true" { 204 } else { 404 })),
        ] {
            let (table, store, client) = setup().await;
            append(&table, &[(0, 1, 1.0)]).await.unwrap();
            timelake::flush().await;
            let query = format!("?purgeRequested={purge}");
            store.set(fault);
            let (first, answer) = drop(&client, &query).await;
            store.set(Fault::None);
            assert_eq!(first, status, "{purge}, {fault:?}: {answer}");
            if let Some(again) = again {
                assert_eq!(error(&answer), "CommitStateUnknownException", "{purge}, {fault:?}: {answer}");
                assert_eq!(drop(&client, &query).await.0, again, "{purge}, {fault:?}");
            }
            assert_eq!(client.get(TABLE).await.0, 404, "{purge}, {fault:?}");
            let has_files = store.paths().await.iter().any(|path| path.ends_with(".parquet"));
            assert_eq!(has_files, purge == "false", "{purge}, {fault:?}");
        }
    }
}
