//! What a client is spared that has a table already (`ETag`), and what the catalog is spared that has looked for it
//! (`Catalog::with_max_age`).

use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Method, header};
use serde_json::Value;
use timelake_catalog::Catalog;

use crate::{Client, TABLE, append, error, foreign, options, schema, setup};

/// The status, tag, and body of the answer to a client that sends `If-None-Match`.
async fn load(client: &Client, path: &str, has: Option<&str>) -> (u16, String, Value) {
    let has = has.map(|tags| (header::IF_NONE_MATCH, tags.parse().unwrap()));
    let headers = HeaderMap::from_iter(has);
    let (status, headers, body) = client.send_with(Method::GET, path, headers, Body::empty()).await;
    (status, headers[header::ETAG].to_str().unwrap().to_string(), body)
}

#[tokio::test]
async fn a_table_that_the_client_has_isnt_sent_again() {
    let (table, store, client) = setup().await;
    let (status, tag, _) = load(&client, TABLE, None).await;
    assert_eq!(status, 200);
    let strong = tag.trim_start_matches("W/").to_string();
    for has in [&tag, &strong, "*", &format!("\"other\", {tag}")] {
        assert_eq!(load(&client, TABLE, Some(has)).await, (304, tag.clone(), Value::Null), "{has}");
    }
    // Another catalog of the same bucket has the same tag for it.
    assert_eq!(load(&Client::new(store.lake()), TABLE, Some(&tag)).await.0, 304);
    let (status, refs, _) = load(&client, &format!("{TABLE}?snapshots=refs"), Some(&tag)).await;
    assert_eq!((status, refs != tag), (200, true), "with other snapshots it is another answer");

    let mut tags = vec![tag, refs];
    let mut expect_new = async |what: &str| {
        let (status, tag, _) = load(&client, TABLE, Some(&tags.join(", "))).await;
        assert_eq!((status, tags.contains(&tag)), (200, false), "{what}");
        tags.push(tag);
    };
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    expect_new("an append by another process").await;
    // As a table that was dropped with its files deleted by hand: the next one has the same version numbers.
    let lake = store.lake();
    for file in lake.storage().list(table.location()).await.unwrap() {
        lake.storage().delete(&file.uri).await.unwrap();
    }
    let next = lake.create_table("iot.r", &schema(), options()).await.unwrap();
    append(&next, &[(0, 1, 2.0)]).await.unwrap();
    expect_new("another table of the name").await;
}

/// The answers to a create and a commit have the table, too, so a client needs no load after them.
#[tokio::test]
async fn a_create_and_a_commit_say_what_the_client_has() {
    let (_, store, client) = setup().await;
    let schema = client.get(TABLE).await.1["metadata"]["schemas"][0].clone();
    let commit = foreign::append(&client, &store.lake(), &[(0, 1, 1.0)]).await;
    let new = serde_json::json!({"name": "s", "schema": schema});
    let staged = serde_json::json!({"name": "t", "schema": schema, "stage-create": true});
    let tables = TABLE.trim_end_matches("/r");
    for (path, body, table) in [(TABLE, commit, Some("r")), (tables, new, Some("s")), (tables, staged, None)] {
        let body = Body::from(body.to_string());
        let (status, headers, answer) = client.send_with(Method::POST, path, HeaderMap::new(), body).await;
        assert_eq!(status, 200, "{answer}");
        let tag = headers.get(header::ETAG).map(|tag| tag.to_str().unwrap());
        assert_eq!(tag.is_some(), table.is_some(), "{path}: a table that isn't there has no version");
        if let Some(table) = table {
            assert_eq!(load(&client, &format!("{tables}/{table}"), tag).await.0, 304, "{table}");
        }
    }
}

#[tokio::test]
async fn a_table_is_loaded_from_memory_for_as_long_as_it_may() {
    let (table, store, _) = setup().await;
    for (max_age, from_memory) in [(Duration::ZERO, false), (Duration::from_hours(1), true)] {
        let client = Client::of(Catalog::new(store.lake()).with_max_age(max_age));
        let (_, tag, _) = load(&client, TABLE, None).await;
        let before = store.requests();
        assert_eq!(load(&client, TABLE, Some(&tag)).await.0, 304, "{max_age:?}");
        assert_eq!(client.head(TABLE).await, 204);
        assert_eq!(store.requests() == before, from_memory, "{max_age:?}");
    }

    let client = Client::of(Catalog::new(store.lake()).with_max_age(Duration::from_hours(1)));
    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let table = append(&table, &[(0, 1, 1.0)]).await.unwrap();
    assert!(client.get(TABLE).await.1["metadata"]["snapshots"].is_null(), "what others commit is seen later");
    // A commit starts from the newest version, and the load that follows a refusal has that one.
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let (status, committed) = client.post(TABLE, &commit).await;
    assert_eq!(status, 200, "{committed}");
    let before = store.requests();
    assert_eq!(client.get(TABLE).await.1["metadata"], committed["metadata"], "its own commits are seen at once");
    assert_eq!(store.requests(), before);

    // The same for a drop, by others and through this catalog.
    assert!(store.lake().drop_table(table.name().clone()).await.unwrap());
    assert_eq!(client.get(TABLE).await.0, 200);
    let commit = serde_json::json!({"requirements": [], "updates": []});
    assert_eq!(client.post(TABLE, &commit).await.0, 404);
    assert_eq!(client.get(TABLE).await.0, 404);
    store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    assert_eq!(client.get(TABLE).await.0, 200);
    assert_eq!(client.delete(TABLE).await.0, 204);
    assert_eq!(client.get(TABLE).await.0, 404);
}
