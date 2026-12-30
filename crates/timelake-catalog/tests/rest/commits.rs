//! What a commit through the catalog does to a table, one at a time.

use iceberg::spec::TableMetadata;
use serde_json::json;
use timelake::{MaintainOptions, Session};
use timelake_format::head::Header;
use timelake_format::layout::{head_uri, hint_uri};

use crate::{Client, TABLE, append, error, foreign, message, query, requirement_main, rows, setup};

#[tokio::test]
async fn a_foreign_append_and_a_timelake_append_follow_each_other() {
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["metadata-location"], format!("{}/metadata/v3.metadata.json", table.location()));
    // The writer still has the version before it: it goes on top of the foreign commit.
    let table = append(&table, &[(2, 1, 3.0)]).await.unwrap();
    assert_eq!(table.version(), 4);
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|\n|2|1|3.0|");
}

/// A commit that says nothing of what its client saw is still refused if it would drop rows committed since.
#[tokio::test]
async fn a_careless_commit_on_an_old_version_is_refused() {
    let (table, store, client) = setup().await;
    let mut commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    // Its sequence number gives it away. With one that fits, it would replace all rows.
    commit["requirements"] = json!([]);
    for (sequence_number, refused) in [(1, (409, "CommitFailedException")), (9, (400, "BadRequestException"))] {
        commit["updates"][0]["snapshot"]["sequence-number"] = json!(sequence_number);
        let (status, answer) = client.post(TABLE, &commit).await;
        assert_eq!((status, error(&answer)), refused, "{answer}");
    }
    assert_eq!(rows(&store).await, "|0|1|1.0|");
}

/// Readers refuse a table whose times go back by more than a minute, and the rows of a client whose clock is behind are
/// taken all the same: its snapshot gets the catalog's time.
#[tokio::test]
async fn a_client_whose_clock_is_behind_can_commit() {
    for behind_ms in [30_000, 120_000, 86_400_000] {
        let (_table, store, client) = setup().await;
        let before = client.get(TABLE).await.1["metadata"]["last-updated-ms"].as_i64().unwrap();
        for rebasing in [false, true] {
            let row = i64::from(rebasing);
            let mut commit = foreign::append(&client, &store.lake(), &[(row, 1, 1.0)]).await;
            let snapshot = &mut commit["updates"][0]["snapshot"];
            let (id, own) = (snapshot["snapshot-id"].clone(), before - behind_ms);
            snapshot["timestamp-ms"] = json!(own);
            let client = if rebasing { Client::rebasing(store.lake()) } else { Client::new(store.lake()) };
            // Asked again, as a client does that got no answer, it is the same commit.
            let mut answers = vec![];
            for _ in 0..2 {
                let (status, answer) = client.post(TABLE, &commit).await;
                assert_eq!(status, 200, "{answer}");
                let metadata = &answer["metadata"];
                serde_json::from_value::<TableMetadata>(metadata.clone()).unwrap();
                let time = |list: &str| {
                    let entries = metadata[list].as_array().unwrap();
                    entries.iter().find(|e| e["snapshot-id"] == id).unwrap()["timestamp-ms"].as_i64().unwrap()
                };
                assert!(time("snapshots") > before && time("snapshot-log") == time("snapshots"), "{answer}");
                // The client goes on with what the table has, not with what it sent.
                assert_eq!(client.get(TABLE).await.1["metadata"], *metadata, "{behind_ms} {rebasing}");
                answers.push(answer);
            }
            assert_eq!(answers[0], answers[1], "{behind_ms} {rebasing}");
        }
        assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|1.0|", "{behind_ms}");
    }
}

/// Clients send what the table has already, such as its format version. That writes no version, also if the catalog's
/// clock is behind the table.
#[tokio::test]
async fn a_commit_that_changes_nothing_writes_nothing() {
    let (table, store, client) = setup().await;
    let same = json!([
        {"action": "upgrade-format-version", "format-version": 2},
        {"action": "set-location", "location": table.location()},
    ]);
    for ahead_ms in [0, 120_000] {
        let mut commit = foreign::append(&client, &store.lake(), &[(ahead_ms, 1, 1.0)]).await;
        let time = &mut commit["updates"][0]["snapshot"]["timestamp-ms"];
        *time = json!(time.as_i64().unwrap() + ahead_ms);
        assert_eq!(client.post(TABLE, &commit).await.0, 200);
        let commits = store.commits();
        let (status, answer) = client.post(TABLE, &json!({"requirements": [], "updates": same})).await;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(store.commits(), commits, "{ahead_ms}");
    }
}

/// A transaction with two inserts: one commit with two snapshots, the second on top of the first. What it saw of the
/// table is the parent of the first.
#[tokio::test]
async fn one_commit_adds_two_snapshots() {
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let before = client.get(TABLE).await.1["metadata"].clone();
    let mut commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    let first = commit["updates"][0]["snapshot"].clone();
    let second = foreign::second_snapshot(&store.lake(), &before, &first, &[(2, 1, 3.0)]).await;
    commit["requirements"] = json!([]);
    commit["updates"] = json!([
        {"action": "add-snapshot", "snapshot": first},
        {"action": "add-snapshot", "snapshot": second},
        {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": second["snapshot-id"]},
    ]);
    let mut circular = commit.clone();
    circular["updates"][0]["snapshot"]["parent-snapshot-id"] = second["snapshot-id"].clone();
    let (status, answer) = client.post(TABLE, &circular).await;
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|\n|2|1|3.0|");

    // Made of the version before, and with numbers that would fit.
    append(&table, &[(3, 1, 4.0)]).await.unwrap();
    for (at, id) in [(0, 77), (1, 78)] {
        let snapshot = &mut commit["updates"][at]["snapshot"];
        snapshot["snapshot-id"] = id.into();
        snapshot["sequence-number"] = (id - 70).into();
    }
    commit["updates"][1]["snapshot"]["parent-snapshot-id"] = 77.into();
    commit["updates"][2]["snapshot-id"] = 78.into();
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    assert!(message(&answer).contains("newer snapshot"), "{answer}");
}

/// A client whose answer was lost sends the commit again. "Failed" would make it delete files that the table has, so it
/// is told that the commit is done, whatever was committed since.
#[tokio::test]
async fn a_repeated_commit_is_done_already() {
    let (table, store, client) = setup().await;
    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    assert_eq!(client.post(TABLE, &commit).await.0, 200);
    append(&table, &[(2, 1, 3.0)]).await.unwrap();
    let commits = store.commits();
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(store.commits(), commits, "nothing is written again");
    assert_eq!(rows(&store).await, "|1|1|2.0|\n|2|1|3.0|");

    // A client that commits again on a newer version can keep the snapshot's id, and the data files, which are in the
    // table then.
    let mut other = commit.clone();
    other["updates"][0]["snapshot"]["manifest-list"] = json!("memory://test/wh/iot/r/metadata/other.avro");
    let (status, answer) = client.post(TABLE, &other).await;
    assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{answer}");
}

/// Branches, tags, and rollbacks are changes of metadata like any other.
#[tokio::test]
async fn main_moves_only_when_the_commit_says_from_where() {
    let (table, store, client) = setup().await;
    let first = append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let second = append(&first, &[(1, 1, 2.0)]).await.unwrap();
    let id = |t: &timelake::Table| t.metadata().current_snapshot_id().unwrap();
    let back = json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": id(&first)});
    let (status, answer) = client.post(TABLE, &json!({"requirements": [], "updates": [back]})).await;
    assert_eq!(status, 400);
    assert!(message(&answer).contains("assert-ref-snapshot-id"), "{answer}");
    // The last one counts, and each is looked at.
    let stay = json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": id(&second)});
    let mut append = foreign::append(&client, &store.lake(), &[(2, 1, 3.0)]).await;
    append["requirements"] = json!([]);
    append["updates"].as_array_mut().unwrap().push(back.clone());
    for commit in [json!({"requirements": [], "updates": [stay, back]}), append] {
        let (status, answer) = client.post(TABLE, &commit).await;
        assert_eq!(status, 400, "{answer}");
        assert!(message(&answer).contains("assert-ref-snapshot-id"), "{answer}");
    }
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|");
    let rollback = json!({"requirements": [requirement_main(Some(id(&second)))], "updates": [back]});
    assert_eq!(client.post(TABLE, &rollback).await.0, 200);
    assert_eq!(rows(&store).await, "|0|1|1.0|");
    let tag = json!({"action": "set-snapshot-ref", "ref-name": "before", "type": "tag", "snapshot-id": id(&second)});
    assert_eq!(client.post(TABLE, &json!({"requirements": [], "updates": [tag]})).await.0, 200);

    // Nothing to do is nothing written.
    let commits = store.commits();
    assert_eq!(client.post(TABLE, &json!({"requirements": [], "updates": []})).await.0, 200);
    assert_eq!(store.commits(), commits);
}

/// A transaction over one table is a commit to it; over several it can't be one step.
#[tokio::test]
async fn transactions_change_one_table() {
    let (_, store, client) = setup().await;
    let mut change = foreign::append(&client, &store.lake(), &[(5, 1, 5.0)]).await;
    change["identifier"] = json!({"namespace": ["iot"], "name": "r"});
    let (status, answer) = client.post("/v1/transactions/commit", &json!({"table-changes": [change, change]})).await;
    assert_eq!((status, error(&answer)), (406, "UnsupportedOperationException"));
    assert_eq!(rows(&store).await, "");
    assert_eq!(client.post("/v1/transactions/commit", &json!({"table-changes": [change]})).await.0, 204);
    assert_eq!(rows(&store).await, "|5|1|5.0|");
}

/// What the catalog doesn't know it doesn't guess at.
#[tokio::test]
async fn unknown_updates_and_requirements_are_refused() {
    let (_, _, client) = setup().await;
    for body in [
        json!({"requirements": [], "updates": [{"action": "make-coffee"}]}),
        json!({"requirements": [{"type": "assert-full-moon"}], "updates": []}),
        json!({"updates": "none"}),
    ] {
        let (status, answer) = client.post(TABLE, &body).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    }
}

/// An engine replaces all rows. Nothing that Timelake keeps beside them, the last-value index and rollups, still has the
/// old ones. Which rows it replaces it has to say, since another writer may have added some that it never saw.
#[tokio::test]
async fn replaced_rows_are_gone_everywhere() {
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 1.0), (0, 2, 5.0)]).await.unwrap();
    let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1m AS SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket, \
                  count(*) AS n FROM iot.r GROUP BY device, bucket";
    query(&store, rollup).await;
    timelake::flush().await;
    assert!(table.last_value_index().is_some());

    let replace = foreign::replace(&client, &store.lake(), &[(120, 3, 7.0)]).await;
    let mut unsaid = replace.clone();
    unsaid["requirements"].as_array_mut().unwrap().pop();
    let (status, answer) = client.post(TABLE, &unsaid).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    assert!(message(&answer).contains("assert-ref-snapshot-id"), "{answer}");
    let (status, answer) = client.post(TABLE, &replace).await;
    assert_eq!(status, 200, "{answer}");

    let counts = "SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket, count(*) AS n FROM iot.r \
                  GROUP BY device, bucket";
    let counts = format!("SELECT device, date_part('minute', bucket) AS minute, n FROM ({counts}) ORDER BY 1, 2");
    let stored =
        "SELECT device, date_part('minute', bucket) AS minute, max(n) AS n FROM iot.r_1m GROUP BY 1, 2 ORDER BY 1, 2";
    for maintained in [false, true] {
        if maintained {
            store.lake().table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
            assert_eq!(query(&store, stored).await, "|3|2|1|");
        }
        assert_eq!(rows(&store).await, "|120|3|7.0|", "maintained: {maintained}");
        assert_eq!(query(&store, &counts).await, "|3|2|1|", "maintained: {maintained}");
        let latest = Session::new(store.lake()).latest("iot.r").await.unwrap().collect().await.unwrap();
        assert_eq!(latest.iter().map(timelake::arrow::array::RecordBatch::num_rows).sum::<usize>(), 1);
    }
}

/// A program that writes to the bucket itself replaces all rows, in one commit, or in two, with a table without a
/// snapshot in between. Queries don't take the old ones from a rollup, neither before nor after its next refresh.
#[tokio::test]
async fn rows_replaced_past_the_catalog_are_gone_from_rollups() {
    for in_two in [false, true] {
        let (table, store, client) = setup().await;
        append(&table, &[(0, 1, 1.0), (0, 2, 5.0)]).await.unwrap();
        let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1m AS SELECT device, time_bucket(INTERVAL '1 minute', time) AS \
                      bucket, count(*) AS n FROM iot.r GROUP BY device, bucket";
        query(&store, rollup).await;
        timelake::flush().await;
        let stored = "SELECT device, date_part('minute', bucket) AS minute, n FROM iot.r_1m ORDER BY 1, 2";
        let counts = "SELECT device, date_part('minute', bucket) AS minute, n FROM (SELECT device, \
                      time_bucket(INTERVAL '1 minute', time) AS bucket, count(*) AS n FROM iot.r \
                      GROUP BY device, bucket) ORDER BY 1, 2";
        assert_eq!(query(&store, counts).await, "|1|0|1|\n|2|0|1|", "in two: {in_two}");

        let replace = foreign::replace(&client, &store.lake(), &[(120, 3, 7.0)]).await;
        if in_two {
            let empty = json!({"updates": [{"action": "remove-snapshot-ref", "ref-name": "main"}]});
            foreign::commit_past_the_catalog(&store.lake(), &empty).await;
            assert_eq!(query(&store, counts).await, "");
        }
        foreign::commit_past_the_catalog(&store.lake(), &replace).await;
        assert_eq!(query(&store, counts).await, "|3|2|1|", "in two: {in_two}");
        store.lake().table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(query(&store, stored).await, "|3|2|1|", "in two: {in_two}");
        assert_eq!(query(&store, counts).await, "|3|2|1|", "in two: {in_two}");
    }
}

/// An engine deletes a file, deletes a row, or writes another value, by a commit that takes the old file out. What a query
/// gets with the help of a rollup is what the rows say, before the rollup's next refresh and after it.
#[tokio::test]
async fn rollups_lose_what_an_engine_deletes_or_overwrites() {
    for (operation, expected, left) in [
        ("delete", "|2|0|1|5.0|", &[][..]),
        ("overwrite", "|1|0|1|1.0|\n|2|0|1|5.0|", &[(0, 1, 1.0)]),
        ("overwrite", "|1|0|2|21.0|\n|2|0|1|5.0|", &[(0, 1, 1.0), (1, 1, 20.0)]),
    ] {
        let (table, store, client) = setup().await;
        let table = append(&table, &[(0, 1, 1.0), (1, 1, 2.0)]).await.unwrap();
        let old = table.files().await.unwrap()[0].data_file.file_path().to_string();
        append(&table, &[(0, 2, 5.0)]).await.unwrap();
        let sums = "SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket, count(*) AS n, sum(value) AS total \
                    FROM iot.r GROUP BY device, bucket";
        query(&store, &format!("CREATE MATERIALIZED ROLLUP iot.r_1m AS {sums}")).await;
        let read = |from: &str| {
            format!("SELECT device, date_part('minute', bucket) AS minute, n, total FROM {from} ORDER BY 1, 2")
        };
        let by_rollup = read(&format!("({sums})"));
        assert!(query(&store, &format!("EXPLAIN {by_rollup}")).await.contains("r_1m"), "it can't show anything");
        assert_eq!(query(&store, &by_rollup).await, "|1|0|2|3.0|\n|2|0|1|5.0|");

        let mut commit = foreign::rewrite(&client, &store.lake(), &old, left).await;
        commit["updates"][0]["snapshot"]["summary"]["operation"] = operation.into();
        let (status, answer) = client.post(TABLE, &commit).await;
        assert_eq!(status, 200, "{answer}");

        assert_eq!(query(&store, &by_rollup).await, expected, "before the refresh");
        store.lake().table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(query(&store, &read("iot.r_1m")).await, expected, "in the rollup");
        assert!(query(&store, &format!("EXPLAIN {by_rollup}")).await.contains("r_1m"), "it's used again");
        assert_eq!(query(&store, &by_rollup).await, expected, "after the refresh");
    }
}

/// What Timelake keeps beside a table for its readers: the hint and the head are of the engine's version, the last-value
/// index of the version before isn't taken for its, and rollups take its rows in.
#[tokio::test]
async fn what_readers_use_follows_the_commit() {
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 1.0), (0, 2, 5.0)]).await.unwrap();
    let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1m AS SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket, \
                  count(*) AS n FROM iot.r GROUP BY device, bucket";
    query(&store, rollup).await;
    timelake::flush().await;
    assert!(table.last_value_index().is_some());

    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0), (60, 1, 3.0)]).await;
    let (status, answer) = client.post(TABLE, &commit).await;
    assert_eq!(status, 200, "{answer}");
    timelake::flush().await;
    let lake = store.lake();
    let table = lake.table("iot.r").await.unwrap();
    assert!(answer["metadata-location"].as_str().unwrap().ends_with(&format!("/v{}.metadata.json", table.version())));
    let hint = lake.storage().read(&hint_uri(table.location())).await.unwrap();
    assert_eq!(hint, table.version().to_string());
    let head = lake.storage().read(&head_uri(table.location())).await.unwrap();
    assert_eq!(Header::parse(&head).unwrap().version, table.version());

    assert_eq!(table.last_value_index(), None);
    let newest = Session::new(store.lake()).latest("iot.r").await.unwrap().collect().await.unwrap();
    let newest = timelake::arrow::util::pretty::pretty_format_batches(&newest).unwrap().to_string();
    assert!(newest.contains("| 3.0 ") && newest.contains("| 5.0 "), "{newest}");
    assert!(!newest.contains("| 1.0 ") && !newest.contains("| 2.0 "), "{newest}");

    let counts = "SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket, count(*) AS n FROM iot.r \
                  GROUP BY device, bucket";
    let counts = format!("SELECT device, date_part('minute', bucket) AS minute, n FROM ({counts}) ORDER BY 1, 2");
    assert_eq!(query(&store, &counts).await, "|1|0|2|\n|1|1|1|\n|2|0|1|");
    table.maintain(MaintainOptions::default()).await.unwrap();
    let stored =
        "SELECT device, date_part('minute', bucket) AS minute, max(n) AS n FROM iot.r_1m GROUP BY 1, 2 ORDER BY 1, 2";
    assert_eq!(query(&store, stored).await, "|1|0|2|\n|1|1|1|\n|2|0|1|");
    assert_eq!(query(&store, &counts).await, "|1|0|2|\n|1|1|1|\n|2|0|1|");
}
