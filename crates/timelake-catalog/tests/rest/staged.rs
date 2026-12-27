//! Creating a table with its first rows: the client asks what the table will be (`stage-create`), writes its files, and
//! commits all of it (`assert-create`).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use iceberg::spec::TableMetadata;
use serde_json::{Value, json};
use timelake::{AppendOptions, BatchId, BatchNumber, MaintainOptions, Table};

use crate::creates::{TABLES, body, by_device, empty};
use crate::foreign::{self, Writes};
use crate::store::{Fault, FaultyStore};
use crate::{Client, TABLE, append, batch, error, message, options, rows, schema};

/// What the catalog says that `iot.r` will be.
pub(crate) async fn stage(client: &Client, properties: &Value) -> Value {
    let mut body = body("r", properties);
    body["stage-create"] = true.into();
    let (status, staged) = client.post(TABLES, &body).await;
    assert_eq!(status, 200, "{staged}");
    staged["metadata"].clone()
}

/// The commit of the staged table, as engines send it: what they were given, and `snapshot`, if there is one.
pub(crate) fn create(staged: &Value, snapshot: Option<&Value>) -> Value {
    let mut updates = vec![
        json!({"action": "assign-uuid", "uuid": staged["table-uuid"]}),
        json!({"action": "upgrade-format-version", "format-version": 2}),
        json!({"action": "add-schema", "schema": staged["schemas"][0]}),
        json!({"action": "set-current-schema", "schema-id": -1}),
        json!({"action": "add-spec", "spec": staged["partition-specs"][0]}),
        json!({"action": "set-default-spec", "spec-id": -1}),
        json!({"action": "add-sort-order", "sort-order": staged["sort-orders"][0]}),
        json!({"action": "set-default-sort-order", "sort-order-id": -1}),
        json!({"action": "set-location", "location": staged["location"]}),
        json!({"action": "set-properties", "updates": staged["properties"]}),
    ];
    if let Some(snapshot) = snapshot {
        let id = &snapshot["snapshot-id"];
        updates.push(json!({"action": "add-snapshot", "snapshot": snapshot}));
        updates.push(json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": id}));
    }
    json!({"requirements": [{"type": "assert-create"}], "updates": updates})
}

/// The snapshot of an engine that writes `rows` for the staged table.
pub(crate) async fn snapshot(
    store: &Arc<FaultyStore>,
    staged: &Value,
    rows: &[(i64, i32, f64)],
    writes: Writes,
) -> Value {
    let metadata: TableMetadata = serde_json::from_value(staged.clone()).unwrap();
    foreign::snapshot(&store.lake(), &metadata, rows, "append", writes).await
}

/// Which batches a table has is said in its properties and snapshots, and in files that those name. A table that is
/// created through the catalog has none, whatever the one before it under the name had, and one can't be given to it.
#[tokio::test]
async fn a_new_table_knows_no_batches() {
    let (store, client) = empty().await;
    let mut properties = by_device();
    properties["timelake.snapshot-retention"] = "0s".into();
    properties["timelake.min-snapshots"] = "1".into();
    let state = json!({"sequence-number": 1, "state": {"timelake.ingest.batch-number.north": "3"}}).to_string();
    for (own, value) in [("timelake.ingest-state", state.as_str()), ("timelake.batch-id-record", "x")] {
        let mut properties = properties.clone();
        properties[own] = value.into();
        let (status, answer) = client.post(TABLES, &body("r", &properties)).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
        assert!(message(&answer).contains("set by Timelake itself"), "{answer}");
    }

    // A process that has all of these tables open, one after the other, and numbers its batches.
    let lake = store.lake();
    let send = async |table: &Table, number: u64| {
        let batch_id = BatchId { id: format!("n{number}"), number: Some(BatchNumber { of: "north".into(), number }) };
        let options = AppendOptions { batch_ids: vec![batch_id], ..AppendOptions::default() };
        let (table, report) = table.append(&[batch(&[(100, 9, 9.0)])], options).await.unwrap();
        (table, report.commit.duplicate)
    };
    for (is_staged, drop) in [
        (false, "?purgeRequested=false"),
        (true, "?purgeRequested=false"),
        (false, "?purgeRequested=true"),
        (true, "?purgeRequested=true"),
        (false, ""),
    ] {
        let case = format!("staged: {is_staged}, then {drop}");
        if is_staged {
            let staged = stage(&client, &properties).await;
            let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
            assert_eq!(client.post(TABLE, &create(&staged, Some(&first))).await.0, 200, "{case}");
        } else {
            assert_eq!(client.post(TABLES, &body("r", &properties)).await.0, 200, "{case}");
        }
        let mut table = lake.table("iot.r").await.unwrap();
        assert_eq!(table.batch_number("north"), None, "{case}");
        let ids = ["n1", "n2", "n3"].map(String::from);
        assert_eq!(table.find_batches(&ids).await.unwrap(), HashMap::new(), "{case}");
        for number in 1..=3 {
            let (next, is_duplicate) = send(&table, number).await;
            assert!(!is_duplicate, "{case}, {number}");
            table = next.maintain(MaintainOptions::default()).await.unwrap().0;
        }
        // It knows its own, also those whose snapshots have expired.
        let known = table.metadata().properties();
        assert!(
            known.contains_key("timelake.ingest-state") && known.contains_key("timelake.batch-id-record"),
            "{case}"
        );
        assert!(send(&table, 2).await.1, "{case}");
        assert_eq!(client.delete(&format!("{TABLE}{drop}")).await.0, 204, "{case}");
    }
}

/// A Timelake table: the same as one that is created without rows, and everybody goes on with it.
#[tokio::test]
async fn a_table_comes_with_its_first_rows() {
    let (store, client) = empty().await;
    let staged = stage(&client, &by_device()).await;
    assert_eq!(client.get(TABLE).await.0, 404, "it isn't there yet");
    assert_eq!(client.get(TABLES).await.1, json!({"identifiers": []}));
    let first = snapshot(&store, &staged, &[(0, 1, 1.0), (1, 1, 1.0)], Writes::Data).await;
    let (status, created) = client.post(TABLE, &create(&staged, Some(&first))).await;
    assert_eq!(status, 200, "{created}");
    for same in ["table-uuid", "schemas", "partition-specs", "sort-orders", "properties", "location"] {
        assert_eq!(created["metadata"][same], staged[same], "{same}");
    }
    assert_eq!(created["metadata"].get("metadata-log"), None, "there was no version before");
    assert_eq!(client.get(TABLE).await.1, created);

    let table = store.lake().table("iot.r").await.unwrap();
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|1.0|");
    append(&table, &[(1, 1, 2.0), (2, 1, 2.0)]).await.unwrap();
    let commit = foreign::append(&client, &store.lake(), &[(3, 1, 3.0)]).await;
    assert_eq!(client.post(TABLE, &commit).await.0, 200);
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|\n|2|1|2.0|\n|3|1|3.0|");

    // The definition is the one of a table that is created at once.
    assert_eq!(client.post(TABLES, &body("own", &by_device())).await.0, 200);
    let mut own = client.get("/v1/namespaces/iot/tables/own").await.1["metadata"].clone();
    for of_each in ["table-uuid", "location", "last-updated-ms"] {
        own[of_each] = staged[of_each].clone();
    }
    assert_eq!(own, staged);
}

/// `CREATE TABLE … AS SELECT` and an `INSERT` in one transaction.
#[tokio::test]
async fn a_table_comes_with_two_snapshots() {
    let (store, client) = empty().await;
    let staged = stage(&client, &by_device()).await;
    let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
    let second = foreign::second_snapshot(&store.lake(), &staged, &first, &[(1, 1, 2.0)]).await;
    let mut both = create(&staged, Some(&second));
    let updates = both["updates"].as_array_mut().unwrap();
    updates.insert(updates.len() - 2, json!({"action": "add-snapshot", "snapshot": first}));
    let (status, created) = client.post(TABLE, &both).await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(created["metadata"]["snapshots"].as_array().unwrap().len(), 2);
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|");
    assert_eq!(client.post(TABLE, &both).await.0, 200, "sent again");
}

/// A plain table, an empty one, and one to which the client added a column before the commit.
#[tokio::test]
async fn what_can_be_staged() {
    let (store, client) = empty().await;
    let plain = stage(&client, &json!({"owner": "ada"})).await;
    let first = snapshot(&store, &plain, &[(0, 1, 1.0)], Writes::Data).await;
    let (status, created) = client.post(TABLE, &create(&plain, Some(&first))).await;
    assert_eq!((status, &created["metadata"]["properties"]), (200, &json!({"owner": "ada"})), "{created}");
    assert_eq!(rows(&store).await, "|0|1|1.0|");

    let (store, client) = empty().await;
    let staged = stage(&client, &by_device()).await;
    let mut more = create(&staged, None);
    let mut schema = staged["schemas"][0].clone();
    schema["schema-id"] = 1.into();
    let fields = schema["fields"].as_array_mut().unwrap();
    fields.push(json!({"id": 4, "name": "unit", "type": "string", "required": false}));
    more["updates"].as_array_mut().unwrap().extend([
        json!({"action": "add-schema", "schema": schema}),
        json!({"action": "set-current-schema", "schema-id": -1}),
        json!({"action": "set-properties", "updates": {"timelake.retention": "30d"}}),
    ]);
    let (status, created) = client.post(TABLE, &more).await;
    assert_eq!((status, &created["metadata"]["current-schema-id"]), (200, &json!(1)), "{created}");
    assert_eq!(created["metadata"].get("snapshots"), None);
    let table = append(&store.lake().table("iot.r").await.unwrap(), &[(0, 1, 1.0)]).await;
    assert_eq!(table.unwrap().contract().retention.map(|kept| kept.as_secs()), Some(30 * 86_400));
    assert_eq!(rows(&store).await, "|0|1|1.0|");
}

#[tokio::test]
async fn what_cant_be_staged_is_refused() {
    let (store, client) = empty().await;
    let staged = |name: &str, properties: &Value| {
        let mut body = body(name, properties);
        body["stage-create"] = true.into();
        body
    };
    store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    store.lake().storage().write("memory://test/wh/iot/foreign/data/readings.parquet", "rows".into()).await.unwrap();
    timelake::flush().await;
    let before = store.paths().await;
    let nowhere = "/v1/namespaces/nope/tables";
    for (path, body, status, kind) in [
        (TABLES, staged("r", &by_device()), 409, "AlreadyExistsException"),
        (TABLES, staged("foreign", &by_device()), 400, "BadRequestException"),
        (TABLES, staged("x", &json!({"timelake.time-column": "nope"})), 400, "BadRequestException"),
        (nowhere, staged("x", &by_device()), 404, "NoSuchNamespaceException"),
    ] {
        let (got, answer) = client.post(path, &body).await;
        assert_eq!((got, error(&answer)), (status, kind), "{answer}");
    }
    assert_eq!(store.paths().await, before, "something was written");
}

/// Timelake couldn't go on with such a table, or would read its files wrongly. Nothing is created.
#[tokio::test]
async fn a_commit_that_makes_another_table_is_refused() {
    let (store, client) = empty().await;
    let staged = stage(&client, &by_device()).await;
    let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
    let good = create(&staged, Some(&first));
    // Where an update is in the list, and what is in it instead.
    let with = |at: usize, path: &str, value: Value| {
        let mut commit = good.clone();
        *commit["updates"][at].pointer_mut(path).unwrap() = value;
        commit
    };
    let without = |at: usize| {
        let mut commit = good.clone();
        commit["updates"].as_array_mut().unwrap().remove(at);
        commit
    };
    let mut no_schema = without(3);
    no_schema["updates"].as_array_mut().unwrap().remove(2);
    let deletes = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Deletes).await;
    let next_day = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::NextDay).await;
    let layout = "aren't those of a Timelake table";
    let before = store.paths().await;
    for (commit, why) in [
        (without(0), "assign-uuid"),
        (no_schema, "needs a schema"),
        (with(1, "/format-version", json!(3)), "format version 2, and not 3"),
        (with(2, "/schema/fields/2/id", json!(9)), "stage-create"),
        (with(2, "/schema/fields/0/required", json!(false)), layout),
        (with(4, "/spec/fields/0/transform", json!("month")), layout),
        (with(4, "/spec/fields/0/field-id", json!(1007)), "stage-create"),
        (with(6, "/sort-order/fields/0/direction", json!("desc")), layout),
        (with(8, "/location", json!("memory://test/wh/iot/other")), "where its name says"),
        (with(9, "/updates/timelake.series-key", json!("value")), layout),
        (with(9, "/updates/timelake.chunk-interval", json!("month")), layout),
        (with(9, "/updates/timelake.format-version", json!("99")), "set by Timelake itself"),
        (with(9, "/updates/timelake.dedup", json!("maybe")), "maybe"),
        (create(&staged, Some(&deletes)), "merge-on-read"),
        (create(&staged, Some(&next_day)), "in the partition for"),
    ] {
        let (status, answer) = client.post(TABLE, &commit).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{why}: {answer}");
        assert!(message(&answer).contains(why), "{why}: {answer}");
    }
    timelake::flush().await;
    assert_eq!(store.paths().await, before, "something was written");
    assert_eq!(client.get(TABLE).await.0, 404);

    // A commit to a table that isn't there, and doesn't say that it creates it.
    let mut other = good.clone();
    other["requirements"] = json!([]);
    let (status, answer) = client.post(TABLE, &other).await;
    assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{answer}");
    let (status, answer) = client.post("/v1/namespaces/nope/tables/r", &good).await;
    assert_eq!((status, error(&answer)), (404, "NoSuchNamespaceException"), "{answer}");

    // What Timelake sets in such a table is there also if the client leaves it out.
    let mut settings = good.clone();
    settings["updates"][9]["updates"] = by_device();
    let (status, created) = client.post(TABLE, &settings).await;
    assert_eq!((status, &created["metadata"]["properties"]), (200, &staged["properties"]), "{created}");
}

/// The files that a client wrote, and then gave up on, are nobody else's: they don't keep the name from being used, and
/// a drop with the files deletes them.
#[tokio::test]
async fn a_client_that_gives_up() {
    let (store, client) = empty().await;
    let staged = stage(&client, &by_device()).await;
    snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
    let left = store.paths().await;
    assert!(left.iter().any(|path| path.contains("/r/data/")), "{left:?}");
    let (status, answer) = client.delete(TABLE).await;
    assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{answer}");

    // Another one creates the table meanwhile, and reads none of them.
    let table = store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    append(&table, &[(5, 5, 5.0)]).await.unwrap();
    assert_eq!(rows(&store).await, "|5|5|5.0|");
    timelake::flush().await;
    let now = store.paths().await;
    assert!(left.iter().all(|path| now.contains(path)), "{left:?}\n{now:?}");
    assert_eq!(client.delete(&format!("{TABLE}?purgeRequested=true")).await.0, 204);
    let now = store.paths().await;
    assert!(!now.iter().any(|path| path.contains("/r/data/")), "{now:?}");

    let staged = stage(&client, &by_device()).await;
    snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
    assert_eq!(client.delete(&format!("{TABLE}?purgeRequested=true")).await.0, 204);
    let now = store.paths().await;
    assert!(!now.iter().any(|path| path.contains("/r/data/")), "{now:?}");
}

/// Two clients staged the table and wrote files. Both are at the put of the first version, one held back there.
#[tokio::test]
async fn of_two_that_staged_a_table_one_creates_it() {
    let (store, client) = empty().await;
    let mut commits = vec![];
    for device in [1, 2] {
        let staged = stage(&client, &by_device()).await;
        let first = snapshot(&store, &staged, &[(0, device, 1.0)], Writes::Data).await;
        commits.push(create(&staged, Some(&first)));
    }
    let mut held = store.hold();
    let slow = tokio::spawn({
        let (client, commit) = (client.clone(), commits[0].clone());
        async move { client.post(TABLE, &commit).await }
    });
    held.arrived().await;
    let (status, created) = Client::new(store.lake()).post(TABLE, &commits[1]).await;
    assert_eq!(status, 200, "{created}");
    held.release();
    let (status, answer) = slow.await.unwrap();
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    assert_eq!(rows(&store).await, "|0|2|1.0|");
    assert_eq!(client.get(TABLE).await.1, created);
}

/// The client writes the files between staging the table and creating it, which can take long, and its clock and the
/// catalog's can differ.
#[tokio::test]
async fn the_first_rows_can_be_older_than_a_minute_or_from_a_clock_that_is_ahead() {
    // The second is a table without a time column.
    for properties in [by_device(), json!({"owner": "ada"})] {
        for from_now_ms in [-600_000, 600_000] {
            let (store, client) = empty().await;
            let staged = stage(&client, &properties).await;
            let mut first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
            first["timestamp-ms"] = json!(first["timestamp-ms"].as_i64().unwrap() + from_now_ms);
            let (status, created) = client.post(TABLE, &create(&staged, Some(&first))).await;
            assert_eq!(status, 200, "{from_now_ms}, {properties}: {created}");
            serde_json::from_value::<TableMetadata>(created["metadata"].clone()).unwrap();
            assert_eq!(rows(&store).await, "|0|1|1.0|");
        }
    }
}

/// A client that doesn't know what became of its commit can send it again: the table is there once, with its rows once.
#[tokio::test]
async fn a_commit_that_is_repeated_creates_one_table() {
    let unknown = "CommitStateUnknownException";
    for (fault, status, kind, there) in [
        (Fault::None, 200, "", 200),
        (Fault::LandThenFail, 200, "", 200),
        (Fault::LandThenBreak, 500, unknown, 200),
        (Fault::Fail, 500, unknown, 404),
        (Fault::Break, 500, unknown, 404),
    ] {
        let (store, client) = empty().await;
        let staged = stage(&client, &by_device()).await;
        let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
        let commit = create(&staged, Some(&first));
        store.set(fault);
        let (got, answer) = client.post(TABLE, &commit).await;
        assert_eq!((got, error(&answer)), (status, kind), "{fault:?}: {answer}");
        store.set(Fault::None);
        assert_eq!(client.get(TABLE).await.0, there, "{fault:?}");
        let (got, created) = client.post(TABLE, &commit).await;
        assert_eq!(got, 200, "{fault:?}: {created}");
        assert_eq!(client.get(TABLE).await.1, created, "{fault:?}");
        assert_eq!(rows(&store).await, "|0|1|1.0|", "{fault:?}");

        // Another client that staged it is told that it is there.
        let mut other = commit.clone();
        other["updates"][0]["uuid"] = uuid::Uuid::new_v4().to_string().into();
        let (got, answer) = client.post(TABLE, &other).await;
        assert_eq!((got, error(&answer)), (409, "CommitFailedException"), "{fault:?}: {answer}");

        // Dropped since, it doesn't come back. Told that the commit failed, the client would delete the files kept.
        // That is so with another client's table there, too.
        assert_eq!(client.delete(TABLE).await.0, 204);
        for next_is_there in [false, true] {
            let case = format!("{fault:?}, another table: {next_is_there}");
            if next_is_there {
                let next = stage(&client, &by_device()).await;
                assert_eq!(client.post(TABLE, &create(&next, None)).await.0, 200, "{case}");
            }
            let (got, answer) = client.post(TABLE, &commit).await;
            assert_eq!((got, error(&answer)), (500, unknown), "{case}: {answer}");
            assert!(message(&answer).contains("its files were kept"), "{case}: {answer}");
            let (got, answer) = client.post(TABLE, &other).await;
            let expected = if next_is_there { (409, "CommitFailedException") } else { (404, "NoSuchTableException") };
            assert_eq!((got, error(&answer)), expected, "{case}: {answer}");
        }
        assert_eq!(client.delete(&format!("{TABLE}?purgeRequested=true")).await.0, 204);
        let (got, answer) = client.post(TABLE, &commit).await;
        assert_eq!((got, error(&answer)), (404, "NoSuchTableException"), "{fault:?}: {answer}");
        assert_eq!(client.get(TABLE).await.0, 404, "{fault:?}");
    }
}

/// Another process drops the name with its files once the client has written them all, or only the data files.
#[tokio::test]
async fn files_that_a_drop_deleted_make_no_table() {
    for has_manifests in [true, false] {
        let (store, client) = empty().await;
        let staged = stage(&client, &by_device()).await;
        let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
        let lake = store.lake();
        let mut manifests = vec![];
        let is_manifest = |path: &String| Path::new(path).extension().is_some_and(|extension| extension == "avro");
        for path in store.paths().await.into_iter().filter(is_manifest) {
            let uri = format!("memory://test/{path}");
            manifests.push((lake.storage().read(&uri).await.unwrap(), uri));
        }
        assert_eq!(client.delete(&format!("{TABLE}?purgeRequested=true")).await.0, 204);
        for (manifest, uri) in manifests.into_iter().filter(|_| has_manifests) {
            lake.storage().write(&uri, manifest).await.unwrap();
        }
        let (status, answer) = client.post(TABLE, &create(&staged, Some(&first))).await;
        assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{answer}");
        assert!(message(&answer).contains("may have deleted the files"), "{answer}");
        assert_eq!(client.get(TABLE).await.0, 404);

        // The next attempt has a place of its own.
        let staged = stage(&client, &by_device()).await;
        let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
        assert_eq!(client.post(TABLE, &create(&staged, Some(&first))).await.0, 200);
        assert_eq!(rows(&store).await, "|0|1|1.0|");
    }
}

/// The table has this client's UUID, and not its snapshot: maintenance may have expired that, and other snapshots may
/// have its files. Told that the commit failed, the client would delete them.
#[tokio::test]
async fn a_repeated_commit_whose_snapshot_is_gone_didnt_fail() {
    let (store, client) = empty().await;
    let staged = stage(&client, &by_device()).await;
    let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
    assert_eq!(client.post(TABLE, &create(&staged, Some(&first))).await.0, 200);
    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 1.0)]).await;
    assert_eq!(client.post(TABLE, &commit).await.0, 200);
    let expire = json!({"requirements": [], "updates": [
        {"action": "remove-snapshots", "snapshot-ids": [first["snapshot-id"]]},
    ]});
    let (status, answer) = client.post(TABLE, &expire).await;
    assert_eq!(status, 200, "{answer}");
    let (status, answer) = client.post(TABLE, &create(&staged, Some(&first))).await;
    assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{answer}");
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|1.0|");
}
