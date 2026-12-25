//! Creating and dropping namespaces, and creating tables: which are Timelake's, and what the client is told.

use std::sync::Arc;

use serde_json::{Value, json};
use timelake::{MaintainOptions, Session};

use crate::store::{Fault, FaultyStore};
use crate::{Client, TABLE, append, error, foreign, message, options, rows, schema, setup};

const NAMESPACES: &str = "/v1/namespaces";
const TABLES: &str = "/v1/namespaces/iot/tables";

/// A table as an engine asks for it, with field ids of its own.
fn body(name: &str, properties: &Value) -> Value {
    json!({
        "name": name,
        "schema": {"type": "struct", "schema-id": 0, "fields": [
            {"id": 11, "name": "time", "type": "timestamptz", "required": false, "doc": "When it was measured"},
            {"id": 12, "name": "device", "type": "int", "required": false},
            {"id": 13, "name": "value", "type": "double", "required": false},
        ]},
        "partition-spec": {"spec-id": 0, "fields": []},
        "write-order": {"order-id": 0, "fields": []},
        "stage-create": false,
        "properties": properties,
    })
}

/// The settings of the tests' other tables ([`options`]).
fn by_device() -> Value {
    json!({"timelake.time-column": "time", "timelake.series-key": "device", "owner": "ada"})
}

/// A bucket without tables, and a client of a catalog over it with the namespace `iot`.
async fn empty() -> (Arc<FaultyStore>, Client) {
    let store = Arc::new(FaultyStore::default());
    let client = Client::new(store.lake());
    assert_eq!(client.post(NAMESPACES, &json!({"namespace": ["iot"]})).await.0, 200);
    (store, client)
}

#[tokio::test]
async fn a_namespace_is_there_without_tables() {
    let (_, store, client) = setup().await;
    let lab = json!({"namespace": ["lab"], "properties": {"owner": "ada"}});
    assert_eq!(client.post(NAMESPACES, &lab).await, (200, lab.clone()));
    // `iot` has a table, and is nothing that a client created.
    for taken in [lab.clone(), json!({"namespace": ["iot"]})] {
        let (status, answer) = client.post(NAMESPACES, &taken).await;
        assert_eq!((status, error(&answer)), (409, "AlreadyExistsException"), "{answer}");
    }
    // Another catalog over the bucket has it, too.
    let other = Client::new(store.lake());
    assert_eq!(other.get(NAMESPACES).await.1, json!({"namespaces": [["iot"], ["lab"]]}));
    assert_eq!(other.get("/v1/namespaces/lab").await.1, lab);
    assert_eq!(other.get("/v1/namespaces/lab/tables").await.1, json!({"identifiers": []}));

    for bad in [json!(["a", "b"]), json!([]), json!([""]), json!(["a/b"]), json!([".."])] {
        let (status, answer) = client.post(NAMESPACES, &json!({"namespace": bad})).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
        assert!(message(&answer).contains("one level"), "{answer}");
    }
}

/// The marker of a table that was dropped stays in the directory. The namespace can be dropped all the same, and is there
/// again with the next table, whoever creates it.
#[tokio::test]
async fn a_dropped_namespace_is_gone() {
    let (_, store, client) = setup().await;
    let (status, answer) = client.delete("/v1/namespaces/iot").await;
    assert_eq!((status, error(&answer)), (409, "NamespaceNotEmptyException"), "{answer}");
    assert_eq!(client.delete(TABLE).await.0, 204);
    let kept = store.paths().await;
    assert_eq!(client.delete("/v1/namespaces/iot").await.0, 204);
    let now = store.paths().await;
    assert!(kept.iter().all(|path| now.contains(path)), "files that a drop kept are gone: {kept:?}\n{now:?}");

    assert_eq!(client.get(NAMESPACES).await.1, json!({"namespaces": []}));
    for (status, answer) in [
        client.get("/v1/namespaces/iot").await,
        client.get(TABLES).await,
        client.delete("/v1/namespaces/iot").await,
        client.post(TABLES, &body("r", &json!({}))).await,
    ] {
        assert_eq!((status, error(&answer)), (404, "NoSuchNamespaceException"), "{answer}");
    }

    store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    assert_eq!(client.get(NAMESPACES).await.1, json!({"namespaces": [["iot"]]}));
    assert_eq!(client.get(TABLES).await.1["identifiers"][0]["name"], "r");
    assert_eq!(client.post(NAMESPACES, &json!({"namespace": ["iot"]})).await.0, 409);

    // Dropped and created again, with other properties.
    assert_eq!(client.delete(TABLE).await.0, 204);
    let again = json!({"namespace": ["iot"], "properties": {"site": "north"}});
    assert_eq!(
        client.get("/v1/namespaces/iot").await.0,
        404,
        "it was dropped, and the table that brought it back, too"
    );
    assert_eq!(client.post(NAMESPACES, &again).await.0, 200);
    assert_eq!(client.get("/v1/namespaces/iot").await.1, again);
}

/// Settings among the properties make it a Timelake table: the same as one that Timelake creates, but for the names that
/// each makes up.
#[tokio::test]
async fn a_timelake_table_is_like_timelakes_own() {
    let (store, client) = empty().await;
    let (status, created) = client.post(TABLES, &body("r", &by_device())).await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(created["metadata-location"], "memory://test/wh/iot/r/metadata/v1.metadata.json");
    assert_eq!(client.get(TABLE).await.1, created);
    let field = &created["metadata"]["schemas"][0]["fields"][0];
    assert_eq!(field["doc"], "When it was measured");
    assert_eq!(created["metadata"]["properties"]["owner"], "ada");

    let mut own = options();
    own.properties.insert("write.owner".into(), "ada".into());
    let own = store.lake().create_table("iot.own", &schema(), own).await.unwrap();
    let as_own = |metadata: &Value| {
        let mut metadata = metadata.clone();
        for made_up in ["table-uuid", "location", "last-updated-ms"] {
            metadata[made_up].take();
        }
        let properties = metadata["properties"].as_object_mut().unwrap();
        properties.retain(|key, _| !key.ends_with("owner"));
        metadata["schemas"][0]["fields"][0].as_object_mut().unwrap().remove("doc");
        metadata
    };
    let own = serde_json::to_value(own.metadata()).unwrap();
    assert_eq!(as_own(&created["metadata"]), as_own(&own));

    // Timelake and other engines go on with it, and one row of each time stays.
    let table = store.lake().table("iot.r").await.unwrap();
    append(&table, &[(0, 1, 1.0), (1, 1, 1.0)]).await.unwrap();
    let commit = foreign::append(&client, &store.lake(), &[(1, 1, 2.0)]).await;
    assert_eq!(client.post(TABLE, &commit).await.0, 200);
    store.lake().table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(rows(&store).await, "|0|1|1.0|\n|1|1|2.0|");
}

/// The partitions and the sort order that follow from the settings may be named. DuckDB has to be told of the partitions
/// to create a table with rows in one statement.
#[tokio::test]
async fn the_layout_of_the_settings_can_be_said() {
    let (_, client) = empty().await;
    let laid_out = |name: &str, transform: &str, direction: &str, settings: &Value| {
        let mut body = body(name, settings);
        let day = json!({"source-id": 11, "name": "any_name", "transform": transform});
        body["partition-spec"]["fields"] = json!([day]);
        let mut order =
            [12, 11].map(|id| json!({"source-id": id, "transform": "identity", "null-order": "nulls-first"}));
        order[0]["direction"] = "asc".into();
        order[1]["direction"] = direction.into();
        body["write-order"] = json!({"order-id": 1, "fields": order});
        body
    };
    assert_eq!(client.post(TABLES, &body("left_out", &by_device())).await.0, 200);
    let (status, said) = client.post(TABLES, &laid_out("said", "day", "asc", &by_device())).await;
    assert_eq!(status, 200, "{said}");
    let left_out = client.get(&format!("{TABLES}/left_out")).await.1;
    for part in ["partition-specs", "sort-orders"] {
        assert_eq!(said["metadata"][part], left_out["metadata"][part]);
    }
    let mut monthly = by_device();
    monthly["timelake.chunk-interval"] = "month".into();
    assert_eq!(client.post(TABLES, &laid_out("monthly", "month", "asc", &monthly)).await.0, 200);
    for (transform, direction, settings) in
        [("month", "asc", by_device()), ("day", "asc", monthly), ("day", "desc", by_device())]
    {
        let (status, answer) = client.post(TABLES, &laid_out("other", transform, direction, &settings)).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
        assert!(message(&answer).contains("Leave them out"), "{answer}");
    }
}

/// Whoever creates the table through the catalog writes its rows. So it has insertion times only if it has a column for
/// them, and it isn't given one that nobody fills.
#[tokio::test]
async fn insertion_times_need_a_column() {
    let (store, client) = empty().await;
    let with = |mut body: Value, r#type: &str| {
        let field = json!({"id": 14, "name": "_ingest_ts", "type": r#type, "required": false});
        body["schema"]["fields"].as_array_mut().unwrap().push(field);
        body
    };
    assert_eq!(client.post(TABLES, &body("without", &by_device())).await.0, 200);
    let (status, created) = client.post(TABLES, &with(body("with", &by_device()), "timestamptz")).await;
    assert_eq!(status, 200, "{created}");
    for (field, required) in [(0, true), (1, false), (3, true)] {
        assert_eq!(created["metadata"]["schemas"][0]["fields"][field]["required"], required, "{created}");
    }
    let column = async |name: &str| store.lake().table(name).await.unwrap().contract().ingest_time_column.clone();
    assert_eq!((column("iot.without").await, column("iot.with").await), (None, Some("_ingest_ts".into())));

    let mut asked = by_device();
    asked["timelake.ingest-time-column"] = "_ingest_ts".into();
    assert_eq!(client.post(TABLES, &with(body("asked", &asked), "timestamptz")).await.0, 200);
    for (body, why) in [(body("x", &asked), "has to be in the schema"), (with(body("x", &asked), "long"), "got long")] {
        let (status, answer) = client.post(TABLES, &body).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
        assert!(message(&answer).contains(why), "{answer}");
    }
}

/// Without settings it is a plain Iceberg table, partitioned and sorted as the client says.
#[tokio::test]
async fn a_plain_table_keeps_its_own_layout() {
    let (store, client) = empty().await;
    let mut plain = body("plain", &json!({"owner": "ada", "format-version": "2"}));
    plain["partition-spec"]["fields"] =
        json!([{"source-id": 12, "field-id": 1000, "name": "device", "transform": "identity"}]);
    let by_time = json!({"source-id": 11, "transform": "identity", "direction": "desc", "null-order": "nulls-last"});
    plain["write-order"] = json!({"order-id": 1, "fields": [by_time]});
    let (status, created) = client.post(TABLES, &plain).await;
    assert_eq!(status, 200, "{created}");
    let metadata = &created["metadata"];
    let fields = metadata["schemas"][0]["fields"].as_array().unwrap();
    assert_eq!(fields.iter().map(|f| f["id"].as_i64().unwrap()).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(metadata["partition-specs"][0]["fields"][0]["source-id"], 2);
    let order = &metadata["sort-orders"][0]["fields"][0];
    assert_eq!((&order["source-id"], &order["direction"]), (&json!(1), &json!("desc")));
    assert_eq!(metadata["properties"], json!({"owner": "ada"}));

    let table = store.lake().table("iot.plain").await.unwrap();
    assert_eq!((table.version(), &table.contract().time_column), (1, &None));
    let sql = Session::new(store.lake()).sql("SELECT count(*) FROM iot.plain").await.unwrap();
    assert_eq!(sql.collect().await.unwrap()[0].num_rows(), 1);
}

#[tokio::test]
async fn what_cant_be_created_is_refused() {
    let (store, client) = empty().await;
    let before = store.paths().await;
    let with = |field: &str, value: Value| {
        let mut body = body("r", &by_device());
        body[field] = value;
        body
    };
    let by = |settings: Value| body("r", &settings);
    let partitioned = json!({"fields": [{"source-id": 12, "name": "device", "transform": "identity"}]});
    for (body, why) in [
        (with("location", json!("memory://test/wh/iot/other")), "where its name says"),
        (with("name", json!("has space")), "[A-Za-z0-9_-]"),
        (with("name", json!("../r")), "[A-Za-z0-9_-]"),
        (with("partition-spec", partitioned), "Leave them out"),
        (by(json!({"format-version": "3"})), "format version 2, and not 3"),
        (by(json!({"timelake.time-column": "nope"})), "not in the schema"),
        (by(json!({"timelake.time-column": "value"})), "must be a timestamp, got double"),
        (by(json!({"timelake.series-key": "device"})), "needs a time column"),
        (by(json!({"timelake.chunk-interval": "day"})), "needs a time column"),
        (by(json!({"timelake.time-column": "time", "timelake.time_column": "time"})), "given twice"),
        (by(json!({"timelake.time-column": "time", "timelake.dedup": "maybe"})), "maybe"),
        (by(json!({"timelake.time-column": "time", "timelake.no-such": "1"})), "unknown setting"),
        (by(json!({"timelake.time-column": "time", "timelake.head-format": "xml"})), "unknown head format"),
        (by(json!({"timelake.time-column": "time", "timelake.format-version": "1"})), "set by Timelake itself"),
        (by(json!({"timelake.time-column": "time", "write.parquet.compression-codec": "zip"})), "zip"),
    ] {
        let (status, answer) = client.post(TABLES, &body).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{why}: {answer}");
        assert!(message(&answer).contains(why), "{why}: {answer}");
    }
    let (status, answer) = client.post(TABLES, &with("stage-create", json!(true))).await;
    assert_eq!((status, error(&answer)), (406, "UnsupportedOperationException"), "{answer}");
    for namespace in ["nope", "a%1Fb"] {
        let (status, answer) = client.post(&format!("{NAMESPACES}/{namespace}/tables"), &by(by_device())).await;
        assert_eq!((status, error(&answer)), (404, "NoSuchNamespaceException"), "{answer}");
    }
    timelake::flush().await;
    assert_eq!(store.paths().await, before, "something was written");

    // Its own place is fine, with or without a slash.
    assert_eq!(client.post(TABLES, &with("location", json!("memory://test/wh/iot/r/"))).await.0, 200);
    let (status, answer) = client.post(TABLES, &by(json!({}))).await;
    assert_eq!((status, error(&answer)), (409, "AlreadyExistsException"), "{answer}");
}

/// As when Timelake creates it: files of another program are nobody's to take over.
#[tokio::test]
async fn a_table_isnt_created_among_files_of_another_program() {
    let (store, client) = empty().await;
    let uri = "memory://test/wh/iot/r/data/readings.parquet";
    store.lake().storage().write(uri, "rows".into()).await.unwrap();
    let before = store.paths().await;
    let (status, answer) = client.post(TABLES, &body("r", &by_device())).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    assert!(message(&answer).contains(uri), "{answer}");
    assert_eq!(store.paths().await, before);
}

/// The next table goes on after the one that was dropped, and reads none of its files.
#[tokio::test]
async fn a_table_is_created_beside_files_that_a_drop_kept() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    assert_eq!(client.delete(TABLE).await.0, 204);
    let (status, created) = client.post(TABLES, &body("r", &by_device())).await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(created["metadata-location"], "memory://test/wh/iot/r/metadata/v4.metadata.json");
    assert_eq!(rows(&store).await, "");
}

/// Both creates are at the put of the first version, the client's held back there: one of them is the table, and the other
/// is told so. The one that goes ahead is Timelake itself, or another client of another catalog.
#[tokio::test]
async fn of_two_that_create_a_table_one_does() {
    for through_catalog in [false, true] {
        let (store, client) = empty().await;
        let mut held = store.hold();
        let first = tokio::spawn({
            let client = client.clone();
            async move { client.post(TABLES, &body("r", &by_device())).await }
        });
        held.arrived().await;
        if through_catalog {
            assert_eq!(Client::new(store.lake()).post(TABLES, &body("r", &by_device())).await.0, 200);
        } else {
            store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
        }
        let own = store.lake().table("iot.r").await.unwrap();
        append(&own, &[(0, 1, 1.0)]).await.unwrap();
        held.release();
        let (status, answer) = first.await.unwrap();
        assert_eq!((status, error(&answer)), (409, "AlreadyExistsException"), "{answer}");
        let table = client.get(TABLE).await.1;
        assert_eq!(table["metadata"]["table-uuid"], own.metadata().uuid().to_string());
        assert_eq!(rows(&store).await, "|0|1|1.0|");
    }
}

/// Created, if a look at the bucket shows it. Otherwise nobody can tell, and the client is told so.
#[tokio::test]
async fn a_create_with_a_lost_answer() {
    let unknown = "CommitStateUnknownException";
    for (fault, status, kind, there) in [
        (Fault::LandThenFail, 200, "", 200),
        (Fault::LandThenBreak, 500, unknown, 200),
        (Fault::Fail, 500, unknown, 404),
        (Fault::Break, 500, unknown, 404),
    ] {
        let (store, client) = empty().await;
        store.set(fault);
        let (got, answer) = client.post(TABLES, &body("r", &by_device())).await;
        assert_eq!((got, error(&answer)), (status, kind), "{fault:?}: {answer}");
        store.set(Fault::None);
        assert_eq!(client.get(TABLE).await.0, there, "{fault:?}");
    }
}
