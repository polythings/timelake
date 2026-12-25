//! Configuration, namespaces, and loading tables.

use std::collections::BTreeMap;
use std::fs;

use serde_json::json;

use crate::{TABLE, Warehouse, append, error, message, options, schema};

/// What the configuration lists, a client calls.
#[tokio::test]
async fn config_lists_what_the_catalog_serves() {
    let (warehouse, _) = Warehouse::new().await;
    let client = warehouse.client();
    let (status, config) = client.get("/v1/config").await;
    assert_eq!((status, &config["defaults"], &config["overrides"]), (200, &json!({}), &json!({})));
    for endpoint in config["endpoints"].as_array().unwrap() {
        let (method, path) = endpoint.as_str().unwrap().split_once(' ').unwrap();
        let path = path.replace("/{prefix}", "").replace("{namespace}", "iot").replace("{table}", "r");
        // A change without a body.
        let expected = BTreeMap::from([("GET", 200), ("HEAD", 204), ("POST", 400)])[method];
        assert_eq!(client.call(method.parse().unwrap(), &path).await.0, expected, "{endpoint}");
    }
    // The warehouse is the catalog's own, by its location or the last part of it.
    let location = warehouse.lake().location().to_string();
    let name = location.rsplit('/').next().unwrap();
    for (warehouse, expected) in [(name, 200), (&location, 200), ("", 200), ("other", 400)] {
        let (status, answer) = client.get(&format!("/v1/config?warehouse={warehouse}")).await;
        assert_eq!(status, expected, "{warehouse}: {answer}");
    }
}

#[tokio::test]
async fn namespaces_are_the_warehouses_directories() {
    let (warehouse, _) = Warehouse::new().await;
    let lake = warehouse.lake();
    lake.create_table("lab.s", &schema(), options()).await.unwrap();
    fs::create_dir(warehouse.dir.path().join("not a namespace")).unwrap();
    let client = warehouse.client();
    assert_eq!(client.get("/v1/namespaces").await, (200, json!({"namespaces": [["iot"], ["lab"]]})));
    assert_eq!(client.get("/v1/namespaces/lab").await, (200, json!({"namespace": ["lab"], "properties": {}})));
    // They have one level.
    assert_eq!(client.get("/v1/namespaces?parent=iot").await, (200, json!({"namespaces": []})));
    assert_eq!(client.get("/v1/namespaces?parent=nope").await.0, 404);

    lake.drop_table("lab.s").await.unwrap();
    assert_eq!(client.get("/v1/namespaces/lab/tables").await, (200, json!({"identifiers": []})));
    assert_eq!(client.head("/v1/namespaces/lab").await, 204);
}

/// Names from a client's path never become a path in the warehouse, or out of it.
#[tokio::test]
async fn names_no_table_can_have_are_not_found() {
    let (warehouse, _) = Warehouse::new().await;
    let client = warehouse.client();
    for namespace in ["nope", "a%1Fb", "%2E%2E", "iot%2Fr", "..%2F..", "not%20a%20namespace"] {
        for path in [format!("/v1/namespaces/{namespace}"), format!("/v1/namespaces/{namespace}/tables")] {
            let (status, answer) = client.get(&path).await;
            assert_eq!((status, error(&answer)), (404, "NoSuchNamespaceException"), "{path}: {answer}");
        }
        let (status, answer) = client.get(&format!("/v1/namespaces/{namespace}/tables/r")).await;
        assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{namespace}: {answer}");
    }
    for table in ["nope", "no.pe", "%2E%2E%2Fr", "metadata%2Fx"] {
        let path = format!("/v1/namespaces/iot/tables/{table}");
        let (status, answer) = client.get(&path).await;
        assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{path}: {answer}");
        assert_eq!(client.head(&path).await, 404);
    }
}

#[tokio::test]
async fn a_table_loads_as_it_is_in_the_bucket() {
    let (warehouse, table) = Warehouse::new().await;
    let client = warehouse.client();
    let tables = json!({"identifiers": [{"namespace": ["iot"], "name": "r"}]});
    assert_eq!(client.get("/v1/namespaces/iot/tables").await, (200, tables));
    let empty = client.get(TABLE).await.1;
    assert!(empty["metadata"]["snapshots"].is_null(), "{empty}");

    // Another process appends, and the next load has it.
    let table = append(&append(&table, &[(0, 1, 1.0)]).await.unwrap(), &[(1, 1, 2.0)]).await.unwrap();
    let (status, loaded) = client.get(TABLE).await;
    assert_eq!(status, 200);
    let location = loaded["metadata-location"].as_str().unwrap();
    assert_eq!(location, format!("{}/metadata/v{}.metadata.json", table.location(), table.version()));
    // What the answer says is what the file has.
    let file = fs::read(location.strip_prefix("file://").unwrap()).unwrap();
    let mut file: serde_json::Value = serde_json::from_slice(&file).unwrap();
    let snapshots = file["snapshots"].as_array_mut().unwrap();
    assert_eq!(snapshots.len(), 2);
    snapshots.sort_by_key(|s| s["sequence-number"].as_i64());
    assert_eq!(loaded["metadata"], file);

    let (_, refs) = client.get(&format!("{TABLE}?snapshots=refs")).await;
    let snapshots = refs["metadata"]["snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0]["snapshot-id"], table.metadata().current_snapshot_id().unwrap());
    let (status, answer) = client.get(&format!("{TABLE}?snapshots=some")).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"));
}

/// Several catalogs serve one warehouse: what others drop and create again, this one sees.
#[tokio::test]
async fn a_table_that_another_process_dropped_is_not_served() {
    let (warehouse, _) = Warehouse::new().await;
    let client = warehouse.client();
    let uuid = client.get(TABLE).await.1["metadata"]["table-uuid"].clone();
    warehouse.lake().drop_table("iot.r").await.unwrap();
    let (status, answer) = client.get(TABLE).await;
    assert_eq!((status, error(&answer)), (404, "NoSuchTableException"), "{answer}");
    assert_eq!(client.get("/v1/namespaces/iot/tables").await.1, json!({"identifiers": []}));

    warehouse.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    let (status, loaded) = client.get(TABLE).await;
    assert_eq!(status, 200);
    assert_ne!(loaded["metadata"]["table-uuid"], uuid);
}

/// Clients that don't read the configuration learn it from the answer.
#[tokio::test]
async fn the_rest_of_the_api_is_not_supported() {
    let (warehouse, _) = Warehouse::new().await;
    let client = warehouse.client();
    let (namespace, table) = ("/v1/namespaces/iot", TABLE);
    for (method, path) in [
        ("POST", "/v1/oauth/tokens"),
        ("POST", "/v1/namespaces"),
        ("DELETE", namespace),
        ("POST", &format!("{namespace}/properties")),
        ("POST", &format!("{namespace}/tables")),
        ("POST", &format!("{namespace}/register")),
        ("GET", &format!("{namespace}/functions")),
        ("GET", &format!("{namespace}/views")),
        ("GET", &format!("{namespace}/views/v")),
        ("DELETE", table),
        ("POST", &format!("{table}/plan")),
        ("POST", &format!("{table}/tasks")),
        ("GET", &format!("{table}/credentials")),
        ("POST", &format!("{table}/metrics")),
        ("POST", "/v1/tables/rename"),
    ] {
        let (status, answer) = client.call(method.parse().unwrap(), path).await;
        assert_eq!((status, error(&answer)), (406, "UnsupportedOperationException"), "{method} {path}: {answer}");
        assert!(message(&answer).contains(path), "{answer}");
    }
}

#[tokio::test]
async fn errors_have_the_apis_shape() {
    let (warehouse, table) = Warehouse::new().await;
    let client = warehouse.client();
    let (status, answer) = client.get("/v1/namespaces/iot/tables/nope").await;
    assert_eq!((status, &answer["error"]["code"]), (404, &json!(404)));
    assert!(message(&answer).contains("iot.nope"), "{answer}");
    // Metadata that can't be read is no missing table: a client must not create it again.
    let next = format!("{}/metadata/v{}.metadata.json", table.location(), table.version() + 1);
    fs::write(next.strip_prefix("file://").unwrap(), "{\"format-version\": 2}").unwrap();
    let (status, answer) = client.get(TABLE).await;
    assert_eq!((status, error(&answer)), (500, "InternalServerError"), "{answer}");
}
