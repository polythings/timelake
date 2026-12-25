//! SQL over a lake: catalog listing, statement handling, and the latest-row query.

pub mod common;

use std::collections::HashMap;

use common::{T0, assert_usable, batch, opts, rows, scalar_i64, schema, strings, temp_lake};
use timelake::{AppendOptions, Lake, Session, TableOptions};

/// `SHOW TABLES` and `information_schema` list the lake without blocking the runtime, so they
/// work on a single-threaded runtime too.
#[tokio::test(flavor = "current_thread")]
async fn information_schema_on_current_thread_runtime() {
    let (_dir, lake) = temp_lake();
    lake.create_table("iot.readings", &schema(), opts()).await.unwrap();
    lake.create_table("tags", &schema(), TableOptions::default()).await.unwrap();
    let s = Session::new(lake.clone());

    let tables = rows(
        &s,
        "SELECT table_schema, table_name FROM information_schema.tables \
         WHERE table_catalog = 'timelake' AND table_schema <> 'information_schema' ORDER BY 1, 2",
    )
    .await;
    assert_eq!(strings(&tables, "table_schema"), ["default", "iot"]);
    assert_eq!(strings(&tables, "table_name"), ["tags", "readings"]);

    let shown = rows(&s, "SHOW TABLES").await;
    let names = strings(&shown, "table_name");
    assert!(names.contains(&"readings".to_string()) && names.contains(&"tags".to_string()), "{names:?}");

    // A table created after the first listing shows up in the next one.
    lake.create_table("iot.events", &schema(), opts()).await.unwrap();
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'iot'").await, 2);
}

#[tokio::test(flavor = "current_thread")]
async fn queries_run_on_current_thread_runtime() {
    let (_dir, lake) = temp_lake();
    let t = lake.create_table("iot.readings", &schema(), opts()).await.unwrap();
    t.append(&[batch(T0, 10, 1_000_000, 3, |_, _| 1.0)], AppendOptions::default()).await.unwrap();
    let s = Session::new(lake);
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.readings").await, 30);
}

/// Timelake keeps there what isn't a table's, such as the rule sets of `timelake-ingest`.
#[tokio::test]
async fn namespaces_that_begin_with_an_underscore_have_no_tables() {
    let (dir, lake) = temp_lake();
    lake.create_table("iot._r", &schema(), opts()).await.unwrap();
    let error = lake.create_table("_own.r", &schema(), opts()).await.unwrap_err().to_string();
    assert!(error.contains("namespaces that begin with `_` are Timelake's own"), "{error}");
    let s = Session::new(lake.clone());
    for sql in ["CREATE SCHEMA _own", "SELECT * FROM _own.r"] {
        let done = async { s.sql(sql).await?.collect().await.map_err(timelake::Error::from) };
        assert!(done.await.is_err(), "{sql}");
    }
    assert!(!dir.path().join("_own").exists());
    std::fs::create_dir_all(dir.path().join("_timelake/ingest")).unwrap();
    assert_eq!(lake.namespaces().await.unwrap(), ["iot"]);
    let schemas = "SELECT DISTINCT table_schema FROM information_schema.tables WHERE table_schema LIKE '\\_%'";
    assert_eq!(strings(&rows(&s, schemas).await, "table_schema"), [""; 0]);
}

/// A warehouse can be in any folder, such as iCloud's `com~apple~CloudDocs`, and is in the one that was named.
#[tokio::test(flavor = "multi_thread")]
async fn a_warehouse_can_be_in_any_folder() {
    for name in ["a b", "a~b", "a%20b", "a#b", "a?b=c&d", "[a]{b}*", "ü"] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join(name);
        let lake = Lake::open(folder.to_str().unwrap(), HashMap::new()).unwrap();
        assert_usable(&lake).await;
        let location = lake.table("iot.readings").await.unwrap().location().to_string();
        assert_eq!(location, format!("file://{}/iot/readings", folder.canonicalize().unwrap().display()));
        assert!(folder.join("iot/readings/metadata/v1.metadata.json").exists(), "{name}");
        let folders: Vec<_> = std::fs::read_dir(dir.path()).unwrap().map(|entry| entry.unwrap().file_name()).collect();
        assert_eq!(folders, [name]);
    }
}
