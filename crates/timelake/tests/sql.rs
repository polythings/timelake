//! SQL over a lake: catalog listing, statement handling, and the latest-row query.

pub mod common;

use std::collections::HashMap;

use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::display::array_value_to_string;
use common::{T0, assert_usable, batch, opts, rows, scalar_i64, schema, session, strings, temp_lake};
use datafusion::common::ToDFSchema;
use datafusion::logical_expr::{Expr, Operator};
use timelake::{AppendOptions, Lake, TableOptions};

/// `SHOW TABLES` and `information_schema` list the lake without blocking the runtime, so they
/// work on a single-threaded runtime too.
#[tokio::test(flavor = "current_thread")]
async fn information_schema_on_current_thread_runtime() {
    let (_dir, lake) = temp_lake();
    lake.create_table("iot.readings", &schema(), opts()).await.unwrap();
    lake.create_table("tags", &schema(), TableOptions::default()).await.unwrap();
    let s = session(lake.clone());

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
    let s = session(lake);
    assert_eq!(scalar_i64(&s, "SELECT count(*) FROM iot.readings").await, 30);
}

/// Timelake keeps there what isn't a table's, such as the rule sets of `timelake-ingest`.
#[tokio::test]
async fn namespaces_that_begin_with_an_underscore_have_no_tables() {
    let (dir, lake) = temp_lake();
    lake.create_table("iot._r", &schema(), opts()).await.unwrap();
    let error = lake.create_table("_own.r", &schema(), opts()).await.unwrap_err().to_string();
    assert!(error.contains("namespaces that begin with `_` are Timelake's own"), "{error}");
    let s = session(lake.clone());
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

/// `a IS [NOT] DISTINCT FROM b OR c` is `(a IS [NOT] DISTINCT FROM b) OR c`, as in PostgreSQL (#810).
#[tokio::test]
async fn distinct_from_ends_before_and_and_or() {
    let (_dir, lake) = temp_lake();
    let s = session(lake.clone());
    for (sql, right) in [
        ("SELECT true IS DISTINCT FROM true OR true", "true"),
        ("SELECT false IS NOT DISTINCT FROM true AND false", "false"),
        ("SELECT 1 IS DISTINCT FROM 2 OR 3 IS DISTINCT FROM 3", "true"),
        ("SELECT false AND true IS DISTINCT FROM false OR true", "true"),
        ("SELECT NOT true IS DISTINCT FROM true AND false", "false"),
        ("SELECT (SELECT true IS DISTINCT FROM true OR true)", "true"),
        ("SELECT true IS DISTINCT FROM NULL IS DISTINCT FROM false IS NULL IN (true) OR false", "false"),
        ("SELECT false IS DISTINCT FROM NULL IS NULL IN (false) OR false", "true"),
        ("SELECT 1 IS DISTINCT FROM 1 IS NULL BETWEEN true AND true OR true", "true"),
        ("SELECT count(*) = 1 FROM (VALUES (true)) v(a) WHERE a IS DISTINCT FROM true OR a", "true"),
    ] {
        let answer = rows(&s, sql).await.remove(0);
        assert_eq!(array_value_to_string(answer.column(0), 0).unwrap(), right, "{sql}");
    }

    // A condition by itself, as in a rule.
    let columns = Schema::new(vec![Field::new("a", DataType::Boolean, true)]).to_dfschema().unwrap();
    for (sql, right) in [
        ("a IS DISTINCT FROM true OR a", "a IS DISTINCT FROM Boolean(true) OR a"),
        ("a AND a IS NOT DISTINCT FROM true OR a", "a AND a IS NOT DISTINCT FROM Boolean(true) OR a"),
    ] {
        let condition = s.expression(sql, &columns).unwrap();
        assert!(matches!(&condition, Expr::BinaryExpr(or) if or.op == Operator::Or), "{condition}");
        assert_eq!(condition.to_string(), right);
    }
}

/// Queries that DataFusion 55 answered with other rows or with an error, and DataFusion 56 answers as DuckDB does.
#[tokio::test]
async fn what_datafusion_55_had_wrong() {
    let (_dir, lake) = temp_lake();
    let (readings, two) =
        ("(VALUES (1, 5), (2, 7), (3, 7)) t(id, v)", "(SELECT id, 2 AS k FROM (VALUES (1), (2)) t(id))");
    let (of_two, by_range) = ("(VALUES (1), (3)) a(id)", "(VALUES (1), (3), (2)) a(id)");
    for (set, sql, right) in [
        // A named window in brackets, which counts (#816).
        ("", format!("SELECT count(*) OVER (w) AS n FROM {readings} WINDOW w AS (ORDER BY id) ORDER BY id"), "1 2 3"),
        (
            "",
            format!(
                "SELECT count(*) OVER (w ORDER BY id) AS n FROM {readings} WINDOW w AS (PARTITION BY v) ORDER BY id"
            ),
            "1 1 2",
        ),
        (
            "",
            format!(
                "SELECT count(*) OVER u AS n FROM {readings} WINDOW w AS (PARTITION BY v), u AS (w ORDER BY id) ORDER BY id"
            ),
            "1 1 2",
        ),
        // NaN among the values of a group (#830).
        (
            "",
            "SELECT unnest([min(v), max(v)]) AS n FROM (VALUES (1, 1.0::double), (1, 'NaN'), (1, 3.0)) t(g, v) GROUP BY g"
                .into(),
            "1.0 NaN",
        ),
        // A window sorted by a constant of one side of a join (#813).
        ("", format!("SELECT count(*) OVER (ORDER BY b.k) AS n FROM {of_two} JOIN {two} b ON a.id = b.id"), "1"),
        (
            "",
            format!("SELECT count(*) OVER (ORDER BY b.k) AS n FROM {of_two} RIGHT JOIN {two} b ON a.id = b.id"),
            "2 2",
        ),
        // Rows without a match in a join by a range (#814).
        (
            "SET datafusion.optimizer.enable_piecewise_merge_join = true",
            format!(
                "SELECT coalesce(b.id, 0) AS n FROM {by_range} LEFT JOIN (VALUES (1), (2)) b(id) ON a.id > b.id ORDER BY a.id, 1"
            ),
            "0 1 1 2",
        ),
    ] {
        for partitions in [1, 4] {
            let s = session(lake.clone());
            rows(&s, &format!("SET datafusion.execution.target_partitions = {partitions}")).await;
            if !set.is_empty() {
                rows(&s, set).await;
            }
            let found: Vec<_> = rows(&s, &sql)
                .await
                .iter()
                .flat_map(|b| (0..b.num_rows()).map(|i| array_value_to_string(b.column(0), i).unwrap()))
                .collect();
            assert_eq!(found.join(" "), right, "{partitions} partitions: {sql}");
        }
    }
}
