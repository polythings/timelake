//! Tables whose schema another program changes while a process has them open. The last-value index
//! has the columns the table had when it was written, in memory and in its file.
#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::HashMap;

use arrow::array::RecordBatch;
use common::{T0, batch, f64_values, no_maintenance, opts, rows, schema, temp_lake};
use serde_json::{Value, json};
use timelake::{Lake, Session, Table};

/// The latest row of each device, which a rewritten query reads from the index.
const LATEST: &str = "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY device ORDER BY time DESC) AS rn \
                      FROM iot.r) WHERE rn = 1 ORDER BY device";

/// What another engine does to a table's columns, as they are in its metadata.
type Change = fn(&mut Vec<Value>);

/// Commits a new schema for `iot.r` made from its fields, the way another engine does.
fn change_fields(dir: &tempfile::TempDir, table: &Table, change: Change) {
    let file = |version: u64| dir.path().join(format!("iot/r/metadata/v{version}.metadata.json"));
    let version = table.version();
    let mut metadata: Value = serde_json::from_slice(&std::fs::read(file(version)).unwrap()).unwrap();
    let mut schema = metadata["schemas"].as_array().unwrap().last().unwrap().clone();
    let id = schema["schema-id"].as_i64().unwrap() + 1;
    schema["schema-id"] = json!(id);
    change(schema["fields"].as_array_mut().unwrap());
    metadata["schemas"].as_array_mut().unwrap().push(schema);
    metadata["current-schema-id"] = json!(id);
    metadata["last-column-id"] = json!(100);
    std::fs::write(file(version + 1), metadata.to_string()).unwrap();
    std::fs::write(dir.path().join("iot/r/metadata/version-hint.text"), (version + 1).to_string()).unwrap();
}

fn one(minute: i64, value: f64) -> RecordBatch {
    batch(T0 + minute * 60_000_000, 1, 1, 2, |_, _| value)
}

/// `rows` as they fit the table's columns now: the same values under the names they have.
fn fitted(table: &Table, rows: &RecordBatch) -> RecordBatch {
    let columns = rows.schema_ref().fields().iter().zip(rows.columns());
    let columns = columns.filter_map(|(f, column)| {
        let renamed = if f.name() == "value" { "reading" } else { f.name() };
        let name = [f.name(), renamed].into_iter().find(|n| table.schema().field_with_name(n).is_ok())?;
        Some((name.to_string(), column.clone()))
    });
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Appends and queries go on after a column was added, dropped, renamed, or given a wider type, in
/// a process that had the table open and in one that opens it now.
#[tokio::test(flavor = "multi_thread")]
async fn the_last_value_index_follows_the_table_schema() {
    let changes: [(&str, Change); 4] = [
        ("add", |fields| fields.push(json!({"id": 100, "name": "note", "required": false, "type": "string"}))),
        ("drop", |fields| fields.retain(|f| f["name"] != "value")),
        ("rename", |fields| fields[3]["name"] = json!("reading")),
        ("widen", |fields| fields[1]["type"] = json!("long")),
    ];
    for (what, change) in changes {
        let (dir, lake) = temp_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (table, _) = table.append(&[one(0, 1.0)], no_maintenance()).await.unwrap();
        // The index is in this process's memory now.
        assert_eq!(rows(&Session::new(lake.clone()), LATEST).await[0].num_rows(), 2);
        change_fields(&dir, &table, change);

        // Written with the columns the table had before, and committed on top of the change.
        let appended = table.append(&[one(1, 2.0)], no_maintenance()).await;
        let (table, _) = appended.unwrap_or_else(|e| panic!("{what}, table held: {e}"));
        let new = Lake::open(dir.path().to_str().unwrap(), HashMap::new()).unwrap();
        for (who, lake, minute, value) in [("held", &lake, 2, 3.0), ("new", &new, 3, 4.0)] {
            let table = if who == "held" { table.clone() } else { lake.table("iot.r").await.unwrap() };
            let next = fitted(&table, &one(minute, value));
            let appended = table.append(&[next], no_maintenance()).await;
            appended.unwrap_or_else(|e| panic!("{what}, {who}: {e}"));

            let latest = rows(&Session::new(lake.clone()), LATEST).await;
            let latest = arrow::compute::concat_batches(&latest[0].schema(), &latest).unwrap();
            assert_eq!(latest.num_rows(), 2, "{what}, {who}");
            let column = |name| latest.column_by_name(name);
            match what {
                "add" => assert_eq!(column("note").unwrap().null_count(), 2),
                "drop" => assert!(column("value").is_none()),
                "rename" => assert_eq!(f64_values(&[latest.project(&[3]).unwrap()]), [value; 2]),
                _ => assert_eq!(column("device").unwrap().data_type(), &arrow::datatypes::DataType::Int64),
            }
        }
    }
}
