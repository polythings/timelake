//! Tables whose columns another engine renames, swaps, drops, or widens. Iceberg knows a column by its field id, so the rows
//! written before are the same rows after it, under the new names: in values, in filters, and in what is skipped by bounds.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Float32Array, Float64Array, Int32Array, RecordBatch, RecordBatchReader,
    TimestampMicrosecondArray, new_null_array,
};
use arrow::compute::{cast, concat_batches};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use bytes::Bytes;
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};
use timelake_format::layout::metadata_uri;

use crate::testing::{FaultyStore, T0, append_foreign, append_rewritten, faulty_lake, no_maintenance, opts, reopen};
use crate::{Lake, Session, Table, UpgradeOptions, property};

const DAY: i64 = 86_400_000_000;
/// Rows of a file, a row group, and a page.
const ROWS: (i32, usize, usize) = (240, 80, 20);
/// The table's columns when it is created, their field ids counting up from 1. The insertion time has the last one, 7.
const NAMES: [&str; 6] = ["time", "device", "slot", "low", "high", "small"];

/// A day's rows of three devices, with columns `names`: `low`, `high`, and `small` rise through the file, and no two of
/// them have a value in common. `shift` moves them.
fn readings(day: i64, shift: f64, names: [&str; 6]) -> RecordBatch {
    let rows = || 0..ROWS.0;
    let rise = |from: f64| rows().map(move |i| Some(from + shift + f64::from(i) / 10.0));
    #[expect(clippy::cast_possible_truncation, reason = "small numbers")]
    let small = rise(5000.0).map(|v| v.map(|v| v as f32)).collect::<Float32Array>();
    let time = rows().map(|i| T0 + day * DAY + i64::from(i / 3) * 60_000_000);
    let columns: [ArrayRef; 6] = [
        Arc::new(TimestampMicrosecondArray::from_iter_values(time).with_timezone("UTC")),
        Arc::new(rows().map(|i| Some(i % 3)).collect::<Int32Array>()),
        Arc::new(rows().map(|i| Some(100 + i % 7)).collect::<Int32Array>()),
        Arc::new(rise(0.0).collect::<Float64Array>()),
        Arc::new(rise(1000.0).collect::<Float64Array>()),
        Arc::new(small),
    ];
    RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap()
}

/// `iot.r` with three days of [`readings`], one of them written twice with other values; `rewrite` makes each file.
async fn table(rewrite: Option<fn(&Bytes) -> Bytes>) -> (Lake, Arc<FaultyStore>, Table) {
    let (lake, store) = faulty_lake();
    let mut options = opts();
    options.properties.insert(property::ROW_GROUP_ROWS.into(), ROWS.1.to_string());
    options.properties.insert(property::DATA_PAGE_ROWS.into(), ROWS.2.to_string());
    let mut table = lake.create_table("iot.r", &readings(0, 0.0, NAMES).schema(), options).await.unwrap();
    for (day, shift) in [(0, 0.0), (1, 100.0), (2, 200.0), (1, 300.0)] {
        let rows = readings(day, shift, NAMES);
        table = match rewrite {
            Some(rewrite) => {
                let day = i32::try_from(T0 / DAY + day).unwrap();
                append_rewritten(&table, Some(day), rows, rewrite).await
            }
            None => table.append(&[rows], no_maintenance()).await.unwrap().0,
        };
    }
    crate::flush().await;
    (lake, store, table)
}

/// Commits metadata made from that of `table`, its newest version, as another engine does.
async fn change_metadata(table: &Table, change: impl FnOnce(&mut Value)) {
    let storage = table.lake().storage();
    let uri = |version| metadata_uri(table.location(), version);
    let mut metadata: Value = serde_json::from_slice(&storage.read(&uri(table.version())).await.unwrap()).unwrap();
    change(&mut metadata);
    storage.write(&uri(table.version() + 1), metadata.to_string().into()).await.unwrap();
}

/// Commits a schema made from the fields of `table`.
async fn change_fields(table: &Table, change: Change) {
    change_metadata(table, |metadata| {
        let mut schema = metadata["schemas"].as_array().unwrap().last().unwrap().clone();
        let id = schema["schema-id"].as_i64().unwrap() + 1;
        schema["schema-id"] = json!(id);
        change(schema["fields"].as_array_mut().unwrap());
        metadata["schemas"].as_array_mut().unwrap().push(schema);
        metadata["current-schema-id"] = json!(id);
        metadata["last-column-id"] = json!(100);
    })
    .await;
}

/// The names of `fields` at two positions, swapped.
fn swap(fields: &mut [Value], a: usize, b: usize) {
    let name = fields[a]["name"].take();
    fields[a]["name"] = fields[b]["name"].take();
    fields[b]["name"] = name;
}

/// The rows of `before`, whose columns have the field ids from 1 on, as a table with `schema` has them.
fn under(schema: &SchemaRef, before: &RecordBatch) -> RecordBatch {
    let columns = schema.fields().iter().map(|field| {
        let id: usize = field.metadata()["PARQUET:field_id"].parse().unwrap();
        match before.columns().get(id - 1) {
            Some(column) => cast(column, field.data_type()).unwrap(),
            None => new_null_array(field.data_type(), before.num_rows()),
        }
    });
    let columns = columns.collect();
    // Without field ids, and with nulls where the table has none yet.
    let fields: Vec<_> = schema.fields().iter().map(|f| Field::new(f.name(), f.data_type().clone(), true)).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Queries of every column of `schema` that could skip files, row groups, or pages, or read columns late.
fn queries(schema: &Schema, keys: &str) -> Vec<String> {
    let long_list = |from: i32| (0..30).map(|i| format!("{}", from + i)).collect::<Vec<_>>().join(", ");
    let mut queries = vec![format!("SELECT * FROM $t ORDER BY {keys}")];
    for field in schema.fields().iter().filter(|f| f.name() != "_ingest_ts") {
        let c = field.name();
        let mut filters = vec![format!("{c} IS NULL")];
        match field.data_type() {
            DataType::Timestamp(_, _) => {
                let hour = |h: i64| format!("to_timestamp_micros({})", T0 + DAY + h * DAY / 24);
                filters.push(format!("{c} BETWEEN {} AND {}", hour(0), hour(1)));
            }
            DataType::Int32 | DataType::Int64 => {
                filters.extend([format!("{c} IN (1, 105)"), format!("{c} IN ({})", long_list(105))]);
            }
            _ => {
                for from in [0, 1000, 5000] {
                    filters.push(format!("{c} BETWEEN {} AND {}", from + 201, from + 303));
                    filters.push(format!("{c} IN ({})", long_list(from + 305)));
                }
            }
        }
        queries.extend(filters.iter().map(|f| format!("SELECT * FROM $t WHERE {f} ORDER BY {keys}")));
        queries.push(format!("SELECT {c} FROM $t ORDER BY {c} DESC LIMIT 5"));
        queries.push(format!("SELECT min({c}), max({c}), count(DISTINCT {c}) FROM $t"));
    }
    queries
}

async fn rows(ctx: &SessionContext, sql: &str) -> RecordBatch {
    let query = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let schema = Arc::new(query.schema().as_arrow().clone());
    let batches = query.collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    concat_batches(batches.first().map_or(&schema, |b| b.schema_ref()), &batches).unwrap()
}

/// Every row of `iot.r` in `lake`.
async fn all(lake: &Lake) -> RecordBatch {
    rows(Session::new(lake.clone()).context(), "SELECT * FROM iot.r").await
}

/// Where `answer` differs from `expected` first.
fn first_difference(answer: &RecordBatch, expected: &RecordBatch) -> Option<String> {
    let (rows, expected_rows) = (answer.num_rows(), expected.num_rows());
    if rows != expected_rows {
        return Some(format!("{rows} rows, not {expected_rows}"));
    }
    let schema = answer.schema();
    schema.fields().iter().zip(answer.columns()).zip(expected.columns()).find_map(|((field, a), b)| {
        let row = (0..rows).find(|&row| a.slice(row, 1).as_ref() != b.slice(row, 1).as_ref())?;
        let value = |column: &ArrayRef| array_value_to_string(column, row).unwrap();
        Some(format!("{} of row {row} is {:?}, not {:?}", field.name(), value(a), value(b)))
    })
}

/// Compares the answers from `iot.r` in `lake` with those from `expected`, its rows, where nothing is skipped.
async fn assert_same_answers(lake: &Lake, expected: RecordBatch, strategy: &str, what: &str) {
    let table = lake.table("iot.r").await.unwrap();
    let memory = SessionContext::new();
    memory.register_batch("r", expected).unwrap();
    let keys = table.contract().sort_columns().join(", ");
    // Keys-first reads the other columns late, as pushing filters down does.
    let pushdown = strategy == "keys-first";
    let session = Session::new(lake.clone());
    for setting in [
        "datafusion.execution.target_partitions = 2".into(),
        format!("timelake.read_dedup_strategy = '{strategy}'"),
        format!("timelake.filter_pushdown = {pushdown}"),
    ] {
        session.sql(&format!("SET {setting}")).await.unwrap();
    }
    for query in queries(&table.schema(), &keys) {
        let answer = rows(session.context(), &query.replace("$t", "iot.r")).await;
        let expected = rows(&memory, &query.replace("$t", "r")).await;
        assert_eq!(first_difference(&answer, &expected), None, "{what}, {strategy}: {query}");
    }
}

/// What another engine does to the table's columns.
type Change = fn(&mut Vec<Value>);

/// The changes, and the names of the columns with field ids 1 to 6 after each.
const CHANGES: [(&str, Change, [&str; 6]); 9] = [
    ("renamed", |f| f[3]["name"] = json!("bottom"), ["time", "device", "slot", "bottom", "high", "small"]),
    ("swapped", |f| swap(f, 3, 4), ["time", "device", "slot", "high", "low", "small"]),
    (
        "dropped, and another column added with the name",
        |f| {
            let added = json!({"id": 100, "name": "low", "required": false, "type": "double"});
            f.remove(3);
            f.push(added);
        },
        // `low` is no column of the readings written then.
        ["time", "device", "slot", "", "high", "small"],
    ),
    (
        "renamed to the name of a dropped column",
        |f| {
            f.remove(3);
            f[3]["name"] = json!("low");
        },
        ["time", "device", "slot", "", "low", "small"],
    ),
    (
        "swapped, and one of them widened",
        |f| {
            swap(f, 4, 5);
            f[5]["type"] = json!("double");
        },
        ["time", "device", "slot", "low", "small", "high"],
    ),
    (
        "renamed in a circle",
        |f| {
            swap(f, 3, 4);
            swap(f, 4, 5);
        },
        ["time", "device", "slot", "high", "small", "low"],
    ),
    ("time renamed", |f| f[0]["name"] = json!("at"), ["at", "device", "slot", "low", "high", "small"]),
    ("a key column swapped", |f| swap(f, 1, 2), ["time", "slot", "device", "low", "high", "small"]),
    (
        "a key column swapped, and both widened",
        |f| {
            swap(f, 1, 2);
            (f[1]["type"], f[2]["type"]) = (json!("long"), json!("long"));
        },
        ["time", "slot", "device", "low", "high", "small"],
    ),
];

/// Rows written before a change have the new names, for a process that had the table open, with its files' footers in the
/// cache, and for a new one. So do rows written after it that replace some of them.
async fn assert_followed(changes: &[(&str, Change, [&str; 6])]) {
    for (what, change, names) in changes.iter().copied() {
        let (lake, store, table) = table(None).await;
        let before = all(&lake).await;
        assert_eq!(before.num_rows(), 720);
        change_fields(&table, change).await;

        let changed = lake.table("iot.r").await.unwrap();
        assert_same_answers(&lake, under(&changed.schema(), &before), "merge", &format!("{what}, open")).await;
        assert_same_answers(&reopen(&store), under(&changed.schema(), &before), "keys-first", &format!("{what}, new"))
            .await;

        // The second day again, and another day.
        let written = |day, shift| {
            let rows = readings(day, shift, names);
            let kept: Vec<_> = (0..6).filter(|&i| !names[i].is_empty()).collect();
            rows.project(&kept).unwrap()
        };
        let mut appended = changed;
        for (day, shift) in [(1, 400.0), (3, 500.0)] {
            appended = appended.append(&[written(day, shift)], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        let after = rows(Session::new(reopen(&store)).context(), "SELECT * FROM iot.r").await;
        let (day, time) = (T0 + DAY, &names[0]);
        let context = SessionContext::new();
        context.register_batch("before", under(&appended.schema(), &before)).unwrap();
        context.register_batch("after", under_same_names(&after)).unwrap();
        // The insertion time is the commit's, so it comes from the table.
        let new = format!("{time} >= to_timestamp_micros({day}) AND {time} < to_timestamp_micros({})", day + DAY);
        let last = format!("{time} >= to_timestamp_micros({})", T0 + 3 * DAY);
        let expected =
            format!("SELECT * FROM before WHERE NOT ({new}) UNION ALL SELECT * FROM after WHERE ({new}) OR ({last})");
        let expected = rows(&context, &expected).await;
        assert_eq!((after.num_rows(), expected.num_rows()), (960, 960), "{what}");
        let low = format!("SELECT count(*) FROM iot.r WHERE {new} AND {} BETWEEN 1400 AND 1424", names[4]);
        let replaced = rows(Session::new(lake.clone()).context(), &low).await;
        assert_eq!(
            cast(replaced.column(0), &DataType::Int32).unwrap().as_ref(),
            &Int32Array::from(vec![240]),
            "{what}"
        );
        for strategy in ["merge", "keys-first"] {
            let what = format!("{what}, appended");
            assert_same_answers(&reopen(&store), expected.clone(), strategy, &what).await;
        }
    }
}

#[tokio::test]
async fn renamed_values_are_read_by_field_id() {
    assert_followed(&CHANGES[..3]).await;
}

#[tokio::test]
async fn moved_and_widened_values_are_read_by_field_id() {
    assert_followed(&CHANGES[3..6]).await;
}

#[tokio::test]
async fn renamed_keys_are_read_by_field_id() {
    assert_followed(&CHANGES[6..]).await;
}

/// `rows` without field ids, and with nulls allowed.
fn under_same_names(rows: &RecordBatch) -> RecordBatch {
    let fields: Vec<_> =
        rows.schema().fields().iter().map(|f| Field::new(f.name(), f.data_type().clone(), true)).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), rows.columns().to_vec()).unwrap()
}

/// The Parquet file without field ids, as engines write that don't know Iceberg.
fn without_ids(file: &Bytes) -> Bytes {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap().build().unwrap();
    let fields: Vec<_> = reader.schema().fields().iter().map(|f| f.as_ref().clone().with_metadata([].into())).collect();
    let schema = Arc::new(Schema::new(fields));
    let mut writer = ArrowWriter::try_new(vec![], schema.clone(), None).unwrap();
    for batch in reader {
        writer.write(&RecordBatch::try_new(schema.clone(), batch.unwrap().columns().to_vec()).unwrap()).unwrap();
    }
    writer.into_inner().unwrap().into()
}

/// A file without field ids has the columns that its names have meant. If a name has meant two, it is taken for the column
/// that has it now, unless that could mix up the keys.
#[tokio::test]
async fn files_without_field_ids_are_read_by_name() {
    for (what, change, _) in CHANGES {
        let (lake, store, table) = table(Some(without_ids)).await;
        let before = all(&lake).await;
        change_fields(&table, change).await;
        let lake = reopen(&store);
        let changed = lake.table("iot.r").await.unwrap();
        let expected = match what {
            "renamed" | "time renamed" => under(&changed.schema(), &before),
            what if what.starts_with("a key column") => {
                let error = Session::new(lake).sql("SELECT * FROM iot.r").await.unwrap().collect().await.unwrap_err();
                assert!(error.to_string().contains("doesn't tell which of its columns are the table's key"), "{error}");
                continue;
            }
            _ => by_name(&changed.schema(), &before),
        };
        assert_same_answers(&lake, expected, "keys-first", what).await;
    }
}

/// The rows of `before` as a table with `schema` has them if names alone say which column is which.
fn by_name(schema: &SchemaRef, before: &RecordBatch) -> RecordBatch {
    let columns =
        schema.fields().iter().map(|f| cast(before.column_by_name(f.name()).unwrap(), f.data_type()).unwrap());
    let columns = columns.collect();
    let fields: Vec<_> = schema.fields().iter().map(|f| Field::new(f.name(), f.data_type().clone(), true)).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Another engine gives the table another sort order and writes a file in it, which names that order's id as the table's
/// current one. The file isn't sorted by the key columns.
#[tokio::test]
async fn a_file_in_another_sort_order_is_sorted_first() {
    let (lake, store, table) = table(None).await;
    change_metadata(&table, |metadata| {
        let by_low = json!({"transform": "identity", "source-id": 4, "direction": "asc", "null-order": "nulls-first"});
        metadata["sort-orders"].as_array_mut().unwrap().push(json!({"order-id": 2, "fields": [by_low]}));
        metadata["default-sort-order-id"] = json!(2);
    })
    .await;
    // `readings` is in the order of `low`: by time, then device. All its keys are in the table already, with a later
    // insertion time, so they stay.
    let day = i32::try_from(T0 / DAY + 1).unwrap();
    let changed = lake.table("iot.r").await.unwrap();
    append_foreign(&changed, Some(day), readings(1, 600.0, NAMES), Bytes::clone, Some(2)).await;
    for strategy in ["merge", "keys-first"] {
        let session = Session::new(reopen(&store));
        session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
        let counts = rows(session.context(), "SELECT count(*), count(*) FILTER (WHERE low >= 600) FROM iot.r").await;
        let counts: Vec<_> = counts.columns().iter().map(|c| c.as_primitive::<Int64Type>().value(0)).collect();
        assert_eq!(counts, [720, 0], "{strategy}");
    }
}

/// The index that `timelake upgrade` builds for a table without one comes from the data files.
#[tokio::test]
async fn an_index_built_after_a_change_has_the_new_names() {
    for (what, change, _) in [CHANGES[1], CHANGES[2], CHANGES[7]] {
        let (lake, _, table) = table(Some(Bytes::clone)).await;
        let before = all(&lake).await;
        change_fields(&table, change).await;
        let changed = lake.table("iot.r").await.unwrap();
        assert_eq!(changed.last_value_index(), None);
        let options = UpgradeOptions { compact: false, ..UpgradeOptions::default() };
        let (upgraded, _) = changed.upgrade(&options).await.unwrap();
        assert!(upgraded.last_value_index().is_some());

        let memory = SessionContext::new();
        memory.register_batch("r", under(&upgraded.schema(), &before)).unwrap();
        let [key, time] = upgraded.contract().sort_columns().try_into().unwrap();
        let ranked = format!("SELECT *, row_number() OVER (PARTITION BY {key} ORDER BY {time} DESC) AS n FROM $t");
        let latest = format!("SELECT * FROM ({ranked}) WHERE n = 1 ORDER BY {key}");
        let answer = rows(Session::new(lake).context(), &latest.replace("$t", "iot.r")).await;
        assert!(answer.num_rows() >= 3);
        assert_eq!(first_difference(&answer, &rows(&memory, &latest.replace("$t", "r")).await), None, "{what}");
    }
}

/// A rollup of columns that keep their names is refreshed from files with and without the change. (For one of columns that
/// don't, see #292.)
#[tokio::test]
async fn a_rollup_is_refreshed_from_files_of_both_schemas() {
    const BUCKETS: &str = "SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket, max(high) AS top FROM iot.r \
                           GROUP BY device, time_bucket(INTERVAL '1 hour', time)";
    let (lake, _, _) = table(None).await;
    let session = Session::new(lake.clone());
    rows(session.context(), "SELECT 1").await;
    session.sql(&format!("CREATE MATERIALIZED ROLLUP iot.r_1h AS {BUCKETS}")).await.unwrap().collect().await.unwrap();
    change_fields(&lake.table("iot.r").await.unwrap(), |fields| swap(fields, 3, 5)).await;
    let names = ["time", "device", "slot", "small", "high", "low"];
    let mut changed = lake.table("iot.r").await.unwrap();
    for day in [1, 3] {
        changed = changed.append(&[readings(day, 700.0, names)], no_maintenance()).await.unwrap().0;
    }
    session.sql("REFRESH MATERIALIZED ROLLUP iot.r_1h").await.unwrap().collect().await.unwrap();
    let mut answers = vec![];
    for routing in [true, false] {
        session.sql(&format!("SET timelake.rollup_routing = {routing}")).await.unwrap();
        answers.push(rows(session.context(), &format!("{BUCKETS} ORDER BY device, bucket")).await);
    }
    assert_eq!(answers[0].num_rows(), 3 * 2 * 4);
    assert_eq!(first_difference(&answers[0], &answers[1]), None);
}
