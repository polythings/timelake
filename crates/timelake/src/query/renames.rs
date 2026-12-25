//! Tables whose columns another engine renames, swaps, drops, or widens. Iceberg knows a column by its field id, so the
//! rows written before are the same rows after it, under the new names: in values, in filters, and in what is skipped
//! by bounds.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, AsArray, Float32Array, Float64Array, Int32Array, ListArray, MapArray, RecordBatch,
    RecordBatchReader, StringArray, StructArray, TimestampMicrosecondArray, new_null_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{SortColumn, cast, concat_batches, lexsort_to_indices, take_record_batch};
use arrow::datatypes::{
    DataType, Field, Fields, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit, TimestampNanosecondType,
};
use arrow::util::display::array_value_to_string;
use arrow::util::pretty::{pretty_format_batches, pretty_format_batches_with_schema};
use bytes::Bytes;
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionContext, col};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use serde_json::{Value, json};
use timelake_format::Contract;
use timelake_format::keys::ColumnHistory;
use timelake_format::metadata::{Metadata, TimelakeMetadata};

use crate::cache::MetadataFile;
use crate::footer::FileColumns;
use crate::head;
use crate::table::column_history;
use crate::testing::{
    FaultyStore, Op, T0, answer, append_mistagged, append_rewritten, append_sorted, batch, change_fields,
    change_metadata, faulty_lake, no_maintenance, opts, reopen, schema,
};
use crate::write::file_partition;
use crate::{AppendOptions, Lake, MaintainOptions, Session, Table, UpgradeOptions, property};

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

/// Queries of `columns` and of every one of them, except the insertion time (the field id 7), that could skip files,
/// row groups, or pages, or read columns late.
fn queries(columns: &[&Field], keys: &str) -> Vec<String> {
    let all = columns.iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(", ");
    let long_list = |from: i32| (0..30).map(|i| format!("{}", from + i)).collect::<Vec<_>>().join(", ");
    let mut queries = vec![format!("SELECT {all} FROM $t ORDER BY {keys}")];
    for field in columns.iter().filter(|f| f.metadata()["PARQUET:field_id"] != "7") {
        let c = field.name();
        let mut filters = vec![format!("{c} IS NULL"), format!("{c} IS NOT NULL")];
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
        queries.extend(filters.iter().map(|f| format!("SELECT {all} FROM $t WHERE {f} ORDER BY {keys}")));
        queries.push(format!("SELECT {c} FROM $t ORDER BY {c} DESC LIMIT 5"));
        queries.push(format!("SELECT min({c}), max({c}), count({c}), count(DISTINCT {c}) FROM $t"));
    }
    queries
}

/// A process that has read a table finds what another program did to its columns in its next query, whatever columns the
/// query names, and never takes one column for another.
#[tokio::test]
async fn a_running_process_finds_changed_columns() {
    fn add(fields: &mut Vec<Value>, at: usize) {
        fields.insert(at, json!({"id": 9, "name": "added", "required": false, "type": "double"}));
    }
    let rename: Change = |f| f[3]["name"] = json!("lower");
    let count = 3 * i64::from(ROWS.0); // Without the day that is there twice.
    // What the other program does, a query, and the number it returns, if it can.
    let cases: [(&str, Change, &str, Option<i64>); 10] = [
        ("renamed", rename, "SELECT count(lower) FROM iot.r", Some(count)),
        ("renamed", rename, "SELECT count(low) FROM iot.r", None),
        ("renamed", rename, "SELECT count(*) FROM iot.r", Some(count)),
        ("renamed", rename, "SELECT count(high) FROM iot.r WHERE slot >= 0", Some(count)),
        ("renamed", rename, "SELECT count(b.lower) FROM iot.other a JOIN iot.r b USING (time, device)", Some(1)),
        ("added", |f| add(f, 6), "SELECT count(*) - count(added) FROM iot.r", Some(count)),
        ("added first", |f| add(f, 0), "SELECT count(high) FROM iot.r WHERE slot >= 0", Some(count)),
        ("dropped", |f| drop(f.remove(3)), "SELECT count(low) FROM iot.r", None),
        ("dropped", |f| drop(f.remove(3)), "SELECT count(high) FROM iot.r WHERE slot >= 0", Some(count)),
        ("swapped", |f| swap(f, 3, 4), "SELECT count(low) FROM iot.r WHERE low < 1000", None),
    ];
    for (what, change, query, expected) in cases {
        for interval in ["0s", "1h"] {
            let what = format!("{what}, version-check-interval {interval}: {query}");
            let (lake, store, table) = table(None).await;
            let other = lake.create_table("iot.other", &schema(), opts()).await.unwrap();
            other.append(&[batch(&[(T0, 0, 1.0)])], no_maintenance()).await.unwrap();
            crate::flush().await;
            let running = Session::new(reopen(&store));
            running.sql(&format!("SET timelake.version_check_interval = '{interval}'")).await.unwrap();
            for name in ["iot.r", "iot.other"] {
                answer(&running, &format!("SELECT * FROM {name}")).await.unwrap();
            }
            change_fields(&table, change).await;
            let answer = async || {
                let rows = running.sql(query).await?.collect().await?;
                Ok::<_, crate::Error>(rows[0].column(0).as_primitive::<Int64Type>().value(0))
            };
            // Until the interval is over, the version that the process knows may answer.
            let as_before = interval == "1h" && !query.contains("lower") && !query.contains("added");
            match answer().await {
                Ok(_) if as_before => {}
                Ok(value) => assert_eq!(Some(value), expected, "{what}"),
                Err(e) => assert_eq!(expected, None, "{what}: {e}"),
            }
        }
    }
}

/// A session that has the whole query plans it again, whatever another program did to its columns: it answers as a process
/// that has just started.
#[tokio::test]
async fn an_outdated_query_is_planned_again() {
    let changes: [(&str, Change); 5] = [
        ("renamed", |f| f[3]["name"] = json!("lower")),
        ("swapped", |f| swap(f, 3, 4)),
        ("dropped", |f| drop(f.remove(3))),
        ("widened", |f| f[2]["type"] = json!("long")),
        ("widened, and renamed", |f| (f[5]["type"], f[3]["name"]) = (json!("double"), json!("lower"))),
    ];
    let queries = [
        "SELECT * FROM iot.r ORDER BY time, device",
        "SELECT sum(slot), sum(small), min(high) FROM iot.r WHERE slot > 101",
        "SELECT count(low), max(low) FROM iot.r WHERE low < 1000",
        "SELECT time, small FROM iot.r ORDER BY time DESC, device LIMIT 3",
        "",
    ];
    let run = async |session: &Session, query: &str| {
        let result = if query.is_empty() {
            session.latest_with_stats("iot.r").await
        } else {
            session.sql_with_stats(query).await
        };
        let rows = result.map(|r| pretty_format_batches_with_schema(r.schema, &r.batches).unwrap().to_string())?;
        let mut rows: Vec<String> = rows.lines().map(str::to_string).collect();
        // The newest reading of each series comes in no particular order.
        if query.is_empty() {
            rows.sort();
        }
        Ok::<_, crate::Error>(rows)
    };
    for (what, change) in changes {
        for query in queries {
            let what = format!("{what}: {query}");
            let (_lake, store, table) = table(None).await;
            let [running, planned] = [(); 2].map(|()| Session::new(reopen(&store)));
            for session in [&running, &planned] {
                session.sql("SET timelake.version_check_interval = '0s'").await.unwrap();
                run(session, query).await.unwrap();
            }
            change_fields(&table, change).await;
            let expected = run(&Session::new(reopen(&store)), query).await;
            match (run(&running, query).await, expected) {
                (Ok(answer), Ok(expected)) => assert_eq!(answer, expected, "{what}"),
                (Err(e), Err(expected)) => assert_eq!(e.to_string(), expected.to_string(), "{what}"),
                (answer, expected) => panic!("{what}: {answer:?}, not {expected:?}"),
            }
            // A plan can't be made again from itself, and says so.
            if query.contains('*') {
                let rows = planned.sql(query).await.unwrap().collect().await.map_err(crate::Error::from);
                assert!(matches!(&rows, Err(crate::Error::Outdated(_))), "{what}: {rows:?}");
            }
        }
    }
}

/// The two plans of such a query share one `query-timeout`.
#[tokio::test(start_paused = true)]
async fn a_query_that_is_planned_again_has_one_timeout() {
    // How long the query takes, or its error.
    let run = async |timeout: Duration, change: bool| {
        let (_lake, store, table) = table(None).await;
        let running = Session::new(reopen(&store));
        running.sql("SET timelake.version_check_interval = '0s'").await.unwrap();
        let query = "SELECT count(low) FROM iot.r WHERE low < 1000";
        running.sql_with_stats(query).await.unwrap();
        if change {
            change_fields(&table, |f| swap(f, 3, 4)).await;
        }
        running.sql(&format!("SET timelake.query_timeout = '{}s'", timeout.as_secs())).await.unwrap();
        store.set_latency(Duration::from_secs(10));
        let started = tokio::time::Instant::now();
        let result = running.sql_with_stats(query).await;
        result.map(|_| started.elapsed()).map_err(|e| e.to_string())
    };
    let (hour, little) = (Duration::from_hours(1), Duration::from_secs(5));
    let (once, twice) = (run(hour, false).await.unwrap(), run(hour, true).await.unwrap());
    assert!(twice > once, "{twice:?}, {once:?}");
    assert!(run(twice + little, true).await.is_ok());
    let error = run(twice.checked_sub(little).unwrap(), true).await.unwrap_err();
    assert!(error.contains("timelake.query_timeout"), "{error}");
}

/// Queries that start together, with a name that only the newest version has, all get an answer, also while another
/// one loads the table.
#[tokio::test(start_paused = true)]
async fn many_queries_with_a_new_name_all_find_it() {
    for (known, interval) in [(true, "0s"), (true, "1h"), (false, "0s"), (false, "1h")] {
        let what = format!("known {known}, version-check-interval {interval}");
        let (_lake, store, table) = table(None).await;
        let running = Session::new(reopen(&store));
        running.sql(&format!("SET timelake.version_check_interval = '{interval}'")).await.unwrap();
        if known {
            answer(&running, "SELECT count(low) FROM iot.r").await.unwrap();
        }
        store.set_latency(Duration::from_millis(100));
        // A load that has listed the versions before the change waits for the head.
        let mut held = (!known).then(|| store.hold(Op::Get, "timelake-head"));
        let many = async {
            if let Some(held) = &mut held {
                held.arrived().await;
            }
            change_fields(&table, |f| f[3]["name"] = json!("lower")).await;
            let queries = (0..20).map(|_| answer(&running, "SELECT count(lower) FROM iot.r"));
            let release = async {
                for _ in 0..1000 {
                    tokio::task::yield_now().await;
                }
                if let Some(held) = held {
                    held.release();
                }
            };
            tokio::join!(futures::future::join_all(queries), release).0
        };
        let (_, answers) = tokio::join!(answer(&running, "SELECT count(high) FROM iot.r"), many);
        let expected = answer(&Session::new(reopen(&store)), "SELECT count(lower) FROM iot.r").await.unwrap();
        for result in answers {
            assert_eq!(result.unwrap_or_else(|e| panic!("{what}: {e}")), expected, "{what}");
        }
    }
}

/// A process that has read a table finds a field that another program adds inside a struct, also in a list or a map.
#[tokio::test]
async fn a_running_process_finds_fields_added_inside_columns() {
    fn add_z(of: &mut Value) {
        let z = json!({"id": 50, "name": "z", "required": false, "type": "int"});
        of["fields"].as_array_mut().unwrap().push(z);
    }
    let cases: [(&str, Change); 3] = [
        ("s['z']", |f| add_z(&mut f[2]["type"])),
        ("l[1]['z']", |f| add_z(&mut f[3]["type"]["element"])),
        ("m['k']['z']", |f| add_z(&mut f[4]["type"]["value"])),
    ];
    for (field, change) in cases {
        let (lake, store) = faulty_lake();
        let table = lake.create_table("iot.r", &nested().schema(), opts()).await.unwrap();
        let (table, _) = table.append(&[nested()], no_maintenance()).await.unwrap();
        crate::flush().await;
        let running = Session::new(reopen(&store));
        running.sql("SET timelake.version_check_interval = '1h'").await.unwrap();
        let query = format!("SELECT count(*) AS n, count({field}) AS z FROM iot.r");
        assert!(running.sql(&query).await.is_err(), "{field}");
        change_fields(&table, change).await;
        assert!(running.sql(&query).await.is_ok(), "{field}");
        // The older file can't be read with a field that was added inside a map (#371).
        if !field.starts_with('m') {
            let expected = answer(&running, "SELECT 2 AS n, 0 AS z").await.unwrap();
            assert_eq!(answer(&running, &query).await.unwrap(), expected, "{field}");
        }
    }
}

/// A query with a name that no version has asks once for a newer version, and doesn't load the table again.
#[tokio::test]
async fn a_wrong_name_costs_one_check() {
    let (_lake, store, _table) = table(None).await;
    let running = Session::new(reopen(&store));
    let requests = async |interval: &str, query: &str| {
        running.sql(&format!("SET timelake.version_check_interval = '{interval}'")).await.unwrap();
        store.cut(None);
        let answered = answer(&running, query).await.is_ok();
        (answered, store.requests())
    };
    let (right, wrong) = ("SELECT max(high) FROM iot.r", "SELECT max(hihg) FROM iot.r");
    requests("0s", right).await;
    // The rest of the requests of a query that works read the data.
    let ((_, checked), (_, unchecked)) = (requests("0s", right).await, requests("1h", right).await);
    let check = checked - unchecked;
    assert!(check > 0);
    for interval in ["0s", "1h"] {
        assert_eq!(requests(interval, wrong).await, (false, check), "{interval}");
    }
}

async fn rows(ctx: &SessionContext, sql: &str) -> RecordBatch {
    let query = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let schema = Arc::new(query.schema().as_arrow().clone());
    let batches = query.collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    concat_batches(batches.first().map_or(&schema, |b| b.schema_ref()), &batches).unwrap()
}

/// Every row of `iot.r` in `lake`, by its key.
async fn all(lake: &Lake) -> RecordBatch {
    let keys = lake.table("iot.r").await.unwrap().contract().sort_columns().join(", ");
    rows(Session::new(lake.clone()).context(), &format!("SELECT * FROM iot.r ORDER BY {keys}")).await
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

/// Compares the answers from `iot.r` in `lake` with those from `expected`, its rows, where nothing is skipped. If
/// `expected` lacks some of its columns, the queries leave them out.
async fn assert_same_answers(lake: &Lake, expected: RecordBatch, strategy: &str, what: &str) {
    let table = lake.table("iot.r").await.unwrap();
    let schema = table.schema();
    let columns: Vec<_> =
        expected.schema().fields().iter().map(|f| schema.field_with_name(f.name()).unwrap()).collect();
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
    for query in queries(&columns, &keys) {
        let answer = rows(session.context(), &query.replace("$t", "iot.r")).await;
        let expected = rows(&memory, &query.replace("$t", "r")).await;
        assert_eq!(first_difference(&answer, &expected), None, "{what}, {strategy}: {query}");
    }
}

/// What another engine does to the table's columns.
type Change = fn(&mut Vec<Value>);

/// The changes, and the names of the columns with field ids 1 to 6 after each.
const CHANGES: [(&str, Change, [&str; 6]); 10] = [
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
        "insertion time renamed",
        |f| f[6]["name"] = json!("inserted"),
        ["time", "device", "slot", "low", "high", "small"],
    ),
    (
        "a key column swapped, and both widened",
        |f| {
            swap(f, 1, 2);
            (f[1]["type"], f[2]["type"]) = (json!("long"), json!("long"));
        },
        ["time", "slot", "device", "low", "high", "small"],
    ),
];

/// Rows written before a change have the new names, for a process that had the table open, with its files' footers in
/// the cache, and for a new one. So do rows written after it that replace some of them.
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
    Box::pin(assert_followed(&CHANGES[..3])).await;
}

#[tokio::test]
async fn moved_and_widened_values_are_read_by_field_id() {
    Box::pin(assert_followed(&CHANGES[3..6])).await;
}

#[tokio::test]
async fn renamed_keys_are_read_by_field_id() {
    Box::pin(assert_followed(&CHANGES[6..])).await;
}

/// `rows` without field ids, and with nulls allowed.
fn under_same_names(rows: &RecordBatch) -> RecordBatch {
    let fields: Vec<_> =
        rows.schema().fields().iter().map(|f| Field::new(f.name(), f.data_type().clone(), true)).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), rows.columns().to_vec()).unwrap()
}

/// The Parquet file without field ids, as engines write that don't know Iceberg.
fn without_ids(file: &Bytes) -> Bytes {
    with_fields(file, plain)
}

/// The Parquet file with field ids for its columns only, as from DuckDB's `COPY` with `FIELD_IDS {time: 1, s: 3}`.
fn without_ids_inside(file: &Bytes) -> Bytes {
    with_fields(file, |f| plain(f).with_metadata(f.metadata().clone()))
}

/// `field` without field ids, also in the structs inside it.
fn plain(field: &Field) -> Field {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(|f| plain(f)).collect()),
        DataType::List(element) => DataType::List(Arc::new(plain(element))),
        other => other.clone(),
    };
    Field::new(field.name(), data_type, field.is_nullable())
}

/// The Parquet file with other fields, whose values are the same.
fn with_fields(file: &Bytes, field: fn(&Field) -> Field) -> Bytes {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap().build().unwrap();
    let schema = Arc::new(Schema::new(reader.schema().fields().iter().map(|f| field(f)).collect::<Vec<_>>()));
    let mut writer = ArrowWriter::try_new(vec![], schema.clone(), None).unwrap();
    for batch in reader {
        let batch = batch.unwrap();
        let columns = batch.columns().iter().zip(schema.fields()).map(|(c, f)| cast(c, f.data_type()).unwrap());
        writer.write(&RecordBatch::try_new(schema.clone(), columns.collect()).unwrap()).unwrap();
    }
    writer.into_inner().unwrap().into()
}

/// The Parquet file with its times in milliseconds, as other engines may keep them.
fn in_millis(file: &Bytes) -> Bytes {
    in_unit(file, TimeUnit::Millisecond)
}

/// The Parquet file with its times in nanoseconds, each 999 later than Timelake wrote it.
fn in_nanos(file: &Bytes) -> Bytes {
    in_unit(file, TimeUnit::Nanosecond)
}

fn in_unit(file: &Bytes, unit: TimeUnit) -> Bytes {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap().build().unwrap();
    let written = reader.schema();
    let fields = written.fields().iter().map(|field| match field.data_type() {
        DataType::Timestamp(_, zone) => field.as_ref().clone().with_data_type(DataType::Timestamp(unit, zone.clone())),
        _ => field.as_ref().clone(),
    });
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let column = |(column, field): (&ArrayRef, &Arc<Field>)| -> ArrayRef {
        let column = cast(column, field.data_type()).unwrap();
        match column.as_primitive_opt::<TimestampNanosecondType>() {
            Some(times) => {
                let later = times.unary::<_, TimestampNanosecondType>(|t| t + 999);
                Arc::new(later.with_data_type(field.data_type().clone()))
            }
            None => column,
        }
    };
    let mut writer = ArrowWriter::try_new(vec![], schema.clone(), None).unwrap();
    for batch in reader {
        let columns = batch.unwrap().columns().iter().zip(schema.fields()).map(column).collect();
        writer.write(&RecordBatch::try_new(schema.clone(), columns).unwrap()).unwrap();
    }
    writer.into_inner().unwrap().into()
}

/// The table's columns that a file without field ids can't tell after a change of [`CHANGES`]: their names have meant
/// other columns.
fn unclear(change: &str) -> &'static [&'static str] {
    match change {
        "swapped" => &["low", "high"],
        "dropped, and another column added with the name" => &["low"],
        "swapped, and one of them widened" => &["high", "small"],
        "renamed in a circle" => &["low", "high", "small"],
        change if change.starts_with("a key column swapped") => &["device", "slot"],
        _ => &[],
    }
}

/// A file without field ids has the columns that its names have meant. A query that uses one whose name has meant two
/// is refused, unless the manifest rules the file out: its bounds have field ids.
#[tokio::test]
async fn files_without_field_ids_are_read_by_names_with_one_meaning() {
    for (what, change, _) in CHANGES {
        let (lake, store, table) = table(Some(without_ids)).await;
        let before = all(&lake).await;
        change_fields(&table, change).await;
        let lake = reopen(&store);
        let changed = lake.table("iot.r").await.unwrap();
        let unclear = unclear(what);
        let session = Session::new(lake.clone());
        let error = async |sql: &str| {
            let answer = async { session.sql(sql).await?.collect().await.map_err(crate::Error::from) };
            answer.await.expect_err(sql).to_string()
        };
        for column in unclear {
            // A query also uses the key columns, so where those are unclear, the error can name either.
            let named = if unclear.contains(&"device") { String::new() } else { format!("{column:?}") };
            let expected = format!("doesn't tell which of its columns is {named}");
            for sql in [
                format!("SELECT {column} FROM iot.r"),
                format!("SELECT max({column}) FROM iot.r"),
                format!("SELECT count(*) FROM iot.r WHERE {column} <> 3.25"),
            ] {
                let error = error(&sql).await;
                assert!(error.contains(&expected) && error.contains("schema.name-mapping.default"), "{sql}: {error}");
            }
        }
        // Without its key, the readings that replace others can't be told.
        if unclear.contains(&"device") {
            assert!(error("SELECT low FROM iot.r").await.contains("doesn't tell which"));
            continue;
        }
        for column in unclear {
            let sql = format!("SELECT {column} FROM iot.r WHERE {column} = 9000");
            let schema = changed.schema();
            let now = schema.field_with_name(column).unwrap();
            let id: usize = now.metadata()["PARQUET:field_id"].parse().unwrap();
            // The manifest has no bounds of a column that was added later, and none of the type that it was widened to.
            if before.columns().get(id - 1).is_some_and(|then| then.data_type() == now.data_type()) {
                assert_eq!(rows(session.context(), &sql).await.num_rows(), 0, "{what}: {column}");
            } else {
                assert!(error(&sql).await.contains("doesn't tell which"), "{what}: {column}");
            }
        }
        let known = under(&changed.schema(), &before);
        let is_known = |i: &usize| !unclear.contains(&known.schema().field(*i).name().as_str());
        let known = known.project(&(0..known.num_columns()).filter(is_known).collect::<Vec<_>>()).unwrap();
        assert_same_answers(&lake, known, "keys-first", what).await;
    }
}

/// So do the names inside structs and lists, whether the columns have field ids or not. A column in which one has meant
/// two fields is refused, unless the name mapping tells.
#[tokio::test]
async fn structs_without_field_ids_are_read_by_names_with_one_meaning() {
    // The names after each change of the fields `x` and `y` in the struct `s`, and in the list `l`.
    let changes: [(&str, Change, Option<[&str; 4]>); 4] = [
        (
            "another column",
            |f| f.push(json!({"id": 99, "name": "note", "required": false, "type": "string"})),
            Some(["x", "y", "x", "y"]),
        ),
        (
            "a new name and a new field",
            |f| {
                let inside = f[2]["type"]["fields"].as_array_mut().unwrap();
                inside[0]["name"] = json!("low");
                inside.push(json!({"id": 100, "name": "z", "required": false, "type": "double"}));
            },
            Some(["low", "y", "x", "y"]),
        ),
        (
            "a new name in a list",
            |f| f[3]["type"]["element"]["fields"][1]["name"] = json!("high"),
            Some(["low", "y", "x", "high"]),
        ),
        ("swapped", |f| swap(f[2]["type"]["fields"].as_array_mut().unwrap(), 0, 1), None),
    ];
    let readings = structs();
    for rewrite in [without_ids_inside, without_ids] {
        let (lake, store) = faulty_lake();
        let table = lake.create_table("iot.r", &readings.schema(), opts()).await.unwrap();
        append_rewritten(&table, Some(i32::try_from(T0 / DAY).unwrap()), readings.clone(), rewrite).await;
        assert_structs(&store, "never changed", ["x", "y", "x", "y"]).await;
        for (what, change, names) in changes {
            change_fields(&reopen(&store).table("iot.r").await.unwrap(), change).await;
            if let Some(names) = names {
                assert_structs(&store, what, names).await;
                continue;
            }
            let session = Session::new(reopen(&store));
            let answer =
                async { session.sql("SELECT s FROM iot.r").await?.collect().await.map_err(crate::Error::from) };
            let error = answer.await.expect_err(what).to_string();
            assert!(error.contains("which of its columns is \"s\""), "{what}: {error}");
        }
        change_metadata(&reopen(&store).table("iot.r").await.unwrap(), |metadata| {
            let id = |field: &Value| field["id"].clone();
            let s = &metadata["schemas"][0]["fields"][2];
            let inside = ["x", "y"].iter().zip(s["type"]["fields"].as_array().unwrap());
            let inside: Vec<_> = inside.map(|(name, f)| json!({"field-id": id(f), "names": [name]})).collect();
            let mapping = json!([{"field-id": id(s), "names": ["s"], "fields": inside}]);
            metadata["properties"]["schema.name-mapping.default"] = json!(mapping.to_string());
        })
        .await;
        assert_structs(&store, "mapped", ["y", "low", "x", "high"]).await;
    }
}

/// The name mapping gives a field inside a struct two names. By the older one it was null, without an error.
#[tokio::test]
async fn a_field_is_found_by_every_name_in_the_name_mapping() {
    fn older(field: &Field) -> Field {
        let DataType::Struct(inside) = field.data_type() else { return field.clone() };
        let inside = inside
            .iter()
            .map(|f| if f.name() == "x" { f.as_ref().clone().with_name("old_x") } else { f.as_ref().clone() });
        field.clone().with_data_type(DataType::Struct(inside.collect()))
    }
    let readings = structs();
    let rewrites: [fn(&Bytes) -> Bytes; 2] =
        [|file| with_fields(&without_ids_inside(file), older), |file| with_fields(&without_ids(file), older)];
    for rewrite in rewrites {
        let (lake, store) = faulty_lake();
        let table = lake.create_table("iot.r", &readings.schema(), opts()).await.unwrap();
        append_rewritten(&table, Some(i32::try_from(T0 / DAY).unwrap()), readings.clone(), rewrite).await;
        change_metadata(&reopen(&store).table("iot.r").await.unwrap(), |metadata| {
            let s = &metadata["schemas"][0]["fields"][2];
            let x = json!({"field-id": s["type"]["fields"][0]["id"], "names": ["x", "old_x"]});
            let mapping = json!([{"field-id": s["id"], "names": ["s"], "fields": [x]}]);
            metadata["properties"]["schema.name-mapping.default"] = json!(mapping.to_string());
        })
        .await;
        assert_structs(&store, "by its older name", ["x", "y", "x", "y"]).await;
    }
}

/// Two readings with a struct of `x` (1 and 2) and `y` (3 and 4), and the same struct in a list.
fn structs() -> RecordBatch {
    let field = |name: &str, from| {
        let numbers: ArrayRef = Arc::new(Float64Array::from(vec![from, from + 1.0]));
        (Arc::new(Field::new(name, DataType::Float64, true)), numbers)
    };
    let s: ArrayRef = Arc::new(StructArray::from(vec![field("x", 1.0), field("y", 3.0)]));
    let element = Arc::new(Field::new("element", s.data_type().clone(), true));
    let l = ListArray::new(element, OffsetBuffer::from_lengths([1, 1]), s.clone(), None);
    let time = TimestampMicrosecondArray::from(vec![T0, T0 + 60_000_000]).with_timezone("UTC");
    let columns: [(&str, ArrayRef); 4] =
        [("time", Arc::new(time)), ("device", Arc::new(Int32Array::from(vec![1, 1]))), ("s", s), ("l", Arc::new(l))];
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Queries of `iot.r` have the values of [`structs`] under these names.
async fn assert_structs(store: &Arc<FaultyStore>, what: &str, [x, y, in_list_x, in_list_y]: [&str; 4]) {
    let session = Session::new(reopen(store));
    let sql =
        format!("SELECT s['{x}'], s['{y}'], l[1]['{in_list_x}'], l[1]['{in_list_y}'], * FROM iot.r ORDER BY time");
    let read = rows(session.context(), &sql).await;
    for (column, from) in [(0, 1.0), (1, 3.0), (2, 1.0), (3, 3.0)] {
        let values = Float64Array::from(vec![from, from + 1.0]);
        assert_eq!(read.column(column).as_ref(), &values, "{what}: {}", read.schema().field(column).name());
    }
}

/// Whatever unit a file has its times in, a query gives and compares them in the table's, without the digits that it
/// can't hold.
#[tokio::test]
async fn times_in_other_units_are_read_in_the_tables() {
    let (lake, _, _) = table(Some(Bytes::clone)).await;
    let expected = under_same_names(&all(&lake).await);
    for (unit, rewrite) in [("milliseconds", in_millis as fn(&Bytes) -> Bytes), ("nanoseconds", in_nanos)] {
        let (lake, store, _) = table(Some(rewrite)).await;
        assert_same_answers(&lake, expected.clone(), "merge", unit).await;
        assert_same_answers(&reopen(&store), expected.clone(), "keys-first", unit).await;
    }
}

/// Iceberg's name mapping, a table property, says which columns the names in files without field ids are.
#[tokio::test]
async fn a_name_mapping_settles_what_names_mean() {
    let (lake, store, table) = table(Some(without_ids)).await;
    let before = all(&lake).await;
    change_fields(&table, |fields| swap(fields, 3, 4)).await;
    let changed = reopen(&store).table("iot.r").await.unwrap();
    change_metadata(&changed, |metadata| {
        let mapping: Vec<_> = (1..).zip(NAMES).map(|(id, name)| json!({"field-id": id, "names": [name]})).collect();
        let ingested = json!({"field-id": 7, "names": ["_ingest_ts"]});
        let mapping = json!([mapping, vec![ingested]].concat()).to_string();
        metadata["properties"]["schema.name-mapping.default"] = json!(mapping);
    })
    .await;
    for (lake, strategy) in [(lake, "merge"), (reopen(&store), "keys-first")] {
        let mapped = lake.table("iot.r").await.unwrap();
        assert_same_answers(&lake, under(&mapped.schema(), &before), strategy, "mapped").await;
    }
}

/// A query of the version before a change has the names of then, also after one of the newer version, which finds the
/// files' footers in the cache, and leaves its own there.
#[tokio::test]
async fn an_older_version_keeps_its_names() {
    for (what, change, _) in CHANGES {
        let (lake, _, table) = table(None).await;
        let before = all(&lake).await;
        let memory = SessionContext::new();
        memory.register_batch("r", before.clone()).unwrap();
        let session = Session::new(lake.clone());
        let filtered = "SELECT * FROM $t WHERE low BETWEEN 201 AND 303 ORDER BY device, time";
        let older = session.sql(&filtered.replace("$t", "iot.r")).await.unwrap();

        change_fields(&table, change).await;
        let changed = lake.table("iot.r").await.unwrap();
        assert_eq!(first_difference(&all(&lake).await, &under(&changed.schema(), &before)), None, "{what}");
        let answer = older.collect().await.unwrap();
        let answer = concat_batches(answer[0].schema_ref(), &answer).unwrap();
        assert_eq!(answer.num_rows(), 230 + 31, "{what}");
        let expected = rows(&memory, &filtered.replace("$t", "r")).await;
        assert_eq!(first_difference(&answer, &expected), None, "{what}");
    }
}

/// After a rename, a filter skips the files, row groups, and pages that it skipped before.
#[tokio::test]
async fn a_renamed_column_still_skips() {
    let (lake, store, table) = table(None).await;
    let scan = async |lake: &Lake, device: &str, value: &str| {
        lake.table("iot.r").await.unwrap();
        let sql = format!("SELECT max(slot) FROM iot.r WHERE {device} = 1 AND {value} BETWEEN 1201 AND 1202");
        Session::new(lake.clone()).sql_with_stats(&sql).await.unwrap().stats.scan
    };
    let before = scan(&reopen(&store), "device", "high").await;
    assert_eq!((before.files_opened, before.row_groups_read, before.row_groups_pruned_statistics), (1, 1, 2));
    change_fields(&table, |fields| {
        swap(fields, 3, 4);
        fields[1]["name"] = json!("unit");
    })
    .await;
    for lake in [lake, reopen(&store)] {
        assert_eq!(scan(&lake, "unit", "low").await, before);
    }
}

/// `rollback` keeps the columns of today. The rows are those from before the change.
#[tokio::test]
async fn a_snapshot_from_before_a_change_has_the_names_of_today() {
    let (lake, store, table) = table(None).await;
    let before = all(&lake).await;
    let snapshot = table.metadata().current_snapshot_id().unwrap();
    change_fields(&table, |fields| swap(fields, 3, 4)).await;
    let changed = lake.table("iot.r").await.unwrap();
    let names = ["time", "device", "slot", "high", "low", "small"];
    let appended = changed.append(&[readings(1, 400.0, names)], no_maintenance()).await.unwrap().0;
    appended.rollback(snapshot).await.unwrap();
    for lake in [lake, reopen(&store)] {
        assert_same_answers(&lake, under(&changed.schema(), &before), "merge", "rolled back").await;
    }
}

/// Two rows with a struct, `limits`, whose fields are `from` and `until`.
fn limits() -> RecordBatch {
    let fields = ["from", "until"].map(|name| Field::new(name, DataType::Int32, true));
    let values = [1, 2].map(|v| Arc::new(Int32Array::from(vec![v, 10 * v])) as ArrayRef);
    let limits: ArrayRef = Arc::new(StructArray::new(fields.to_vec().into(), values.to_vec(), None));
    let time = TimestampMicrosecondArray::from(vec![T0, T0 + 1]).with_timezone("UTC");
    let columns: [(&str, ArrayRef); 3] =
        [("time", Arc::new(time)), ("device", Arc::new(Int32Array::from(vec![1, 2]))), ("limits", limits)];
    RecordBatch::try_from_iter(columns).unwrap()
}

/// The table's name mapping swaps the fields inside a struct, and a file has no field ids. Filters follow it, too.
#[tokio::test]
async fn a_mapping_with_other_names_inside_a_struct_is_followed() {
    let (lake, store) = faulty_lake();
    let table = lake.create_table("iot.r", &limits().schema(), opts()).await.unwrap();
    let without_ids: fn(&Bytes) -> Bytes = |_| {
        let ingested: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![T0; 2]).with_timezone("UTC"));
        let columns = ["time", "device", "limits"].into_iter().zip(limits().columns().to_vec());
        let rows = RecordBatch::try_from_iter(columns.chain([("_ingest_ts", ingested)])).unwrap();
        let mut writer = ArrowWriter::try_new(vec![], rows.schema(), None).unwrap();
        writer.write(&rows).unwrap();
        writer.into_inner().unwrap().into()
    };
    let day = i32::try_from(T0 / DAY).unwrap();
    let table = append_rewritten(&table, Some(day), limits(), without_ids).await;
    change_metadata(&table, |metadata| {
        let id = |field: &Value| field["id"].clone();
        let fields = metadata["schemas"][0]["fields"].as_array().unwrap();
        let inner = fields[2]["type"]["fields"].as_array().unwrap();
        let named = |field: &Value| json!({"field-id": id(field), "names": [field["name"]]});
        let mut mapping: Vec<_> = fields.iter().map(named).collect();
        mapping[2]["fields"] = json!([
            {"field-id": id(&inner[0]), "names": [inner[1]["name"]]},
            {"field-id": id(&inner[1]), "names": [inner[0]["name"]]},
        ]);
        metadata["properties"]["schema.name-mapping.default"] = json!(json!(mapping).to_string());
    })
    .await;
    let session = Session::new(reopen(&store));
    let sql = "SELECT limits['from'], limits['until'] FROM iot.r ORDER BY time";
    let answer = rows(session.context(), sql).await;
    for (column, expected) in [(0, [2, 20]), (1, [1, 10])] {
        assert_eq!(answer.column(column).as_primitive::<Int32Type>().values(), &expected);
    }
    for (value, devices) in [(1, 0), (2, 1)] {
        let sql = format!("SELECT count(*) FROM iot.r WHERE limits['from'] = {value}");
        let answer = rows(session.context(), &sql).await;
        assert_eq!(answer.column(0).as_primitive::<Int64Type>().value(0), devices, "{value}");
    }
}

/// Fields inside a struct have field ids of their own.
#[tokio::test]
async fn renamed_fields_in_a_struct_are_read_by_field_id() {
    let (lake, store) = faulty_lake();
    let batch = limits();
    let table = lake.create_table("iot.r", &batch.schema(), opts()).await.unwrap();
    let (table, _) = table.append(&[batch], no_maintenance()).await.unwrap();
    crate::flush().await;
    all(&lake).await;
    change_fields(&table, |fields| {
        let limits = fields[2]["type"]["fields"].as_array_mut().unwrap();
        swap(limits, 0, 1);
    })
    .await;
    for lake in [lake, reopen(&store)] {
        lake.table("iot.r").await.unwrap();
        let sql =
            "SELECT limits['from'] AS a, limits['until'] AS b FROM iot.r WHERE limits['from'] > 1 ORDER BY device";
        let answer = rows(Session::new(lake).context(), sql).await;
        let expected: [ArrayRef; 2] = [vec![2, 20], vec![1, 10]].map(|v| Arc::new(Int32Array::from(v)) as ArrayRef);
        assert_eq!(answer.columns(), expected);
    }
}

fn numbers(values: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

/// Structs with these fields.
fn struct_of(fields: &[(&str, ArrayRef)]) -> ArrayRef {
    let field = |(name, values): &(&str, ArrayRef)| {
        (Arc::new(Field::new(*name, values.data_type().clone(), true)), values.clone())
    };
    Arc::new(StructArray::from(fields.iter().map(field).collect::<Vec<_>>()))
}

/// Lists of one element each.
fn list_of(elements: &ArrayRef) -> ArrayRef {
    let element = Arc::new(Field::new("item", elements.data_type().clone(), true));
    let one_each = OffsetBuffer::from_repeated_length(1, elements.len());
    Arc::new(ListArray::new(element, one_each, elements.clone(), None))
}

/// Maps with one entry each, whose key is `k`.
fn map_of(values: &ArrayRef) -> ArrayRef {
    let both = [Field::new("key", DataType::Utf8, false), Field::new("value", values.data_type().clone(), true)];
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["k"; values.len()]));
    let entries = StructArray::new(both.into_iter().collect(), vec![keys, values.clone()], None);
    let entry = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    Arc::new(MapArray::new(entry, OffsetBuffer::from_repeated_length(1, values.len()), entries, None, false))
}

/// A row for each device, counting from 1, all with the same time.
fn devices(time: i64, count: i32, columns: &[(&str, ArrayRef)]) -> RecordBatch {
    let times = TimestampMicrosecondArray::from_iter_values((0..count).map(|_| time)).with_timezone("UTC");
    let keys: [(&str, ArrayRef); 2] =
        [("time", Arc::new(times)), ("device", Arc::new(Int32Array::from_iter_values(1..=count)))];
    let columns = keys.into_iter().chain(columns.iter().cloned());
    RecordBatch::try_from_iter_with_nullable(columns.map(|(name, column)| (name, column, true))).unwrap()
}

/// Two rows for each time, whose columns hold a struct with `fields` in every way that a file can: in a map (`m`), a
/// list (`l`), a large list (`g`), a list of a fixed size (`f`), and a map in a struct (`s`).
fn holders(time: i64, fields: &[(&str, [Option<i32>; 2])]) -> RecordBatch {
    let one = struct_of(&fields.iter().map(|(name, v)| (*name, numbers(v))).collect::<Vec<_>>());
    let (map, list) = (map_of(&one), list_of(&one));
    let s = struct_of(&[("n", numbers(&[Some(1), Some(2)])), ("m", map.clone())]);
    devices(time, 2, &[("m", map), ("l", list.clone()), ("g", list.clone()), ("f", list), ("s", s)])
}

/// The fields of the structs in the columns of [`holders`].
fn held(columns: &mut [Value]) -> impl Iterator<Item = &mut Vec<Value>> {
    fn fields(holder: &mut Value) -> &mut Vec<Value> {
        let inside = match holder["type"].as_str().unwrap() {
            "map" => &mut holder["value"],
            "list" => &mut holder["element"],
            _ => return fields(&mut holder["fields"][1]["type"]),
        };
        inside["fields"].as_array_mut().unwrap()
    }
    columns[2..7].iter_mut().map(|column| fields(&mut column["type"]))
}

/// The file with `g` as a large list and `f` as a list of a fixed size, as other engines may write them.
fn other_lists(file: &Bytes) -> Bytes {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap().build().unwrap();
    let written = reader.schema();
    let fields = written.fields().iter().map(|field| {
        let DataType::List(element) = field.data_type() else { return field.as_ref().clone() };
        let other = match field.name().as_str() {
            "g" => DataType::LargeList(element.clone()),
            "f" => DataType::FixedSizeList(element.clone(), 1),
            _ => return field.as_ref().clone(),
        };
        field.as_ref().clone().with_data_type(other)
    });
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let mut writer = ArrowWriter::try_new(vec![], schema.clone(), None).unwrap();
    for batch in reader {
        let batch = batch.unwrap();
        let columns = batch.columns().iter().zip(schema.fields()).map(|(c, f)| cast(c, f.data_type()).unwrap());
        writer.write(&RecordBatch::try_new(schema.clone(), columns.collect()).unwrap()).unwrap();
    }
    writer.into_inner().unwrap().into()
}

/// The answer to `query`, or its error, as text without the titles: a computed column has the table in its name.
async fn printed(context: &SessionContext, query: &str) -> String {
    let answer = async { context.sql(query).await?.collect().await };
    let batches = match answer.await {
        Ok(batches) => batches,
        Err(e) => return format!("error: {e}"),
    };
    let untitled = batches.iter().filter(|batch| batch.num_rows() > 0).map(|batch| {
        let columns = batch.columns().iter().zip(1..).map(|(c, i)| (format!("column {i}"), c.clone(), true));
        RecordBatch::try_from_iter_with_nullable(columns).unwrap()
    });
    pretty_format_batches(&untitled.collect::<Vec<_>>()).unwrap().to_string()
}

/// [`printed`] for a column of these numbers.
fn printed_numbers(values: &[i32]) -> String {
    let column: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
    pretty_format_batches(&[RecordBatch::try_from_iter([("column 1", column)]).unwrap()]).unwrap().to_string()
}

/// Compares queries of whole columns, of fields inside them, and with conditions on both, with those of `expected`.
async fn assert_same_fields(lake: &Lake, expected: &[RecordBatch], names: &[&str], what: &str) {
    let expected = expected.iter().map(under_same_names).collect::<Vec<_>>();
    let memory = SessionContext::new();
    memory.register_batch("r", concat_batches(expected[0].schema_ref(), &expected).unwrap()).unwrap();
    let mut queries = vec!["SELECT m, l, g, f, s FROM $t".into(), "SELECT s['n'], s['m'] FROM $t".into()];
    for condition in ["s['n'] = 2", "s['n'] > 5", "m IS NOT NULL", "l IS NULL", "s['m'] IS NOT NULL"] {
        queries.push(format!("SELECT device, m, s FROM $t WHERE {condition}"));
    }
    for name in names {
        for of in ["m['k']", "l[1]", "g[1]", "f[1]", "s['m']['k']"] {
            queries.push(format!("SELECT {of}['{name}'] FROM $t"));
            queries.push(format!("SELECT device, m, g FROM $t WHERE {of}['{name}'] >= 20"));
            queries.push(format!("SELECT device, f, s FROM $t WHERE {of}['{name}'] IS NULL"));
        }
    }
    for query in &mut queries {
        query.push_str(" ORDER BY time, device");
    }
    queries.extend(
        names.iter().map(|name| format!("SELECT s FROM $t ORDER BY s['m']['k']['{name}'], time, device LIMIT 1")),
    );
    let mut wrong = vec![];
    for pushdown in [false, true] {
        let session = Session::new(lake.clone());
        session.sql(&format!("SET timelake.filter_pushdown = {pushdown}")).await.unwrap();
        for query in &queries {
            let answer = printed(session.context(), &query.replace("$t", "iot.r")).await;
            let expected = printed(&memory, &query.replace("$t", "r")).await;
            if answer != expected {
                wrong.push(format!("{query}, pushdown {pushdown}\n{answer}\ninstead of\n{expected}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{what}, {} answers:\n{}", wrong.len(), wrong.join("\n"));
}

/// Another program drops the second of the fields inside maps and lists, adds another, or both. In files from before,
/// each field keeps its own values.
async fn change_fields_inside(what: &str, dropped: bool, added: bool) {
    let (x, y, z) = ([Some(1), Some(20)], [Some(30), None], [Some(5), Some(60)]);
    let (lake, store) = faulty_lake();
    let written = holders(T0, &[("x", x), ("y", y)]);
    let table = lake.create_table("iot.r", &written.schema(), opts()).await.unwrap();
    let day = i32::try_from(T0 / DAY).unwrap();
    let table = append_rewritten(&table, Some(day), written.clone(), other_lists).await;
    crate::flush().await;
    assert_same_fields(&lake, &[written], &["x", "y"], "before").await;

    change_fields(&table, |columns| {
        for (id, fields) in held(columns).enumerate() {
            if dropped {
                fields.remove(1);
            }
            if added {
                fields.push(json!({"id": 80 + id, "name": "z", "required": false, "type": "int"}));
            }
        }
    })
    .await;
    let mut kept = vec![("x", x)];
    kept.extend((!dropped).then_some(("y", y)));
    let with = |z| kept.iter().copied().chain(added.then_some(("z", z))).collect::<Vec<_>>();
    let older = holders(T0, &with([None, None]));
    let names: Vec<&str> = with(z).into_iter().map(|(name, _)| name).collect();
    let lake = reopen(&store);
    assert_same_fields(&lake, std::slice::from_ref(&older), &names, what).await;

    let newer = holders(T0 + 1, &with(z));
    lake.table("iot.r").await.unwrap().append(std::slice::from_ref(&newer), no_maintenance()).await.unwrap();
    crate::flush().await;
    assert_same_fields(&reopen(&store), &[older, newer], &names, &format!("{what}, with a newer file")).await;
}

#[tokio::test]
async fn a_new_field_inside_maps_and_lists_does_not_get_the_values_of_a_dropped_one() {
    change_fields_inside("one dropped, another added", true, true).await;
}

#[tokio::test]
async fn a_new_field_inside_maps_and_lists_is_null_in_older_files() {
    change_fields_inside("one added", false, true).await;
}

#[tokio::test]
async fn a_field_dropped_inside_maps_and_lists_is_left_out() {
    change_fields_inside("one dropped", true, false).await;
}

/// The file of another program, without field ids: [`holders`] with these fields.
fn foreign(fields: &[(&str, [Option<i32>; 2])]) -> Bytes {
    let rows = holders(T0, fields);
    let ingested: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![T0; 2]).with_timezone("UTC"));
    let mut fields = rows.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("_ingest_ts", ingested.data_type().clone(), true)));
    let columns = rows.columns().iter().cloned().chain([ingested]).collect();
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let mut writer = ArrowWriter::try_new(vec![], rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    other_lists(&writer.into_inner().unwrap().into())
}

/// The file with the field ids of a table of [`holders`] for its columns, and none inside them.
fn with_column_ids(file: &Bytes) -> Bytes {
    with_fields(file, |field| {
        let columns = ["time", "device", "m", "l", "g", "f", "s", "_ingest_ts"];
        let id = 1 + columns.iter().position(|name| name == field.name()).unwrap();
        field.clone().with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())].into())
    })
}

/// In a table that never changed, a file without field ids, or without any inside its columns, has fields there that
/// the table doesn't know, in the place of some or all of its own.
#[tokio::test]
async fn a_field_that_the_table_does_not_have_is_left_out() {
    const X: [Option<i32>; 2] = [Some(1), Some(20)];
    const OTHER: [Option<i32>; 2] = [Some(7), Some(8)];
    let written = holders(T0, &[("x", X), ("y", [Some(30), None])]);
    let one: fn(&Bytes) -> Bytes = |_| foreign(&[("x", X), ("other", OTHER)]);
    let all: fn(&Bytes) -> Bytes = |_| foreign(&[("one", X), ("other", OTHER)]);
    let one_with_ids: fn(&Bytes) -> Bytes = |_| with_column_ids(&foreign(&[("x", X), ("other", OTHER)]));
    let all_with_ids: fn(&Bytes) -> Bytes = |_| with_column_ids(&foreign(&[("one", X), ("other", OTHER)]));
    let files = [
        ("one other field", one, X),
        ("only other fields", all, [None, None]),
        ("one, and ids for the columns", one_with_ids, X),
        ("all, and ids for the columns", all_with_ids, [None, None]),
    ];
    for (what, file, x) in files {
        let (lake, store) = faulty_lake();
        let table = lake.create_table("iot.r", &written.schema(), opts()).await.unwrap();
        append_rewritten(&table, Some(i32::try_from(T0 / DAY).unwrap()), written.clone(), file).await;
        crate::flush().await;
        let expected = holders(T0, &[("x", x), ("y", [None, None])]);
        assert_same_fields(&reopen(&store), &[expected], &["x", "y"], what).await;
    }
}

/// A field `z` for every struct in the type of a column, and `long` for `int`, so that older files have to be cast.
fn widen(data_type: &mut Value, id: &mut i32) {
    if data_type == "int" {
        *data_type = json!("long");
        return;
    }
    match data_type["type"].as_str() {
        Some("struct") => {
            let fields = data_type["fields"].as_array_mut().unwrap();
            for field in fields.iter_mut() {
                widen(&mut field["type"], id);
            }
            *id += 1;
            fields.push(json!({"id": *id, "name": "z", "required": false, "type": "int"}));
        }
        Some("list") => widen(&mut data_type["element"], id),
        Some("map") => widen(&mut data_type["value"], id),
        _ => {}
    }
}

/// What `iot.r` has in each path of [`PATHS`], by device.
const HELD: [Option<i32>; 6] = [Some(1), Some(20), None, Some(30), Some(5), Some(40)];

/// Paths into nested columns, and whether a scan can filter rows by them while decoding: by fields of structs only.
const PATHS: [(&str, bool); 13] = [
    ("m['k']", false),
    ("ms['k']['x']", false),
    ("l[1]['x']", false),
    ("s['n']", true),
    ("s['t']['x']", true),
    ("sl['n']", true),
    ("sl['l'][1]", false),
    ("sl['ls'][1]['x']", false),
    ("sl['lm'][1]['k']", false),
    ("sm['n']", true),
    ("sm['m']['k']", false),
    ("sm['ms']['k']['x']", false),
    ("sm['t']['m']['k']", false),
];

/// What a session gets wrong about [`PATHS`] in `iot.r`, which has each row `copies` times. `while_decoding`: whether
/// its scans filter rows by fields of structs, `None` for scans that remove duplicates and decide that themselves.
async fn wrong_answers(session: &Session, copies: usize, while_decoding: Option<bool>) -> Vec<String> {
    let mut wrong = vec![];
    let held = numbers(&HELD.iter().flat_map(|&v| std::iter::repeat_n(v, copies)).collect::<Vec<_>>());
    for (path, is_field) in PATHS {
        for (rest, devices) in [
            (format!("WHERE {path} >= 20 ORDER BY device"), vec![2, 4, 6]),
            (format!("WHERE {path} IS NULL ORDER BY device"), vec![3]),
            (format!("WHERE {path} >= 20 OR device = 1 ORDER BY device"), vec![1, 2, 4, 6]),
            (format!("WHERE {path} >= 20 AND device < 5 ORDER BY device"), vec![2, 4]),
            (format!("ORDER BY {path} DESC NULLS LAST LIMIT {}", 2 * copies), vec![6, 4]),
        ] {
            let expected: Vec<i32> = devices.into_iter().flat_map(|d| std::iter::repeat_n(d, copies)).collect();
            let answer = printed(session.context(), &format!("SELECT device FROM iot.r {rest}")).await;
            if answer != printed_numbers(&expected) {
                wrong.push(format!("{rest}\n{answer}\ninstead of {expected:?}"));
            }
        }

        let query = session.sql(&format!("SELECT {path}, device FROM iot.r ORDER BY device")).await.unwrap();
        let name = query.schema().field(0).name().clone();
        match query.collect().await {
            Ok(rows) => {
                let rows = concat_batches(rows[0].schema_ref(), &rows).unwrap();
                assert_eq!(rows.schema().field(0).name(), &name);
                let values = cast(rows.column(0), &DataType::Int32).unwrap();
                if *values != *held {
                    wrong.push(format!("{path} is {values:?}"));
                }
            }
            Err(e) => wrong.push(format!("{path}: {e}")),
        }

        // The plan that runs, after all of DataFusion's rules.
        let sql = format!("SELECT {path} FROM iot.r WHERE {path} >= 20 ORDER BY {path}");
        let plan = session.sql(&sql).await.unwrap().create_physical_plan().await.unwrap();
        let plan = displayable(plan.as_ref()).indent(true).to_string();
        let filters_after = plan.contains("FilterExec");
        if [", m, k", ", ms, k"].iter().any(|one_access| plan.contains(one_access))
            || while_decoding.map_or(!is_field && !filters_after, |early| filters_after == (is_field && early))
        {
            wrong.push(format!("{path} has the plan\n{plan}"));
        }
    }
    wrong
}

/// What nested columns hold is read, and conditions on it keep the right rows, applied while decoding or after it: in a
/// file with the table's fields, in one that is cast to them, and in both together (#377).
#[tokio::test]
async fn what_nested_columns_hold_is_read_and_filtered() {
    let int = numbers(&HELD);
    let (n, one) = (("n", int.clone()), struct_of(&[("x", int.clone())]));
    let (m, ms, ls) = (map_of(&int), map_of(&one), list_of(&one));
    let s = struct_of(&[n.clone(), ("t", one)]);
    let sl = struct_of(&[n.clone(), ("l", list_of(&int)), ("ls", ls.clone()), ("lm", list_of(&m))]);
    let sm = struct_of(&[n, ("m", m.clone()), ("ms", ms.clone()), ("t", struct_of(&[("m", m.clone())]))]);
    let written = devices(T0, 6, &[("m", m), ("ms", ms), ("l", ls), ("s", s), ("sl", sl), ("sm", sm)]);
    let (lake, store) = faulty_lake();
    let table = lake.create_table("iot.r", &written.schema(), opts()).await.unwrap();
    let table = table.append(&[written], no_maintenance()).await.unwrap().0;
    crate::flush().await;

    let mut wrong = vec![];
    let mut check = async |file: &str, copies: usize, dedup: Option<&str>| {
        // DataFusion's own setting lets a scan filter rows while decoding, too.
        for (pushdown, datafusions) in [(false, false), (true, false), (false, true), (true, true)] {
            let session = Session::new(reopen(&store));
            let mut settings = vec![
                format!("timelake.filter_pushdown = {pushdown}"),
                format!("datafusion.execution.parquet.pushdown_filters = {datafusions}"),
                format!("timelake.read_dedup = {}", dedup.is_some()),
            ];
            settings.extend(dedup.map(|strategy| format!("timelake.read_dedup_strategy = '{strategy}'")));
            for setting in &settings {
                session.sql(&format!("SET {setting}")).await.unwrap();
            }
            let while_decoding = dedup.is_none().then_some(pushdown || datafusions);
            let answers = wrong_answers(&session, copies, while_decoding).await;
            wrong.extend(answers.into_iter().map(|answer| format!("{file}, {settings:?}: {answer}")));
        }
    };
    check("the table's fields", 1, None).await;

    change_fields(&table, |columns| {
        let mut id = 60;
        for column in &mut columns[2..8] {
            widen(&mut column["type"], &mut id);
        }
        let map = json!({"type": "map", "key-id": 82, "key": "string", "value-id": 83, "value": "int",
                         "value-required": false});
        let field = json!({"id": 81, "name": "m", "required": false, "type": map});
        columns.push(json!({"id": 80, "name": "added", "required": false,
                            "type": {"type": "struct", "fields": [field]}}));
    })
    .await;
    check("cast", 1, None).await;
    let added = "SELECT device FROM iot.r WHERE added['m']['k'] IS NULL ORDER BY device";
    assert_eq!(printed(Session::new(reopen(&store)).context(), added).await, printed_numbers(&[1, 2, 3, 4, 5, 6]));

    let lake = reopen(&store);
    let same = rows(Session::new(lake.clone()).context(), "SELECT * FROM iot.r").await;
    // Without the index of the rows so far: it can't be brought to the new type of a map's values yet (#288).
    change_metadata(&lake.table("iot.r").await.unwrap(), |metadata| {
        let summary = metadata["snapshots"][0]["summary"].as_object_mut().unwrap();
        assert!(summary.remove(crate::summary::LAST_VALUE_INDEX).is_some());
    })
    .await;
    reopen(&store).table("iot.r").await.unwrap().append(&[same], no_maintenance()).await.unwrap();
    crate::flush().await;
    check("both", 2, None).await;
    for strategy in ["merge", "keys-first"] {
        check("both", 1, Some(strategy)).await;
    }
    assert!(wrong.is_empty(), "{} answers:\n{}", wrong.len(), wrong.join("\n"));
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

/// A rollup of columns that keep their names is refreshed from files with and without the change. (For one of columns
/// that don't, see `tests/rollup_columns.rs`.)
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

/// Versions of a table that find other columns in a file don't share its footer, also if their schemas have the same
/// ids.
#[tokio::test]
async fn versions_with_other_names_have_other_footers() {
    let mut ids = vec![];
    for (from, to) in [("low", "low"), ("low", "bottom"), ("high", "top"), ("high", "top")] {
        let (lake, _, table) = table(None).await;
        change_fields(&table, |fields| {
            let field = fields.iter_mut().find(|f| f["name"] == from).unwrap();
            field["name"] = json!(to);
        })
        .await;
        let changed = lake.table("iot.r").await.unwrap();
        assert_eq!(changed.metadata().current_schema_id(), 1);
        ids.push(FileColumns::of(&changed).id());
    }
    assert_eq!(ids[2], ids[3]);
    ids.dedup();
    assert_eq!(ids.len(), 3);
}

/// Every load of a version finds the same id, so the footers in the cache are good for the next version, too.
#[tokio::test]
async fn each_load_of_a_table_has_the_same_footers() {
    let (_, store, table) = table(None).await;
    let mut changed = table;
    for name in ["a", "b", "c", "d", "e"] {
        change_fields(&changed, |fields| fields[3]["name"] = json!(name)).await;
        changed = reopen(&store).table("iot.r").await.unwrap();
    }
    let id = FileColumns::of(&changed).id();
    for _ in 0..5 {
        assert_eq!(FileColumns::of(&reopen(&store).table("iot.r").await.unwrap()).id(), id);
    }
    let more = readings(3, 0.0, ["time", "device", "slot", "e", "high", "small"]);
    changed.append(&[more], no_maintenance()).await.unwrap();
    assert_eq!(FileColumns::of(&reopen(&store).table("iot.r").await.unwrap()).id(), id);
}

/// Another program swapped a key column with another, corrected the setting, and removed the first schema. So nothing
/// in the metadata says that the names had other meanings. The field ids in the files still do; a file without any is
/// refused.
#[tokio::test]
async fn files_with_field_ids_need_no_earlier_schema() {
    for rewrite in [None, Some(without_ids as fn(&Bytes) -> Bytes)] {
        let (lake, store, table) = table(rewrite).await;
        let before = all(&lake).await;
        change_fields(&table, |fields| swap(fields, 1, 2)).await;
        change_metadata(&reopen(&store).table("iot.r").await.unwrap(), |metadata| {
            metadata["schemas"].as_array_mut().unwrap().remove(0);
            metadata["properties"][property::SERIES_KEY] = json!("slot");
        })
        .await;
        for (lake, strategy) in [(lake, "merge"), (reopen(&store), "keys-first")] {
            let changed = lake.table("iot.r").await.unwrap();
            let session = Session::new(lake.clone());
            let latest = session.latest("iot.r").await.unwrap().sort_by(vec![col("slot")]).unwrap();
            if rewrite.is_none() {
                let expected = under(&changed.schema(), &before);
                let newest = "SELECT * FROM r WHERE time = (SELECT max(time) FROM r) ORDER BY slot";
                let memory = SessionContext::new();
                memory.register_batch("r", expected.clone()).unwrap();
                let latest = latest.collect().await.unwrap();
                let latest = concat_batches(latest[0].schema_ref(), &latest).unwrap();
                assert_eq!(first_difference(&latest, &rows(&memory, newest).await), None, "{strategy}");
                assert_same_answers(&lake, expected, strategy, "the first schema removed").await;
                continue;
            }
            let error = session.sql("SELECT low FROM iot.r").await.unwrap().collect().await.unwrap_err().to_string();
            assert!(error.contains("doesn't tell which"), "{error}");
        }
    }
}

/// Why 0.7.0 takes another column than the key's (field id 2) for the key, and what the metadata says about it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Moved {
    /// The key's name has gone to the other one, as the schemas show.
    Name,
    /// So it has, but the series key was then set to the column's new name, and the first schema removed.
    NameWithoutATrace,
    /// The series key named the other one for a while, until `timelake alter` set it back.
    Setting,
    /// The other program set it back itself.
    SettingWithoutATrace,
}

/// What another program does to the columns, and the names that the key column and the other one have then.
const MOVED_KEYS: [(&str, Change, Moved, &str, &str); 4] = [
    ("swapped", |f| swap(f, 1, 2), Moved::Name, "slot", "device"),
    ("swapped without a trace", |f| swap(f, 1, 2), Moved::NameWithoutATrace, "slot", "device"),
    (
        "renamed, and another column added with the name",
        |f| {
            f[1]["name"] = json!("dev");
            f[2]["required"] = json!(false); // The rows written later leave `slot` out.
            f.push(json!({"id": 9, "name": "device", "required": false, "type": "int"}));
        },
        Moved::Name,
        "dev",
        "device",
    ),
    ("another key set, and set back", |_| {}, Moved::Setting, "device", "slot"),
];

/// Nothing in the metadata of this one shows that a file can be in the order of another column. Its footer does.
const KEY_BACK_UNSEEN: (&str, Change, Moved, &str, &str) =
    ("another key set, and set back without a trace", |_| {}, Moved::SettingWithoutATrace, "device", "slot");

/// `iot.r` after one of [`MOVED_KEYS`], or after [`KEY_BACK_UNSEEN`].
async fn moved(change: Change, moved: Moved, key: &str, other: &str) -> (Arc<FaultyStore>, Table) {
    let (_, store, table) = table(None).await;
    change_fields(&table, change).await;
    let reload = async || reopen(&store).table("iot.r").await.unwrap();
    match moved {
        Moved::Name => {}
        Moved::NameWithoutATrace => {
            change_metadata(&reload().await, |metadata| {
                metadata["schemas"].as_array_mut().unwrap().remove(0);
                metadata["properties"][property::SERIES_KEY] = json!(key);
            })
            .await;
        }
        Moved::Setting => {
            change_metadata(&reload().await, |m| m["properties"][property::SERIES_KEY] = json!(other)).await;
            reload().await.set_properties(&[("series-key", Some(key))]).await.unwrap();
        }
        Moved::SettingWithoutATrace => {
            for name in [other, key] {
                change_metadata(&reload().await, |m| m["properties"][property::SERIES_KEY] = json!(name)).await;
            }
        }
    }
    let table = reload().await;
    (store, table)
}

/// Another program sets the series key of `iot.r`, or removes the setting.
async fn set_key(store: &Arc<FaultyStore>, key: Option<&str>) {
    change_metadata(&reopen(store).table("iot.r").await.unwrap(), |metadata| {
        let properties = metadata["properties"].as_object_mut().unwrap();
        match key {
            Some(key) => properties.insert(property::SERIES_KEY.into(), json!(key)),
            None => properties.remove(property::SERIES_KEY),
        };
    })
    .await;
}

/// Whether `iot.r` has its key back, and remembers that it had another one: queries go neither by the order of files nor
/// by the index.
async fn assert_remembered(store: &Arc<FaultyStore>, key: &str, what: &str) {
    let table = reopen(store).table("iot.r").await.unwrap();
    let c = table.contract();
    assert_eq!((c.series_key.join(","), c.unknown_keys.as_ref()), (key.to_string(), None), "{what}");
    assert!(c.key_ids.as_ref().is_some_and(|ids| ids.settings_changed), "{what}");
    assert!(c.key_names_moved && !c.index_counts(), "{what}");
}

/// A process that has the table open from before another program changed the key gets an error with a command, and runs
/// it on the table that it has.
#[tokio::test]
async fn a_key_set_back_with_an_outdated_table_is_remembered() {
    for (what, set, renamed) in
        [("another column", Some("slot"), false), ("no key", None, false), ("renamed as well", Some("slot"), true)]
    {
        let (_, store, _) = table(None).await;
        let old = reopen(&store).table("iot.r").await.unwrap();
        let key = if renamed { "dev" } else { "device" };
        change_fields(&reopen(&store).table("iot.r").await.unwrap(), |fields| fields[1]["name"] = json!(key)).await;
        set_key(&store, set).await;
        let command = format!("--set series-key={key}");
        let error = reopen(&store).table("iot.r").await.unwrap().contract().check_keys().unwrap_err().to_string();
        assert!(error.contains(&command), "{what}: {error}");
        if !renamed {
            let error = old.append(&[readings(6, 0.0, NAMES)], no_maintenance()).await.unwrap_err().to_string();
            assert!(error.contains(&command), "{what}: {error}");
        }
        let back = old.set_properties(&[("series-key", Some(key))]).await.unwrap();
        assert!(!back.contract().index_counts(), "{what}");
        assert_remembered(&store, key, what).await;

        // Set once more by that table, and any other setting.
        old.set_properties(&[("series-key", Some(key))]).await.unwrap();
        assert_remembered(&store, key, what).await;
        old.set_properties(&[("retention", Some("9999d"))]).await.unwrap();
        let table = reopen(&store).table("iot.r").await.unwrap();
        let more = readings(6, 0.0, ["time", key, "slot", "low", "high", "small"]);
        let (table, _) = table.append(&[more], no_maintenance()).await.unwrap();
        table.upgrade(&UpgradeOptions::default()).await.unwrap();
        assert_remembered(&store, key, what).await;
    }
}

/// `upgrade` writes the ids of the key as well. The key is changed and set back while it runs.
#[tokio::test]
async fn an_upgrade_keeps_what_was_remembered_meanwhile() {
    let (_, store, table) = table(None).await;
    change_metadata(&table, |metadata| metadata["properties"][property::FORMAT_VERSION] = json!("0.3.0")).await;
    let old = reopen(&store).table("iot.r").await.unwrap();
    let mut write = store.hold(Op::Put, "iot/r/metadata/v");
    let upgrade = tokio::spawn(async move { old.upgrade(&UpgradeOptions::default()).await });
    write.arrived().await;
    set_key(&store, Some("slot")).await;
    let changed = reopen(&store).table("iot.r").await.unwrap();
    changed.set_properties(&[("series-key", Some("device"))]).await.unwrap();
    write.release();
    let (upgraded, report) = upgrade.await.unwrap().unwrap();
    assert_ne!(report.steps, []);
    assert_eq!(upgraded.contract().format_version, timelake_format::FORMAT_VERSION);
    assert_remembered(&store, "device", "upgraded meanwhile").await;
}

/// Nor does it record the ids of a key that can't be told any more.
#[tokio::test]
async fn an_upgrade_stops_if_the_key_changes_meanwhile() {
    let (_, store, table) = table(None).await;
    change_metadata(&table, |metadata| metadata["properties"][property::FORMAT_VERSION] = json!("0.3.0")).await;
    let old = reopen(&store).table("iot.r").await.unwrap();
    let mut write = store.hold(Op::Put, "iot/r/metadata/v");
    let upgrade = tokio::spawn(async move { old.upgrade(&UpgradeOptions::default()).await });
    write.arrived().await;
    set_key(&store, Some("slot")).await;
    write.release();
    let error = upgrade.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("--set series-key=device"), "{error}");
    let table = reopen(&store).table("iot.r").await.unwrap();
    assert_eq!(table.metadata().properties()[property::FORMAT_VERSION], "0.3.0");
}

/// Two writes of the readings of day 5, which differ in the column `other`, as Timelake 0.7.0 writes them in one file
/// if it takes `other` for the key: in its order, both copies of each reading.
fn sorted_by_another(key: &str, other: &str) -> (RecordBatch, RecordBatch, RecordBatch) {
    let written = |shift: i32| {
        let names = ["time", key, other, "low", "high", "small"];
        let rows = readings(5, f64::from(shift), names);
        let others = rows.column(2).as_primitive::<Int32Type>().unary::<_, Int32Type>(|v| v + shift);
        let arrived =
            TimestampMicrosecondArray::from(vec![T0 + i64::from(shift); rows.num_rows()]).with_timezone("UTC");
        let mut columns: Vec<(&str, ArrayRef)> = names.into_iter().zip(rows.columns().iter().cloned()).collect();
        columns[2].1 = Arc::new(others);
        columns.push(("_ingest_ts", Arc::new(arrived)));
        RecordBatch::try_from_iter(columns).unwrap()
    };
    let (first, second) = (written(0), written(1));
    let both = concat_batches(first.schema_ref(), [&first, &second]).unwrap();
    let by = |name| SortColumn { values: both.column_by_name(name).unwrap().clone(), options: None };
    let order = lexsort_to_indices(&[by(other), by("time")], None).unwrap();
    let file = take_record_batch(&both, &order).unwrap();
    (first, second, file)
}

/// Queries of day 5 that rely on the order of a file, or on each reading being in it once, and for the newest rows.
fn queries_of_day_5(key: &str, other: &str) -> Vec<String> {
    let columns = format!("{key}, time, {other}, low, high, small");
    let from = format!("FROM iot.r WHERE time >= to_timestamp_micros({})", T0 + 5 * DAY);
    let newest = format!("SELECT *, row_number() OVER (PARTITION BY {key} ORDER BY time DESC, _ingest_ts DESC) AS n");
    vec![
        format!("SELECT {columns} {from} ORDER BY {key}, time, low"),
        format!("SELECT {columns} {from} ORDER BY time DESC, {key}, low LIMIT 7"),
        format!("SELECT {key}, count(*) AS n, round(sum(low), 6) AS low {from} GROUP BY {key} ORDER BY {key}"),
        format!("SELECT {key}, round(integral(time, low), 6) AS low {from} GROUP BY {key} ORDER BY {key}"),
        format!("SELECT {columns} FROM ({newest} FROM iot.r) WHERE n = 1 ORDER BY {key}"),
    ]
}

/// A day's file as 0.7.0 wrote it before a name moved: in the order of the key, which its footer doesn't say.
async fn append_as_before(table: &Table, day: i64, names: [&str; 6]) -> Table {
    let rows = timelake_format::rows::stable_sort(&readings(day, 0.0, names), &[names[1].into(), "time".into()]);
    let contract = Contract { key_ids: None, ..table.contract().clone() };
    append_sorted(table, Some(i32::try_from(T0 / DAY + day).unwrap()), rows.unwrap(), &contract).await
}

/// In a table whose key's names have moved, only `maintain` rewrites the files whose footers don't say what they are sorted
/// by, and only once. The first append after the upgrade, with the compaction that it brings, costs what it costs in any
/// other table, and so do the next ones.
#[tokio::test]
async fn only_maintain_rewrites_the_files_of_older_versions() {
    let mut tables = vec![("an ordinary table", table(None).await.1, "device", "slot", 0)];
    for (what, change, why, key, other) in MOVED_KEYS {
        tables.push((what, moved(change, why, key, other).await.0, key, other, 12));
    }
    // Without the first schema, nobody knows which names the key had.
    let (_, store, first) = table(None).await;
    change_fields(&first, |f| f.push(json!({"id": 9, "name": "more", "required": false, "type": "int"}))).await;
    change_metadata(&reopen(&store).table("iot.r").await.unwrap(), |metadata| {
        metadata["schemas"].as_array_mut().unwrap().remove(0);
    })
    .await;
    tables.push(("the first schema is gone", store, "device", "slot", 12));

    for (what, store, key, other, older) in tables {
        let names = ["time", key, other, "low", "high", "small"];
        let open = async || reopen(&store).table("iot.r").await.unwrap();
        let (mut table, _) = open().await.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(table.contract().key_names_moved, older > 0, "{what}");
        for day in 10..22 {
            table = append_as_before(&table, day, names).await;
        }
        for day in 30..33 {
            crate::flush().await;
            let table = open().await;
            let before = store.read().len();
            let (_, result) = table.append(&[readings(day, 0.0, names)], AppendOptions::default()).await.unwrap();
            let report = result.maintenance.transpose().unwrap().unwrap_or_default();
            assert_eq!((report.files_rewritten, report.more_to_compact), (0, false), "{what}, day {day}");
            let read: Vec<_> = store.read().split_off(before).into_iter().filter(|p| p.contains("/data/")).collect();
            assert!(read.is_empty(), "{what}, day {day}: {read:?}");
        }
        for expected in [older, 0] {
            let (_, report) = open().await.maintain(MaintainOptions::default()).await.unwrap();
            assert_eq!(report.files_rewritten, expected, "{what}");
        }
    }
}

/// The compaction that an append brings goes by sizes, and takes a file for a sorted one if the manifest says so. When it
/// merges one, the footer decides.
#[tokio::test]
async fn an_append_merges_a_file_that_only_claims_to_be_sorted() {
    let day = i32::try_from(T0 / DAY + 5).unwrap();
    for (what, change, why, key, other) in MOVED_KEYS.into_iter().chain([KEY_BACK_UNSEEN]) {
        let (store, table) = moved(change, why, key, other).await;
        let (table, _) = table.maintain(MaintainOptions::default()).await.unwrap();
        let (first, second, claims) = sorted_by_another(key, other);
        let mut table = append_mistagged(&table, Some(day), claims, other).await;
        let mut merged = 0;
        for _ in 0..8 {
            let rows = [first.clone(), second.clone()];
            let (next, result) = table.append(&rows, AppendOptions::default()).await.unwrap();
            merged += result.maintenance.transpose().unwrap().unwrap_or_default().files_rewritten;
            table = next;
        }
        assert!(merged > 0, "{what}");
        crate::flush().await;
        let session = Session::new(reopen(&store));
        let found = rows(session.context(), &queries_of_day_5(key, other)[0]).await;
        assert_eq!(found.num_rows(), first.num_rows(), "{what}: each reading once");
    }
}

/// Timelake 0.7.0 goes by the names. Once the key's name is another column's, it sorts by that one, doesn't see that a
/// reading was written twice, and says that the file has the table's sort order. Only the footer tells.
#[tokio::test]
async fn a_file_that_only_claims_to_be_sorted_is_sorted_and_deduplicated() {
    let day = i32::try_from(T0 / DAY + 5).unwrap();
    for (what, change, why, key, other) in MOVED_KEYS.into_iter().chain([KEY_BACK_UNSEEN]) {
        let (store, table) = moved(change, why, key, other).await;
        let (first, second, claims) = sorted_by_another(key, other);
        // The same rows in a table where nothing has moved.
        let mut options = opts();
        options.series_key = vec![key.into()];
        let right = faulty_lake().0;
        let same = right.create_table("iot.r", &table.schema(), options).await.unwrap();
        let (same, _) = same.append(&[all(table.lake()).await], no_maintenance()).await.unwrap();
        let (same, _) = same.append(&[first], no_maintenance()).await.unwrap();
        same.append(&[second], no_maintenance()).await.unwrap();

        let written = claims.num_rows() as u64;
        let table = append_mistagged(&table, Some(day), claims, other).await;
        // Compaction only reads the footers to find such a file if the metadata says that there can be one.
        let stays = !table.contract().key_names_moved;
        assert_eq!(stays, what == KEY_BACK_UNSEEN.0);
        for maintained in [false, true] {
            if maintained {
                let (table, _) = table.maintain(MaintainOptions::default()).await.unwrap();
                let left = if stays { written } else { written / 2 };
                assert_eq!(rows_of(&table, day).await, left, "{what}: each reading was there twice");
                let (_, again) = table.maintain(MaintainOptions::default()).await.unwrap();
                assert_eq!(again.files_rewritten, 0, "{what}: the new files are in the order of the key");
                right.table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
            }
            for (setting, value) in
                [("read_dedup_strategy", "'merge'"), ("read_dedup_strategy", "'keys-first'"), ("read_dedup", "false")]
            {
                let sessions = [reopen(&store), right.clone()].map(Session::new);
                for session in &sessions {
                    session.sql(&format!("SET timelake.{setting} = {value}")).await.unwrap();
                    session.sql("SET datafusion.execution.target_partitions = 1").await.unwrap();
                }
                if setting == "read_dedup" && maintained && stays {
                    continue; // The copies are still there.
                }
                for sql in queries_of_day_5(key, other) {
                    if setting == "read_dedup" && sql.contains("integral") {
                        continue; // With both copies, it depends on which one comes first.
                    }
                    let answer = rows(sessions[0].context(), &sql).await;
                    let expected = rows(sessions[1].context(), &sql).await;
                    let what = format!("{what}, maintained: {maintained}, {setting} = {value}: {sql}");
                    assert!(expected.num_rows() > 0, "{what}");
                    assert_eq!(first_difference(&answer, &expected), None, "{what}");
                }
            }
        }
    }
}

/// 0.7.0 chooses the partition of a row by the time column's name. Once that is another column's, a reading that is
/// written again can lie in another partition than its first copy.
#[tokio::test]
async fn copies_in_two_partitions_are_found_once_the_name_of_the_time_moved() {
    let (_, store, table) = table(None).await;
    let received = json!({"id": 9, "name": "received", "required": false, "type": "timestamptz"});
    change_fields(&table, |f| f.push(received)).await;
    change_fields(&reopen(&store).table("iot.r").await.unwrap(), |f| swap(f, 0, 7)).await;
    // Day 2 again, as if it had been received on day 5.
    let again = readings(2, 700.0, ["received", "device", "slot", "low", "high", "small"]);
    let at = |time: i64| TimestampMicrosecondArray::from(vec![time; again.num_rows()]).with_timezone("UTC");
    let mut columns = again.columns().to_vec();
    columns.extend([T0 + 5 * DAY, chrono::Utc::now().timestamp_micros()].map(|time| Arc::new(at(time)) as ArrayRef));
    let names = ["received", "device", "slot", "low", "high", "small", "time", "_ingest_ts"];
    let written = RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap();
    let day_5 = i32::try_from(T0 / DAY + 5).unwrap();
    let table = append_mistagged(&reopen(&store).table("iot.r").await.unwrap(), Some(day_5), written, "device").await;
    assert_eq!(table.contract().time_column.as_deref(), Some("received"));

    let days =
        [(0, 0.0), (1, 300.0), (2, 700.0)].map(|(day, shift)| readings(day, shift, names[..6].try_into().unwrap()));
    let mut expected = under_same_names(&concat_batches(days[0].schema_ref(), &days).unwrap());
    // The table's time zone, `+00:00`.
    let received = table.schema().field_with_name("received").unwrap().clone();
    let times = cast(expected.column(0), received.data_type()).unwrap();
    expected.remove_column(0);
    let columns = [vec![times], expected.columns().to_vec()].concat();
    let expected = RecordBatch::try_from_iter_with_nullable(names.into_iter().zip(columns).map(|(n, c)| (n, c, true)));
    let expected = expected.unwrap();
    for strategy in ["merge", "keys-first"] {
        assert_same_answers(&reopen(&store), expected.clone(), strategy, "time swapped").await;
    }
}

/// The rows in the data files of a day.
async fn rows_of(table: &Table, day: i32) -> u64 {
    let files = table.files().await.unwrap();
    files.iter().filter(|f| file_partition(&f.data_file) == Some(day)).map(|f| f.data_file.record_count()).sum()
}

/// Compaction merges files in the order that they name, and sorts them first only if it can be another column's. After a
/// plain rename it can't: 0.7.0 finds no column under the old name, and stops. The file here isn't in its order, though it
/// also names the key's columns, which no version of Timelake writes in such a table. So copies are left if compaction goes
/// by it, and a debug build finds that the merge got rows out of order.
#[tokio::test]
async fn compaction_goes_by_the_order_of_files_after_a_plain_rename() {
    let day = i32::try_from(T0 / DAY + 5).unwrap();
    let renamed: Change = |f| f[1]["name"] = json!("dev");
    let swapped: Change = |f| swap(f, 1, 2);
    for (change, key, other, trusted) in [(renamed, "dev", "slot", true), (swapped, "slot", "device", false)] {
        let (_, store, table) = table(None).await;
        change_fields(&table, change).await;
        let table = reopen(&store).table("iot.r").await.unwrap();
        let (first, _, claims) = sorted_by_another(key, other);
        let by_key = Contract { key_ids: None, ..table.contract().clone() };
        let mut table = append_sorted(&table, Some(day), claims, &by_key).await;
        for _ in 0..3 {
            (table, _) = table.append(std::slice::from_ref(&first), no_maintenance()).await.unwrap();
        }
        let maintained = tokio::spawn(async move { table.maintain(MaintainOptions::default()).await.unwrap() }).await;
        if trusted && cfg!(debug_assertions) {
            let panic = maintained.unwrap_err().into_panic();
            let message = panic.downcast_ref::<String>().unwrap();
            assert!(message.starts_with("input 0 of a merge isn't sorted"), "{key}: {message}");
            continue;
        }
        let (table, report) = maintained.unwrap();
        assert!(report.files_rewritten >= 4, "{key}: {report:?}");
        let left = rows_of(&table, day).await;
        assert_eq!(left > first.num_rows() as u64, trusted, "{key}: {left} rows");
    }
}

/// 0.7.0 also goes on with the last-value index by that column, so it can lack the newest rows of some series.
#[tokio::test]
async fn an_index_by_another_column_is_not_read() {
    for (what, change, why, key, other) in MOVED_KEYS {
        let (store, table) = moved(change, why, key, other).await;
        let latest = async |lake: Lake| {
            let session = Session::new(lake);
            let latest = session.latest("iot.r").await.unwrap().sort_by(vec![col(key)]).unwrap();
            let latest = latest.collect().await.unwrap();
            let ranked = format!("SELECT *, row_number() OVER (PARTITION BY {key} ORDER BY time DESC) AS n FROM iot.r");
            let sql = format!("SELECT {key}, time FROM ({ranked}) WHERE n = 1 ORDER BY {key}");
            (concat_batches(latest[0].schema_ref(), &latest).unwrap(), rows(session.context(), &sql).await)
        };
        let expected = latest(reopen(&store)).await;
        assert_eq!((expected.0.num_rows(), expected.1.num_rows()), (3, 3), "{what}");

        let uri = crate::lvi::new_uri(&table, 1);
        let one = timelake_format::lvi::encode(&expected.0.slice(0, 1)).unwrap();
        table.lake().storage().write(&uri, one.into()).await.unwrap();
        change_metadata(&table, |metadata| {
            let current = metadata["current-snapshot-id"].clone();
            let snapshots = metadata["snapshots"].as_array_mut().unwrap();
            let snapshot = snapshots.iter_mut().find(|s| s["snapshot-id"] == current).unwrap();
            snapshot["summary"][crate::summary::LAST_VALUE_INDEX] = json!(uri);
        })
        .await;
        let lake = reopen(&store);
        assert_eq!(lake.table("iot.r").await.unwrap().last_value_index(), Some(uri), "{what}");
        assert_eq!(latest(lake).await, expected, "{what}");
    }
}

/// The newest rows of `iot.r`, from [`Session::latest`] and from a query for them.
async fn newest(lake: &Lake) -> [RecordBatch; 2] {
    let session = Session::new(lake.clone());
    let latest = session.latest("iot.r").await.unwrap().sort_by(vec![col("device")]).unwrap().collect().await.unwrap();
    let ranked = "SELECT *, row_number() OVER (PARTITION BY device ORDER BY time DESC) AS n FROM iot.r";
    let sql = format!("SELECT * EXCEPT (n) FROM ({ranked}) WHERE n = 1 ORDER BY device");
    [concat_batches(latest[0].schema_ref(), &latest).unwrap(), rows(session.context(), &sql).await]
}

/// 0.7.0 takes the columns of the last index by name, not only those of the key. So once a name has gone to another
/// column, it writes the values of devices that send nothing under the wrong one: into the next index, or only into a
/// head, beside an index that is still right.
#[tokio::test]
async fn an_index_with_values_of_another_column_is_not_read() {
    let renamed_and_added: Change = |f| {
        // If it had to have a value, 0.7.0 would stop.
        (f[3]["name"], f[3]["required"]) = (json!("bottom"), json!(false));
        f.push(json!({"id": 100, "name": "low", "required": false, "type": "double"}));
    };
    let changes =
        [(CHANGES[1].0, CHANGES[1].1), (CHANGES[2].0, CHANGES[2].1), ("renamed, and added", renamed_and_added)];
    for ((what, change), only_in_head) in changes.into_iter().flat_map(|c| [(c, false), (c, true)]) {
        let (lake, store, table) = table(None).await;
        let memory = SessionContext::new();
        memory.register_batch("r", all(&lake).await).unwrap();
        let before = rows(&memory, "SELECT * FROM r WHERE time = (SELECT max(time) FROM r) ORDER BY device").await;
        change_fields(&table, change).await;

        let changed = reopen(&store).table("iot.r").await.unwrap();
        let (storage, uri) = (changed.lake().storage(), changed.last_value_index().unwrap());
        let index = timelake_format::lvi::decode(storage.read(&uri).await.unwrap()).unwrap();
        let by_name = timelake_format::rows::align_batch(&index, &changed.schema()).unwrap();
        if only_in_head {
            changed.lake().caches().metadata.insert(uri, MetadataFile::LastValues(by_name));
            head::write(&changed).await.unwrap();
            assert_eq!(head::stored_version(&changed).await.unwrap(), Some(changed.version()));
        } else {
            storage.write(&uri, timelake_format::lvi::encode(&by_name).unwrap().into()).await.unwrap();
        }
        let expected = under(&changed.schema(), &before);
        for answer in newest(&reopen(&store)).await {
            assert_eq!(answer.num_columns(), expected.num_columns());
            assert_eq!(first_difference(&answer, &expected), None, "{what}, only in the head: {only_in_head}");
        }
    }
}

/// Most changes leave each name with one column, and the index counts: the newest rows take no data file. The values
/// alone wouldn't tell, since the data files hold the same.
#[tokio::test]
async fn an_index_still_answers_after_other_changes() {
    let changes: [(&str, Change, bool); 5] = [
        ("none", |_| (), true),
        ("added", |f| f.push(json!({"id": 100, "name": "extra", "required": false, "type": "double"})), true),
        ("renamed", |f| f[3]["name"] = json!("bottom"), true),
        ("dropped", |f| drop(f.remove(5)), true),
        ("swapped", |f| swap(f, 3, 4), false),
    ];
    for (what, change, from_index) in changes {
        let (_, store, table) = table(None).await;
        change_fields(&table, change).await;
        let before = store.gets();
        for answer in newest(&reopen(&store)).await {
            assert_eq!(answer.num_rows(), 3, "{what}");
        }
        let read = store.read()[before..].iter().filter(|path| path.contains("/data/")).count();
        assert_eq!(read == 0, from_index, "{what}: {read} reads of data files");
    }
}

/// While it can't be told which columns the key is, the index isn't read either: 0.7.0 can have left series out of it, or
/// given it the values of a dropped column. `latest` stops with the error of every other query.
#[tokio::test]
async fn the_newest_rows_need_a_known_key() {
    let another_key = |metadata: &mut Value| metadata["properties"][property::SERIES_KEY] = json!("slot");
    let added_again: Change = |f| {
        let mut device = f.remove(1);
        device["id"] = json!(100);
        f.push(device);
    };
    for (what, dropped) in [("--set series-key=device", false), ("another program has dropped", true)] {
        let (_, store, table) = table(None).await;
        if dropped {
            change_fields(&table, added_again).await;
        } else {
            change_metadata(&table, another_key).await;
        }
        let lake = reopen(&store);
        let changed = lake.table("iot.r").await.unwrap();
        assert!(changed.last_value_index().is_some() && !changed.contract().index_counts());
        let session = Session::new(lake);
        let query = session.sql("SELECT low FROM iot.r").await.unwrap().collect().await.unwrap_err();
        assert!(query.to_string().contains(what), "{query}");
        assert_eq!(session.latest("iot.r").await.unwrap_err().to_string(), query.to_string());
    }
}

fn two(v: f64) -> ArrayRef {
    Arc::new(Float64Array::from(vec![v, v + 1.0]))
}

/// Two rows with a struct in `s`, and with nulls in `l` and `m`, a list of such structs and a map to them.
fn nested() -> RecordBatch {
    let s = StructArray::from(vec![
        (Arc::new(Field::new("low", DataType::Float64, true)), two(0.0)),
        (Arc::new(Field::new("high", DataType::Float64, true)), two(1000.0)),
    ]);
    let list = DataType::List(Arc::new(Field::new("item", s.data_type().clone(), true)));
    let entries =
        Fields::from(vec![Field::new("key", DataType::Utf8, false), Field::new("value", s.data_type().clone(), true)]);
    let map = DataType::Map(Arc::new(Field::new("entries", DataType::Struct(entries), false)), false);
    let columns: [(&str, ArrayRef); 5] = [
        ("time", Arc::new(TimestampMicrosecondArray::from(vec![T0; 2]).with_timezone("UTC"))),
        ("device", Arc::new(Int32Array::from(vec![0, 1]))),
        ("s", Arc::new(s)),
        ("l", new_null_array(&list, 2)),
        ("m", new_null_array(&map, 2)),
    ];
    RecordBatch::try_from_iter_with_nullable(columns.map(|(name, column)| (name, column, true))).unwrap()
}

/// The fields inside a column have ids, too. Once the footer has their names of today, casts go by those.
#[tokio::test]
async fn names_inside_columns_are_followed_in_the_newest_rows() {
    let batch = nested();
    let (lake, store) = faulty_lake();
    let table = lake.create_table("iot.r", &batch.schema(), opts()).await.unwrap();
    let (table, _) = table.append(&[batch], no_maintenance()).await.unwrap();
    crate::flush().await;
    change_fields(&table, |f| swap(f[2]["type"]["fields"].as_array_mut().unwrap(), 0, 1)).await;

    let lake = reopen(&store);
    let table = lake.table("iot.r").await.unwrap();
    // The writer for JavaScript reads the metadata with other code.
    let shared = Metadata::parse(&serde_json::to_vec(table.metadata()).unwrap()).unwrap().column_history().unwrap();
    let by_id = |mut history: ColumnHistory| {
        history.schemas.sort_by_key(|s| s.id);
        history
    };
    let shared = by_id(shared);
    assert_eq!(shared, by_id(column_history(table.metadata())));
    assert_eq!(shared.schemas[0].columns.iter().map(|c| c.inside.len()).collect::<Vec<_>>(), [0, 0, 2, 1, 2, 0]);

    for answer in newest(&lake).await {
        let s = answer.column_by_name("s").unwrap().as_struct();
        assert_eq!(s.column_by_name("high").unwrap(), &two(0.0));
        assert_eq!(s.column_by_name("low").unwrap(), &two(1000.0));
    }
}

/// Versions of a table share the last-value index in the cache, each with the columns it has: in a process that wrote
/// the index, and in one that only knows it from heads.
#[tokio::test]
async fn an_older_version_keeps_the_columns_of_its_index() {
    for only_heads in [false, true] {
        let (writer, store, table) = table(None).await;
        let lake = if only_heads { reopen(&store) } else { writer };
        let session = Session::new(lake.clone());
        let latest = async || session.latest("iot.r").await.unwrap().sort_by(vec![col("device")]).unwrap();
        let older = latest().await;
        let expected = latest().await.collect().await.unwrap();
        assert_eq!(expected[0].column_by_name("low").unwrap().null_count(), 0);

        // Another program drops a column, and another process writes a head for that version. The index stays.
        change_fields(&table, |fields| drop(fields.remove(3))).await;
        let changed = reopen(&store).table("iot.r").await.unwrap();
        head::write(&changed).await.unwrap();
        assert_eq!(head::stored_version(&changed).await.unwrap(), Some(changed.version()));
        assert_eq!(changed.last_value_index(), table.last_value_index());

        assert_eq!(lake.table("iot.r").await.unwrap().version(), changed.version());
        let newest = latest().await.collect().await.unwrap();
        assert!(newest[0].column_by_name("low").is_none());
        assert_eq!(older.collect().await.unwrap(), expected);
    }
}
