//! Scan planning: a plan has every data file with rows that the client's filter is true for, and as few others as the
//! bounds of the columns allow.

use std::collections::BTreeSet;
use std::sync::Arc;

use iceberg::spec::TableMetadata;
use serde_json::{Value, json};
use timelake::arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use timelake::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use timelake::arrow::temporal_conversions::timestamp_us_to_datetime;
use timelake::{AppendOptions, Table};

use crate::foreign::{self, Writes, snapshot};
use crate::store::FaultyStore;
use crate::{Client, T0, TABLE, append, error, message, options, query, requirement_main, setup};

const PLAN: &str = "/v1/namespaces/iot/tables/r/plan";
const DAY: i64 = 86_400_000_000;

/// The files that a plan has, by path.
fn files(plan: &Value) -> BTreeSet<String> {
    let tasks = plan["file-scan-tasks"].as_array().unwrap();
    tasks.iter().map(|task| task["data-file"]["file-path"].as_str().unwrap().to_string()).collect()
}

async fn planned(client: &Client, scan: &Value) -> BTreeSet<String> {
    let (status, plan) = client.post(PLAN, scan).await;
    assert_eq!((status, &plan["status"]), (200, &json!("completed")), "{scan}: {plan}");
    files(&plan)
}

/// A row of every type that files are chosen by, and `real`.
#[derive(Clone, Debug)]
struct Row {
    time: i64,
    device: i32,
    name: Option<String>,
    value: Option<f64>,
    ticks: Option<i64>,
    ok: Option<bool>,
    day: Option<i32>,
}

fn wide_schema() -> Schema {
    let column = |name: &str, ty| Field::new(name, ty, true);
    Schema::new(vec![
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        column("device", DataType::Int32),
        column("name", DataType::Utf8),
        column("value", DataType::Float64),
        column("ticks", DataType::Int64),
        column("ok", DataType::Boolean),
        column("day", DataType::Date32),
    ])
}

async fn append_wide(table: &Table, rows: &[Row]) -> Table {
    let time = TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.time)).with_timezone("+00:00");
    let columns: Vec<ArrayRef> = vec![
        Arc::new(time),
        Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.device))),
        Arc::new(rows.iter().map(|r| r.name.as_deref()).collect::<StringArray>()),
        Arc::new(rows.iter().map(|r| r.value).collect::<Float64Array>()),
        Arc::new(rows.iter().map(|r| r.ticks).collect::<Int64Array>()),
        Arc::new(rows.iter().map(|r| r.ok).collect::<BooleanArray>()),
        Arc::new(rows.iter().map(|r| r.day).collect::<Date32Array>()),
    ];
    let batch = RecordBatch::try_new(table.schema(), columns).unwrap();
    table.append(&[batch], AppendOptions { maintain: Some(false), ..AppendOptions::default() }).await.unwrap().0
}

/// Numbers that look random, and are the same in every run.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    fn small(&mut self, n: u64) -> i32 {
        i32::try_from(self.below(n)).unwrap()
    }

    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[usize::try_from(self.below(of.len() as u64)).unwrap()]
    }

    /// Some row of a file: values near its number, and some nulls.
    fn row(&mut self, file: i32) -> Row {
        let mut some = |n| (self.below(5) > 0).then(|| self.small(n));
        let (name, value, ticks, ok, day) = (some(4), some(7), some(6), some(2), some(4));
        Row {
            time: T0 + i64::from(file / 3) * DAY + i64::from(self.small(1000)),
            device: file + self.small(3),
            name: name.map(|n| format!("{}{}", ["a", "ab", "b", "\u{e9}"][usize::try_from(n).unwrap()], file % 4)),
            value: value.map(|n| if n == 6 && file == 5 { f64::NAN } else { f64::from(file * 3) + f64::from(n) / 2.0 }),
            ticks: ticks.map(|n| i64::from(file * 3 + n)),
            ok: ok.map(|n| file % 2 == 0 || n == 0),
            day: day.map(|n| 20_454 + file + n),
        }
    }

    /// A literal for a column, as clients write it.
    fn literal(&mut self, column: &str) -> Value {
        let file = self.small(10);
        let row = loop {
            let row = self.row(file);
            if row.name.is_some() && row.value.is_some_and(|v| !v.is_nan()) && row.ticks.is_some() && row.day.is_some()
            {
                break row;
            }
        };
        let value = match column {
            "time" => {
                let time = iso(row.time);
                if self.below(2) == 0 { json!(format!("{time}+00:00")) } else { json!(time) }
            }
            "device" => json!(row.device),
            "name" => json!(row.name),
            "value" if self.below(2) == 0 => json!(row.value.unwrap().to_string()),
            "value" => json!(row.value),
            "ticks" => json!(row.ticks),
            "ok" => json!(self.below(2) == 0),
            "day" => json!(&iso(i64::from(row.day.unwrap()) * DAY)[..10]),
            _ => unreachable!(),
        };
        if self.below(4) == 0 { json!({"type": "literal", "value": value}) } else { value }
    }

    /// A filter, of comparisons that files are chosen by and others.
    fn filter(&mut self, depth: u32) -> Value {
        if depth > 0 {
            match self.below(4) {
                0 => return json!({"type": "and", "left": self.filter(depth - 1), "right": self.filter(depth - 1)}),
                1 => return json!({"type": "or", "left": self.filter(depth - 1), "right": self.filter(depth - 1)}),
                2 => return json!({"type": "not", "child": self.filter(depth - 1)}),
                _ => {}
            }
        }
        let column = *self.pick(&["time", "device", "name", "value", "ticks", "ok", "day"]);
        let (old, new) = (json!(column), json!({"type": "reference", "name": column}));
        match self.below(9) {
            0 => json!({"type": self.pick(&["is-null", "not-null"]), "term": old}),
            1 => json!({"type": self.pick(&["is-null", "not-null"]), "child": new}),
            2 => {
                let n = *self.pick(&[1, 3, 30]);
                let values: Vec<_> = (0..n).map(|_| self.literal(column)).collect();
                json!({"type": self.pick(&["in", "in", "not-in"]), "term": old, "values": values})
            }
            3 => {
                let prefix = self.pick(&["a", "ab", "b2", "\u{e9}", ""]).to_string();
                json!({"type": self.pick(&["starts-with", "not-starts-with"]), "term": "name", "value": prefix})
            }
            n => {
                let kind = *self.pick(&["lt", "lt-eq", "gt", "gt-eq", "eq", "eq", "not-eq"]);
                let value = self.literal(column);
                if n < 7 {
                    json!({"type": kind, "term": old, "value": value})
                } else {
                    json!({"type": kind, "left": new, "right": value})
                }
            }
        }
    }
}

/// Microseconds since 1970 as `YYYY-MM-DDTHH:MM:SS.ffffff`.
fn iso(micros: i64) -> String {
    timestamp_us_to_datetime(micros).unwrap().format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
}

/// Whether `filter` is true for a row: `None` for SQL's unknown. A comparison with NaN gives `nan`.
fn is_true(filter: &Value, row: &Row, nan: bool) -> Option<bool> {
    let part = |name: &str| is_true(&filter[name], row, nan);
    let kind = filter["type"].as_str().unwrap();
    match kind {
        "not" => return part("child").map(|part| !part),
        "and" => {
            return match (part("left"), part("right")) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
        }
        "or" => {
            return match (part("left"), part("right")) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            };
        }
        _ => {}
    }
    let operand = filter.get("term").or(filter.get("left")).or(filter.get("child")).unwrap();
    let column = operand.as_str().or_else(|| operand["name"].as_str()).unwrap();
    // Every value as a text that sorts as the value does.
    let sortable = |micros: i64| format!("{:020}", micros + (1 << 60));
    let number = |v: f64| if v.is_nan() { "NaN".into() } else { format!("{:020.3}", v + 1e9) };
    let value = match column {
        "time" => Some(iso(row.time)),
        "device" => Some(sortable(row.device.into())),
        "name" => row.name.clone(),
        "value" => row.value.map(number),
        "ticks" => row.ticks.map(sortable),
        "ok" => row.ok.map(|ok| ok.to_string()),
        "day" => row.day.map(|day| iso(i64::from(day) * DAY)[..10].to_string()),
        _ => unreachable!(),
    };
    let literal = |value: &Value| {
        let value = if value["type"] == "literal" { &value["value"] } else { value };
        match column {
            "time" => value.as_str().unwrap().trim_end_matches("+00:00").to_string(),
            "device" | "ticks" => sortable(value.as_i64().unwrap()),
            "value" => number(value.as_f64().unwrap_or_else(|| value.as_str().unwrap().parse().unwrap())),
            "ok" => value.as_bool().unwrap().to_string(),
            _ => value.as_str().unwrap().to_string(),
        }
    };
    let Some(value) = value else {
        // In Iceberg, null is another value than any other.
        return match kind {
            "not-null" | "eq" | "in" | "starts-with" => Some(false),
            "is-null" | "not-eq" | "not-in" | "not-starts-with" => Some(true),
            _ => None,
        };
    };
    if kind == "is-null" || kind == "not-null" {
        return Some(kind == "not-null");
    }
    if value == "NaN" {
        return Some(nan);
    }
    if kind == "in" || kind == "not-in" {
        let is_one = filter["values"].as_array().unwrap().iter().any(|v| literal(v) == value);
        return Some(is_one == (kind == "in"));
    }
    let other = literal(filter.get("value").or(filter.get("right")).unwrap());
    Some(match kind {
        "lt" => value < other,
        "lt-eq" => value <= other,
        "gt" => value > other,
        "gt-eq" => value >= other,
        "eq" => value == other,
        "not-eq" => value != other,
        "starts-with" => value.starts_with(&other),
        "not-starts-with" => !value.starts_with(&other),
        _ => unreachable!(),
    })
}

/// A table with ten files of a commit each, and the rows of each file.
async fn ten_files(store: &Arc<FaultyStore>, numbers: &mut Numbers) -> Vec<(String, Vec<Row>)> {
    let mut table = store.lake().create_table("iot.r", &wide_schema(), options()).await.unwrap();
    let (mut files, mut known) = (vec![], BTreeSet::new());
    for file in 0..10 {
        let rows: Vec<_> = (0..4).map(|_| numbers.row(file)).collect();
        table = append_wide(&table, &rows).await;
        let live: BTreeSet<_> = table.files().await.unwrap().iter().map(|f| f.data_file.file_path().into()).collect();
        let added: Vec<String> = live.difference(&known).cloned().collect();
        assert_eq!(added.len(), 1);
        files.push((added[0].clone(), rows));
        known = live;
    }
    files
}

/// No file is left out that has a row for which the filter is true, whatever the filter is.
#[tokio::test]
async fn a_plan_has_every_file_with_rows_for_the_filter() {
    let store = Arc::new(FaultyStore::default());
    let mut numbers = Numbers(7);
    let written = ten_files(&store, &mut numbers).await;
    let client = Client::new(store.lake());
    let (mut left_out, mut could_be) = (0, 0);
    for _ in 0..3000 {
        let filter = numbers.filter(3);
        let plan = planned(&client, &json!({"filter": filter})).await;
        for (path, rows) in &written {
            let wanted = |row: &Row| [true, false].iter().any(|nan| is_true(&filter, row, *nan) == Some(true));
            let row = rows.iter().find(|row| wanted(row));
            assert!(row.is_none() || plan.contains(path), "{filter} is true for {row:?}, and its file isn't planned");
            could_be += usize::from(row.is_none());
            left_out += usize::from(!plan.contains(path));
        }
    }
    // Most of the files without such rows aren't read.
    assert!(left_out * 10 > could_be * 6, "{left_out} of {could_be}");
}

/// Each comparison leaves out the files that it can, of two with other values in every column.
#[tokio::test]
async fn every_comparison_leaves_out_files() {
    let store = Arc::new(FaultyStore::default());
    let table = store.lake().create_table("iot.r", &wide_schema(), options()).await.unwrap();
    let row = |n: i32| Row {
        time: T0 + i64::from(n) * DAY,
        device: n,
        name: Some(format!("pump {n}")),
        value: Some(f64::from(n) + 0.5),
        ticks: Some(i64::from(n) << 40),
        ok: Some(n == 1),
        day: Some(20_454 + n),
    };
    let table = append_wide(&table, &[row(1)]).await;
    let first = planned(&Client::new(store.lake()), &json!({})).await;
    let nulls = Row { time: row(2).time + 1, name: None, value: None, ticks: None, ok: None, day: None, ..row(2) };
    append_wide(&table, &[row(2), nulls]).await;
    let client = Client::new(store.lake());
    let all = planned(&client, &json!({})).await;
    let second: BTreeSet<_> = all.difference(&first).cloned().collect();
    assert_eq!((first.len(), second.len()), (1, 1));

    let columns = [
        ("time", json!("2026-01-02T00:00:00+00:00"), json!("2026-01-03T00:00:00.000000")),
        ("device", json!(1), json!(2)),
        ("name", json!("pump 1"), json!("pump 2")),
        ("value", json!(1.5), json!("2.5")),
        ("ticks", json!(1_i64 << 40), json!(2_i64 << 40)),
        ("ok", json!(true), json!(false)),
        ("day", json!("2026-01-02"), json!("2026-01-03")),
    ];
    let (low, high) = (&first, &second);
    for (column, one, two) in &columns {
        let mut cases = vec![
            (json!({"type": "eq", "term": column, "value": one}), low),
            (json!({"type": "eq", "term": column, "value": two}), high),
            (json!({"type": "in", "term": column, "values": [two]}), high),
            (
                json!({"type": "in", "child": {"type": "reference", "name": column},
                    "values": {"type": "literals", "values": [one], "data-type": "string"}}),
                low,
            ),
        ];
        if *column != "ok" {
            let compare = |kind: &str, value: &Value| json!({"type": kind, "term": column, "value": value});
            cases.extend([
                (compare("lt", two), low),
                (compare("lt-eq", one), low),
                (compare("gt", one), high),
                (compare("gt-eq", two), high),
                (json!({"type": "not", "child": compare("lt", two)}), high),
                (json!({"type": "not", "child": compare("gt", one)}), low),
            ]);
        }
        if !["time", "device"].contains(column) {
            cases.push((json!({"type": "is-null", "term": column}), high));
            cases.push((json!({"type": "not", "child": {"type": "not-null", "term": column}}), high));
        }
        for (filter, expected) in cases {
            assert_eq!(&planned(&client, &json!({"filter": filter})).await, expected, "{filter}");
        }
    }
    let names: Vec<_> = (0..100).map(|n| json!(format!("pump 2{n}"))).collect();
    let reference = |name: &str| json!({"type": "reference", "name": name});
    for (filter, expected) in [
        (json!({"type": "starts-with", "term": "name", "value": "pump 1"}), low),
        // More values than files are compared with one by one: "pump 1" is before all of them, and "pump 2", too.
        (json!({"type": "in", "term": "name", "values": names}), &BTreeSet::new()),
        (json!({"type": "eq", "left": {"type": "reference", "id": 2}, "right": {"type": "literal", "value": 2}}), high),
        (json!(false), &BTreeSet::new()),
        (json!({"type": "false"}), &BTreeSet::new()),
        // What isn't known, or isn't said by the bounds, leaves out nothing.
        (json!(true), &all),
        (json!({"type": "true"}), &all),
        (json!({"type": "not-eq", "term": "device", "value": 1}), &all),
        (json!({"type": "is-nan", "term": "value"}), &all),
        (json!({"type": "resembles", "term": "name", "value": "x"}), &all),
        (json!({"type": "eq", "term": "no such column", "value": 1}), &all),
        (json!({"type": "eq", "term": "device", "value": "no number"}), &all),
        (json!({"type": "eq", "term": "device", "value": 9_000_000_000_i64}), &all),
        (json!({"type": "lt", "term": "time", "value": "2026-01-02T00:00:00.0000001+00:00"}), &all),
        (json!({"type": "eq", "left": reference("ticks"), "right": reference("device")}), &all),
        (json!({"type": "eq", "term": {"type": "transform", "transform": "day", "term": "time"}, "value": 1}), &all),
        (json!({}), &all),
    ] {
        assert_eq!(&planned(&client, &json!({"filter": filter})).await, expected, "{filter}");
        // Beside something that says more, and beside something that says less.
        let known = json!({"type": "eq", "term": "device", "value": 1});
        let both = json!({"type": "and", "left": filter, "right": known});
        let expected: BTreeSet<_> = expected.intersection(&first).cloned().collect();
        assert_eq!(planned(&client, &json!({"filter": both})).await, expected, "{both}");
    }
    // The case of names counts, unless the client says otherwise.
    let filter = json!({"type": "eq", "term": "DEVICE", "value": 1});
    assert_eq!(planned(&client, &json!({"filter": filter})).await, all);
    assert_eq!(planned(&client, &json!({"filter": filter, "case-sensitive": false})).await, first);
}

/// The two zeros are one number to a client, and two in the bounds of a file. Timelake's files have both as a bound where
/// one is, as Parquet's writers do it. Those of another engine can have the one that is there.
#[tokio::test]
async fn a_zero_is_found_with_either_sign() {
    let (_, store, client) = setup().await;
    for (device, value) in [(1, -0.0), (2, 0.0)] {
        let commit = foreign::append(&client, &store.lake(), &[(0, device, value)]).await;
        assert_eq!(client.post(TABLE, &commit).await.0, 200);
    }
    for zero in [json!(0), json!(0.0), json!(-0.0), json!("-0.0")] {
        let many: Vec<_> = std::iter::once(zero.clone()).chain((1..30).map(|n| json!(n))).collect();
        for filter in [
            json!({"type": "eq", "term": "value", "value": zero}),
            json!({"type": "lt-eq", "term": "value", "value": zero}),
            json!({"type": "gt-eq", "term": "value", "value": zero}),
            json!({"type": "not", "child": {"type": "lt", "term": "value", "value": zero}}),
            json!({"type": "in", "term": "value", "values": [zero, 5]}),
            json!({"type": "in", "term": "value", "values": many}),
        ] {
            assert_eq!(planned(&client, &json!({"filter": filter})).await.len(), 2, "{filter}");
        }
    }
    // Both files can be left out.
    let above = json!({"type": "gt", "term": "value", "value": 0.5});
    assert_eq!(planned(&client, &json!({"filter": above})).await.len(), 0);
    // As in the engine's own queries, whose second one can't leave out files.
    for filter in ["value = 0", "value + 1 = 1", "value = '-0'::double"] {
        let read = query(&store, &format!("SELECT device FROM iot.r WHERE {filter} ORDER BY 1")).await;
        assert_eq!(read, "|1|\n|2|", "{filter}");
    }
}

/// What a file is in the plan, and that a client gets its filter back with each: one that takes a file without a filter
/// for one whose rows are all wanted would count too many.
#[tokio::test]
async fn a_plan_describes_the_files() {
    let (table, _, client) = setup().await;
    assert_eq!(planned(&client, &json!({})).await, BTreeSet::new());
    let table = append(&table, &[(0, 1, 1.0), (1, 2, 2.0)]).await.unwrap();
    let filter = json!({"type": "gt", "term": "value", "value": 1.5});
    let scan = json!({"filter": filter, "select": ["value"], "stats-fields": ["value"], "min-rows-requested": 1});
    let (_, plan) = client.post(PLAN, &scan).await;
    let file = &table.files().await.unwrap()[0].data_file;
    let task = &plan["file-scan-tasks"][0];
    assert_eq!(task["residual-filter"], filter);
    assert_eq!(task["data-file"]["file-path"], file.file_path());
    assert_eq!(task["data-file"]["file-size-in-bytes"], file.file_size_in_bytes());
    assert_eq!(task["data-file"]["record-count"], 2);
    assert_eq!(task["data-file"]["file-format"], "parquet");
    assert_eq!(task["data-file"]["partition"], json!(["2026-01-01"]));
    assert_eq!(task["data-file"]["spec-id"], table.metadata().default_partition_spec_id());
    let (_, plan) = client.post(PLAN, &json!({})).await;
    assert_eq!(plan["file-scan-tasks"][0].get("residual-filter"), None);
}

/// An older snapshot has its own files. A column's name means what it meant then or what it means now, as the client says,
/// and nothing if that isn't clear.
#[tokio::test]
async fn an_older_snapshot_can_be_planned() {
    let store = Arc::new(FaultyStore::default());
    let table = store.lake().create_table("iot.r", &wide_schema(), options()).await.unwrap();
    let client = Client::new(store.lake());
    let row = |ticks, value| Row {
        time: T0,
        device: 1,
        name: None,
        value: Some(value),
        ticks: Some(ticks),
        ok: None,
        day: None,
    };
    let first = append_wide(&table, &[row(1, 5.0)]).await;
    let old = first.current_snapshot().unwrap().snapshot_id();
    let before = planned(&client, &json!({})).await;
    let current = append_wide(&first, &[row(5, 1.0)]).await.current_snapshot().unwrap().snapshot_id();
    let after = planned(&client, &json!({})).await;
    assert_eq!((before.len(), after.len()), (1, 2));
    assert_eq!(planned(&client, &json!({"snapshot-id": old})).await, before);
    assert_eq!(planned(&client, &json!({"snapshot-id": current})).await, after);

    // The two columns swap their names.
    let (_, loaded) = client.get(TABLE).await;
    let mut schema = loaded["metadata"]["schemas"][0].clone();
    for field in schema["fields"].as_array_mut().unwrap() {
        let other = match field["name"].as_str().unwrap() {
            "ticks" => "value",
            "value" => "ticks",
            _ => continue,
        };
        field["name"] = other.into();
    }
    schema["schema-id"] = json!(1);
    let swap = json!({
        "requirements": [requirement_main(Some(current))],
        "updates": [
            {"action": "add-schema", "schema": schema},
            {"action": "set-current-schema", "schema-id": -1},
        ],
    });
    let (status, answer) = client.post(TABLE, &swap).await;
    assert_eq!(status, 200, "{answer}");
    let client = Client::new(store.lake());
    // `ticks` was 1 in the first file, and what is called so now is 5.0.
    let filter = json!({"type": "lt", "term": "ticks", "value": 2});
    let second: BTreeSet<_> = after.difference(&before).cloned().collect();
    assert_eq!(planned(&client, &json!({"filter": filter})).await, second);
    let then = json!({"filter": filter, "snapshot-id": current, "use-snapshot-schema": true});
    assert_eq!(planned(&client, &then).await, before);
    assert_eq!(planned(&client, &json!({"filter": filter, "snapshot-id": current})).await, after);
}

#[tokio::test]
async fn what_cannot_be_planned_is_said() {
    let (table, store, client) = setup().await;
    append(&table, &[(0, 1, 1.0)]).await.unwrap();
    let (status, answer) = client.post("/v1/namespaces/iot/tables/nope/plan", &json!({})).await;
    assert_eq!((status, error(&answer)), (404, "NoSuchTableException"));
    let (status, answer) = client.post(PLAN, &json!({"snapshot-id": 1})).await;
    assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{answer}");
    let (status, answer) = client.post(PLAN, &json!({"start-snapshot-id": 1, "end-snapshot-id": 2})).await;
    assert_eq!((status, error(&answer)), (406, "UnsupportedOperationException"), "{answer}");
    // The other endpoints of the API's planning aren't there: a plan is complete.
    assert_eq!(client.get(&format!("{PLAN}/1")).await.0, 406);
    assert_eq!(client.post("/v1/namespaces/iot/tables/r/tasks", &json!({"plan-task": "x"})).await.0, 406);

    // A table of another engine with rows that are marked as deleted: its files have rows that are gone.
    let (_, loaded) = client.get(TABLE).await;
    let schema = loaded["metadata"]["schemas"][0].clone();
    let plain = "/v1/namespaces/iot/tables/plain";
    let (status, answer) = client.post("/v1/namespaces/iot/tables", &json!({"name": "plain", "schema": schema})).await;
    assert_eq!(status, 200, "{answer}");
    let metadata: TableMetadata = serde_json::from_value(answer["metadata"].clone()).unwrap();
    let deletes = snapshot(&store.lake(), &metadata, &[(0, 1, 1.0)], "overwrite", Writes::Deletes).await;
    let commit = json!({
        "requirements": [requirement_main(None)],
        "updates": [
            {"action": "add-snapshot", "snapshot": deletes},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": deletes["snapshot-id"]},
        ],
    });
    assert_eq!(client.post(plain, &commit).await.0, 200);
    let (status, answer) = client.post(&format!("{plain}/plan"), &json!({})).await;
    assert_eq!((status, error(&answer)), (406, "UnsupportedOperationException"), "{answer}");
    assert!(message(&answer).contains("delete files"), "{answer}");
}
