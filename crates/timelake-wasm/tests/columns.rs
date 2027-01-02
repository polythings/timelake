//! Columns are found in files by their Iceberg field ids: nested ones next to flat ones, and those that another program
//! renamed, swapped, dropped, or added.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    Float64Builder, Int32Builder, ListBuilder, MapBuilder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, Date32Array, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch,
    StructArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};
use timelake_format::head::built_in;
use timelake_format::head::content::HeadBuilder;
use timelake_format::rows::UTC;
use timelake_wasm::{Collector, FileReader, Head, QuerySpec, Result, TableMeta};

/// 2026-01-01T00:00:00Z in microseconds.
const T0: i64 = 1_767_225_600_000_000;
const MINUTE: i64 = 60_000_000;

fn field(id: i32, name: &str, data_type: DataType) -> Field {
    // Without an id for 0, as some writers leave it out.
    let id = (id != 0).then(|| (PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string()));
    Field::new(name, data_type, true).with_metadata(id.into_iter().collect::<arrow_schema::Metadata>())
}

fn column(id: i32, name: &str, values: ArrayRef) -> (Field, ArrayRef) {
    (field(id, name, values.data_type().clone()), values)
}

fn times(minutes: impl IntoIterator<Item = i64>) -> ArrayRef {
    let times = minutes.into_iter().map(|m| T0 + m * MINUTE);
    Arc::new(TimestampMicrosecondArray::from_iter_values(times).with_timezone(UTC))
}

fn ints(values: &[i32]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn batch(columns: Vec<(Field, ArrayRef)>) -> RecordBatch {
    let (fields, columns): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// A Parquet file of `rows`, with two rows in each row group.
fn file(rows: &RecordBatch) -> Vec<u8> {
    let props = WriterProperties::builder().set_max_row_group_row_count(Some(2)).build();
    let mut writer = ArrowWriter::try_new(vec![], rows.schema(), Some(props)).unwrap();
    writer.write(rows).unwrap();
    writer.into_inner().unwrap()
}

/// The metadata of a table with the series key `device`, field id 2, which has had `schemas`, one after the other.
fn metadata(schemas: &[Value], properties: &Value) -> String {
    let mut all = json!({ "timelake.time-column": "time", "timelake.series-key": "device" });
    all.as_object_mut().unwrap().extend(properties.as_object().unwrap().clone());
    let schemas: Vec<_> =
        schemas.iter().enumerate().map(|(i, f)| json!({ "type": "struct", "schema-id": i, "fields": f })).collect();
    let sorted =
        |id: i32| json!({ "source-id": id, "transform": "identity", "direction": "asc", "null-order": "nulls-first" });
    json!({
        "format-version": 2, "location": "s3://b/t", "current-schema-id": schemas.len() - 1, "schemas": schemas,
        "sort-orders": [{ "order-id": 1, "fields": [sorted(2), sorted(1)] }], "default-sort-order-id": 1,
        "partition-specs": [{ "spec-id": 0, "fields": [
            { "source-id": 1, "field-id": 1000, "name": "time_day", "transform": "day" }] }], "default-spec-id": 0,
        "properties": all, "current-snapshot-id": 1, "snapshots": [{
            "snapshot-id": 1, "timestamp-ms": 0, "manifest-list": "s3://b/t/metadata/snap-1.avro",
            "summary": { "operation": "append", "timelake.last-value-index": "s3://b/t/metadata/lvi-1-u.parquet" },
        }],
    })
    .to_string()
}

fn table(schemas: &[Value]) -> TableMeta {
    TableMeta::parse(&metadata(schemas, &json!({}))).unwrap()
}

/// The same without the first schema, which another program has removed.
fn without_first_schema(schemas: &[Value]) -> TableMeta {
    let mut json: Value = serde_json::from_str(&metadata(schemas, &json!({}))).unwrap();
    json["schemas"].as_array_mut().unwrap().remove(0);
    TableMeta::parse(&json.to_string()).unwrap()
}

/// What the client gets for `spec` from `files`, called `0.parquet`, `1.parquet`, and so on.
fn query(table: &TableMeta, files: &[Vec<u8>], spec: Value) -> Result<Value> {
    let spec: QuerySpec = serde_json::from_value(spec).unwrap();
    table.check(&spec)?;
    let mut collector = Collector::new(spec.clone())?;
    for (i, bytes) in files.iter().enumerate() {
        let mut reader = FileReader::new(table, &format!("{i}.parquet"), bytes.len() as u64, bytes)?;
        for r in reader.plan(&spec)? {
            let range = usize::try_from(r.start).unwrap()..usize::try_from(r.end).unwrap();
            reader.add_range(r.start, bytes[range].to_vec());
        }
        collector.push(&reader)?;
    }
    Ok(serde_json::from_str(&collector.finish()?).unwrap())
}

/// `columns` of every row, by time.
fn rows(table: &TableMeta, files: &[Vec<u8>], columns: &[&str]) -> Value {
    query(table, files, json!({ "timeColumn": table.time_column, "columns": columns })).unwrap()
}

// --- nested columns ----------------------------------------------------------------------------------------------------

/// `time`, then a struct with fields named `device` and `temp`, a list, a map, and only then the columns with these names.
fn nested() -> (TableMeta, Vec<u8>) {
    let numbers = |values: &[f64]| Arc::new(Float64Array::from(values.to_vec())) as ArrayRef;
    let point = StructArray::from(vec![
        (Arc::new(field(10, "device", DataType::Int32)), ints(&[70, 71, 72, 73])),
        (Arc::new(field(11, "temp", DataType::Float64)), numbers(&[-1.0, -2.0, -3.0, -4.0])),
    ]);
    let mut list = ListBuilder::new(Float64Builder::new()).with_field(field(12, "element", DataType::Float64));
    let mut map = MapBuilder::new(None, StringBuilder::new(), Float64Builder::new());
    for i in 0..4 {
        list.append_value([Some(f64::from(i)), None]);
        map.keys().append_value("k");
        map.values().append_value(f64::from(i));
        map.append(true).unwrap();
    }
    let file = file(&batch(vec![
        column(1, "time", times(0..4)),
        column(3, "point", Arc::new(point)),
        column(4, "samples", Arc::new(list.finish())),
        column(5, "labels", Arc::new(map.finish())),
        column(2, "device", ints(&[1, 2, 1, 2])),
        column(6, "temp", numbers(&[20.0, 21.0, 22.0, 23.0])),
    ]));
    let table = table(&[json!([
        { "id": 1, "name": "time", "type": "timestamptz", "required": true },
        { "id": 3, "name": "point", "required": false, "type": { "type": "struct", "fields": [
            { "id": 10, "name": "device", "type": "int", "required": false },
            { "id": 11, "name": "temp", "type": "double", "required": false } ] } },
        { "id": 4, "name": "samples", "required": false, "type": {
            "type": "list", "element-id": 12, "element": "double", "element-required": false } },
        { "id": 5, "name": "labels", "required": false, "type": { "type": "map",
            "key-id": 13, "key": "string", "value-id": 14, "value": "double", "value-required": false } },
        { "id": 2, "name": "device", "type": "int", "required": false },
        { "id": 6, "name": "temp", "type": "double", "required": false },
    ])]);
    (table, file)
}

/// A nested column comes whole, and one after it isn't taken for a field inside it.
#[test]
fn nested_columns_are_read_whole() {
    let (table, file) = nested();
    let files = [file];
    let first = &query(&table, &files, json!({ "timeColumn": "time", "limit": 1 })).unwrap()[0];
    let expected = json!({
        "time": "2026-01-01T00:00:00Z", "point": { "device": 70, "temp": -1.0 }, "samples": [0.0, null],
        "labels": { "k": 0.0 }, "device": 1, "temp": 20.0,
    });
    assert_eq!(first, &expected);
    for name in ["point", "samples", "labels", "device", "temp"] {
        assert_eq!(rows(&table, &files, &[name])[0], json!({ name: expected[name] }), "{name}");
    }
    let latest = json!({ "timeColumn": "time", "latestBy": ["device"], "columns": ["device", "temp", "samples"] });
    let mut latest = query(&table, &files, latest).unwrap().as_array().unwrap().clone();
    latest.sort_by_key(|r| r["device"].as_i64());
    assert_eq!(
        latest,
        [
            json!({ "device": 1, "temp": 22.0, "samples": [2.0, null] }),
            json!({ "device": 2, "temp": 23.0, "samples": [3.0, null] }),
        ]
    );
    let aggs = json!([{ "column": "temp", "op": "max" }]);
    let buckets = json!({ "timeColumn": "time", "bucket": { "every": 2 * MINUTE, "by": ["device"], "aggs": aggs } });
    let max: Vec<_> = query(&table, &files, buckets).unwrap().as_array().unwrap().clone();
    assert_eq!(max.iter().map(|r| r["temp_max"].as_f64().unwrap()).collect::<Vec<_>>(), [20.0, 21.0, 22.0, 23.0]);
}

/// JSON has no other keys than text.
#[test]
fn map_keys_come_as_text() {
    let mut numbers = MapBuilder::new(None, Int32Builder::new(), Float64Builder::new());
    numbers.keys().append_slice(&[0, 7]);
    // As the engine writes its times.
    let mut times =
        MapBuilder::new(None, TimestampMicrosecondBuilder::new().with_timezone("UTC"), Float64Builder::new());
    times.keys().append_slice(&[T0, T0 + MINUTE]);
    numbers.values().append_slice(&[0.5, 1.5]);
    times.values().append_slice(&[0.5, 1.5]);
    numbers.append(true).unwrap();
    times.append(true).unwrap();
    let maps: [(&str, ArrayRef, Value); 2] = [
        ("int", Arc::new(numbers.finish()), json!({ "0": 0.5, "7": 1.5 })),
        ("timestamptz", Arc::new(times.finish()), json!({ "2026-01-01T00:00:00Z": 0.5, "2026-01-01T00:01:00Z": 1.5 })),
    ];
    for (key, map, expected) in maps {
        let ty = json!({ "type": "map", "key-id": 10, "key": key, "value-id": 11, "value": "double",
                         "value-required": false });
        let table = table(&[created_with("m", &ty)]);
        let files = [one_reading(0, "m", map)];
        assert_eq!(rows(&table, &files, &["m"]), json!([{ "m": expected }]));
        let latest = json!({ "timeColumn": "time", "latestBy": ["device"], "columns": ["m"] });
        assert_eq!(query(&table, &files, latest).unwrap(), json!([{ "m": expected }]));
    }
}

/// A filter looks at the column with the name, in the rows and in the statistics of the row groups.
#[test]
fn a_filter_ignores_a_field_with_the_columns_name() {
    let (table, file) = nested();
    let files = [file];
    let of = |series: Value| {
        let spec = json!({ "timeColumn": "time", "series": series, "columns": ["temp"] });
        let rows = query(&table, &files, spec).unwrap();
        rows.as_array().unwrap().iter().map(|r| r["temp"].as_f64().unwrap()).collect::<Vec<_>>()
    };
    assert_eq!(of(json!({ "device": [1] })), [20.0, 22.0]);
    assert_eq!(of(json!({ "device": [70] })), Vec::<f64>::new());
    assert_eq!(of(json!({ "temp": [21.0] })), [21.0]);
}

/// [`created`] with another column, field id 5.
fn created_with(name: &str, ty: &Value) -> Value {
    let mut now = created();
    now.as_array_mut().unwrap().push(json!({ "id": 5, "name": name, "type": ty, "required": false }));
    now
}

/// The type of a struct with these `fields`, all of them ints.
fn struct_type(fields: &[(i32, &str)]) -> Value {
    let field = |&(id, name): &(i32, &str)| json!({ "id": id, "name": name, "type": "int", "required": false });
    json!({ "type": "struct", "fields": fields.iter().map(field).collect::<Vec<_>>() })
}

/// One struct with these `fields`; each value is its field's id and the `minute`.
fn one_struct(fields: &[(i32, &str)], minute: i64) -> StructArray {
    let values = |id: i32| ints(&[id * 100 + i32::try_from(minute).unwrap()]);
    let fields = fields.iter().map(|&(id, name)| (Arc::new(field(id, name, DataType::Int32)), values(id)));
    StructArray::from(fields.collect::<Vec<_>>())
}

/// A file with one reading, which has `value` in the column `name` of [`created_with`].
fn one_reading(minute: i64, name: &str, value: ArrayRef) -> Vec<u8> {
    one_reading_with([1, 2, 3, 4, 5], minute, name, value)
}

/// The same with these field ids for the columns.
fn one_reading_with([time, device, a, b, id]: [i32; 5], minute: i64, name: &str, value: ArrayRef) -> Vec<u8> {
    let one = readings([time, device, a, b], OLD, minute..minute + 1).slice(0, 1);
    let columns = one.schema_ref().fields().iter().zip(one.columns());
    let columns = columns.map(|(f, c)| (f.as_ref().clone(), c.clone())).chain([column(id, name, value)]);
    file(&batch(columns.collect()))
}

/// A struct that got a field, and one of whose fields got another name. An even older file has no struct.
#[test]
fn a_struct_has_the_tables_fields_in_every_row() {
    let (then, now): (&[_], &[_]) = (&[(10, "x")], &[(10, "z"), (11, "y")]);
    let table = table(&[created(), created_with("s", &struct_type(then)), created_with("s", &struct_type(now))]);
    let with = |minute, fields| one_reading(minute, "s", Arc::new(one_struct(fields, minute)));
    let oldest = file(&readings([1, 2, 3, 4], OLD, 0..1).slice(0, 1));
    let files = [oldest, with(1, then), with(2, now)];
    let expected = json!([
        { "a": 1, "s": null },
        { "a": 11, "s": { "z": 1001, "y": null } },
        { "a": 21, "s": { "z": 1002, "y": 1102 } },
    ]);
    assert_eq!(rows(&table, &files, &["a", "s"]), expected);
    let latest = query(&table, &files[..2], json!({ "timeColumn": "time", "latestBy": ["device"] })).unwrap();
    assert_eq!(latest[0]["s"], expected[1]["s"]);
}

/// The same in lists as another writer keeps them.
#[test]
fn structs_in_large_and_fixed_size_lists_have_the_tables_fields() {
    let (then, now): (&[_], &[_]) = (&[(10, "x")], &[(10, "x"), (11, "y")]);
    let list = |fields| {
        let element = struct_type(fields);
        created_with("l", &json!({ "type": "list", "element-id": 6, "element": element, "element-required": false }))
    };
    let table = table(&[list(then), list(now)]);
    let one_in_list = |values: StructArray| {
        let offsets = ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(0)])]).offsets().clone();
        let element = Arc::new(field(6, "element", values.data_type().clone()));
        (Arc::new(ListArray::new(element.clone(), offsets, Arc::new(values), None)) as ArrayRef, element)
    };
    let (old, element) = one_in_list(one_struct(then, 1));
    let new = one_reading(2, "l", one_in_list(one_struct(now, 2)).0);
    for kind in [DataType::LargeList(element.clone()), DataType::FixedSizeList(element, 1)] {
        let old = cast(&old, &kind).unwrap();
        let files = [one_reading(1, "l", old), new.clone()];
        let expected = json!([{ "l": [{ "x": 1001, "y": null }] }, { "l": [{ "x": 1002, "y": 1102 }] }]);
        assert_eq!(rows(&table, &files, &["l"]), expected);
        assert_eq!(rows(&table, &files[..1], &["l"])[0], expected[0]);
    }
}

/// A field that has to have a value can't be null, and there is no value to give.
#[test]
fn a_struct_without_a_required_field_is_an_error() {
    let mut now = struct_type(&[(10, "x"), (11, "q")]);
    now["fields"][1]["required"] = true.into();
    let table = table(&[created_with("s", &struct_type(&[(10, "x")])), created_with("s", &now)]);
    let files = [one_reading(1, "s", Arc::new(one_struct(&[(10, "x")], 1)))];
    let error = query(&table, &files, json!({ "timeColumn": "time" })).unwrap_err().to_string();
    assert_eq!(error, r#"0.parquet: invalid: required column "q" is missing"#);
    assert_eq!(rows(&table, &files, &["a"]), json!([{ "a": 11 }]));
}

/// Files of other writers say `Binary`, where the table's type is `LargeBinary`.
#[test]
fn a_binary_column_that_older_files_lack() {
    let new = one_reading(1, "raw", Arc::new(BinaryArray::from_vec(vec![b"\x00\xff"])));
    let files = [file(&readings([1, 2, 3, 4], OLD, 0..1).slice(0, 1)), new];
    let read = rows(&table(&[created(), created_with("raw", &"binary".into())]), &files, &["device", "raw"]);
    assert_eq!(read, json!([{ "device": 1, "raw": null }, { "device": 1, "raw": "00ff" }]));
}

/// Times of a writer that keeps them in milliseconds or nanoseconds, and what the engine makes of them in the table's
/// microseconds: finer digits are cut off.
fn other_units() -> [(ArrayRef, &'static str); 3] {
    let nanos = |digits| Arc::new(TimestampNanosecondArray::from(vec![T0 * 1000 + digits]).with_timezone(UTC));
    let millis = TimestampMillisecondArray::from(vec![T0 / 1000 + 7]).with_timezone(UTC);
    [
        (Arc::new(millis), "2026-01-01T00:00:00.007Z"),
        (nanos(7_000), "2026-01-01T00:00:00.000007Z"),
        (nanos(7_999), "2026-01-01T00:00:00.000007Z"),
    ]
}

/// Next to a file without the column, next to one in the table's microseconds, and next to both.
#[test]
fn a_time_in_another_unit_is_in_the_tables() {
    let table = table(&[created(), created_with("seen", &"timestamptz".into())]);
    let without = file(&readings([1, 2, 3, 4], OLD, 0..1).slice(0, 1));
    let micros = TimestampMicrosecondArray::from(vec![T0 + 5]).with_timezone(UTC);
    let micros = one_reading(2, "seen", Arc::new(micros));
    for (seen, text) in other_units() {
        let kind = seen.data_type().clone();
        let files = [without.clone(), one_reading(1, "seen", seen), micros.clone()];
        let expected = [json!(null), json!(text), json!("2026-01-01T00:00:00.000005Z")];
        for range in [0..2, 1..3, 0..3] {
            let (files, expected) = (&files[range.clone()], &expected[range.clone()]);
            let read = rows(&table, files, &["seen"]);
            assert_eq!(read, expected.iter().map(|e| json!({ "seen": e })).collect::<Value>(), "{kind} in {range:?}");
            let latest = json!({ "timeColumn": "time", "latestBy": ["device"], "columns": ["seen"] });
            assert_eq!(query(&table, files, latest).unwrap(), json!([{ "seen": expected.last() }]), "{kind}");

            let times: Vec<_> = expected.iter().filter(|e| !e.is_null()).collect();
            let filter = json!({ "timeColumn": "time", "series": { "seen": times }, "columns": ["seen"] });
            let found = query(&table, files, filter).unwrap();
            assert_eq!(found, times.iter().map(|e| json!({ "seen": e })).collect::<Value>(), "{kind} in {range:?}");
        }
    }
}

/// The same for the time that rows are sorted and chosen by.
#[test]
fn the_time_column_in_another_unit_is_in_the_tables() {
    let table = table(&[created()]);
    let micros = file(&readings([1, 2, 3, 4], OLD, 1..2).slice(0, 1));
    for (time, text) in other_units() {
        let kind = time.data_type().clone();
        let other = batch(vec![column(1, "time", time), column(2, "device", ints(&[1])), column(3, "a", ints(&[7]))]);
        let files = [micros.clone(), file(&other)];
        let expected = json!([{ "time": text, "a": 7 }, { "time": "2026-01-01T00:01:00Z", "a": 11 }]);
        assert_eq!(rows(&table, &files, &["time", "a"]), expected, "{kind}");
        let latest = json!({ "timeColumn": "time", "latestBy": ["device"], "columns": ["time", "a"] });
        assert_eq!(query(&table, &files, latest).unwrap(), json!([expected[1]]), "{kind}");
        let early = json!({ "timeColumn": "time", "from": T0, "to": T0 + MINUTE, "columns": ["time", "a"] });
        assert_eq!(query(&table, &files, early).unwrap(), json!([expected[0]]), "{kind}");
    }
}

/// A year that microseconds can't hold isn't a missing value.
#[test]
fn a_time_that_the_tables_unit_cannot_hold_is_an_error() {
    let table = table(&[created(), created_with("seen", &"timestamptz".into())]);
    let seen = TimestampMillisecondArray::from(vec![i64::MAX / 10]).with_timezone(UTC);
    let files = [one_reading(1, "seen", Arc::new(seen))];
    let error = query(&table, &files, json!({ "timeColumn": "time" })).unwrap_err().to_string();
    assert!(error.starts_with("0.parquet: ") && error.contains("seen"), "{error}");
    assert_eq!(rows(&table, &files, &["a"]), json!([{ "a": 11 }]));
}

/// A file that doesn't have the column says nothing about its type, so it fits any other file: here one with dates
/// from before the column became a timestamp, which come as they are (#345).
#[test]
fn a_file_without_a_column_fits_one_with_another_type() {
    let day = |kind: &str| created_with("day", &kind.into());
    let table = table(&[created(), day("date"), day("timestamp")]);
    let without = |minute: i64| file(&readings([1, 2, 3, 4], OLD, minute..minute + 1).slice(0, 1));
    let dates = one_reading(1, "day", Arc::new(Date32Array::from(vec![20_454])));
    let all = [without(0), dates, without(2)];
    for range in [0..2, 1..3, 0..3] {
        let expected = [json!(null), json!("2026-01-01"), json!(null)];
        let expected = &expected[range.clone()];
        let read = rows(&table, &all[range.clone()], &["day"]);
        assert_eq!(read, expected.iter().map(|e| json!({ "day": e })).collect::<Value>(), "{range:?}");
        let latest = json!({ "timeColumn": "time", "latestBy": ["device"], "columns": ["day"] });
        let latest = query(&table, &all[range.clone()], latest).unwrap();
        assert_eq!(latest, json!([{ "day": expected.last() }]), "{range:?}");
    }
}

// --- changed columns ---------------------------------------------------------------------------------------------------

/// Field ids: 1 `time`, 2 `device`, 3 `a`, 4 `b`.
fn created() -> Value {
    json!([
        { "id": 1, "name": "time", "type": "timestamptz", "required": true },
        { "id": 2, "name": "device", "type": "int", "required": false },
        { "id": 3, "name": "a", "type": "int", "required": false },
        { "id": 4, "name": "b", "type": "int", "required": false },
    ])
}

/// Two devices at each of `minutes`: `a` is 10 times the minute and the device, `b` ten times `a`, under `names`.
fn readings(ids: [i32; 4], names: [&str; 4], minutes: std::ops::Range<i64>) -> RecordBatch {
    let rows: Vec<(i64, i32)> = minutes.flat_map(|m| [(m, 1), (m, 2)]).collect();
    let a: Vec<i32> = rows.iter().map(|&(m, d)| i32::try_from(m).unwrap() * 10 + d).collect();
    batch(vec![
        column(ids[0], names[0], times(rows.iter().map(|r| r.0))),
        column(ids[1], names[1], ints(&rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        column(ids[2], names[2], ints(&a)),
        column(ids[3], names[3], ints(&a.iter().map(|a| 10 * a).collect::<Vec<_>>())),
    ])
}

const OLD: [&str; 4] = ["time", "device", "a", "b"];

/// The table and the file from before `change`.
fn changed(change: impl FnOnce(&mut Vec<Value>)) -> (TableMeta, Vec<u8>) {
    let mut now = created();
    change(now.as_array_mut().unwrap());
    (table(&[created(), now]), file(&readings([1, 2, 3, 4], OLD, 0..2)))
}

type Change = fn(&mut Vec<Value>);

/// Whatever a column is called now, it has its own values, also in a filter; a new one is null.
#[test]
fn values_stay_in_their_columns() {
    // What `device` 2 at minute 1 has in the columns with these field ids.
    let values = [(2, json!(2)), (3, json!(12)), (4, json!(120))];
    let changes: [(&str, Change); 10] = [
        ("added", |f| f.push(json!({ "id": 100, "name": "c", "type": "int", "required": false }))),
        ("widened", |f| f[2]["type"] = "long".into()),
        ("dropped", |f| drop(f.remove(2))),
        ("renamed", |f| f[2]["name"] = "x".into()),
        ("swapped", |f| (f[2]["name"], f[3]["name"]) = ("b".into(), "a".into())),
        ("swapped and widened", |f| {
            (f[2]["name"], f[3]["name"], f[2]["type"]) = ("b".into(), "a".into(), "long".into());
        }),
        ("dropped and added again", |f| {
            f[2] = json!({ "id": 100, "name": "a", "type": "int", "required": false });
        }),
        ("renamed to a dropped one's name", |f| {
            f.remove(2);
            f[2]["name"] = "a".into();
        }),
        ("series key swapped", |f| (f[1]["name"], f[2]["name"]) = ("a".into(), "device".into())),
        ("keys renamed", |f| (f[0]["name"], f[1]["name"]) = ("ts".into(), "dev".into())),
    ];
    for (what, change) in changes {
        let (table, file) = changed(change);
        let files = [file];
        let time = table.schema[0].name.clone();
        let mut expected = json!({ &time: "2026-01-01T00:01:00Z" });
        for f in &table.schema[1..] {
            expected[&f.name] = values.iter().find(|(id, _)| *id == f.id).map_or(Value::Null, |(_, v)| v.clone());
        }
        let all = query(&table, &files, json!({ "timeColumn": time })).unwrap();
        assert_eq!((all.as_array().unwrap().len(), &all[3]), (4, &expected), "{what}");
        for f in &table.schema[1..] {
            let (name, value) = (&f.name, &expected[&f.name]);
            assert_eq!(rows(&table, &files, &[name])[3], json!({ name: value }), "{what}: {name}");
            let filtered =
                query(&table, &files, json!({ "timeColumn": time, "from": T0 + MINUTE, "series": { name: [value] } }));
            let found = if value.is_null() { json!([]) } else { json!([expected]) };
            assert_eq!(filtered.unwrap(), found, "{what}: {name}");
        }
        assert_eq!(table.series_key, [table.schema[1].name.as_str()], "{what}");
        let latest =
            json!({ "timeColumn": time, "latestBy": table.series_key, "series": { &table.series_key[0]: [2] } });
        assert_eq!(query(&table, &files, latest).unwrap(), json!([expected]), "{what}");
    }
}

/// Files from before and after a change give one result, also if a group's column is new or has a wider type.
#[test]
fn files_from_before_and_after_a_change_go_together() {
    let (table, old) = changed(|f| {
        f.push(json!({ "id": 100, "name": "site", "type": "long", "required": false }));
        (f[1]["type"], f[2]["name"], f[3]["name"]) = ("long".into(), "b".into(), "a".into());
    });
    let site: ArrayRef = Arc::new(Int64Array::from(vec![7, 8]));
    let new = file(&batch(vec![
        column(1, "time", times([5, 5])),
        column(2, "device", Arc::new(Int64Array::from(vec![1, 1 << 40]))),
        column(3, "b", ints(&[51, 52])),
        column(4, "a", ints(&[510, 520])),
        column(100, "site", site),
    ]));
    let aggs = json!([{ "column": "a", "op": "sum" }, { "column": "*", "op": "count" }]);
    let buckets = json!({ "timeColumn": "time", "bucket": { "every": 60 * MINUTE, "by": ["site"], "aggs": aggs } });
    let bucket = "2026-01-01T00:00:00Z";
    let expected = json!([
        { "bucket": bucket, "site": null, "a_sum": 260.0, "count": 4 },
        { "bucket": bucket, "site": 7, "a_sum": 510.0, "count": 1 },
        { "bucket": bucket, "site": 8, "a_sum": 520.0, "count": 1 },
    ]);
    let files = [old, new];
    assert_eq!(query(&table, &files, buckets).unwrap(), expected);

    let latest =
        query(&table, &files, json!({ "timeColumn": "time", "latestBy": ["device"], "columns": ["device", "b"] }));
    let mut latest = latest.unwrap().as_array().unwrap().clone();
    latest.sort_by_key(|r| r["device"].as_i64());
    let expected =
        [json!({ "device": 1, "b": 51 }), json!({ "device": 2, "b": 12 }), json!({ "device": 1_i64 << 40, "b": 52 })];
    assert_eq!(latest, expected);
}

/// A file without field ids: the name mapping decides, else a name counts if it has always meant the same column. A
/// query that needs another one is an error.
#[test]
fn a_file_without_field_ids() {
    let mut swapped = created();
    (swapped[2]["name"], swapped[3]["name"]) = ("b".into(), "a".into());
    let files = [file(&readings([0; 4], OLD, 0..1))];
    let first = |table: &TableMeta, column: &str| rows(table, &files, &[column])[0][column].clone();
    let refused = |table: &TableMeta, spec: Value| {
        let error = query(table, &files, spec).unwrap_err().to_string();
        assert!(error.starts_with("0.parquet") && error.contains("schema.name-mapping.default"), "{error}");
        error
    };
    assert_eq!(first(&table(&[created()]), "a"), json!(1), "the names never changed");
    let mut renamed = created();
    renamed[2]["name"] = "x".into();
    assert_eq!(first(&table(&[created(), renamed]), "x"), json!(1), "no other column was called `a`");

    // The file could be from before or after the swap.
    let unclear = table(&[created(), swapped.clone()]);
    for column in ["a", "b"] {
        let error = refused(&unclear, json!({ "timeColumn": "time", "columns": [column] }));
        assert!(error.contains(&format!("which of its columns is {column:?}")), "{error}");
        refused(&unclear, json!({ "timeColumn": "time", "columns": ["device"], "series": { column: [1] } }));
    }
    refused(&unclear, json!({ "timeColumn": "time" }));
    assert_eq!(first(&unclear, "device"), json!(1), "it has had its name all along");
    let names = OLD.iter().zip(1..).map(|(name, id)| json!({ "field-id": id, "names": [name] }));
    let mapping = json!({ "schema.name-mapping.default": Value::Array(names.collect()).to_string() });
    let mapped = |now: Value| TableMeta::parse(&metadata(&[created(), now], &mapping)).unwrap();
    assert_eq!(first(&mapped(swapped), "a"), json!(10));

    let mut keys = created();
    (keys[1]["name"], keys[2]["name"]) = ("a".into(), "device".into());
    refused(&table(&[created(), keys.clone()]), json!({ "timeColumn": "time", "latestBy": ["a"], "columns": ["b"] }));
    assert_eq!(first(&mapped(keys), "a"), json!(1), "the series key, called `a` now");
}

/// The same inside a struct, whether the columns have field ids or not.
#[test]
fn a_struct_without_field_ids() {
    let with = |fields: &[(i32, &str)]| created_with("s", &struct_type(fields));
    let created = with(&[(10, "x"), (11, "y")]);
    let another = with(&[(10, "x"), (11, "y"), (12, "z")]);
    let swapped = with(&[(10, "y"), (11, "x")]);
    let inside = json!([{ "field-id": 10, "names": ["x"] }, { "field-id": 11, "names": ["y"] }]);
    let mapping = json!([{ "field-id": 5, "names": ["s"], "fields": inside }]).to_string();
    let mapped = metadata(&[created.clone(), swapped.clone()], &json!({ "schema.name-mapping.default": mapping }));
    let one = StructArray::from(vec![
        (Arc::new(field(0, "x", DataType::Int32)), ints(&[1])),
        (Arc::new(field(0, "y", DataType::Int32)), ints(&[2])),
    ]);
    for ids in [[1, 2, 3, 4, 5], [0; 5]] {
        let files = [one_reading_with(ids, 0, "s", Arc::new(one.clone()))];
        for (what, table, expected) in [
            ("never changed", table(std::slice::from_ref(&created)), json!({ "x": 1, "y": 2 })),
            ("a new field", table(&[created.clone(), another.clone()]), json!({ "x": 1, "y": 2, "z": null })),
            ("mapped", TableMeta::parse(&mapped).unwrap(), json!({ "y": 1, "x": 2 })),
        ] {
            assert_eq!(rows(&table, &files, &["s"]), json!([{ "s": expected }]), "{what}, {ids:?}");
        }
        let swapped = table(&[created.clone(), swapped.clone()]);
        let error = query(&swapped, &files, json!({ "timeColumn": "time" })).unwrap_err().to_string();
        assert!(error.starts_with("0.parquet") && error.contains(r#"which of its columns is "s""#), "{error}");
        assert_eq!(rows(&swapped, &files, &["a"]), json!([{ "a": 1 }]), "{ids:?}");
    }
}

/// The name mapping gives a field inside a struct two names. By the older one it was null.
#[test]
fn a_field_with_two_names_in_the_mapping() {
    let inside = json!([{ "field-id": 10, "names": ["x", "old_x"] }, { "field-id": 11, "names": ["y"] }]);
    let mapping = json!([{ "field-id": 5, "names": ["s"], "fields": inside }]).to_string();
    let created = created_with("s", &struct_type(&[(10, "x"), (11, "y")]));
    let table = metadata(&[created], &json!({ "schema.name-mapping.default": mapping }));
    let table = TableMeta::parse(&table).unwrap();
    let one = StructArray::from(vec![
        (Arc::new(field(0, "old_x", DataType::Int32)), ints(&[1])),
        (Arc::new(field(0, "y", DataType::Int32)), ints(&[2])),
    ]);
    for ids in [[1, 2, 3, 4, 5], [0; 5]] {
        let files = [one_reading_with(ids, 0, "s", Arc::new(one.clone()))];
        assert_eq!(rows(&table, &files, &["s"]), json!([{ "s": { "x": 1, "y": 2 } }]), "{ids:?}");
    }
}

/// Field ids on some of the columns only: the others can be any column that has had their name, but none that has an id.
#[test]
fn a_file_with_some_field_ids() {
    let mut swapped = created();
    (swapped[2]["name"], swapped[3]["name"]) = ("b".into(), "a".into());
    let table = table(&[created(), swapped]);
    let files = [file(&readings([1, 2, 3, 0], OLD, 0..1))];
    assert_eq!(rows(&table, &files, &["device", "b"])[0], json!({ "device": 1, "b": 1 }), "it was called `a`");
    let error = query(&table, &files, json!({ "timeColumn": "time", "columns": ["a"] })).unwrap_err().to_string();
    assert!(error.contains(r#"which of its columns is "a""#), "{error}");
}

/// If the metadata has lost a schema, a name can have meant any column in it. The field ids still tell.
#[test]
fn a_file_from_before_a_lost_schema() {
    let mut renamed = created();
    renamed[2]["name"] = "x".into();
    let table = without_first_schema(&[created(), renamed]);
    let file = |ids| [file(&readings(ids, OLD, 0..1))];
    assert_eq!(rows(&table, &file([1, 2, 3, 4]), &["device", "x"])[0], json!({ "device": 1, "x": 1 }));
    for column in ["device", "x"] {
        let spec = json!({ "timeColumn": "time", "columns": [column] });
        let error = query(&table, &file([0; 4]), spec).unwrap_err().to_string();
        assert!(error.contains("doesn't tell which of its columns"), "{error}");
    }
}

/// The index in a head has the names it was written with.
#[test]
fn the_index_in_a_head_has_the_tables_columns() {
    let mut now = created();
    (now[2]["name"], now[2]["type"], now[3]["name"]) = ("low".into(), "long".into(), "high".into());
    let spec = json!({ "timeColumn": "time", "series": { "device": [2] } });
    let mut collector = Collector::new(serde_json::from_value(spec).unwrap()).unwrap();
    let index = readings([1, 2, 3, 4], OLD, 0..1);
    collector.push_batch(&head(&[created(), now], &index).last_values.unwrap()).unwrap();
    let rows: Value = serde_json::from_str(&collector.finish().unwrap()).unwrap();
    assert_eq!(rows, json!([{ "time": "2026-01-01T00:00:00Z", "device": 2, "low": 2, "high": 20 }]));
}

/// The head of a table that has had `schemas`, with the last-value index `index`.
fn head(schemas: &[Value], index: &RecordBatch) -> Head {
    let json = metadata(schemas, &json!({}));
    let mut head = HeadBuilder::new(1, built_in("arrow").unwrap(), json, &[], 1 << 20).unwrap();
    assert!(head.last_values(index).unwrap());
    Head::parse(&head.finish().unwrap()).unwrap()
}

/// Timelake 0.7.0 goes on with an index by the names of its columns. If one has belonged to two of
/// them, the index can lack devices, or have another column's values for a device that has sent
/// nothing since.
#[test]
fn an_index_that_may_be_wrong_is_not_read() {
    let now = |change: Change| {
        let mut fields = created();
        change(fields.as_array_mut().unwrap());
        fields
    };
    let renamed = now(|f| (f[1]["name"], f[3]["name"]) = ("dev".into(), "c".into()));
    let swapped = now(|f| (f[2]["name"], f[3]["name"]) = ("b".into(), "a".into()));
    let another = |f: &mut Vec<Value>| f.push(json!({ "id": 5, "name": "b", "type": "int", "required": false }));
    let given_away = now(|f| f[3]["name"] = "c".into());
    let mut taken = given_away.clone();
    another(taken.as_array_mut().unwrap());
    let mut again = created();
    again.as_array_mut().unwrap().pop();
    another(again.as_array_mut().unwrap());
    for (schemas, read) in [
        (vec![created()], true),
        // 0.7.0 stops with an error at a name it doesn't find.
        (vec![created(), renamed.clone()], true),
        (vec![created(), swapped.clone()], false),
        // In between, an older version may have written to the table.
        (vec![created(), swapped, created()], false),
        (vec![created(), now(|f| (f[1]["name"], f[2]["name"]) = ("a".into(), "device".into()))], false),
        (vec![created(), again], false),
        (vec![created(), given_away, taken], false),
    ] {
        let head = head(&schemas, &readings([1, 2, 3, 4], OLD, 0..1));
        assert_eq!((head.meta.last_value_index.is_some(), head.last_values.is_some()), (read, read), "{schemas:?}");
    }
    // The names of then aren't known.
    assert_eq!(without_first_schema(&[created(), renamed]).last_value_index, None);
}

/// After a swap, 0.7.0 moves the values of a device that sends nothing to the other column in the index.
#[test]
fn a_device_that_has_sent_nothing_since_a_swap_keeps_its_values() {
    const NEW: [&str; 4] = ["time", "device", "b", "a"];
    let mut swapped = created();
    (swapped[2]["name"], swapped[3]["name"]) = ("b".into(), "a".into());
    let index = batch(vec![
        column(1, "time", times([1, 0])),
        column(2, "device", ints(&[1, 2])),
        column(3, "b", ints(&[11, 20])),
        column(4, "a", ints(&[110, 2])),
    ]);
    let head = head(&[created(), swapped], &index);
    let files = [readings([1, 2, 3, 4], OLD, 0..1), readings([1, 2, 3, 4], NEW, 1..2).slice(0, 1)].map(|r| file(&r));
    // As the client does: from the index if there is one.
    let spec = json!({ "timeColumn": "time", "latestBy": ["device"], "columns": ["device", "a", "b"] });
    let mut latest = match &head.last_values {
        Some(index) => {
            let mut collector = Collector::new(serde_json::from_value(spec).unwrap()).unwrap();
            collector.push_batch(index).unwrap();
            serde_json::from_str(&collector.finish().unwrap()).unwrap()
        }
        None => query(&head.meta, &files, spec).unwrap(),
    };
    latest.as_array_mut().unwrap().sort_by_key(|r| r["device"].as_i64());
    assert_eq!(latest, json!([{ "device": 1, "a": 110, "b": 11 }, { "device": 2, "a": 20, "b": 2 }]));
}

/// A query on a column that isn't there is an error, not an empty result.
#[test]
fn columns_the_table_lacks_are_errors() {
    let check = |table: &TableMeta, spec: Value| {
        table.check(&serde_json::from_value(spec).unwrap()).map_err(|e| e.to_string()).err().unwrap_or_default()
    };
    let same = table(&[created()]);
    assert_eq!(check(&same, json!({ "timeColumn": "time", "series": { "device": [1] }, "columns": ["b"] })), "");
    let bucket = json!({ "every": 1, "by": ["device"], "aggs": [{ "column": "*", "op": "count" }] });
    assert_eq!(check(&same, json!({ "timeColumn": "time", "bucket": bucket })), "");
    for bad in [
        json!({ "timeColumn": "tme" }),
        json!({ "series": { "devices": [1] } }),
        json!({ "columns": ["w"] }),
        json!({ "timeColumn": "time", "latestBy": ["tag"] }),
        json!({ "timeColumn": "time", "bucket": { "every": 1, "aggs": [{ "column": "w", "op": "sum" }] } }),
    ] {
        let err = check(&same, bad.clone());
        assert!(err.contains("has no column"), "{bad}: {err}");
    }
}

/// Of two series with a reading of the same time, one would count as a copy of the other. 0.7.0 goes by the names in the
/// settings, so its last-value index can lack a series.
#[test]
fn an_unknown_key_is_an_error() {
    let dropped = changed(|f| drop(f.remove(1))).0;
    let again = changed(|f| f[1]["id"] = 100.into()).0;
    let other = TableMeta::parse(&metadata(&[created()], &json!({ "timelake.series-key": "b" }))).unwrap();
    let dropped_why = "another program has dropped";
    for (table, why) in [(dropped, dropped_why), (again, dropped_why), (other, "timelake alter")] {
        let spec: QuerySpec = serde_json::from_value(json!({ "columns": ["a"] })).unwrap();
        let err = table.check(&spec).unwrap_err().to_string();
        assert!(err.contains(why), "{err}");
        assert_eq!(table.last_value_index, None, "{why}");
    }
}

/// A type without an Arrow form only stands in the way of its own column.
#[test]
fn a_column_of_an_unknown_type_is_left_out() {
    let mut schema = created();
    schema[3]["type"] = "variant".into();
    let table = table(&[schema]);
    let files = [file(&readings([1, 2, 3, 4], OLD, 0..1).project(&[0, 1, 2]).unwrap())];
    let row = json!({ "time": "2026-01-01T00:00:00Z", "device": 1, "a": 1 });
    assert_eq!(query(&table, &files, json!({ "timeColumn": "time", "limit": 1 })).unwrap(), json!([row]));
    let err = query(&table, &files, json!({ "columns": ["b"] })).unwrap_err().to_string();
    assert!(err.contains(r#"column "b" has the type variant"#), "{err}");
}

/// The names and types that `info` gives are those of now.
#[test]
fn the_metadata_has_the_names_of_now() {
    let (table, _) = changed(|f| (f[0]["name"], f[1]["name"]) = ("ts".into(), "dev".into()));
    assert_eq!((table.time_column.as_deref(), table.series_key.as_slice()), (Some("ts"), &["dev".to_string()][..]));
    let names: HashMap<i32, String> = table.schema.into_iter().map(|f| (f.id, f.name)).collect();
    assert_eq!(names[&2], "dev");
}
