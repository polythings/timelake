use std::io::Write as _;
use std::sync::Arc;

use timelake::arrow::array::{Array, ArrayRef, AsArray, Int32Array, Int64Array, StringArray, UnionArray};
use timelake::arrow::datatypes::{
    DataType, Field, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType, UnionFields,
};
use timelake::arrow::ipc::reader::StreamReader;
use timelake::arrow::ipc::writer::StreamWriter;
use timelake::arrow::util::pretty::pretty_format_batches;

use super::*;

const SCHEMA: &str = "time:timestamptz, device:string, value:double, count:int";

fn decoder(yaml: &str) -> Decoder {
    let config: DecodeConfig = yaml_serde::from_str(yaml).unwrap();
    Decoder::new("test", &config, &timelake::parse_schema(SCHEMA).unwrap(), None).unwrap()
}

fn json(decoder: &Decoder, text: &str) -> Decoded {
    decoder.decode(&Payload::Json(Bytes::copy_from_slice(text.as_bytes())))
}

fn ndjson(decoder: &Decoder, text: &[u8]) -> Decoded {
    decoder.decode(&Payload::Ndjson(Bytes::copy_from_slice(text)))
}

/// The single record's value in `column`, or why it was rejected.
fn one(decoder: &Decoder, column: &str, value: &str) -> Result<String, String> {
    let mut out = json(decoder, &format!("{{\"{column}\": {value}}}"));
    if let Some(rejected) = out.rejected.pop() {
        return Err(rejected.reason);
    }
    let rows = out.rows[0].project(&[out.rows[0].schema().index_of(column).unwrap()]).unwrap();
    let table = pretty_format_batches(&[rows]).unwrap().to_string();
    Ok(table.lines().nth(3).unwrap().trim_matches(['|', ' ']).to_string())
}

fn rows(decoded: &Decoded) -> usize {
    decoded.rows.iter().map(RecordBatch::num_rows).sum()
}

#[test]
fn reads_an_object_or_an_array() {
    let d = decoder("{}");
    let record = r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1.5, "count": 3}"#;
    let single = json(&d, record);
    let row = &single.rows[0];
    assert_eq!(row.column(0).as_primitive::<TimestampMicrosecondType>().value(0), 1_767_225_600_000_000);
    assert_eq!(row.column(1).as_string::<i32>().value(0), "a");
    assert_eq!(row.column(2).as_primitive::<Float64Type>().value(0).to_bits(), 1.5_f64.to_bits());
    assert_eq!(row.column(3).as_primitive::<Int32Type>().value(0), 3);
    assert_eq!(rows(&json(&d, &format!("[{record}, {record}]"))), 2);
    assert_eq!(rows(&json(&d, "[]")), 0);
}

/// One bad line costs one record: the others are read, and each dead letter has its line, the
/// reason and the text as it arrived.
#[test]
fn bad_lines_are_rejected_alone() {
    let d = decoder("{}");
    let mut body = vec![];
    for line in [
        &br#"{"device": "a", "count": 1}"#[..],
        br#"{"device": "b", "count": "many"}"#,
        b"",
        b"not json",
        b"[1, 2]",
        b"\xff\xfe",
        br#"{"device": "c", "tmp": 1}"#,
        br#"{"device": "d", "count": 4}"#,
    ] {
        body.write_all(line).unwrap();
        body.write_all(b"\r\n").unwrap();
    }
    let out = ndjson(&d, &body);
    assert_eq!(out.rows[0].column(1).as_string::<i32>().iter().flatten().collect::<Vec<_>>(), ["a", "d"]);
    let found: Vec<_> = out.rejected.iter().map(|r| (r.record, r.reason.as_str())).collect();
    assert_eq!(found[0], (Some(1), "column \"count\": \"many\" isn't a number, or has too many digits"));
    assert!(found[1].0 == Some(3) && found[1].1.starts_with("not a JSON object"), "{found:?}");
    assert!(found[2].0 == Some(4) && found[2].1.contains("a JSON object"), "{found:?}");
    assert_eq!(found[3], (Some(5), "not UTF-8 text"));
    assert_eq!(found[4], (Some(6), "field \"tmp\" has no column"));
    assert_eq!(found.len(), 5);
    assert_eq!(out.rejected[1].payload.as_ref(), b"not json");
    assert_eq!(out.rejected[3].payload.as_ref(), b"\xff\xfe");
}

/// A value is stored as it was written or not at all: nothing is rounded or cut to fit.
#[test]
fn numbers_keep_their_value() {
    let d = decoder("schema: 'i:int, l:long, d:double, f:float, p:decimal(6,2), s:string, b:boolean'");
    assert_eq!(one(&d, "l", "9007199254740993").unwrap(), "9007199254740993");
    assert_eq!(one(&d, "i", "3.0").unwrap(), "3");
    assert_eq!(one(&d, "i", "\"12\"").unwrap(), "12");
    assert!(one(&d, "i", "3.7").unwrap_err().ends_with("3.7 isn't a whole number"));
    assert!(one(&d, "i", "2147483648").unwrap_err().ends_with("out of range for the column"));
    assert!(one(&d, "i", "true").unwrap_err().ends_with("isn't a number"));
    assert_eq!(one(&d, "p", "1234.50").unwrap(), "1234.50");
    assert!(one(&d, "p", "1.005").unwrap_err().ends_with("more than 2 digits after the point"));
    assert!(one(&d, "p", "12345.00").unwrap_err().ends_with("more than 6 digits"));
    assert!(one(&d, "d", "1e999").unwrap_err().ends_with("out of range for the column"));
    assert!(one(&d, "f", "1e39").unwrap_err().ends_with("out of range for the column"));
    assert_eq!(one(&d, "d", "\"NaN\"").unwrap(), "NaN");
    assert_eq!(one(&d, "s", "1.10").unwrap(), "1.10");
    assert_eq!(one(&d, "s", r#"{"a": [1,  2]}"#).unwrap(), r#"{"a": [1,  2]}"#);
    assert_eq!(one(&d, "s", r#""caf\u00e9 \n""#).unwrap().chars().next(), Some('c'));
    assert_eq!(one(&d, "b", "\"true\"").unwrap(), "true");
    assert!(one(&d, "b", "1").unwrap_err().ends_with("1 isn't true or false"));
    assert_eq!(one(&d, "i", "null").unwrap(), "");
}

#[test]
fn times_and_bytes() {
    let schema = "schema: 't:timestamptz, d:date, h:time, u:uuid, b:binary'";
    let d = decoder(schema);
    assert_eq!(one(&d, "t", "\"2026-01-01T01:00:00.123456789+01:00\"").unwrap(), "2026-01-01T00:00:00.123456Z");
    assert_eq!(one(&d, "t", "\"2026-01-01 00:00:00\"").unwrap(), "2026-01-01T00:00:00Z");
    assert!(one(&d, "t", "\"yesterday\"").unwrap_err().contains("isn't a time such as"));
    assert!(one(&d, "t", "1767225600").unwrap_err().contains("decode.time_unit"));
    assert_eq!(one(&d, "d", "\"2026-01-31\"").unwrap(), "2026-01-31");
    assert_eq!(one(&d, "h", "\"13:45:00\"").unwrap(), "13:45:00");
    assert_eq!(one(&d, "b", "\"aGk=\"").unwrap(), "6869");
    assert!(one(&d, "b", "\"hi!\"").unwrap_err().contains("isn't base64"));
    assert_eq!(one(&d, "u", "\"67e55044-10b1-426f-9247-bb680e5fe0c8\"").unwrap(), "67e5504410b1426f9247bb680e5fe0c8");
    for (unit, number) in
        [("s", "1767225600.5"), ("ms", "1767225600500"), ("us", "1767225600500000"), ("ns", "1767225600500000999")]
    {
        let d = decoder(&format!("{schema}\ntime_unit: {unit}"));
        assert_eq!(one(&d, "t", number).unwrap(), "2026-01-01T00:00:00.500Z", "{unit}");
    }
    let seconds = decoder(&format!("{schema}\ntime_unit: s"));
    assert!(one(&seconds, "t", "1e30").unwrap_err().contains("out of range"));
}

#[test]
fn fields_are_renamed_filled_and_ignored_as_configured() {
    let d = decoder("{rename: {temp: value}, set: {device: plant-1, count: 7}, unknown_fields: ignore}");
    let out = json(&d, r#"[{"temp": 1.5, "x": 1}, {"value": 2, "device": "own"}, {"temp": 1, "value": 2}]"#);
    let row = &out.rows[0];
    assert_eq!(row.column(1).as_string::<i32>().iter().flatten().collect::<Vec<_>>(), ["plant-1", "own"]);
    assert_eq!(row.column(3).as_primitive::<Int32Type>().values().as_ref(), [7, 7]);
    assert_eq!(out.rejected[0].reason, "column \"value\" has two values in the record");
    let config = |yaml: &str| {
        let config: DecodeConfig = yaml_serde::from_str(yaml).unwrap();
        Decoder::new("in", &config, &timelake::parse_schema(SCHEMA).unwrap(), None).unwrap_err().to_string()
    };
    assert!(config("{rename: {temp: valeu}}").contains("\"valeu\""));
    assert!(config("{rename: {count: value}}").contains("is a column itself"));
    assert!(config("{set: {count: many}}").contains("decode.set"));
}

/// A record without a required column, and one that gives a field twice, are rejected.
#[test]
fn required_columns_need_a_value() {
    let table = Schema::new(vec![
        Field::new("device", DataType::Utf8, false),
        Field::new("count", DataType::Int64, true),
        Field::new("ingest_time", DataType::Int64, false),
    ]);
    let d = Decoder::new("test", &DecodeConfig::default(), &table, Some("ingest_time")).unwrap();
    let out = json(&d, r#"[{"count": 1}, {"device": null}, {"device": "a"}, {"device": "a", "device": "b"}]"#);
    let reasons: Vec<_> = out.rejected.iter().map(|r| r.reason.as_str()).collect();
    assert_eq!(
        reasons,
        [
            "column \"device\" has no value",
            "column \"device\" has no value",
            "column \"device\" has two values in the record",
        ]
    );
    assert_eq!(rows(&out), 1);
}

fn arrow_batch() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("device", Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as _),
        ("count", Arc::new(Int64Array::from(vec![1, i64::MAX, 3, i64::MIN])) as _),
    ])
    .unwrap()
}

/// Arrow rows are converted without losing anything; the ones that can't be are found by halving.
#[test]
fn arrow_rows_that_do_not_fit_are_rejected_alone() {
    let d = decoder("{set: {value: 0.5}}");
    let mut ipc = StreamWriter::try_new(vec![], &arrow_batch().schema()).unwrap();
    ipc.write(&arrow_batch()).unwrap();
    ipc.write(&arrow_batch()).unwrap();
    let out = d.decode(&Payload::ArrowIpc(ipc.into_inner().unwrap().into()));
    let counts: Vec<i32> =
        out.rows.iter().flat_map(|b| b.column(3).as_primitive::<Int32Type>().values().to_vec()).collect();
    assert_eq!(counts, [1, 3, 1, 3]);
    assert!(out.rows.iter().all(|b| b.column(2).null_count() == 0));
    assert_eq!(out.rows.len(), 2, "the pieces of a batch are put together again");
    assert_eq!(out.rejected.iter().map(|r| r.record).collect::<Vec<_>>(), [Some(1), Some(3), Some(5), Some(7)]);
    assert_eq!(out.records, [0, 2, 4, 6]);
    let letter = std::str::from_utf8(&out.rejected[0].payload).unwrap();
    assert_eq!(letter.trim_end(), format!(r#"{{"device":"b","count":{}}}"#, i64::MAX));
}

/// What is wrong with the whole batch is one dead letter with all its rows, not one per row.
#[test]
fn arrow_batches_that_do_not_fit_are_rejected_whole() {
    let d = decoder("{}");
    let extra = RecordBatch::try_from_iter([("nope", Arc::new(Int32Array::from(vec![1, 2, 3])) as _)]).unwrap();
    let out = d.decode(&Payload::Arrow(vec![extra, arrow_batch().slice(0, 1)]));
    assert_eq!((out.rejected.len(), out.rejected[0].records, out.rejected[0].record), (1, 3, Some(0)));
    assert!(out.rejected[0].reason.contains("\"nope\""));
    assert_eq!(out.rows[0].column(3).as_primitive::<Int32Type>().value(0), 1);
    let garbage = d.decode(&Payload::ArrowIpc(Bytes::from_static(b"garbage")));
    assert!(garbage.rejected[0].reason.starts_with("not an Arrow IPC stream"));
    assert_eq!(garbage.rejected[0].payload.as_ref(), b"garbage");
}

#[test]
fn a_longer_column_type_is_kept() {
    let d = decoder("schema: 'device:string, count:long'");
    let out = d.decode(&Payload::Arrow(vec![arrow_batch()]));
    assert_eq!(out.rows[0].column(1).as_primitive::<Int64Type>().value(1), i64::MAX);
    assert_eq!(out.rejected, []);
}

/// Records found at fault later are taken from the payload again, whatever form it has.
#[test]
fn a_payload_gives_its_records_back() {
    let mut ipc = StreamWriter::try_new(vec![], &arrow_batch().schema()).unwrap();
    ipc.write(&arrow_batch()).unwrap();
    ipc.write(&arrow_batch()).unwrap();
    let ipc = ipc.into_inner().unwrap();
    let (b, c) =
        (format!(r#"{{"device":"b","count":{}}}"#, i64::MAX) + "\n", r#"{"device":"c","count":3}"#.to_string() + "\n");
    for (payload, positions, expected) in [
        (Payload::Json(r#"[{"x": 1}, {"x":  2 }, {"x": 3}]"#.into()), vec![0, 1], vec![r#"{"x": 1}"#, r#"{"x":  2 }"#]),
        (Payload::Json(r#" {"x": 1} "#.into()), vec![0], vec![r#"{"x": 1}"#]),
        // The position is the line's, also after an empty one.
        (Payload::Ndjson("{\"x\": 1}\n\n {\"x\": 3}\r\n".into()), vec![2], vec![r#"{"x": 3}"#]),
        (Payload::Arrow(vec![arrow_batch(), arrow_batch()]), vec![1, 6], vec![&b, &c]),
        (Payload::ArrowIpc(ipc.into()), vec![2, 5], vec![&c, &b]),
    ] {
        assert_eq!(payload.records_at(&positions), expected, "{payload:?}");
    }
}

/// A union, for which JSON has no form.
fn union(values: Vec<i32>) -> ArrayRef {
    let fields = UnionFields::try_new([0], [Field::new("int", DataType::Int32, false)]).unwrap();
    let ids = vec![0; values.len()].into();
    Arc::new(UnionArray::try_new(fields, ids, None, vec![Arc::new(Int32Array::from(values))]).unwrap())
}

/// A column JSON has no form for keeps its values as an Arrow IPC stream.
#[test]
fn rows_without_a_json_form_are_kept_as_arrow() {
    let batch = RecordBatch::try_from_iter([("nope", union(vec![7, 8]))]).unwrap();
    let out = decoder("{}").decode(&Payload::Arrow(vec![batch.clone()]));
    assert_eq!((out.rejected.len(), out.rejected[0].records), (1, 2));
    assert_eq!(read_ipc(&out.rejected[0].payload).unwrap(), [batch]);
}

/// An IPC stream has one schema. Batches of a payload may have several, and under another one's
/// their values would be in the wrong columns.
#[test]
fn a_payload_kept_as_arrow_has_each_batch_with_its_own_columns() {
    let text = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;
    let batch = |columns| RecordBatch::try_from_iter(columns).unwrap();
    let batches = [
        batch([("device", text("a")), ("v", text("1")), ("nope", union(vec![1]))]),
        batch([("device", text("b")), ("v", text("2")), ("nope", union(vec![2]))]),
        batch([("v", text("3")), ("device", text("c")), ("nope", union(vec![3]))]),
    ];
    let whole = Payload::Arrow(batches.to_vec()).whole();
    let (mut rest, mut kept) = (whole.as_ref(), vec![]);
    while !rest.is_empty() {
        kept.extend(StreamReader::try_new(&mut rest, None).unwrap().map(Result::unwrap));
    }
    assert_eq!(kept, batches);
}
