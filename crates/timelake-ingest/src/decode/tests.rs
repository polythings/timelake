use std::fmt::Write as _;
use std::io::Write as _;
use std::sync::Arc;

use rand::rngs::StdRng;
use rand::seq::{IndexedRandom, SliceRandom};
use rand::{RngExt, SeedableRng};
use serde_json::Value as Json;
use timelake::arrow::array::{
    Array, ArrayRef, AsArray, DictionaryArray, Int32Array, Int64Array, StringArray, StructArray, UnionArray,
    new_null_array,
};
use timelake::arrow::compute::cast;
use timelake::arrow::datatypes::{
    DataType, Field, Float64Type, Int32Type, Int64Type, Schema, TimestampMicrosecondType, TimestampNanosecondType,
    UnionFields,
};
use timelake::arrow::ipc::reader::StreamReader;
use timelake::arrow::ipc::writer::{DictionaryHandling, IpcWriteOptions, StreamWriter};
use timelake::arrow::ipc::{CompressionType, root_as_message};
use timelake::arrow::util::pretty::pretty_format_batches;

use super::*;
use crate::config::EpochUnit;

mod compressed;
mod nested;

const SCHEMA: &str = "time:timestamptz, device:string, value:double, count:int";

/// What a payload may take in memory here.
const LIMIT: usize = 16 << 20;

fn decoder(yaml: &str) -> Decoder {
    let config: DecodeConfig = yaml_serde::from_str(yaml).unwrap();
    Decoder::new("test", &config, timelake::parse_schema(SCHEMA).unwrap(), &LimitsConfig::default()).unwrap()
}

/// Limits with so many bad records.
fn bad(max_bad_records: usize) -> LimitsConfig {
    LimitsConfig { max_bad_records, ..LimitsConfig::default() }
}

/// What comes of messages, received at the time 0.
fn read(decoder: &Decoder, messages: &[Message]) -> Decoded {
    decoder.decode(messages, 0, &mut Budget::new(LIMIT)).unwrap()
}

/// What comes of one message.
fn decode(decoder: &Decoder, payload: &Payload) -> Decoded {
    read(decoder, &[Message::new(payload.clone())])
}

/// The positions of the records that became rows.
fn positions(decoded: &Decoded) -> Vec<usize> {
    decoded.records.iter().map(|place| place.record).collect()
}

fn gzip(text: &[u8]) -> Vec<u8> {
    let mut out = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    out.write_all(text).unwrap();
    out.finish().unwrap()
}

/// The rows as lines of JSON.
fn json_rows(decoded: &Decoded) -> Vec<Json> {
    let text = text(&decoded.rows, &mut Budget::new(LIMIT)).unwrap();
    std::str::from_utf8(&text).unwrap().lines().map(|line| serde_json::from_str(line).unwrap()).collect()
}

fn reasons(decoded: &Decoded) -> Vec<(Option<usize>, &str)> {
    decoded.rejected.iter().map(|r| (r.record, &r.reason[..])).collect()
}

fn json(decoder: &Decoder, text: &str) -> Decoded {
    decode(decoder, &Payload::Json(Bytes::copy_from_slice(text.as_bytes())))
}

fn ndjson(decoder: &Decoder, text: &[u8]) -> Decoded {
    decode(decoder, &Payload::Ndjson(Bytes::copy_from_slice(text)))
}

fn line_protocol(lines: impl Into<Bytes>) -> Payload {
    Payload::LineProtocol { lines: lines.into(), unit: EpochUnit::Nanos }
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
    assert_eq!(one(&d, "b", "\"true\"").unwrap(), "true");
    assert!(one(&d, "b", "1").unwrap_err().ends_with("1 isn't true or false"));
    assert_eq!(one(&d, "i", "null").unwrap(), "");
}

#[test]
fn a_text_can_have_escapes() {
    let d = decoder("{}");
    for (written, text) in [
        (r#""""#, ""),
        (r#""café""#, "café"),
        (r#""caf\u00e9""#, "café"),
        (r#""a \"b\"""#, r#"a "b""#),
        (r#""a\\""#, r"a\"),
        (r#""{\"a\": 1}""#, r#"{"a": 1}"#),
    ] {
        assert_eq!(one(&d, "device", written).unwrap(), text, "{written}");
    }
    assert!(one(&d, "device", r#""\ud800""#).unwrap_err().contains("not JSON text"));
    // Without an escape, a text isn't checked again: whoever found it has to refuse these.
    for text in ["\"a\tb\"", "\"a\nb\""] {
        let out = json(&d, &format!("{{\"device\": {text}}}"));
        assert_eq!((rows(&out), out.rejected.len()), (0, 1), "{text:?}");
        assert!(out.rejected[0].reason.contains("control character"), "{:?}", out.rejected);
    }
}

/// A whole number that the column can't hold isn't the nearest one that it can. A fraction is
/// stored as the nearest value, as everywhere.
#[test]
fn whole_numbers_are_exact() {
    let d = decoder("schema: 'd:double, f:float'");
    for (column, value) in [
        ("d", "9007199254740993"),
        ("d", "-9007199254740993"),
        ("d", "\"9007199254740993\""),
        ("d", "12345678901234567890"),
        ("f", "16777217"),
        ("f", "\"-16777217\""),
    ] {
        let kept = one(&d, column, value);
        assert!(kept.as_ref().is_err_and(|e| e.contains("exactly")), "{column} {value}: {kept:?}");
    }
    for (column, value, expected) in [
        ("d", "9007199254740992", "9007199254740992.0"),
        ("d", "-9007199254740994", "-9007199254740994.0"),
        ("d", "\"007\"", "7.0"),
        ("d", "-0", "-0.0"),
        ("d", "0.1", "0.1"),
        ("d", "1e23", "1e23"),
        ("f", "16777216", "16777216.0"),
        ("f", "0.1", "0.1"),
    ] {
        assert_eq!(one(&d, column, value).as_deref(), Ok(expected), "{column} {value}");
    }
}

/// Text that says something else than the column holds isn't cut or read in another way.
#[test]
fn dates_and_times_of_day_are_not_guessed() {
    let d = decoder("schema: 'd:date, h:time'");
    for (column, value) in [
        ("d", "2026-01-31T10:00:00+02:00"),
        ("d", "2026-01-31 10:00:00"),
        ("d", "2026-01-31T00:00:00Z"),
        ("h", "1345"),
        ("h", "134500"),
        ("h", "2026-01-31T13:45:00Z"),
    ] {
        let kept = one(&d, column, &format!("\"{value}\""));
        assert!(kept.as_ref().is_err_and(|e| e.contains("isn't a")), "{column} {value}: {kept:?}");
    }
    assert_eq!(one(&d, "d", "\"20260131\"").unwrap(), "2026-01-31");
    assert_eq!(one(&d, "h", "\"13:45\"").unwrap(), "13:45:00");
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
        Decoder::new("in", &config, timelake::parse_schema(SCHEMA).unwrap(), &LimitsConfig::default())
            .unwrap_err()
            .to_string()
    };
    assert!(config("{rename: {temp: valeu}}").contains("\"valeu\""));
    assert!(config("{rename: {count: value}}").contains("is a column itself"));
    assert!(config("{set: {count: many}}").contains("decode.set"));
}

/// Rows are held until their commit, so they may not keep room for rows that never came: devices
/// often send one record at a time.
#[test]
fn rows_take_the_memory_they_need() {
    let record = r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1.5, "count": 3}"#;
    let size = |records: usize| {
        let out = ndjson(&decoder("{}"), vec![record; records].join("\n").as_bytes());
        assert_eq!(rows(&out), records);
        crate::memory::held(&out.rows)
    };
    assert!(size(1) < 2_000, "one record takes {} bytes", size(1));
    // 8 for the time, 4 + 1 for the device, 8 for the value, 4 for the count, and a bit for nulls.
    assert!(size(5_000) < 5_000 * 26 + 2_000, "5,000 records take {} bytes", size(5_000));
}

/// A record without a required column, and one that gives a field twice, are rejected.
#[test]
fn required_columns_need_a_value() {
    let table =
        Schema::new(vec![Field::new("device", DataType::Utf8, false), Field::new("count", DataType::Int64, true)]);
    let d = Decoder::new("test", &DecodeConfig::default(), Arc::new(table), &LimitsConfig::default()).unwrap();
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
    let out = decode(&d, &Payload::ArrowIpc(ipc.into_inner().unwrap().into()));
    let counts: Vec<i32> =
        out.rows.iter().flat_map(|b| b.column(3).as_primitive::<Int32Type>().values().to_vec()).collect();
    assert_eq!(counts, [1, 3, 1, 3]);
    assert!(out.rows.iter().all(|b| b.column(2).null_count() == 0));
    assert_eq!(out.rows.len(), 2, "the pieces of a batch are put together again");
    assert_eq!(out.rejected.iter().map(|r| r.record).collect::<Vec<_>>(), [Some(1), Some(3), Some(5), Some(7)]);
    assert_eq!(positions(&out), [0, 2, 4, 6]);
    let letter = std::str::from_utf8(&out.rejected[0].payload).unwrap();
    assert_eq!(letter.trim_end(), format!(r#"{{"device":"b","count":{}}}"#, i64::MAX));
}

/// What is wrong with the whole batch is one dead letter with all its rows, not one per row.
#[test]
fn arrow_batches_that_do_not_fit_are_rejected_whole() {
    let d = decoder("{}");
    let extra = RecordBatch::try_from_iter([("nope", Arc::new(Int32Array::from(vec![1, 2, 3])) as _)]).unwrap();
    let out = decode(&d, &Payload::Arrow(vec![extra, arrow_batch().slice(0, 1)]));
    assert_eq!((out.rejected.len(), out.rejected[0].records, out.rejected[0].record), (1, 3, Some(0)));
    assert!(out.rejected[0].reason.contains("\"nope\""));
    assert_eq!(out.rows[0].column(3).as_primitive::<Int32Type>().value(0), 1);
    let garbage = decode(&d, &Payload::ArrowIpc(Bytes::from_static(b"garbage")));
    assert!(garbage.rejected[0].reason.starts_with("not an Arrow IPC stream"));
    assert_eq!(garbage.rejected[0].payload.as_ref(), b"garbage");
}

#[test]
fn a_longer_column_type_is_kept() {
    let d = decoder("schema: 'device:string, count:long'");
    let out = decode(&d, &Payload::Arrow(vec![arrow_batch()]));
    assert_eq!(out.rows[0].column(1).as_primitive::<Int64Type>().value(1), i64::MAX);
    assert_eq!(out.rejected, []);
}

/// Tags and fields go to the columns of their names, each time in the unit the client gave, whatever
/// `time_unit` says about the times of other records.
#[test]
fn line_protocol_becomes_rows() {
    let lines = "weather,device=a value=1.5,count=2i 1767225600000\nweather,device=b value=2\nweather value=high 5\n\
                 # a comment\nweather,site=x value=1 5";
    let payload = Payload::LineProtocol { lines: lines.into(), unit: EpochUnit::Millis };
    let d = decoder(&format!("{{time_unit: s, schema: '{SCHEMA}, measurement:string'}}"));
    let out = d.decode(&[Message::new(payload)], 1_767_225_601_000_000, &mut Budget::new(LIMIT)).unwrap();
    let times = out.rows[0].column(0).as_primitive::<TimestampMicrosecondType>().values().to_vec();
    assert_eq!(times, [1_767_225_600_000_000, 1_767_225_601_000_000]);
    assert_eq!(out.rows[0].column(3).as_primitive::<Int32Type>().iter().collect::<Vec<_>>(), [Some(2), None]);
    assert_eq!(out.rows[0].column(4).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("weather"); 2]);
    assert_eq!(positions(&out), [0, 1]);
    let found: Vec<_> = out.rejected.iter().map(|r| (r.record.unwrap(), &r.payload[..])).collect();
    assert_eq!(found, [(2, &b"weather value=high 5"[..]), (4, &b"weather,site=x value=1 5"[..])]);
    assert!(out.rejected[1].reason.contains("\"site\" has no column"), "{:?}", out.rejected);
    for (schema, line, why) in [
        ("measurement:string, value:double", "weather value=1", "\"time\" has no column"),
        // A tag of that name is one like the others: a second value, or without a column.
        ("time:timestamptz, measurement:string, value:double", "weather,measurement=x value=1", "has two values"),
        ("time:timestamptz, value:double", "weather,measurement=x value=1", "\"measurement\" has no column"),
        // Without a column the lines of two measurements would look the same.
        ("time:timestamptz, value:double", "weather value=1", "the measurement \"weather\" has no column"),
        // Its number would mean something else in a request with another precision.
        ("time:long, measurement:string, value:double", "weather value=1 5", "column \"time\": 5 is a time"),
        ("time:string, measurement:string, value:double", "weather value=1 5", "column \"time\": 5 is a time"),
    ] {
        let line = Payload::LineProtocol { lines: line.into(), unit: EpochUnit::Nanos };
        let out = decode(&decoder(&format!("schema: '{schema}'")), &line);
        assert!(rows(&out) == 0 && out.rejected[0].reason.contains(why), "{schema}: {:?}", out.rejected);
    }
    let renamed = decoder("{rename: {measurement: device}}");
    let line = Payload::LineProtocol { lines: "weather value=1".into(), unit: EpochUnit::Nanos };
    assert_eq!(decode(&renamed, &line).rows[0].column(1).as_string::<i32>().value(0), "weather");
}

/// A row of tags and nulls would replace the one that has the values.
#[test]
fn a_line_without_a_field_that_has_a_column_makes_no_row() {
    let lines = "m,device=a value=1 5\nm,device=a nope=2 5\nm,device=a,count=1 nope=2,no=3 5\nm,x=y nope=2,count=3i 5";
    let payload = Payload::LineProtocol { lines: lines.into(), unit: EpochUnit::Nanos };
    let out = decode(&decoder("{unknown_fields: ignore}"), &payload);
    assert_eq!((&positions(&out)[..], out.ignored, &out.rejected[..]), (&[0, 3][..], 2, &[][..]));
    // It is a mistake otherwise, of the first two lines together: they are one point.
    let out = decode(&decoder("{rename: {measurement: device}}"), &payload);
    let rejected: Vec<_> = out.rejected.iter().map(|r| r.records).collect();
    assert_eq!((out.records.len(), out.ignored, rejected), (0, 0, vec![2, 1, 1]));
}

/// The example of Telegraf's `system` input, whose lines are one point.
#[test]
fn lines_of_one_point_are_one_row() {
    let schema = "time:timestamptz, measurement:string, host:string, load1:double, uptime:long, uptime_format:string";
    let lines = "system,host=w load1=3.72 1748000000000000000\nsystem,host=v uptime=5i 1748000000000000000\n\
                 system,host=w uptime=1249632i 1748000000000000000\n\
                 system,host=w uptime_format=\"14 days, 11:07\" 1748000000000000000";
    let shown = |yaml: &str| {
        let out = decode(&decoder(&format!("{{schema: '{schema}'{yaml}}}")), &line_protocol(lines));
        assert_eq!(out.rejected, []);
        let columns = out.rows[0].project(&[2, 3, 4, 5]).unwrap();
        let table = pretty_format_batches(&[columns]).unwrap().to_string();
        let cells = |line: &str| line.split_whitespace().collect::<Vec<_>>().join(" ");
        let rows: Vec<_> = table.lines().skip(3).map(cells).filter(|line| line.starts_with('|')).collect();
        let joined: Vec<_> = out.joined.values().flatten().map(|place| place.record).collect();
        (rows, positions(&out), joined)
    };
    let (rows, records, joined) = shown("");
    assert_eq!(rows, ["| v | | 5 | |", "| w | 3.72 | 1249632 | 14 days, 11:07 |"]);
    assert_eq!((records, joined), (vec![1, 0], vec![2, 3]));
    let (rows, records, joined) = shown(", join_lines: false");
    assert_eq!(rows, ["| w | 3.72 | | |", "| v | | 5 | |", "| w | | 1249632 | |", "| w | | | 14 days, 11:07 |"]);
    assert_eq!((records, joined), (vec![0, 1, 2, 3], vec![]));
}

/// The lines that are sent again would replace the row of the others.
#[test]
fn a_point_is_rejected_with_all_its_lines() {
    let yaml = format!("{{rename: {{temp: value, measurement: device}}, schema: '{SCHEMA}'}}");
    for (bad, why) in [
        ("m count=x", "bad field value"),
        ("m count=1.5", "column \"count\": 1.5 isn't a whole number"),
        ("m nope=1", "field \"nope\" has no column"),
        // Another name for the same column, which would lose one of the two.
        ("m temp=2", "column \"value\" has two values"),
        ("m count=1,count=2", "column \"count\" has two values"),
    ] {
        for lines in [["m value=1 5", "n value=1 5", bad], [bad, "n value=1 5", "m value=1 5"]] {
            let sent = lines.map(|line| if line == bad { format!("{line} 5") } else { line.into() });
            let out = decode(&decoder(&yaml), &line_protocol(sent.join("\n")));
            let [rejected] = &out.rejected[..] else { panic!("{:?}", out.rejected) };
            assert!(rejected.reason.contains(why), "{why}: {}", rejected.reason);
            if why == "bad field value" {
                // Nobody can say which point it is a line of.
                assert_eq!((rows(&out), rejected.records, &rejected.payload[..]), (2, 1, b"m count=x 5".as_slice()));
                continue;
            }
            assert_eq!((rows(&out), rejected.record, rejected.records), (1, Some(0), 2));
            assert_eq!(rejected.payload, format!("{}\n{}", sent[0], sent[2]));
            assert_eq!(out.count(), 3);
        }
    }
}

/// Whatever the lines are, a table gets what `InfluxDB` would have: the last value of each field of
/// each point.
#[test]
fn points_have_the_last_value_of_each_field() {
    let schema = "time:timestamptz_ns, m:string, a:string, b:string, x:long, y:long, z:long";
    let decoder = decoder(&format!("{{rename: {{measurement: m}}, schema: '{schema}', unknown_fields: ignore}}"));
    let mut rng = StdRng::seed_from_u64(424);
    let (mut joined, mut ignored) = (0, 0);
    for _ in 0..500 {
        let mut lines = String::new();
        let (mut points, mut left_out) = (BTreeMap::<_, [Option<i64>; 3]>::new(), 0);
        for _ in 0..rng.random_range(1..30) {
            let (measurement, time) = (*["p", "q"].choose(&mut rng).unwrap(), rng.random_range(1..3_i64));
            let (a, b) = (rng.random_bool(0.5), rng.random_bool(0.5));
            let mut tags = [if a { ",a=1" } else { "" }, if b { ",b=1" } else { "" }];
            tags.shuffle(&mut rng);
            let mut fields: Vec<_> = (0..4).filter(|_| rng.random_bool(0.4)).collect();
            if fields.is_empty() {
                fields.push(3);
            }
            let values: Vec<_> = fields.into_iter().map(|f| (f, rng.random_range(0..100_i64))).collect();
            let set: Vec<_> = values.iter().map(|(f, v)| format!("{}={v}i", ["x", "y", "z", "none"][*f])).collect();
            writeln!(lines, "{measurement}{} {} {time}", tags.concat(), set.join(",")).unwrap();
            let stored: Vec<_> = values.into_iter().filter(|(f, _)| *f < 3).collect();
            if stored.is_empty() {
                left_out += 1;
                continue;
            }
            let point = points.entry((measurement.to_string(), a, b, time)).or_default();
            for (f, v) in stored {
                point[f] = Some(v);
            }
        }
        let out = decode(&decoder, &line_protocol(lines.clone()));
        assert_eq!((rows(&out), out.ignored, &out.rejected[..]), (points.len(), left_out, &[][..]), "{lines}");
        assert_eq!(out.count(), lines.lines().count());
        let batch = &out.rows[0];
        for row in 0..batch.num_rows() {
            let tag = |c: usize| batch.column(c).is_valid(row);
            let measurement = batch.column(1).as_string::<i32>().value(row).to_string();
            let time = batch.column(0).as_primitive::<TimestampNanosecondType>().value(row);
            let field = |c: usize| tag(c).then(|| batch.column(c).as_primitive::<Int64Type>().value(row));
            let key = (measurement, tag(2), tag(3), time);
            assert_eq!([field(4), field(5), field(6)], points[&key], "{key:?} of\n{lines}");
        }
        joined += out.joined.len();
        ignored += left_out;
    }
    assert!(joined > 1_000 && ignored > 500, "{joined} joined, {ignored} ignored");
}

/// What a message says of all its records is a field of each, whatever form they have. A record's own
/// field wins, and `set` is what is left.
#[test]
fn fields_of_a_message_are_in_every_record() {
    let settings = "rename: {site: device}, set: {device: none, count: 7}";
    let d = decoder(&format!("{{{settings}}}"));
    // The measurement has no column.
    let ignoring = decoder(&format!("{{{settings}, unknown_fields: ignore}}"));
    let devices = |out: &Decoded| -> Vec<String> {
        let texts = out.rows.iter().flat_map(|b| b.column(1).as_string::<i32>().iter().flatten().map(Into::into));
        texts.collect()
    };
    let counts = |out: &Decoded| -> Vec<i32> {
        out.rows.iter().flat_map(|b| b.column(3).as_primitive::<Int32Type>().values().to_vec()).collect()
    };
    let arrow = RecordBatch::try_from_iter([("value", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
    for payload in [
        Payload::Ndjson("{\"value\": 1}\n{\"value\": 2}\n".into()),
        Payload::LineProtocol { lines: "m value=1 1\nm value=2 2".into(), unit: EpochUnit::Nanos },
        Payload::Arrow(vec![arrow]),
    ] {
        let message = Message::new(payload).with_field("site", "a").with_field("count", "3");
        // The next one has none of them.
        let out = read(&ignoring, &[message, Message::new(Payload::Json("{}".into()))]);
        assert_eq!(out.rejected, []);
        assert_eq!((devices(&out), counts(&out)), (["a", "a", "none"].map(Into::into).to_vec(), vec![3, 3, 7]));
    }
    let own = Message::new(Payload::Json(r#"[{"device": "b"}, {}]"#.into())).with_field("site", "a");
    assert_eq!(devices(&read(&d, &[own])), ["b", "a"]);

    let one = |name: &str, value: &str| {
        let message = Message::new(Payload::Json("{}".into())).with_field(name, value);
        read(&d, &[message]).rejected.remove(0).reason
    };
    assert!(one("plant", "a").contains("\"plant\""));
    assert!(one("count", "many").contains("many"));
}

/// Messages of any form make one set of rows. What is wrong with one doesn't touch the others, and
/// every record is known by its place.
#[test]
fn messages_are_read_together() {
    let d = decoder("{}");
    let json = |text: &'static str| Message::new(Payload::Json(text.into()));
    let messages = [
        json(r#"{"count": 0}"#),
        // Its first record is fine, but there is no telling where the others end.
        json(r#"[{"count": 10}, {"count": "x"}, {"count": 1"#),
        json(r#"[{"count": "x"}, {"count": 21}]"#),
        json("[{},"),
        Message::new(Payload::Arrow(vec![arrow_batch(), arrow_batch()])),
        Message::new(Payload::ArrowIpc(Bytes::from_static(b"garbage"))),
        json(r#"{"count": 60}"#),
    ];
    let out = read(&d, &messages);
    let counts: Vec<i32> =
        out.rows.iter().flat_map(|b| b.column(3).as_primitive::<Int32Type>().values().to_vec()).collect();
    assert_eq!(counts, [0, 21, 1, 3, 1, 3, 60]);
    let places: Vec<_> = out.records.iter().map(|p| (p.message, p.record)).collect();
    assert_eq!(places, [(0, 0), (2, 1), (4, 0), (4, 2), (4, 4), (4, 6), (6, 0)]);
    let rejected: Vec<_> = out.rejected.iter().map(|r| (r.message, r.record)).collect();
    let expected =
        [(1, None), (2, Some(0)), (3, None), (4, Some(1)), (4, Some(3)), (4, Some(5)), (4, Some(7)), (5, None)];
    assert_eq!(rejected, expected);
    assert_eq!(&out.rejected[0].payload[..], br#"[{"count": 10}, {"count": "x"}, {"count": 1"#);
    assert_eq!(count(&messages), 1 + 1 + 2 + 1 + 8 + 1 + 1);

    // The same places give the records back.
    let groups = [0..1, 1..2, 2..4, 6..7].map(|rows| out.records_of(rows));
    let texts = d.records_at(&messages, &groups, &mut Budget::new(LIMIT)).unwrap();
    let texts: Vec<_> = texts.iter().map(|t| std::str::from_utf8(t).unwrap().trim_end()).collect();
    let arrow = "{\"device\":\"a\",\"count\":1}\n{\"device\":\"c\",\"count\":3}";
    assert_eq!(texts, ["{\"count\": 0}", "{\"count\": 21}", arrow, "{\"count\": 60}"]);
}

/// Which messages come together is a matter of time, so it can't decide what is a point.
#[test]
fn lines_are_joined_within_a_message() {
    let d = decoder("{rename: {measurement: device}, unknown_fields: ignore}");
    let messages = ["m value=1 5\nn value=2 5\nm count=3 5\nn count=4 5", "m value=5 5\nm none=6 5\nm count=7 5"];
    let messages = messages.map(|lines| Message::new(line_protocol(lines)));
    let out = read(&d, &messages);
    assert_eq!((rows(&out), out.ignored, out.count()), (3, 1, 7));
    // The lines of the points are mixed, and each point gets its own back.
    let points = [0..1, 1..2, 2..3].map(|rows| out.records_of(rows));
    let texts = d.records_at(&messages, &points, &mut Budget::new(LIMIT)).unwrap();
    assert_eq!(texts, ["m value=1 5\nm count=3 5", "n value=2 5\nn count=4 5", "m value=5 5\nm count=7 5"]);
    let both = d.records_at(&messages, &[out.records_of(0..2)], &mut Budget::new(LIMIT)).unwrap();
    assert_eq!(both, ["m value=1 5\nn value=2 5\nm count=3 5\nn count=4 5"]);
}

/// Records found at fault later are taken from the payload again, whatever form it has.
#[test]
fn a_payload_gives_its_records_back() {
    let mut ipc = StreamWriter::try_new(vec![], &arrow_batch().schema()).unwrap();
    ipc.write(&arrow_batch()).unwrap();
    ipc.write(&arrow_batch()).unwrap();
    let ipc = ipc.into_inner().unwrap();
    let d = decoder("{}");
    let (b, c) =
        (format!(r#"{{"device":"b","count":{}}}"#, i64::MAX) + "\n", r#"{"device":"c","count":3}"#.to_string() + "\n");
    for (payload, positions, expected) in [
        (Payload::Json(r#"[{"x": 1}, {"x":  2 }, {"x": 3}]"#.into()), vec![0, 1], vec![r#"{"x": 1}"#, r#"{"x":  2 }"#]),
        (Payload::Json(r#" {"x": 1} "#.into()), vec![0], vec![r#"{"x": 1}"#]),
        // The position is the line's, also after an empty one.
        (Payload::Ndjson("{\"x\": 1}\n\n {\"x\": 3}\r\n".into()), vec![2], vec![r#"{"x": 3}"#]),
        (
            Payload::LineProtocol { lines: "m a=1\n\nm s=\"x\ny\" 5\nm a=2".into(), unit: EpochUnit::Nanos },
            vec![2, 4],
            vec!["m s=\"x\ny\" 5", "m a=2"],
        ),
        (Payload::Arrow(vec![arrow_batch(), arrow_batch()]), vec![1, 6], vec![&b, &c]),
        (Payload::ArrowIpc(ipc.into()), vec![2, 5], vec![&c, &b]),
    ] {
        let message = [Message::new(payload)];
        let places: Vec<_> = positions.into_iter().map(|record| Place { message: 0, record }).collect();
        let alone: Vec<_> = places.iter().map(|p| vec![*p]).collect();
        assert_eq!(d.records_at(&message, &alone, &mut Budget::new(LIMIT)).unwrap(), expected, "{message:?}");
        // Records that weren't told apart are one text, with a line for each.
        let text = expected.iter().map(|r| r.trim_end()).collect::<Vec<_>>().join("\n");
        let together = d.records_at(&message, &[places], &mut Budget::new(LIMIT)).unwrap();
        assert_eq!(together.iter().map(|t| t.trim_ascii_end()).collect::<Vec<_>>(), [text.as_bytes()], "{message:?}");
    }
}

/// A batch is read only as far as it fits into memory. Rows can take far more than what was sent.
#[test]
fn a_batch_that_takes_too_much_memory_is_rejected_whole() {
    let wide: Vec<_> = (0..1_000).map(|c| format!("c{c}:double")).collect();
    let wide = decoder(&format!("schema: 'device:string, {}'", wide.join(", ")));
    let dictionary = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let repeated = StringArray::from(vec!["x".repeat(20_000); 1_000]);
    let repeated = [("device", cast(&repeated, &dictionary).unwrap())];
    let nothing = |rows| RecordBatch::try_from_iter([("device", new_null_array(&DataType::Null, rows))]).unwrap();
    for (payload, records) in [
        (Payload::Ndjson("{}\n".repeat(5_000).into()), 5_000),
        (Payload::Json(format!("[{}{{}}]", "{},".repeat(4_999)).into()), 5_000),
        (Payload::Ndjson("x\n".repeat(200_000).into()), 200_000),
        (line_protocol((0..5_000).map(|i| format!("m c1=1 {i}\n")).collect::<Vec<_>>().concat()), 5_000),
        // One row, but its lines are kept until all are read.
        (line_protocol("m c1=1\n".repeat(LIMIT / 60)), LIMIT / 60),
        (Payload::Arrow(vec![nothing(3), nothing(1 << 40)]), (1 << 40) + 3),
        (Payload::Arrow(vec![RecordBatch::try_from_iter(repeated).unwrap()]), 1_000),
    ] {
        assert!(payload.size() < 2_000_000, "{} bytes", payload.size());
        let whole = wide.decode(&[Message::new(payload.clone())], 0, &mut Budget::new(LIMIT)).unwrap_err();
        assert_eq!(whole.records, records);
        assert!(whole.reason.contains("limits.max_held_bytes"), "{}", whole.reason);
        // Kept as it came: written out it would take as much.
        assert!(
            payload.whole(&mut Budget::new(LIMIT)).len() < 2_000_000,
            "{} bytes",
            payload.whole(&mut Budget::new(LIMIT)).len()
        );
    }
}

/// What `set` gives each row counts before it is there. A column that isn't read doesn't count, and
/// doesn't keep the others from it, whatever its type is.
#[test]
fn arrow_rows_count_with_their_defaults_and_without_ignored_columns() {
    let long = "x".repeat(20_000);
    let d = decoder(&format!("{{set: {{device: {long}}}, unknown_fields: ignore}}"));
    let count = ("count", Arc::new(Int32Array::from(vec![1; 1_000])) as ArrayRef);
    let device = |text: &str| ("device", Arc::new(StringArray::from(vec![text; 1_000])) as ArrayRef);
    let ignored = |array: ArrayRef| ("nope", array);
    let runs = cast(&StringArray::from(vec!["y"; 1_000]), &run_ends()).unwrap();
    let batch = |columns: Vec<(&str, ArrayRef)>| Payload::Arrow(vec![RecordBatch::try_from_iter(columns).unwrap()]);
    let decode = |columns| d.decode(&[Message::new(batch(columns))], 0, &mut Budget::new(LIMIT));
    let too_much = |whole: Whole| assert!(whole.reason.contains("limits.max_held_bytes"), "{}", whole.reason);
    too_much(decode(vec![count.clone()]).unwrap_err());
    too_much(decode(vec![device(&long), ignored(runs.clone())]).unwrap_err());
    let enough =
        [vec![count, device("a")], vec![device("a"), ignored(runs)], vec![device("a"), ignored(device(&long).1)]];
    for columns in enough {
        assert_eq!(rows(&decode(columns).unwrap()), 1_000);
    }
}

/// A type that no column takes.
fn run_ends() -> DataType {
    let field = |name: &str, data_type, nullable| Arc::new(Field::new(name, data_type, nullable));
    DataType::RunEndEncoded(field("run_ends", DataType::Int32, false), field("values", DataType::Utf8, true))
}

/// The search for bad rows ends. What it hasn't told apart is one dead letter with all its rows.
#[test]
fn rows_that_were_not_told_apart_are_rejected_together() {
    let config: DecodeConfig = yaml_serde::from_str("{}").unwrap();
    let d = Decoder::new("test", &config, timelake::parse_schema(SCHEMA).unwrap(), &bad(1)).unwrap();
    // Once 4..6 and 6..8 both failed there are two bad rows, one more than are looked for.
    let counts = Int64Array::from(vec![0, 1, 2, 3, i64::MAX, 5, 6, i64::MAX]);
    let batch = RecordBatch::try_from_iter([("count", Arc::new(counts) as ArrayRef)]).unwrap();
    let out = decode(&d, &Payload::Arrow(vec![batch]));
    assert_eq!(positions(&out), [0, 1, 2, 3, 5]);
    let found: Vec<_> = out.rejected.iter().map(|r| (r.record, r.records)).collect();
    assert_eq!(found, [(Some(4), 1), (Some(6), 2)]);
    assert!(out.rejected[1].reason.starts_with("at least one of these 2 records: "), "{:?}", out.rejected);
    assert_eq!(out.rejected[1].payload, format!("{{\"count\":6}}\n{{\"count\":{}}}\n", i64::MAX));
}

/// The limit is for what the client sent, however many record batches that is.
#[test]
fn bad_rows_are_counted_over_all_record_batches() {
    let config: DecodeConfig = yaml_serde::from_str("{}").unwrap();
    let d = Decoder::new("test", &config, timelake::parse_schema(SCHEMA).unwrap(), &bad(2)).unwrap();
    // One bad row in each. The third one fails as a whole, and the last one has none.
    let batches: Vec<_> = [i64::MAX, i64::MAX, i64::MAX, 4]
        .map(|last| {
            let counts = Int64Array::from(vec![0, last]);
            RecordBatch::try_from_iter([("count", Arc::new(counts) as ArrayRef)]).unwrap()
        })
        .into();
    let out = decode(&d, &Payload::Arrow(batches));
    let found: Vec<_> = out.rejected.iter().map(|r| (r.record, r.records)).collect();
    assert_eq!(found, [(Some(1), 1), (Some(3), 1), (Some(4), 2)]);
    assert_eq!(positions(&out), [0, 2, 6, 7]);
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
    let out = decode(&decoder("{}"), &Payload::Arrow(vec![batch.clone()]));
    assert_eq!((out.rejected.len(), out.rejected[0].records), (1, 2));
    assert_eq!(ipc::read(&out.rejected[0].payload, &mut Budget::new(LIMIT)).unwrap(), [batch]);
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
    let whole = Payload::Arrow(batches.to_vec()).whole(&mut Budget::new(LIMIT));
    let (mut rest, mut kept) = (whole.as_ref(), vec![]);
    while !rest.is_empty() {
        kept.extend(StreamReader::try_new(&mut rest, None).unwrap().map(Result::unwrap));
    }
    assert_eq!(kept, batches);
}

/// An IPC stream of rows with a dictionary, a view and compressed buffers, and where its parts are.
fn stream(compression: Option<CompressionType>) -> Vec<u8> {
    let text: Vec<String> = (0..500).map(|i| format!("device-{}", i % 7)).collect();
    let text = StringArray::from(text);
    let batch = RecordBatch::try_from_iter([
        ("device", cast(&text, &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))).unwrap()),
        ("s", cast(&text, &DataType::Utf8View).unwrap()),
        ("count", Arc::new(Int64Array::from_iter_values(0..500)) as ArrayRef),
    ])
    .unwrap();
    let options = IpcWriteOptions::default().try_with_compression(compression).unwrap();
    let mut writer = StreamWriter::try_new_with_options(vec![], &batch.schema(), options).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// A stream of a dictionary that grows: each batch has one more value, and sends only that.
fn growing(value: impl Fn(Vec<String>) -> ArrayRef) -> Vec<u8> {
    let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
    let batch = |last: i32| {
        let values = value((0..=last).map(|i| format!("device-{i}")).collect());
        let device = DictionaryArray::new(Int32Array::from(vec![0, last]), values);
        RecordBatch::try_from_iter([("device", Arc::new(device) as ArrayRef)]).unwrap()
    };
    let mut writer = StreamWriter::try_new_with_options(vec![], &batch(0).schema(), options).unwrap();
    (0..3).for_each(|last| writer.write(&batch(last)).unwrap());
    writer.into_inner().unwrap()
}

/// Each batch keeps the dictionary as it was, so all of them count.
#[test]
fn a_growing_dictionary_is_read_and_counted() {
    let d = decoder("schema: 'device:string'");
    let texts = |values: Vec<String>| Arc::new(StringArray::from(values)) as ArrayRef;
    let out = decode(&d, &Payload::ArrowIpc(growing(texts).into()));
    let devices = out.rows.iter().flat_map(|b| b.column(0).as_string::<i32>().iter().flatten());
    assert_eq!(devices.collect::<Vec<_>>(), ["device-0", "device-0", "device-0", "device-1", "device-0", "device-2"]);

    let stream = growing(|values| texts([vec!["x".repeat(1_000_000)], values].concat()));
    assert!(ipc::read(&stream, &mut Budget::new(3_001_000)).is_ok());
    assert!(ipc::read(&stream, &mut Budget::new(3_000_000)).unwrap_err().contains("limits.max_held_bytes"));

    let structs = |values| Arc::new(StructArray::try_from(vec![("name", texts(values))]).unwrap()) as ArrayRef;
    let out = decode(&d, &Payload::ArrowIpc(growing(structs).into()));
    assert!(out.rejected[0].reason.contains("send the whole dictionary again"), "{:?}", out.rejected);
}

/// The stream with `new` in place of the last `old` in it.
fn patched(stream: &[u8], old: &[u8], new: &[u8]) -> Bytes {
    let at = stream.windows(old.len()).rposition(|w| w == old).expect("the stream has it");
    [&stream[..at], new, &stream[at + old.len()..]].concat().into()
}

/// The lengths in a stream are what its sender says. None of them may take memory, a panic or the
/// process.
#[test]
fn false_lengths_in_an_arrow_stream_are_refused() {
    let d = decoder("schema: 'device:string, s:string, count:long'");
    for compression in [None, Some(CompressionType::LZ4_FRAME), Some(CompressionType::ZSTD)] {
        let good = stream(compression);
        let out = decode(&d, &Payload::ArrowIpc(good.clone().into()));
        assert_eq!((rows(&out), out.rejected.len()), (500, 0), "{:?}", out.rejected);

        let mut reader = &good[..];
        let (mut lengths, mut offsets) = (vec![], vec![]);
        while reader.len() > 8 {
            let size = usize::try_from(i32::from_le_bytes(reader[4..8].try_into().unwrap())).unwrap();
            if size == 0 {
                break;
            }
            let message = root_as_message(&reader[8..8 + size]).unwrap();
            if let Some(batch) = message.header_as_record_batch() {
                lengths.push(message.bodyLength());
                offsets.extend(batch.buffers().unwrap().iter().map(|b| (b.offset(), b.length())));
            }
            reader = &reader[8 + size + usize::try_from(message.bodyLength()).unwrap()..];
        }
        let body = *lengths.last().unwrap();
        let (offset, length) = *offsets.last().unwrap();
        let buffer = |offset: i64, length: i64| [offset.to_le_bytes(), length.to_le_bytes()].concat();
        let mut bad = vec![];
        for new in [i64::MAX, i64::MIN, -1, 1 << 40, body + 64] {
            bad.push(patched(&good, &body.to_le_bytes(), &new.to_le_bytes()));
        }
        for new in [buffer(1 << 40, length), buffer(-64, length), buffer(offset, 1 << 40), buffer(offset, -8)] {
            bad.push(patched(&good, &buffer(offset, length), &new));
        }
        if compression.is_some() {
            // What the last column takes once it is decompressed.
            for new in [i64::MAX, -2, 1 << 45, 3999, 4001] {
                bad.push(patched(&good, &4000_i64.to_le_bytes(), &new.to_le_bytes()));
            }
        }
        bad.push(Bytes::from_static(&[0xff, 0xff, 0xff, 0x7f]));
        bad.push(Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f]));
        bad.push(Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0x80]));
        for (i, body) in bad.into_iter().enumerate() {
            let out = decode(&d, &Payload::ArrowIpc(body.clone()));
            assert_eq!((rows(&out), out.rejected.len()), (0, 1), "{compression:?} {i}");
            assert_eq!((out.rejected[0].record, &out.rejected[0].payload), (None, &body), "{compression:?} {i}");
            let reason = &out.rejected[0].reason;
            let told = reason.starts_with("not an Arrow IPC stream: ") || reason.contains("limits.max_held_bytes");
            assert!(told, "{compression:?} {i}: {reason}");
        }
    }
}
