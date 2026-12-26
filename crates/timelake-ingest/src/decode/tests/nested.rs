//! Records in an envelope, and in an array with their shared fields next to it.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value as Json, json};

use super::*;

/// A message in the field `payload`, next to what an AWS `IoT` rule can add.
fn envelope(payload: &[u8]) -> String {
    json!({"topic": "site/7", "payload": BASE64.encode(payload)}).to_string()
}

fn gzip(text: &[u8]) -> Vec<u8> {
    let mut out = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    out.write_all(text).unwrap();
    out.finish().unwrap()
}

/// The rows as lines of JSON.
fn lines(decoded: &Decoded) -> Vec<Json> {
    let text = text(&decoded.rows, &mut Budget::new(LIMIT)).unwrap();
    std::str::from_utf8(&text).unwrap().lines().map(|line| serde_json::from_str(line).unwrap()).collect()
}

fn reasons(decoded: &Decoded) -> Vec<(Option<usize>, &str)> {
    decoded.rejected.iter().map(|r| (r.record, &r.reason[..])).collect()
}

#[test]
fn a_message_is_taken_out_of_its_envelope() {
    let record = br#"{"device": "a", "count": 3}"#;
    let columns = "schema: 'topic:string, device:string, count:int'";
    let whole: Json = serde_json::from_slice(record).unwrap();
    let text = String::from_utf8(record.to_vec()).unwrap();
    for (settings, sent) in [
        ("field: payload", envelope(record)),
        ("field: payload, encoding: base64, compression: gzip", envelope(&gzip(record))),
        ("field: payload, compression: zstd", envelope(&zstd::encode_all(&record[..], 0).unwrap())),
        ("field: payload, encoding: text", json!({"topic": "site/7", "payload": text}).to_string()),
        // As an object it isn't packed, whatever the settings say.
        ("field: payload, compression: gzip", json!({"topic": "site/7", "payload": whole}).to_string()),
    ] {
        let d = decoder(&format!("{{{columns}, envelope: {{{settings}}}}}"));
        // One object, an array of them, or lines.
        for (payload, rows) in [
            (Payload::Json(sent.clone().into()), 1),
            (Payload::Json(format!("[{sent}, {sent}]").into()), 2),
            (Payload::Ndjson(format!("{sent}\n\n{sent}\n").into()), 2),
        ] {
            let out = decode(&d, &payload);
            assert_eq!(reasons(&out), [], "{settings}");
            assert_eq!(positions(&out), (0..rows).collect::<Vec<_>>(), "{settings}");
            assert_eq!(lines(&out), vec![json!({"topic": "site/7", "device": "a", "count": 3}); rows], "{settings}");
        }
    }
}

/// The nearer to a record a field is, the more it counts: the record's own, those next to its array, the
/// envelope's, the message's, and `set`.
#[test]
fn a_record_has_the_fields_around_it() {
    let d = decoder(
        "{schema: 'a:string, b:string, c:string, d:string, e:string, n:int', envelope: {field: payload}, \
         records: readings, set: {a: set, b: set, c: set, d: set, e: set}}",
    );
    let inner = json!({"a": "list", "b": "list", "readings": [{"n": 1, "a": "own"}, {"n": 2}, {"n": 3, "b": null}]});
    let mut outer: Json = serde_json::from_str(&envelope(inner.to_string().as_bytes())).unwrap();
    outer.as_object_mut().unwrap().remove("topic");
    for field in ["a", "b", "c"] {
        outer[field] = "envelope".into();
    }
    let message = Message::new(Payload::Json(outer.to_string().into()));
    let message = ["a", "b", "c", "d"].into_iter().fold(message, |m, field| m.with_field(field, "message"));
    let out = read(&d, &[message]);
    let row = |n: i32, a: &str| json!({"a": a, "b": "list", "c": "envelope", "d": "message", "e": "set", "n": n});
    let mut null = row(3, "list");
    null.as_object_mut().unwrap().remove("b");
    assert_eq!((lines(&out), reasons(&out)), (vec![row(1, "own"), row(2, "list"), null], vec![]));
}

/// A dead letter has all there is to know of its record, and none of the others. Corrected and sent
/// again, it is read like the rest.
#[test]
fn a_bad_record_is_rejected_with_what_is_around_it() {
    let list = r#"{"device": "a", "readings": [{"count": 1}, {"count":  "x"}, 7, {"count": 4}]}"#;
    let columns = "schema: 'topic:string, device:string, count:int', records: readings";
    let first = r#"{"topic":"site/7","payload":{"device":"a","readings":["#;
    for (settings, sent, before, after) in [
        (columns.to_string(), list.to_string(), r#"{"device":"a","readings":["#, "]}"),
        (format!("{columns}, envelope: {{field: payload}}"), envelope(list.as_bytes()), first, "]}}"),
    ] {
        let d = decoder(&format!("{{{settings}}}"));
        let messages = [Message::new(Payload::Ndjson(format!("{sent}\n{sent}").into()))];
        let out = read(&d, &messages);
        assert_eq!(positions(&out), [0, 3, 4, 7]);
        assert_eq!(out.rejected.iter().map(|r| r.record.unwrap()).collect::<Vec<_>>(), [1, 2, 5, 6]);
        let alone = |record: &str| format!("{before}{record}{after}");
        let bad = [alone(r#"{"count":  "x"}"#), alone("7")];
        let bad: Vec<_> = bad.iter().chain(&bad).map(String::as_bytes).collect();
        assert_eq!(out.rejected.iter().map(|r| &r.payload[..]).collect::<Vec<_>>(), bad);
        // Found at fault later, by a processor, they are the same.
        let places: Vec<_> =
            out.rejected.iter().map(|r| vec![Place { message: 0, record: r.record.unwrap() }]).collect();
        assert_eq!(d.records_at(&messages, &places, &mut Budget::new(LIMIT)).unwrap(), bad);
        let corrected = decode(&d, &Payload::Json(alone(r#"{"count": 2}"#).into()));
        assert_eq!(lines(&corrected)[0]["count"], 2);
        assert_eq!(lines(&corrected)[0]["device"], "a");
    }
}

/// Where no records can be found, the dead letter is what was sent, and the next line is read.
#[test]
fn a_message_without_its_records_is_a_dead_letter() {
    let d = decoder("{envelope: {field: payload, compression: gzip}, records: readings, unknown_fields: ignore}");
    let good = envelope(&gzip(br#"{"readings": [{"count": 1}, {"count": 2}]}"#));
    let list = |text: &str| envelope(&gzip(text.as_bytes()));
    for (sent, reason) in [
        ("{".into(), "not a JSON object: "),
        ("[1]".into(), "not a JSON object: "),
        (r#"{"topic": "x"}"#.into(), "the envelope has no field \"payload\""),
        (r#"{"payload": "", "payload": ""}"#.into(), "field \"payload\" is given twice"),
        (r#"{"payload": 5}"#.into(), "the envelope's field \"payload\" isn't a text or an object"),
        (r#"{"payload": "?"}"#.into(), "the envelope's field \"payload\" isn't base64: "),
        (envelope(b"{}"), "the envelope's field \"payload\" can't be decompressed: "),
        (list("{"), "the envelope's field \"payload\" doesn't have JSON in it: "),
        (list("\u{0}"), "the envelope's field \"payload\" doesn't have JSON in it: "),
    ] {
        let out = ndjson(&d, format!("{sent}\n{good}").as_bytes());
        assert_eq!(positions(&out), [1, 2], "{sent}");
        let [rejected] = &out.rejected[..] else { panic!("{sent}: {:?}", out.rejected) };
        assert!(rejected.reason.starts_with(reason), "{sent}: {}", rejected.reason);
        assert_eq!((rejected.record, &rejected.payload[..]), (Some(0), sent.as_bytes()));
    }
    // In the envelope everything is well, so its content is what the dead letter shows.
    for (content, reason) in [
        (r#"{"readings":5}"#, "field \"readings\" isn't an array of records"),
        (r#"{"readings":[],"readings":[]}"#, "field \"readings\" is given twice"),
        ("5", "not a JSON object: "),
    ] {
        let out = ndjson(&d, format!("{}\n{good}", list(content)).as_bytes());
        assert_eq!(positions(&out), [1, 2], "{content}");
        assert!(reasons(&out)[0].1.starts_with(reason), "{content}: {:?}", reasons(&out));
        let shown = format!(r#"{{"topic":"site/7","payload":{content}}}"#);
        assert_eq!(out.rejected[0].payload, shown.as_bytes());
    }
}

/// A field that no column takes is a mistake in each record that has it, also if it is next to the array.
#[test]
fn a_field_around_records_needs_a_column() {
    let d = decoder("records: readings");
    let out = json(&d, r#"{"nope": 1, "readings": [{"count": 1}, {"count": 2}]}"#);
    assert_eq!(reasons(&out), [(Some(0), "field \"nope\" has no column"), (Some(1), "field \"nope\" has no column")]);
    let d = decoder("{records: readings, rename: {number: count}}");
    let out = json(&d, r#"{"count": 1, "number": 2, "readings": [{}]}"#);
    assert_eq!(reasons(&out), [(Some(0), "column \"count\" has two values in the record")]);
}

/// Producers with and without a list can share a stream.
#[test]
fn a_list_may_be_missing_or_empty() {
    let d = decoder("records: readings");
    for (sent, rows) in [
        (r#"{"device": "a", "count": 1}"#, vec![json!({"device": "a", "count": 1})]),
        (r#"{"device": "a", "readings": [{"count": 1}]}"#, vec![json!({"device": "a", "count": 1})]),
        (r#"{"device": "a", "readings": []}"#, vec![]),
        (r#"{"device": "a", "readings": null}"#, vec![]),
    ] {
        let out = json(&d, sent);
        assert_eq!((lines(&out), reasons(&out)), (rows, vec![]), "{sent}");
    }
}

/// A short message can become far more: compressed, as many records, or with a long text around each.
#[test]
fn a_message_can_not_fill_the_memory() {
    let config = |yaml: &str| yaml_serde::from_str::<DecodeConfig>(yaml).unwrap();
    let limits = LimitsConfig { max_held_bytes: 1 << 20, ..LimitsConfig::default() };
    let decoder = |yaml: &str| {
        Decoder::new("test", &config(yaml), timelake::parse_schema(SCHEMA).unwrap(), |_| false, &limits).unwrap()
    };
    // One that is too large when it is decompressed is rejected alone, and so is one with too much around its records.
    let d = decoder("{envelope: {field: payload, compression: gzip}, records: readings, unknown_fields: ignore}");
    let around = |fields: usize, more: &str| format!(r#"{{{}"readings": [{{}}]{more}}}"#, r#""":0,"#.repeat(fields));
    let good = envelope(&gzip(around(10, "").as_bytes())).replace("topic", "device");
    for (what, bomb) in [
        ("spaces", envelope(&gzip(&vec![b' '; 2 << 20]))),
        ("fields", envelope(&gzip(around(30_000, "").as_bytes()))),
        (
            "fields of the envelope",
            envelope(&gzip(b"{}")).replacen('{', &format!("{{{}", r#""":0,"#.repeat(30_000)), 1),
        ),
        ("a text and fields", envelope(&gzip(around(10_000, &" ".repeat(700_000)).as_bytes()))),
    ] {
        let messages = [Message::new(Payload::Ndjson(format!("{bomb}\n{good}").into()))];
        let out = d.decode(&messages, 0, &mut Budget::new(1 << 20)).unwrap();
        assert!(out.rejected[0].reason.contains("limits.max_held_bytes"), "{what}: {:?}", out.rejected);
        assert_eq!((positions(&out), out.rejected.len()), (vec![1], 1), "{what}");
    }

    let d = decoder("records: readings");
    let list = |device: &str, record: &str, n: usize| {
        format!(r#"{{"device": "{device}", "readings": [{}]}}"#, vec![record; n].join(","))
    };
    let long = "x".repeat(10_000);
    for sent in [list("a", "{}", 100_000), list(&long, "{}", 200), list(&long, "[]", 200)] {
        let message = Message::new(Payload::Json(sent.into()));
        let whole = d.decode(std::slice::from_ref(&message), 0, &mut Budget::new(1 << 20)).unwrap_err();
        assert!(whole.reason.contains("limits.max_held_bytes"), "{}", whole.reason);
    }
    // The same goes for records that a processor fails on.
    let message = [Message::new(Payload::Json(list(&long, "{}", 200).into()))];
    let places: Vec<_> = (0..200).map(|record| vec![Place { message: 0, record }]).collect();
    assert!(d.records_at(&message, &places, &mut Budget::new(1 << 20)).unwrap_err().contains("limits.max_held_bytes"));
}

/// A message that can't be read by the pipeline is kept as it is, or as the value that it is.
#[test]
fn a_raw_message_is_one_value() {
    let message = |payload: &[u8]| Message::new(Payload::Raw(payload.to_vec().into())).with_field("device", "a");
    let d = decoder("schema: 'device:string, payload:binary'");
    let out = read(&d, &[message(b"\x00\xff"), message(b"AAEC"), message(b"")]);
    let bytes: Vec<_> = out.rows[0].column(1).as_binary::<i64>().iter().flatten().collect();
    assert_eq!(bytes, [&b"\x00\xff"[..], b"AAEC", b""], "text in a binary column is not taken for base64");
    assert_eq!(out.records.iter().map(|p| (p.message, p.record)).collect::<Vec<_>>(), [(0, 0), (1, 0), (2, 0)]);

    let d = decoder("schema: 'device:string, payload:string'");
    let out = read(&d, &[message("5 °C".as_bytes()), message(b"\xff")]);
    assert_eq!(lines(&out), [json!({"device": "a", "payload": "5 °C"})]);
    assert_eq!(out.rejected[0].reason, "column \"payload\": a message of 1 bytes isn't UTF-8 text");
    assert_eq!((out.rejected[0].message, &out.rejected[0].payload[..]), (1, &b"\xff"[..]));

    let d = decoder("rename: {payload: value}");
    let out = read(&d, &[message(b"21.5"), message(b"warm")]);
    assert_eq!(lines(&out), [json!({"device": "a", "value": 21.5})]);
    assert_eq!(out.rejected[0].payload, &b"warm"[..]);
    let places = [vec![Place { message: 0, record: 0 }]];
    assert_eq!(d.records_at(&[message(b"21.5")], &places, &mut Budget::new(LIMIT)).unwrap(), [&b"21.5"[..]]);
}

#[test]
fn names_of_fields_are_checked() {
    for (yaml, key) in [("envelope: {field: ''}", "decode.envelope.field"), ("records: ''", "decode.records")] {
        let config: DecodeConfig = yaml_serde::from_str(yaml).unwrap();
        let schema = timelake::parse_schema(SCHEMA).unwrap();
        let error = Decoder::new("in", &config, schema, |_| false, &LimitsConfig::default()).unwrap_err().to_string();
        assert!(error.contains(key), "{error}");
    }
}
