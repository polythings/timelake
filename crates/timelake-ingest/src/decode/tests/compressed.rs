//! Messages that are compressed as a whole.

use serde_json::json;

use super::*;

const READINGS: &str =
    "{\"device\": \"a\", \"count\": 1}\n{\"device\": \"b\", \"count\": \"x\"}\n{\"device\": \"c\"}\n";

fn zstd(text: &[u8]) -> Vec<u8> {
    zstd::encode_all(text, 0).unwrap()
}

/// What tells two results apart: the rows, the places of their records, and the records that make none.
fn result(decoded: &Decoded) -> (String, Vec<Place>, Vec<(Option<usize>, String, Bytes)>) {
    let rejected = decoded.rejected.iter().map(|r| (r.record, r.reason.clone(), r.payload.clone())).collect();
    (pretty_format_batches(&decoded.rows).unwrap().to_string(), decoded.records.clone(), rejected)
}

/// However a message is compressed, it has the same rows and the same dead letters. A record that is at fault is
/// rejected as it was before the message was compressed, without the others.
#[test]
fn a_compressed_message_is_read_like_any_other() {
    let list = r#"[{"device": "a", "count": 1}, {"device": "b", "count": "x"}]"#;
    let points = Payload::LineProtocol { lines: "m,device=a value=1 1\nm value= 2".into(), unit: EpochUnit::Micros };
    let kinds =
        [Payload::Json(list.into()), Payload::Ndjson(READINGS.into()), points, Payload::ArrowIpc(stream(None).into())];
    for payload in kinds {
        let (Payload::Json(body)
        | Payload::Ndjson(body)
        | Payload::ArrowIpc(body)
        | Payload::LineProtocol { lines: body, .. }) = &payload
        else {
            unreachable!()
        };
        let (gzipped, zstandard) = (payload.with_body(gzip(body).into()), payload.with_body(zstd(body).into()));
        let messages = |payload: &Payload| [Message::new(payload.clone()), Message::new(payload.clone())];
        let d = decoder("unknown_fields: ignore");
        let plain = read(&d, &messages(&payload));
        assert!(rows(&plain) > 0, "{payload:?}");
        let places: Vec<_> = plain.records.iter().map(|place| vec![*place]).collect();
        let sent = |d: &Decoder, payload: &Payload| {
            d.records_at(&messages(payload), &places, &mut Budget::new(LIMIT)).unwrap()
        };
        for (settings, compressed) in
            [("auto", &gzipped), ("auto", &zstandard), ("gzip", &gzipped), ("zstd", &zstandard)]
        {
            let with = decoder(&format!("{{unknown_fields: ignore, compression: {settings}}}"));
            assert_eq!(result(&read(&with, &messages(compressed))), result(&plain), "{settings}: {payload:?}");
            // Found at fault later, by a processor, a record is the same.
            assert_eq!(sent(&with, compressed), sent(&d, &payload), "{settings}");
        }
    }
}

/// What CloudWatch Logs sends to a stream, with the configuration in the docs: the message is compressed, and not only
/// something in it.
#[test]
fn log_lines_are_read_from_a_compressed_message() {
    let d = decoder(
        "{schema: 'time:timestamptz, log_group:string, log_stream:string, message:string', records: logEvents, \
         rename: {timestamp: time, logGroup: log_group, logStream: log_stream}, time_unit: ms, unknown_fields: ignore}",
    );
    let event = |id: &str, message: &str| json!({"id": id, "timestamp": 1_000, "message": message});
    let message = json!({
        "messageType": "DATA_MESSAGE", "owner": "1", "logGroup": "fans", "logStream": "a",
        "subscriptionFilters": ["all"], "logEvents": [event("1", "on"), event("2", "off")],
    });
    let out = decode(&d, &Payload::Json(gzip(message.to_string().as_bytes()).into()));
    let row = |message: &str| json!({"time": "1970-01-01T00:00:01Z", "log_group": "fans", "log_stream": "a", "message": message});
    assert_eq!((json_rows(&out), reasons(&out)), (vec![row("on"), row("off")], vec![]));
}

/// The bytes of a raw message can mean anything, so they are only taken as compressed if the configuration says it.
#[test]
fn a_raw_message_is_kept_as_it_is_unless_told_otherwise() {
    let packed = gzip(b"21.5");
    let of = |compression: &str| {
        let d = decoder(&format!("{{schema: 'payload:binary', compression: {compression}}}"));
        let out = decode(&d, &Payload::Raw(packed.clone().into()));
        out.rows[0].column(0).as_binary::<i32>().value(0).to_vec()
    };
    assert_eq!([of("auto"), of("none"), of("gzip")], [packed.clone(), packed.clone(), b"21.5".to_vec()]);
}

/// A message that can't be decompressed is one dead letter with the bytes that were sent, and the others are read.
#[test]
fn a_message_that_cannot_be_decompressed_is_a_dead_letter() {
    let good = Payload::Ndjson(gzip(READINGS.as_bytes()).into());
    let cut = gzip(READINGS.as_bytes())[..20].to_vec();
    let bomb = gzip(&vec![b' '; LIMIT + 1]);
    for (settings, sent, reason) in [
        ("auto", cut.clone(), "can't be decompressed: "),
        ("auto", zstd(READINGS.as_bytes())[..20].to_vec(), "can't be decompressed: "),
        ("auto", bomb, "can't be decompressed: it takes more than 16777216 bytes in memory"),
        ("gzip", READINGS.into(), "can't be decompressed: "),
        ("gzip", zstd(READINGS.as_bytes()), "can't be decompressed: "),
    ] {
        let d = decoder(&format!("compression: {settings}"));
        let messages = [Message::new(Payload::Ndjson(sent.clone().into())), Message::new(good.clone())];
        let out = read(&d, &messages);
        assert_eq!(out.records.iter().map(|p| (p.message, p.record)).collect::<Vec<_>>(), [(1, 0), (1, 2)]);
        let [letter, _] = &out.rejected[..] else { panic!("{settings}: {:?}", out.rejected) };
        assert!(letter.reason.starts_with(reason), "{settings}: {}", letter.reason);
        assert_eq!((letter.message, letter.record, letter.records, &letter.payload[..]), (0, None, 1, &sent[..]));
    }
    // With `none`, it is text that can't be read.
    let out = decode(&decoder("compression: none"), &good);
    assert_eq!(rows(&out), 0);
    assert!(out.rejected.iter().all(|r| r.reason.contains("not UTF-8")), "{:?}", out.rejected);
}

/// The records of a compressed message can't be told apart without its text, so it counts as one.
#[test]
fn a_compressed_message_counts_as_one() {
    // Among the compressed bytes are some that would end a line.
    let text: String = (0..5_000).fold(String::new(), |mut text, i| {
        writeln!(text, "{}", i * 7919 % 5003).unwrap();
        text
    });
    for packed in [gzip(text.as_bytes()), zstd(text.as_bytes())] {
        assert!(packed.contains(&b'\n'));
        assert_eq!(count(&[Message::new(Payload::Ndjson(packed.into()))]), 1);
    }
}
