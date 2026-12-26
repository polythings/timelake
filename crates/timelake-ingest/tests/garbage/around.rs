//! JSON messages with more around their records than in them, and Arrow messages that end as text.

use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use timelake::arrow::array::{ArrayRef, AsArray, DictionaryArray, Int8Array, RecordBatch, StringArray};
use timelake::arrow::datatypes::Int64Type;
use timelake::{Lake, Session};
use timelake_ingest::{Config, Message, Payload, Pipeline};

use super::{HELD, MEMORY, MIB, json, memory_for};

const SOON: Duration = Duration::from_secs(60);

/// A pipeline that commits by itself once it holds `max_bytes`, and without the engine's cache, which has a limit of
/// its own.
async fn open(name: &str, warehouse: &str, max_bytes: usize) -> Pipeline {
    let yaml = format!(
        "name: {name}\nwarehouse: {warehouse}\noutputs: {{table: {{name: iot.r}}}}\n\
         inputs: [{{name: push, type: push, decode: {{envelope: {{field: payload, compression: gzip}}, \
         records: readings, unknown_fields: ignore}}}}]\nbuffer: {{max_age: 1h, max_bytes: {max_bytes}}}\n\
         limits: {{max_held_bytes: {HELD}}}\nstorage: {{timelake_metadata_cache_bytes: '{MIB}'}}"
    );
    Pipeline::open(Config::from_yaml(&yaml).unwrap()).await.unwrap()
}

/// `message` as the pipeline expects it, in a few bytes.
fn packed(message: &[u8]) -> String {
    let mut gzip = flate2::write::GzEncoder::new(vec![], flate2::Compression::best());
    gzip.write_all(message).unwrap();
    format!(r#"{{"payload": "{}"}}"#, BASE64.encode(gzip.finish().unwrap()))
}

/// The fields around records are kept while those are read. A field with an empty name takes 5 bytes of text, and
/// 8 times that in memory.
pub(crate) async fn much_around_the_records(warehouse: &str, bombs: Vec<Payload>) {
    // Only reading is measured, and takes about twice the limit at most, the same in every run. The commit of such a
    // message's dead letter takes several times as much (#539). So none is due while a message is read, and
    // `memory_for` waits for what the engine writes after the last one. If the bound fails, look for a commit in
    // between before raising it.
    let pipeline = open("around", warehouse, HELD).await;
    let fields = |field: &str| field.repeat(HELD * 3 / 4 / field.len());
    let (empty, escaped, arrays) = (fields(r#""":0,"#), fields(r#""\n":0,"#), fields(r#""readings":0,"#));
    let readings = r#""readings": [{"value": 1}]"#;
    let mut bodies = vec![];
    for (what, message) in [
        ("beside an array", format!("{{{empty}{readings}}}")),
        ("with escapes", format!("{{{escaped}{readings}}}")),
        ("without an array", format!(r#"{{{empty}"value": 1}}"#)),
        ("the array many times", format!("{{{arrays}{readings}}}")),
    ] {
        let beside = message.replacen('{', r#"{"payload": {"value": 1},"#, 1);
        for (place, body) in [("packed", packed(message.as_bytes())), ("in an envelope", beside)] {
            let (read, _, done) = memory_for(&pipeline, json(&[&body])).await;
            assert_eq!(done.rejected, 1, "{what}, {place}: {:?}", done.rejections);
            println!("fields {what}, {place}: {} KiB", read / 1024);
            assert!(read < 3 * HELD, "fields {what}, {place}: {} KiB", read / 1024);
            bodies.push(Payload::Json(body.into()));
        }
    }
    pipeline.close(SOON).await.unwrap();
    // Several at the same time, with all that is meant to take much without an envelope.
    let pipeline = open("around-all", warehouse, MIB).await;
    for bomb in bombs {
        if let Payload::Json(body) | Payload::Ndjson(body) = &bomb {
            bodies.push(Payload::Json(packed(body).into()));
            bodies.push(bomb);
        }
    }
    timelake::flush().await;
    let (before, input, mut receipts) = (MEMORY.current_usage(), pipeline.input("push").unwrap(), vec![]);
    MEMORY.reset_peak_usage();
    for body in bodies {
        receipts.push(input.push_when_ready(body).await.unwrap());
    }
    pipeline.flush().await.unwrap();
    for receipt in receipts {
        let done = receipt.committed_within(SOON).await.unwrap();
        assert!(done.rejected > 0, "{done:?}");
    }
    let most = MEMORY.peak_usage() - before;
    println!("all of them: {} MiB", most / MIB);
    assert!(most < 100 * MIB, "{} MiB", most / MIB);

    // What is around the items of an array isn't copied for each of them.
    let (many, long) = (r#""":0,"#.repeat(50_000), format!(r#""device": "{}","#, "x".repeat(900_000)));
    for (around, item) in [(&many, r#"{"readings":[]}"#), (&many, "{}"), (&long, r#"{"readings":[]}"#)] {
        let message = format!(r#"{{{around}"payload": [{}]}}"#, vec![item; 200_000].join(","));
        let started = Instant::now();
        let receipt = pipeline.push(json(&[&message])).unwrap();
        pipeline.flush().await.unwrap();
        receipt.committed_within(SOON).await.unwrap();
        println!("200,000 items {item}: {:?}", started.elapsed());
        assert!(started.elapsed() < Duration::from_secs(10), "{item}: {:?}", started.elapsed());
    }
    pipeline.close(SOON).await.unwrap();
}

/// Arrow messages that can't be stored, of a few kB each and with 3.6 MB of text. The limit is for the texts of all
/// of them, and what has no room stays Arrow.
pub(crate) async fn many_messages_that_are_written_out(lake: &Lake, warehouse: &str) {
    let pipeline = open("written", warehouse, HELD).await;
    let text = Arc::new(StringArray::from(vec!["x".repeat(440)]));
    let devices = DictionaryArray::new(Int8Array::from(vec![0; 8_000]), text);
    let rows = RecordBatch::try_from_iter([("device", Arc::new(devices) as ArrayRef)]).unwrap();
    // The table's rows are wide, so these are too large. The others can't be read, as a field has two values.
    let large = Message::new(Payload::Arrow(vec![rows]));
    let unclear = large.clone().with_field("device", "a").with_field("device", "b");
    for (what, message, rejected) in [("too large", large, 28 * 8_000), ("unclear", unclear, 28)] {
        let (read, _, done) = memory_for(&pipeline, vec![message; 28].into_iter().collect()).await;
        assert_eq!((done.rows, done.rejected), (0, rejected), "{:?}", done.rejections);
        println!("28 messages, {what}: {} KiB", read / 1024);
        assert!(read < 3 * HELD, "28 messages, {what}: {} KiB", read / 1024);
    }
    pipeline.close(SOON).await.unwrap();
    let sql = "SELECT count(*), count(*) FILTER (WHERE length(payload) > 3000000) FROM iot.r_dead_letter \
               WHERE pipeline = 'written'";
    let counts = Session::new(lake.clone()).sql(sql).await.unwrap().collect().await.unwrap();
    let count = |c: usize| counts[0].column(c).as_primitive::<Int64Type>().value(0);
    assert_eq!((count(0), count(1)), (56, 2));
}
