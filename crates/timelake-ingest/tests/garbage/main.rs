//! Bodies as nobody would write them: whatever is sent, the pipeline answers, doesn't panic, and
//! takes no more memory or time than it may.
#![expect(clippy::unwrap_used, reason = "test code")]

mod around;
mod costly;

use std::collections::HashMap;
use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use peak_alloc::PeakAlloc;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{RngExt, SeedableRng};
use tempfile::TempDir;
use timelake::arrow::array::{
    ArrayRef, AsArray, DictionaryArray, Float64Array, Int8Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use timelake::arrow::compute::cast;
use timelake::arrow::datatypes::{DataType, Int64Type};
use timelake::arrow::ipc::CompressionType;
use timelake::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use timelake::{Lake, Session, TableOptions};
use timelake_ingest::config::EpochUnit;
use timelake_ingest::{Batch, Committed, Config, Message, Payload, Pipeline};

/// Counts this process's memory, so this file has one test.
#[global_allocator]
static MEMORY: PeakAlloc = PeakAlloc;

const MIB: usize = 1 << 20;
/// `limits.max_held_bytes` of the pipeline.
const HELD: usize = 4 * MIB;

fn batch(rng: &mut StdRng) -> RecordBatch {
    let rows = rng.random_range(1..200);
    let text = StringArray::from_iter_values((0..rows).map(|i| format!("device-{}", i % 7)));
    let time = TimestampMicrosecondArray::from_iter_values((0..rows).map(|i| i * 1_000_000)).with_timezone("UTC");
    let as_type = |data_type| cast(&text, &data_type).unwrap();
    let dictionary = DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8));
    let device = [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8, dictionary].choose(rng).unwrap().clone();
    let mut columns: Vec<(&str, ArrayRef)> = vec![("time", Arc::new(time)), ("device", as_type(device))];
    if rng.random() {
        columns.push(("value", Arc::new(Float64Array::from_iter_values((0..rows).map(|i| i as f64)))));
    }
    if rng.random() {
        // Types without a column, which end up in dead letters.
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>((0..rows).map(|i| Some(vec![Some(i); 3])));
        columns.push(("list", Arc::new(list.clone())));
        columns.push(("map", Arc::new(StructArray::try_from(vec![("a", Arc::new(list) as ArrayRef)]).unwrap())));
    }
    RecordBatch::try_from_iter(columns).unwrap()
}

fn stream(rng: &mut StdRng) -> Vec<u8> {
    let compression = [None, Some(CompressionType::LZ4_FRAME), Some(CompressionType::ZSTD)].choose(rng).copied();
    let options = IpcWriteOptions::default().try_with_compression(compression.flatten()).unwrap();
    let batch = batch(rng);
    let mut writer = StreamWriter::try_new_with_options(vec![], &batch.schema(), options).unwrap();
    for _ in 0..rng.random_range(1..3) {
        writer.write(&batch).unwrap();
    }
    writer.into_inner().unwrap()
}

fn lines(rng: &mut StdRng) -> Vec<u8> {
    let values =
        ["1.5", "-0", "1e999", "null", "\"x\"", "[1, [2]]", "{\"a\": 1}", "true", "\"\\u00e9\"", "9007199254740993"];
    let names = ["time", "device", "value", "nope", "\\u0076alue", ""];
    let mut out = vec![];
    for _ in 0..rng.random_range(1..50) {
        let mut fields = vec![r#""time": "2026-01-01T00:00:00Z""#.to_string()];
        for _ in 0..rng.random_range(0..4) {
            fields.push(format!("\"{}\": {}", names.choose(rng).unwrap(), values.choose(rng).unwrap()));
        }
        out.extend_from_slice(format!("{{{}}}\n", fields.join(", ")).as_bytes());
    }
    out
}

fn influx(rng: &mut StdRng) -> Vec<u8> {
    let values = ["1.5", "-0", "1e999", "3i", "\"x\"", "\"a\\\"b\nc\"", "t", "NaN", "9007199254740993i", ""];
    let names = ["time", "device", "value", "no\\ pe", "a\\=b", ""];
    let mut out = vec![];
    for _ in 0..rng.random_range(1..50) {
        out.extend_from_slice(b"m\\,1");
        for _ in 0..rng.random_range(0..3) {
            let tag = ["a", "b\\ c", "\"", ""].choose(rng).unwrap();
            write!(out, ",{}={tag}", names.choose(rng).unwrap()).unwrap();
        }
        out.extend_from_slice(b" value=1");
        for _ in 0..rng.random_range(0..3) {
            write!(out, ",{}={}", names.choose(rng).unwrap(), values.choose(rng).unwrap()).unwrap();
        }
        writeln!(out, "{}", [" 1767225600000000000", "", " soon", " 5"].choose(rng).unwrap()).unwrap();
    }
    out
}

/// Damages `body` in one of the ways a body can be: cut off, random bytes, false lengths, a part
/// that is missing or given twice.
fn damage(rng: &mut StdRng, body: &mut Vec<u8>) {
    let at = rng.random_range(0..body.len());
    match rng.random_range(0..6) {
        0 => body.truncate(at),
        1 => body[at] = rng.random(),
        2 => body[at] ^= 1 << rng.random_range(0..8),
        3 => {
            // Lengths and offsets are at multiples of four.
            let at = at / 4 * 4;
            let number = *[i64::MAX, i64::MIN, -1, 0, 1 << 32, 1 << 20, 7].choose(rng).unwrap();
            let bytes = &number.to_le_bytes()[..[4, 8].choose(rng).copied().unwrap()];
            let end = body.len().min(at + bytes.len());
            body[at..end].copy_from_slice(&bytes[..end - at]);
        }
        4 => {
            let end = body.len().min(at + rng.random_range(1..64));
            body.drain(at..end);
        }
        _ => {
            let part = body[at..(at + rng.random_range(1..64)).min(body.len())].to_vec();
            body.splice(at..at, part);
        }
    }
}

fn body(rng: &mut StdRng) -> Payload {
    let kind = rng.random_range(0..12);
    let mut bytes = match kind {
        0..6 => stream(rng),
        6..9 => lines(rng),
        9..11 => influx(rng),
        _ => (0..rng.random_range(1..500)).map(|_| rng.random()).collect(),
    };
    for _ in 0..rng.random_range(0..4) {
        if !bytes.is_empty() {
            damage(rng, &mut bytes);
        }
    }
    match (kind, rng.random_range(0..10)) {
        (0..6, 0..9) => Payload::ArrowIpc(bytes.into()),
        (9..11, 0..9) => Payload::LineProtocol { lines: bytes.into(), unit: EpochUnit::Nanos },
        (_, 0..5) => Payload::Ndjson(bytes.into()),
        (_, 5..8) => {
            let records = String::from_utf8_lossy(&bytes).trim().replace('\n', ",");
            Payload::Json(format!("[{records}]").into())
        }
        _ => Payload::Json(bytes.into()),
    }
}

fn line_protocol(lines: String) -> Payload {
    Payload::LineProtocol { lines: lines.into(), unit: EpochUnit::Nanos }
}

/// Bodies that are small and claim, or make, a lot.
fn bombs() -> Vec<Payload> {
    // 200 MB of text, and 8 MB of zeros.
    let text = Arc::new(StringArray::from(vec!["x".repeat(100_000)]));
    let repeated = DictionaryArray::new(Int8Array::from(vec![0; 2_000]), text);
    let repeated = RecordBatch::try_from_iter([("device", Arc::new(repeated) as ArrayRef)]).unwrap();
    let zeros = RecordBatch::try_from_iter([("value", Arc::new(Float64Array::from(vec![0.0; MIB])) as ArrayRef)]);
    let stream = |batch: &RecordBatch, compression| {
        let options = IpcWriteOptions::default().try_with_compression(compression).unwrap();
        let mut writer = StreamWriter::try_new_with_options(vec![], &batch.schema(), options).unwrap();
        writer.write(batch).unwrap();
        writer.into_inner().unwrap()
    };
    let zeros = zeros.unwrap();
    vec![
        Payload::ArrowIpc(vec![0xff, 0xff, 0xff, 0x7f].into()),
        Payload::ArrowIpc(vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f].into()),
        Payload::ArrowIpc(stream(&repeated, None).into()),
        Payload::ArrowIpc(stream(&zeros, Some(CompressionType::ZSTD)).into()),
        Payload::ArrowIpc(stream(&zeros, Some(CompressionType::LZ4_FRAME)).into()),
        Payload::Ndjson("x\n".repeat(MIB).into()),
        Payload::Ndjson("{}\n".repeat(MIB).into()),
        Payload::Json(format!("[{}1]", "1,".repeat(MIB)).into()),
        Payload::Json(format!("{{{}\"\":1}}", "\"\":1,".repeat(MIB / 2)).into()),
        Payload::Json("[".repeat(MIB).into()),
        line_protocol("m a=1\n".repeat(MIB / 2)),
        line_protocol(format!("m{} value=1", ",a=b".repeat(MIB / 2))),
        line_protocol(format!("m value=1{}", ",a=1".repeat(MIB / 2))),
        line_protocol(format!("m,a={} value=1", "\\ ".repeat(MIB / 2))),
        Payload::Json(format!("{{\"device\": {}}}", "[".repeat(MIB)).into()),
    ]
}

/// `messages` as one batch.
fn json(messages: &[&str]) -> Batch {
    messages.iter().map(|text| Message::new(Payload::Json((*text).to_owned().into()))).collect()
}

/// The most memory (bytes) that `batch` takes: until it is read, and until it is committed.
async fn memory_for(pipeline: &Pipeline, batch: Batch) -> (usize, usize, Committed) {
    // What the engine writes for readers after a commit takes memory, too.
    timelake::flush().await;
    let before = MEMORY.current_usage();
    MEMORY.reset_peak_usage();
    let receipt = pipeline.push(batch).unwrap();
    // A batch that is ready takes another amount of memory than its messages.
    let sent = pipeline.stats().held_bytes;
    while pipeline.stats().held_bytes == sent {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let read = MEMORY.peak_usage() - before;
    MEMORY.reset_peak_usage();
    pipeline.flush().await.unwrap();
    let done = receipt.committed_within(Duration::from_secs(60)).await.unwrap();
    (read, MEMORY.peak_usage() - before, done)
}

/// The most memory (bytes) that `batches` take until they are committed, all of them sent at once.
async fn memory_for_all(pipeline: &Pipeline, batches: Vec<Batch>) -> (usize, Vec<Committed>) {
    timelake::flush().await;
    let before = MEMORY.current_usage();
    MEMORY.reset_peak_usage();
    let receipts: Vec<_> = batches.into_iter().map(|batch| pipeline.push(batch).unwrap()).collect();
    pipeline.flush().await.unwrap();
    let mut done = vec![];
    for receipt in receipts {
        done.push(receipt.committed_within(Duration::from_secs(60)).await.unwrap());
    }
    (MEMORY.peak_usage() - before, done)
}

/// A message of 1.4 MB has a text of 100 kB beside 100,000 readings, and would make rows of 10 GB. Reading
/// it ends at the limit. It is a dead letter as it was sent, and the message that came with it is stored.
async fn one_text_for_many_readings(lake: &Lake, warehouse: &str) {
    // Commits nothing by itself, so that reading and writing are measured one after the other. The engine's cache
    // of metadata has a limit of its own. It keeps the newest dead letter of each input with every version.
    let yaml = format!(
        "name: nested\nwarehouse: {warehouse}\noutputs: {{table: {{name: iot.r}}}}\n\
         inputs: [{{name: push, type: push, decode: {{records: readings}}}}]\nbuffer: {{max_age: 1h, max_bytes: {HELD}}}\n\
         limits: {{max_held_bytes: {HELD}}}\nstorage: {{timelake_metadata_cache_bytes: '{MIB}'}}"
    );
    let pipeline = Pipeline::open(Config::from_yaml(&yaml).unwrap()).await.unwrap();
    let message = |readings: usize, end: &str| {
        let readings = vec![r#"{"value": 1}"#; readings].join(",");
        let device = "x".repeat(100_000);
        format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "{device}", "readings": [{readings}{end}"#)
    };
    // As large, but it can't be read at all.
    let (_, broken, done) = memory_for(&pipeline, json(&[&message(100_000, "")])).await;
    assert_eq!((done.rows, done.rejected), (0, 1), "{:?}", done.rejections);
    let (large, small) = (message(100_000, "]}"), message(3, "]}"));
    let (read, written, done) = memory_for(&pipeline, json(&[&large, &small])).await;
    assert_eq!((done.rows, done.rejected), (3, 1), "{:?}", done.rejections);
    let rejection = &done.rejections[0];
    assert!(rejection.message == 0 && rejection.reason.contains("limits.max_held_bytes"), "{rejection:?}");
    // Rows that grow are copied to a place of twice the size, so for a moment they take three times as much.
    assert!(read < 4 * HELD, "{} KiB", read / 1024);
    // What a dead letter takes until it is in a Parquet file has nothing to do with the rows it would make.
    assert!(written < broken + HELD, "{} KiB, and {} KiB for a broken one", written / 1024, broken / 1024);
    // 28 messages of 128 kB, each for 200 MB of rows: as one batch, and as a batch each. The limit holds for the
    // one that goes on beyond its share, which can take three times as much while its rows grow. Meanwhile three
    // others can have a share each. That makes 3.75 times the limit, beside what messages of that size take that can't
    // be read at all. Four that each take the whole limit would make 12.
    let batches = |end: &str| -> [Vec<Batch>; 2] {
        let messages: Vec<_> = (0..28).map(|_| Message::new(Payload::Json(message(2_000, end).into()))).collect();
        [vec![messages.iter().cloned().collect()], messages.into_iter().map(Batch::from).collect()]
    };
    for (broken, large) in batches("").into_iter().zip(batches("]}")) {
        let n = large.len();
        let (least, _) = memory_for_all(&pipeline, broken).await;
        let (most, done) = memory_for_all(&pipeline, large).await;
        let sums = (done.iter().map(|one| one.rows).sum::<usize>(), done.iter().map(|one| one.rejected).sum::<usize>());
        assert_eq!(sums, (0, 28), "{done:?}");
        println!("28 messages in {n} batches: {} KiB, and {} KiB for broken ones", most / 1024, least / 1024);
        assert!(most < least + 5 * HELD, "{} KiB, and {} KiB for broken ones", most / 1024, least / 1024);
    }
    pipeline.close(Duration::from_secs(60)).await.unwrap();

    let sql = "SELECT payload FROM iot.r_dead_letter WHERE pipeline = 'nested' AND length(payload) > 1000000 AND \
               reason LIKE '%max_held_bytes%'";
    let letters = Session::new(lake.clone()).sql(sql).await.unwrap().collect().await.unwrap();
    let letters: Vec<_> = letters.iter().flat_map(|rows| cast(rows.column(0), &DataType::Utf8)).collect();
    let letters: Vec<_> = letters.iter().flat_map(|payload| payload.as_string::<i32>().iter().flatten()).collect();
    assert!(letters == [large], "{} dead letters", letters.len());
}

#[tokio::test]
async fn garbage_is_answered_within_the_memory_limit() {
    let dir = TempDir::new().unwrap();
    let warehouse = dir.path().display().to_string();
    let lake = Lake::open(&warehouse, HashMap::new()).unwrap();
    // A wide table: a short record makes a long row.
    let numbers: Vec<_> = (0..60).map(|c| format!("c{c}:double")).collect();
    let columns = format!("time:timestamptz, device:string, value:double, measurement:string, {}", numbers.join(", "));
    let schema = timelake::parse_schema(&columns).unwrap();
    let properties = HashMap::from([("timelake.auto-maintain".into(), "false".into())]);
    let options = TableOptions { time_column: Some("time".into()), properties, ..TableOptions::default() };
    lake.create_table("iot.r", &schema, options).await.unwrap();
    let yaml = format!(
        "name: p\nwarehouse: {warehouse}\noutputs: {{table: {{name: iot.r}}}}\n\
         buffer: {{max_age: 1h, max_bytes: 1MiB}}\nlimits: {{max_held_bytes: {HELD}}}"
    );
    let pipeline = Pipeline::open(Config::from_yaml(&yaml).unwrap()).await.unwrap();

    // The same bodies in every run.
    let mut rng = StdRng::seed_from_u64(36);
    let mut bodies = bombs();
    bodies.extend((0..1_000).map(|_| body(&mut rng)));
    let costly = [
        (costly::short_frames(), "too many LZ4 buffers"),
        (costly::one_frame_for_all(), "compressed buffers overlap"),
        (costly::growing_dictionary(), "limits.max_held_bytes"),
        (costly::many_dictionaries(), "too many dictionaries"),
    ];
    let input = pipeline.input("push").unwrap();
    // Compaction of either table takes memory of its own, which grows with the files, not a body.
    input.push(Payload::Json("1".into())).unwrap();
    pipeline.flush().await.unwrap();
    let dead_letters = lake.table("iot.r_dead_letter").await.unwrap();
    dead_letters.set_properties(&[("auto-maintain", Some("false"))]).await.unwrap();
    let (mut rows, mut rejected) = (0, 0);
    let before = MEMORY.current_usage();
    MEMORY.reset_peak_usage();
    for some in bodies.chunks(300) {
        let mut receipts = vec![];
        for body in some {
            receipts.push(input.push_when_ready(body.clone()).await.unwrap());
        }
        pipeline.flush().await.unwrap();
        for receipt in receipts {
            let done = receipt.committed_within(Duration::from_secs(60)).await.unwrap();
            rows += done.rows;
            rejected += done.rejected;
        }
    }
    for (body, reason) in &costly {
        let started = Instant::now();
        let receipt = input.push(Payload::ArrowIpc(body.clone().into())).unwrap();
        pipeline.flush().await.unwrap();
        let done = receipt.committed_within(Duration::from_secs(60)).await.unwrap();
        let took = started.elapsed();
        assert!(done.rejections[0].reason.contains(reason), "{reason} in {took:?}: {:?}", done.rejections);
        assert!(took < Duration::from_secs(10), "{reason}: {took:?}");
    }
    let most = MEMORY.peak_usage() - before;
    pipeline.close(Duration::from_secs(60)).await.unwrap();
    let stats = pipeline.stats();
    assert_eq!(stats.panics, 0, "a body made the pipeline panic: see its message above");
    assert_eq!((stats.batches, stats.held_batches), (u64::try_from(1 + bodies.len() + costly.len()).unwrap(), 0));
    assert!(rows > 3_000 && rejected > 3_000, "{stats:?}");
    // Several batches are decoded at the same time, each into rows of its own, and a commit has
    // copies of what it writes.
    assert!(most < 100 * MIB, "{} MiB", most / MIB);
    one_text_for_many_readings(&lake, &warehouse).await;
    around::much_around_the_records(&warehouse, bombs()).await;
    around::many_messages_that_are_written_out(&lake, &warehouse).await;
}
