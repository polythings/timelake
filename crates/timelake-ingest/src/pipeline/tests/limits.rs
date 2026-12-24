//! What a pipeline holds in memory, and what it does at its limits.

use super::*;

/// The dead letters' reasons and payloads take memory too, and there may be nothing else: a line of
/// two bytes takes a hundred times that once it is rejected.
#[tokio::test]
async fn rejected_records_count_as_memory() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let lines = 1_000;
    pipeline.push(Payload::Ndjson("x\n".repeat(lines).into())).unwrap();
    let decoded = async {
        while pipeline.stats().held_bytes == 2 * lines {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(SOON, decoded).await.expect("decoded, they count as they did before");
    // A position, a count, a reason, a payload, and what allocating the last two takes.
    let held = pipeline.stats().held_bytes;
    assert!(held > 150 * lines, "{lines} rejected records count as {held} bytes");
}

/// A batch that would take more memory than the pipeline may hold is one dead letter: with a
/// reason for each of its records it would be a hundred times its size.
#[tokio::test]
async fn a_batch_of_too_many_bad_records_is_one_dead_letter() {
    let dir = TempDir::new().unwrap();
    let limits = "buffer: {max_age: 1h, max_bytes: 1MiB}\nlimits: {max_held_bytes: 4MiB}";
    let pipeline = Pipeline::open(config(&dir, limits)).await.unwrap();
    let done = commit(&pipeline, Payload::Ndjson("x\n".repeat(200_000).into()).into()).await;
    assert_eq!((done.rows, done.rejected, done.rejections.len()), (0, 200_000, 1));
    assert_eq!(done.rejections[0].record, None);
    assert!(done.rejections[0].reason.contains("limits.max_held_bytes"), "{done:?}");
    let letter = "SELECT count(*) FROM iot.r_dead_letter WHERE records = 200000 AND length(payload) = 400000";
    assert_eq!(count(&dir, letter).await, 1);
}

/// Arrow rows count with the memory that they keep, from the moment they are accepted. A few rows of
/// a large batch are copied then, so they don't keep all of it.
#[tokio::test]
async fn arrow_rows_count_with_the_memory_they_keep() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let values = Arc::new(Float64Array::from_iter_values((0..100_000).map(f64::from)));
    let large = RecordBatch::try_from_iter([("value", values.clone() as ArrayRef)]).unwrap();
    let kept = || values.values().inner().strong_count();
    let ours = kept();
    // Nothing here waits, so neither batch is decoded yet.
    pipeline.push(large.slice(0, 60_000)).unwrap();
    assert!((800_000..900_000).contains(&pipeline.stats().held_bytes), "{:?}", pipeline.stats());
    let first = kept();
    assert!(first > ours);
    pipeline.push(large.slice(0, 5)).unwrap();
    assert_eq!(kept(), first);
    assert!(pipeline.stats().held_bytes < 900_000, "{:?}", pipeline.stats());
}

#[tokio::test]
async fn rejected_records_fill_the_buffer() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "buffer: {max_rows: 3, max_age: 1h}")).await.unwrap();
    let receipt = pipeline.push(ndjson(&["bad".into(), record("a", 1), "bad".into()])).unwrap();
    assert_eq!(receipt.committed_within(SOON).await.unwrap().rejected, 2);
}

/// Errors quote the value they are about, however long it is.
#[tokio::test]
async fn a_long_reason_is_shortened() {
    let dir = TempDir::new().unwrap();
    let more = "inputs:\n  - type: push\n    name: a\n    decode: {schema: 'time:timestamptz, device:string, v:string'}\n\
                processors:\n  - sql: SELECT time, device, CAST(v AS DOUBLE) AS value FROM batch\n";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let line = format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "v": "{}"}}"#, "é".repeat(100_000));
    let done = commit(&pipeline, ndjson(std::slice::from_ref(&line))).await;
    let reason = &done.rejections[0].reason;
    assert!(reason.len() < 2_000 && reason.starts_with("processor 1: "), "{} bytes", reason.len());
    let letter = format!("SELECT count(*) FROM iot.r_dead_letter WHERE octet_length(payload) = {}", line.len());
    assert_eq!(count(&dir, &letter).await, 1, "the record itself is kept whole");
}

/// A pipeline that refuses a batch has to make room, also if nothing else would commit what it
/// holds: here the buffer has neither its age nor its bytes.
#[tokio::test]
async fn a_refused_batch_makes_the_pipeline_commit() {
    let dir = TempDir::new().unwrap();
    let limits = "buffer: {max_age: 1h, max_bytes: 1MiB}\nlimits: {max_held_bytes: 1MiB}";
    let pipeline = Pipeline::open(config(&dir, limits)).await.unwrap();
    let batch = |s| ndjson(&[format!("{}{}", record("a", s), " ".repeat(600 << 10))]);
    let input = pipeline.input("push").unwrap();
    // Text doesn't stay in memory once it is decoded, so a long value does the same.
    let wide = |s: u32| ndjson(&[record(&"x".repeat(600 << 10), s)]);
    let first = pipeline.push(wide(1)).unwrap();
    assert!(matches!(pipeline.push(wide(2)), Err(PushError::Full { .. })));
    assert_eq!(first.committed_within(SOON).await.expect("nothing makes room").rows, 1);
    tokio::time::timeout(SOON, input.push_when_ready(wide(2))).await.unwrap().unwrap();
    tokio::time::timeout(SOON, input.push_when_ready(batch(3))).await.unwrap().unwrap();
    pipeline.close(LONG).await.unwrap();
    assert_eq!(stored(&dir).await, 3);
}

/// Each run of a processor costs a plan, so a batch full of bad records is searched only so far. The
/// records that weren't told apart are kept together.
#[tokio::test]
async fn the_search_for_bad_records_ends() {
    let dir = TempDir::new().unwrap();
    let more = "limits: {max_bad_records: 1}\ninputs:\n  - type: push\n    name: a\n    \
                decode: {schema: 'time:timestamptz, device:string, v:string'}\n\
                processors:\n  - sql: SELECT time, device, CAST(v AS DOUBLE) AS value FROM batch\n";
    let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
    let line = |v: &str| format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "v": "{v}"}}"#);
    let mut lines = vec![line("1"); 8];
    lines[5] = line("?");
    lines.insert(2, "{".into());
    // One bad record among eight is found.
    let done = commit(&pipeline, ndjson(&lines)).await;
    assert_eq!((done.rows, done.rejected), (7, 2), "{done:?}");
    // With another one, both halves fail, and then the search ends.
    lines[3] = line("?");
    let done = commit(&pipeline, ndjson(&lines)).await;
    assert_eq!((done.rows, done.rejected), (2, 7), "{done:?}");
    for (first, n) in [(3, 2), (5, 4)] {
        let sent = lines[first..first + n].join("\n");
        let letter = format!(
            "SELECT count(*) FROM iot.r_dead_letter WHERE record = {first} AND records = {n} AND payload = '{sent}' \
             AND reason LIKE 'at least one of these {n} records: processor 1: %'"
        );
        assert_eq!(count(&dir, &letter).await, 1, "{done:?}");
    }
}
