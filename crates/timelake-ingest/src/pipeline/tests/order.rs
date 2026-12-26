//! Of two copies of a row, the one that was accepted later counts: the later batch, and in one batch
//! the later record. The table finds the copies by its insertion time, or without one by the commit.

use futures::future::join_all;

use super::changes::{hide, open_with_broken_join, show_joined_table};
use super::*;

/// One reading of device `a`.
fn reading(value: u32) -> String {
    format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "value": {value}}}"#)
}

fn batch(value: u32, id: Option<&str>) -> Batch {
    let batch = ndjson(&[reading(value)]);
    id.map_or(batch.clone(), |id| batch.with_id(id))
}

/// A lake whose table has an insertion time, or none.
async fn lake_with(ingest_time: bool) -> TempDir {
    let dir = TempDir::new().unwrap();
    let schema = timelake::parse_schema("time:timestamptz, device:string, value:double").unwrap();
    let options = TableOptions {
        time_column: Some("time".into()),
        series_key: vec!["device".into()],
        ingest_time: Some(ingest_time),
        ..TableOptions::default()
    };
    lake(&dir).create_table("iot.r", &schema, options).await.unwrap();
    dir
}

/// The one value that queries return, and that is left after compaction.
async fn value(dir: &TempDir) -> i64 {
    let sql = "SELECT CASE WHEN count(*) = 1 THEN CAST(max(value) AS BIGINT) END FROM iot.r";
    let before = count(dir, sql).await;
    let table = lake(dir).table("iot.r").await.unwrap();
    table.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!((count(dir, sql).await, stored(dir).await), (before, 1));
    before
}

const IDS: [[Option<&str>; 2]; 4] =
    [[None, None], [Some("one"), None], [None, Some("two")], [Some("one"), Some("two")]];

/// Batches are decoded a few at a time. The first one waits here for a table its processor can't
/// read, so the second is ready before it.
#[tokio::test]
async fn the_later_batch_counts_also_if_it_is_ready_first() {
    let cases = [true, false].into_iter().flat_map(|ingest_time| IDS.map(|ids| (ingest_time, ids)));
    let run = async |(ingest_time, [first, second]): (bool, [Option<&str>; 2])| {
        let dir = lake_with(ingest_time).await;
        let pipeline = open_with_broken_join(&dir, hide).await;
        pipeline.push(batch(1, first)).unwrap();
        // The more often it has failed, the longer it waits before it tries again.
        while pipeline.stats().failures < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        show_joined_table(&dir);
        pipeline.push(batch(2, second)).unwrap();
        // A batch that is ready takes another amount of memory than its payload.
        let accepted = pipeline.stats().held_bytes;
        while pipeline.stats().held_bytes == accepted {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let was_first = pipeline.stats().failing.is_some();
        tokio::time::timeout(SOON, pipeline.flush()).await.expect("the pipeline stalls").unwrap();
        assert_eq!(value(&dir).await, 2, "{ingest_time} {first:?} {second:?}");
        was_first
    };
    let ready_first = join_all(cases.map(run)).await;
    assert!(ready_first.contains(&true), "the first batch was always ready first");
}

/// One flush or two, and records that bring an insertion time, which is the same for both.
#[tokio::test]
async fn the_later_batch_counts_whatever_tells_them_apart() {
    let own = |value: u32, id: Option<&str>| {
        let record = reading(value).replace('}', r#", "_ingest_ts": "2026-01-02T00:00:00Z"}"#);
        let batch = ndjson(&[record]);
        id.map_or(batch.clone(), |id| batch.with_id(id))
    };
    for ids @ [first, second] in IDS {
        for (ingest_time, brought) in [(true, true), (true, false), (false, false)] {
            for flushes in [1, 2] {
                let dir = lake_with(ingest_time).await;
                let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
                let batch = |value, id| if brought { own(value, id) } else { batch(value, id) };
                pipeline.push(batch(1, first)).unwrap();
                if flushes == 2 {
                    pipeline.flush().await.unwrap();
                }
                pipeline.push(batch(2, second)).unwrap();
                pipeline.flush().await.unwrap();
                assert_eq!(value(&dir).await, 2, "{ids:?} {ingest_time} {brought} {flushes}");
            }
        }
    }
}

/// The later record of a batch counts, also if records between them are rejected, which makes the
/// pipeline take the batch apart, and if a join gives the rows in the order of the other table.
#[tokio::test]
async fn the_later_record_of_a_batch_counts() {
    // In the joined table the device of the last record comes first.
    let joined = "inputs:\n  - type: push\n    name: a\n    decode: {schema: 'time:timestamptz, tag:string, value:string'}\n\
                  processors:\n  - sql: SELECT b.time, 'a' AS device, CAST(b.value AS DOUBLE) AS value FROM batch b \
                  JOIN timelake.iot.site s ON s.device = b.tag\n";
    let tagged =
        |tag: &str, value: &str| format!(r#"{{"time": "2026-01-01T00:00:00Z", "tag": "{tag}", "value": "{value}"}}"#);
    let plain: Vec<String> = (1..=9).map(reading).collect();
    let mut with_bad = plain.clone();
    with_bad.insert(3, r#"{"device": "a", "value": 10}"#.into());
    with_bad.insert(7, "?".into());
    let by_tag = [tagged("z", "1"), tagged("b", "2"), tagged("a", "9")].to_vec();
    let by_tag_with_bad = [tagged("z", "1"), tagged("b", "?"), tagged("m", "2"), tagged("a", "9")].to_vec();
    for ingest_time in [true, false] {
        for (more, lines, rows) in
            [("", &plain, 9), ("", &with_bad, 9), (joined, &by_tag, 3), (joined, &by_tag_with_bad, 3)]
        {
            let dir = lake_with(ingest_time).await;
            let mut site = config(&dir, "");
            site.outputs.table.name = "iot.site".parse().unwrap();
            let devices: Vec<_> = ('a'..='z').map(|device| record(&device.to_string(), 1)).collect();
            commit(&Pipeline::open(site).await.unwrap(), ndjson(&devices)).await;
            let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
            let done = commit(&pipeline, ndjson(lines)).await;
            assert_eq!((done.rows, done.rejected), (rows, lines.len() - rows), "{done:?}");
            assert_eq!(value(&dir).await, 9, "{ingest_time} {more} {lines:?}");
        }
    }
    let dir = lake_with(true).await;
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    // The value of `row` is 1.
    let mut arrow = vec![row("a", 0); 2];
    arrow[0] = RecordBatch::try_new(arrow[0].schema(), {
        let mut columns = arrow[0].columns().to_vec();
        columns[2] = Arc::new(Float64Array::from(vec![2.0]));
        columns
    })
    .unwrap();
    commit(&pipeline, Payload::Arrow(arrow).into()).await;
    assert_eq!(value(&dir).await, 1);
}

/// Of messages whose source says when it got them, the one that it got last counts, wherever that is in the batch: also
/// if a record can't be stored, for which the pipeline takes the batch apart, and if a processor sorts the rows.
#[tokio::test]
async fn the_message_that_the_source_got_last_counts() {
    let cast = "inputs:\n  - type: push\n    name: a\n    \
                decode: {schema: 'time:timestamptz, device:string, text:string'}\n\
                processors:\n  - sql: SELECT time, device, CAST(text AS DOUBLE) AS value FROM batch\n";
    let sorted = "processors:\n  - sql: SELECT * FROM batch ORDER BY value DESC\n  \
                  - sql: SELECT * FROM batch WHERE value <> 2\n";
    // The time of the readings, in µs.
    let new_year = 1_767_225_600_000_000_i64;
    let message = |(text, inserted): (String, i64)| Message {
        inserted: Some(new_year + inserted),
        ..Message::new(Payload::Json(text.into()))
    };
    let number = |(value, inserted)| message((reading(value), inserted));
    let text = |(value, inserted): (&str, i64)| {
        let record = format!(r#"{{"time": "2026-01-01T00:00:00Z", "device": "a", "text": "{value}"}}"#);
        message((record, inserted))
    };
    let numbers = || [(4, 100), (9, 500), (1, 200), (2, 300), (3, 400)].map(number);
    let texts = [("4", 100), ("9", 500), ("?", 600), ("1", 200), ("2", 300), ("3", 400)].map(text);
    let cases: [(&str, Vec<Message>); 3] = [("", numbers().into()), (sorted, numbers().into()), (cast, texts.into())];
    for (more, messages) in cases {
        let dir = lake_with(true).await;
        let pipeline = Pipeline::open(config(&dir, more)).await.unwrap();
        let sent = messages.len();
        let done = commit(&pipeline, Batch::from_iter(messages)).await;
        assert_eq!(
            (done.rows + done.rejected, done.rejected),
            (if more == sorted { 4 } else { sent }, sent - 5),
            "{done:?}"
        );
        assert_eq!(value(&dir).await, 9, "{more}");
    }
}
