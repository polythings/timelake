//! What services put into a stream, as the page on ingestion describes it.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};

use super::*;

pub(super) fn push_input(decode: &str) -> String {
    format!("inputs:\n  - type: push\n    name: telemetry\n    decode:\n{decode}")
}

/// The rows of the output table as `device value second`, in this order.
async fn rows(dir: &TempDir) -> Vec<String> {
    let sql = "SELECT concat_ws(' ', device, value, date_part('second', time)) AS row FROM iot.r ORDER BY 1";
    let batches = Session::new(lake(dir)).sql(sql).await.unwrap().collect().await.unwrap();
    batches.iter().flat_map(|b| b.column(0).as_string::<i32>().iter().map(|s| s.unwrap().into())).collect()
}

/// As a rule `SELECT encode(*, 'base64') AS payload, topic() AS topic, timestamp() AS received_at` of AWS
/// `IoT` Core sends it: the reading is packed, and the device is a part of the topic.
#[tokio::test]
async fn an_iot_rule_s_envelope_with_many_readings() {
    let dir = TempDir::new().unwrap();
    let decode = "      envelope: {field: payload}\n      records: readings\n      time_unit: ms\n      \
                  schema: 'topic:string, received_at:timestamptz, t:timestamptz, value:double'\n";
    let sql = "processors:\n  - sql: SELECT coalesce(t, received_at) AS time, split_part(topic, '/', 2) AS device, \
               value FROM batch\n";
    let pipeline = Pipeline::open(config(&dir, &(push_input(decode) + sql))).await.unwrap();
    let message = |topic: &str, content: Value| {
        let payload = BASE64.encode(content.to_string());
        json!({"payload": payload, "topic": topic, "received_at": 1_767_225_609_000_u64}).to_string()
    };
    let batch = [
        message("plant/a/data", json!({"readings": [{"t": 1_767_225_601_000_u64, "value": 1.5}, {"value": 2}]})),
        message("plant/b/data", json!({"t": 1_767_225_602_000_u64, "value": 3})),
        message("plant/c/data", json!({"readings": [{"value": "?"}, {"value": 4}]})),
    ];
    let done = commit(&pipeline, ndjson(&batch)).await;
    assert_eq!((done.rows, done.rejected, done.rejections[0].record), (4, 1, Some(3)));
    assert_eq!(rows(&dir).await, ["a 1.5 1", "a 2.0 9", "b 3.0 2", "c 4.0 9"]);
    let letter = "SELECT count(*) FROM iot.r_dead_letter WHERE payload = \
                  '{\"received_at\":1767225609000,\"topic\":\"plant/c/data\",\"payload\":{\"readings\":[{\"value\":\"?\"}]}}'";
    assert_eq!(count(&dir, letter).await, 1);
}

/// Two producers with fields of different names.
#[tokio::test]
async fn several_shapes_in_one_stream() {
    let dir = TempDir::new().unwrap();
    let decode =
        "      schema: 'time:timestamptz, ts:timestamptz, device:string, id:string, value:double, temp_f:double'\n";
    let sql = "processors:\n  - sql: SELECT coalesce(time, ts) AS time, coalesce(device, id) AS device, \
               coalesce(value, (temp_f - 32) / 1.8) AS value FROM batch\n";
    let pipeline = Pipeline::open(config(&dir, &(push_input(decode) + sql))).await.unwrap();
    let other = r#"{"ts": "2026-01-01T00:00:02Z", "id": "b", "temp_f": 212}"#;
    let done = commit(&pipeline, ndjson(&[record("a", 1), other.into()])).await;
    assert_eq!((done.rows, done.rejected), (2, 0));
    assert_eq!(rows(&dir).await, ["a 1.0 1", "b 100.0 2"]);
}

/// Each of them alone would fit, and all of them together take four times the limit.
#[tokio::test]
async fn the_messages_of_a_batch_share_its_limit() {
    let dir = TempDir::new().unwrap();
    let more = "buffer: {max_bytes: 1MiB}\nlimits: {max_held_bytes: 1MiB}\n";
    let pipeline = Pipeline::open(config(&dir, &(push_input("      records: readings\n") + more))).await.unwrap();
    let message = |n: usize| {
        let device = format!("{n}").repeat(100_000);
        let readings = [0; 5].map(|_| r#"{"value": 1}"#).join(",");
        format!(r#"{{"time": "2026-01-01T00:00:0{n}Z", "device": "{device}", "readings": [{readings}]}}"#)
    };
    let batch: Batch = (0..8).map(|n| Message::new(Payload::Json(message(n).into()))).collect();
    let done = commit(&pipeline, batch).await;
    assert_eq!(done.rows, 10, "{:?}", done.rejections);
    let reasons: Vec<_> = done.rejections.iter().map(|r| r.reason.as_str()).collect();
    assert!(reasons.iter().all(|r| r.contains("other messages of its batch")), "{reasons:?}");
    // The others can be sent again: nothing is lost.
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_dead_letter").await, 6);
    let letters = "SELECT count(DISTINCT payload) FROM iot.r_dead_letter WHERE length(payload) > 100000";
    assert_eq!(count(&dir, letters).await, 6);
}

/// 25,000 rows that take too much make a text that doesn't. It is written last, with the room that is left: none
/// here, so it stays Arrow.
#[tokio::test]
async fn what_can_be_stored_has_room_before_the_text_of_what_can_not() {
    let dir = TempDir::new().unwrap();
    let more = "buffer: {max_bytes: 1MiB}\nlimits: {max_held_bytes: 1MiB}\n";
    let pipeline = Pipeline::open(config(&dir, &(push_input("      records: readings\n") + more))).await.unwrap();
    let devices = DictionaryArray::new(Int8Array::from(vec![0; 25_000]), Arc::new(StringArray::from(vec!["d"; 1])));
    let rows = RecordBatch::try_from_iter([("device", Arc::new(devices) as ArrayRef)]).unwrap();
    let readings: Vec<_> = (0..7).map(|n| format!(r#"{{"time": "2026-01-01T00:00:0{n}Z"}}"#)).collect();
    let good = format!(r#"{{"device": "{}", "readings": [{}]}}"#, "x".repeat(100_000), readings.join(","));
    let batch: Batch = [Payload::Arrow(vec![rows]), Payload::Json(good.into())].map(Message::new).into_iter().collect();
    let done = commit(&pipeline, batch).await;
    assert_eq!((done.rows, done.rejected), (7, 25_000), "{:?}", done.rejections);
    let letters = "SELECT count(*) FROM iot.r_dead_letter WHERE length(payload) BETWEEN 25000 AND 100000";
    assert_eq!(count(&dir, letters).await, 1);
}
