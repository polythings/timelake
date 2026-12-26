//! The HTTP input of a pipeline whose commits fail.

use serde_json::json;

use super::*;
use crate::HttpServer;
use crate::config::InputConfig;

/// A commit that takes too long is answered with 503 before the client gives up, and a retry with the
/// same key is safe. A full pipeline answers 429 at once.
#[tokio::test]
async fn waits_are_capped_and_a_full_pipeline_refuses() {
    let dir = TempDir::new().unwrap();
    let more = "inputs: [{type: http, name: web, listen: '127.0.0.1:0', ack_timeout: 2s}]\n\
                buffer: {max_rows: 1, max_age: 1s, max_bytes: 1MiB}\nlimits: {max_held_bytes: 1MiB}";
    let InputConfig::Http(input) = config(&dir, more).inputs[0].clone() else { panic!("not an HTTP input") };
    let permits = Arc::new(Semaphore::new(0));
    let (pipeline, _) = open_faulty(&dir, more, Fault::HangUntilPermitted(permits.clone())).await;
    let server = HttpServer::bind(&pipeline, input).await.unwrap();
    let url = format!("http://{}/ingest", server.local_addr().unwrap());
    tokio::spawn(server.serve(std::future::pending()));
    let client = reqwest::Client::new();
    let post = async |key: &str, body: String| {
        client.post(&url).header("idempotency-key", key).body(body).send().await.unwrap()
    };
    // There is room for one of these.
    let record = json!({"time": "2026-01-01T00:00:00Z", "device": "a".repeat(600 << 10), "value": 1.5}).to_string();

    let response = post("one", record.clone()).await;
    assert_eq!((response.status().as_u16(), &response.headers()["retry-after"]), (503, &"1".parse().unwrap()));
    assert!(response.text().await.unwrap().contains("may still be"));
    assert_eq!(post("two", record.clone()).await.status(), 429);
    // Known by its key, so its body isn't needed. A client that sends a large one gets the answer.
    assert_eq!(post("one", " ".repeat(16 << 20)).await.status(), 503);
    permits.add_permits(1);
    while post("one", record.clone()).await.status() != 200 {}
    assert_eq!((pipeline.stats().batches, stored(&dir).await), (1, 1));
}

/// A client whose batch doesn't fit the table any more is asked for it again, as when the pipeline is full.
#[tokio::test]
async fn a_client_sends_a_batch_again_when_the_schema_has_changed() {
    let dir = TempDir::new().unwrap();
    let more = "inputs: [{type: http, name: web, listen: '127.0.0.1:0'}]\nbuffer: {max_rows: 1, max_age: 1s}";
    let InputConfig::Http(input) = config(&dir, more).inputs[0].clone() else { panic!("not an HTTP input") };
    let permits = Arc::new(Semaphore::new(0));
    let (pipeline, table) = open_faulty(&dir, more, Fault::HangUntilPermitted(permits.clone())).await;
    let server = HttpServer::bind(&pipeline, input).await.unwrap();
    let url = format!("http://{}/ingest", server.local_addr().unwrap());
    tokio::spawn(server.serve(std::future::pending()));
    let post = |key: &'static str, body: String| {
        reqwest::Client::new().post(&url).header("idempotency-key", key).body(body).send()
    };
    let first = tokio::spawn(post("one", record("a", 1)));
    table.attempted(1).await;
    changes::drop_column(&dir, "value").await;
    permits.add_permits(1);
    let response = first.await.unwrap().unwrap();
    assert_eq!((response.status().as_u16(), &response.headers()["retry-after"]), (503, &"1".parse().unwrap()));
    assert!(response.text().await.unwrap().contains("send the batch again"));
    // Now the record is judged by the new schema.
    let response = post("one", record("a", 1)).await.unwrap();
    assert_eq!(response.status(), 422);
    assert!(response.text().await.unwrap().contains("\\\"value\\\""));
    permits.add_permits(1);
    let without = r#"{"time": "2026-01-01T00:00:02Z", "device": "a"}"#;
    assert_eq!(post("two", without.into()).await.unwrap().status(), 200);
    assert_eq!((stored(&dir).await, pipeline.stats().returned), (1, 1));
}
