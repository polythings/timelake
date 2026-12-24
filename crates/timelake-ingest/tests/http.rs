//! The HTTP input over a real socket on 127.0.0.1, on a lake in a temporary directory.
#![cfg(feature = "http")]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::HashMap;
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;
use timelake::arrow::array::AsArray;
use timelake::arrow::datatypes::Int64Type;
use timelake::{Lake, Session};
use timelake_ingest::config::InputConfig;
use timelake_ingest::{Config, HttpServer, Pipeline};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Service {
    dir: TempDir,
    pipeline: Pipeline,
    url: String,
    client: reqwest::Client,
    stop: Option<oneshot::Sender<()>>,
    server: JoinHandle<()>,
}

impl Service {
    /// A pipeline with one HTTP input, on a port the system chooses.
    async fn start(input: &str, more: &str) -> Self {
        let dir = TempDir::new().unwrap();
        let yaml = format!(
            "name: p\nwarehouse: {}\ninputs: [{{type: http, name: web, listen: '127.0.0.1:0'{input}}}]\noutputs:\n  \
             table:\n    name: iot.r\n    create:\n      schema: 'time:timestamptz, device:string, value:double'\n      \
             time_column: time\n      series_key: [device]\n{more}",
            dir.path().display()
        );
        let config = Config::from_yaml(&yaml).unwrap();
        let InputConfig::Http(http) = config.inputs[0].clone() else { panic!("not an HTTP input") };
        let pipeline = Pipeline::open(config).await.unwrap();
        let server = HttpServer::bind(&pipeline, http).await.unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(server.serve(async move { drop(stopped.await) }));
        Self { dir, pipeline, url, client: reqwest::Client::new(), stop: Some(stop), server }
    }

    fn post(&self, path: &str, content_type: &str, body: impl Into<reqwest::Body>) -> reqwest::RequestBuilder {
        self.client.post(format!("{}{path}", self.url)).header("content-type", content_type).body(body)
    }

    async fn count(&self, sql: &str) -> i64 {
        let lake = Lake::open(&self.dir.path().display().to_string(), HashMap::new()).unwrap();
        let batches = Session::new(lake).sql(sql).await.unwrap().collect().await.unwrap();
        batches[0].column(0).as_primitive::<Int64Type>().value(0)
    }
}

async fn answer(request: reqwest::RequestBuilder) -> (u16, Value) {
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (status, serde_json::from_str(&response.text().await.unwrap()).unwrap_or(Value::Null))
}

const FAST: &str = "buffer: {max_rows: 1, max_age: 1h}";
const RECORD: &str = r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1.5}"#;

#[tokio::test]
async fn answers_once_rows_are_committed() {
    let s = Service::start("", FAST).await;
    let good = s.post("/ingest", "application/json", RECORD).header("idempotency-key", "one");
    let again = good.try_clone().unwrap();
    assert_eq!(answer(good).await, (200, json!({"rows": 1, "rejected": 0, "duplicate": false})));
    assert_eq!(answer(again).await, (200, json!({"rows": 0, "rejected": 0, "duplicate": true})));
    assert_eq!(s.count("SELECT count(*) FROM iot.r").await, 1);

    let mixed = s.post("/ingest", "application/x-ndjson", format!("{RECORD}\nbad\n"));
    let (status, body) = answer(mixed).await;
    assert_eq!((status, &body["rows"], &body["rejections"][0]["record"]), (200, &json!(1), &json!(1)));
    // Nothing of it could be stored, which a client should notice.
    let (status, body) = answer(s.post("/ingest", "application/json", "{\"x\": 1}")).await;
    assert_eq!((status, &body["rejected"]), (422, &json!(1)));
    assert_eq!(answer(s.post("/ingest", "image/png", "x")).await.0, 415);
    assert_eq!(s.client.get(format!("{}/ingest", s.url)).send().await.unwrap().status(), 405);
}

#[tokio::test]
async fn influxdb_clients_can_write() {
    let s = Service::start(", token: secret, decode: {unknown_fields: ignore}", FAST).await;
    let lines = "weather,device=a value=1.5 1767225600\nweather,device=b value=2i 1767225601\n";
    let write = |lines: &'static str, token: &str| {
        s.post("/api/v2/write?org=o&bucket=b&precision=s", "text/plain; charset=utf-8", lines)
            .header("authorization", format!("Token {token}"))
    };
    assert_eq!(answer(write(lines, "secret")).await, (204, Value::Null));
    let sql = "SELECT count(*) FROM iot.r WHERE (device = 'a' AND value = 1.5 AND time = '2026-01-01T00:00:00Z') \
               OR (device = 'b' AND value = 2 AND time = '2026-01-01T00:00:01Z')";
    assert_eq!(s.count(sql).await, 2);
    assert_eq!(answer(write("weather value=", "secret")).await.0, 400);
    assert_eq!(answer(write(lines, "guess")).await.0, 401);
    // The token comes first, and hours are a unit of older versions only.
    let hours = || s.post("/api/v2/write?precision=h", "text/plain", lines);
    assert_eq!(answer(hours()).await.0, 401);
    let (status, body) = answer(hours().bearer_auth("secret")).await;
    assert!(status == 400 && body["error"].as_str().unwrap().contains("precision"), "{status} {body}");
}

/// Each row that a client was told is written has to be there, whatever is in the lines around it.
#[tokio::test]
async fn no_line_takes_another_one_with_it() {
    let s = Service::start("", FAST).await;
    let write = |lines: &'static str| answer(s.post("/api/v2/write?precision=s", "text/plain", lines));
    let good = r#"m,device=a value=1 1
# the 5" pipe
m,device=b value=1 1
  # from C:\data\
 m,device=5" value=1 1
#
m,device=c value=1 1"#;
    assert_eq!(write(good).await, (204, Value::Null));
    assert_eq!(s.count("SELECT count(*) FROM iot.r").await, 4);

    // Which of two values is meant, nobody can say, so the client hears of the line.
    for (line, why) in [
        ("m,device=a device=\"b\",value=1 1\nm,device=d value=1 1", "\"device\" has two values"),
        ("m,device=a,time=5 value=1 1\nm,device=e value=1 1", "\"time\" has two values"),
    ] {
        let (status, body) = write(line).await;
        assert_eq!((status, &body["rows"], &body["rejected"]), (400, &json!(1), &json!(1)), "{body}");
        let rejection = &body["rejections"][0];
        assert!(rejection["record"] == 0 && rejection["reason"].as_str().unwrap().contains(why), "{body}");
    }
    let (status, body) = write("m device=\"f,value=1 1\nm,device=g value=1 1").await;
    let reason = body["rejections"][0]["reason"].as_str().unwrap();
    assert!(status == 400 && body["rows"] == 0 && reason.contains("quote"), "{body}");
}

/// A request without the token is refused before anything is spent on it.
#[tokio::test]
async fn only_requests_with_the_token_are_read() {
    let s = Service::start(", token: secret", FAST).await;
    let post = || s.post("/ingest", "application/json", RECORD);
    for refused in [post(), post().bearer_auth("Secret"), post().bearer_auth(""), post().bearer_auth("secret2")] {
        assert_eq!(answer(refused).await.0, 401);
    }
    for refused in ["secret", "Basic secret", " secret"] {
        assert_eq!(answer(post().header("authorization", refused)).await.0, 401);
    }
    // Not even its encoding is looked at.
    assert_eq!(answer(post().header("content-encoding", "br")).await.0, 401);
    assert_eq!(s.pipeline.stats().batches, 0);
    assert_eq!(answer(post().bearer_auth("secret")).await.0, 200);
    assert_eq!(answer(post().header("authorization", "bearer secret")).await.0, 200);
}

/// A web page can't write to an input without a token, though the browser is on the same machine.
#[tokio::test]
async fn web_pages_need_the_token() {
    let page =
        |s: &Service| s.post("/ingest", "text/plain", "m,device=a value=1").header("origin", "https://example.com");
    let open = Service::start("", FAST).await;
    assert_eq!(answer(page(&open)).await.0, 403);
    assert_eq!(open.pipeline.stats().batches, 0);
    let with_token = Service::start(", token: secret, decode: {unknown_fields: ignore}", FAST).await;
    assert_eq!(answer(page(&with_token)).await.0, 401);
    assert_eq!(answer(page(&with_token).bearer_auth("secret")).await.0, 200);
}

/// An `Idempotency-Key` names a batch of its own input, and has to be one.
#[tokio::test]
async fn keys_that_are_no_ids_are_refused() {
    let s = Service::start("", FAST).await;
    let post = |key: &str| s.post("/ingest", "application/json", RECORD).header("idempotency-key", key);
    for key in ["", &"k".repeat(257)] {
        assert_eq!(answer(post(key)).await.0, 400);
    }
    assert_eq!(s.pipeline.stats().batches, 0);
    assert_eq!(answer(post(&"k".repeat(256))).await.0, 200);
}

/// A client that is refused while it sends a large body still gets the answer.
#[tokio::test]
async fn a_refusal_reaches_a_client_that_is_still_sending() {
    let s = Service::start(", max_body: 1MiB", FAST).await;
    for _ in 0..20 {
        assert_eq!(answer(s.post("/ingest", "application/json", vec![b' '; 16 << 20])).await.0, 413);
    }
}

fn gzip(body: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
    encoder.write_all(body).unwrap();
    encoder.finish().unwrap()
}

/// The limit is on what a body becomes, not on what is sent.
#[tokio::test]
async fn bodies_are_limited_after_decompression() {
    let s = Service::start(", max_body: 1MiB", FAST).await;
    let compressed = |encoding: &str, body: Vec<u8>| {
        s.post("/ingest", "application/json", body).header("content-encoding", encoding)
    };
    assert_eq!(answer(compressed("gzip", gzip(RECORD.as_bytes()))).await.0, 200);
    assert_eq!(answer(compressed("Zstd", zstd::encode_all(RECORD.as_bytes(), 1).unwrap())).await.0, 200);
    let bomb = vec![b' '; 64 << 20];
    assert!(gzip(&bomb).len() < 1 << 20);
    assert_eq!(answer(compressed("gzip", gzip(&bomb))).await.0, 413);
    assert_eq!(answer(compressed("zstd", zstd::encode_all(bomb.as_slice(), 1).unwrap())).await.0, 413);
    assert_eq!(answer(s.post("/ingest", "application/json", vec![b' '; (1 << 20) + 1])).await.0, 413);
    assert_eq!(answer(compressed("gzip", b"not gzip".to_vec())).await.0, 400);
    assert_eq!(answer(compressed("br", vec![])).await.0, 415);
    assert_eq!((s.pipeline.stats().held_bytes, s.pipeline.stats().held_batches), (0, 0));
}

/// A commit that takes too long is answered with 503 before the client gives up, and a retry with
/// the same key is safe. A full pipeline answers 429 at once.
#[tokio::test]
async fn waits_are_capped_and_a_full_pipeline_refuses() {
    let more = "buffer: {max_age: 1h, max_bytes: 1MiB}\nlimits: {max_held_bytes: 1MiB}";
    let s = Service::start(", ack_timeout: 1s", more).await;
    // There is room for one of these.
    let record = RECORD.replace(r#""a""#, &format!("{:?}", "a".repeat(600 << 10)));
    let post = |key: &str| s.post("/ingest", "application/json", record.clone()).header("idempotency-key", key);
    let response = post("one").send().await.unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["retry-after"], "1");
    assert!(response.text().await.unwrap().contains("may still be"));
    // Known by its key, so the body isn't needed. A client that sends a large one gets the answer.
    let large = s.post("/ingest", "application/json", vec![b' '; 16 << 20]).header("idempotency-key", "one");
    let retry = tokio::spawn(answer(large));
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The pipeline commits what it has to make room for the next batch.
    let (status, body) = answer(post("two")).await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(retry.await.unwrap().0, 200);
    assert_eq!(s.count("SELECT count(*) FROM iot.r").await, 1);
}

/// Stopping finishes the requests under way.
#[tokio::test]
async fn stopping_answers_the_requests_it_has() {
    let mut s = Service::start("", "buffer: {max_age: 1h}").await;
    let waiting = tokio::spawn(answer(s.post("/ingest", "application/json", RECORD)));
    while s.pipeline.stats().batches == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    s.stop.take().unwrap().send(()).unwrap();
    s.pipeline.close(Duration::from_secs(60)).await.unwrap();
    assert_eq!(waiting.await.unwrap().0, 200);
    s.server.await.unwrap();
}

/// Far longer than what is waited for takes.
const SOON: Duration = Duration::from_secs(20);

impl Service {
    /// A connection on which `start` was sent.
    fn connect(&self, start: &str) -> TcpStream {
        let mut connection = TcpStream::connect(self.url.strip_prefix("http://").unwrap()).unwrap();
        connection.set_read_timeout(Some(SOON)).unwrap();
        connection.write_all(start.as_bytes()).unwrap();
        connection
    }
}

/// What comes on a connection until the server closes it.
async fn rest(mut connection: TcpStream) -> String {
    let read = move || {
        let mut text = String::new();
        connection.read_to_string(&mut text).map(|_| text)
    };
    tokio::task::spawn_blocking(read).await.unwrap().expect("the connection stays open")
}

/// A gateway that lost its network leaves such connections, and anyone can open them without a token.
#[tokio::test]
async fn a_connection_that_sends_no_request_is_closed() {
    let s = Service::start(", token: secret, read_timeout: 1s", FAST).await;
    let half = "POST /ingest HTTP/1.1\r\nHost: x\r\nAuthor";
    let (nothing, half) = tokio::join!(rest(s.connect("")), rest(s.connect(half)));
    assert!(!nothing.contains("200") && !half.contains("200"), "{nothing}{half}");
    // The body has a limit of its own.
    let headers = "POST /ingest HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer secret\r\nContent-Length: 9\r\n\r\n{";
    let late = rest(s.connect(headers)).await;
    assert!(late.starts_with("HTTP/1.1 408"), "{late}");
    assert_eq!((s.pipeline.stats().batches, s.pipeline.stats().held_batches), (0, 0));
}

#[tokio::test]
async fn a_connection_too_many_waits_for_another_to_end() {
    let s = Service::start(", max_connections: 1, read_timeout: 1h", FAST).await;
    let first = s.connect("POST /ingest HTTP/1.1\r\n");
    let waiting = tokio::spawn(answer(s.post("/ingest", "application/json", RECORD)));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished() && s.pipeline.stats().batches == 0);
    drop(first);
    assert_eq!(tokio::time::timeout(SOON, waiting).await.unwrap().unwrap().0, 200);
}

/// Neither keeps the program from ending.
#[tokio::test]
async fn stopping_does_not_wait_for_a_request_that_never_comes() {
    let mut s = Service::start(", read_timeout: 1s", FAST).await;
    let open = [s.connect(""), s.connect("POST /ingest HTTP/1.1\r\n")];
    // They are accepted in turn, so both are by the time this one is answered.
    assert_eq!(answer(s.post("/ingest", "application/json", RECORD)).await.0, 200);
    s.stop.take().unwrap().send(()).unwrap();
    tokio::time::timeout(SOON, s.server).await.expect("the server doesn't stop").unwrap();
    drop(open);
}
