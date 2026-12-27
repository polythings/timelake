//! A pipeline as a service: what a stop does to the data it holds, and what the status endpoints say.
#![cfg(feature = "http")]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use tempfile::TempDir;
use timelake::arrow::array::AsArray;
use timelake::arrow::datatypes::Int64Type;
use timelake::{Lake, Session};
use timelake_ingest::{Config, Error, Pipeline, Service};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const RECORD: &str = r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1.5}"#;

struct Running {
    dir: TempDir,
    input: String,
    status: String,
    pipeline: Pipeline,
    stop: oneshot::Sender<()>,
    done: JoinHandle<timelake_ingest::Result<()>>,
}

/// `service` goes on with the settings of the service, and `more` with those of the pipeline.
fn config(dir: &TempDir, service: &str, more: &str) -> Config {
    let yaml = format!(
        "name: p\nwarehouse: {}\ninputs: [{{type: http, name: web, listen: '127.0.0.1:0', \
         read_timeout: 2h, ack_timeout: 2h}}]\noutputs:\n  table:\n    \
         name: iot.r\n    create:\n      schema: 'time:timestamptz, device:string, value:double'\n      time_column: \
         time\n      series_key: [device]\nbuffer: {{max_age: 1h}}\nservice: {{listen: '127.0.0.1:0'{service}}}\n{more}",
        dir.path().display()
    );
    Config::from_yaml(&yaml).unwrap()
}

async fn start(service: &str) -> Running {
    start_with(service, "").await
}

async fn start_with(service: &str, more: &str) -> Running {
    let dir = TempDir::new().unwrap();
    let service = Service::open(config(&dir, service, more)).await.unwrap();
    let input = format!("http://{}/ingest", service.input_addr("web").unwrap());
    let status = format!("http://{}", service.status_addr().unwrap());
    let pipeline = service.pipeline().clone();
    let (stop, stopped) = oneshot::channel::<()>();
    let done = tokio::spawn(service.run(async move { drop(stopped.await) }));
    Running { dir, input, status, pipeline, stop, done }
}

/// Far longer than what is waited for takes, and far shorter than the service would wait for a request.
const SOON: Duration = Duration::from_secs(60);

async fn soon<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(SOON, work).await.expect("it takes too long")
}

/// Waits until the metrics have the line `text`.
async fn metric(status: &str, text: &str) {
    let shown = async {
        while !get(format!("{status}/metrics")).await.1.lines().any(|line| line == text) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    soon(shown).await;
}

async fn get(url: String) -> (u16, String) {
    let response = reqwest::get(url).await.unwrap();
    (response.status().as_u16(), response.text().await.unwrap())
}

async fn rows(dir: &TempDir) -> i64 {
    let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
    let batches = Session::new(lake).sql("SELECT count(*) FROM iot.r").await.unwrap().collect().await.unwrap();
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

/// A stop commits what is buffered and answers the request that waits for it. Nothing had committed
/// before: the buffer's age is an hour.
#[tokio::test]
async fn a_stop_commits_and_answers_what_is_buffered() {
    let s = start("").await;
    let post = reqwest::Client::new().post(&s.input).header("content-type", "application/json").body(RECORD);
    let waiting = tokio::spawn(post.send());
    metric(&s.status, "timelake_ingest_batches_total 1").await;
    assert_eq!(get(format!("{}/health", s.status)).await.0, 200);
    assert_eq!(get(format!("{}/ready", s.status)).await.0, 200);
    s.stop.send(()).unwrap();
    let answer = soon(waiting).await.unwrap().unwrap();
    assert_eq!((answer.status().as_u16(), rows(&s.dir).await), (200, 1));
    soon(s.done).await.unwrap().unwrap();
}

/// A client that never finishes its request doesn't keep the service from stopping, although it has
/// hours for that otherwise.
#[tokio::test]
async fn an_unfinished_request_does_not_hold_up_a_stop() {
    let s = start(", shutdown_timeout: 1s").await;
    let mut client = TcpStream::connect(s.input.trim_start_matches("http://").trim_end_matches("/ingest")).unwrap();
    let head = "POST /ingest HTTP/1.1\r\nhost: a\r\nexpect: 100-continue\r\ncontent-length: 1000\r\n\r\n";
    client.write_all(head.as_bytes()).unwrap();
    // The server asks for the body, so the request has arrived.
    let mut answer = [0; 12];
    let answer = tokio::task::spawn_blocking(move || client.read_exact(&mut answer).map(|()| (client, answer)));
    let (_client, answer) = answer.await.unwrap().unwrap();
    assert_eq!(&answer, b"HTTP/1.1 100");
    s.stop.send(()).unwrap();
    soon(s.done).await.unwrap().unwrap();
}

/// When the pipeline can't go on, the service ends and says why, and a new one starts over.
#[tokio::test]
async fn a_pipeline_that_stops_ends_the_service() {
    let s = start("").await;
    let lake = Lake::open(&s.dir.path().display().to_string(), HashMap::new()).unwrap();
    lake.drop_table("iot.r").await.unwrap();
    let post = reqwest::Client::new().post(&s.input).header("content-type", "application/json").body(RECORD);
    let waiting = tokio::spawn(post.send());
    metric(&s.status, "timelake_ingest_held_batches 1").await;
    s.pipeline.flush().await.unwrap_err();
    assert_eq!(soon(waiting).await.unwrap().unwrap().status().as_u16(), 503);
    let why = soon(s.done).await.unwrap().unwrap_err();
    assert!(matches!(&why, Error::Stopped(why) if why.contains("iot.r was dropped")), "{why}");
}

/// Every metric has its help and type, and names nothing of the configuration but inputs and functions.
#[tokio::test]
async fn metrics_are_in_prometheus_text_format() {
    let s = start_with("", "functions: [{name: absent, program: absent.py, python: /absent}]").await;
    metric(&s.status, "timelake_ingest_function_failing{function=\"absent\"} 1").await;
    let (status, text) = get(format!("{}/metrics", s.status)).await;
    assert_eq!(status, 200);
    let names = |prefix: &str| -> Vec<String> {
        let lines = text.lines().filter_map(|l| l.strip_prefix(prefix));
        lines.map(|l| l.split([' ', '{']).next().unwrap().to_string()).collect()
    };
    let mut values: Vec<String> = names("timelake_ingest_").iter().map(|n| format!("timelake_ingest_{n}")).collect();
    // One of each label.
    values.dedup();
    assert_eq!(names("# HELP "), names("# TYPE "));
    assert_eq!(names("# TYPE "), values);
    assert!(values.len() >= 10 && !text.contains("iot"));
    s.stop.send(()).unwrap();
    soon(s.done).await.unwrap().unwrap();
}

/// A port that is taken is an error at the start, before anything is written.
#[tokio::test]
async fn a_port_in_use_is_an_error() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dir = TempDir::new().unwrap();
    let mut config = config(&dir, "", "");
    config.service.listen = taken.local_addr().unwrap();
    let error = Service::open(config).await.unwrap_err();
    assert!(matches!(error, Error::Listen { address, .. } if address == taken.local_addr().unwrap()));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

/// Who sends data has another token, and what isn't right says so.
#[tokio::test]
async fn rule_sets_are_read_and_changed_by_http() {
    let dir = TempDir::new().unwrap();
    let mut config = config(&dir, "", "");
    config.rule_engine = serde_json::from_value(serde_json::json!({
        "look_every": "1h", "http": {"listen": "127.0.0.1:0", "token": "secret"}
    }))
    .unwrap();
    let service = Service::open(config).await.unwrap();
    let at = format!("http://{}/rule-sets", service.rules_addr().unwrap());
    let pipeline = service.pipeline().clone();
    let (stop, stopped) = oneshot::channel::<()>();
    let done = tokio::spawn(service.run(async move { drop(stopped.await) }));
    let client = reqwest::Client::new();
    let send = async |method: &str, path: &str, token: &str, body: &str| {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let request = client.request(method, format!("{at}{path}")).header("authorization", format!("Bearer {token}"));
        let answer = soon(request.body(body.to_owned()).send()).await.unwrap();
        let status = answer.status().as_u16();
        let answer: serde_json::Value = serde_json::from_str(&answer.text().await.unwrap()).unwrap();
        (status, answer)
    };
    for (method, path) in [("GET", ""), ("GET", "/north"), ("PUT", "/north"), ("PATCH", "/north"), ("DELETE", "/north")]
    {
        assert_eq!(send(method, path, "wrong", "{}").await.0, 401, "{method}");
    }
    let rule = r#"{"rules": [{"name": "high", "range": {"column": "value", "max": 1}}]}"#;
    let (status, answer) = send("PUT", "/north", "secret", rule).await;
    assert_eq!((status, &answer["changed"], answer["left_out"].as_array().unwrap().len()), (200, &true.into(), 0));
    // The pipeline goes by it at once, without looking for it.
    pipeline.push(timelake_ingest::Batch::from(timelake_ingest::Payload::Ndjson(RECORD.into()))).unwrap();
    soon(pipeline.flush()).await.unwrap();
    assert_eq!(pipeline.stats().events, 1);
    let unusable = r#"{"rules": [{"name": "odd", "range": {"column": "nothing", "max": 1}}]}"#;
    let (status, answer) = send("PATCH", "/north", "secret", unusable).await;
    assert_eq!((status, &answer["left_out"][0]["rule"]), (200, &"odd".into()), "{answer}");
    assert!(pipeline.stats().failing_rules["odd"].contains("no column"), "{:?}", pipeline.stats());
    let (_, answer) = send("GET", "", "secret", "").await;
    assert_eq!((&answer["rule_sets"][0]["name"], &answer["rule_sets"][0]["version"]), (&"north".into(), &2.into()));
    assert_eq!(send("GET", "/north", "secret", "").await.1["rules"].as_array().unwrap().len(), 2);
    for (path, body, why) in [
        ("/north", r#"{"rule": []}"#, "unknown field `rule`"),
        ("/north", r#"{"retired": [{"device": "${HOME}"}]}"#, "has a variable"),
        ("/_file", "{}", "a rule set's name"),
    ] {
        let (status, answer) = send("PUT", path, "secret", body).await;
        assert!(status == 400 && answer["error"].as_str().unwrap().contains(why), "{status} {answer}");
    }
    assert_eq!(send("DELETE", "/north", "secret", "").await.1["changed"], true);
    assert_eq!(send("GET", "", "secret", "").await.1["rule_sets"], serde_json::json!([]));
    stop.send(()).unwrap();
    soon(done).await.unwrap().unwrap();
}
