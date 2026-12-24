//! The binary `timelake-ingest`, as a container runs it.
#![cfg(all(unix, feature = "service"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};

use tempfile::TempDir;

const RECORD: &str = r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1.5}"#;

/// The program with a configuration file of its own, on ports that the system chooses.
fn program(dir: &TempDir, more: &str) -> Command {
    let file = dir.path().join("pipeline.yaml");
    let yaml = format!(
        "name: p\nwarehouse: {}\ninputs: [{{type: http, name: web, listen: '127.0.0.1:0', ack_timeout: 2h}}]\noutputs:\n  table:\n    \
         name: iot.r\n    create: {{schema: 'time:timestamptz, device:string, value:double', time_column: time}}\n\
         buffer: {{max_age: 1h}}\nservice: {{listen: '127.0.0.1:0'}}\n{more}",
        dir.path().join("lake").display()
    );
    std::fs::write(&file, yaml).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_timelake-ingest"));
    command.env("TIMELAKE_INGEST_CONFIG", file).env("RUST_LOG", "info").stderr(Stdio::piped());
    command
}

fn signal(child: &Child, name: &str) {
    assert!(Command::new("kill").args([name, &child.id().to_string()]).status().unwrap().success());
}

/// What a container's stop does: the request that waits is answered, and the exit code is 0.
#[tokio::test]
async fn sigterm_commits_what_is_buffered() {
    let dir = TempDir::new().unwrap();
    let mut child = program(&dir, "").spawn().unwrap();
    let mut log = BufReader::new(child.stderr.take().unwrap()).lines().map(Result::unwrap);
    let address = |line: &str, key: &str| {
        let rest = line.split_once(&format!("{key}="))?.1;
        Some(rest.split(' ').next().unwrap().to_string())
    };
    let input = log.by_ref().find_map(|l| address(&l, "listen")).unwrap();
    let status = log.by_ref().find_map(|l| address(&l, "status")).unwrap();

    let client = reqwest::Client::new();
    let waiting = tokio::spawn(client.post(format!("http://{input}/ingest")).body(RECORD).send());
    let accepted = async || {
        let metrics = reqwest::get(format!("http://{status}/metrics")).await.unwrap().text().await.unwrap();
        metrics.contains("timelake_ingest_batches_total 1\n")
    };
    while !accepted().await {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    signal(&child, "-TERM");
    let answer = waiting.await.unwrap().unwrap();
    assert_eq!((answer.status().as_u16(), answer.text().await.unwrap().contains(r#""rows":1"#)), (200, true));
    let rest: Vec<String> = log.collect();
    assert!(child.wait().unwrap().success(), "{rest:?}");
}

/// A mistake in the file is an error that names it, with and without `--check`, and nothing is created.
#[test]
fn a_mistake_in_the_configuration_ends_it() {
    let dir = TempDir::new().unwrap();
    for args in [&["--check"][..], &[]] {
        let mut child = program(&dir, "bufer: {max_age: 1s}").args(args).spawn().unwrap();
        let mut error = String::new();
        child.stderr.take().unwrap().read_to_string(&mut error).unwrap();
        assert!(!child.wait().unwrap().success() && error.contains("bufer"), "{error}");
    }
    assert!(program(&dir, "").arg("--check").status().unwrap().success());
    assert!(!dir.path().join("lake").exists());
}
