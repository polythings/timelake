//! The binary `timelake-ingest`, as a container runs it.
#![cfg(all(unix, feature = "service"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::thread;
use std::time::{Duration, Instant};

use tempfile::TempDir;

const RECORD: &str = r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1.5}"#;

/// Far longer than what is waited for takes, and far shorter than what the program would wait for.
const SOON: Duration = Duration::from_secs(60);

/// The program with a configuration file of its own, on ports that the system chooses.
fn command(dir: &TempDir, more: &str) -> Command {
    let file = dir.path().join("pipeline.yaml");
    let yaml = format!(
        "name: p\ninputs: [{{type: http, name: web, listen: '127.0.0.1:0', read_timeout: 2h, ack_timeout: 2h}}]\n\
         outputs:\n  table:\n    name: iot.r\n    create: {{schema: 'time:timestamptz, device:string, value:double', \
         time_column: time}}\nbuffer: {{max_age: 1h}}\nservice: {{listen: '127.0.0.1:0'}}\n{more}",
    );
    std::fs::write(&file, yaml).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_timelake-ingest"));
    command.env("TIMELAKE_INGEST_CONFIG", file).env("RUST_LOG", "info").stderr(Stdio::piped());
    command
}

fn local(dir: &TempDir) -> String {
    format!("warehouse: {}\n", dir.path().join("lake").display())
}

/// The program while it runs. A test that fails doesn't leave it behind.
struct Program {
    child: Child,
    log: Receiver<String>,
}

impl Program {
    fn start(mut command: Command) -> Self {
        let mut child = command.spawn().unwrap();
        let (lines, log) = channel();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        // Nobody listens to the last lines if the test is over.
        thread::spawn(move || stderr.lines().map_while(Result::ok).try_for_each(|line| lines.send(line)));
        Self { child, log }
    }

    /// Waits for a line of the log with `text`, and returns what comes after it.
    fn logged(&self, text: &str) -> String {
        loop {
            let line = self.log.recv_timeout(SOON).unwrap();
            if let Some((_, rest)) = line.split_once(text) {
                return rest.into();
            }
        }
    }

    /// The address it logs as `key`.
    fn address(&self, key: &str) -> String {
        self.logged(&format!("{key}=")).split(' ').next().unwrap().into()
    }

    fn signal(&self, name: &str) {
        assert!(Command::new("kill").args([name, &self.child.id().to_string()]).status().unwrap().success());
    }

    fn ended(&mut self) -> ExitStatus {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(started.elapsed() < SOON, "it doesn't end");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        // An error means that it has ended.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// What a container's stop does: the request that waits is answered, and the exit code is 0.
#[tokio::test]
async fn sigterm_commits_what_is_buffered() {
    let dir = TempDir::new().unwrap();
    let mut program = Program::start(command(&dir, &local(&dir)));
    let (input, status) = (program.address("listen"), program.address("status"));

    let client = reqwest::Client::new();
    let waiting = tokio::spawn(client.post(format!("http://{input}/ingest")).body(RECORD).send());
    let metrics = async || {
        let answer = reqwest::get(format!("http://{status}/metrics")).await.unwrap();
        answer.text().await.unwrap()
    };
    let accepted = async {
        while !metrics().await.contains("timelake_ingest_batches_total 1\n") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(SOON, accepted).await.expect("the batch isn't accepted");
    program.signal("-TERM");
    let answer = tokio::time::timeout(SOON, waiting).await.expect("no answer").unwrap().unwrap();
    assert_eq!((answer.status().as_u16(), answer.text().await.unwrap().contains(r#""rows":1"#)), (200, true));
    assert!(program.ended().success());
}

/// Storage that doesn't answer is tried again for minutes, and the signals' default action is off.
#[test]
fn a_signal_ends_it_while_it_opens() {
    let storage = TcpListener::bind("127.0.0.1:0").unwrap();
    let dir = TempDir::new().unwrap();
    let options = format!(
        "warehouse: s3://bucket/lake\nstorage: {{aws_endpoint: 'http://{}', aws_allow_http: 'true', aws_region: \
         us-east-1, aws_access_key_id: a, aws_secret_access_key: b}}\n",
        storage.local_addr().unwrap()
    );
    let mut program = Program::start(command(&dir, &options));
    // It connects for its first request, which gets no answer.
    let (connected, connection) = channel();
    thread::spawn(move || connected.send(storage.accept()));
    let _connection = connection.recv_timeout(SOON).unwrap().unwrap();
    program.signal("-TERM");
    program.logged("SIGTERM: stopped while opening");
    assert!(program.ended().success());
}

/// Whoever presses Ctrl-C twice doesn't want to wait. Here the stop waits for a request that never ends.
#[test]
fn a_second_signal_ends_it_at_once() {
    let dir = TempDir::new().unwrap();
    let mut program = Program::start(command(&dir, &local(&dir)));
    let mut client = TcpStream::connect(program.address("listen")).unwrap();
    program.address("status");
    client.set_read_timeout(Some(SOON)).unwrap();
    client.write_all(b"POST /ingest HTTP/1.1\r\nhost: a\r\nexpect: 100-continue\r\ncontent-length: 9\r\n\r\n").unwrap();
    // The server asks for the body, so the request has arrived.
    client.read_exact(&mut [0; 12]).unwrap();
    program.signal("-INT");
    program.logged("SIGINT: committing what is buffered");
    program.signal("-INT");
    program.logged("a second signal, SIGINT");
    assert_eq!(program.ended().code(), Some(1));
}

/// A mistake in the file is an error that names it, with and without `--check`, and nothing is created.
#[test]
fn a_mistake_in_the_configuration_ends_it() {
    let dir = TempDir::new().unwrap();
    for args in [&["--check"][..], &[]] {
        let mut wrong = command(&dir, &format!("{}bufer: {{max_age: 1s}}", local(&dir)));
        wrong.args(args);
        let mut program = Program::start(wrong);
        program.logged("bufer");
        assert!(!program.ended().success());
    }
    let mut right = command(&dir, &local(&dir));
    right.arg("--check");
    assert!(Program::start(right).ended().success());
    assert!(!dir.path().join("lake").exists());
}

/// Whoever has removed what a rule failed on calls it with the pipeline's own configuration, also in its container.
#[test]
fn rules_look_again_at_what_they_failed_on() {
    let dir = TempDir::new().unwrap();
    let rules = "rules: [{name: high, range: {column: value, max: 5}}]\n";
    let retry = |more: &str, args: &[&str]| {
        let mut command = command(&dir, &format!("{}{more}", local(&dir)));
        command.args(["rules", "retry"]).args(args);
        Program::start(command)
    };
    assert!(retry(rules, &[]).ended().success());
    let file = dir.path().join("pipeline.yaml");
    assert!(retry(rules, &["--forget", file.to_str().unwrap()]).ended().success());
    assert!(retry("", &[]).ended().success());
}

/// The rule sets are in the lake, so that is all that the program needs. The pipeline needn't run.
#[test]
fn rule_sets_are_changed_on_the_command_line() {
    let dir = TempDir::new().unwrap();
    let rules = "rules: [{name: high, range: {column: value, max: 5}}]\n";
    let run = |args: &[&str], input: &str| {
        let mut command = command(&dir, &format!("{}{rules}", local(&dir)));
        let [action, more @ ..] = args else { panic!("no command") };
        command.args(["rules", action]).arg(dir.path().join("pipeline.yaml")).args(more);
        let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
        let output = child.wait_with_output().unwrap();
        let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
        (output.status.success(), text(output.stdout), text(output.stderr))
    };
    let set = r#"{"settings": [{"rule": "high", "for": [{"device": "a"}], "limits": {"max": 9}}]}"#;
    let (_, _, why) = run(&["replace", "north", "-"], set);
    // The file's own rules count from when a pipeline opens with them.
    assert!(why.contains("there is no such rule"), "{why}");
    let more = "rules: [{name: high, range: {column: value, max: 7}}]";
    assert_eq!(run(&["change", "north", "-"], more).1, "changed\n");
    assert_eq!(run(&["change", "north", "-"], more).1, "nothing to change\n");
    let shown = run(&["show", "north"], "").1;
    let shown: serde_json::Value = serde_json::from_str(&shown).unwrap();
    assert_eq!((&shown["rules"][0]["range"]["max"], &shown["settings"][0]["limits"]["max"]), (&7.0.into(), &9.into()));
    assert_eq!(run(&["show"], "").1, "north (version 2)\n");
    let (ok, _, why) = run(&["replace", "north", "-"], "rules: [{nme: x}]");
    assert!(!ok && why.contains("nme"), "{why}");
    let (ok, _, why) = run(&["replace", "_file", "-"], "{}");
    assert!(!ok && why.contains("a rule set's name"), "{why}");
    assert_eq!(run(&["remove", "north"], "").1, "changed\n");
    assert_eq!(run(&["show"], "").1, "");
}

/// A replay reads the pipeline's own configuration, too, and needs one of its functions.
#[test]
fn a_replay_needs_a_function() {
    let dir = TempDir::new().unwrap();
    let functions = "functions: [{name: level, program: rooms.py}]\n";
    let mut command = command(&dir, &format!("{}{functions}", local(&dir)));
    command.args(["functions", "replay", "--function", "levle", "--order", "event-time"]);
    let mut program = Program::start(command);
    program.logged("functions: there is none named \"levle\"");
    assert_eq!(program.ended().code(), Some(1));
}
