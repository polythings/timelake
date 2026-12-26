//! The catalog as a program: who gets an answer over HTTP, and what is written to the log.

use std::io::Read;
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{TABLE, Warehouse, error};

const PROGRAM: &str = env!("CARGO_BIN_EXE_timelake-catalog");

/// `timelake-catalog` serving a warehouse. It ends with this.
struct Program {
    child: Child,
    address: SocketAddr,
}

impl Program {
    /// Starts it with a token, if any, and with every line of its log.
    fn start(warehouse: &Warehouse, token: Option<&str>) -> Self {
        let mut command = Command::new(PROGRAM);
        command.arg("--warehouse").arg(warehouse.dir.path()).args(["--listen", "127.0.0.1:0"]);
        command.env_remove("TIMELAKE_CATALOG_TOKEN").env("RUST_LOG", "trace");
        if let Some(token) = token {
            command.env("TIMELAKE_CATALOG_TOKEN", token);
        }
        // Nobody reads the log before the end, so it goes to a file.
        let log = std::fs::File::create(warehouse.dir.path().join("log")).unwrap();
        let mut child = command.stdout(Stdio::piped()).stderr(log).spawn().unwrap();
        let mut said = String::new();
        let mut stdout = std::io::BufReader::new(child.stdout.take().unwrap());
        std::io::BufRead::read_line(&mut stdout, &mut said).unwrap();
        let address = said.split_once(" at http://").unwrap().1.split_once(' ').unwrap().0.parse().unwrap();
        Self { child, address }
    }

    /// The status, headers, and body of the answer to `GET path`.
    async fn get(&self, path: &str, headers: &[&str]) -> (u16, String, Value) {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let headers = headers.join("\r\n");
        let request = format!("GET {path} HTTP/1.1\r\n{headers}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        let (head, body) = answer.split_once("\r\n\r\n").unwrap();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        (status, head.to_lowercase(), serde_json::from_str(body).unwrap())
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[tokio::test]
async fn with_a_token_nothing_is_said_without_it() {
    let (warehouse, table) = Warehouse::new().await;
    let program = Program::start(&warehouse, Some("correct-horse"));
    // Also for paths that aren't there.
    for path in ["/v1/config", TABLE, "/v1/namespaces/iot/tables/nope", "/nope"] {
        for wrong in ["Accept: */*", "Authorization: Bearer battery-staple", "Authorization: Basic correct-horse"] {
            let (status, head, answer) = program.get(path, &["Host: catalog.example.org", wrong]).await;
            assert_eq!((status, error(&answer)), (401, "NotAuthorizedException"), "{path} {wrong}: {answer}");
            assert!(head.contains("www-authenticate: bearer"), "{head}");
        }
    }
    let token = "Authorization: Bearer correct-horse";
    let (status, _, answer) = program.get(TABLE, &["Host: catalog.example.org", token]).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(program.get("/nope", &["Host: catalog.example.org", token]).await.0, 406);
    // An error that goes to the log.
    let next = format!("{}/metadata/v{}.metadata.json", table.location(), table.version() + 1);
    std::fs::write(next.strip_prefix("file://").unwrap(), "{}").unwrap();
    assert_eq!(program.get(TABLE, &["Host: catalog.example.org", token]).await.0, 500);

    drop(program);
    let mut log = String::new();
    std::fs::File::open(warehouse.dir.path().join("log")).unwrap().read_to_string(&mut log).unwrap();
    assert!(log.contains("status=500"), "{log}");
    assert!(!log.contains("correct-horse") && !log.contains("battery-staple"), "{log}");
}

#[tokio::test]
async fn without_a_token_only_programs_here_are_answered() {
    let (warehouse, _) = Warehouse::new().await;
    let program = Program::start(&warehouse, None);
    let here = format!("Host: {}", program.address);
    assert_eq!(program.get(TABLE, &[&here]).await.0, 200);
    for page in [&["Host: example.org"][..], &[&here, "Origin: https://example.org"]] {
        let (status, _, answer) = program.get(TABLE, page).await;
        assert_eq!((status, error(&answer)), (403, "NotAuthorizedException"), "{page:?}: {answer}");
    }
}

/// It says so before it listens, or opens the warehouse.
#[test]
fn an_address_that_others_reach_needs_a_token() {
    let mut command = Command::new(PROGRAM);
    command.env_remove("TIMELAKE_CATALOG_TOKEN").args(["--warehouse", "/nowhere", "--listen", "0.0.0.0:0"]);
    let done = command.output().unwrap();
    let said = String::from_utf8(done.stderr).unwrap();
    assert!(!done.status.success() && done.stdout.is_empty());
    assert!(said.contains("clients need a token") && said.contains("TIMELAKE_CATALOG_TOKEN"), "{said}");
}

/// What a container's runtime sends to stop one.
#[cfg(unix)]
#[tokio::test]
async fn it_stops_when_it_is_told_to() {
    let (warehouse, _) = Warehouse::new().await;
    let mut program = Program::start(&warehouse, None);
    // A client that keeps its connection doesn't keep the program.
    let _open = TcpStream::connect(program.address).await.unwrap();
    assert!(Command::new("kill").arg(program.child.id().to_string()).status().unwrap().success());
    assert!(program.child.wait().unwrap().success());
}
