//! The REST API: what a client sees of what Timelake wrote, and which clients do, over tables on local disk; and what
//! commits do, over tables in a store in memory that can hold a write back or lose its answer (`store`). `foreign` is
//! another engine: it knows Iceberg and the API, and nothing of Timelake.

#![expect(clippy::unwrap_used, reason = "test code")]

mod appends;
mod cache;
mod commits;
mod contract;
mod creates;
mod drops;
mod expiry;
mod foreign;
mod lists;
mod plans;
mod races;
mod read;
mod service;
mod spec;
mod staged;
mod store;
mod twice;

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tempfile::TempDir;
use timelake::arrow::array::{Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use timelake::{AppendOptions, Lake, Session, Table, TableOptions};
use timelake_catalog::{Catalog, router};
use tower::ServiceExt;

use self::store::FaultyStore;

/// 2026-01-01T00:00:00Z, in microseconds.
const T0: i64 = 1_767_225_600_000_000;
const TABLE: &str = "/v1/namespaces/iot/tables/r";

/// A client of a catalog, called in-process. It holds every answer to the REST specification.
#[derive(Clone)]
struct Client {
    app: Router,
    /// What it sends with each change.
    headers: HeaderMap,
}

impl Client {
    fn new(lake: Lake) -> Self {
        Self::of(Catalog::new(lake))
    }

    fn of(catalog: Catalog) -> Self {
        Self { app: router(catalog), headers: HeaderMap::new() }
    }

    /// One that says that its appends can go on top of what came before them.
    fn rebasing(lake: Lake) -> Self {
        Self::new(lake).with_header("timelake-rebase-appends", "true")
    }

    fn with_header(mut self, name: &'static str, value: &str) -> Self {
        self.headers.insert(name, value.parse().unwrap());
        self
    }

    /// The status and JSON answer (`null` without one).
    async fn call(&self, method: Method, path: &str) -> (u16, Value) {
        self.send(method, path, Body::empty()).await
    }

    async fn send(&self, method: Method, path: &str, body: Body) -> (u16, Value) {
        let (status, _, answer) = self.send_with(method, path, HeaderMap::new(), body).await;
        (status, answer)
    }

    /// The status, headers, and JSON answer to a request with `headers`.
    async fn send_with(&self, method: Method, path: &str, headers: HeaderMap, body: Body) -> (u16, HeaderMap, Value) {
        let mut request = Request::builder().method(method.clone()).uri(path).body(body).unwrap();
        *request.headers_mut() = headers;
        let response = self.app.clone().oneshot(request).await.unwrap();
        let (status, headers) = (response.status().as_u16(), response.headers().clone());
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let answer = if bytes.is_empty() { Value::Null } else { serde_json::from_slice(&bytes).unwrap() };
        spec::check(&method, path, status, &answer);
        (status, headers, answer)
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        self.call(Method::GET, path).await
    }

    async fn post(&self, path: &str, body: &Value) -> (u16, Value) {
        let (status, _, answer) =
            self.send_with(Method::POST, path, self.headers.clone(), Body::from(body.to_string())).await;
        (status, answer)
    }

    async fn delete(&self, path: &str) -> (u16, Value) {
        self.call(Method::DELETE, path).await
    }

    async fn head(&self, path: &str) -> u16 {
        self.call(Method::HEAD, path).await.0
    }
}

/// The error's `type` in an answer.
fn error(answer: &Value) -> &str {
    answer["error"]["type"].as_str().unwrap_or_default()
}

fn message(answer: &Value) -> &str {
    answer["error"]["message"].as_str().unwrap_or_default()
}

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("device", DataType::Int32, true),
        Field::new("value", DataType::Float64, true),
    ])
}

/// `(seconds after T0, device, value)` rows.
fn batch(rows: &[(i64, i32, f64)]) -> RecordBatch {
    let time = TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| T0 + r.0 * 1_000_000));
    RecordBatch::try_new(
        schema().into(),
        vec![
            Arc::new(time.with_timezone("UTC")),
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

/// A Timelake table keyed by device.
fn options() -> TableOptions {
    TableOptions {
        time_column: Some("time".into()),
        series_key: vec!["device".into()],
        ingest_time: Some(false),
        ..TableOptions::default()
    }
}

/// A warehouse on local disk, with the table `iot.r`.
struct Warehouse {
    dir: TempDir,
}

impl Warehouse {
    async fn new() -> (Self, Table) {
        let warehouse = Self { dir: TempDir::new().unwrap() };
        let table = warehouse.lake().create_table("iot.r", &schema(), options()).await.unwrap();
        (warehouse, table)
    }

    /// The warehouse as another process opens it: nothing that others cached is seen.
    fn lake(&self) -> Lake {
        Lake::open(self.dir.path().to_str().unwrap(), HashMap::new()).unwrap()
    }

    fn client(&self) -> Client {
        Client::new(self.lake())
    }
}

/// The table `iot.r` in memory, its store, and a client of a catalog over the same bucket. The catalog's lake is another
/// one, as in another process: neither sees what the other cached.
async fn setup() -> (Table, Arc<FaultyStore>, Client) {
    let store = Arc::new(FaultyStore::default());
    let table = store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    let client = Client::new(store.lake());
    (table, store, client)
}

async fn append(table: &Table, rows: &[(i64, i32, f64)]) -> timelake::Result<Table> {
    let options = AppendOptions { maintain: Some(false), ..AppendOptions::default() };
    Ok(table.append(&[batch(rows)], options).await?.0)
}

/// The rows of `iot.r` as Timelake reads them in a new process.
async fn rows(store: &Arc<FaultyStore>) -> String {
    let sql =
        "SELECT CAST(date_part('epoch', time) AS BIGINT) - 1767225600 AS s, device, value FROM iot.r ORDER BY 1, 2";
    query(store, sql).await
}

/// The rows that a query has in a new process, as text.
async fn query(store: &Arc<FaultyStore>, sql: &str) -> String {
    let batches = Session::new(store.lake()).sql(sql).await.unwrap().collect().await.unwrap();
    let text = timelake::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
    // The first line that starts so has the columns' names.
    let rows = text.lines().filter(|line| line.starts_with('|')).skip(1);
    rows.map(|line| line.replace(' ', "")).collect::<Vec<_>>().join("\n")
}

fn requirement_main(snapshot: Option<i64>) -> Value {
    json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": snapshot})
}
