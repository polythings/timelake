//! The REST API over tables on local disk: what a client sees of what Timelake wrote, and which clients do.

#![expect(clippy::unwrap_used, reason = "test code")]

mod read;
mod service;

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request};
use http_body_util::BodyExt;
use serde_json::Value;
use tempfile::TempDir;
use timelake::arrow::array::{Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use timelake::{AppendOptions, Lake, Table, TableOptions};
use timelake_catalog::{Catalog, router};
use tower::ServiceExt;

/// 2026-01-01T00:00:00Z, in microseconds.
const T0: i64 = 1_767_225_600_000_000;
const TABLE: &str = "/v1/namespaces/iot/tables/r";

/// A client of a catalog, called in-process.
#[derive(Clone)]
struct Client {
    app: Router,
}

impl Client {
    fn new(lake: Lake) -> Self {
        Self { app: router(Catalog::new(lake)) }
    }

    /// The status and JSON answer (`null` without one).
    async fn call(&self, method: Method, path: &str) -> (u16, Value) {
        let request = Request::builder().method(method).uri(path).body(Body::empty()).unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status().as_u16();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, if bytes.is_empty() { Value::Null } else { serde_json::from_slice(&bytes).unwrap() })
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        self.call(Method::GET, path).await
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

async fn append(table: &Table, rows: &[(i64, i32, f64)]) -> Table {
    let options = AppendOptions { maintain: Some(false), ..AppendOptions::default() };
    table.append(&[batch(rows)], options).await.unwrap().0
}
