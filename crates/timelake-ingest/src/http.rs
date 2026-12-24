//! The HTTP input: `POST` a batch, and the answer comes once its rows are committed.
//!
//! What a request costs is spent in this order, so that refusing one stays cheap (spec 36): its
//! token, room in the pipeline, its body, decompression, decoding.

use std::io::Read;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, BodyDataStream};
use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::serve::Listener;
use axum::{Json, Router};
use bytes::Bytes;
use futures::StreamExt;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::config::{EpochUnit, HttpConfig, LINE_PROTOCOL_PATH};
use crate::error::{Error, PushError, Result, WaitError};
use crate::payload::{Batch, Payload};
use crate::pipeline::{Input, MAX_ID, Pipeline, Reservation};
use crate::receipt::Committed;

/// How long a body that nobody needs is still read, and thrown away: of a request that was refused, or
/// whose batch is known. Closing the connection on a client that is sending can cost it the answer.
const LINGER: Duration = Duration::from_secs(5);
/// The largest zstd window, 8 MiB: what RFC 9659 allows in HTTP. It is memory outside the limits.
const ZSTD_WINDOW_LOG: u32 = 23;
/// The most bytes a connection's buffer grows to, and with it a request's headers. Memory outside the
/// limits too, and a client needs no token to fill it.
const READ_BUFFER: usize = 64 * 1024;
/// Bytes decompressed between two checks of the limits.
const DECOMPRESSED_AT_ONCE: usize = 256 * 1024;
/// When a refused client should try again, in seconds.
const RETRY_AFTER: HeaderValue = HeaderValue::from_static("1");

/// A listener for one HTTP input. It answers once [`HttpServer::serve`] runs.
#[derive(Debug)]
pub struct HttpServer {
    listener: TcpListener,
    routes: Router,
    read_timeout: Duration,
    max_connections: usize,
}

#[derive(Debug)]
struct Shared {
    input: Input,
    config: HttpConfig,
}

impl HttpServer {
    /// Listens at `config.listen` for batches of the pipeline's input of that name.
    pub async fn bind(pipeline: &Pipeline, config: HttpConfig) -> Result<Self> {
        let unknown = || Error::Config(format!("the pipeline has no input {:?}", config.name));
        let input = pipeline.input(&config.name).ok_or_else(unknown)?;
        let listener = TcpListener::bind(config.listen)
            .await
            .map_err(|source| Error::Listen { address: config.listen, source })?;
        let (path, read_timeout, max_connections) = (config.path.clone(), config.read_timeout, config.max_connections);
        let shared = Arc::new(Shared { input, config });
        let routes = Router::new()
            .route(&path, post(ingest))
            // Where InfluxDB clients write.
            .route(LINE_PROTOCOL_PATH, post(write_lines))
            .with_state(shared);
        Ok(Self { listener, routes, read_timeout, max_connections })
    }

    /// The address it listens at: the one configured, with the port the system chose for port 0.
    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.listener.local_addr().map_err(|e| Error::Config(format!("the listener has no address: {e}")))
    }

    /// Answers requests until `stop` resolves, then finishes those it has.
    pub async fn serve(self, stop: impl Future<Output = ()> + Send) {
        let Self { mut listener, routes, read_timeout, max_connections } = self;
        let mut http = http1::Builder::new();
        // axum's own server waits for headers for good, and for any number of clients.
        http.timer(TokioTimer::new()).header_read_timeout(read_timeout).max_buf_size(READ_BUFFER);
        let places = Arc::new(Semaphore::new(max_connections.min(Semaphore::MAX_PERMITS)));
        let open = GracefulShutdown::new();
        let accept = async {
            // Without a free place, the next one waits in the system's queue.
            while let Ok(place) = places.clone().acquire_owned().await {
                // axum's: after an error it goes on, a second later if the process has no file handle left.
                let (stream, _) = Listener::accept(&mut listener).await;
                let service = TowerToHyperService::new(routes.clone());
                let connection = open.watch(http.serve_connection(TokioIo::new(stream), service));
                tokio::spawn(async move {
                    if let Err(e) = connection.await {
                        tracing::debug!("an HTTP connection ended: {e}");
                    }
                    drop(place);
                });
            }
        };
        tokio::select! {
            () = accept => {}
            () = stop => {}
        }
        // Whoever connects from now on is refused, and doesn't wait.
        drop(listener);
        open.shutdown().await;
    }
}

/// `?precision=` of line protocol: the unit of its times, nanoseconds by default.
#[derive(Debug, Deserialize)]
struct Precision {
    precision: Option<EpochUnit>,
}

/// What it is once a request has shown its token: a wrong one is an answer like the others.
type Given = Result<Query<Precision>, QueryRejection>;

async fn ingest(State(shared): State<Arc<Shared>>, query: Given, headers: HeaderMap, body: Body) -> Response {
    match shared.answer(&headers, body, |body, headers| payload(body, headers, query)).await {
        Ok(done) => {
            // Every record is in the dead-letter table, but a client whose records all fail should
            // hear of it.
            let nothing = done.rows == 0 && !done.duplicate && done.rejected > 0;
            let status = if nothing { StatusCode::UNPROCESSABLE_ENTITY } else { StatusCode::OK };
            (status, Json(Answer::from(done))).into_response()
        }
        Err(refusal) => refusal.into_response(),
    }
}

/// `InfluxDB`'s write call: the same, answered as its clients expect.
async fn write_lines(State(shared): State<Arc<Shared>>, query: Given, headers: HeaderMap, body: Body) -> Response {
    match shared.answer(&headers, body, |body, _| line_protocol(body, query)).await {
        Ok(done) if done.rejected == 0 => StatusCode::NO_CONTENT.into_response(),
        Ok(done) => (StatusCode::BAD_REQUEST, Json(Answer::from(done))).into_response(),
        Err(refusal) => refusal.into_response(),
    }
}

impl Shared {
    /// Takes the batch and waits for its commit.
    async fn answer(
        self: &Arc<Self>,
        headers: &HeaderMap,
        body: Body,
        payload: impl FnOnce(Bytes, &HeaderMap) -> Result<Payload, Refusal>,
    ) -> Result<Committed, Refusal> {
        let mut body = body.into_data_stream();
        let answer = self.accept(headers, &mut body, payload).await;
        tokio::spawn(tokio::time::timeout(LINGER, async move { while let Some(Ok(_)) = body.next().await {} }));
        answer
    }

    async fn accept(
        self: &Arc<Self>,
        headers: &HeaderMap,
        body: &mut BodyDataStream,
        payload: impl FnOnce(Bytes, &HeaderMap) -> Result<Payload, Refusal>,
    ) -> Result<Committed, Refusal> {
        self.authorize(headers)?;
        let length = headers.get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0);
        self.check_size(length)?;
        let encoding = Encoding::of(headers)?;
        let id = batch_id(headers)?;
        // Known before its body is read: the client gave up waiting and sends it again.
        if let Some(receipt) = id.and_then(|id| self.input.in_flight(id)) {
            return Ok(receipt.committed_within(self.config.ack_timeout).await?);
        }
        let mut room = self.input.reserve(length)?;
        let body = tokio::time::timeout(self.config.read_timeout, self.read(body, length, &mut room))
            .await
            .map_err(|_| Refusal::new(StatusCode::REQUEST_TIMEOUT, "the body took too long"))??;
        let (body, room) = self.decompress(encoding, body, room).await?;
        let mut batch = Batch::new(payload(body, headers)?);
        if let Some(id) = id {
            batch = batch.with_id(id);
        }
        Ok(room.push(batch)?.committed_within(self.config.ack_timeout).await?)
    }

    fn authorize(&self, headers: &HeaderMap) -> Result<(), Refusal> {
        let Some(token) = &self.config.token else {
            // A page open in a browser on this machine can post here too, and a browser says so.
            if headers.contains_key(header::ORIGIN) {
                return Err(Refusal::new(
                    StatusCode::FORBIDDEN,
                    "requests from web pages need the input to have a token",
                ));
            }
            return Ok(());
        };
        let given = headers.get(header::AUTHORIZATION).map_or(&b""[..], HeaderValue::as_bytes);
        let (scheme, given) = given.split_at(given.iter().position(|&b| b == b' ').map_or(0, |space| space + 1));
        // `Token` is what InfluxDB's clients send.
        let known = scheme.eq_ignore_ascii_case(b"Bearer ") || scheme.eq_ignore_ascii_case(b"Token ");
        if known && bool::from(given.ct_eq(token.expose().as_bytes())) {
            return Ok(());
        }
        Err(Refusal::new(StatusCode::UNAUTHORIZED, "the Authorization header doesn't have the input's token"))
    }

    fn check_size(&self, bytes: usize) -> Result<(), Refusal> {
        let limit = self.config.max_body;
        if bytes <= limit {
            return Ok(());
        }
        Err(Refusal::new(StatusCode::PAYLOAD_TOO_LARGE, format!("the body has more than {limit} bytes, decompressed")))
    }

    /// Reads the body, as long as it is within the limit and the pipeline has room for it. Room for
    /// `length` bytes is taken already.
    async fn read(&self, stream: &mut BodyDataStream, length: usize, room: &mut Reservation) -> Result<Bytes, Refusal> {
        let mut body = Vec::with_capacity(length);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| Refusal::new(StatusCode::BAD_REQUEST, format!("reading the body: {e}")))?;
            self.check_size(body.len() + chunk.len())?;
            body.extend_from_slice(&chunk);
            // A buffer that grows has up to twice the size of what is in it.
            room.grow_to(body.capacity())?;
        }
        body.shrink_to_fit();
        Ok(body.into())
    }

    /// The body as it was before compression, within the same limits.
    async fn decompress(
        self: &Arc<Self>,
        encoding: Encoding,
        body: Bytes,
        mut room: Reservation,
    ) -> Result<(Bytes, Reservation), Refusal> {
        if encoding == Encoding::Identity {
            return Ok((body, room));
        }
        let shared = self.clone();
        let work = move || {
            let mut reader: Box<dyn Read> = match encoding {
                Encoding::Zstd => {
                    let mut decoder = zstd::Decoder::new(body.as_ref()).map_err(|e| bad_body(&e))?;
                    decoder.window_log_max(ZSTD_WINDOW_LOG).map_err(|e| bad_body(&e))?;
                    Box::new(decoder)
                }
                _ => Box::new(flate2::read::MultiGzDecoder::new(body.as_ref())),
            };
            let mut out: Vec<u8> = vec![];
            loop {
                let before = out.len();
                reader.by_ref().take(DECOMPRESSED_AT_ONCE as u64).read_to_end(&mut out).map_err(|e| bad_body(&e))?;
                if out.len() == before {
                    out.shrink_to_fit();
                    return Ok((out.into(), room));
                }
                shared.check_size(out.len())?;
                room.grow_to(body.len() + out.capacity())?;
            }
        };
        tokio::task::spawn_blocking(work).await.unwrap_or_else(|_| Err(Refusal::stopped()))
    }
}

/// The batch's id. It is stored with the commit, so it has to be short.
fn batch_id(headers: &HeaderMap) -> Result<Option<&str>, Refusal> {
    let Some(id) = headers.get("idempotency-key") else { return Ok(None) };
    match id.to_str() {
        Ok(id) if (1..=MAX_ID).contains(&id.len()) => Ok(Some(id)),
        _ => Err(Refusal::new(StatusCode::BAD_REQUEST, format!("Idempotency-Key has 1 to {MAX_ID} ASCII characters"))),
    }
}

fn bad_body(e: &std::io::Error) -> Refusal {
    Refusal::new(StatusCode::BAD_REQUEST, format!("decompressing the body: {e}"))
}

/// The payload, by its content type.
fn payload(body: Bytes, headers: &HeaderMap, query: Given) -> Result<Payload, Refusal> {
    let content_type = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or_default();
    match content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase().as_str() {
        // What `curl -d` sends when it isn't told.
        "" | "application/json" | "application/x-www-form-urlencoded" => Ok(Payload::Json(body)),
        "application/x-ndjson" | "application/ndjson" | "application/jsonl" => Ok(Payload::Ndjson(body)),
        "application/vnd.apache.arrow.stream" => Ok(Payload::ArrowIpc(body)),
        "text/plain" => line_protocol(body, query),
        other => {
            Err(Refusal::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, format!("can't read the content type {other:?}")))
        }
    }
}

fn line_protocol(lines: Bytes, query: Given) -> Result<Payload, Refusal> {
    let Query(Precision { precision }) =
        query.map_err(|e| Refusal::new(StatusCode::BAD_REQUEST, format!("precision: {}", e.body_text())))?;
    Ok(Payload::LineProtocol { lines, unit: precision.unwrap_or(EpochUnit::Nanos) })
}

/// How a body is compressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Encoding {
    Identity,
    Gzip,
    Zstd,
}

impl Encoding {
    fn of(headers: &HeaderMap) -> Result<Self, Refusal> {
        let name = headers.get(header::CONTENT_ENCODING).map_or(&b""[..], HeaderValue::as_bytes);
        match name.to_ascii_lowercase().as_slice() {
            b"" | b"identity" => Ok(Self::Identity),
            b"gzip" => Ok(Self::Gzip),
            b"zstd" => Ok(Self::Zstd),
            _ => Err(Refusal::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, "a body is compressed with gzip or zstd")),
        }
    }
}

/// The answer to a batch that is settled.
#[derive(Debug, Serialize)]
struct Answer {
    rows: usize,
    rejected: usize,
    duplicate: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    rejections: Vec<AnsweredRejection>,
}

#[derive(Debug, Serialize)]
struct AnsweredRejection {
    record: Option<usize>,
    reason: String,
}

impl From<Committed> for Answer {
    fn from(done: Committed) -> Self {
        let rejections = done.rejections.into_iter().map(|r| AnsweredRejection { record: r.record, reason: r.reason });
        Self { rows: done.rows, rejected: done.rejected, duplicate: done.duplicate, rejections: rejections.collect() }
    }
}

/// Why a request wasn't accepted, or its outcome isn't known.
#[derive(Debug)]
struct Refusal {
    status: StatusCode,
    error: String,
}

impl Refusal {
    fn new(status: StatusCode, error: impl Into<String>) -> Self {
        Self { status, error: error.into() }
    }

    fn stopped() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, WaitError::Stopped.to_string())
    }
}

impl From<PushError> for Refusal {
    fn from(e: PushError) -> Self {
        let status = match e {
            PushError::Full { .. } => StatusCode::TOO_MANY_REQUESTS,
            PushError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            PushError::BadId { .. } => StatusCode::BAD_REQUEST,
            PushError::Closed => StatusCode::SERVICE_UNAVAILABLE,
        };
        Self::new(status, e.to_string())
    }
}

impl From<WaitError> for Refusal {
    fn from(e: WaitError) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, e.to_string())
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(serde_json::json!({ "error": self.error }))).into_response();
        if matches!(self.status, StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE) {
            response.headers_mut().insert(header::RETRY_AFTER, RETRY_AFTER);
        }
        response
    }
}
