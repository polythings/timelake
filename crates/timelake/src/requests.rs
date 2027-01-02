//! Counting the requests an object store gets (spec 21), and limiting their rate and how many reads are open (spec 22). It
//! happens where `object_store` sends HTTP requests, so it covers listings, retries, and each part of a multipart upload.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use serde::Serialize;
use timelake_format::layout::{head_uri, hint_uri, metadata_version};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::rate_limit::{Lane, RateLimit, RequestRate};

/// The requests a store was sent since it was opened, retries included. Stores without requests (local files,
/// memory) stay at zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RequestStats {
    /// Reads of an object or a range of it.
    pub get: u64,
    /// Checks for an object.
    pub head: u64,
    /// Listings: one per page.
    pub list: u64,
    /// Writes: whole objects, and the start, each part, and the end of a multipart upload.
    pub put: u64,
    /// Deletions: one per request, which can cover many objects.
    pub delete: u64,
    /// Requests answered with 429 or 503, which ask for fewer of them. They're counted under their kind too.
    pub throttled: u64,
    /// Bytes of objects received, as the responses declared them: one without a `Content-Length` adds 0.
    pub bytes_read: u64,
    /// Bytes of objects sent.
    pub bytes_written: u64,
}

impl RequestStats {
    /// Every request, of any kind.
    pub fn total(&self) -> u64 {
        self.get + self.head + self.list + self.put + self.delete
    }

    /// What was counted since `earlier`.
    #[must_use]
    pub fn since(&self, earlier: &Self) -> Self {
        Self {
            get: self.get.saturating_sub(earlier.get),
            head: self.head.saturating_sub(earlier.head),
            list: self.list.saturating_sub(earlier.list),
            put: self.put.saturating_sub(earlier.put),
            delete: self.delete.saturating_sub(earlier.delete),
            throttled: self.throttled.saturating_sub(earlier.throttled),
            bytes_read: self.bytes_read.saturating_sub(earlier.bytes_read),
            bytes_written: self.bytes_written.saturating_sub(earlier.bytes_written),
        }
    }
}

/// The counters behind [`RequestStats`], shared by a store's clients.
#[derive(Debug, Default)]
struct RequestCounters {
    get: AtomicU64,
    head: AtomicU64,
    list: AtomicU64,
    put: AtomicU64,
    delete: AtomicU64,
    throttled: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

impl RequestCounters {
    fn stats(&self) -> RequestStats {
        let load = |n: &AtomicU64| n.load(Ordering::Relaxed);
        RequestStats {
            get: load(&self.get),
            head: load(&self.head),
            list: load(&self.list),
            put: load(&self.put),
            delete: load(&self.delete),
            throttled: load(&self.throttled),
            bytes_read: load(&self.bytes_read),
            bytes_written: load(&self.bytes_written),
        }
    }

    fn of(&self, kind: RequestKind) -> &AtomicU64 {
        match kind {
            RequestKind::Get => &self.get,
            RequestKind::Head => &self.head,
            RequestKind::List => &self.list,
            RequestKind::Put => &self.put,
            RequestKind::Delete => &self.delete,
        }
    }
}

/// What the clients of a store share: the counts of their requests, and the limits on them.
#[derive(Debug, Default)]
pub(crate) struct Requests {
    counters: RequestCounters,
    limit: RateLimit,
    /// One permit for each read of data that may be open. `None`: no limit.
    open: Option<Arc<Semaphore>>,
}

impl Requests {
    /// With at most `open` reads of data at the same time; 0 for no limit.
    pub(crate) fn new(rate: RequestRate, open: usize) -> Self {
        let open = (open > 0).then(|| Arc::new(Semaphore::new(open.min(Semaphore::MAX_PERMITS))));
        Self { counters: RequestCounters::default(), limit: RateLimit::new(rate), open }
    }

    pub(crate) fn stats(&self) -> RequestStats {
        self.counters.stats()
    }
}

/// What a request does, across the S3, GCS and Azure APIs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestKind {
    Get,
    Head,
    List,
    Put,
    Delete,
}

impl RequestKind {
    fn of(request: &HttpRequest) -> Self {
        let query = request.uri().query().unwrap_or_default();
        let has = |name: &str| query.split('&').any(|p| p.split('=').next() == Some(name));
        match request.method().as_str() {
            "HEAD" => Self::Head,
            "DELETE" => Self::Delete,
            // S3 and GCS list with `list-type`, Azure with `comp=list`, and HTTP servers with WebDAV's method.
            "PROPFIND" => Self::List,
            "GET" if has("list-type") || query.split('&').any(|p| p == "comp=list") => Self::List,
            "GET" => Self::Get,
            // S3 deletes many objects with one `POST ?delete`, Azure and GCS with a batch.
            "POST" if has("delete") || query.split('&').any(|p| p == "comp=batch") => Self::Delete,
            "POST" if request.uri().path().ends_with("/batch/storage/v1") => Self::Delete,
            _ => Self::Put,
        }
    }
}

/// Whether the request is for the metadata of a table: an object directly in a folder `metadata`, or a listing of some.
/// Tables and namespaces can have that name, too.
fn lane(request: &HttpRequest) -> Lane {
    let uri = request.uri();
    let prefix = uri.query().and_then(|q| q.split('&').find_map(|p| p.strip_prefix("prefix=")));
    // GCS has the slashes of a path encoded, and every store those of a listing's prefix.
    let path = prefix.unwrap_or(uri.path()).replace("%2F", "/");
    if path.rsplit('/').nth(1) == Some("metadata") { Lane::Metadata } else { Lane::Data }
}

/// Whether the request writes one of the objects of a table that several writes a second can be for: the version hint
/// and the head, which every commit overwrites, and the next version, which several writers try to create at once. Some
/// stores take about one write a second to the same object and answer more with 429, however few requests they get in
/// all.
fn is_contended(request: &HttpRequest) -> bool {
    let path = request.uri().path().replace("%2F", "/");
    let pointer = || [hint_uri(""), head_uri("")].iter().any(|name| path.ends_with(name));
    request.method().as_str() == "PUT" && (pointer() || metadata_version(&path).is_some())
}

/// Whether the request reads a range of a data file whose end it names. Those are what a query sends hundreds of at once. An
/// open end can be a stream that the reader takes its time with, so it isn't one of them. Nor is a table's metadata: a
/// commit must not wait behind a scan.
fn reads_data(request: &HttpRequest) -> bool {
    let range = request.headers().get("range").and_then(|range| range.to_str().ok()?.strip_prefix("bytes="));
    let has_end = range.is_some_and(|range| !range.ends_with('-'));
    has_end && RequestKind::of(request) == RequestKind::Get && lane(request) == Lane::Data
}

/// Writes the query of a listing as S3 signs it: only the names in it, a prefix above all, can have such characters.
///
/// `object_store` writes queries as HTML forms do, a space as `+`, but signs them with `%20` (0.13.2, and still 0.14.3). A
/// server that reads a `+` in the query as a plus finds the signature wrong. In a query of this form, a plus of the name
/// is `%2B`, so any `+` is a space. Every store reads `%20` as one, whether it takes queries for forms or not, and the
/// signatures of Azure are of the names themselves.
fn write_as_signed(request: &mut HttpRequest) {
    let uri = request.uri().to_string();
    let Some((path, query)) = uri.split_once('?') else { return };
    let query = query.replace('+', "%20").replace('*', "%2A").replace("%7E", "~");
    if let Ok(uri) = format!("{path}?{query}").parse() {
        *request.uri_mut() = uri;
    }
}

/// Makes a store's HTTP client count its requests and keep to its rate.
///
/// `object_store` also gets a client for each source of credentials, whose requests aren't the store's, so they
/// aren't counted or held back. It connects them first and the client for objects last, on every store
/// (`requests_are_counted_on_every_store` tests it).
#[derive(Debug)]
pub(crate) struct RequestConnector<C> {
    inner: Arc<C>,
    /// How many clients were connected.
    clients: Arc<AtomicUsize>,
    /// What the one connected last sends its requests with.
    last: Connected,
    requests: Arc<Requests>,
}

impl<C> Clone for RequestConnector<C> {
    fn clone(&self) -> Self {
        let Self { inner, clients, last, requests } = self;
        Self { inner: inner.clone(), clients: clients.clone(), last: last.clone(), requests: requests.clone() }
    }
}

impl<C: HttpConnector> RequestConnector<C> {
    pub(crate) fn new(inner: C, requests: Arc<Requests>) -> Self {
        Self { inner: Arc::new(inner), clients: Arc::default(), last: Connected::default(), requests }
    }

    /// For a second store that differs from the one built with this connector only in how it uses the client. It
    /// connects nothing new: both share the connections of the first one's client for objects, their counters, and
    /// the limit on their rate. The second store gets clients for its credentials, too, which aren't counted either.
    pub(crate) fn connected(&self) -> RequestConnector<Connected> {
        RequestConnector::new(self.last.clone(), self.requests.clone())
    }
}

/// See [`RequestConnector::connected`].
#[derive(Clone, Debug, Default)]
pub(crate) struct Connected(Arc<Mutex<Option<HttpClient>>>);

impl HttpConnector for Connected {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        let last = self.0.lock().unwrap_or_else(PoisonError::into_inner).clone();
        last.ok_or_else(|| object_store::Error::Generic { store: "HTTP", source: "no client is connected yet".into() })
    }
}

impl<C: HttpConnector> HttpConnector for RequestConnector<C> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let inner = self.inner.connect(options)?;
        *self.last.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(inner.clone());
        Ok(HttpClient::new(Counted {
            inner,
            number: self.clients.fetch_add(1, Ordering::Relaxed) + 1,
            clients: self.clients.clone(),
            requests: self.requests.clone(),
        }))
    }
}

#[derive(Debug)]
struct Counted {
    inner: HttpClient,
    /// The client's place among the `clients` of its store, from 1.
    number: usize,
    clients: Arc<AtomicUsize>,
    requests: Arc<Requests>,
}

#[async_trait]
impl HttpService for Counted {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if self.number != self.clients.load(Ordering::Relaxed) {
            return self.inner.execute(request).await;
        }
        let Some(open) = self.requests.open.clone().filter(|_| reads_data(&request)) else {
            return self.requests.send(&self.inner, request).await;
        };
        // A task of its own: a query can leave a read alone for as long as it waits for others, which would wait for the
        // permit that this one has. Dropping the set ends the task.
        let (inner, requests) = (self.inner.clone(), self.requests.clone());
        let mut task = JoinSet::new();
        task.spawn(async move {
            let _permit = open.acquire_owned().await;
            // To the end of the body, which takes the connection for as long as the answer's beginning does and longer.
            let (parts, body) = requests.send(&inner, request).await?.into_parts();
            // `object_store` sends a read again that was interrupted, as it does for a body that it reads itself.
            let body = body.bytes().await.map_err(|e| HttpError::new(HttpErrorKind::Interrupted, e))?;
            Ok(HttpResponse::from_parts(parts, body.into()))
        });
        match task.join_next().await {
            Some(Ok(answer)) => answer,
            Some(Err(e)) => Err(HttpError::new(HttpErrorKind::Unknown, e)),
            None => unreachable!("the set has one task"),
        }
    }
}

impl Requests {
    /// Sends `request` when its turn comes, and counts it.
    async fn send(&self, inner: &HttpClient, mut request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let kind = RequestKind::of(&request);
        if kind == RequestKind::List {
            write_as_signed(&mut request);
        }
        let Self { counters, limit, .. } = self;
        let add = |counter: &AtomicU64, n: u64| counter.fetch_add(n, Ordering::Relaxed);
        add(counters.of(kind), 1);
        if kind == RequestKind::Put {
            add(&counters.bytes_written, request.body().content_length() as u64);
        }
        let contended = is_contended(&request);
        let sent = limit.acquire(lane(&request)).await;
        let response = inner.execute(request).await?;
        let status = response.status().as_u16();
        if matches!(status, 429 | 503) {
            add(&counters.throttled, 1);
            // A 429 to one of these is about the object, and lowering the rate of all requests wouldn't help.
            if !(contended && status == 429) {
                limit.throttled(sent);
            }
        }
        if kind == RequestKind::Get && response.status().is_success() {
            let length = response.headers().get("content-length").and_then(|v| v.to_str().ok()?.parse().ok());
            add(&counters.bytes_read, length.unwrap_or(0));
        }
        Ok(response)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::fmt;
    use std::time::Duration;

    use futures::TryStreamExt;
    use object_store::aws::AmazonS3Builder;
    use object_store::azure::MicrosoftAzureBuilder;
    use object_store::client::HttpRequestBody;
    use object_store::gcp::GoogleCloudStorageBuilder;
    use object_store::http::HttpBuilder;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    use super::*;

    const LISTING: &str = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";

    type Answer = dyn Fn(&HttpRequest) -> Result<HttpResponse, HttpError> + Send + Sync;

    /// An HTTP server in memory: `answer` says what each request gets.
    #[derive(Clone)]
    pub(crate) struct FakeServer {
        answer: Arc<Answer>,
        takes: Duration,
        seen: Arc<Mutex<Vec<String>>>,
        connected: Arc<AtomicUsize>,
    }

    impl FakeServer {
        pub(crate) fn new(answer: impl Fn(&HttpRequest) -> HttpResponse + Send + Sync + 'static) -> Self {
            Self::failing(Duration::ZERO, move |r| Ok(answer(r)))
        }

        /// One that takes this long for each request, and can leave it without an answer.
        pub(crate) fn failing(
            takes: Duration,
            answer: impl Fn(&HttpRequest) -> Result<HttpResponse, HttpError> + Send + Sync + 'static,
        ) -> Self {
            Self { answer: Arc::new(answer), takes, seen: Arc::default(), connected: Arc::default() }
        }

        /// The method and the URI of each request so far.
        pub(crate) fn seen(&self) -> Vec<String> {
            self.seen.lock().unwrap().clone()
        }

        /// How many clients were connected, each with connections of its own.
        pub(crate) fn connected(&self) -> usize {
            self.connected.load(Ordering::Relaxed)
        }
    }

    impl fmt::Debug for FakeServer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("FakeServer")
        }
    }

    impl HttpConnector for FakeServer {
        fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
            self.connected.fetch_add(1, Ordering::Relaxed);
            Ok(HttpClient::new(self.clone()))
        }
    }

    #[async_trait]
    impl HttpService for FakeServer {
        async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.seen.lock().unwrap().push(format!("{} {}", request.method(), request.uri()));
            if !self.takes.is_zero() {
                tokio::time::sleep(self.takes).await;
            }
            (self.answer)(&request)
        }
    }

    pub(crate) fn respond(status: u16, body: &'static str) -> HttpResponse {
        let mut response = HttpResponse::new(bytes::Bytes::from(body).into());
        *response.status_mut() = status.try_into().unwrap();
        let headers = response.headers_mut();
        headers.insert("content-length", body.len().into());
        headers.insert("last-modified", "Thu, 01 Jan 2026 00:00:00 GMT".parse().unwrap());
        headers.insert("etag", "\"e\"".parse().unwrap());
        response
    }

    /// Every kind of request on S3, a throttled one and its retry included.
    #[tokio::test]
    async fn requests_are_counted_by_kind() {
        let throttle = std::sync::atomic::AtomicBool::new(true);
        let server = FakeServer::new(move |r| match RequestKind::of(r) {
            RequestKind::Get if throttle.swap(false, Ordering::Relaxed) => respond(503, "SlowDown"),
            RequestKind::List => respond(200, LISTING),
            RequestKind::Get => respond(200, "12345"),
            RequestKind::Delete => respond(200, "<DeleteResult></DeleteResult>"),
            _ => respond(200, ""),
        });
        let requests = Arc::new(Requests::default());
        let connector = RequestConnector::new(server.clone(), requests.clone());
        let s3 = AmazonS3Builder::new()
            .with_bucket_name("bench")
            .with_region("us-east-2")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_http_connector(connector)
            .build()
            .unwrap();
        let path = Path::from("a/b.parquet");
        s3.put(&path, PutPayload::from_static(b"123")).await.unwrap();
        assert_eq!(s3.get(&path).await.unwrap().bytes().await.unwrap().len(), 5);
        s3.head(&path).await.unwrap();
        s3.list(None).try_collect::<Vec<_>>().await.unwrap();
        let _ = s3.delete(&path).await;
        let expected =
            RequestStats { get: 2, head: 1, list: 1, put: 1, delete: 1, throttled: 1, bytes_read: 5, bytes_written: 3 };
        assert_eq!(requests.stats(), expected, "{:?}", server.seen.lock().unwrap());
        assert_eq!(expected.total(), 6);
        assert!(requests.limit.is_lowered(), "the throttled request lowers the rate");
        assert_eq!(requests.stats().since(&expected), RequestStats::default());
    }

    /// #469: a store that refuses a second write of the version hint, the head, or a new version within a second doesn't
    /// ask for fewer requests. One that refuses another object does.
    #[tokio::test(start_paused = true)]
    async fn a_write_of_a_contended_object_refused_with_429_leaves_the_rate_alone() {
        for (name, status, lowers) in [
            ("version-hint.text", 429, false),
            ("timelake-head", 429, false),
            ("timelake-head", 503, true),
            ("v2.metadata.json", 429, false),
            ("v2.metadata.json", 503, true),
            ("snap-2.avro", 429, true),
        ] {
            let refuse = std::sync::atomic::AtomicBool::new(true);
            let server =
                FakeServer::new(move |_| respond(if refuse.swap(false, Ordering::Relaxed) { status } else { 200 }, ""));
            let requests = Arc::new(Requests::default());
            let s3 = AmazonS3Builder::new()
                .with_bucket_name("bench")
                .with_region("us-east-2")
                .with_access_key_id("k")
                .with_secret_access_key("s")
                .with_http_connector(RequestConnector::new(server, requests.clone()))
                .build()
                .unwrap();
            let path = Path::from(format!("iot/r/metadata/{name}"));
            s3.put(&path, PutPayload::from_static(b"2")).await.unwrap();
            let stats = requests.stats();
            assert_eq!((stats.put, stats.throttled), (2, 1), "{name}: counted, and sent again");
            assert_eq!(requests.limit.is_lowered(), lowers, "{name}, {status}");
        }
    }

    fn s3(server: FakeServer, requests: &Arc<Requests>) -> object_store::aws::AmazonS3 {
        AmazonS3Builder::new()
            .with_bucket_name("bench")
            .with_region("us-east-2")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_http_connector(RequestConnector::new(server, requests.clone()))
            .build()
            .unwrap()
    }

    /// The part that `request` asks for of an object of five bytes, "12345".
    fn part(request: &HttpRequest) -> HttpResponse {
        let Some(range) = request.headers().get("range") else { return respond(200, "") };
        let (from, to) = range.to_str().unwrap().strip_prefix("bytes=").unwrap().split_once('-').unwrap();
        let (from, to): (usize, usize) = (from.parse().unwrap(), to.parse().unwrap());
        let mut response = respond(206, &"12345"[from..=to]);
        response.headers_mut().insert("content-range", format!("bytes {from}-{to}/5").parse().unwrap());
        response
    }

    /// Each request takes a second, and two reads of data may be open.
    #[tokio::test(start_paused = true)]
    async fn no_more_reads_of_data_are_open_than_allowed() {
        let server = FakeServer::failing(Duration::from_secs(1), |r| Ok(part(r)));
        let s3 = s3(server, &Arc::new(Requests::new(RequestRate::default(), 2)));
        let began = tokio::time::Instant::now();
        let data = Path::from("iot/r/data/a.parquet");
        let reads = futures::future::try_join_all((0..6).map(|_| s3.get_range(&data, 1..3)));
        // What a commit reads and writes meanwhile.
        let commit = async {
            s3.get_range(&Path::from("iot/r/metadata/a.avro"), 0..2).await.unwrap();
            assert_eq!(began.elapsed().as_secs(), 1);
            s3.put(&data, PutPayload::from_static(b"1")).await.unwrap();
            assert_eq!(began.elapsed().as_secs(), 2);
        };
        let (reads, ()) = tokio::join!(reads, commit);
        assert!(reads.unwrap().iter().all(|bytes| bytes == "23"));
        assert_eq!(began.elapsed().as_secs(), 3, "two at a time");
    }

    /// A query polls some of its reads only when it needs their rows. Those mustn't keep the others waiting.
    #[tokio::test(start_paused = true)]
    async fn a_read_that_nobody_polls_gives_its_permit_back() {
        let server = FakeServer::failing(Duration::from_secs(1), |r| Ok(part(r)));
        let s3 = s3(server, &Arc::new(Requests::new(RequestRate::default(), 1)));
        let path = Path::from("iot/r/data/a.parquet");
        let mut waiting = Box::pin(s3.get_range(&path, 0..1));
        assert!(futures::poll!(&mut waiting).is_pending(), "it has begun");
        let mut dropped = Box::pin(s3.get_range(&path, 0..1));
        assert!(futures::poll!(&mut dropped).is_pending());
        drop(dropped);
        let next = tokio::time::timeout(Duration::from_secs(5), s3.get_range(&path, 1..2)).await;
        assert_eq!(next.expect("it gets a permit").unwrap(), "2");
        assert_eq!(waiting.await.unwrap(), "1");
    }

    /// Whether the signature of `request` is right for what was sent: its path and query as they are, without decoding.
    fn is_signed_as_sent(request: &HttpRequest, secret: &str) -> bool {
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<Vec<_>>().concat();
        let sha256 = |text: &str| hex(ring::digest::digest(&ring::digest::SHA256, text.as_bytes()).as_ref());
        let hmac = |key: &[u8], text: &str| {
            ring::hmac::sign(&ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key), text.as_bytes()).as_ref().to_vec()
        };
        // The client adds the host when it sends the request.
        let header = |name: &str| match request.headers().get(name) {
            Some(value) => value.to_str().unwrap(),
            None if name == "host" => request.uri().authority().unwrap().as_str(),
            None => panic!("no {name}"),
        };
        // AWS4-HMAC-SHA256 Credential=<key>/<date>/<region>/s3/aws4_request, SignedHeaders=<a;b>, Signature=<hex>
        let authorization = header("authorization");
        let part = |name: &str| authorization.split([' ', ',']).find_map(|p| p.strip_prefix(name)).unwrap();
        let (_, scope) = part("Credential=").split_once('/').unwrap();
        let signed = part("SignedHeaders=");
        let headers = signed.split(';').map(|name| format!("{name}:{}\n", header(name))).collect::<Vec<_>>().concat();
        let mut query: Vec<&str> = request.uri().query().unwrap_or_default().split('&').collect();
        query.sort_unstable();
        let canonical = format!(
            "{}\n{}\n{}\n{headers}\n{signed}\n{}",
            request.method(),
            request.uri().path(),
            query.join("&"),
            header("x-amz-content-sha256")
        );
        let text = format!("AWS4-HMAC-SHA256\n{}\n{scope}\n{}", header("x-amz-date"), sha256(&canonical));
        let key = scope.split('/').fold(format!("AWS4{secret}").into_bytes(), |key, part| hmac(&key, part));
        hex(&hmac(&key, &text)) == part("Signature=")
    }

    /// Listings of several pages whose prefix has any character, from a server that takes a query as it was sent, so that
    /// a `+` in it is a plus.
    #[tokio::test]
    async fn a_listing_is_sent_as_it_was_signed() {
        const TOKEN: &str = "1/a+b c=*~";
        let page = |more: &str| -> &'static str {
            format!("<ListBucketResult><IsTruncated>{}</IsTruncated>{more}</ListBucketResult>", !more.is_empty()).leak()
        };
        let first = page(&format!("<NextContinuationToken>{TOKEN}</NextContinuationToken>"));
        let last = page("");
        for name in ["a b", "a+b", "a%20b", "a#b", "a?b=c&d", "~a*b", "ü c"] {
            let server = FakeServer::new(move |request| {
                let query = request.uri().query().unwrap_or_default();
                let sent = |name: &str| {
                    let value = query.split('&').find_map(|p| p.strip_prefix(name))?;
                    Some(percent_encoding::percent_decode_str(value).decode_utf8().unwrap().into_owned())
                };
                assert_eq!(sent("prefix="), Some(format!("lake/{name}/")));
                let token = sent("continuation-token=");
                match (is_signed_as_sent(request, "secret"), token) {
                    (false, _) => respond(403, "SignatureDoesNotMatch"),
                    (true, None) => respond(200, first),
                    (true, Some(token)) => {
                        assert_eq!(token, TOKEN);
                        respond(200, last)
                    }
                }
            });
            let s3 = AmazonS3Builder::new()
                .with_bucket_name("bench")
                .with_region("us-east-2")
                .with_access_key_id("key")
                .with_secret_access_key("secret")
                .with_http_connector(RequestConnector::new(server.clone(), Arc::default()))
                .build()
                .unwrap();
            let prefix = Path::parse(format!("lake/{name}")).unwrap();
            s3.list(Some(&prefix)).try_collect::<Vec<_>>().await.unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(server.seen().len(), 2, "{name}");
        }
    }

    /// A server that gives any credential provider a token, and any object as `12345`.
    pub(crate) fn server_with_credentials() -> FakeServer {
        const TOKEN: &str = r#"{"access_token": "t", "token_type": "Bearer", "expires_in": 3600,
            "expires_on": "4102444800", "AccessKeyId": "k", "SecretAccessKey": "s", "Token": "t",
            "Expiration": "2100-01-01T00:00:00Z"}"#;
        const SESSION: &str = "<CreateSessionResult><Credentials><SessionToken>t</SessionToken>
            <SecretAccessKey>s</SecretAccessKey><AccessKeyId>k</AccessKeyId>
            <Expiration>2100-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>";
        FakeServer::new(|r| match r.uri().path() {
            "/latest/api/token" => respond(200, "session"),
            "/latest/meta-data/iam/security-credentials/" => respond(200, "role"),
            path if path.ends_with("/token") || path.ends_with("/role") => respond(200, TOKEN),
            _ if r.uri().query() == Some("session") => respond(200, SESSION),
            _ if RequestKind::of(r) == RequestKind::List => respond(200, LISTING),
            _ => respond(200, "12345"),
        })
    }

    type Connector = RequestConnector<FakeServer>;

    /// Stores with how many requests each sends for credentials. Names don't tell the two kinds of request apart: those
    /// for credentials name the bucket or container here, and those for objects needn't (S3 by host).
    fn stores(connector: impl Fn() -> Connector) -> Vec<(&'static str, usize, Box<dyn ObjectStore>)> {
        let s3 = |bucket: &str| {
            let s3 = AmazonS3Builder::new().with_bucket_name(bucket).with_region("us-east-2");
            s3.with_http_connector(connector())
        };
        let express = "latest--use2-az1--x-s3";
        let gcs_user = tempfile::NamedTempFile::new().unwrap();
        let secret = r#"{"type": "authorized_user", "client_id": "c", "client_secret": "s", "refresh_token": "r"}"#;
        std::fs::write(gcs_user.path(), secret).unwrap();
        let gcs = GoogleCloudStorageBuilder::new()
            .with_bucket_name("token")
            .with_application_credentials(gcs_user.path().to_str().unwrap());
        let azure = || {
            let azure = MicrosoftAzureBuilder::new().with_account("account").with_container_name("token");
            azure.with_http_connector(connector())
        };
        let http = HttpBuilder::new().with_url("https://my-host.example.com");
        vec![
            ("S3", 3, Box::new(s3("role").build().unwrap())),
            ("S3 by path", 3, Box::new(s3("latest").with_endpoint("https://localhost:9000/s3").build().unwrap())),
            (
                "S3 by host",
                3,
                Box::new(
                    s3("latest")
                        .with_virtual_hosted_style_request(true)
                        .with_endpoint("https://data.example.com")
                        .build()
                        .unwrap(),
                ),
            ),
            ("S3 Express One Zone", 4, Box::new(s3(express).with_s3_express(true).build().unwrap())),
            ("GCS", 1, Box::new(gcs.with_http_connector(connector()).build().unwrap())),
            ("Azure", 1, Box::new(azure().build().unwrap())),
            (
                "Azure with a client secret",
                1,
                Box::new(azure().with_client_secret_authorization("c", "s", "tenant").build().unwrap()),
            ),
            ("Azure's emulator", 0, Box::new(azure().with_use_emulator(true).build().unwrap())),
            ("HTTPS", 0, Box::new(http.with_http_connector(connector()).build().unwrap())),
        ]
    }

    /// Each store writes the path of an object and the prefix of a listing in its own way. Tables and namespaces can be
    /// named `metadata`.
    #[tokio::test]
    async fn requests_for_metadata_are_known_on_every_store() {
        let server = server_with_credentials();
        let requests = Arc::new(Requests::default());
        for (name, _, store) in stores(|| RequestConnector::new(server.clone(), requests.clone())) {
            for (dir, expected) in [
                ("iot/r/metadata", Lane::Metadata),
                ("metadata/metadata/metadata", Lane::Metadata),
                ("iot/r/data", Lane::Data),
                ("metadata/r/data", Lane::Data),
                ("iot/metadata/data", Lane::Data),
                ("iot/metadata/data/day=2026-01-01", Lane::Data),
            ] {
                server.seen.lock().unwrap().clear();
                store.get(&Path::parse(format!("{dir}/v1.json")).unwrap()).await.unwrap();
                // The listing is S3's, so not every store can read it. A server without a listing of its own gets WebDAV's.
                if name != "HTTPS" {
                    let _ = store.list(Some(&Path::parse(dir).unwrap())).try_collect::<Vec<_>>().await;
                }
                let seen = server.seen();
                let (_credentials, seen) = seen.split_at(seen.len() - if name == "HTTPS" { 1 } else { 2 });
                for request in seen {
                    let (_, uri) = request.split_once(' ').unwrap();
                    let mut sent = HttpRequest::new(HttpRequestBody::empty());
                    *sent.uri_mut() = uri.parse().unwrap();
                    assert_eq!(lane(&sent), expected, "{name}: {request}");
                }
            }
        }
    }

    /// Requests for objects are counted on every store, and those for credentials aren't, whatever the bucket's name.
    #[tokio::test]
    async fn requests_are_counted_on_every_store() {
        let (server, requests) = (server_with_credentials(), Arc::new(Requests::default()));
        let mut wrong = vec![];
        for (name, credentials, store) in stores(|| RequestConnector::new(server.clone(), requests.clone())) {
            let before = requests.stats();
            server.seen.lock().unwrap().clear();
            let read = store.get(&Path::from("a/b c.parquet")).await.unwrap().bytes().await.unwrap();
            assert_eq!(read, "12345", "{name}");
            // The listing is S3's, so not every store can read it.
            let _ = store.list(None).try_collect::<Vec<_>>().await;
            let seen = server.seen.lock().unwrap();
            assert_eq!(seen.len(), 2 + credentials, "{name}: {seen:?}");
            let counted = requests.stats().since(&before);
            if counted != (RequestStats { get: 1, list: 1, bytes_read: 5, ..RequestStats::default() }) {
                wrong.push(format!("{name}: {counted:?}"));
            }
        }
        assert!(
            wrong.is_empty(),
            "expected 1 GET and 1 LIST; does object_store still connect a store's own client last? {wrong:#?}"
        );
    }
}
