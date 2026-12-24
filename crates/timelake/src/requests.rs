//! Counting the requests an object store gets (spec 21), and limiting their rate (spec 22). Both happen where
//! `object_store` sends HTTP requests, so they cover listings, retries, and each part of a multipart upload.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use serde::Serialize;

use crate::rate_limit::{RateLimit, RequestRate};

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
    /// Bytes of objects received, as the responses declared them.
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

/// What a store's HTTP clients share: the counts of their requests, and the limit on their rate.
#[derive(Debug, Default)]
pub(crate) struct Requests {
    counters: RequestCounters,
    limit: RateLimit,
}

impl Requests {
    pub(crate) fn new(rate: RequestRate) -> Self {
        Self { counters: RequestCounters::default(), limit: RateLimit::new(rate) }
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
            // S3 and GCS list with `list-type`, Azure with `comp=list`.
            "GET" if has("list-type") || query.split('&').any(|p| p == "comp=list") => Self::List,
            "GET" => Self::Get,
            // S3 deletes many objects with one `POST ?delete`, Azure and GCS with a batch.
            "POST" if has("delete") || query.split('&').any(|p| p == "comp=batch") => Self::Delete,
            _ => Self::Put,
        }
    }
}

/// Makes a store's HTTP clients count their requests and keep to its rate.
#[derive(Debug)]
pub(crate) struct RequestConnector<C = ReqwestConnector> {
    inner: C,
    /// The bucket or container (for HTTPS, the host): requests naming neither fetch credentials and aren't counted.
    bucket: String,
    requests: Arc<Requests>,
}

impl RequestConnector {
    pub(crate) fn new(bucket: &str, requests: Arc<Requests>) -> Self {
        Self { inner: ReqwestConnector::default(), bucket: bucket.to_string(), requests }
    }
}

impl<C: HttpConnector> HttpConnector for RequestConnector<C> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Counted {
            inner: self.inner.connect(options)?,
            bucket: self.bucket.clone(),
            requests: self.requests.clone(),
        }))
    }
}

#[derive(Debug)]
struct Counted {
    inner: HttpClient,
    bucket: String,
    requests: Arc<Requests>,
}

impl Counted {
    /// Whether `request` is for the bucket, named in the host or the path.
    fn counts(&self, request: &HttpRequest) -> bool {
        let uri = request.uri();
        uri.host().is_some_and(|h| h.contains(&self.bucket)) || uri.path().split('/').any(|p| p == self.bucket)
    }
}

#[async_trait]
impl HttpService for Counted {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if !self.counts(&request) {
            return self.inner.execute(request).await;
        }
        let kind = RequestKind::of(&request);
        let Requests { counters, limit } = self.requests.as_ref();
        let add = |counter: &AtomicU64, n: u64| counter.fetch_add(n, Ordering::Relaxed);
        add(counters.of(kind), 1);
        if kind == RequestKind::Put {
            add(&counters.bytes_written, request.body().content_length() as u64);
        }
        let sent = limit.acquire().await;
        let response = self.inner.execute(request).await?;
        if matches!(response.status().as_u16(), 429 | 503) {
            add(&counters.throttled, 1);
            limit.throttled(sent);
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
    use std::sync::Mutex;

    use futures::TryStreamExt;
    use object_store::aws::AmazonS3Builder;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    use super::*;

    type Answer = dyn Fn(&HttpRequest) -> HttpResponse + Send + Sync;

    /// An HTTP server in memory: `answer` says what each request gets.
    #[derive(Clone)]
    pub(crate) struct FakeServer {
        answer: Arc<Answer>,
        seen: Arc<Mutex<Vec<String>>>,
    }

    impl FakeServer {
        pub(crate) fn new(answer: impl Fn(&HttpRequest) -> HttpResponse + Send + Sync + 'static) -> Self {
            Self { answer: Arc::new(answer), seen: Arc::default() }
        }
    }

    impl fmt::Debug for FakeServer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("FakeServer")
        }
    }

    impl HttpConnector for FakeServer {
        fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
            Ok(HttpClient::new(self.clone()))
        }
    }

    #[async_trait]
    impl HttpService for FakeServer {
        async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.seen.lock().unwrap().push(format!("{} {}", request.method(), request.uri()));
            Ok((self.answer)(&request))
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
        const LISTING: &str = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
        let throttle = std::sync::atomic::AtomicBool::new(true);
        let server = FakeServer::new(move |r| match RequestKind::of(r) {
            RequestKind::Get if throttle.swap(false, Ordering::Relaxed) => respond(503, "SlowDown"),
            RequestKind::List => respond(200, LISTING),
            RequestKind::Get => respond(200, "12345"),
            RequestKind::Delete => respond(200, "<DeleteResult></DeleteResult>"),
            _ => respond(200, ""),
        });
        let requests = Arc::new(Requests::default());
        let connector = RequestConnector { inner: server.clone(), bucket: "bench".into(), requests: requests.clone() };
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
}
