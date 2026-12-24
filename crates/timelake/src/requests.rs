//! Counting the requests an object store gets (spec 21), and limiting their rate (spec 22). Both happen where
//! `object_store` sends HTTP requests, so they cover listings, retries, and each part of a multipart upload.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use percent_encoding::percent_decode_str;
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
            // S3 and GCS list with `list-type`, Azure with `comp=list`, and HTTP servers with WebDAV's method.
            "PROPFIND" => Self::List,
            "GET" if has("list-type") || query.split('&').any(|p| p == "comp=list") => Self::List,
            "GET" => Self::Get,
            // S3 deletes many objects with one `POST ?delete`, Azure with a batch.
            "POST" if has("delete") || query.split('&').any(|p| p == "comp=batch") => Self::Delete,
            _ => Self::Put,
        }
    }
}

/// Makes a store's HTTP clients count their requests and keep to its rate.
#[derive(Debug)]
pub(crate) struct RequestConnector<C = ReqwestConnector> {
    inner: C,
    /// The bucket or container (for HTTPS, the host): requests that don't name it fetch credentials, and aren't
    /// counted.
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
    /// Whether `request` is for the bucket: the start of the host names it, or a segment of the path does, which GCS
    /// requests percent-encode down to a hyphen. S3 Express One Zone's `GET ?session` names it to get credentials.
    fn counts(&self, request: &HttpRequest) -> bool {
        let uri = request.uri();
        if uri.query() == Some("session") {
            return false;
        }
        let host = uri.host().and_then(|host| host.strip_prefix(self.bucket.as_str()));
        host.is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
            || uri.path().split('/').any(|segment| percent_decode_str(segment).eq(self.bucket.bytes()))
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
    use object_store::azure::MicrosoftAzureBuilder;
    use object_store::gcp::GoogleCloudStorageBuilder;
    use object_store::http::HttpBuilder;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    use super::*;

    const LISTING: &str = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";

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

    /// A server that gives any credential provider a token, and any object as `12345`.
    fn server_with_credentials() -> FakeServer {
        const TOKEN: &str = r#"{"access_token": "t", "token_type": "Bearer", "expires_in": 3600,
            "expires_on": "4102444800", "AccessKeyId": "k", "SecretAccessKey": "s", "Token": "t",
            "Expiration": "2100-01-01T00:00:00Z"}"#;
        FakeServer::new(|r| match r.uri().path() {
            "/latest/api/token" => respond(200, "session"),
            "/latest/meta-data/iam/security-credentials/" => respond(200, "role"),
            path if path.ends_with("/token") || path.ends_with("/role") => respond(200, TOKEN),
            _ if RequestKind::of(r) == RequestKind::List => respond(200, LISTING),
            _ => respond(200, "12345"),
        })
    }

    /// Requests for objects are counted on every store, with names of the characters they percent-encode; those for
    /// credentials aren't.
    #[tokio::test]
    async fn requests_are_counted_on_every_store() {
        let gcs_user = tempfile::NamedTempFile::new().unwrap();
        let secret = r#"{"type": "authorized_user", "client_id": "c", "client_secret": "s", "refresh_token": "r"}"#;
        std::fs::write(gcs_user.path(), secret).unwrap();
        let (server, requests) = (server_with_credentials(), Arc::new(Requests::default()));
        let connector = |bucket: &str| RequestConnector {
            inner: server.clone(),
            bucket: bucket.into(),
            requests: requests.clone(),
        };
        let s3 = AmazonS3Builder::new().with_bucket_name("my-bucket").with_region("us-east-2");
        let gcs = GoogleCloudStorageBuilder::new()
            .with_bucket_name("my-bucket_1")
            .with_application_credentials(gcs_user.path().to_str().unwrap());
        let azure = MicrosoftAzureBuilder::new().with_account("account").with_container_name("my-container");
        let http = HttpBuilder::new().with_url("https://my-host.example.com");
        let stores: [(&str, usize, Box<dyn ObjectStore>); 5] = [
            ("S3", 3, Box::new(s3.clone().with_http_connector(connector("my-bucket")).build().unwrap())),
            (
                "S3 by path",
                3,
                Box::new(
                    s3.with_endpoint("https://localhost:9000")
                        .with_http_connector(connector("my-bucket"))
                        .build()
                        .unwrap(),
                ),
            ),
            ("GCS", 1, Box::new(gcs.with_http_connector(connector("my-bucket_1")).build().unwrap())),
            ("Azure", 1, Box::new(azure.with_http_connector(connector("my-container")).build().unwrap())),
            ("HTTPS", 0, Box::new(http.with_http_connector(connector("my-host.example.com")).build().unwrap())),
        ];
        for (name, credentials, store) in stores {
            let before = requests.stats();
            server.seen.lock().unwrap().clear();
            assert_eq!(
                store.get(&Path::from("a/b c.parquet")).await.unwrap().bytes().await.unwrap(),
                "12345",
                "{name}"
            );
            // The listing is S3's, so not every store can read it.
            let _ = store.list(None).try_collect::<Vec<_>>().await;
            let counted = requests.stats().since(&before);
            assert_eq!(counted, RequestStats { get: 1, list: 1, bytes_read: 5, ..RequestStats::default() }, "{name}");
            let seen = server.seen.lock().unwrap();
            assert_eq!(seen.len(), 2 + credentials, "{name}: {seen:?}");
        }
    }

    /// A bucket whose name is part of another host's isn't mistaken for it.
    #[test]
    fn a_bucket_is_named_whole() {
        let counts = |bucket: &str, uri: &str| {
            let inner = FakeServer::new(|_| respond(200, "")).connect(&ClientOptions::new()).unwrap();
            let mut request = HttpRequest::new(bytes::Bytes::new().into());
            *request.uri_mut() = uri.parse().unwrap();
            Counted { inner, bucket: bucket.into(), requests: Arc::default() }.counts(&request)
        };
        assert!(counts("aws", "https://aws.s3.us-east-2.amazonaws.com/a"));
        assert!(!counts("aws", "https://sts.us-east-2.amazonaws.com/?Action=AssumeRoleWithWebIdentity"));
        assert!(counts("log", "http://127.0.0.1:10000/account/log/a"));
        assert!(!counts("log", "https://login.microsoftonline.com/tenant/oauth2/v2.0/token"));
        assert!(!counts("log", "https://log.s3express-use2-az1.us-east-2.amazonaws.com/?session"));
    }
}
