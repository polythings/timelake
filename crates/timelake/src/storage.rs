//! Object storage access. One `object_store` client serves everything: Iceberg metadata (through an
//! adapter that implements iceberg-rust's `Storage` trait), Parquet data written by Timelake, and
//! DataFusion scans. Any `object_store` backend works: S3 and S3-compatible stores (R2, `RustFS`,
//! `MinIO`), GCS, Azure, and local disk.

use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::{BoxFuture, ready};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, StorageConfig, StorageFactory,
};
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::buffered::BufWriter;
use object_store::client::HttpConnector;
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::http::HttpBuilder;
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, PutResult,
    RetryConfig, UpdateVersion,
};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use url::Url;

pub use crate::block_cache::CacheStats;
use crate::block_cache::{CacheConfig, Cached, CachedStore};
use crate::connector::Connector;
use crate::contract::parse_duration;
use crate::error::{Error, Result};
use crate::rate_limit::RequestRate;
pub use crate::requests::RequestStats;
use crate::requests::{RequestConnector, Requests};

/// A store rooted at one URL authority (`s3://bucket`, `file://`, ...). Paths handed to Timelake and
/// written into Iceberg metadata are absolute URIs; [`Storage::path`] maps them to store paths.
#[derive(Clone, Debug)]
pub struct Storage {
    store: Arc<dyn ObjectStore>,
    /// The same store for requests that mustn't be repeated. `None` if `store` repeats none.
    once: Option<Once>,
    /// `scheme://authority` with no trailing slash, e.g. `s3://bucket` or `file://`.
    base: String,
    /// `base` with a trailing slash, as DataFusion registers object stores.
    url: Url,
    listable: bool,
    /// Lists by key prefix (S3, GCS, Azure).
    lister: Option<Lister>,
    /// What the prefixes sent to `lister` are.
    list_prefix: ListPrefix,
    /// Where the files are, if they are on the local disk.
    disk: Option<Arc<LocalFileSystem>>,
    check: FreshnessCheck,
    /// Connections opened ahead of a cold table load (P3); 0 for local stores.
    warm_connections: usize,
    /// How a cold table load finds the newest version.
    version_lookup: VersionLookup,
    /// The time between two writes of the same object.
    overwrite_interval: Duration,
    /// The block cache under `store`, if on.
    cache: Option<Arc<CachedStore>>,
    /// The requests sent to the store.
    requests: Arc<Requests>,
    /// How much table metadata a lake on this store keeps in memory.
    metadata_cache_bytes: u64,
    /// How the commits of a lake on this store wait for each other.
    commit_queue: CommitQueue,
    /// Whether a commit returns before its version hint and head are written.
    background_writes: bool,
    /// About how many rows one step of a refresh reads, `None` for all at once.
    refresh_rows: Option<u64>,
    /// How many bytes of memory the queries of a refresh may take.
    refresh_memory: Option<u64>,
    /// Whether writers ask a catalog to wait, and a catalog does.
    commit_requests: bool,
    /// Whether conditional writes need no test: one passed, the option is `off`, or the files are on the local disk.
    /// Clones share it.
    conditional_writes_trusted: Arc<AtomicBool>,
    /// Bytes a file's upload buffers before it becomes a multipart upload.
    upload_buffer: usize,
}

/// What a file's upload buffers before it becomes a multipart upload: `object_store`'s default.
const UPLOAD_BUFFER: usize = 10 << 20;

/// A client that sends each request once. Others send one again that a server error or a timeout
/// answered, though the store may have carried it out: a second DELETE then removes what another
/// writer has put there since, and a second put-if-absent is refused by what the first one wrote. It
/// is made when it is first needed, and uses the other's connections.
#[derive(Clone)]
struct Once {
    client: Arc<OnceLock<Arc<dyn ObjectStore>>>,
    open: Arc<dyn Fn() -> object_store::Result<Arc<dyn ObjectStore>> + Send + Sync>,
}

impl Once {
    fn new(open: impl Fn() -> object_store::Result<Arc<dyn ObjectStore>> + Send + Sync + 'static) -> Self {
        Self { client: Arc::default(), open: Arc::new(open) }
    }

    fn client(&self) -> Result<Arc<dyn ObjectStore>> {
        if let Some(client) = self.client.get() {
            return Ok(client.clone());
        }
        let client = (self.open)()?;
        Ok(self.client.get_or_init(|| client).clone())
    }
}

impl std::fmt::Debug for Once {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Once")
    }
}

/// The settings of a client that repeats no request.
fn no_retries() -> RetryConfig {
    RetryConfig { max_retries: 0, ..RetryConfig::default() }
}

/// A store's listing by key prefix.
#[derive(Clone)]
struct Lister(Arc<dyn PaginatedListStore>);

impl std::fmt::Debug for Lister {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Lister")
    }
}

/// An object's `ETag`, if the store gives one: the same as long as the object isn't written again.
/// One store writes it in more than one way (Azure quotes it in a header and not in a listing, a
/// proxy may mark it weak), so it is kept without quotes and mark. A different `ETag` is a reason
/// to look at the object, not proof that it is another one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ETag(Option<String>);

impl ETag {
    fn new(raw: Option<String>) -> Self {
        Self(raw.map(|tag| tag.trim_start_matches("W/").trim_matches('"').to_string()))
    }

    /// Whether both are known and the same.
    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.0.is_some() && self == other
    }

    pub(crate) fn is_known(&self) -> bool {
        self.0.is_some()
    }
}

/// An object in a listing.
#[derive(Clone, Debug)]
pub(crate) struct Listed {
    pub uri: String,
    /// Its size in bytes.
    pub size: u64,
    pub e_tag: ETag,
    /// When it was written, by the store's clock.
    pub last_modified: DateTime<Utc>,
}

/// Storage option choosing how the commits that a lake makes to the same table at the same time wait for each other
/// (spec 2):
///
/// - `on` (the default): in a queue, and the appends that wait there one behind the other go into one commit.
/// - `one-by-one`: in a queue, and each is a commit of its own.
/// - `off`: they don't. They race as those of several processes do: one is committed, and the others try again.
pub const COMMIT_QUEUE_OPTION: &str = "timelake_commit_queue";

/// The values of [`COMMIT_QUEUE_OPTION`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum CommitQueue {
    #[default]
    On,
    OneByOne,
    Off,
}

/// Storage option choosing whether a commit leaves the version hint and the table's head to the background (spec 2):
/// `on` (the default) or `off`. With `off`, it returns after they are written, for hosts that stop a process as soon as
/// it has answered, as AWS Lambda does.
pub const BACKGROUND_WRITES_OPTION: &str = "timelake_background_writes";

/// Storage option choosing whether a writer that lost a version of a table to a REST catalog asks it to wait (spec 2),
/// and whether a catalog does so: `on` (the default) or `off`.
pub const COMMIT_REQUESTS_OPTION: &str = "timelake_commit_requests";

/// Storage option: about how many rows of the raw table one step of a rollup's refresh reads (default 50,000,000),
/// one bucket at least (spec 27). Each step is a commit, and a refresh that was stopped goes on after the last one. Fewer
/// rows save more often, with more commits and files. With `0`, a refresh is one commit.
pub const REFRESH_ROWS_OPTION: &str = "timelake_refresh_rows";

/// Storage option: how many bytes of memory the queries of one refresh may take (default `0`: no limit). Each
/// reads less time to fit, and what still doesn't is written to the disk. `REFRESH ROLLUP` in a session with a `memory-limit`
/// goes by that.
pub const REFRESH_MEMORY_BYTES_OPTION: &str = "timelake_refresh_memory_bytes";

/// Storage option mapping a warehouse URL onto a local directory (see [`Storage::open`]).
pub const LOCAL_ROOT_OPTION: &str = "timelake_local_root";

/// Storage option choosing how a reader checks whether a newer table version exists:
/// `head` or `list` (see [`Storage::open`]).
pub const FRESHNESS_CHECK_OPTION: &str = "timelake_freshness_check";

/// Storage option choosing how a table's first load in a process finds the newest version:
/// `list` (the default on stores that list by prefix: one LIST of `metadata/v`, sent together with
/// the head GET, so a current head is confirmed in the same round trip) or `hint` (GET the version
/// hint with the head, then check for the next version: no LIST, one more round trip).
pub const VERSION_LOOKUP_OPTION: &str = "timelake_version_lookup";

/// Storage option choosing the prefix of a LIST of a table's versions: `name` (`metadata/v`, the default on S3, GCS, and
/// Azure) or `directory` (`metadata/`: every file there is listed, in one request per 1,000, and those of other names
/// are left out afterwards). S3 directory buckets (S3 Express One Zone) refuse a prefix that ends within a name, so
/// `directory` is the default for them. With it, [`FRESHNESS_CHECK_OPTION`] can't be `list`.
pub const LIST_PREFIX_OPTION: &str = "timelake_list_prefix";

/// Storage option setting how many connections a cold table load opens ahead of the data reads,
/// with small HEAD requests (P3). Off by default: measured on S3 and Tigris it saved at most
/// about 20 ms on cold scans and nothing on point queries.
pub const WARM_CONNECTIONS_OPTION: &str = "timelake_warm_connections";

/// Storage option: how many reads of data a lake may have open at the same time (default 64; 0: no limit): requests for a
/// range of a data file, footers included, until the last byte is there. Reads of metadata and writes aren't held back.
///
/// Each open read has a connection of its own, and a new one looks up the store's name. A network interface on AWS may
/// send 1,024 packets a second to the resolver. A query with some hundred new connections went past that, lost packets,
/// and waited five seconds for its second try (spec 22).
pub const OPEN_READS_OPTION: &str = "timelake_open_reads";

/// Storage option limiting how many requests a second go to the store (spec 22): `adaptive` (the default), `off`, or a
/// number. `adaptive` sets no limit until the store answers a request with 429 or 503, which ask for fewer: then half
/// the rate they went at, raised by 5% of that rate each second without another such answer, and lifted at twice that
/// rate. A number is a cap that always holds, lowered and raised in the same way. Requests for a table's metadata go
/// before those for its data. With `off`, each throttled request is only retried after a delay.
pub const REQUEST_RATE_OPTION: &str = "timelake_request_rate";

/// Storage option setting how long to wait between two writes of the same object, for the two that every commit
/// overwrites, a table's version hint and its head: a duration such as `1s`. A newer state replaces one that waits.
/// Cloudflare R2 and Google Cloud Storage take about one write a second to the same object, and answer more with 429,
/// so it is `1s` for them (R2 by its endpoint), and `0s` for others.
pub const OVERWRITE_INTERVAL_OPTION: &str = "timelake_overwrite_interval";

/// Storage option choosing the block cache (spec 22): `off`, `memory` (the default for object
/// stores and HTTPS) or `disk` (memory and a directory shared by every process on the machine).
pub const CACHE_OPTION: &str = "timelake_cache";
/// Storage option: the disk cache's directory (default: `timelake` in the OS cache directory).
pub const CACHE_DIR_OPTION: &str = "timelake_cache_dir";
/// Storage option: the memory cache's budget in bytes (default 256 MiB).
pub const CACHE_MEMORY_BYTES_OPTION: &str = "timelake_cache_memory_bytes";
/// Storage option: the disk cache's budget in bytes (default 4 GiB).
pub const CACHE_DISK_BYTES_OPTION: &str = "timelake_cache_disk_bytes";
/// Storage option: the cache's block size in bytes (default 1 MiB, at least 4 KiB).
pub const CACHE_BLOCK_BYTES_OPTION: &str = "timelake_cache_block_bytes";
/// Storage option: the cache's largest GET in bytes; longer runs of missing blocks are split into
/// parts fetched at once (default 1 MiB; 0: no limit).
pub const CACHE_REQUEST_BYTES_OPTION: &str = "timelake_cache_request_bytes";

/// Storage option: the most memory, in bytes, that a lake keeps of its tables' metadata files (manifest lists,
/// manifests, last-value indexes, and Parquet footers), about as they take it; the least recently used are dropped
/// first (default 256 MiB; 0: none are kept). It doesn't cover the newest version of each table a lake loaded (its
/// metadata, and its list of data files with their column statistics), which is kept whatever the budget.
pub const METADATA_CACHE_BYTES_OPTION: &str = "timelake_metadata_cache_bytes";

/// Storage option: `on` (the default) makes the first table created through a [`Storage`] or its clones test whether
/// the store refuses to overwrite an object that a conditional write says must be absent: it writes an object of its
/// own twice and deletes it. `off` trusts the store. Commits rest on that refusal: without it, two writers can commit
/// the same version and one loses its rows.
pub const CONDITIONAL_WRITE_CHECK_OPTION: &str = "timelake_conditional_write_check";

const DEFAULT_OPEN_READS: usize = 64;
const DEFAULT_REFRESH_ROWS: u64 = 50_000_000;
const DEFAULT_CACHE_MEMORY_BYTES: u64 = 256 << 20;
const DEFAULT_CACHE_DISK_BYTES: u64 = 4 << 30;
const DEFAULT_CACHE_BLOCK_BYTES: u64 = 1 << 20;
const MIN_CACHE_BLOCK_BYTES: u64 = 4 << 10;
const DEFAULT_CACHE_REQUEST_BYTES: u64 = 1 << 20;
const DEFAULT_METADATA_CACHE_BYTES: u64 = 256 << 20;

/// How [`Storage::check_exists`] asks whether an object exists. A HEAD request is the cheapest
/// on most stores; on some (Tigris) a HEAD of a missing key is slow while a LIST of its exact
/// name is fast (spec 44).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FreshnessCheck {
    Head,
    List,
}

impl FromStr for FreshnessCheck {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "head" => Ok(Self::Head),
            "list" => Ok(Self::List),
            _ => Err(Error::config(format!("{FRESHNESS_CHECK_OPTION} must be head or list, got {s:?}"))),
        }
    }
}

/// How a table's first load in a process finds the newest version (see [`VERSION_LOOKUP_OPTION`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VersionLookup {
    /// LIST the metadata files, together with the head GET.
    List,
    /// GET the version hint with the head, then check for the next version.
    Hint,
}

impl FromStr for VersionLookup {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "list" => Ok(Self::List),
            "hint" => Ok(Self::Hint),
            _ => Err(Error::config(format!("{VERSION_LOOKUP_OPTION} must be list or hint, got {s:?}"))),
        }
    }
}

/// What the prefix of a listing is (see [`LIST_PREFIX_OPTION`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ListPrefix {
    /// What the names of the files start with.
    Name,
    /// The directory they are in.
    Directory,
}

impl FromStr for ListPrefix {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "name" => Ok(Self::Name),
            "directory" => Ok(Self::Directory),
            _ => Err(Error::config(format!("{LIST_PREFIX_OPTION} must be name or directory, got {s:?}"))),
        }
    }
}

/// What a store that lists by key prefix is like, for the defaults of the options.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Listings {
    Usual,
    /// A LIST of an exact name is faster than a HEAD of a missing key (Tigris).
    Fast,
    /// Only whole directories can be listed (S3 directory buckets).
    Directories,
}

impl Listings {
    /// Of an S3 bucket behind `endpoint` (`None`: AWS's).
    fn of(bucket: &str, endpoint: Option<&str>) -> Self {
        // AWS keeps these endings for directory buckets, and for access points for them.
        if bucket.ends_with("--x-s3") || bucket.ends_with("--xa-s3") {
            Self::Directories
        } else if endpoint.is_some_and(|e| ["tigris", "storage.dev"].iter().any(|t| e.contains(t))) {
            Self::Fast
        } else {
            Self::Usual
        }
    }
}

/// The block cache (see [`CACHE_OPTION`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CacheMode {
    Off,
    Memory,
    /// Memory and a directory shared by every process on the machine.
    Disk,
}

impl FromStr for CacheMode {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(Self::Off),
            "memory" => Ok(Self::Memory),
            "disk" => Ok(Self::Disk),
            _ => Err(Error::config(format!("{CACHE_OPTION} must be off, memory or disk, got {s:?}"))),
        }
    }
}

/// Removes option `key` from `options` and parses it.
fn take_option<T: FromStr<Err = Error>>(options: &mut HashMap<String, String>, key: &str) -> Result<Option<T>> {
    options.remove(key).map(|v| v.parse()).transpose()
}

/// Removes option `key`, which is `on` or `off`, from `options`.
fn take_switch(options: &mut HashMap<String, String>, key: &str) -> Result<Option<bool>> {
    let read = |value: String| match value.trim().to_ascii_lowercase().as_str() {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err(Error::config(format!("{key} must be on or off, got {value:?}"))),
    };
    options.remove(key).map(read).transpose()
}

/// Removes [`COMMIT_QUEUE_OPTION`] from `options`.
fn take_commit_queue(options: &mut HashMap<String, String>) -> Result<CommitQueue> {
    let Some(value) = options.remove(COMMIT_QUEUE_OPTION) else { return Ok(CommitQueue::default()) };
    match value.trim().to_ascii_lowercase().as_str() {
        "on" => Ok(CommitQueue::On),
        "one-by-one" => Ok(CommitQueue::OneByOne),
        "off" => Ok(CommitQueue::Off),
        _ => Err(Error::config(format!("{COMMIT_QUEUE_OPTION} must be on, one-by-one, or off, got {value:?}"))),
    }
}

/// Removes option `key`, a number of bytes, from `options`.
fn take_bytes(options: &mut HashMap<String, String>, key: &str, default: u64) -> Result<u64> {
    take_number(options, key, "bytes", default)
}

/// Removes option `key`, a number of `what`, from `options`.
fn take_number(options: &mut HashMap<String, String>, key: &str, what: &str, default: u64) -> Result<u64> {
    options.remove(key).map_or(Ok(default), |v| {
        v.trim().parse().map_err(|_| Error::config(format!("{key} must be a number of {what}, got {v:?}")))
    })
}

/// An object store as [`Storage::open`] builds it for a URL.
struct Backend {
    store: Arc<dyn ObjectStore>,
    /// The same store, without retries.
    once: Option<Once>,
    /// Its listing by key prefix.
    lister: Option<(Arc<dyn PaginatedListStore>, Listings)>,
    /// The endpoint requests go to, where the store has one besides its URL.
    endpoint: Option<String>,
    /// The requests the store sends (none for local files and memory), and the limit on their rate.
    requests: Arc<Requests>,
}

impl Backend {
    /// The store for `url` (`base` is its `scheme://authority`), configured by `options`, sending its requests with
    /// `http`.
    fn open(
        url: &Url,
        base: &str,
        options: &HashMap<String, String>,
        http: impl HttpConnector,
        requests: Arc<Requests>,
    ) -> Result<Self> {
        let bucket = url.host_str().unwrap_or_default();
        let counting = RequestConnector::new(http, requests.clone());
        let plain = |store: Arc<dyn ObjectStore>| Self {
            store,
            once: None,
            lister: None,
            endpoint: None,
            requests: requests.clone(),
        };
        match url.scheme() {
            "file" => Ok(plain(Arc::new(LocalFileSystem::new()))),
            // Plain HTTPS (public buckets, Vercel Blob, CDNs): read-only, and it cannot list,
            // so table discovery uses the warehouse's `timelake-tables.json` index.
            "https" => Ok(plain(Arc::new(HttpBuilder::new().with_url(base).with_http_connector(counting).build()?))),
            "http" => {
                let client = object_store::ClientOptions::new().with_allow_http(true);
                let http = HttpBuilder::new().with_url(base).with_client_options(client);
                Ok(plain(Arc::new(http.with_http_connector(counting).build()?)))
            }
            "memory" => Ok(plain(Arc::new(InMemory::new()))),
            "s3" | "s3a" => Self::s3(bucket, options, counting, requests.clone()),
            "gs" => {
                let b = GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket);
                let b = configured(b, options, "GCS", |b, k: GoogleConfigKey, v| b.with_config(k, v))?;
                let gcs = Arc::new(b.clone().with_http_connector(counting.clone()).build()?);
                let b = b.with_credentials(gcs.credentials().clone()).with_retry(no_retries());
                let once = move || Ok(Arc::new(b.clone().with_http_connector(counting.connected()).build()?) as _);
                let once = Some(Once::new(once));
                Ok(Self { store: gcs.clone(), once, lister: Some((gcs, Listings::Usual)), endpoint: None, requests })
            }
            "az" | "abfs" | "abfss" => {
                let b = MicrosoftAzureBuilder::from_env().with_url(url.as_str());
                let b = configured(b, options, "Azure", |b, k: AzureConfigKey, v| b.with_config(k, v))?;
                let azure = Arc::new(b.clone().with_http_connector(counting.clone()).build()?);
                let b = b.with_credentials(azure.credentials().clone()).with_retry(no_retries());
                let once = move || Ok(Arc::new(b.clone().with_http_connector(counting.connected()).build()?) as _);
                let once = Some(Once::new(once));
                Ok(Self {
                    store: azure.clone(),
                    once,
                    lister: Some((azure, Listings::Usual)),
                    endpoint: None,
                    requests,
                })
            }
            other => Err(Error::config(format!("unsupported storage scheme {other:?}"))),
        }
    }

    fn s3(
        bucket: &str,
        options: &HashMap<String, String>,
        http: RequestConnector<impl HttpConnector>,
        requests: Arc<Requests>,
    ) -> Result<Self> {
        let b = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            // Atomic commits rely on put-if-absent (`If-None-Match: *`), supported by AWS S3 since
            // 2024 and by most S3-compatible stores.
            .with_conditional_put(S3ConditionalPut::ETagMatch);
        let b = configured(b, options, "S3", |b, k: AmazonS3ConfigKey, v| b.with_config(k, v))?;
        // The endpoint requests go to: object_store prefers the S3-specific one
        // (`AWS_ENDPOINT_URL_S3`, which Fly.io and the Tigris CLI set) over the generic one.
        let endpoint = b
            .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
            .or_else(|| b.get_config_value(&AmazonS3ConfigKey::Endpoint))
            .filter(|e| !e.is_empty());
        let bucket = b.get_config_value(&AmazonS3ConfigKey::Bucket).unwrap_or_default();
        let listings = Listings::of(&bucket, endpoint.as_deref());
        let s3 = Arc::new(b.clone().with_http_connector(http.clone()).build()?);
        let b = b.with_credentials(s3.credentials().clone()).with_retry(no_retries());
        let once = Some(Once::new(move || Ok(Arc::new(b.clone().with_http_connector(http.connected()).build()?))));
        Ok(Self { store: s3.clone(), once, lister: Some((s3, listings)), endpoint, requests })
    }
}

/// What the URLs of all objects in the store of `url` start with.
pub(crate) fn base_of(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match (url.scheme(), url.username()) {
        // Keep the port for HTTP origins (e.g. http://127.0.0.1:4000).
        ("http" | "https", _) => url.origin().ascii_serialization(),
        // `abfss://container@account.dfs.core.windows.net/…`
        (scheme @ ("az" | "abfs" | "abfss"), container) if !container.is_empty() => {
            format!("{scheme}://{container}@{host}")
        }
        (scheme, _) => format!("{scheme}://{host}"),
    }
}

/// `builder` with each of `options` set as one of the `backend`'s config keys `K`.
fn configured<B, K: FromStr>(
    builder: B,
    options: &HashMap<String, String>,
    backend: &str,
    set: impl Fn(B, K, &str) -> B,
) -> Result<B> {
    options.iter().try_fold(builder, |b, (k, v)| {
        let key = K::from_str(k).map_err(|_| Error::config(format!("unknown {backend} option {k:?}")))?;
        Ok(set(b, key, v))
    })
}

/// Held by [`Storage::compare_and_write`]: the lakes of a process can be open on the same files.
static COMPARING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// What [`Storage::write_versioned`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VersionedWrite {
    /// The object is there, at this version. It has none on stores without `ETag`s.
    Written(UpdateVersion),
    /// The object changed (or appeared) since it was read: read it again.
    Changed,
}

impl VersionedWrite {
    fn written(put: PutResult) -> Self {
        Self::Written(UpdateVersion { e_tag: put.e_tag, version: put.version })
    }
}

impl Storage {
    /// Opens the store for `url`. `options` are backend config keys (e.g. `aws_endpoint`,
    /// `aws_access_key_id`, `google_service_account`); for S3, GCS and Azure the usual environment
    /// variables are read as well.
    ///
    /// `timelake_local_root=<dir>` maps the URL onto a local directory: objects are written under
    /// `<dir>` while every path recorded in metadata keeps the URL. That builds a warehouse on disk
    /// that is ready to upload to its final location, e.g. a public Vercel Blob or CDN URL that is
    /// then read over HTTPS.
    ///
    /// `timelake_freshness_check=head|list` sets how readers check for a newer table version: a
    /// HEAD request (the default) or a LIST of the exact name (the default on Tigris, where a HEAD
    /// of a missing key is slow). `list` needs S3, GCS or Azure.
    ///
    /// `timelake_list_prefix=name|directory` sets what a listing of a table's versions asks for (see
    /// [`LIST_PREFIX_OPTION`]).
    ///
    /// `timelake_conditional_write_check=off` skips the test of the store's conditional writes (see
    /// [`CONDITIONAL_WRITE_CHECK_OPTION`]).
    pub fn open(url: &Url, mut options: HashMap<String, String>) -> Result<Self> {
        let metadata_cache_bytes = take_bytes(&mut options, METADATA_CACHE_BYTES_OPTION, DEFAULT_METADATA_CACHE_BYTES)?;
        let commit_queue = take_commit_queue(&mut options)?;
        let background_writes = take_switch(&mut options, BACKGROUND_WRITES_OPTION)?.unwrap_or(true);
        let refresh_rows = take_number(&mut options, REFRESH_ROWS_OPTION, "rows", DEFAULT_REFRESH_ROWS)?;
        let refresh_memory = take_bytes(&mut options, REFRESH_MEMORY_BYTES_OPTION, 0)?;
        let commit_requests = take_switch(&mut options, COMMIT_REQUESTS_OPTION)?.unwrap_or(true);
        let store = Self::open_store(url, options, Connector)?;
        Ok(Self {
            metadata_cache_bytes,
            commit_queue,
            background_writes,
            refresh_rows: Some(refresh_rows).filter(|rows| *rows > 0),
            refresh_memory: Some(refresh_memory).filter(|bytes| *bytes > 0),
            commit_requests,
            ..store
        })
    }

    pub(crate) fn open_store(
        url: &Url,
        mut options: HashMap<String, String>,
        http: impl HttpConnector,
    ) -> Result<Self> {
        let local_root = options.remove(LOCAL_ROOT_OPTION);
        let conditional_writes = take_switch(&mut options, CONDITIONAL_WRITE_CHECK_OPTION)?;
        let read = ReadOptions::take(&mut options)?;
        let cache = cache_config(&mut options, url.scheme())?;
        let (scheme, base) = (url.scheme(), base_of(url));
        if let Some(dir) = local_root {
            std::fs::create_dir_all(&dir)?;
            let disk = Arc::new(LocalFileSystem::new_with_prefix(&dir)?);
            let storage = Self { disk: Some(disk.clone()), ..Self::new(disk, base, true)? };
            storage.trust_conditional_writes();
            return Ok(storage);
        }
        let Backend { store, once, lister, endpoint, requests } =
            Backend::open(url, &base, &options, http, Arc::new(Requests::new(read.request_rate, read.open_reads)))?;
        let listable = !matches!(scheme, "http" | "https");
        let endpoint = endpoint.or_else(|| options.get("endpoint").cloned());
        let (store, cached) = with_cache(store, &base, endpoint.as_deref(), cache);
        let mut storage = Self::new(store, base, listable)?;
        storage.cache = cached;
        storage.once = once;
        storage.requests = requests;
        let (lister, listings) = lister.map(|(lister, listings)| (Lister(lister), listings)).unzip();
        storage.list_prefix = read.list_prefix(listings)?;
        storage.check = read.freshness_check(listings, storage.list_prefix)?;
        storage.version_lookup = read.version_lookup;
        storage.overwrite_interval = read.overwrite_interval(scheme, endpoint.as_deref());
        storage.lister = lister;
        storage.disk = (scheme == "file").then(|| Arc::new(LocalFileSystem::new()));
        if conditional_writes == Some(false) || !storage.is_remote() {
            storage.trust_conditional_writes();
        }
        if scheme != "file" && scheme != "memory" {
            storage.warm_connections = read.warm_connections;
        }
        Ok(storage)
    }

    pub(crate) fn new(store: Arc<dyn ObjectStore>, base: String, listable: bool) -> Result<Self> {
        let url = Url::parse(&format!("{base}/")).map_err(|e| Error::config(format!("bad store URL {base}: {e}")))?;
        Ok(Self {
            store,
            once: None,
            base,
            url,
            listable,
            lister: None,
            list_prefix: ListPrefix::Name,
            disk: None,
            check: FreshnessCheck::Head,
            warm_connections: 0,
            version_lookup: VersionLookup::List,
            overwrite_interval: Duration::ZERO,
            cache: None,
            requests: Arc::default(),
            metadata_cache_bytes: DEFAULT_METADATA_CACHE_BYTES,
            commit_queue: CommitQueue::default(),
            background_writes: true,
            refresh_rows: Some(DEFAULT_REFRESH_ROWS),
            refresh_memory: None,
            commit_requests: true,
            conditional_writes_trusted: Arc::default(),
            upload_buffer: UPLOAD_BUFFER,
        })
    }

    /// What the block cache did since the store was opened (`None` with the cache off).
    pub fn cache_stats(&self) -> Option<CacheStats> {
        self.cache.as_ref().map(|c| c.stats())
    }

    /// How long to wait between two writes of the same object (see [`OVERWRITE_INTERVAL_OPTION`]).
    pub(crate) fn overwrite_interval(&self) -> Duration {
        self.overwrite_interval
    }

    /// How much table metadata a lake on this store keeps (see [`METADATA_CACHE_BYTES_OPTION`]).
    pub(crate) fn metadata_cache_bytes(&self) -> u64 {
        self.metadata_cache_bytes
    }

    /// How the commits of a lake on this store wait for each other (see [`COMMIT_QUEUE_OPTION`]).
    pub(crate) fn commit_queue(&self) -> CommitQueue {
        self.commit_queue
    }

    /// Whether a commit returns before its version hint and head are written (see [`BACKGROUND_WRITES_OPTION`]).
    pub(crate) fn background_writes(&self) -> bool {
        self.background_writes
    }

    /// Whether a writer asks a catalog to wait, and a catalog waits (see [`COMMIT_REQUESTS_OPTION`]).
    pub(crate) fn commit_requests(&self) -> bool {
        self.commit_requests
    }

    /// About how many rows of the raw table one step of a refresh reads (see [`REFRESH_ROWS_OPTION`]). `None` for all.
    pub(crate) fn refresh_rows(&self) -> Option<u64> {
        self.refresh_rows
    }

    /// How many bytes of memory the queries of a refresh may take (see [`REFRESH_MEMORY_BYTES_OPTION`]).
    pub(crate) fn refresh_memory(&self) -> Option<u64> {
        self.refresh_memory
    }

    /// The requests sent to the store since it was opened, by any query, append or maintenance: retries included, and
    /// reads the block cache answered left out. All zero for local files.
    pub fn request_stats(&self) -> RequestStats {
        self.requests.stats()
    }

    /// A listable store addressed as `base` (`scheme://authority`).
    #[cfg(test)]
    pub(crate) fn from_store(store: Arc<dyn ObjectStore>, base: &str) -> Self {
        Self::new(store, base.to_string(), true).unwrap()
    }

    /// This store as one that takes a write of the same object only once in this time.
    #[cfg(test)]
    pub(crate) fn with_overwrite_interval(self, overwrite_interval: Duration) -> Self {
        Self { overwrite_interval, ..self }
    }

    /// This store as one across a network, whose client repeats requests, but not those that are sent once.
    #[cfg(test)]
    pub(crate) fn into_remote(mut self) -> Self {
        let store = self.store.clone();
        self.once = Some(Once::new(move || Ok(store.clone())));
        self
    }

    /// This store as `timelake_commit_queue=<queue>` would open it.
    #[cfg(test)]
    pub(crate) fn queue_commits(mut self, queue: CommitQueue) -> Self {
        self.commit_queue = queue;
        self
    }

    /// This store as `timelake_refresh_rows=<rows>` would open it.
    #[cfg(test)]
    pub(crate) fn refresh_in(mut self, rows: u64) -> Self {
        self.refresh_rows = Some(rows).filter(|rows| *rows > 0);
        self
    }

    /// This store as `timelake_refresh_memory_bytes=<bytes>` would open it.
    #[cfg(test)]
    pub(crate) fn refresh_within(mut self, bytes: u64) -> Self {
        self.refresh_memory = Some(bytes);
        self
    }

    /// This store as `timelake_background_writes=off` would open it.
    #[cfg(test)]
    pub(crate) fn without_background_writes(mut self) -> Self {
        self.background_writes = false;
        self
    }

    /// This store as `timelake_commit_requests=off` would open it.
    #[cfg(test)]
    pub(crate) fn without_commit_requests(mut self) -> Self {
        self.commit_requests = false;
        self
    }

    /// This store as `timelake_metadata_cache_bytes=<bytes>` would open it.
    #[cfg(test)]
    pub(crate) fn cache_metadata(mut self, bytes: u64) -> Self {
        self.metadata_cache_bytes = bytes;
        self
    }

    /// This store with files uploaded in parts of `bytes`, so tests see multipart uploads.
    #[cfg(test)]
    pub(crate) fn upload_buffer(mut self, bytes: usize) -> Self {
        self.upload_buffer = bytes;
        self
    }

    /// A buffered upload of `path`.
    fn buf_writer(&self, path: Path) -> BufWriter {
        BufWriter::with_capacity(self.store.clone(), path, self.upload_buffer)
    }

    /// This store as `timelake_version_lookup=hint` would open it.
    #[cfg(test)]
    pub(crate) fn hint_lookup(mut self) -> Self {
        self.version_lookup = VersionLookup::Hint;
        self
    }

    /// This store as an S3 directory bucket, whose objects `lister` lists.
    #[cfg(test)]
    pub(crate) fn directory_bucket(mut self, lister: Arc<dyn PaginatedListStore>) -> Self {
        self.lister = Some(Lister(lister));
        self.list_prefix = ListPrefix::Directory;
        self
    }

    /// Whether a cold table load lists the metadata files (see [`VERSION_LOOKUP_OPTION`]).
    pub(crate) fn list_on_load(&self) -> bool {
        self.version_lookup == VersionLookup::List
    }

    /// Whether the store is object storage, not local files or memory: each request is a round trip.
    pub fn is_remote(&self) -> bool {
        !matches!(self.url.scheme(), "file" | "memory")
    }

    /// Whether the store supports listing (plain HTTPS does not).
    pub fn can_list(&self) -> bool {
        self.listable
    }

    /// The underlying `object_store` client.
    pub fn object_store(&self) -> Arc<dyn ObjectStore> {
        self.store.clone()
    }

    /// `scheme://authority`, the prefix of every URI in this store.
    pub fn base_url(&self) -> &str {
        &self.base
    }

    /// `scheme://authority/`, the URL DataFusion registers this store under.
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Store path for an absolute URI under this store.
    pub fn path(&self, uri: &str) -> Result<Path> {
        // `s3://lake-2/x` isn't in `s3://lake`.
        let rest = uri
            .strip_prefix(&self.base)
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
            .ok_or_else(|| Error::config(format!("{uri} is not under {}", self.base)))?;
        Ok(Path::parse(rest.trim_start_matches('/'))?)
    }

    /// The Parquet file at `uri`, of `size` bytes, for parquet's async reader.
    pub(crate) fn parquet_file(&self, uri: &str, size: u64) -> Result<ParquetFile> {
        Ok(ParquetFile { store: self.store.clone(), path: self.path(uri)?, size })
    }

    /// Reads a whole object.
    pub async fn read(&self, uri: &str) -> Result<Bytes> {
        Ok(self.store.get(&self.path(uri)?).await?.bytes().await?)
    }

    /// Like [`Self::read`], but `Ok(None)` when the object doesn't exist.
    pub async fn read_opt(&self, uri: &str) -> Result<Option<Bytes>> {
        match self.store.get(&self.path(uri)?).await {
            Ok(r) => Ok(Some(r.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Like [`Self::read_opt`], with the object's `ETag`.
    pub(crate) async fn read_tagged(&self, uri: &str) -> Result<Option<(Bytes, ETag)>> {
        match self.store.get(&self.path(uri)?).await {
            Ok(r) => {
                let tag = ETag::new(r.meta.e_tag.clone());
                Ok(Some((r.bytes().await?, tag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// An object's `ETag`, from a HEAD request; `None` if the object doesn't exist.
    pub(crate) async fn e_tag(&self, uri: &str) -> Result<Option<ETag>> {
        match self.store.head(&self.path(uri)?).await {
            Ok(meta) => Ok(Some(ETag::new(meta.e_tag))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// When an object was written, by the store's clock; `None` if the object doesn't exist.
    pub(crate) async fn last_modified(&self, uri: &str) -> Result<Option<DateTime<Utc>>> {
        match self.store.head(&self.path(uri)?).await {
            Ok(meta) => Ok(Some(meta.last_modified)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Whether an object exists.
    pub async fn exists(&self, uri: &str) -> Result<bool> {
        match self.store.head(&self.path(uri)?).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Whether an object exists, asked the way this store answers fastest (see
    /// [`FRESHNESS_CHECK_OPTION`]). Readers use it to check for a newer table version.
    pub async fn check_exists(&self, uri: &str) -> Result<bool> {
        let (FreshnessCheck::List, Some(Lister(lister))) = (self.check, &self.lister) else {
            return self.exists(uri).await;
        };
        let path = self.path(uri)?;
        // The exact name sorts before any longer name it prefixes, so one key answers.
        let opts = PaginatedListOptions { max_keys: Some(1), ..Default::default() };
        let listed = lister.list_paginated(Some(path.as_ref()), opts).await?;
        Ok(listed.result.objects.iter().any(|o| o.location == path))
    }

    /// The objects whose URI starts with `prefix` (which need not end at a `/`), in no particular order, and in one
    /// request where the store lists by key prefix. `None` if the store can't list, or the result doesn't fit one page.
    pub(crate) async fn list_prefix(&self, prefix: &str) -> Result<Option<Vec<Listed>>> {
        self.list_prefix_pages(prefix, Some(1)).await
    }

    /// Every object whose URI starts with `prefix`, in no particular order, however many pages that takes. An error
    /// if the store can't list.
    pub(crate) async fn list_prefix_all(&self, prefix: &str) -> Result<Vec<Listed>> {
        self.list_prefix_pages(prefix, None)
            .await?
            .ok_or_else(|| Error::config(format!("{prefix}: this store can't list objects")))
    }

    /// Objects whose URI starts with `prefix`, in at most `max_pages` requests where the store
    /// lists by key prefix (`None` if more are needed, or the store can't list).
    async fn list_prefix_pages(&self, prefix: &str, max_pages: Option<usize>) -> Result<Option<Vec<Listed>>> {
        let rest = prefix
            .strip_prefix(&self.base)
            .ok_or_else(|| Error::config(format!("{prefix} is not under {}", self.base)))?;
        let key_prefix = rest.trim_start_matches('/');
        let listed = |o: &ObjectMeta| Listed {
            uri: format!("{}/{}", self.base, o.location),
            size: o.size,
            e_tag: ETag::new(o.e_tag.clone()),
            last_modified: o.last_modified,
        };
        let (dir, name) = key_prefix.rsplit_once('/').unwrap_or(("", key_prefix));
        let named = |o: &&ObjectMeta| o.location.as_ref().starts_with(key_prefix);
        if let Some(Lister(lister)) = &self.lister {
            let asked = match self.list_prefix {
                ListPrefix::Name => key_prefix,
                ListPrefix::Directory => &key_prefix[..key_prefix.len() - name.len()],
            };
            let (mut out, mut page_token, mut pages) = (vec![], None, 0);
            loop {
                if max_pages.is_some_and(|max| pages >= max) {
                    return Ok(None);
                }
                let opts = PaginatedListOptions { page_token, ..Default::default() };
                let page = lister.list_paginated(Some(asked), opts).await?;
                out.extend(page.result.objects.iter().filter(named).map(listed));
                pages += 1;
                match page.page_token {
                    Some(token) => page_token = Some(token),
                    None => return Ok(Some(out)),
                }
            }
        }
        if !self.listable {
            return Ok(None);
        }
        // The other stores list by directory: list the prefix's directory and filter.
        if let Some(disk) = &self.disk {
            return Ok(Some(self.list_on_disk(disk, dir, name).await?.iter().map(listed).collect()));
        }
        let objects: Vec<_> = self.store.list(Some(&Path::parse(dir)?)).try_collect().await?;
        Ok(Some(objects.iter().filter(named).map(listed).collect()))
    }

    /// The files in the directory `dir` whose names start with `prefix`. The others are not looked at: thousands of
    /// files can wait for `expired-file-retention` in a table's `metadata/`, and each look costs a system call.
    async fn list_on_disk(&self, disk: &LocalFileSystem, dir: &str, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let (on_disk, prefix) = (disk.path_to_filesystem(&Path::parse(dir)?)?, prefix.to_string());
        let names = tokio::task::spawn_blocking(move || names_starting_with(&on_disk, &prefix)).await;
        let paths = names.map_err(std::io::Error::other)??.into_iter().map(|name| Path::parse(format!("{dir}/{name}")));
        let mut paths = paths.collect::<std::result::Result<Vec<_>, _>>()?;
        // The store writes a file under another name first, which it doesn't take as a file's.
        paths.retain(|path| disk.path_to_filesystem(path).is_ok());
        let look = async |path| match self.store.head(&path).await {
            Ok(file) => Ok(Some(file)),
            // Deleted since, or a directory.
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        };
        futures::stream::iter(paths).map(look).buffered(10).try_filter_map(|file| ready(Ok(file))).try_collect().await
    }

    /// Opens connections ahead of the requests that will follow, by sending small HEAD requests
    /// for `uri` in the background (spec 7, P3). Does nothing on local stores.
    pub(crate) fn warm_up(&self, uri: &str) {
        let Ok(path) = self.path(uri) else { return };
        for _ in 0..self.warm_connections {
            let (store, path) = (self.store.clone(), path.clone());
            tokio::spawn(async move {
                let _ = store.head(&path).await;
            });
        }
    }

    /// The first `len` bytes of an object (all of it if shorter) and its version, for a later
    /// [`Self::write_versioned`]; `None` if it doesn't exist.
    pub(crate) async fn read_prefix_versioned(&self, uri: &str, len: u64) -> Result<Option<(Bytes, UpdateVersion)>> {
        let opts = GetOptions { range: Some(GetRange::Bounded(0..len)), ..Default::default() };
        match self.store.get_opts(&self.path(uri)?, opts).await {
            Ok(r) => {
                let version = UpdateVersion { e_tag: r.meta.e_tag.clone(), version: r.meta.version.clone() };
                Ok(Some((r.bytes().await?, version)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Writes an object only if it is still at `version` (`None`: still absent). On stores without
    /// conditional updates (local disk), that holds for the writes of this process. Stores without
    /// `ETag`s overwrite.
    pub(crate) async fn write_versioned(
        &self,
        uri: &str,
        bytes: Bytes,
        version: Option<UpdateVersion>,
    ) -> Result<VersionedWrite> {
        let path = self.path(uri)?;
        let mode = match &version {
            None => PutMode::Create,
            Some(UpdateVersion { e_tag: None, version: None }) => PutMode::Overwrite,
            Some(version) => PutMode::Update(version.clone()),
        };
        let opts = PutOptions { mode, ..Default::default() };
        match self.store.put_opts(&path, PutPayload::from_bytes(bytes.clone()), opts).await {
            Ok(put) => Ok(VersionedWrite::written(put)),
            // S3 says this if the object to replace is gone.
            Err(object_store::Error::NotFound { .. }) if version.is_some() => Ok(VersionedWrite::Changed),
            Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => {
                Ok(VersionedWrite::Changed)
            }
            Err(object_store::Error::NotImplemented { .. }) => self.compare_and_write(&path, bytes, version).await,
            Err(e) => Err(e.into()),
        }
    }

    /// Looks at an object's version, and writes it if that is `expected`, on a store that can't do both with one request.
    /// No other such write of this process comes in between. One of another process can, and is overwritten then.
    async fn compare_and_write(
        &self,
        path: &Path,
        bytes: Bytes,
        expected: Option<UpdateVersion>,
    ) -> Result<VersionedWrite> {
        let _one_at_a_time = COMPARING.lock().await;
        let there = match self.store.head(path).await {
            Ok(meta) => Some(UpdateVersion { e_tag: meta.e_tag, version: meta.version }),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => return Err(e.into()),
        };
        if there != expected {
            return Ok(VersionedWrite::Changed);
        }
        Ok(VersionedWrite::written(self.store.put(path, PutPayload::from_bytes(bytes)).await?))
    }

    /// Writes (or overwrites) an object.
    pub async fn write(&self, uri: &str, bytes: Bytes) -> Result<()> {
        self.store.put(&self.path(uri)?, PutPayload::from_bytes(bytes)).await?;
        Ok(())
    }

    /// Writes only if the object doesn't exist yet. Returns `false` if it already existed. After a
    /// server error the request is sent again, so the object there can be the one written here.
    pub async fn write_if_absent(&self, uri: &str, bytes: Bytes) -> Result<bool> {
        Ok(self.create(self.store.as_ref(), uri, bytes).await?.is_some())
    }

    /// Like [`Self::write_if_absent`], with the new object's `ETag`; `None` if one already existed. The request
    /// is sent once from here. On an error, the object may be there, or not, or not yet.
    /// This is the commit primitive of the object-store catalog.
    pub(crate) async fn create_once(&self, uri: &str, bytes: Bytes) -> Result<Option<ETag>> {
        match &self.once {
            Some(once) => self.create(once.client()?.as_ref(), uri, bytes).await,
            None => self.create(self.store.as_ref(), uri, bytes).await,
        }
    }

    /// Whether the client sends requests again that have no clear answer, which [`Self::create_once`] leaves to
    /// the caller.
    pub(crate) fn client_repeats(&self) -> bool {
        self.once.is_some()
    }

    async fn create(&self, store: &dyn ObjectStore, uri: &str, bytes: Bytes) -> Result<Option<ETag>> {
        let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
        match store.put_opts(&self.path(uri)?, PutPayload::from_bytes(bytes), opts).await {
            Ok(put) => Ok(Some(ETag::new(put.e_tag))),
            Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Makes sure, once for this storage and its clones, that the store refuses to overwrite an object that a
    /// conditional write says must be absent (see [`CONDITIONAL_WRITE_CHECK_OPTION`]): writes `probe`, an object only
    /// this call knows, twice, and deletes it. A store that takes the second write is an error, and so is a write that
    /// fails, which proves nothing.
    pub(crate) async fn test_conditional_writes(&self, probe: &str) -> Result<()> {
        if self.conditional_writes_trusted.load(Ordering::Relaxed) {
            return Ok(());
        }
        // The first write is refused too if it was a retry of one that landed.
        let overwritten = match self.write_if_absent(probe, Bytes::from_static(b"1")).await {
            Ok(true) => self.write_if_absent(probe, Bytes::from_static(b"2")).await,
            refused_or_failed => refused_or_failed,
        };
        let deleted = self.delete(probe).await;
        let why = match overwritten {
            Ok(false) => {
                // A probe that couldn't be deleted does little harm: at most, it keeps an empty namespace listed.
                self.trust_conditional_writes();
                return Ok(());
            }
            Ok(true) => "it overwrote an object that a write with `If-None-Match: *` must not".to_string(),
            // S3's code for a request the store doesn't support, and the client's own.
            Err(Error::ObjectStore(e))
                if matches!(e, object_store::Error::NotImplemented { .. })
                    || e.to_string().contains("NotImplemented") =>
            {
                format!("it answered {e}")
            }
            Err(Error::ObjectStore(object_store::Error::PermissionDenied { path, source })) => {
                let namespace = probe.rsplit_once('/').map_or(probe, |(dir, _)| dir);
                let source = format!(
                    "the store answered: {source}. Before it creates its first table, a lake writes this object to test \
                     the store's conditional writes: allow writes to {namespace}/, or skip the test with \
                     {CONDITIONAL_WRITE_CHECK_OPTION}=off"
                );
                return Err(object_store::Error::PermissionDenied { path, source: source.into() }.into());
            }
            Err(e) => return Err(e),
        };
        let leftover = deleted.err().map_or_default(|e| format!(". The test object {probe} is still there: {e}"));
        Err(self.no_conditional_writes(&format!("{why}{leftover}")))
    }

    fn trust_conditional_writes(&self) {
        self.conditional_writes_trusted.store(true, Ordering::Relaxed);
    }

    fn no_conditional_writes(&self, why: &str) -> Error {
        Error::config(format!(
            "{} does not support conditional writes, which commits need so that two writers can't both write the same \
             table version (https://timelake.dev/docs/storage#conditional-writes-are-required): {why}",
            self.base
        ))
    }

    /// Deletes an object; a missing object is not an error.
    pub async fn delete(&self, uri: &str) -> Result<()> {
        match self.store.delete(&self.path(uri)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Deletes many objects, using batch deletes where the backend supports them. Returns how
    /// many were requested; missing objects are not an error. One that can't be deleted doesn't
    /// keep the others: the first error is returned at the end.
    pub async fn delete_many(&self, uris: Vec<String>) -> Result<usize> {
        self.delete_with(self.store.as_ref(), &uris).await?;
        Ok(uris.len())
    }

    /// [`Self::delete_many`], for metadata files whose names other writers may use again: no request
    /// is sent a second time. On an error, the objects may be there, or deleted, or not yet.
    pub(crate) async fn delete_once(&self, uris: &[String]) -> Result<()> {
        match &self.once {
            Some(once) => self.delete_with(once.client()?.as_ref(), uris).await,
            None => self.delete_with(self.store.as_ref(), uris).await,
        }
    }

    /// How many objects one request of [`Self::delete_once`] deletes. Given more where each object takes a request of
    /// its own, it sends several side by side.
    pub(crate) fn deletes_at_once(&self) -> usize {
        match self.url.scheme() {
            "s3" | "s3a" => 1000,
            "az" | "abfs" | "abfss" => 256,
            "gs" => 100,
            _ => 1,
        }
    }

    async fn delete_with(&self, store: &dyn ObjectStore, uris: &[String]) -> Result<()> {
        let paths = uris.iter().map(|u| self.path(u)).collect::<Result<Vec<_>>>()?;
        let stream = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
        let mut results = store.delete_stream(stream);
        let mut failed = None;
        while let Some(r) = results.next().await {
            match r {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => failed = failed.or(Some(e)),
            }
        }
        failed.map_or(Ok(()), |e| Err(e.into()))
    }

    /// Deletes objects from the first to the last, in groups: none is deleted before all of an earlier group are
    /// gone. A group is as many as one request takes, or ten requests side by side.
    pub(crate) async fn delete_in_order(&self, uris: &[String]) -> Result<()> {
        for group in uris.chunks(self.deletes_at_once().max(10)) {
            self.delete_many(group.to_vec()).await?;
        }
        Ok(())
    }

    /// Immediate child "directories" of `uri` (a prefix ending without `/`).
    pub async fn list_dirs(&self, uri: &str) -> Result<Vec<String>> {
        let prefix = self.path(uri)?;
        let res = self.store.list_with_delimiter(Some(&prefix)).await?;
        Ok(res.common_prefixes.iter().filter_map(|p| p.filename().map(str::to_string)).collect())
    }

    /// All objects under `uri`.
    pub async fn list(&self, uri: &str) -> Result<Vec<ListedObject>> {
        let prefix = self.path(uri)?;
        self.store
            .list(Some(&prefix))
            .map(|m| {
                let m = m?;
                Ok(ListedObject {
                    uri: format!("{}/{}", self.base, m.location),
                    size: m.size,
                    last_modified: m.last_modified,
                })
            })
            .try_collect()
            .await
    }

    /// An iceberg-rust `FileIO` backed by this store.
    pub fn file_io(&self) -> FileIO {
        FileIOBuilder::new(Arc::new(IcebergStorageFactory { inner: Some(self.clone()) })).build()
    }

    /// This store as an iceberg-rust `Storage`.
    pub fn iceberg_storage(&self) -> Arc<dyn iceberg::io::Storage> {
        Arc::new(IcebergStorage { inner: Some(self.clone()), uploads: None })
    }

    /// An iceberg-rust output file at `uri`.
    pub fn output_file(&self, uri: &str) -> OutputFile {
        OutputFile::new(self.iceberg_storage(), uri.to_string())
    }

    /// A multipart upload of `uri` whose completion is queued in `uploads`, like
    /// [`Storage::deferred_output_file`], for writers that produce bytes themselves.
    pub(crate) fn deferred_writer(&self, uri: &str, uploads: &Uploads) -> Result<DeferredWriter> {
        Ok(DeferredWriter { inner: self.buf_writer(self.path(uri)?), uploads: uploads.clone() })
    }

    /// An output file whose upload completes in [`Uploads::send`] rather than when it is closed.
    pub(crate) fn deferred_output_file(&self, uri: &str, uploads: &Uploads) -> OutputFile {
        let storage = IcebergStorage { inner: Some(self.clone()), uploads: Some(uploads.clone()) };
        OutputFile::new(Arc::new(storage), uri.to_string())
    }
}

/// An object found by [`Storage::list`].
#[derive(Clone, Debug)]
pub struct ListedObject {
    /// Absolute URI.
    pub uri: String,
    /// Size in bytes.
    pub size: u64,
    /// Last modification time.
    pub last_modified: DateTime<Utc>,
}

/// Uploads prepared now and sent later, all at once. A commit encodes its data files, manifests,
/// manifest list and index first, then waits for one round of concurrent uploads instead of one
/// round per stage (spec 2, P4). A large file's earlier parts are uploaded while it is written;
/// only its last part waits here. Cheap to clone; clones share the queue.
#[derive(Clone, Default)]
pub(crate) struct Uploads(Arc<Mutex<Queue>>);

#[derive(Default)]
struct Queue {
    pending: Vec<Pending>,
    /// Whether a file taken from the queue may be missing: from the start of a [`Uploads::send`]
    /// until all of it succeeded. Once one failed, or was stopped halfway, that stays so.
    incomplete: bool,
}

enum Pending {
    Put {
        store: Arc<dyn ObjectStore>,
        path: Path,
        bytes: Bytes,
    },
    /// A file written through [`Storage::deferred_output_file`]: closing it completes the upload.
    Writer(BufWriter),
}

/// How many queued uploads are sent at once.
const UPLOAD_CONCURRENCY: usize = 32;

impl Uploads {
    /// Queues writing `bytes` to `uri`.
    pub(crate) fn put(&self, storage: &Storage, uri: &str, bytes: Bytes) -> Result<()> {
        self.push(Pending::Put { store: storage.store.clone(), path: storage.path(uri)?, bytes });
        Ok(())
    }

    fn push(&self, pending: Pending) {
        self.queue().pending.push(pending);
    }

    fn queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Sends everything queued so far, concurrently. Every upload runs to its end even when one
    /// fails: one dropped halfway would leave its multipart upload open. After a failure, sending
    /// again is an error too: the files that failed aren't queued any more, and nothing may refer
    /// to them.
    pub(crate) async fn send(&self) -> Result<()> {
        let pending = {
            let mut queue = self.queue();
            if queue.incomplete {
                return Err(Error::Io(std::io::Error::other("files of this commit failed to upload before")));
            }
            queue.incomplete = !queue.pending.is_empty();
            std::mem::take(&mut queue.pending)
        };
        let results: Vec<Result<()>> = futures::stream::iter(pending)
            .map(|p| async move {
                match p {
                    Pending::Put { store, path, bytes } => {
                        store.put(&path, PutPayload::from_bytes(bytes)).await?;
                    }
                    Pending::Writer(mut w) => w.shutdown().await?,
                }
                Ok(())
            })
            .buffer_unordered(UPLOAD_CONCURRENCY)
            .collect()
            .await;
        results.into_iter().collect::<Result<()>>()?;
        self.queue().incomplete = false;
        Ok(())
    }

    /// Whether files sent from this queue may be missing.
    pub(crate) fn incomplete(&self) -> bool {
        self.queue().incomplete
    }

    /// Drops everything queued, aborting multipart uploads already started, concurrently.
    pub(crate) async fn abort(&self) {
        let pending = std::mem::take(&mut self.queue().pending);
        let writers = pending.into_iter().filter_map(|p| match p {
            Pending::Writer(w) => Some(w),
            Pending::Put { .. } => None,
        });
        futures::stream::iter(writers)
            .for_each_concurrent(UPLOAD_CONCURRENCY, |mut w| async move {
                // An upload that can't be aborted is left to the bucket's lifecycle rules.
                let _ = w.abort().await;
            })
            .await;
    }
}

impl std::fmt::Debug for Uploads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Uploads({} queued)", self.queue().pending.len())
    }
}

// The iceberg-rust adapter. iceberg-rust storage is pluggable (`Storage` + `StorageFactory`). Both
// traits require serde via typetag so storages can cross process boundaries; Timelake never
// serializes them, so the store handle is skipped and a deserialized instance is unusable by design.

fn ice_err(e: impl std::error::Error + Send + Sync + 'static) -> iceberg::Error {
    iceberg::Error::new(iceberg::ErrorKind::Unexpected, "Timelake storage").with_source(e)
}

fn detached() -> iceberg::Error {
    iceberg::Error::new(iceberg::ErrorKind::Unexpected, "detached Timelake storage")
}

#[derive(Debug, Serialize, Deserialize)]
struct IcebergStorageFactory {
    #[serde(skip)]
    inner: Option<Storage>,
}

#[typetag::serde]
impl StorageFactory for IcebergStorageFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn iceberg::io::Storage>> {
        let inner = self.inner.clone().ok_or_else(detached)?;
        Ok(Arc::new(IcebergStorage { inner: Some(inner), uploads: None }))
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct IcebergStorage {
    #[serde(skip)]
    inner: Option<Storage>,
    /// Set for deferred output files: writes are queued here instead of sent.
    #[serde(skip)]
    uploads: Option<Uploads>,
}

impl IcebergStorage {
    fn s(&self) -> iceberg::Result<&Storage> {
        self.inner.as_ref().ok_or_else(detached)
    }
    fn p(&self, path: &str) -> iceberg::Result<Path> {
        self.s()?.path(path).map_err(ice_err)
    }
}

#[async_trait]
#[typetag::serde]
impl iceberg::io::Storage for IcebergStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.s()?.exists(path).await.map_err(ice_err)
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        let m = self.s()?.store.head(&self.p(path)?).await.map_err(ice_err)?;
        Ok(FileMetadata { size: m.size })
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        self.s()?.read(path).await.map_err(ice_err)
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        Ok(Box::new(ObjectRead { store: self.s()?.store.clone(), path: self.p(path)? }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        match &self.uploads {
            Some(uploads) => uploads.put(self.s()?, path, bs).map_err(ice_err),
            None => self.s()?.write(path, bs).await.map_err(ice_err),
        }
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        let inner = Some(self.s()?.buf_writer(self.p(path)?));
        Ok(Box::new(ObjectWrite { inner, uploads: self.uploads.clone() }))
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        self.s()?.delete(path).await.map_err(ice_err)
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        let s = self.s()?;
        let uris = s.list(path).await.map_err(ice_err)?.into_iter().map(|o| o.uri).collect();
        s.delete_many(uris).await.map_err(ice_err)?;
        Ok(())
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        self.s()?.delete_many(paths.collect().await).await.map_err(ice_err)?;
        Ok(())
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        let storage = IcebergStorage { inner: self.inner.clone(), uploads: None };
        Ok(InputFile::new(Arc::new(storage), path.to_string()))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        let storage = IcebergStorage { inner: self.inner.clone(), uploads: self.uploads.clone() };
        Ok(OutputFile::new(Arc::new(storage), path.to_string()))
    }
}

/// A Parquet file in the store, read by parquet's async reader: its byte ranges, and its metadata
/// (with the page indexes when the reader's options ask for them).
#[derive(Debug)]
pub(crate) struct ParquetFile {
    store: Arc<dyn ObjectStore>,
    path: Path,
    size: u64,
}

impl AsyncFileReader for ParquetFile {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        Box::pin(async move { Ok(self.store.get_range(&self.path, range).await?) })
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        Box::pin(async move { Ok(self.store.get_ranges(&self.path, &ranges).await?) })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            let mut reader =
                ParquetMetaDataReader::new().with_metadata_options(options.map(|o| o.metadata_options().clone()));
            if let Some(o) = options {
                reader = reader
                    .with_column_index_policy(o.column_index_policy())
                    .with_offset_index_policy(o.offset_index_policy());
            }
            let size = self.size;
            Ok(Arc::new(reader.load_and_finish(self, size).await?))
        })
    }
}

#[derive(Debug)]
struct ObjectRead {
    store: Arc<dyn ObjectStore>,
    path: Path,
}

#[async_trait]
impl FileRead for ObjectRead {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        self.store.get_range(&self.path, range).await.map_err(ice_err)
    }
}

#[derive(Debug)]
struct ObjectWrite {
    inner: Option<BufWriter>,
    uploads: Option<Uploads>,
}

#[async_trait]
impl FileWrite for ObjectWrite {
    async fn write(&mut self, bs: Bytes) -> iceberg::Result<()> {
        let w = self
            .inner
            .as_mut()
            .ok_or_else(|| iceberg::Error::new(iceberg::ErrorKind::Unexpected, "write after close"))?;
        w.put(bs).await.map_err(ice_err)
    }

    async fn close(&mut self) -> iceberg::Result<()> {
        let mut w = self
            .inner
            .take()
            .ok_or_else(|| iceberg::Error::new(iceberg::ErrorKind::Unexpected, "file already closed"))?;
        match &self.uploads {
            Some(uploads) => {
                uploads.push(Pending::Writer(w));
                Ok(())
            }
            None => w.shutdown().await.map_err(ice_err),
        }
    }
}

/// See [`Storage::deferred_writer`].
pub(crate) struct DeferredWriter {
    inner: BufWriter,
    uploads: Uploads,
}

impl DeferredWriter {
    /// Sends `bytes` (in parts, as they fill).
    pub(crate) async fn put(&mut self, bytes: Vec<u8>) -> Result<()> {
        if !bytes.is_empty() {
            self.inner.put(Bytes::from(bytes)).await?;
        }
        Ok(())
    }

    /// Queues the end of the upload, to be sent with the commit.
    pub(crate) fn close(self) {
        self.uploads.push(Pending::Writer(self.inner));
    }

    /// Aborts the upload, if it started one.
    pub(crate) async fn abort(mut self) {
        // An upload that can't be aborted is left to the bucket's lifecycle rules.
        let _ = self.inner.abort().await;
    }
}

/// How the store is asked for things.
struct ReadOptions {
    freshness_check: Option<FreshnessCheck>,
    version_lookup: VersionLookup,
    list_prefix: Option<ListPrefix>,
    /// Connections to open ahead of a cold load.
    warm_connections: usize,
    /// Reads of data that may be open at the same time; 0 for no limit.
    open_reads: usize,
    request_rate: RequestRate,
    overwrite_interval: Option<Duration>,
}

impl ReadOptions {
    /// The reader's options among `options`, which loses them.
    fn take(options: &mut HashMap<String, String>) -> Result<Self> {
        let mut take_number = |option: &str, default: usize| match options.remove(option) {
            Some(n) => n
                .trim()
                .parse()
                .map_err(|_| Error::config(format!("{option} must be a non-negative integer, got {n:?}"))),
            None => Ok(default),
        };
        let warm_connections = take_number(WARM_CONNECTIONS_OPTION, 0)?;
        let open_reads = take_number(OPEN_READS_OPTION, DEFAULT_OPEN_READS)?;
        Ok(Self {
            freshness_check: take_option(options, FRESHNESS_CHECK_OPTION)?,
            version_lookup: take_option(options, VERSION_LOOKUP_OPTION)?.unwrap_or(VersionLookup::List),
            list_prefix: take_option(options, LIST_PREFIX_OPTION)?,
            warm_connections,
            open_reads,
            request_rate: take_option(options, REQUEST_RATE_OPTION)?.unwrap_or_default(),
            overwrite_interval: options
                .remove(OVERWRITE_INTERVAL_OPTION)
                .map(|s| parse_duration(&s).map_err(|e| Error::config(format!("{OVERWRITE_INTERVAL_OPTION}: {e}"))))
                .transpose()?,
        })
    }

    /// The time between two writes of the same object in a store of `scheme` at `endpoint`.
    fn overwrite_interval(&self, scheme: &str, endpoint: Option<&str>) -> Duration {
        let one_a_second = scheme == "gs" || endpoint.is_some_and(|e| e.contains(".r2.cloudflarestorage.com"));
        self.overwrite_interval.unwrap_or(if one_a_second { Duration::from_secs(1) } else { Duration::ZERO })
    }

    /// The prefix of listings in a store with these `listings` (`None`: it doesn't list by key prefix).
    fn list_prefix(&self, listings: Option<Listings>) -> Result<ListPrefix> {
        match (self.list_prefix, listings) {
            (Some(ListPrefix::Name), None) => {
                Err(Error::config(format!("{LIST_PREFIX_OPTION}=name needs S3, GCS or Azure")))
            }
            (Some(prefix), _) => Ok(prefix),
            (None, Some(Listings::Directories)) => Ok(ListPrefix::Directory),
            (None, _) => Ok(ListPrefix::Name),
        }
    }

    /// How a reader checks for a newer version: unless told, in the way that is faster in the store.
    fn freshness_check(&self, listings: Option<Listings>, prefix: ListPrefix) -> Result<FreshnessCheck> {
        match (self.freshness_check, listings) {
            (Some(FreshnessCheck::List), None) => {
                Err(Error::config(format!("{FRESHNESS_CHECK_OPTION}=list needs S3, GCS or Azure")))
            }
            (Some(FreshnessCheck::List), Some(_)) if prefix == ListPrefix::Directory => Err(Error::config(format!(
                "{FRESHNESS_CHECK_OPTION}=list lists one name, which this store can't do ({LIST_PREFIX_OPTION} is \
                 directory)"
            ))),
            (Some(check), _) => Ok(check),
            (None, Some(Listings::Fast)) if prefix == ListPrefix::Name => Ok(FreshnessCheck::List),
            (None, _) => Ok(FreshnessCheck::Head),
        }
    }
}

/// `store` under the block cache, if on (and the cache, for its statistics).
fn with_cache(
    store: Arc<dyn ObjectStore>,
    base: &str,
    endpoint: Option<&str>,
    config: Option<CacheConfig>,
) -> (Arc<dyn ObjectStore>, Option<Arc<CachedStore>>) {
    let Some(config) = config else { return (store, None) };
    // Two stores never share disk blocks: the scope names the endpoint as well as the bucket.
    let scope = endpoint.map_or_else(|| base.to_string(), |e| format!("{base}@{e}"));
    let cache = Arc::new(CachedStore::new(store, scope, config));
    (Arc::new(Cached(cache.clone())), Some(cache))
}

/// The block cache's settings from the storage options (removed from `options`); `None` when off.
fn cache_config(options: &mut HashMap<String, String>, scheme: &str) -> Result<Option<CacheConfig>> {
    let memory = take_bytes(options, CACHE_MEMORY_BYTES_OPTION, DEFAULT_CACHE_MEMORY_BYTES)?;
    let disk_bytes = take_bytes(options, CACHE_DISK_BYTES_OPTION, DEFAULT_CACHE_DISK_BYTES)?;
    let block = take_bytes(options, CACHE_BLOCK_BYTES_OPTION, DEFAULT_CACHE_BLOCK_BYTES)?;
    if block < MIN_CACHE_BLOCK_BYTES {
        return Err(Error::config(format!("{CACHE_BLOCK_BYTES_OPTION} must be at least {MIN_CACHE_BLOCK_BYTES}")));
    }
    let request = take_bytes(options, CACHE_REQUEST_BYTES_OPTION, DEFAULT_CACHE_REQUEST_BYTES)?;
    let dir = options.remove(CACHE_DIR_OPTION).map(PathBuf::from);
    // On by default where each request is a round trip.
    let remote = !matches!(scheme, "file" | "memory");
    let default = if remote { CacheMode::Memory } else { CacheMode::Off };
    let disk = match take_option(options, CACHE_OPTION)?.unwrap_or(default) {
        CacheMode::Off => return Ok(None),
        CacheMode::Memory => false,
        CacheMode::Disk => true,
    };
    let disk = if disk {
        let dir = dir.or_else(default_cache_dir).ok_or_else(|| {
            Error::config(format!("{CACHE_OPTION}=disk: no cache directory found; set {CACHE_DIR_OPTION}"))
        })?;
        Some((dir, disk_bytes))
    } else {
        None
    };
    Ok(Some(CacheConfig { block, request, memory, disk }))
}

/// The names in the directory `dir` that start with `prefix`; none if there is no such directory.
fn names_starting_with(dir: &std::path::Path, prefix: &str) -> std::io::Result<Vec<String>> {
    let entries = match std::fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        entries => entries?,
    };
    // A name that isn't UTF-8 is no object's.
    let names = entries.filter_map(|entry| entry.map(|e| e.file_name().into_string().ok()).transpose());
    names.filter(|name| name.as_ref().map_or(true, |name| name.starts_with(prefix))).collect()
}

/// `timelake` in the OS cache directory: `~/Library/Caches` on macOS, `%LOCALAPPDATA%` on Windows,
/// else `$XDG_CACHE_HOME` or `~/.cache`.
fn default_cache_dir() -> Option<PathBuf> {
    let env = |k: &str| std::env::var_os(k).filter(|v| !v.is_empty()).map(PathBuf::from);
    let base = if cfg!(target_os = "macos") {
        env("HOME").map(|h| h.join("Library").join("Caches"))
    } else if cfg!(windows) {
        env("LOCALAPPDATA")
    } else {
        env("XDG_CACHE_HOME").or_else(|| env("HOME").map(|h| h.join(".cache")))
    };
    base.map(|b| b.join("timelake"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Lake;
    use crate::requests::tests::{FakeServer, respond, server_with_credentials};
    use crate::testing::commits::{append, devices, expire, expiring, table_with};
    use crate::testing::{FaultyStore, Op, T0, answer, batch, opts, reopen_directory_bucket, schema};
    use crate::warehouse::Warehouse;

    /// Larger than `BufWriter`'s buffer, so the file is uploaded in parts.
    const LARGE: usize = 11 << 20;

    fn memory() -> (Storage, Arc<InMemory>) {
        let store = Arc::new(InMemory::new());
        (Storage::from_store(store.clone(), "memory://test"), store)
    }

    /// A lake on object storage, where creating a table tests the conditional writes.
    fn remote_lake(store: &Arc<FaultyStore>) -> Lake {
        Lake::with_storage(Storage::from_store(store.clone(), "s3://test"), "s3://test/wh")
    }

    async fn create(lake: &Lake) -> Result<crate::Table> {
        lake.create_table("iot.r", &schema(), opts()).await
    }

    /// A store with the table that [`create`] makes, at version 1 and without its hint.
    async fn table_without_a_hint() -> Arc<FaultyStore> {
        let store = Arc::new(FaultyStore::default());
        let lake = remote_lake(&store);
        create(&lake).await.unwrap();
        crate::flush().await; // the head is written in the background
        lake.storage().delete("s3://test/wh/iot/r/metadata/version-hint.text").await.unwrap();
        store
    }

    /// The objects in `store` that the test of its conditional writes left.
    async fn probes(store: &FaultyStore) -> Vec<String> {
        store.paths().await.into_iter().filter(|p| p.contains(".probe")).collect()
    }

    #[tokio::test]
    async fn refuses_a_store_that_ignores_conditional_writes() {
        let store = Arc::new(FaultyStore::default());
        store.fail(Op::IgnoreCreate, "");
        let lake = remote_lake(&store);
        let error = create(&lake).await.unwrap_err().to_string();
        assert!(error.starts_with("s3://test does not support conditional writes"), "{error}");
        assert_eq!(store.paths().await, [""; 0], "nothing is left behind");

        lake.storage().trust_conditional_writes(); // as `timelake_conditional_write_check=off` does
        create(&lake).await.unwrap();
    }

    #[tokio::test]
    async fn refuses_a_store_without_conditional_writes() {
        let store = Arc::new(FaultyStore::default());
        store.fail(Op::RejectCreate, "");
        let error = create(&remote_lake(&store)).await.unwrap_err().to_string();
        assert!(error.starts_with("s3://test does not support conditional writes"), "{error}");
        assert!(error.contains("501 Not Implemented"), "{error}");
        assert_eq!(store.paths().await, [""; 0]);
    }

    /// Credentials limited to the table's own prefix.
    #[tokio::test]
    async fn says_what_the_test_object_is_for_when_it_may_not_write_it() {
        let store = Arc::new(FaultyStore::default());
        store.fail(Op::Deny, ".probe");
        let lake = remote_lake(&store);
        let error = create(&lake).await.unwrap_err();
        assert!(matches!(&error, Error::ObjectStore(object_store::Error::PermissionDenied { .. })), "{error:?}");
        for part in ["AccessDenied", "allow writes to s3://test/wh/iot/,", "timelake_conditional_write_check=off"] {
            assert!(error.to_string().contains(part), "{error}");
        }
        assert_eq!(store.paths().await, [""; 0]);

        lake.storage().trust_conditional_writes(); // as `timelake_conditional_write_check=off` does
        create(&lake).await.unwrap();
    }

    #[tokio::test]
    async fn names_the_test_object_it_could_not_delete() {
        let store = Arc::new(FaultyStore::default());
        store.fail(Op::IgnoreCreate, "");
        store.fail(Op::Delete, "");
        let lake = remote_lake(&store);
        let error = create(&lake).await.unwrap_err().to_string();
        assert!(error.starts_with("s3://test does not support conditional writes"), "{error}");
        let left = store.paths().await;
        assert_eq!(left, probes(&store).await);
        assert!(error.contains(&format!("The test object s3://test/{} is still there", left[0])), "{error}");
    }

    /// Without permission to delete, the test object stays and does no harm.
    #[tokio::test]
    async fn a_test_object_left_behind_is_not_a_table() {
        let store = Arc::new(FaultyStore::default());
        store.fail(Op::Delete, "");
        let lake = remote_lake(&store);
        create(&lake).await.unwrap();
        assert_eq!(probes(&store).await.len(), 1);
        store.heal();
        lake.drop_table("iot.r").await.unwrap();
        assert_eq!(probes(&store).await.len(), 1);
        let other = remote_lake(&store);
        assert_eq!(other.all_tables().await.unwrap(), [] as [crate::TableName; 0]);
        assert_eq!(other.namespaces().await.unwrap(), ["iot"], "it keeps the namespace, though");
        create(&other).await.unwrap();
        assert_eq!(other.all_tables().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_failed_test_write_creates_no_table_and_is_repeated() {
        for op in [Op::Put, Op::LandThenFail, Op::Rewrite] {
            let store = Arc::new(FaultyStore::default());
            store.fail(op, ".probe");
            let lake = remote_lake(&store);
            let error = create(&lake).await.unwrap_err().to_string();
            assert!(!error.contains("does not support conditional writes"), "it proves nothing: {error}");
            assert_eq!(store.paths().await, [""; 0], "{op:?}");
            store.heal();
            store.fail(Op::IgnoreCreate, "");
            let error = create(&lake).await.unwrap_err().to_string();
            assert!(error.contains("does not support conditional writes"), "{op:?}: {error}");
        }
    }

    #[tokio::test]
    async fn tests_conditional_writes_once_per_storage() {
        let store = Arc::new(FaultyStore::default());
        let lake = remote_lake(&store);
        create(&lake).await.unwrap();
        assert_eq!(store.deleted().len(), 1);
        // Had this lake or a clone tested again, the store would fail now. Another lake does test.
        store.fail(Op::IgnoreCreate, "");
        lake.clone().create_table("iot.b", &schema(), opts()).await.unwrap();
        assert!(remote_lake(&store).create_table("iot.c", &schema(), opts()).await.is_err());
    }

    /// The hint can be missing: it is written after the first version. Creating the table again writes it,
    /// and changes nothing else.
    #[tokio::test]
    async fn creating_a_table_that_exists_without_a_hint_writes_the_hint() {
        let store = table_without_a_hint().await;
        let (other, mut paths) = (remote_lake(&store), store.paths().await);
        assert!(matches!(create(&other).await, Err(Error::AlreadyExists(_))));
        paths.push("wh/iot/r/metadata/version-hint.text".into());
        paths.sort();
        assert_eq!(store.paths().await, paths);
        assert_eq!(remote_lake(&store).table("iot.r").await.unwrap().version(), 1);
    }

    /// Creating it anyway would overwrite its first version.
    #[tokio::test]
    async fn a_table_without_a_hint_survives_a_create_on_a_store_that_ignores_conditions() {
        let store = table_without_a_hint().await;
        let (other, before) = (remote_lake(&store), store.paths().await);
        let first = "s3://test/wh/iot/r/metadata/v1.metadata.json";
        let v1 = other.storage().read(first).await.unwrap();
        store.fail(Op::IgnoreCreate, "");
        let error = create(&other).await.unwrap_err().to_string();
        assert!(error.starts_with("s3://test does not support conditional writes"), "{error}");
        assert_eq!(store.paths().await, before);
        assert_eq!(other.storage().read(first).await.unwrap(), v1);
    }

    /// A drop deletes everything under the table's prefix. Whenever it runs, it must not make a store that refuses
    /// the second write look as if it had taken it.
    #[tokio::test(start_paused = true)]
    async fn a_drop_during_the_test_does_not_change_its_result() {
        for step in 0..40 {
            let store = Arc::new(FaultyStore::default());
            let (creating, dropping) = (remote_lake(&store), remote_lake(&store));
            store.set_latency(Duration::from_millis(100));
            let drop = async {
                tokio::time::sleep(Duration::from_millis(25 * step)).await;
                dropping.drop_table("iot.r").await
            };
            let (created, dropped) = tokio::join!(create(&creating), drop);
            created.unwrap_or_else(|e| panic!("drop at {} ms: {e}", 25 * step));
            dropped.unwrap();
            assert_eq!(probes(&store).await, [""; 0]);
        }
    }

    /// Two storages on the local disk, by a directory's path and by a URL mapped to one, each with the URI of a
    /// `metadata/` and where that is on the disk.
    fn on_disk(dir: &std::path::Path) -> [(Storage, String, PathBuf); 2] {
        let lake = dir.join("a lake, 100% #1");
        let root = HashMap::from([(LOCAL_ROOT_OPTION.to_string(), lake.join("mapped").to_str().unwrap().to_string())]);
        [(lake.to_str().unwrap(), HashMap::new()), ("https://lake.example", root)].map(|(given, options)| {
            let warehouse = Warehouse::find(given).unwrap();
            let storage = Storage::open(&warehouse.store, options).unwrap();
            let metadata = format!("{}/metadata", warehouse.location);
            let disk = storage.disk.as_ref().unwrap();
            let on_disk = disk.path_to_filesystem(&storage.path(&metadata).unwrap()).unwrap();
            std::fs::create_dir_all(&on_disk).unwrap();
            (storage, metadata, on_disk)
        })
    }

    #[tokio::test]
    async fn a_listing_on_disk_has_the_files_of_the_prefix() {
        let dir = tempfile::tempdir().unwrap();
        // The third is a file that is still being written.
        let names =
            ["v1.metadata.json", "v12.metadata.json", "v13.metadata.json#1", "version-hint.text", "snap-1.avro"];
        for (storage, metadata, on_disk) in on_disk(dir.path()) {
            for name in names {
                std::fs::write(on_disk.join(name), name).unwrap();
            }
            std::fs::create_dir(on_disk.join("v")).unwrap();
            let mut listed = storage.list_prefix_all(&format!("{metadata}/v")).await.unwrap();
            listed.sort_by(|a, b| a.uri.cmp(&b.uri));
            assert_eq!(listed.iter().map(|o| o.size).collect::<Vec<_>>(), [16, 17, 17], "{metadata}: {listed:?}");
            for (file, name) in listed.iter().zip(["v1.metadata.json", "v12.metadata.json", "version-hint.text"]) {
                assert!(file.uri.ends_with(&format!("/metadata/{name}")), "{}", file.uri);
                let (_, e_tag) = storage.read_tagged(&file.uri).await.unwrap().unwrap();
                assert!(file.e_tag.matches(&e_tag), "{}", file.uri);
            }
            assert!(storage.list_prefix_all(&format!("{metadata}/none/v")).await.unwrap().is_empty(), "{metadata}");
        }
    }

    /// Thousands of files can wait in `metadata/` until they are deleted (#433).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_listing_on_disk_looks_at_no_other_file() {
        let dir = tempfile::tempdir().unwrap();
        for (storage, metadata, on_disk) in on_disk(dir.path()) {
            std::fs::write(on_disk.join("v1.metadata.json"), "{}").unwrap();
            // A link to itself can't be looked at.
            std::os::unix::fs::symlink("snap-1.avro", on_disk.join("snap-1.avro")).unwrap();
            assert_eq!(storage.list_prefix_all(&format!("{metadata}/v")).await.unwrap().len(), 1, "{metadata}");
            assert!(storage.list_prefix_all(&format!("{metadata}/snap")).await.is_err(), "{metadata}");
        }
    }

    #[test]
    fn conditional_write_check_is_on_or_off() {
        let trusted = |url: &str, options: &[(&str, &str)]| {
            let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            Storage::open(&Url::parse(url).unwrap(), options)
                .map(|s| s.conditional_writes_trusted.load(Ordering::Relaxed))
                .map_err(|e| e.to_string())
        };
        let dir = tempfile::tempdir().unwrap();
        let local = (LOCAL_ROOT_OPTION, dir.path().to_str().unwrap());
        assert_eq!(trusted("s3://b", &[]), Ok(false));
        assert_eq!(trusted("s3://b", &[(CONDITIONAL_WRITE_CHECK_OPTION, "on")]), Ok(false));
        assert_eq!(trusted("s3://b", &[(CONDITIONAL_WRITE_CHECK_OPTION, "off")]), Ok(true));
        // The local disk needs no test, whatever the URL says.
        assert_eq!(trusted("file:///", &[]), Ok(true));
        assert_eq!(trusted("s3://b", &[local]), Ok(true));
        assert_eq!(trusted("s3://b", &[local, (CONDITIONAL_WRITE_CHECK_OPTION, "off")]), Ok(true));
        let error = "timelake_conditional_write_check must be on or off, got \"maybe\"";
        assert_eq!(trusted("s3://b", &[(CONDITIONAL_WRITE_CHECK_OPTION, "maybe")]), Err(error.to_string()));
    }

    #[test]
    fn appends_that_wait_go_into_one_commit_unless_told() {
        let queue = |value: Option<&str>| {
            let options = value.map(|value| (COMMIT_QUEUE_OPTION.to_string(), value.to_string())).into_iter().collect();
            Storage::open(&Url::parse("memory://").unwrap(), options)
                .map(|s| s.commit_queue())
                .map_err(|e| e.to_string())
        };
        assert_eq!([queue(None), queue(Some("on"))], [Ok(CommitQueue::On), Ok(CommitQueue::On)]);
        assert_eq!(queue(Some("one-by-one")), Ok(CommitQueue::OneByOne));
        assert_eq!(queue(Some(" Off ")), Ok(CommitQueue::Off));
        let error = "timelake_commit_queue must be on, one-by-one, or off, got \"1\"";
        assert_eq!(queue(Some("1")), Err(error.to_string()));
    }

    #[test]
    fn catalogs_are_asked_to_wait_unless_told() {
        let requests = |value: Option<&str>| {
            let options =
                value.map(|value| (COMMIT_REQUESTS_OPTION.to_string(), value.to_string())).into_iter().collect();
            Storage::open(&Url::parse("memory://").unwrap(), options)
                .map(|s| s.commit_requests())
                .map_err(|e| e.to_string())
        };
        assert_eq!([requests(None), requests(Some("on")), requests(Some("off"))], [Ok(true), Ok(true), Ok(false)]);
        let error = "timelake_commit_requests must be on or off, got \"1\"";
        assert_eq!(requests(Some("1")), Err(error.to_string()));
    }

    /// The options of an S3, a GCS, and an Azure store whose URL names another bucket than they do.
    fn stores() -> [(&'static str, HashMap<String, String>); 3] {
        let s3 = [("aws_bucket", "real"), ("aws_access_key_id", "k"), ("aws_secret_access_key", "s")];
        // Deletes sign their requests in any case, here with nothing.
        let key = r#"{"private_key": "", "private_key_id": "", "client_email": "", "disable_oauth": true}"#;
        let gcs = [("google_bucket", "real"), ("google_service_account_key", key)];
        let azure = [
            ("azure_container_name", "real"),
            ("azure_storage_account_name", "account"),
            ("azure_skip_signature", "true"),
        ];
        let options = |options: &[(&str, &str)]| options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        [("s3://alias", options(&s3)), ("gs://alias", options(&gcs)), ("az://alias", options(&azure))]
    }

    /// Requests are counted when the options name another bucket than the URL.
    #[tokio::test]
    async fn requests_are_counted_for_a_bucket_from_the_options() {
        for (url, options) in stores() {
            let backend =
                Backend::open(&Url::parse(url).unwrap(), url, &options, server_with_credentials(), Arc::default())
                    .unwrap();
            backend.store.get(&Path::from("a.parquet")).await.unwrap();
            assert_eq!(backend.requests.stats().get, 1, "{url}");
        }
    }

    /// A store can carry out a DELETE that it answers with an error. Sent again, the DELETE could remove what another
    /// writer has put there since.
    #[tokio::test(start_paused = true)]
    async fn a_delete_of_a_name_that_comes_again_is_sent_once() {
        for ((url, options), at_once) in stores().into_iter().zip([1000, 100, 256]) {
            let server = FakeServer::new(|_| respond(503, "SlowDown"));
            let storage = Storage::open_store(&Url::parse(url).unwrap(), options, server).unwrap();
            assert_eq!(storage.deletes_at_once(), at_once, "{url}");
            let files = vec![format!("{url}/iot/r/metadata/v1.metadata.json")];
            let error = storage.delete_once(&files).await.unwrap_err();
            assert_eq!(storage.request_stats().delete, 1, "{url}: {error}");
            assert!(storage.delete_many(files).await.is_err(), "{url}");
            assert!(storage.request_stats().delete > 2, "{url}: other deletes are repeated");
        }
    }

    /// The same for a PUT that writes only if nothing is there: sent again, it would be refused by what it wrote itself.
    #[tokio::test(start_paused = true)]
    async fn a_put_that_commits_is_sent_once() {
        for (url, options) in stores() {
            let server = FakeServer::new(|_| respond(503, "SlowDown"));
            let storage = Storage::open_store(&Url::parse(url).unwrap(), options, server.clone()).unwrap();
            let uri = format!("{url}/iot/r/metadata/v2.metadata.json");
            let connected = server.connected();
            let error = storage.create_once(&uri, Bytes::from_static(b"{}")).await.unwrap_err();
            let stats = storage.request_stats();
            assert_eq!((stats.put, stats.throttled), (1, 1), "{url}: {error}");
            assert!(storage.client_repeats(), "{url}");
            assert!(storage.write_if_absent(&uri, Bytes::from_static(b"{}")).await.is_err(), "{url}");
            assert!(storage.request_stats().put > 2, "{url}: other puts are repeated");
            assert_eq!(server.connected(), connected, "{url}: a commit's last request finds an open connection");
        }
    }

    /// A commit looks for the newest version, writes manifests, puts the version, and may read it back. While a scan
    /// waits for the limit, none of these wait behind it, on any store. The rate of all requests together holds.
    #[tokio::test(start_paused = true)]
    async fn a_commit_goes_before_a_scan_that_is_held_back() {
        for (url, mut options) in stores() {
            options.insert(REQUEST_RATE_OPTION.into(), "10".into());
            options.insert(CACHE_OPTION.into(), "off".into());
            let server = server_with_credentials();
            let storage = Storage::open_store(&Url::parse(url).unwrap(), options, server).unwrap();
            let start = tokio::time::Instant::now();
            let data = |i| format!("{url}/iot/r/data/{i}.parquet");
            let scan = futures::future::join_all((0..200).map(|i| {
                let (storage, uri) = (storage.clone(), data(i));
                async move { storage.read(&uri).await.map(drop) }
            }));
            let commit = async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                let file = |name: &str| format!("{url}/iot/r/metadata/{name}");
                // The answer is S3's, so not every store can read it.
                let _ = storage.list_prefix(&file("v")).await;
                storage.write(&file("snap-1.avro"), Bytes::from_static(b"list")).await.unwrap();
                storage.create_once(&file("v2.metadata.json"), Bytes::from_static(b"{}")).await.unwrap();
                storage.read(&file("v2.metadata.json")).await.unwrap();
                start.elapsed()
            };
            let (read, committed) = tokio::join!(scan, commit);
            assert!(read.iter().all(Result::is_ok), "{url}");
            assert!(committed < Duration::from_secs(1), "{url}: {committed:?}");
            let took = start.elapsed().as_secs_f64();
            assert!((19.0..22.0).contains(&took), "{url}: {took}");
        }
    }

    /// An S3 Express bucket gives out a session before any other request, and the client that commits needs one of its
    /// own. That isn't a request for an object.
    #[tokio::test]
    async fn sessions_for_commits_are_not_counted() {
        let url = "s3://latest--use2-az1--x-s3";
        let options = [("aws_access_key_id", "k"), ("aws_secret_access_key", "s"), ("aws_s3_express", "true")];
        let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let server = server_with_credentials();
        let storage = Storage::open_store(&Url::parse(url).unwrap(), options, server.clone()).unwrap();
        let uri = format!("{url}/iot/r/metadata/v2.metadata.json");
        assert!(storage.create_once(&uri, Bytes::from_static(b"{}")).await.unwrap().is_some());
        let seen = server.seen();
        assert_eq!(seen.iter().filter(|request| request.contains("?session")).count(), 1, "{seen:?}");
        let stats = storage.request_stats();
        assert_eq!((stats.get, stats.put, stats.bytes_read), (0, 1, 0), "{seen:?}");
    }

    /// #469: the stores that take one write a second to the same object.
    #[tokio::test]
    async fn the_overwrite_interval_goes_by_the_store() {
        let r2 = ("aws_endpoint", "https://account.r2.cloudflarestorage.com");
        let interval = |millis: &'static str| (OVERWRITE_INTERVAL_OPTION, millis);
        for (url, options, seconds) in [
            ("s3://lake", vec![], 0),
            ("s3://lake", vec![r2], 1),
            ("s3://lake", vec![r2, interval("0s")], 0),
            ("s3://lake", vec![interval("5s")], 5),
            ("gs://lake", vec![], 1),
            ("memory://lake", vec![], 0),
        ] {
            let opened = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            let storage = Storage::open_store(&Url::parse(url).unwrap(), opened, server_with_credentials()).unwrap();
            assert_eq!(storage.overwrite_interval(), Duration::from_secs(seconds), "{url} {options:?}");
        }
        let wrong = HashMap::from([(OVERWRITE_INTERVAL_OPTION.to_string(), "soon".to_string())]);
        let error = Storage::open(&Url::parse("s3://lake").unwrap(), wrong).unwrap_err().to_string();
        assert!(error.contains(OVERWRITE_INTERVAL_OPTION), "{error}");
    }

    /// What a listing of a table's versions and a look for the next one ask an S3 store for.
    async fn asked(bucket: &str, options: &[(&str, &str)]) -> Result<Vec<String>> {
        let all = [("aws_access_key_id", "k"), ("aws_secret_access_key", "s"), ("aws_region", "us-east-2")];
        let options = all.iter().chain(options).map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let (url, server) = (format!("s3://{bucket}"), server_with_credentials());
        let storage = Storage::open_store(&Url::parse(&url).unwrap(), options, server.clone())?;
        storage.list_prefix_all(&format!("{url}/iot/r/metadata/v")).await?;
        storage.check_exists(&format!("{url}/iot/r/metadata/v2.metadata.json")).await?;
        let mut seen = vec![];
        for request in server.seen().iter().filter(|request| !request.ends_with("?session")) {
            let (method, uri) = request.split_once(' ').unwrap();
            let query: HashMap<_, _> = Url::parse(uri).unwrap().query_pairs().into_owned().collect();
            assert!(!query.contains_key("start-after"), "{request}");
            seen.push(query.get("prefix").map_or_else(|| method.to_string(), |prefix| format!("LIST {prefix}")));
        }
        Ok(seen)
    }

    /// #451: a directory bucket refuses a prefix that ends within a name.
    #[tokio::test]
    async fn a_directory_bucket_is_asked_for_whole_directories() {
        let express = "lake--use2-az1--x-s3";
        let session = ("aws_s3_express", "true");
        let directory = (LIST_PREFIX_OPTION, "directory");
        let tigris = ("aws_endpoint", "https://t3.storage.dev");
        let (names, directories) = ("LIST iot/r/metadata/v", "LIST iot/r/metadata/");
        for (bucket, options, expected) in [
            ("lake", vec![], [names, "HEAD"]),
            (express, vec![session], [directories, "HEAD"]),
            ("alias", vec![session, ("aws_bucket", express)], [directories, "HEAD"]),
            ("lake--use2-az1--xa-s3", vec![session], [directories, "HEAD"]),
            (express, vec![session, (LIST_PREFIX_OPTION, "name")], [names, "HEAD"]),
            ("lake", vec![directory], [directories, "HEAD"]),
            ("lake", vec![tigris], [names, "LIST iot/r/metadata/v2.metadata.json"]),
            ("lake", vec![tigris, directory], [directories, "HEAD"]),
        ] {
            assert_eq!(asked(bucket, &options).await.unwrap(), expected, "{bucket} {options:?}");
        }
        let error = asked(express, &[session, (FRESHNESS_CHECK_OPTION, "list")]).await.unwrap_err().to_string();
        assert!(error.contains("timelake_freshness_check=list"), "{error}");
        let error = asked("lake", &[(LIST_PREFIX_OPTION, "file")]).await.unwrap_err().to_string();
        assert!(error.contains("timelake_list_prefix must be name or directory"), "{error}");
        let name = HashMap::from([(LIST_PREFIX_OPTION.to_string(), "name".to_string())]);
        assert!(Storage::open(&Url::parse("memory://").unwrap(), name).is_err(), "memory lists directories only");
    }

    /// Appends rows `rows`, one after the other, and each until it is in the table.
    async fn append_each(lake: Lake, rows: std::ops::Range<i32>) {
        for i in rows {
            let mut tries = 0;
            while let Err(e) = append(&lake.table("iot.r").await.unwrap(), i).await {
                tries += 1;
                assert!(matches!(e, Error::Conflict(_)) && tries < 20, "row {i}, try {tries}: {e}");
            }
        }
    }

    /// #451: an S3 directory bucket lists whole directories only, in no order, and in pages.
    #[tokio::test]
    async fn a_table_works_where_a_listing_is_of_a_directory_in_no_order() {
        for page in [1000, 3] {
            let store = Arc::new(FaultyStore::default());
            let lake = || reopen_directory_bucket(&store, page);
            let count = async || answer(&crate::Session::new(lake()), "SELECT count(*) AS n FROM iot.r").await.unwrap();
            let mut options = expiring(1);
            options.properties.insert(timelake_format::property::EXPIRED_FILE_RETENTION.into(), "0s".into());
            lake().create_table("iot.r", &schema(), options.clone()).await.unwrap();
            futures::future::join_all((0..4).map(|w| append_each(lake(), w * 10..w * 10 + 10))).await;
            assert!(count().await.contains("| 40 |"), "{}", count().await);

            let table = lake().table("iot.r").await.unwrap();
            let before = store.paths().await.len();
            expire(&table).await;
            crate::flush().await;
            assert!(store.paths().await.len() < before, "nothing was deleted");
            assert!(count().await.contains("| 40 |"), "{}", count().await);
            assert_eq!(lake().tables("iot").await.unwrap(), ["iot.r".parse().unwrap()]);

            lake().drop_table("iot.r").await.unwrap();
            assert_eq!(lake().tables("iot").await.unwrap(), []);
            table_with(&lake(), options, 0..2).await;
            assert!(count().await.contains("| 2 "), "{}", count().await);
        }
    }

    /// Appends rows until each is in the table, and expires after each. Returns those that are in it, and those of
    /// which the writer can't tell.
    async fn append_and_expire(lake: Lake, rows: std::ops::Range<i32>) -> (Vec<i32>, Vec<i32>) {
        let (mut sure, mut unclear) = (vec![], vec![]);
        for i in rows {
            for attempt in 0.. {
                assert!(attempt < 50, "row {i}");
                match append(&lake.table("iot.r").await.unwrap(), i).await {
                    Ok(table) => {
                        sure.push(i);
                        let only = crate::MaintainOptions { compact: false, retention: false, ..Default::default() };
                        let expired = table.maintain(only).await;
                        assert!(
                            matches!(expired, Ok(_) | Err(Error::Conflict(_) | Error::CommitUnknown(_))),
                            "{expired:?}"
                        );
                        break;
                    }
                    Err(Error::CommitUnknown(_)) => {
                        unclear.push(i);
                        break;
                    }
                    Err(Error::Conflict(_)) => {}
                    Err(e) => panic!("row {i}: {e}"),
                }
            }
        }
        (sure, unclear)
    }

    /// A listing takes many requests there, and others commit and delete versions meanwhile. Its order says nothing.
    #[tokio::test(start_paused = true)]
    async fn writers_lose_no_rows_while_listings_take_many_requests() {
        for page in [1000, 2] {
            let store = Arc::new(FaultyStore::default());
            let mut options = expiring(1);
            for (name, value) in
                [("timelake.expired-file-retention", "0s"), ("write.metadata.previous-versions-max", "1")]
            {
                options.properties.insert(name.into(), value.into());
            }
            reopen_directory_bucket(&store, page).create_table("iot.r", &schema(), options).await.unwrap();
            store.set_latency(Duration::from_millis(5));
            let writers =
                (0..5).map(|w| append_and_expire(reopen_directory_bucket(&store, page), w * 100..w * 100 + 6));
            let written = futures::future::join_all(writers).await;
            crate::flush().await;
            store.set_latency(Duration::ZERO);
            let (mut sure, mut unclear): (Vec<_>, Vec<_>) = (vec![], vec![]);
            for (s, u) in written {
                sure.extend(s);
                unclear.extend(u);
            }
            let there = devices(&store).await;
            assert!(sure.iter().all(|i| there.contains(i)), "pages of {page}: rows are missing");
            assert!(there.iter().all(|i| sure.contains(i) || unclear.contains(i)), "pages of {page}");
        }
    }

    /// An Azure URL can name the container before the account. Both are part of every object's URL.
    #[tokio::test]
    async fn a_container_can_come_before_the_account() {
        let wh = "abfss://lake@account.dfs.core.windows.net/wh";
        for (url, base) in [
            (wh, "abfss://lake@account.dfs.core.windows.net"),
            ("az://lake/wh", "az://lake"),
            ("s3://lake/wh", "s3://lake"),
            ("https://example.com:8080/wh", "https://example.com:8080"),
            ("memory:///wh", "memory://"),
        ] {
            assert_eq!(base_of(&Url::parse(url).unwrap()), base);
        }
        let azure = Storage::open(&Url::parse(wh).unwrap(), HashMap::new()).unwrap();
        assert_eq!(azure.path(&format!("{wh}/iot/r/data/a.parquet")).unwrap().as_ref(), "wh/iot/r/data/a.parquet");

        let dir = tempfile::tempdir().unwrap();
        let local = HashMap::from([(LOCAL_ROOT_OPTION.to_string(), dir.path().to_str().unwrap().to_string())]);
        let lake = Lake::open(wh, local).unwrap();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        table.append(&[batch(&[(T0, 1, 1.0), (T0, 2, 2.0)])], crate::AppendOptions::default()).await.unwrap();
        let answer = answer(&crate::Session::new(lake), "SELECT sum(value) FROM iot.r").await.unwrap();
        assert!(answer.contains("| 3.0 "), "{answer}");
    }

    async fn write_deferred(storage: &Storage, uri: &str, uploads: &Uploads, len: usize) {
        let mut w = storage.deferred_output_file(uri, uploads).writer().await.unwrap();
        w.write(Bytes::from(vec![7u8; len])).await.unwrap();
        w.close().await.unwrap();
    }

    /// A bucket whose name starts with this one's is another bucket.
    #[test]
    fn a_uri_in_another_bucket_has_no_path_here() {
        let storage = Storage::from_store(Arc::new(InMemory::new()), "s3://lake");
        assert_eq!(storage.path("s3://lake/iot/x.parquet").unwrap(), Path::from("iot/x.parquet"));
        for uri in ["s3://lake-2/iot/x.parquet", "s3://other/x", "gs://lake/x", "file:///lake/x"] {
            assert!(storage.path(uri).is_err(), "{uri}");
        }
    }

    /// One object that can't be deleted doesn't keep the others.
    #[tokio::test]
    async fn deleting_goes_on_after_a_failure() {
        let dir = tempfile::tempdir().unwrap();
        let base = format!("file://{}", dir.path().display());
        let storage = Storage::from_store(Arc::new(LocalFileSystem::new()), "file://");
        for name in ["a", "directory/file", "b"] {
            storage.write(&format!("{base}/{name}"), Bytes::from_static(b"x")).await.unwrap();
        }
        let uris = ["a", "directory", "b"].map(|name| format!("{base}/{name}"));
        assert!(storage.delete_many(uris.to_vec()).await.is_err(), "a directory isn't deleted as a file");
        for (uri, left) in uris.iter().zip([false, true, false]) {
            assert_eq!(std::path::Path::new(uri.strip_prefix("file://").unwrap()).exists(), left, "{uri}");
        }
    }

    /// Deferred files, small and multipart, appear only when the queue is sent.
    /// A file that failed to upload is gone from the queue, so sending again can't succeed.
    #[tokio::test]
    async fn uploads_remember_a_failure() {
        use crate::testing::{Op, faulty_lake};

        let (lake, store) = faulty_lake();
        let uri = |name: &str| format!("{}/{name}", lake.location());
        let uploads = Uploads::default();
        uploads.put(lake.storage(), &uri("a"), Bytes::from("a")).unwrap();
        uploads.send().await.unwrap();
        uploads.send().await.unwrap();
        assert!(!uploads.incomplete());

        store.fail(Op::Put, "/b");
        uploads.put(lake.storage(), &uri("b"), Bytes::from("b")).unwrap();
        assert!(uploads.send().await.is_err());
        store.heal();
        uploads.put(lake.storage(), &uri("c"), Bytes::from("c")).unwrap();
        assert!(uploads.send().await.is_err());
        assert!(uploads.incomplete());

        // So does one that was stopped halfway.
        let uploads = Uploads::default();
        uploads.put(lake.storage(), &uri("d"), Bytes::from("d")).unwrap();
        let mut put = store.hold(Op::Put, "/d");
        tokio::select! {
            sent = uploads.send() => panic!("{sent:?}"),
            _ = put.arrived() => {}
        }
        assert!(uploads.send().await.is_err());
    }

    #[tokio::test]
    async fn deferred_files_are_written_on_send() {
        let (storage, _) = memory();
        let uploads = Uploads::default();
        write_deferred(&storage, "memory://test/small", &uploads, 10).await;
        write_deferred(&storage, "memory://test/large", &uploads, LARGE).await;
        uploads.put(&storage, "memory://test/put", Bytes::from_static(b"x")).unwrap();
        for uri in ["memory://test/small", "memory://test/large", "memory://test/put"] {
            assert!(!storage.exists(uri).await.unwrap(), "{uri} written before send");
        }

        uploads.send().await.unwrap();
        assert_eq!(storage.read("memory://test/small").await.unwrap().len(), 10);
        assert_eq!(storage.read("memory://test/large").await.unwrap().len(), LARGE);
        assert_eq!(storage.read("memory://test/put").await.unwrap().as_ref(), b"x");
    }

    #[test]
    fn freshness_check_option() {
        let open = |url: &str, check: &str| {
            let options = HashMap::from([(FRESHNESS_CHECK_OPTION.to_string(), check.to_string())]);
            Storage::open(&Url::parse(url).unwrap(), options).map(|s| format!("{:?}", s.check))
        };
        let s3 = |key: &str, endpoint: &str| {
            let options = HashMap::from([
                (key.to_string(), endpoint.to_string()),
                ("aws_region".to_string(), "auto".to_string()),
            ]);
            format!("{:?}", Storage::open(&Url::parse("s3://b").unwrap(), options).unwrap().check)
        };
        assert_eq!(s3("aws_endpoint", "https://s3.us-east-2.amazonaws.com"), "Head");
        // Each way of naming the endpoint finds Tigris (#102).
        for key in ["aws_endpoint", "aws_endpoint_url", "aws_endpoint_url_s3"] {
            assert_eq!(s3(key, "https://t3.storage.dev"), "List", "{key}");
        }
        assert_eq!(open("s3://b", "LIST").unwrap(), "List");
        assert_eq!(open("memory://", "head").unwrap(), "Head");
        assert!(open("memory://", "list").is_err(), "memory can't list a name");
        assert!(open("s3://b", "maybe").is_err());

        let tigris_hint = HashMap::from([
            ("aws_endpoint".to_string(), "https://t3.storage.dev".to_string()),
            ("aws_region".to_string(), "auto".to_string()),
            (VERSION_LOOKUP_OPTION.to_string(), "hint".to_string()),
        ]);
        let s = Storage::open(&Url::parse("s3://b").unwrap(), tigris_hint).unwrap();
        assert_eq!((s.check, s.version_lookup), (FreshnessCheck::List, VersionLookup::Hint));
        let fast = Storage::open(&Url::parse("s3://b").unwrap(), HashMap::from([("aws_region".into(), "x".into())]));
        let fast = fast.unwrap();
        assert_eq!((fast.warm_connections, fast.version_lookup), (0, VersionLookup::List));

        let open_reads = |n: Option<&str>| {
            let mut options = n.map(|n| (OPEN_READS_OPTION.to_string(), n.to_string())).into_iter().collect();
            ReadOptions::take(&mut options).map(|read| read.open_reads)
        };
        assert_eq!((open_reads(None).unwrap(), open_reads(Some("3")).unwrap()), (64, 3));
        assert_eq!(
            open_reads(Some("-1")).unwrap_err().to_string(),
            "timelake_open_reads must be a non-negative integer, got \"-1\""
        );
        let lookup = HashMap::from([(VERSION_LOOKUP_OPTION.to_string(), "sometimes".to_string())]);
        let err = Storage::open(&Url::parse("memory://").unwrap(), lookup).unwrap_err().to_string();
        assert_eq!(err, "timelake_version_lookup must be list or hint, got \"sometimes\"");
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path().to_string_lossy().to_string();
        let cache = HashMap::from([(CACHE_OPTION.to_string(), "Disk".to_string()), (CACHE_DIR_OPTION.into(), dir)]);
        assert!(Storage::open(&Url::parse("memory://").unwrap(), cache).unwrap().cache.is_some());
        let rate = HashMap::from([(REQUEST_RATE_OPTION.to_string(), "fast".to_string())]);
        assert!(Storage::open(&Url::parse("memory://").unwrap(), rate).is_err());
        let cache = HashMap::from([(CACHE_OPTION.to_string(), "ssd".to_string())]);
        assert!(Storage::open(&Url::parse("memory://").unwrap(), cache).is_err());
    }

    #[test]
    fn metadata_cache_option() {
        let open = |bytes: &str| {
            let options = HashMap::from([(METADATA_CACHE_BYTES_OPTION.to_string(), bytes.to_string())]);
            Storage::open(&Url::parse("memory://").unwrap(), options).map(|s| s.metadata_cache_bytes())
        };
        assert_eq!((open("1048576").unwrap(), open("0").unwrap()), (1 << 20, 0));
        let default = Storage::open(&Url::parse("memory://").unwrap(), HashMap::new()).unwrap();
        assert_eq!(default.metadata_cache_bytes(), 256 << 20);
        let err = open("256MB").unwrap_err().to_string();
        assert!(err.contains(METADATA_CACHE_BYTES_OPTION), "{err}");
    }

    /// The disk cache's keys name the endpoint requests go to, however it was given (here as
    /// `endpoint_url`, which the S3 builder reads like `aws_endpoint`).
    #[test]
    fn the_cache_scope_names_the_endpoint() {
        let scope = |key: &str| {
            let options = HashMap::from([
                (key.to_string(), "https://a.example".to_string()),
                ("aws_region".to_string(), "auto".to_string()),
            ]);
            let s = Storage::open(&Url::parse("s3://b").unwrap(), options).unwrap();
            s.cache.unwrap().scope().to_string()
        };
        for key in ["aws_endpoint", "endpoint_url", "aws_endpoint_url_s3"] {
            assert_eq!(scope(key), "s3://b@https://a.example", "{key}");
        }
    }

    #[tokio::test]
    async fn aborted_files_are_never_written() {
        let (storage, store) = memory();
        let uploads = Uploads::default();
        write_deferred(&storage, "memory://test/large", &uploads, LARGE).await;
        uploads.put(&storage, "memory://test/put", Bytes::from_static(b"x")).unwrap();
        uploads.abort().await;
        uploads.send().await.unwrap();
        assert_eq!(store.list(None).count().await, 0);
    }
}
