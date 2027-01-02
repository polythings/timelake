//! The Kinesis API, as far as reading needs it: JSON over HTTPS, signed with the credentials that the
//! environment, the container, or the instance has.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use object_store::ClientOptions;
use object_store::aws::{AmazonS3Builder, AwsAuthorizer, AwsCredentialProvider};
use object_store::client::{HttpClient, HttpConnector, HttpRequest, HttpRequestBody};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use timelake::connector::Connector;

use super::positions::From;
use super::stream::{Description, Problem, Read, Record, Shard, Stream};

/// The most records that one answer can have.
const MOST_RECORDS: usize = 10_000;
/// How long a stream keeps its records at least, whatever it is told.
const SHORTEST_RETENTION: Duration = Duration::from_hours(24);
/// How long to wait before a record is looked for again, after an answer without one, and after one that says that the
/// shard is read too often.
const LOOK_AGAIN: Duration = Duration::from_millis(250);
const LOOK_LATER: Duration = Duration::from_secs(1);
/// An answer of 10 MiB takes some seconds on a slow line.
const TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Api {
    http: HttpClient,
    endpoint: String,
    region: String,
    credentials: AwsCredentialProvider,
    /// `StreamName` or `StreamARN`, and its value.
    stream: (&'static str, String),
}

impl fmt::Debug for Api {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Api").field("endpoint", &self.endpoint).field("stream", &self.stream.1).finish_non_exhaustive()
    }
}

impl Api {
    /// `stream` is a name or an ARN, which has the region too.
    pub(super) fn new(stream: &str, region: Option<&str>, endpoint: Option<&str>) -> Result<Self, String> {
        let of_arn = stream.strip_prefix("arn:").and_then(|arn| arn.split(':').nth(2));
        let from_environment =
            || ["AWS_REGION", "AWS_DEFAULT_REGION"].into_iter().find_map(|name| std::env::var(name).ok());
        let region = region.or(of_arn).map(Into::into).or_else(from_environment);
        let region = region
            .filter(|region: &String| !region.is_empty())
            .ok_or_else(|| "region: give the stream's, here or in the environment as AWS_REGION".to_owned())?;
        let endpoint = endpoint.map_or_else(
            || {
                let end = if region.starts_with("cn-") { "amazonaws.com.cn" } else { "amazonaws.com" };
                format!("https://kinesis.{region}.{end}")
            },
            |endpoint| endpoint.trim_end_matches('/').into(),
        );
        let wrong = |e: object_store::Error| e.to_string();
        let options = ClientOptions::new()
            .with_timeout(TIMEOUT)
            .with_connect_timeout(CONNECT_TIMEOUT)
            .with_allow_http(endpoint.starts_with("http://"));
        let http = Connector.connect(&options).map_err(wrong)?;
        // Credentials are looked for where the lake looks for them. The bucket is never asked for anything.
        let lake =
            AmazonS3Builder::from_env().with_http_connector(Connector).with_bucket_name("none").with_region(&region);
        let lake = lake.build().map_err(wrong)?;
        let credentials = lake.credentials().clone();
        let stream = (if of_arn.is_some() { "StreamARN" } else { "StreamName" }, stream.into());
        Ok(Self { http, endpoint, region, credentials, stream })
    }

    /// Sends its requests to `http`, signed with a key that is made up.
    #[cfg(test)]
    pub(super) fn answered_by(self, http: HttpClient) -> Self {
        let key = object_store::aws::AwsCredential { key_id: "key".into(), secret_key: "secret".into(), token: None };
        Self { http, credentials: std::sync::Arc::new(object_store::StaticCredentialProvider::new(key)), ..self }
    }

    async fn call<T: DeserializeOwned>(&self, action: &str, input: &Value) -> Result<T, Problem> {
        let failed = |e: &(dyn std::error::Error + 'static)| {
            // The outer errors don't say what happened.
            let causes: Vec<_> = std::iter::successors(Some(e), |e| e.source()).map(ToString::to_string).collect();
            Problem::Other(format!("{action}: {}", causes.join(": ")))
        };
        let credential = self.credentials.get_credential().await.map_err(|e| failed(&e))?;
        let request = http::Request::post(format!("{}/", self.endpoint))
            .header("content-type", "application/x-amz-json-1.1")
            .header("x-amz-target", format!("Kinesis_20131202.{action}"))
            .body(HttpRequestBody::from(input.to_string()));
        let mut request: HttpRequest = request.map_err(|e| failed(&e))?;
        let authorizer = AwsAuthorizer::new(&credential, "kinesis", &self.region);
        authorizer.try_authorize(&mut request, None).map_err(|e| failed(&e))?;
        let response = self.http.execute(request).await.map_err(|e| failed(&e))?;
        let status = response.status();
        let body = response.into_body().bytes().await.map_err(|e| failed(&e))?;
        if !status.is_success() {
            return Err(problem(action, status.as_u16(), &body));
        }
        serde_json::from_slice(&body).map_err(|e| failed(&e))
    }

    /// `input` for the stream.
    fn of_stream(&self, mut input: Value) -> Value {
        input[self.stream.0] = self.stream.1.clone().into();
        input
    }

    /// A pointer into `shard`, to a place of this `kind`.
    async fn point(&self, shard: &str, kind: &str, place: Option<(&str, Value)>) -> Result<String, Problem> {
        let mut input = self.of_stream(json!({ "ShardId": shard, "ShardIteratorType": kind }));
        if let Some((name, place)) = place {
            input[name] = place;
        }
        Ok(self.call::<Pointer>("GetShardIterator", &input).await?.shard_iterator)
    }

    /// The next records from `pointer` on, as many as `most`.
    async fn records(&self, pointer: &str, most: usize) -> Result<Read, Problem> {
        let mut input = json!({ "ShardIterator": pointer, "Limit": most });
        if self.stream.0 == "StreamARN" {
            input = self.of_stream(input);
        }
        let GetRecords { records, next_shard_iterator, millis_behind_latest } = self.call("GetRecords", &input).await?;
        let record = |record: OneRecord| {
            let data = BASE64.decode(&record.data);
            let data = data.map_err(|e| Problem::Other(format!("GetRecords: {}: {e}", record.sequence_number)))?;
            Ok(Record {
                sequence_number: record.sequence_number,
                partition_key: record.partition_key,
                arrived_at: millis(record.approximate_arrival_timestamp),
                data: Bytes::from(data),
            })
        };
        Ok(Read {
            records: records.into_iter().map(record).collect::<Result<_, _>>()?,
            next: next_shard_iterator,
            behind: Duration::from_millis(millis_behind_latest),
        })
    }
}

/// What an answer with an error means.
fn problem(action: &str, status: u16, body: &[u8]) -> Problem {
    #[derive(Default, Deserialize)]
    struct Failure {
        #[serde(default, rename = "__type")]
        kind: String,
        #[serde(default, alias = "Message")]
        message: String,
    }
    let Failure { kind, message } = serde_json::from_slice(body).unwrap_or_default();
    let kind = kind.rsplit('#').next().unwrap_or_default();
    match kind {
        "ProvisionedThroughputExceededException"
        | "LimitExceededException"
        | "KMSThrottlingException"
        | "ThrottlingException" => Problem::Busy,
        "ExpiredIteratorException" => Problem::PointerExpired,
        "ResourceNotFoundException" if action == "GetShardIterator" || action == "GetRecords" => Problem::NoShard,
        _ => Problem::Other(format!("{action}: {kind} {message} (HTTP {status})")),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Described {
    stream_description_summary: Summary,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Summary {
    #[serde(rename = "StreamARN")]
    stream_arn: String,
    stream_creation_timestamp: f64,
    retention_period_hours: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Listed {
    shards: Vec<ListedShard>,
    next_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListedShard {
    shard_id: String,
    parent_shard_id: Option<String>,
    adjacent_parent_shard_id: Option<String>,
    hash_key_range: Hashes,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Hashes {
    starting_hash_key: String,
    ending_hash_key: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Pointer {
    shard_iterator: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct GetRecords {
    records: Vec<OneRecord>,
    next_shard_iterator: Option<String>,
    #[serde(default)]
    millis_behind_latest: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct OneRecord {
    sequence_number: String,
    partition_key: String,
    /// Seconds.
    approximate_arrival_timestamp: f64,
    data: String,
}

/// `seconds` in ms.
#[expect(clippy::cast_possible_truncation, reason = "an `as` cast ends at the type's limits")]
pub(super) fn millis(seconds: f64) -> i64 {
    (seconds * 1_000.0).round() as i64
}

/// `ms` in seconds.
#[expect(clippy::cast_precision_loss, reason = "exact for longer than there have been clocks")]
pub(super) fn seconds(ms: i64) -> f64 {
    ms as f64 / 1_000.0
}

#[async_trait]
impl Stream for Api {
    async fn describe(&self) -> Result<Description, Problem> {
        let described: Described = self.call("DescribeStreamSummary", &self.of_stream(json!({}))).await?;
        let Summary { stream_arn, stream_creation_timestamp, retention_period_hours } =
            described.stream_description_summary;
        let created_at = millis(stream_creation_timestamp);
        Ok(Description {
            id: format!("{stream_arn} created at {created_at}"),
            created_at,
            retention: Duration::from_hours(retention_period_hours.into()),
            shortest_retention: SHORTEST_RETENTION,
        })
    }

    async fn shards(&self) -> Result<Vec<Shard>, Problem> {
        let mut shards = vec![];
        let mut input = self.of_stream(json!({}));
        loop {
            let listed: Listed = self.call("ListShards", &input).await?;
            for shard in listed.shards {
                let Hashes { starting_hash_key, ending_hash_key } = shard.hash_key_range;
                let hash = |text: String| {
                    text.parse().map_err(|_| Problem::Other(format!("ListShards: {text:?} isn't a hash key")))
                };
                shards.push(Shard {
                    id: shard.shard_id,
                    parents: [shard.parent_shard_id, shard.adjacent_parent_shard_id].into_iter().flatten().collect(),
                    hashes: Some((hash(starting_hash_key)?, hash(ending_hash_key)?)),
                });
            }
            match listed.next_token {
                // It stands for the stream too, which may not be given again.
                Some(token) => input = json!({ "NextToken": token }),
                None => return Ok(shards),
            }
        }
    }

    async fn pointer(&self, shard: &str, from: &From) -> Result<String, Problem> {
        let (kind, place) = match from {
            From::Oldest => ("TRIM_HORIZON", None),
            From::Time(ms) => ("AT_TIMESTAMP", Some(("Timestamp", seconds(*ms).into()))),
            From::After(last) => ("AFTER_SEQUENCE_NUMBER", Some(("StartingSequenceNumber", last.clone().into()))),
        };
        self.point(shard, kind, place).await
    }

    async fn read(&self, pointer: &str) -> Result<Read, Problem> {
        self.records(pointer, MOST_RECORDS).await
    }

    async fn has(&self, shard: &str, sequence_number: &str) -> Result<bool, Problem> {
        let place = Some(("StartingSequenceNumber", sequence_number.into()));
        let mut pointer = self.point(shard, "AT_SEQUENCE_NUMBER", place).await?;
        loop {
            let wait = match self.records(&pointer, 1).await {
                Ok(Read { records, next, behind }) => match (records.first(), next) {
                    // If that one is deleted, it is the first one that isn't.
                    (Some(first), _) => return Ok(first.sequence_number == sequence_number),
                    (None, Some(next)) if !behind.is_zero() => {
                        pointer = next;
                        LOOK_AGAIN
                    }
                    (None, _) => return Ok(false),
                },
                Err(Problem::Busy) => LOOK_LATER,
                Err(problem) => return Err(problem),
            };
            tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_say_what_to_do() {
        let of = |action, body: &str| problem(action, 400, body.as_bytes());
        let kind = |kind: &str| format!("{{\"__type\": \"{kind}\", \"message\": \"why\"}}");
        for busy in ["ProvisionedThroughputExceededException", "com.amazonaws.kinesis#LimitExceededException"] {
            assert_eq!(of("GetRecords", &kind(busy)), Problem::Busy);
        }
        assert_eq!(of("GetRecords", &kind("ExpiredIteratorException")), Problem::PointerExpired);
        assert_eq!(of("GetShardIterator", &kind("ResourceNotFoundException")), Problem::NoShard);
        let other = |action, body: &str| match of(action, body) {
            Problem::Other(why) => why,
            problem => panic!("{problem:?}"),
        };
        // The stream isn't there.
        assert!(other("ListShards", &kind("ResourceNotFoundException")).contains("why"));
        assert!(other("GetRecords", "<html>").contains("HTTP 400"));
    }

    #[tokio::test]
    async fn a_stream_has_a_region() {
        let arn = "arn:aws:kinesis:eu-west-1:123456789012:stream/plant";
        let api = Api::new(arn, None, None).unwrap();
        assert_eq!((api.region.as_str(), api.stream.0), ("eu-west-1", "StreamARN"));
        assert_eq!(api.endpoint, "https://kinesis.eu-west-1.amazonaws.com");
        let api = Api::new("plant", Some("cn-north-1"), None).unwrap();
        assert_eq!(api.endpoint, "https://kinesis.cn-north-1.amazonaws.com.cn");
        assert_eq!(api.stream.0, "StreamName");
        let local = Api::new("plant", Some("a"), Some("http://127.0.0.1:4566/")).unwrap();
        assert_eq!(local.endpoint, "http://127.0.0.1:4566");
    }
}
