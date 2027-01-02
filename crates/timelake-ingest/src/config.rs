//! A pipeline's configuration: one YAML (or JSON) file with its inputs, processors, rules, and
//! outputs (spec 36).

mod rule_sets;
mod rules;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serializer, de::DeserializeOwned};
use serde_json::Value;
use timelake::{Chunk, TableName, TableOptions};
use timelake_format::contract::format_duration;

use crate::error::{Error, Result};
#[cfg(any(feature = "kinesis", feature = "_broker"))]
use crate::payload::Payload;
pub use crate::topic::Topic;

pub use rule_sets::{
    Match, Removed, RuleEngineConfig, RuleHttpConfig, RuleSet, RuleSetChange, Selector, SettingConfig, SettingId,
};
pub use rules::{
    ExpectedRule, FlatlineRule, LateRows, MissingRule, OnChange, RangeRule, RateRule, RuleConfig, RuleKind, SqlRule,
    TooOftenRule, WhileConfig,
};

const MIB: usize = 1 << 20;

/// A pipeline: where records come from, how they are changed, and the table they go to.
///
/// ```
/// let config = timelake_ingest::Config::from_yaml("
/// name: plant-1
/// warehouse: ./warehouse
/// outputs:
///   table: {name: iot.readings}
/// ")?;
/// assert_eq!(config.outputs.table.name.to_string(), "iot.readings");
/// # Ok::<(), timelake_ingest::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Names the pipeline in batch ids, dead letters and logs. Instances that share the work of
    /// one pipeline share its name; two different pipelines on one table need different ones.
    pub name: String,
    /// The lake: `s3://bucket/prefix`, `gs://…`, `az://…`, or a local path.
    #[serde(default)]
    pub warehouse: Option<String>,
    /// Storage options, such as `aws_endpoint`.
    #[serde(default)]
    pub storage: StorageOptions,
    /// Where records come from. Without any, the pipeline has one [`PushConfig`] named `push`.
    #[serde(default)]
    pub inputs: Vec<InputConfig>,
    /// What happens to the records of each batch before they reach the table, in order.
    #[serde(default)]
    pub processors: Vec<ProcessorConfig>,
    /// What to look for in the rows once they are committed.
    #[serde(default)]
    pub rules: Vec<RuleConfig>,
    /// What there is to the rules besides, and how they change while the pipeline runs.
    #[serde(default)]
    pub rule_engine: RuleEngineConfig,
    /// Where records go.
    pub outputs: OutputsConfig,
    /// When buffered rows are committed.
    #[serde(default)]
    pub buffer: BufferConfig,
    /// How much the pipeline may hold.
    #[serde(default)]
    pub limits: LimitsConfig,
    /// The process around the pipeline, if it runs as a service.
    #[serde(default)]
    pub service: ServiceConfig,
}

/// Storage options by name. Some are credentials, so `Debug` prints the names only.
#[derive(Clone, Default, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct StorageOptions(pub HashMap<String, String>);

impl fmt::Debug for StorageOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

/// One input.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum InputConfig {
    /// Batches the program pushes itself ([`crate::Input::push`]).
    Push(PushConfig),
    /// An HTTP listener ([`crate::HttpServer`]).
    Http(HttpConfig),
    /// An Amazon Kinesis data stream (`KinesisReader`, with the crate's feature `kinesis`).
    Kinesis(KinesisConfig),
    /// Topics of an MQTT broker (`MqttReader`, with the crate's feature `mqtt`).
    Mqtt(MqttConfig),
    /// Topics of a Kafka cluster (`KafkaReader`, with the crate's feature `kafka`).
    Kafka(KafkaConfig),
}

impl InputConfig {
    /// The input's name.
    pub fn name(&self) -> &str {
        match self {
            Self::Push(c) => &c.name,
            Self::Http(c) => &c.name,
            Self::Kinesis(c) => &c.name,
            Self::Mqtt(c) => &c.name,
            Self::Kafka(c) => &c.name,
        }
    }

    /// How the input's records are read.
    pub fn decode(&self) -> &DecodeConfig {
        match self {
            Self::Push(c) => &c.decode,
            Self::Http(c) => &c.decode,
            Self::Kinesis(c) => &c.decode,
            Self::Mqtt(c) => &c.decode,
            Self::Kafka(c) => &c.decode,
        }
    }

    /// The fields that the input gives its records.
    pub(crate) fn fields(&self) -> impl Iterator<Item = &str> {
        let known = if let Self::Kinesis(c) = self { c.fields.names() } else { [None; 4] };
        let topics = if let Self::Mqtt(c) = self { &c.topics[..] } else { &[] };
        let message = if let Self::Kafka(c) = self { c.fields.names() } else { [None; 5] };
        known.into_iter().chain(message).flatten().chain(topics.iter().flat_map(Topic::names))
    }

    fn validate(&self, limits: &LimitsConfig) -> Result<()> {
        match self {
            Self::Push(_) => Ok(()),
            Self::Http(c) => c.validate(),
            Self::Kinesis(c) => c.validate(limits),
            Self::Mqtt(c) => c.validate(),
            Self::Kafka(c) => c.validate(),
        }
    }
}

/// An input that the program pushes batches to.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushConfig {
    /// Names the input in dead letters and logs.
    pub name: String,
    /// How its records are read.
    #[serde(default)]
    pub decode: DecodeConfig,
}

impl Default for PushConfig {
    fn default() -> Self {
        Self { name: "push".into(), decode: DecodeConfig::default() }
    }
}

/// An input that takes batches by HTTP `POST`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    /// Names the input in dead letters and logs.
    pub name: String,
    /// The address to listen at (default `127.0.0.1:8080`, which only this machine reaches).
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// The path batches are posted to (default `/ingest`).
    #[serde(default = "default_path")]
    pub path: String,
    /// The bearer token requests need. Listening beyond this machine requires one.
    #[serde(default)]
    pub token: Option<Secret>,
    /// Listen beyond this machine without a token, for example behind a proxy that checks requests.
    #[serde(default)]
    pub allow_anonymous: bool,
    /// The largest body, after decompression (default 32 MiB).
    #[serde(default = "default_max_body", deserialize_with = "bytes")]
    pub max_body: usize,
    /// How long a request waits for its batch to be committed (default 25 s, less than the 30 s
    /// after which many clients give up). It has to be longer than `buffer.max_age`.
    #[serde(default = "default_ack_timeout", deserialize_with = "duration")]
    pub ack_timeout: Duration,
    /// How long a client may take to send the headers of a request, and then its body, and how long it
    /// may read nothing of an answer (default 30 s). A connection without a request is closed after the
    /// same time.
    #[serde(default = "default_read_timeout", deserialize_with = "duration")]
    pub read_timeout: Duration,
    /// How many connections may be open (default 512). Each takes a file handle, of which the process
    /// needs some for its storage. Further ones wait until one is closed.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    /// How its records are read.
    #[serde(default)]
    pub decode: DecodeConfig,
}

fn default_listen() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 8080).into()
}

fn default_path() -> String {
    "/ingest".into()
}

fn default_max_body() -> usize {
    32 * MIB
}

fn default_ack_timeout() -> Duration {
    Duration::from_secs(25)
}

fn default_read_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_max_connections() -> usize {
    512
}

impl HttpConfig {
    fn validate(&self) -> Result<()> {
        let invalid = |why: &str| Err(Error::config(format!("input {:?}: {why}", self.name)));
        if self.token.as_ref().is_some_and(|t| t.expose().is_empty()) {
            return invalid("token: must not be empty");
        }
        if self.token.is_none() && !self.allow_anonymous && !self.listen.ip().is_loopback() {
            return invalid("listen: other machines can reach this address, so set a token, or allow_anonymous: true");
        }
        if !self.path.starts_with('/') || self.path.contains(['{', '}', '*']) {
            return invalid("path: must start with / and have no wildcards");
        }
        if self.path == LINE_PROTOCOL_PATH {
            return invalid("path: line protocol is written there");
        }
        if self.read_timeout.is_zero() {
            return invalid("read_timeout: must be at least 1s");
        }
        if self.max_connections == 0 {
            return invalid("max_connections: must be at least 1");
        }
        Ok(())
    }
}

/// Where `InfluxDB` clients write, next to an HTTP input's own path.
pub(crate) const LINE_PROTOCOL_PATH: &str = "/api/v2/write";

/// An input that reads an Amazon Kinesis data stream.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KinesisConfig {
    /// Names the input in dead letters and logs, and the files that say how far the stream was read.
    pub name: String,
    /// The stream's name, or its ARN for one of another account.
    pub stream: String,
    /// The stream's region (default: the one in the ARN, or the environment's `AWS_REGION`).
    #[serde(default)]
    pub region: Option<String>,
    /// Another address for the Kinesis API, such as a VPC endpoint's or an emulator's.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Where to begin if this pipeline hasn't read the stream yet (default `oldest`).
    #[serde(default)]
    pub start: StreamStart,
    /// What to do when the stream has deleted records before they were read (default `continue`).
    #[serde(default)]
    pub on_gap: OnGap,
    /// What a record holds (default `json`).
    #[serde(default)]
    pub format: MessageFormat,
    /// Fields for what the stream knows of a record.
    #[serde(default)]
    pub fields: StreamFields,
    /// How often each shard is read (default 1 s). A shard allows five reads per second for all of its
    /// readers together.
    #[serde(default = "default_read_every", deserialize_with = "duration")]
    pub read_every: Duration,
    /// Bytes that are read ahead of the table (default 32 MiB), besides what `limits.max_held_bytes`
    /// covers.
    #[serde(default = "default_read_ahead", deserialize_with = "bytes")]
    pub read_ahead: usize,
    /// After how long without a sign of the process that reads the stream another one takes over
    /// (default 30 s). `None`, written as `never`, is for a pipeline that only one process runs: it
    /// takes over at once when it starts, and writes nothing while nothing arrives.
    #[serde(default = "default_takeover_after", deserialize_with = "duration_or_never")]
    pub takeover_after: Option<Duration>,
    /// How its records are read.
    #[serde(default)]
    pub decode: DecodeConfig,
}

fn default_read_every() -> Duration {
    Duration::from_secs(1)
}

fn default_read_ahead() -> usize {
    32 * MIB
}

#[expect(clippy::unnecessary_wraps, reason = "`None` is `never`")]
fn default_takeover_after() -> Option<Duration> {
    Some(Duration::from_secs(30))
}

impl KinesisConfig {
    fn validate(&self, limits: &LimitsConfig) -> Result<()> {
        let invalid = |why: &str| Err(Error::config(format!("input {:?}: {why}", self.name)));
        if self.stream.is_empty() {
            return invalid("stream: name one");
        }
        if self.read_every < Duration::from_millis(200) {
            return invalid("read_every: must be at least 200ms, since a shard allows five reads per second");
        }
        if self.read_ahead < MIB {
            return invalid("read_ahead: must be at least 1MiB");
        }
        if self.takeover_after.is_some_and(|after| after < Duration::from_secs(3)) {
            return invalid("takeover_after: must be at least 3s, or never");
        }
        if limits.max_held_bytes < 32 * MIB {
            return invalid("limits.max_held_bytes must be at least 32MiB: a record of the stream can have 10 MiB");
        }
        Ok(())
    }
}

/// Where to begin in a stream that wasn't read yet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub enum StreamStart {
    /// With the oldest record that the stream has.
    #[default]
    Oldest,
    /// With what arrives from now on.
    Newest,
    /// With what arrived at this time or later.
    Time(DateTime<Utc>),
}

impl TryFrom<String> for StreamStart {
    type Error = String;

    fn try_from(text: String) -> Result<Self, String> {
        match text.as_str() {
            "oldest" => Ok(Self::Oldest),
            "newest" => Ok(Self::Newest),
            time => DateTime::parse_from_rfc3339(time)
                .map(|time| Self::Time(time.to_utc()))
                .map_err(|_| format!("{text:?} is not oldest, newest, or a time such as 2026-01-01T00:00:00Z")),
        }
    }
}

/// What to do when records were lost before they were read, since the stream or the cluster had deleted them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnGap {
    /// Go on with the oldest record there is. An error in the log, a row in the dead-letter table, and a
    /// metric say between which times records were lost.
    #[default]
    Continue,
    /// Stop the pipeline with the reason, until somebody sets `continue`.
    Stop,
}

/// Fields that the records of a stream get for what it knows of them. A record's own field of that name
/// comes first.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct StreamFields {
    /// The shard's id.
    pub shard: Option<String>,
    /// The record's sequence number.
    pub sequence_number: Option<String>,
    /// The record's partition key.
    pub partition_key: Option<String>,
    /// When the stream got the record.
    pub arrived_at: Option<String>,
}

impl StreamFields {
    pub(crate) fn names(&self) -> [Option<&str>; 4] {
        [&self.shard, &self.sequence_number, &self.partition_key, &self.arrived_at].map(Option::as_deref)
    }
}

/// An input that reads topics of an MQTT broker (version 3.1.1).
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttConfig {
    /// Names the input in dead letters and logs.
    pub name: String,
    /// The broker: `mqtt://host:port`, or `mqtts://host:port` for TLS. The ports are 1883 and 8883 if
    /// none are given.
    pub url: BrokerUrl,
    /// What the broker knows this client by (default: the names of the pipeline and the input, as
    /// `plant-1-sensors`). It keeps messages for this name while the input isn't connected. Two
    /// clients can't use one name at the same time: the broker would disconnect each for the other.
    #[serde(default)]
    pub client_id: Option<String>,
    /// The name to sign in with.
    #[serde(default)]
    pub username: Option<String>,
    /// The password to sign in with.
    #[serde(default)]
    pub password: Option<Secret>,
    /// Certificates, if the system's authorities aren't the right ones or the broker wants one of the
    /// client.
    #[serde(default)]
    pub tls: TlsConfig,
    /// What to read.
    pub topics: Vec<Topic>,
    /// What a message holds (default `json`).
    #[serde(default)]
    pub format: MessageFormat,
    /// When a message is acknowledged to the broker (default `committed`).
    #[serde(default)]
    pub ack: Ack,
    /// How many messages the broker sends before it waits for acknowledgements (default 20, as in
    /// Mosquitto's `max_inflight_messages`). When that many wait for a commit and no more arrive, the
    /// pipeline commits at once instead of waiting for `buffer.max_age`.
    #[serde(default = "default_in_flight")]
    pub in_flight: usize,
    /// Read the last message that the broker keeps of a topic, which it sends when the input
    /// subscribes (default true). It can be old, and the input may have had it before.
    #[serde(default = "yes")]
    pub retained: bool,
    /// How often the connection is tested when nothing is sent (default 30 s).
    #[serde(default = "default_keep_alive", deserialize_with = "duration")]
    pub keep_alive: Duration,
    /// How its records are read.
    #[serde(default)]
    pub decode: DecodeConfig,
}

fn default_in_flight() -> usize {
    20
}

fn default_keep_alive() -> Duration {
    Duration::from_secs(30)
}

fn yes() -> bool {
    true
}

impl MqttConfig {
    fn validate(&self) -> Result<()> {
        let invalid = |why: &str| Err(Error::config(format!("input {:?}: {why}", self.name)));
        if self.topics.is_empty() {
            return invalid("topics: name at least one");
        }
        if self.client_id.as_ref().is_some_and(String::is_empty) {
            return invalid("client_id: must not be empty, since the broker keeps messages under it");
        }
        if self.password.is_some() && self.username.is_none() {
            return invalid("password: needs a username");
        }
        if !self.url.tls && self.tls != TlsConfig::default() {
            return invalid("tls: is for a broker at mqtts://");
        }
        if self.tls.cert_file.is_some() != self.tls.key_file.is_some() {
            return invalid("tls: cert_file and key_file need each other");
        }
        if self.tls.cert_file.is_some() && self.tls.ca_file.is_none() {
            return invalid("tls: a client certificate needs ca_file too");
        }
        if self.in_flight == 0 {
            return invalid("in_flight: must be more than 0");
        }
        if !(1..=u64::from(u16::MAX)).contains(&self.keep_alive.as_secs()) {
            return invalid("keep_alive: is from 1 to 65535 seconds");
        }
        Ok(())
    }
}

/// Topics of a Kafka cluster.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaConfig {
    /// Names the input in dead letters and logs.
    pub name: String,
    /// Brokers of the cluster, as `host:port`. The client asks them for the others.
    pub brokers: Vec<String>,
    /// What to read: names of topics, or regular expressions for them, which start with `^`.
    pub topics: Vec<String>,
    /// The consumer group (default: the names of the pipeline and the input, as `plant-1-readings`).
    /// The cluster keeps under it how far the topics were read. Inputs with the same group share the
    /// partitions, and an input with another one reads everything again.
    #[serde(default)]
    pub group: Option<String>,
    /// Where to begin in a partition that the group hasn't read yet (default `earliest`).
    #[serde(default)]
    pub start: Start,
    /// What to do when the cluster has lost messages before they were read (default `continue`).
    #[serde(default)]
    pub on_gap: OnGap,
    /// What a message holds (default `json`).
    #[serde(default)]
    pub format: MessageFormat,
    /// When a message counts as read by the group (default `committed`).
    #[serde(default)]
    pub ack: Ack,
    /// Settings of the client, [librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md),
    /// under its names, such as `security.protocol` or `sasl.password`.
    #[serde(default, deserialize_with = "client_options")]
    pub options: BTreeMap<String, Secret>,
    /// Fields for what is known of a message besides what it holds.
    #[serde(default)]
    pub fields: KafkaFields,
    /// How its records are read.
    #[serde(default)]
    pub decode: DecodeConfig,
}

/// Fields that the records of a Kafka message get for what is known of it. A record's own field of that name
/// comes first.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct KafkaFields {
    /// The topic's name.
    pub topic: Option<String>,
    /// The partition's number.
    pub partition: Option<String>,
    /// The message's offset in its partition.
    pub offset: Option<String>,
    /// The message's key, as text.
    pub key: Option<String>,
    /// The message's time: when it was sent, or when the cluster got it, as the topic is set up.
    pub timestamp: Option<String>,
}

impl KafkaFields {
    fn names(&self) -> [Option<&str>; 5] {
        [&self.topic, &self.partition, &self.offset, &self.key, &self.timestamp].map(Option::as_deref)
    }
}

/// Where a consumer group begins to read a partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Start {
    /// With the oldest message the cluster has.
    #[default]
    Earliest,
    /// With what comes after the input has got the partition for the first time.
    Latest,
}

/// librdkafka's settings that the input makes itself, and the key that decides them if there is one.
const OWN_OPTIONS: [(&str, Option<&str>); 9] = [
    ("bootstrap.servers", Some("brokers")),
    ("metadata.broker.list", Some("brokers")),
    ("group.id", Some("group")),
    ("auto.offset.reset", Some("start")),
    ("enable.auto.commit", Some("ack")),
    ("auto.commit.enable", Some("ack")),
    ("enable.auto.offset.store", Some("ack")),
    ("enable.partition.eof", None),
    ("statistics.interval.ms", None),
];

impl KafkaConfig {
    fn validate(&self) -> Result<()> {
        let invalid = |why: &str| Err(Error::config(format!("input {:?}: {why}", self.name)));
        let named = |names: &[String], without: &[char]| {
            !names.is_empty() && names.iter().all(|n| !n.is_empty() && !n.contains(without))
        };
        // The client takes them as one text with commas.
        if !named(&self.brokers, &[',', ' ', '\0']) {
            return invalid("brokers: give at least one, each as host:port");
        }
        // A comma can be part of a regular expression, as in `^line-[0-9]{1,3}$`, but not of a name.
        let (patterns, names): (Vec<_>, Vec<_>) = self.topics.iter().cloned().partition(|topic| topic.starts_with('^'));
        let are_named = (patterns.is_empty() || named(&patterns, &[' ', '\0']))
            && (names.is_empty() || named(&names, &[',', ' ', '\0']));
        if self.topics.is_empty() || !are_named {
            return invalid("topics: name at least one");
        }
        if self.group.as_ref().is_some_and(String::is_empty) {
            return invalid("group: must not be empty, since the cluster keeps under it what was read");
        }
        for (option, key) in OWN_OPTIONS {
            if self.options.contains_key(option) {
                return invalid(&match key {
                    Some(key) => format!("options: {option} is set by the key {key:?} of the input"),
                    None => format!("options: {option} is set by the input itself"),
                });
            }
        }
        Ok(())
    }
}

/// Where an MQTT broker is.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct BrokerUrl {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) tls: bool,
}

impl FromStr for BrokerUrl {
    type Err = String;

    /// The errors don't quote the text: it may have a password in it.
    fn from_str(text: &str) -> Result<Self, String> {
        const FORM: &str = "a broker is mqtt://host:port or mqtts://host:port";
        let (tls, rest, default) = match text.split_once("://") {
            Some(("mqtt", rest)) => (false, rest, 1883),
            Some(("mqtts", rest)) => (true, rest, 8883),
            _ => return Err(FORM.into()),
        };
        let address = rest.strip_suffix('/').unwrap_or(rest);
        if address.contains('@') {
            return Err(format!("{FORM}; the name and the password are username and password"));
        }
        // An IPv6 address has colons of its own, in brackets.
        let (host, port) = match address.rsplit_once(':') {
            Some((host, port)) if !port.ends_with(']') => (host, port.parse().map_err(|_| FORM)?),
            _ => (address, default),
        };
        let bracketed = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
        let host = bracketed.unwrap_or(host);
        if host.is_empty() || host.contains(['/', '?', '#', '[', ']']) || (bracketed.is_none() && host.contains(':')) {
            return Err(FORM.into());
        }
        Ok(Self { host: host.into(), port, tls })
    }
}

impl TryFrom<String> for BrokerUrl {
    type Error = String;

    fn try_from(text: String) -> Result<Self, String> {
        text.parse()
    }
}

/// Certificates for a TLS connection, as PEM files.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// The authorities to trust, instead of the system's.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    /// The client's certificate, with the ones between it and its authority.
    #[serde(default)]
    pub cert_file: Option<PathBuf>,
    /// The certificate's private key.
    #[serde(default)]
    pub key_file: Option<PathBuf>,
}

/// When a message is acknowledged to where it came from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ack {
    /// Once its rows are committed, so that a crash loses nothing.
    #[default]
    Committed,
    /// Once the pipeline has it in memory. A crash loses what isn't committed yet.
    Received,
}

/// What a message holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageFormat {
    /// A JSON object, or an array of them.
    #[default]
    Json,
    /// JSON objects, one per line.
    Ndjson,
    /// `InfluxDB` line protocol. The unit of its times is `decode.time_unit`, nanoseconds by default.
    LineProtocol,
    /// An Arrow IPC stream.
    ArrowIpc,
    /// Anything: a message is one record with the field `payload`, in which it is as it was sent.
    Raw,
}

#[cfg(any(feature = "kinesis", feature = "_broker"))]
impl MessageFormat {
    pub(crate) fn payload(self, message: bytes::Bytes, decode: &DecodeConfig) -> Payload {
        match self {
            Self::Json => Payload::Json(message),
            Self::Ndjson => Payload::Ndjson(message),
            Self::LineProtocol => {
                Payload::LineProtocol { lines: message, unit: decode.time_unit.unwrap_or(EpochUnit::Nanos) }
            }
            Self::ArrowIpc => Payload::ArrowIpc(message),
            Self::Raw => Payload::Raw(message),
        }
    }
}

/// A value that isn't printed.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// The value.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(…)")
    }
}

/// How records become rows.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct DecodeConfig {
    /// What is around the records of a JSON message, if another service has packed it.
    pub envelope: Option<EnvelopeConfig>,
    /// The field of a JSON message that lists its records, such as `readings`. Each record has the
    /// message's other fields too, unless it brings its own. A message without the field is one record.
    pub records: Option<String>,
    /// The columns records are read as, `name:type,…` as in `timelake create --schema`. The
    /// default is the table's columns; processors that rename or compute columns need it.
    pub schema: Option<String>,
    /// Fields named differently in the records: `record field: column`.
    pub rename: BTreeMap<String, String>,
    /// Values for columns a record doesn't have, such as `site: plant-1`.
    pub set: BTreeMap<String, Value>,
    /// What to do with a field that has no column.
    pub unknown_fields: UnknownFields,
    /// The unit of times given as numbers since the epoch. Without it they are rejected, since a
    /// wrong guess would store wrong times.
    pub time_unit: Option<EpochUnit>,
    /// Make one row of the lines of line protocol in a batch that have the same measurement, tags, and
    /// time, as `InfluxDB` does (the default). Of several values for a field, the last counts. With `false`
    /// each line is a row, and in a table with `dedup` on the last one replaces the others.
    pub join_lines: bool,
}

impl Default for DecodeConfig {
    fn default() -> Self {
        Self {
            envelope: None,
            records: None,
            schema: None,
            rename: BTreeMap::new(),
            set: BTreeMap::new(),
            unknown_fields: UnknownFields::default(),
            time_unit: None,
            join_lines: true,
        }
    }
}

/// A JSON object with the message in one of its fields, such as an AWS `IoT` rule makes. Its other fields
/// belong to every record of the message, unless a record brings its own.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeConfig {
    /// The field with the message. If it is an object or an array instead of a text, it is the message as
    /// it is.
    pub field: String,
    /// How the message is written there (default `base64`).
    #[serde(default)]
    pub encoding: ContentEncoding,
    /// How the message was compressed before that (default `none`).
    #[serde(default)]
    pub compression: Compression,
}

/// How a message is written in a text field.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentEncoding {
    /// As base64.
    #[default]
    Base64,
    /// As it is.
    Text,
}

/// How a message is compressed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    /// It isn't.
    #[default]
    None,
    /// With gzip.
    Gzip,
    /// With zstd.
    Zstd,
}

/// What happens to a record with a field that has no column.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownFields {
    /// The record is a dead letter.
    #[default]
    Reject,
    /// The field is left out. A line of line protocol is left out as a whole if none of its fields has
    /// a column, since a row of its tags alone could replace one that has values.
    Ignore,
}

/// The unit of a time given as a number since the epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
pub enum EpochUnit {
    /// Seconds.
    #[serde(rename = "s")]
    Seconds,
    /// Milliseconds.
    #[serde(rename = "ms")]
    Millis,
    /// Microseconds.
    #[serde(rename = "us")]
    Micros,
    /// Nanoseconds. Tables store microseconds, so the last three digits are cut off.
    #[serde(rename = "ns")]
    Nanos,
}

impl EpochUnit {
    /// The unit is `10^-digits` seconds.
    pub(crate) fn digits(self) -> i32 {
        match self {
            Self::Seconds => 0,
            Self::Millis => 3,
            Self::Micros => 6,
            Self::Nanos => 9,
        }
    }
}

/// One step between decoding and the table.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProcessorConfig {
    /// A `SELECT` over the table `batch`, which holds one client batch's rows; its result takes
    /// their place. The lake's tables can be joined as `timelake.<namespace>.<table>`. If a value
    /// makes it fail, the records at fault are rejected, or the whole batch if a processor looks at
    /// several records together, such as an aggregate.
    Sql(String),
}

/// Where records go.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputsConfig {
    /// The table rows are appended to.
    pub table: TableConfig,
    /// Where records go that can't be read or don't fit the table.
    #[serde(default)]
    pub dead_letter: DeadLetterConfig,
    /// Where the rules' events go.
    #[serde(default)]
    pub events: EventsConfig,
}

/// The table rows are appended to.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableConfig {
    /// `namespace.table`.
    #[serde(deserialize_with = "from_text")]
    pub name: TableName,
    /// How to create the table if it doesn't exist. Without it, a missing table is an error.
    #[serde(default)]
    pub create: Option<CreateConfig>,
    /// What to do when the table was dropped and created again under its name.
    #[serde(default)]
    pub when_replaced: WhenReplaced,
}

/// What a pipeline does when its table was dropped and created again while it runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WhenReplaced {
    /// It stops and acknowledges nothing more: the new table can be meant for other data.
    #[default]
    Stop,
    /// It goes on with the new table. A batch whose rows don't fit that one has to be sent again. The new table doesn't
    /// know the ids of earlier batches, so one that is sent again is written again. Not with a Kinesis input: how far
    /// that one has read belongs to the table.
    Continue,
}

/// A table's definition, as `timelake create` takes it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateConfig {
    /// `name:type,…`, with Iceberg's types (`timestamptz`, `long`, `double`, `string`, …).
    pub schema: String,
    /// The time column.
    pub time_column: String,
    /// The columns that name a series.
    #[serde(default)]
    pub series_key: Vec<String>,
    /// Time partition size.
    #[serde(default, deserialize_with = "from_optional_text")]
    pub chunk: Option<Chunk>,
    /// Data older than this is dropped.
    #[serde(default, deserialize_with = "optional_duration")]
    pub retention: Option<Duration>,
    /// Table settings and Iceberg properties.
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

impl CreateConfig {
    pub(crate) fn options(&self) -> TableOptions {
        TableOptions {
            time_column: Some(self.time_column.clone()),
            series_key: self.series_key.clone(),
            chunk: self.chunk,
            retention: self.retention,
            properties: self.properties.clone(),
            ..TableOptions::default()
        }
    }
}

/// Where records go that can't be read or don't fit the table.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadLetterConfig {
    /// The table that keeps them, created when the first one arrives. The default is the output
    /// table's name with `_dead_letter` added.
    #[serde(default, deserialize_with = "from_optional_text")]
    pub table: Option<TableName>,
}

/// Where the rules' events go.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventsConfig {
    /// The table that keeps them, created when the first one arrives. The default is the output
    /// table's name with `_events` added. Tables whose series key has the same columns can share one.
    #[serde(default, deserialize_with = "from_optional_text")]
    pub table: Option<TableName>,
}

/// When buffered rows are committed: at whichever limit is reached first. Longer intervals make
/// fewer, larger commits; shorter ones make rows visible and acknowledge batches sooner.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct BufferConfig {
    /// Time since the oldest buffered batch arrived (default 10 s).
    #[serde(deserialize_with = "duration")]
    pub max_age: Duration,
    /// Bytes of buffered rows in memory (default 128 MiB).
    #[serde(deserialize_with = "bytes")]
    pub max_bytes: usize,
    /// Buffered rows and rejected records (default 1,000,000).
    pub max_rows: usize,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self { max_age: Duration::from_secs(10), max_bytes: 128 * MIB, max_rows: 1_000_000 }
    }
}

/// How much the pipeline may hold, and how much work one batch may be.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LimitsConfig {
    /// Bytes held from accepting a batch to its commit: the batch as received until it is decoded,
    /// its rows and rejected records in memory after (default 256 MiB). Over it, new batches are
    /// refused at once ([`crate::PushError::Full`]).
    ///
    /// No batch may take more than this by itself, or more than 1 GiB: a larger one is refused
    /// ([`crate::PushError::TooLarge`]), and one that turns out to be larger while it is decoded is
    /// a dead letter as a whole. What the processors make of a batch counts too, but only once it is
    /// there, so it isn't limited: it keeps later batches out.
    #[serde(deserialize_with = "bytes")]
    pub max_held_bytes: usize,
    /// Batches held (default 10,000). Over it, new batches are refused at once.
    pub max_held_batches: usize,
    /// Batches decoded at the same time (default 4). Each may take an equal part of what one batch may
    /// take. One that needs more waits until everything before it is committed, and then has all of it.
    /// With 1, no batch has to wait, and none is decoded beside another.
    ///
    /// A batch that waits holds a thread of the runtime's blocking pool, and the commit that it waits for needs
    /// one too. So tokio's `max_blocking_threads` (512 by default) has to be higher than this, or the pipeline
    /// can stand still.
    pub max_decoding_batches: usize,
    /// How many records of one batch are looked for that a processor or a conversion of Arrow rows
    /// fails on (default 1,000). They are found by trying halves of the batch, which costs about
    /// `2k·log₂(n/k)` runs of the processors for `k` bad records among `n`. In a batch with more,
    /// the parts that still fail are one dead letter each, which may have good records among them.
    pub max_bad_records: usize,
    /// Series that the rules remember in each part of the source (default 100,000), at some hundred bytes each,
    /// and as many groups of rules with `per`. Over it, those that were heard of the longest time ago are
    /// forgotten: their open events are cleared, and they begin anew with their next row.
    pub max_rule_series: usize,
    /// Commits that a table may get while its maintenance runs or waits for that of another table (default 16). The
    /// next one waits. With 0, each commit waits for the maintenance after the one before.
    pub max_commits_behind: usize,
    /// Rows that each series or group remembers for a rule with `late_rows: count` (default 1,000), at 16 bytes
    /// each, so that none counts twice. A row that is older than all of them doesn't count any more. In all,
    /// ten times as many as `max_rule_series` are remembered.
    pub max_occurrences: usize,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_held_bytes: 256 * MIB,
            max_held_batches: 10_000,
            max_decoding_batches: 4,
            max_bad_records: 1_000,
            max_rule_series: 100_000,
            max_commits_behind: 16,
            max_occurrences: 1_000,
        }
    }
}

impl LimitsConfig {
    /// How many rows all series of a part together remember for `late_rows: count`.
    pub(crate) fn all_occurrences(&self) -> usize {
        self.max_rule_series.saturating_mul(10)
    }

    /// Bytes one batch may take, as received and once it is decoded. An Arrow array of text holds
    /// 2 GiB, and a dead letter may be a whole batch in base64.
    pub(crate) fn max_batch_bytes(&self) -> usize {
        self.max_held_bytes.min(1 << 30)
    }
}

/// The process around the pipeline ([`crate::Service`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServiceConfig {
    /// Where `/health`, `/ready`, and `/metrics` are (default `127.0.0.1:9464`). They need no token,
    /// and show counts but no data and nothing of the configuration.
    pub listen: SocketAddr,
    /// How long stopping may take (default 25 s, less than the 30 s Kubernetes waits by default).
    #[serde(deserialize_with = "duration")]
    pub shutdown_timeout: Duration,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self { listen: (Ipv4Addr::LOCALHOST, 9464).into(), shutdown_timeout: Duration::from_secs(25) }
    }
}

impl Config {
    /// Reads a configuration file. `${NAME}` in a value is replaced by that environment variable,
    /// `${NAME:-text}` by `text` if it isn't set, and `$$` by one `$`.
    pub fn read(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text =
            std::fs::read_to_string(path).map_err(|source| Error::Read { path: path.display().to_string(), source })?;
        Self::from_yaml(&text)
    }

    /// Parses a configuration, with the environment's variables as [`Config::read`] uses them.
    pub fn from_yaml(text: &str) -> Result<Self> {
        Self::from_yaml_with(text, |name| std::env::var(name).ok())
    }

    /// Parses a configuration with the variables `lookup` knows.
    pub fn from_yaml_with(text: &str, lookup: impl Fn(&str) -> Option<String>) -> Result<Self> {
        // YAML's own value first: it refuses a key given twice, and JSON's keeps the last one.
        let value: yaml_serde::Value = yaml_serde::from_str(text)?;
        let mut value = serde_json::to_value(value).map_err(|e| Error::config(e.to_string()))?;
        expand_config(&mut value, &lookup)?;
        let config: Self = parse(value)?;
        config.validate()?;
        Ok(config)
    }

    /// The table dead letters go to.
    pub(crate) fn dead_letter_table(&self) -> Result<TableName> {
        self.beside(self.outputs.dead_letter.table.as_ref(), "_dead_letter")
    }

    /// The table events go to.
    pub(crate) fn events_table(&self) -> Result<TableName> {
        self.beside(self.outputs.events.table.as_ref(), "_events")
    }

    /// The table that is `given`, or the one beside the output table with this `ending`.
    fn beside(&self, given: Option<&TableName>, ending: &str) -> Result<TableName> {
        let output = &self.outputs.table.name;
        match given {
            Some(table) => Ok(table.clone()),
            None => TableName::new(output.namespace(), &format!("{}{ending}", output.name()))
                .map_err(|e| Error::Engine(e.into())),
        }
    }

    /// Checks what types alone don't: names, and limits that work together.
    pub(crate) fn validate(&self) -> Result<()> {
        let valid = |name: &str| {
            !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        };
        for (key, name) in
            std::iter::once(("name", self.name.as_str())).chain(self.inputs.iter().map(|i| ("inputs", i.name())))
        {
            if !valid(name) {
                return Err(Error::config(format!("{key}: a name uses [A-Za-z0-9_.-], got {name:?}")));
            }
        }
        for (i, input) in self.inputs.iter().enumerate() {
            if self.inputs[..i].iter().any(|other| other.name() == input.name()) {
                return Err(Error::config(format!("inputs: two inputs are named {:?}", input.name())));
            }
            input.validate(&self.limits)?;
            if let InputConfig::Http(http) = input
                && http.ack_timeout <= self.buffer.max_age
            {
                return Err(Error::config(format!(
                    "input {:?}: ack_timeout ({:?}) must be longer than buffer.max_age ({:?}): requests would be \
                     answered before their batch is committed, and sent again",
                    http.name, http.ack_timeout, self.buffer.max_age
                )));
            }
        }
        let reads_on = self.inputs.iter().find(|input| matches!(input, InputConfig::Kinesis(_)));
        if let Some(input) = reads_on.filter(|_| self.outputs.table.when_replaced == WhenReplaced::Continue) {
            return Err(Error::config(format!(
                "outputs.table.when_replaced: must be stop with the input {:?}: how far it has read belongs to the \
                 table, so for a new one it has to begin again",
                input.name()
            )));
        }
        if self.dead_letter_table()? == self.outputs.table.name {
            return Err(Error::config("outputs.dead_letter.table: must not be the output table"));
        }
        if [self.dead_letter_table()?, self.outputs.table.name.clone()].contains(&self.events_table()?) {
            return Err(Error::config("outputs.events.table: must not be the output table or the dead-letter table"));
        }
        rules::validate(&self.rules, self.buffer.max_age, &self.limits)?;
        self.rule_engine.validate(self.inputs.iter().filter_map(|input| match input {
            InputConfig::Http(http) => http.token.as_ref(),
            InputConfig::Push(_) | InputConfig::Kinesis(_) | InputConfig::Mqtt(_) | InputConfig::Kafka(_) => None,
        }))?;
        self.rule_set().check()?;
        for setting in &self.rule_engine.settings {
            if let Some(rule) = self.rules.iter().find(|rule| rule.name == setting.rule) {
                let applied = setting.applied_to(rule, self.buffer.max_age, &self.limits);
                applied.map_err(|why| Error::config(format!("{}: {why}", setting.name())))?;
            }
        }
        for (key, zero) in [
            ("buffer.max_age", self.buffer.max_age.is_zero()),
            ("buffer.max_bytes", self.buffer.max_bytes == 0),
            ("buffer.max_rows", self.buffer.max_rows == 0),
            ("limits.max_held_batches", self.limits.max_held_batches == 0),
            ("limits.max_decoding_batches", self.limits.max_decoding_batches == 0),
            ("limits.max_rule_series", self.limits.max_rule_series == 0),
            ("limits.max_occurrences", self.limits.max_occurrences == 0),
        ] {
            if zero {
                return Err(Error::config(format!("{key}: must be more than 0")));
            }
        }
        if self.limits.max_held_bytes < self.buffer.max_bytes {
            return Err(Error::config(format!(
                "limits.max_held_bytes ({}) must be at least buffer.max_bytes ({}): the pipeline would refuse batches \
                 before the buffer is full",
                self.limits.max_held_bytes, self.buffer.max_bytes
            )));
        }
        Ok(())
    }
}

fn parse<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_path_to_error::deserialize(value).map_err(|e| {
        let why = without_value(&e.inner().to_string());
        Error::config(match e.path().to_string().as_str() {
            "." => why,
            key => format!("{key}: {why}"),
        })
    })
}

/// Serde's message without the value it found: one in the wrong place may be a secret.
fn without_value(message: &str) -> String {
    let quotes_value = ["invalid type: ", "invalid value: ", "invalid length ", "unknown variant "];
    match message.rsplit_once(", expected ") {
        Some((_, expected)) if quotes_value.iter().any(|q| message.starts_with(q)) => format!("expected {expected}"),
        _ => message.into(),
    }
}

/// Replaces the variables in the values of a configuration. Not in its rules, which are stored in the lake, and whose
/// `params` go into every event: a variable is an error there ([`RuleSet::check`]).
fn expand_config(value: &mut Value, lookup: &impl Fn(&str) -> Option<String>) -> Result<()> {
    let Value::Object(fields) = value else { return expand(value, lookup) };
    for (key, value) in fields {
        match (key.as_str(), value) {
            ("rules", _) => {}
            ("rule_engine", Value::Object(fields)) => {
                let others = fields.iter_mut().filter(|(key, _)| !rule_sets::STORED.contains(&key.as_str()));
                others.map(|(_, value)| value).try_for_each(|value| expand(value, lookup))?;
            }
            (_, value) => expand(value, lookup)?,
        }
    }
    Ok(())
}

/// Replaces the variables in every string of `value` (not in keys).
fn expand(value: &mut Value, lookup: &impl Fn(&str) -> Option<String>) -> Result<()> {
    match value {
        Value::String(s) if s.contains('$') => *s = expand_text(s, lookup)?,
        Value::Array(items) => items.iter_mut().try_for_each(|v| expand(v, lookup))?,
        Value::Object(fields) => fields.values_mut().try_for_each(|v| expand(v, lookup))?,
        _ => {}
    }
    Ok(())
}

fn expand_text(text: &str, lookup: &impl Fn(&str) -> Option<String>) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some((before, after)) = rest.split_once('$') {
        out.push_str(before);
        if let Some(tail) = after.strip_prefix('$') {
            out.push('$');
            rest = tail;
        } else if let Some((reference, tail)) = after.strip_prefix('{').and_then(|a| a.split_once('}')) {
            let (name, default) = reference.split_once(":-").map_or((reference, None), |(n, d)| (n, Some(d)));
            match lookup(name).or_else(|| default.map(str::to_string)) {
                Some(v) => out.push_str(&v),
                None => return Err(Error::config(format!("the environment variable {name} isn't set"))),
            }
            rest = tail;
        } else {
            out.push('$');
            rest = after;
        }
    }
    out.push_str(rest);
    Ok(out)
}

/// A value written as text, such as a table name.
fn from_text<'de, D: Deserializer<'de>, T: FromStr<Err: fmt::Display>>(d: D) -> Result<T, D::Error> {
    String::deserialize(d)?.parse().map_err(de::Error::custom)
}

fn from_optional_text<'de, D: Deserializer<'de>, T: FromStr<Err: fmt::Display>>(d: D) -> Result<Option<T>, D::Error> {
    Option::<String>::deserialize(d)?.map(|s| s.parse().map_err(de::Error::custom)).transpose()
}

/// As [`duration`], or `never`.
fn duration_or_never<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    match String::deserialize(d)?.as_str() {
        "never" => Ok(None),
        text => timelake::parse_duration(text).map(Some).map_err(de::Error::custom),
    }
}

/// Values as a client takes them, which is as text. Which of them are secret isn't known here.
fn client_options<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<String, Secret>, D::Error> {
    let text = |(key, value): (String, Value)| match value {
        Value::String(text) => Ok((key, Secret(text))),
        Value::Bool(_) | Value::Number(_) => Ok((key, Secret(value.to_string()))),
        _ => Err(de::Error::custom(format!("{key}: has to be a text, a number, or true or false"))),
    };
    BTreeMap::<String, Value>::deserialize(d)?.into_iter().map(text).collect()
}

/// `10s`, `5m`, `90d`.
fn duration<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    timelake::parse_duration(&String::deserialize(d)?).map_err(de::Error::custom)
}

fn optional_duration<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    let text = Option::<String>::deserialize(d)?;
    text.map(|s| timelake::parse_duration(&s).map_err(de::Error::custom)).transpose()
}

/// The inverse of [`duration`]. Only whole seconds can be written.
fn as_text<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
    if d.subsec_nanos() > 0 {
        return Err(serde::ser::Error::custom(format!("{d:?} isn't a whole number of seconds")));
    }
    s.serialize_str(&format_duration(*d))
}

#[expect(clippy::ref_option, reason = "serde passes a reference")]
fn optional_as_text<S: Serializer>(d: &Option<Duration>, s: S) -> Result<S::Ok, S::Error> {
    match d {
        Some(d) => as_text(d, s),
        None => s.serialize_none(),
    }
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

/// A number of bytes, or text with a unit: `512KiB`, `128MiB`, `1GiB`.
fn bytes<'de, D: Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
    struct Bytes;

    impl Visitor<'_> for Bytes {
        type Value = usize;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a number of bytes, or a size such as 128MiB")
        }

        fn visit_u64<E: de::Error>(self, n: u64) -> Result<usize, E> {
            usize::try_from(n).map_err(E::custom)
        }

        fn visit_str<E: de::Error>(self, s: &str) -> Result<usize, E> {
            parse_bytes(s).ok_or_else(|| E::custom(format!("bad size {s:?} (use bytes, KiB, MiB or GiB)")))
        }
    }

    d.deserialize_any(Bytes)
}

fn parse_bytes(s: &str) -> Option<usize> {
    let s = s.trim();
    let (number, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let unit = match unit.trim() {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => MIB,
        "GiB" => 1 << 30,
        _ => return None,
    };
    number.parse::<usize>().ok()?.checked_mul(unit)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: &str = r#"
name: plant-1
warehouse: s3://${BUCKET}/lake
storage: {aws_region: "${REGION:-eu-west-1}"}
inputs:
  - type: push
    name: app
    decode:
      rename: {temp: value}
      set: {site: plant-1, line: 7}
      unknown_fields: ignore
      time_unit: ms
processors:
  - sql: SELECT * FROM batch WHERE value IS NOT NULL
outputs:
  table:
    name: iot.readings
    create:
      schema: "time:timestamptz, device:string, value:double"
      time_column: time
      series_key: [device]
      chunk: hour
      retention: 90d
buffer: {max_age: 5s, max_bytes: 64MiB}
limits: {max_held_bytes: 134217728}
"#;

    fn vars(name: &str) -> Option<String> {
        (name == "BUCKET").then(|| "b".to_string())
    }

    #[test]
    fn the_rules_in_the_docs_are_read() {
        let docs = include_str!("../../../dashboard/app/(site)/docs/ingestion/page.mdx");
        let examples = docs.split("```yaml\n").skip(1).map(|rest| rest.split("```").next().unwrap());
        let examples: Vec<_> = examples.filter(|yaml| yaml.starts_with("rules:")).collect();
        assert!(examples.len() >= 5, "{examples:?}");
        for yaml in examples {
            let config = Config::from_yaml_with(&format!("{FULL}{yaml}"), vars);
            assert_ne!(config.unwrap_or_else(|e| panic!("{e}: {yaml}")).rules.len(), 0);
        }
        // A change can have all that a rule set has.
        let examples = docs.split("```json\n").skip(1).map(|rest| rest.split("```").next().unwrap());
        let examples: Vec<_> = examples.filter(|json| json.contains("\"settings\"")).collect();
        assert_eq!(examples.len(), 2, "{examples:?}");
        for json in examples {
            serde_json::from_str::<RuleSetChange>(json).unwrap_or_else(|e| panic!("{e}: {json}"));
        }
    }

    #[test]
    fn reads_every_section() {
        let c = Config::from_yaml_with(FULL, vars).unwrap();
        assert_eq!(c.warehouse.as_deref(), Some("s3://b/lake"));
        assert_eq!(c.storage.0["aws_region"], "eu-west-1");
        assert_eq!(format!("{:?}", c.storage), r#"{"aws_region"}"#);
        let decode = c.inputs[0].decode();
        assert_eq!(decode.rename["temp"], "value");
        assert_eq!(decode.set["line"], Value::from(7));
        assert_eq!((decode.unknown_fields, decode.time_unit), (UnknownFields::Ignore, Some(EpochUnit::Millis)));
        assert_eq!(c.processors, [ProcessorConfig::Sql("SELECT * FROM batch WHERE value IS NOT NULL".into())]);
        let create = c.outputs.table.create.as_ref().unwrap().options();
        assert_eq!((create.chunk, create.retention), (Some(Chunk::Hour), Some(Duration::from_hours(90 * 24))));
        assert_eq!(c.dead_letter_table().unwrap().to_string(), "iot.readings_dead_letter");
        assert_eq!((c.buffer.max_age, c.buffer.max_bytes), (Duration::from_secs(5), 64 * MIB));
        assert_eq!((c.buffer.max_rows, c.limits.max_held_bytes), (1_000_000, 128 * MIB));
    }

    /// A misspelled key, a missing variable or limits that contradict each other stop the
    /// pipeline from opening, and the message says which.
    #[test]
    fn names_what_is_wrong() {
        let fails = |text: &str| {
            let e = Config::from_yaml_with(text, vars).unwrap_err();
            let source = std::error::Error::source(&e).map(ToString::to_string);
            format!("{e}: {}", source.unwrap_or_default())
        };
        let with = |more: &str| format!("name: p\noutputs: {{table: {{name: iot.r}}}}\n{more}");
        assert!(fails(&with("bufer: {}")).contains("bufer"));
        assert!(fails(&with("inputs: [{type: push, name: a, decode: {tme_unit: s}}]")).contains("tme_unit"));
        assert!(fails(&with("inputs: [{type: push, name: a}, {type: push, name: a}]")).contains("\"a\""));
        assert!(fails(&with("warehouse: ${NOPE}")).contains("NOPE"));
        assert!(fails(&with("buffer: {max_age: 0s}")).contains("buffer.max_age"));
        assert!(fails(&with("buffer: {max_bytes: 12 parsecs}")).contains("12 parsecs"));
        assert!(fails(&with("limits: {max_held_bytes: 1MiB}")).contains("limits.max_held_bytes"));
        // The key that the table remembers a batch by has both names, with a slash after each.
        assert!(fails("name: a b\noutputs: {table: {name: iot.r}}").contains("a b"));
        assert!(fails("name: a/b\noutputs: {table: {name: iot.r}}").contains("a/b"));
        assert!(fails(&with("inputs: [{type: push, name: a/b}]")).contains("a/b"));
        assert!(fails("name: p\noutputs: {table: {name: iot.r}, dead_letter: {table: iot.r}}").contains("dead_letter"));
    }

    /// The first of two values would be left out without a word.
    #[test]
    fn a_key_can_be_given_once() {
        let twice = "name: p\noutputs: {table: {name: iot.r}}\nbuffer: {max_rows: 5}\nbuffer: {max_age: 1s}";
        for text in
            [twice, "name: p\noutputs: {table: {name: iot.r}}\nlimits: {max_held_batches: 5, max_held_batches: 6}"]
        {
            let error = Config::from_yaml_with(text, vars).map(drop).expect_err(text);
            assert!(format!("{error:?}").contains("duplicate"), "{error:?}");
        }
    }

    /// A value in the wrong place may be a secret, and errors end up in logs.
    #[test]
    fn errors_do_not_repeat_values() {
        for more in [
            "storage: {aws_secret_access_key: 12345678}",
            "storage: s3cr3t",
            "limits: {max_held_batches: s3cr3t}",
            "inputs: [{type: push, name: a, decode: {unknown_fields: s3cr3t}}]",
            "inputs: [{type: s3cr3t, name: a}]",
        ] {
            let text = format!("name: p\noutputs: {{table: {{name: iot.r}}}}\n{more}");
            let error = Config::from_yaml_with(&text, vars).unwrap_err();
            let source = std::error::Error::source(&error).map(ToString::to_string);
            let message = format!("{error} {source:?} {error:?}");
            assert!(!message.contains("s3cr3t") && !message.contains("12345678"), "{message}");
            let key = more.split(':').next().unwrap();
            assert!(message.contains(key), "{message}");
        }
    }

    /// A listener that other machines reach takes a token, or a word that it doesn't need one.
    #[test]
    fn http_inputs_are_local_or_have_a_token() {
        let http = |more: &str| {
            let input = format!("inputs: [{{type: http, name: web{more}}}]");
            Config::from_yaml_with(&format!("name: p\noutputs: {{table: {{name: iot.r}}}}\n{input}"), vars)
        };
        let config = http(", token: secret").unwrap();
        assert!(!format!("{config:?}").contains("secret"));
        assert!(http("").is_ok() && http(", listen: '[::1]:80'").is_ok());
        assert!(http(", listen: '0.0.0.0:80', token: secret").is_ok());
        assert!(http(", listen: '0.0.0.0:80', allow_anonymous: true").is_ok());
        for (more, named) in [
            (", listen: '0.0.0.0:80'", "allow_anonymous"),
            (", token: ''", "token"),
            (", path: ingest", "path"),
            (", path: /api/v2/write", "path"),
            (", read_timeout: 0s", "read_timeout"),
            (", max_connections: 0", "max_connections"),
            // The default of `buffer.max_age`.
            (", ack_timeout: 10s", "ack_timeout (10s) must be longer than buffer.max_age (10s)"),
        ] {
            let error = http(more).unwrap_err().to_string();
            assert!(error.contains(named) && error.contains("web"), "{more}: {error}");
        }
        assert!(http(", ack_timeout: 11s").is_ok());
    }

    #[test]
    fn mqtt_inputs_name_a_broker_and_topics() {
        let mqtt = |more: &str| {
            let input = format!("inputs: [{{type: mqtt, name: sensors, {more}}}]");
            Config::from_yaml_with(&format!("name: p\noutputs: {{table: {{name: iot.r}}}}\n{input}"), vars)
        };
        let config = mqtt("url: 'mqtt://broker', topics: ['a/{device}/#'], username: u, password: s3cr3t").unwrap();
        assert!(!format!("{config:?}").contains("s3cr3t"));
        let broker = |url: &str| url.parse::<BrokerUrl>().map(|b| (b.host, b.port, b.tls));
        assert_eq!(broker("mqtt://broker").unwrap(), ("broker".into(), 1883, false));
        assert_eq!(broker("mqtts://b.example.com/").unwrap(), ("b.example.com".into(), 8883, true));
        assert_eq!(broker("mqtt://[::1]").unwrap(), ("::1".into(), 1883, false));
        assert_eq!(broker("mqtts://[::1]:99").unwrap(), ("::1".into(), 99, true));
        for url in
            ["broker:1883", "http://broker", "mqtt://", "mqtt://:1883", "mqtt://b:port", "mqtt://::1", "mqtt://b/t"]
        {
            assert!(broker(url).is_err(), "{url}");
        }
        let topics = "topics: ['a/+']";
        for (more, named) in [
            (format!("url: 'mqtt://u:s3cr3t@broker', {topics}"), "username and password"),
            ("url: 'mqtt://broker', topics: []".into(), "topics"),
            ("url: 'mqtt://broker', topics: ['a/#/b']".into(), "a/#/b"),
            (format!("url: 'mqtt://broker', {topics}, client_id: ''"), "client_id"),
            (format!("url: 'mqtt://broker', {topics}, password: s3cr3t"), "username"),
            (format!("url: 'mqtt://broker', {topics}, tls: {{ca_file: ca.pem}}"), "mqtts://"),
            (format!("url: 'mqtts://broker', {topics}, tls: {{ca_file: ca.pem, cert_file: c.pem}}"), "key_file"),
            (format!("url: 'mqtt://broker', {topics}, in_flight: 0"), "in_flight"),
            (format!("url: 'mqtt://broker', {topics}, keep_alive: 1d"), "keep_alive"),
        ] {
            let error = mqtt(&more).unwrap_err();
            let source = std::error::Error::source(&error).map_or_default(ToString::to_string);
            let message = format!("{error}: {source}");
            assert!(message.contains(named) && !message.contains("s3cr3t"), "{more}: {message}");
        }
    }

    #[test]
    fn kafka_inputs_name_brokers_and_topics() {
        let kafka = |more: &str| {
            let input = format!("inputs: [{{type: kafka, name: readings, {more}}}]");
            Config::from_yaml_with(&format!("name: p\noutputs: {{table: {{name: iot.r}}}}\n{input}"), vars)
        };
        let options = "options: {sasl.password: s3cr3t, session.timeout.ms: 9000, check.crcs: true}";
        let config =
            kafka(&format!("brokers: ['a:9092', 'b:9092'], topics: ['^plant-[0-9]{{1,3}}$'], {options}")).unwrap();
        assert!(!format!("{config:?}").contains("s3cr3t"));
        let InputConfig::Kafka(input) = &config.inputs[0] else { panic!("not a Kafka input") };
        assert_eq!((input.start, input.ack, input.format), (Start::Earliest, Ack::Committed, MessageFormat::Json));
        let options: Vec<_> = input.options.iter().map(|(k, v)| (k.as_str(), v.expose())).collect();
        assert_eq!(options, [("check.crcs", "true"), ("sasl.password", "s3cr3t"), ("session.timeout.ms", "9000")]);
        for (more, named) in [
            ("brokers: [], topics: [t]", "brokers"),
            ("brokers: ['a:9092,b:9092'], topics: [t]", "brokers"),
            ("brokers: ['a:9092'], topics: []", "topics"),
            ("brokers: ['a:9092'], topics: ['']", "topics"),
            ("brokers: ['a:9092'], topics: ['t,u']", "topics"),
            ("brokers: ['a:9092'], topics: [t], group: ''", "group"),
            ("brokers: ['a:9092'], topics: [t], start: middle", "earliest"),
            ("brokers: ['a:9092'], topics: [t], options: {group.id: s3cr3t}", "the key \"group\""),
            ("brokers: ['a:9092'], topics: [t], options: {enable.partition.eof: true}", "itself"),
            ("brokers: ['a:9092'], topics: [t], options: {sasl.password: [s3cr3t]}", "sasl.password"),
        ] {
            let message = kafka(more).unwrap_err().to_string();
            assert!(message.contains(named) && !message.contains("s3cr3t"), "{more}: {message}");
        }
    }

    #[test]
    fn whoever_changes_rules_needs_a_token_of_their_own() {
        let config = |token: &str| {
            let inputs = "[{type: http, name: web, token: data}, {type: http, name: other, listen: '[::1]:80'}]";
            let http = format!("{{http: {{token: {token}}}}}");
            let text = format!("name: p\noutputs: {{table: {{name: iot.r}}}}\ninputs: {inputs}\nrule_engine: {http}");
            Config::from_yaml_with(&text, vars).map(drop).map_err(|e| e.to_string())
        };
        assert_eq!(config("rules"), Ok(()));
        for (token, why) in [("''", "blank"), ("' '", "blank"), ("data", "token of an input")] {
            let error = config(token).unwrap_err();
            assert!(error.contains("rule_engine.http.token") && error.contains(why), "{token}: {error}");
        }
    }

    #[test]
    fn variables_expand_in_values_only() {
        let lookup = |n: &str| (n == "A").then(|| "x".to_string());
        assert_eq!(expand_text("${A}/$$1/$b/${B:-y}/", &lookup).unwrap(), "x/$1/$b/y/");
        assert!(expand_text("${B}", &lookup).is_err());
    }
}
