//! The Kinesis input: a stream's records go to the table in the order of their shards. Which of them are a
//! batch, and how far the table is, is in small files next to the table, so that a process can go on where
//! another one ended.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures::FutureExt;
use futures::future::{self, BoxFuture};

use self::api::Api;
use self::follow::{Claim, Follower, Output, Settings, Unsettled};
use self::packed::unpack;
use self::positions::{Clock, From, Journal};
use self::reading::{Arrived, Pace, Taken, time};
use self::stream::Record;
use crate::config::{KinesisConfig, OnGap, StreamStart};
use crate::error::{Error, Result};
use crate::numbered::Numbered;
use crate::payload::{Batch, Message, Payload};
use crate::pipeline::{Input, Pipeline};

mod api;
mod follow;
mod packed;
mod positions;
mod reading;
mod stream;

#[cfg(test)]
mod fake;
#[cfg(test)]
mod model;
#[cfg(feature = "http")]
#[cfg(test)]
mod tests;

/// A record of a stream, for a [`RecordDecoder`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct StreamRecord<'a> {
    /// The shard it came from.
    pub shard: &'a str,
    /// Its partition key: the records of a key come in the order in which the stream got them.
    pub partition_key: &'a str,
    /// Its sequence number. Records that a producer packed into one have the same, so each has its place
    /// there after it, as in `4959…8898/0`.
    pub sequence_number: &'a str,
    /// When the stream got it (ms since the epoch).
    pub arrived_at: i64,
    /// What the producer sent.
    pub data: &'a Bytes,
}

/// Reads records in a format that the pipeline doesn't know.
///
/// It gets them one after the other, those of a partition key in the order in which the stream got them.
/// So what an earlier record says about later ones can be kept in between. After a restart, or when another
/// process takes over, a new decoder goes on where the table is, and some records can come once more.
///
/// ```no_run
/// # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
/// use timelake_ingest::config::InputConfig;
/// use timelake_ingest::{Config, KinesisReader, Payload, Pipeline, RecordDecoder, StreamRecord};
///
/// /// Reads a device's 12 bytes: its time in ms, and a temperature.
/// struct Sensor;
///
/// impl RecordDecoder for Sensor {
///     fn decode(&mut self, record: &StreamRecord<'_>) -> Result<Payload, String> {
///         let bytes: [u8; 12] = record.data.as_ref().try_into().map_err(|_| "not 12 bytes")?;
///         let (time, value) = bytes.split_at(8);
///         let time = u64::from_be_bytes(time.try_into().map_err(|_| "no time")?);
///         let value = f32::from_be_bytes(value.try_into().map_err(|_| "no value")?);
///         let device = record.partition_key;
///         let row = format!(r#"{{"device_id": "{device}", "time": {time}, "value": {value}}}"#);
///         Ok(Payload::Json(row.into()))
///     }
/// }
///
/// let config = Config::read("pipeline.yaml")?;
/// let inputs = config.inputs.clone();
/// let pipeline = Pipeline::open(config).await?;
/// for input in inputs {
///     if let InputConfig::Kinesis(kinesis) = input {
///         let reader = KinesisReader::new(&pipeline, kinesis)?.with_decoder(Sensor);
///         reader.run(async { tokio::signal::ctrl_c().await.unwrap_or_default() }).await?;
///     }
/// }
/// pipeline.close(std::time::Duration::from_secs(25)).await?;
/// # Ok(()) }
/// ```
pub trait RecordDecoder: Send {
    /// The rows in `record`, for example as [`Payload::Json`] or [`Payload::Arrow`], or why there are none.
    /// Then it is a dead letter as it was sent.
    fn decode(&mut self, record: &StreamRecord<'_>) -> Result<Payload, String>;
}

/// Reads the stream of one Kinesis input, once [`KinesisReader::run`] runs.
pub struct KinesisReader {
    stream: Arc<Api>,
    output: ToPipeline,
    clock: Clock,
}

impl fmt::Debug for KinesisReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KinesisReader").field("config", &self.output.config).finish_non_exhaustive()
    }
}

impl KinesisReader {
    /// A reader for the pipeline's input of that name. A stream that can't be reached is no error here.
    pub fn new(pipeline: &Pipeline, config: KinesisConfig) -> Result<Self> {
        let invalid = |why: String| Error::Config(format!("input {:?}: {why}", config.name));
        let input = pipeline.input(&config.name).ok_or_else(|| invalid("the pipeline has none of that name".into()))?;
        let (region, endpoint) = (config.region.as_deref(), config.endpoint.as_deref());
        let stream = Api::new(&config.stream, region, endpoint).map_err(invalid)?;
        // From now on the metrics have the input, also while it waits.
        input.stream();
        let output = ToPipeline { input, config: Arc::new(config), decoder: None };
        Ok(Self { stream: Arc::new(stream), output, clock: Clock::system() })
    }

    /// Gives every record to `decoder`, instead of reading it as `format` says.
    #[must_use]
    pub fn with_decoder(mut self, decoder: impl RecordDecoder + 'static) -> Self {
        self.output.decoder = Some(Arc::new(Mutex::new(decoder)));
        self
    }

    /// The input's name.
    pub fn name(&self) -> &str {
        &self.output.config.name
    }

    /// Reads the stream until `stop` resolves, or the pipeline ends. Then it takes no more, waits until what
    /// it has begun is in the table, and lets another process go on. While another one reads, it waits. Errs
    /// if the stream has lost records and `on_gap` says to stop then.
    pub async fn run(self, stop: impl Future<Output = ()>) -> Result<()> {
        let Self { stream, output, clock } = self;
        let (input, config) = (output.input.clone(), output.config.clone());
        let place = input.place();
        let settings = Settings {
            name: config.name.clone(),
            pace: Pace { every: config.read_every, ahead: config.read_ahead },
            max_age: place.buffer.max_age,
            memory: place.memory,
            stop_at_gaps: config.on_gap == OnGap::Stop,
        };
        let start = match config.start {
            StreamStart::Oldest => From::Oldest,
            StreamStart::Newest => From::Time(clock.now()),
            StreamStart::Time(time) => From::Time(time.timestamp_millis()),
        };
        let folder = place.positions.clone().join(config.name.as_str());
        let files = Numbered::new(place.objects.clone(), folder, "json");
        let journal = Journal::new(files, start, config.takeover_after, clock.clone());
        let status = input.stream();
        let stop = async move {
            tokio::select! {
                () = stop => {}
                () = input.ended() => {}
            }
        };
        let follower = Follower::new(stream, output, journal, settings, clock, status);
        follower.run(stop).await.map_err(Error::Stopped)
    }
}

/// The way into a pipeline.
#[derive(Clone)]
struct ToPipeline {
    input: Input,
    config: Arc<KinesisConfig>,
    decoder: Option<Arc<Mutex<dyn RecordDecoder>>>,
}

impl ToPipeline {
    fn messages(&self, taken: Taken) -> Vec<Message> {
        // Whoever looks for records that are missing finds the reason with the dead letters.
        let gaps = taken.gaps.iter().map(|gap| Message {
            unusable: Some(gap.to_string()),
            ..Message::new(Payload::Raw(Bytes::new())).with_source(gap.shard.as_str())
        });
        let mut messages: Vec<_> = gaps.collect();
        for arrived in taken.records {
            match unpack(&arrived.record.data) {
                None => {
                    let Record { sequence_number, partition_key, data, .. } = &arrived.record;
                    messages.push(self.message(&arrived, sequence_number, partition_key, data));
                }
                Some(packed) => messages.extend(packed.into_iter().enumerate().map(|(n, packed)| {
                    let number = format!("{}/{n}", arrived.record.sequence_number);
                    if packed.belongs_to(arrived.shard.hashes) {
                        return self.message(&arrived, &number, &packed.partition_key, &packed.data);
                    }
                    let shard = &arrived.shard.id;
                    let why = format!("its key {:?} belongs to another shard than {shard}", packed.partition_key);
                    Message { unusable: Some(why), ..Message::new(Payload::Raw(packed.data)) }
                        .with_source(format!("{shard}/{number}"))
                })),
            }
        }
        messages
    }

    fn message(
        &self,
        Arrived { shard, record, inserted }: &Arrived,
        sequence_number: &str,
        partition_key: &str,
        data: &Bytes,
    ) -> Message {
        let (shard, config) = (shard.id.as_str(), &self.config);
        let mut message = match &self.decoder {
            None => Message::new(config.format.payload(data.clone(), &config.decode)),
            Some(decoder) => {
                let record =
                    StreamRecord { shard, partition_key, sequence_number, arrived_at: record.arrived_at, data };
                let mut decoder = decoder.lock().unwrap_or_else(PoisonError::into_inner);
                match decoder.decode(&record) {
                    Ok(payload) => Message::new(payload),
                    Err(why) => Message { unusable: Some(why), ..Message::new(Payload::Raw(data.clone())) },
                }
            }
        };
        let fields = &config.fields;
        let arrived_at = fields.arrived_at.as_ref().map_or_default(|_| time(record.arrived_at));
        for (field, value) in [
            (&fields.shard, shard),
            (&fields.sequence_number, sequence_number),
            (&fields.partition_key, partition_key),
            (&fields.arrived_at, &arrived_at),
        ] {
            if let Some(field) = field {
                message = message.with_field(field, value);
            }
        }
        Message { inserted: Some(*inserted), ..message }.with_source(format!("{shard}/{sequence_number}"))
    }
}

impl Output for ToPipeline {
    fn commit(&self, id: String, taken: Taken, claim: Claim) -> BoxFuture<'static, Result<usize, Unsettled>> {
        let messages = self.messages(taken);
        if messages.is_empty() {
            // Nothing was packed in them.
            return future::ready(Ok(0)).boxed();
        }
        let input = self.input.clone();
        async move {
            // The rules see the stream as a whole. A shard has no part of its own there, since its keys move to
            // others when it is split or merged.
            let batch = Batch { messages, id: Some(id), partition: None, claim: Some(Arc::new(claim)) };
            match input.commit(batch).await {
                Ok(Ok(committed)) => Ok(committed.bytes),
                Ok(Err(_)) => Err(Unsettled::NotOurs),
                Err(_) => Err(Unsettled::Stopped),
            }
        }
        .boxed()
    }
}
