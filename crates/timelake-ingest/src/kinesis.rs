//! The Kinesis input: a stream's records go to the table in the order of their shards. Which of them are a
//! batch, and how far the table is, is in small files next to the table, so that a process can go on where
//! another one ended.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use futures::FutureExt;
use futures::future::{self, BoxFuture};
use tokio::time::Instant;

use self::api::Api;
use self::follow::{Claim, Follower, Output, Settings, Unsettled};
use self::packed::unpack;
use self::positions::{Clock, From, Journal, Name};
use self::reading::{Arrived, Gap, Pace, Taken, time};
use self::stream::Record;
use crate::commit;
use crate::config::{KinesisConfig, OnGap, StreamStart};
use crate::error::{Error, Result};
use crate::numbered::Numbered;
use crate::payload::{Batch, Message, Payload};
use crate::pipeline::{Input, LeftAlone, Pipeline};

mod api;
mod follow;
mod kept;
mod packed;
mod positions;
mod reading;
mod report;
mod stream;

#[cfg(test)]
mod fake;
#[cfg(test)]
mod model;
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
/// use serde_json::json;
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
///         let row = json!({ "device_id": record.partition_key, "time": time, "value": value });
///         Ok(Payload::Json(row.to_string().into()))
///     }
/// }
///
/// // It has one input, with `decode: {time_unit: ms}`.
/// let config = Config::read("pipeline.yaml")?;
/// let InputConfig::Kinesis(stream) = config.inputs[0].clone() else { return Err("no stream".into()) };
/// let pipeline = Pipeline::open(config).await?;
/// let reader = KinesisReader::new(&pipeline, stream)?.with_decoder(Sensor);
/// reader.run(async { tokio::signal::ctrl_c().await.unwrap_or_default() }).await?;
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
        let fields = config.fields.names().map(|field| field.map(Into::into));
        let output = ToPipeline { input, config: Arc::new(config), fields, decoder: None };
        Ok(Self { stream: Arc::new(stream), output, clock: Clock::system() })
    }

    /// Gives every record to `decoder`, instead of reading it as `format` says.
    #[must_use]
    pub fn with_decoder(mut self, decoder: impl RecordDecoder + 'static) -> Self {
        self.output.decoder = Some(Arc::new(Mutex::new(Decoding { decoder, done: HashMap::new(), last: None })));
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

/// About what a packed record takes in memory on its way to the table, besides its data.
const PACKED_TAKES: usize = 400;

/// The way into a pipeline.
#[derive(Clone)]
struct ToPipeline {
    input: Input,
    config: Arc<KinesisConfig>,
    /// The fields for the shard, the sequence number, the partition key, and the time of arrival.
    fields: [Option<Arc<str>>; 4],
    decoder: Option<Arc<Mutex<Decoding>>>,
}

/// A decoder of somebody's own, and what it made of the records on their way to the table, by their sources. A batch
/// that is too large comes again in parts, and one that is in the table comes again if the files of positions can't be
/// written then. The decoder still gets each record once, unless another process has read the stream in between.
struct Decoding<D: ?Sized = dyn RecordDecoder> {
    done: HashMap<Arc<str>, Result<Payload, String>>,
    /// The last batch, and the sources of its records, unless it comes again in parts. Once another one comes, it is in
    /// the table, and the files say so.
    last: Option<(String, Vec<Arc<str>>)>,
    decoder: D,
}

impl<D: RecordDecoder + ?Sized> Decoding<D> {
    /// Forgets the records of the last batch, unless `batch` is the same.
    fn begin(&mut self, batch: &str) {
        for source in self.last.take_if(|(last, _)| last != batch).into_iter().flat_map(|(_, sources)| sources) {
            self.done.remove(&source);
        }
    }
}

impl ToPipeline {
    /// Whoever looks for records that are missing finds the reason with the dead letters.
    fn gaps(taken: &Taken) -> Vec<Message> {
        let gap = |gap: &Gap| {
            let message = Message { unusable: Some(gap.to_string()), ..Message::new(Payload::Raw(Bytes::new())) };
            if let Some(shard) = &gap.shard { message.with_source(shard.as_str()) } else { message }
        };
        taken.gaps.iter().map(gap).collect()
    }

    /// The records of `taken` as they were sent, none of which can be read because of `why`.
    fn refused(taken: &Taken, why: &str) -> Vec<Message> {
        let mut messages = Self::gaps(taken);
        messages.extend(taken.records.iter().map(|Arrived { shard, record, .. }| {
            Message {
                unusable: Some(why.into()),
                ..Message::new(Payload::Raw(record.data.clone()))
                    .with_source(format!("{}/{}", shard.id, record.sequence_number))
            }
        }));
        messages
    }

    /// What `taken` holds, or why that is too much: a few bytes can be a packed record, and each takes far more than
    /// that before anybody has read it.
    fn messages(&self, taken: &Taken) -> Result<Vec<Message>, String> {
        let limit = self.input.place().memory;
        let (most, mut count) = (limit / PACKED_TAKES, 0_usize);
        let unpack = |arrived: &Arrived| {
            let packed = unpack(&arrived.record.data, most.saturating_sub(count))?;
            count += packed.as_ref().map_or_else(|count| *count, Vec::len);
            packed.ok()
        };
        let unpacked: Vec<_> = taken.records.iter().map(unpack).collect();
        if count > most {
            return Err(format!(
                "{count} records are packed in it, and take more than {limit} bytes in memory (limits.max_held_bytes)"
            ));
        }
        let mut messages = Self::gaps(taken);
        for (arrived, unpacked) in taken.records.iter().zip(unpacked) {
            match unpacked {
                None => {
                    let Record { sequence_number, partition_key, data, .. } = &arrived.record;
                    messages.push(self.message(arrived, sequence_number, partition_key.as_str().into(), data));
                }
                Some(packed) => messages.extend(packed.into_iter().enumerate().map(|(n, packed)| {
                    let number = format!("{}/{n}", arrived.record.sequence_number);
                    if packed.belongs_to(arrived.shard.hashes) {
                        return self.message(arrived, &number, packed.partition_key, &packed.data);
                    }
                    let shard = &arrived.shard.id;
                    let why = format!("its key {:?} belongs to another shard than {shard}", packed.partition_key);
                    Message { unusable: Some(why), ..Message::new(Payload::Raw(packed.data)) }
                        .with_source(format!("{shard}/{number}"))
                })),
            }
        }
        Ok(messages)
    }

    fn message(
        &self,
        Arrived { shard, record, inserted }: &Arrived,
        sequence_number: &str,
        partition_key: Arc<str>,
        data: &Bytes,
    ) -> Message {
        let (shard, config) = (shard.id.as_str(), &self.config);
        let source: Arc<str> = format!("{shard}/{sequence_number}").into();
        let mut message = match &self.decoder {
            None => Message::new(config.format.payload(data.clone(), &config.decode)),
            Some(decoder) => {
                let record = StreamRecord {
                    shard,
                    partition_key: &partition_key,
                    sequence_number,
                    arrived_at: record.arrived_at,
                    data,
                };
                let Decoding { decoder, done, .. } = &mut *decoder.lock().unwrap_or_else(PoisonError::into_inner);
                let decode = || {
                    let began = Instant::now();
                    let decoded = decoder.decode(&record);
                    self.input.decoded(began.elapsed());
                    decoded
                };
                match done.entry(source.clone()).or_insert_with(decode).clone() {
                    Ok(payload) => Message::new(payload),
                    Err(why) => Message { unusable: Some(why), ..Message::new(Payload::Raw(data.clone())) },
                }
            }
        };
        let [of_shard, of_sequence_number, of_partition_key, of_arrival] = &self.fields;
        let fields = [
            of_shard.as_ref().map(|field| (field, shard.into())),
            of_sequence_number.as_ref().map(|field| (field, sequence_number.into())),
            // Many records that are packed in one can have the same key.
            of_partition_key.as_ref().map(|field| (field, partition_key)),
            of_arrival.as_ref().map(|field| (field, time(record.arrived_at).into())),
        ];
        for (field, value) in fields.into_iter().flatten() {
            message = message.with_field(field.clone(), value);
        }
        Message { inserted: Some(*inserted), ..message }.with_source(source)
    }

    /// The decoder, if there is one of somebody's own.
    fn decoding(&self) -> Option<MutexGuard<'_, Decoding>> {
        Some(self.decoder.as_ref()?.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Output for ToPipeline {
    fn last_number(&self) -> BoxFuture<'static, u64> {
        let input = self.input.clone();
        async move { input.last_number().await }.boxed()
    }

    fn forget(&self) {
        if let Some(mut decoding) = self.decoding() {
            (decoding.done, decoding.last) = (HashMap::new(), None);
        }
    }

    fn commit(&self, batch: Name, taken: Arc<Taken>, claim: Claim) -> BoxFuture<'static, Result<usize, Unsettled>> {
        let in_parts = taken.records.len() > 1;
        if let Some(mut decoding) = self.decoding() {
            decoding.begin(&batch.id);
        }
        let messages = match self.messages(&taken) {
            // Nothing was packed in them.
            Ok(messages) if messages.is_empty() => return future::ready(Ok(0)).boxed(),
            Ok(messages) => messages,
            // The table can have it, from a time with a higher limit. If not, it comes in parts.
            Err(_) if in_parts => vec![],
            Err(why) => Self::refused(&taken, &why),
        };
        if let Some(mut decoding) = self.decoding() {
            let sources = messages.iter().filter_map(|message| message.source.clone()).collect();
            decoding.last = Some((batch.id.clone(), sources));
        }
        let arrived = taken.arrived();
        let this = self.clone();
        async move {
            // The rules see the stream as a whole. A shard has no part of its own there, since its keys move to
            // others when it is split or merged.
            let (name, held) = (batch.clone(), Arc::new(claim.clone()) as Arc<dyn commit::Claim>);
            let batch = Batch::from_iter(messages).with_id(batch.id);
            let batch = Batch { claim: Some(held), number: Some(name.number), arrived, ..batch };
            let done = this.input.commit(batch, in_parts).await;
            if let Some(mut decoding) = this.decoding().filter(|_| matches!(done, Ok(Err(LeftAlone::TooLarge)))) {
                decoding.last = None;
            }
            match done {
                Ok(Ok(committed)) => Ok(committed.bytes),
                Ok(Err(LeftAlone::NotOurs)) => Err(Unsettled::NotOurs),
                Ok(Err(LeftAlone::TooLarge)) => Err(Unsettled::TooLarge),
                // The pipeline has the new one by now, and the records are still here.
                Ok(Err(LeftAlone::SchemaChanged)) => this.commit(name, taken, claim).await,
                Err(_) => Err(Unsettled::Stopped),
            }
        }
        .boxed()
    }
}
