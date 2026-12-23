//! [`Pipeline`]: opened from a [`Config`], fed through its inputs.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use timelake::arrow::array::RecordBatch;
use timelake::{Lake, Table};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::commit::Committer;
use crate::config::{Config, InputConfig, PushConfig, TableConfig};
use crate::dead_letter::DeadLetters;
use crate::decode::Decoder;
use crate::destination::{Destination, LakeTable};
use crate::error::{Error, PushError, Result, WaitError};
use crate::gauge::Gauge;
use crate::payload::Batch;
use crate::receipt::{InFlight, Receipt};
use crate::stats::{Counters, Stats, add};
use crate::target::Target;
use crate::transform::Transform;
use crate::worker::{Accepted, Message, Preparer, Source, Worker};

/// A running pipeline. Cheap to clone; clones feed the same one.
///
/// Dropping every clone also ends it: what it holds is still committed, as long as the Tokio
/// runtime runs. [`Pipeline::close`] waits for that.
#[derive(Clone, Debug)]
pub struct Pipeline {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    inputs: Vec<Arc<str>>,
    /// `None` once the pipeline is closing.
    queue: Mutex<Option<mpsc::UnboundedSender<Message>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    gauge: Arc<Gauge>,
    in_flight: Arc<InFlight>,
    counters: Arc<Counters>,
}

impl Pipeline {
    /// Opens the lake at `config.warehouse` and starts the pipeline.
    pub async fn open(config: Config) -> Result<Self> {
        let Some(warehouse) = &config.warehouse else {
            return Err(Error::config("warehouse: the pipeline needs one"));
        };
        let lake = Lake::open(warehouse, config.storage.0.clone())?;
        Self::open_in(&lake, config).await
    }

    /// Starts the pipeline in an open lake; `config.warehouse` and `config.storage` aren't used.
    pub async fn open_in(lake: &Lake, config: Config) -> Result<Self> {
        let table = open_table(lake, &config.outputs.table).await?;
        let destination = Arc::new(LakeTable::new(table.clone()));
        Self::start(lake, config, &table, destination).await
    }

    /// Starts the pipeline for `table`, with its rows appended to `destination`.
    pub(crate) async fn start(
        lake: &Lake,
        config: Config,
        table: &Table,
        destination: Arc<dyn Destination>,
    ) -> Result<Self> {
        config.validate()?;
        if !config.buffer.commit_per_batch_id && !table.contract().dedup {
            return Err(Error::config(format!(
                "buffer.commit_per_batch_id: false needs a table with dedup on, and {} has it off: a batch sent again \
                 would be in it twice",
                table.name()
            )));
        }
        let preparer = preparer(lake, &config, table).await?;
        let dead_letters = DeadLetters::new(lake.clone(), config.dead_letter_table()?, config.name.clone());
        let counters = Arc::new(Counters::default());
        let (sender, queue) = mpsc::unbounded_channel();
        let inputs = preparer.sources.iter().map(|s| s.name.clone()).collect();
        let committer = Committer {
            pipeline: config.name,
            commit_per_batch_id: config.buffer.commit_per_batch_id,
            destination,
            dead_letters: Arc::new(dead_letters),
            counters: counters.clone(),
        };
        let worker = Worker {
            limits: config.buffer,
            max_batches: (config.limits.max_held_batches / 2).max(1),
            preparer: Arc::new(preparer),
            committer: Arc::new(committer),
            queue,
        };
        let shared = Shared {
            inputs,
            queue: Mutex::new(Some(sender)),
            worker: Mutex::new(Some(tokio::spawn(worker.run()))),
            gauge: Gauge::new(config.limits),
            in_flight: Arc::default(),
            counters,
        };
        Ok(Self { shared: Arc::new(shared) })
    }

    /// The input named `name`.
    pub fn input(&self, name: &str) -> Option<Input> {
        let index = self.shared.inputs.iter().position(|n| n.as_ref() == name)?;
        Some(Input { pipeline: self.clone(), index })
    }

    /// Hands a batch to the first input: see [`Input::push`].
    pub fn push(&self, batch: impl Into<Batch>) -> Result<Receipt, PushError> {
        self.accept(0, batch.into())
    }

    /// Commits everything accepted before the call, without waiting for the buffer's limits.
    pub async fn flush(&self) -> Result<(), WaitError> {
        let (sender, done) = oneshot::channel();
        self.send(Message::Flush(sender)).map_err(|_| WaitError::Stopped)?;
        done.await.map_err(|_| WaitError::Stopped)
    }

    /// Counts since the pipeline was opened, and what it holds now.
    pub fn stats(&self) -> Stats {
        let held = self.shared.gauge.held();
        Stats { held_batches: held.batches, held_bytes: held.bytes, ..self.shared.counters.snapshot() }
    }

    /// Refuses new batches, commits what the pipeline holds and stops it. After `limit` it stops
    /// at once: the batches left are not acknowledged, and the error says how many.
    pub async fn close(&self, limit: Duration) -> Result<()> {
        // The worker ends once it has taken everything from the queue.
        drop(self.shared.queue.lock().unwrap_or_else(PoisonError::into_inner).take());
        let worker = self.shared.worker.lock().unwrap_or_else(PoisonError::into_inner).take();
        let Some(mut worker) = worker else { return Ok(()) };
        let finish = async {
            let ended = (&mut worker).await;
            // Commits are done; this is for readers' shortcuts.
            timelake::flush().await;
            ended
        };
        match tokio::time::timeout(limit, finish).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            _ => {}
        }
        let batches = self.shared.gauge.held().batches;
        worker.abort();
        if batches == 0 { Ok(()) } else { Err(Error::Unfinished { batches, waited: limit }) }
    }

    fn accept(&self, input: usize, batch: Batch) -> Result<Receipt, PushError> {
        let Batch { payload, id } = batch;
        if let Some(receipt) = id.as_deref().and_then(|id| self.shared.in_flight.receipt(id)) {
            return Ok(receipt);
        }
        // Before any work on the batch: refusing has to stay cheap when there is too much of it.
        let share = self.shared.gauge.admit(payload.size()).inspect_err(|_| add(&self.shared.counters.refused, 1))?;
        let (receipt, reply) = match self.shared.in_flight.enter(id.as_deref()) {
            Ok(entered) => entered,
            Err(first) => return Ok(first),
        };
        let received_at = chrono::Utc::now().timestamp_micros();
        let batch = Accepted { input, id, payload, received_at, arrived: Instant::now(), share, reply };
        self.send(Message::Batch(batch))?;
        self.shared.counters.batches.fetch_add(1, Ordering::Relaxed);
        Ok(receipt)
    }

    fn send(&self, message: Message) -> Result<(), PushError> {
        let queue = self.shared.queue.lock().unwrap_or_else(PoisonError::into_inner);
        queue.as_ref().ok_or(PushError::Closed)?.send(message).map_err(|_| PushError::Closed)
    }
}

/// One of a pipeline's inputs.
#[derive(Clone, Debug)]
pub struct Input {
    pipeline: Pipeline,
    index: usize,
}

impl Input {
    /// Hands a batch to the pipeline, without waiting. A full pipeline refuses it
    /// ([`PushError::Full`]). An accepted batch is in memory only: a crash loses it until
    /// [`Receipt::committed`] returns.
    pub fn push(&self, batch: impl Into<Batch>) -> Result<Receipt, PushError> {
        self.pipeline.accept(self.index, batch.into())
    }

    /// Like [`Input::push`], but waits while the pipeline is full: for sources that can be read
    /// more slowly.
    pub async fn push_when_ready(&self, batch: impl Into<Batch>) -> Result<Receipt, PushError> {
        let batch = batch.into();
        loop {
            // Registered before trying, so a release in between isn't missed.
            let mut released = std::pin::pin!(self.pipeline.shared.gauge.released());
            released.as_mut().enable();
            match self.push(batch.clone()) {
                Err(PushError::Full { .. }) => released.await,
                done => return done,
            }
        }
    }
}

/// The output table, created if the configuration says how.
async fn open_table(lake: &Lake, config: &TableConfig) -> Result<Table> {
    let create = match (lake.table(&config.name).await, &config.create) {
        (Err(timelake::Error::NotFound(_)), Some(create)) => create,
        (Err(timelake::Error::NotFound(_)), None) => {
            let name = &config.name;
            return Err(Error::config(format!("outputs.table: {name} doesn't exist, and there is no `create`")));
        }
        (found, _) => return Ok(found?),
    };
    let schema = timelake::parse_schema(&create.schema)?;
    match lake.create_table(&config.name, &schema, create.options()).await {
        // Another instance created it first.
        Err(timelake::Error::AlreadyExists(_)) => Ok(lake.table(&config.name).await?),
        created => Ok(created?),
    }
}

/// The steps from a payload to the table's rows, tried on no rows first: a missing column or a
/// query that can't run is a mistake in the configuration, not in every record.
async fn preparer(lake: &Lake, config: &Config, table: &Table) -> Result<Preparer> {
    let push = [InputConfig::Push(PushConfig::default())];
    let inputs = if config.inputs.is_empty() { &push[..] } else { &config.inputs };
    let transform = (!config.processors.is_empty()).then(|| Transform::new(lake, &config.processors));
    let target = Target::new(table);
    let ingest_time = table.contract().ingest_time_column.as_deref();
    let mut sources = vec![];
    for input in inputs {
        let name = input.name();
        let decoder = Decoder::new(name, input.decode(), &table.schema(), ingest_time)?;
        if let Some(column) = decoder.unreadable() {
            return Err(Error::config(format!(
                "input {name:?}: required column {column:?} has a type records can't carry"
            )));
        }
        let mut schema = decoder.schema().clone();
        if let Some(transform) = &transform {
            schema = transform.output(schema).await.map_err(|why| Error::config(format!("input {name:?}: {why}")))?;
        }
        target
            .fit(&RecordBatch::new_empty(schema), 0)
            .map_err(|why| Error::config(format!("input {name:?}: its rows don't fit {}: {why}", table.name())))?;
        sources.push(Source { name: name.into(), decoder });
    }
    Ok(Preparer { sources, transform, target })
}

#[cfg(test)]
mod tests;
