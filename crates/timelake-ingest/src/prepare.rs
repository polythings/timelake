//! From an accepted batch to rows of the output table: decoding, the processors, and the fit to
//! the table.
//!
//! What can't be stored has to be traced to the record the client sent. A step judges rows
//! together, so when one fails, the decoded records are halved and every step runs again on each
//! half, until the records at fault are alone. That is right only if the processors make rows of
//! each record by itself: a total over half a batch is another total. With a query that looks at
//! several records, one that fails, or can't be decoded, rejects the whole batch.

use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, PoisonError, RwLock};

use futures::FutureExt;
use timelake::arrow::array::RecordBatch;
use timelake::{Lake, Table};
use tokio::time::Instant;

use crate::commit::{Origin, Ready};
use crate::config::{Config, InputConfig, PushConfig};
use crate::dead_letter::Letter;
use crate::decode::{self, Decoder, Place, Rejected, Whole, joined, together};
use crate::destination::AppendError;
use crate::error::{Error, Result, panic_message};
use crate::gauge::Share;
use crate::halves::Halves;
use crate::memory::{Budget, compact, held};
use crate::payload::{Batch, Message};
use crate::receipt::Reply;
use crate::room::Room;
use crate::rules::Rules;
use crate::slices::Slices;
use crate::stats::{Counters, add};
use crate::target::{Inserted, Refusal, Target};
use crate::transform::{Failure, Rows, Transform};

/// An accepted batch, not decoded yet.
#[derive(Debug)]
pub(crate) struct Accepted {
    pub input: usize,
    pub batch: Batch,
    /// When it arrived (µs since the epoch).
    pub received_at: i64,
    pub arrived: Instant,
    pub share: Share,
    pub reply: Reply,
}

/// The steps from a payload to rows, for the schema the output table has now. Another engine can
/// change it while the pipeline runs.
#[derive(Debug)]
pub(crate) struct Steps {
    lake: Lake,
    config: Config,
    counters: Arc<Counters>,
    current: RwLock<Arc<Preparer>>,
}

impl Steps {
    pub(crate) async fn new(lake: Lake, config: Config, counters: Arc<Counters>, table: &Table) -> Result<Self> {
        let current = Preparer::new(&lake, &config, &counters, table).await?;
        Ok(Self { lake, config, counters, current: RwLock::new(Arc::new(current)) })
    }

    pub(crate) fn current(&self) -> Arc<Preparer> {
        self.current.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// The rules for the schema `table` has, while batches are still read into the one that it had.
    pub(crate) async fn rules_on(&self, table: &Table) -> Result<Option<Arc<Rules>>, AppendError> {
        let rules = Rules::new(&self.lake, &self.config, &self.counters, table).await;
        rules.map(|rules| rules.map(Arc::new)).map_err(|e| match e {
            Error::Engine(e) => AppendError::Retry(e),
            e => AppendError::Never(e.to_string()),
        })
    }

    /// Reads batches into the schema `table` has from now on. Errs if the configuration doesn't
    /// work with it.
    pub(crate) async fn follow(&self, table: &Table) -> Result<(), String> {
        let current = self.current();
        if current.target.is_for(table) && current.rules.as_ref().is_none_or(|rules| rules.is_for(table)) {
            return Ok(());
        }
        let mut retry = self.counters.retry("read the lake for the table's new schema");
        let preparer = loop {
            match Preparer::new(&self.lake, &self.config, &self.counters, table).await {
                Ok(preparer) => break preparer,
                Err(Error::Config(why)) => return Err(format!("the schema of {} changed: {why}", table.name())),
                Err(e) => retry.after(e.to_string()).await,
            }
        };
        tracing::info!(pipeline = %self.counters.pipeline, table = %table.name(), "reading records into a new schema");
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(preparer);
        Ok(())
    }
}

/// One input: its name and how its records are read.
#[derive(Debug)]
struct Source {
    name: Arc<str>,
    decoder: Decoder,
    /// Whether the processors make rows of each of its records by itself.
    by_record: bool,
}

/// Turns accepted batches into rows of the output table.
#[derive(Debug)]
pub(crate) struct Preparer {
    sources: Vec<Source>,
    transform: Option<Transform>,
    pub target: Arc<Target>,
    pub rules: Option<Arc<Rules>>,
    max_bad_records: usize,
    counters: Arc<Counters>,
}

/// What came of records.
#[derive(Debug, Default)]
struct Prepared {
    rows: Vec<RecordBatch>,
    rejected: Vec<Rejected>,
    /// [`Decoded::ignored`](decode::Decoded::ignored).
    ignored: usize,
}

impl Preparer {
    /// The steps for `table`, tried on no rows first: a missing column or a query that can't run is
    /// a mistake in the configuration ([`Error::Config`]), not in every record.
    async fn new(lake: &Lake, config: &Config, counters: &Arc<Counters>, table: &Table) -> Result<Self> {
        let push = [InputConfig::Push(PushConfig::default())];
        let inputs = if config.inputs.is_empty() { &push[..] } else { &config.inputs };
        let transform = (!config.processors.is_empty()).then(|| Transform::new(lake, &config.processors));
        let target = Target::new(table);
        let mut sources = vec![];
        for input in inputs {
            let name = input.name();
            let wrong = |why: String| Error::config(format!("input {name:?}: {why}"));
            let decoder = Decoder::new(name, input.decode(), target.record_schema(), &config.limits)?;
            if let Some(column) = decoder.unreadable() {
                return Err(wrong(format!("required column {column:?} has a type records can't carry")));
            }
            if let Some(field) = decoder.unknown(input.fields()) {
                return Err(wrong(format!("fields: there is no column {field:?}")));
            }
            let (mut schema, mut by_record) = (decoder.schema().clone(), true);
            if let Some(transform) = &transform {
                (schema, by_record) = transform.output(schema).await.map_err(|failure| match failure {
                    Failure::Rows(why) => wrong(why),
                    Failure::Table(e) => Error::Engine((*e).into()),
                })?;
            }
            target
                .fit(&RecordBatch::new_empty(schema), Inserted::At(0))
                .map_err(|why| wrong(format!("its rows don't fit {}: {why}", table.name())))?;
            if !target.checks_times(by_record) {
                tracing::info!(
                    pipeline = %counters.pipeline, input = %name, table = %table.name(),
                    "times ahead of the clock aren't checked, since the processors need every record of a batch, and one \
                     such time would reject all of them; the table setting max-time-ahead sets a limit all the same"
                );
            }
            sources.push(Source { name: name.into(), decoder, by_record });
        }
        Ok(Self {
            sources,
            transform,
            target: Arc::new(target),
            rules: Rules::new(lake, config, counters, table).await?.map(Arc::new),
            max_bad_records: config.limits.max_bad_records,
            counters: counters.clone(),
        })
    }

    /// The inputs' names.
    pub(crate) fn inputs(&self) -> impl Iterator<Item = Arc<str>> + '_ {
        self.sources.iter().map(|s| s.name.clone())
    }

    /// Whatever is in the batch, something comes of it: rows, or records with the reason they are
    /// rejected. Only one that is too large, and can come in parts, stays unread. May hold up the thread until the
    /// batch gets its turn for more of `room`.
    pub(crate) async fn prepare(&self, batch: Accepted, room: Room) -> Ready {
        let Accepted { input, batch, received_at, mut share, reply, .. } = batch;
        let Batch { messages, id, partition, number, arrived, claim, too_large } = batch;
        let source = &self.sources[input];
        let began = Instant::now();
        let origin = Origin { input: source.name.clone(), id, partition, number, arrived, received_at, claim };
        let origin = Arc::new(origin);
        let in_parts = too_large.is_some();
        let prepared = if in_parts && messages.is_empty() {
            None
        } else {
            self.messages(source, &messages, &origin, &Arc::new(room), in_parts).await
        };
        let unread = too_large.filter(|_| prepared.is_none());
        let Prepared { rows, rejected, ignored } = prepared.unwrap_or_default();
        let letter = |rejected: Rejected| {
            let source = messages[rejected.message].source.clone();
            Letter { origin: origin.clone(), source, rejected }
        };
        let letters: Vec<_> = rejected.into_iter().map(letter).collect();
        share.resize(held(&rows) + letters.iter().map(Letter::size).sum::<usize>());
        let mut ready = Ready::new(origin, rows, letters, ignored, share, reply, self.target.clone());
        ready.unread = unread;
        self.counters.decoding.add(began.elapsed());
        ready
    }

    /// What comes of `messages`. They are read together, which costs less than one by one. When that
    /// fails, the halves are tried, until the messages at fault are alone: they only came together
    /// because they arrived at the same time. All of them share the memory that a batch may take. `None` if that is
    /// too little for all, and they come `in_parts` then.
    async fn messages(
        &self,
        source: &Source,
        messages: &[Message],
        origin: &Origin,
        room: &Arc<Room>,
        in_parts: bool,
    ) -> Option<Prepared> {
        let (mut done, mut failed, mut taken) = (vec![], vec![], 0);
        let mut halves = Halves::new(messages.len(), messages.len());
        while let Some(range) = halves.pop() {
            let some = &messages[range.clone()];
            let budget = Budget::after(taken, room.clone());
            match self.answer(source, some, origin, self.read(source, some, origin.received_at, budget)).await {
                Ok(prepared) => {
                    taken += held(&prepared.rows) + prepared.rejected.iter().map(Rejected::size).sum::<usize>();
                    done.push((range.start, prepared));
                }
                Err(whole) if !halves.split(&range) => failed.push((range.start, whole)),
                Err(_) => {}
            }
            if in_parts && room.exceeded() {
                return None;
            }
        }
        // Written last, or their texts would take the room of messages that can be stored.
        let mut budget = Budget::after(taken, room.clone());
        for (first, Whole { records, reason, ahead }) in failed {
            let text = || messages[first].payload.whole(&mut budget);
            let text = catch_unwind(AssertUnwindSafe(text))
                .unwrap_or_else(|panic| format!("can't be written: {}", panic_message(&*panic)).into());
            let rejected = vec![Rejected { ahead, ..Rejected::whole(0, records, &reason, text) }];
            done.push((first, Prepared { rejected, ..Prepared::default() }));
        }
        if in_parts && room.exceeded() {
            return None;
        }
        done.sort_unstable_by_key(|(first, _)| *first);
        let mut all = Prepared::default();
        for (first, Prepared { rows, rejected, ignored }) in done {
            all.rows.extend(rows);
            all.ignored += ignored;
            all.rejected.extend(rejected.into_iter().map(|r| Rejected { message: first + r.message, ..r }));
        }
        Some(all)
    }

    /// What `read` makes of `messages`, or why nothing can be. If reading panics, that is a mistake of
    /// ours, or of a library that reads what anyone may send. The next batch isn't affected, since
    /// nothing of this one is used again but its payload.
    async fn answer(
        &self,
        source: &Source,
        messages: &[Message],
        origin: &Origin,
        read: impl Future<Output = Result<Prepared, Whole>>,
    ) -> Result<Prepared, Whole> {
        AssertUnwindSafe(read).catch_unwind().await.unwrap_or_else(|panic| {
            let reason = format!("reading it panicked: {}", panic_message(&*panic));
            tracing::error!(pipeline = %self.counters.pipeline, input = %source.name, id = origin.id, "{reason}");
            add(&self.counters.panics, 1);
            let records = catch_unwind(AssertUnwindSafe(|| decode::count(messages))).unwrap_or(messages.len());
            Err(Whole { records, reason, ahead: false })
        })
    }

    async fn read(
        &self,
        source: &Source,
        messages: &[Message],
        received_at: i64,
        mut budget: Budget,
    ) -> Result<Prepared, Whole> {
        let mut decoded = source.decoder.decode(messages, received_at, &mut budget)?;
        let (count, ignored) = (decoded.count(), decoded.ignored);
        let (rows, mut rejected) = (std::mem::take(&mut decoded.rows), std::mem::take(&mut decoded.rejected));
        // Without records, or with messages only that are rejected as they are.
        let nothing = decoded.records.is_empty() && (source.by_record || rejected.iter().all(|r| r.record.is_none()));
        if nothing {
            return Ok(Prepared { rows: vec![], rejected, ignored });
        }
        let whole = |reason| Whole { records: count, reason, ahead: false };
        // Those of a source that says when it got them keep that time.
        let known = messages.iter().any(|message| message.inserted.is_some());
        let times: Option<Vec<_>> = known.then(|| {
            let time = |place: &Place| messages[place.message].inserted.unwrap_or(received_at);
            decoded.records.iter().map(time).collect()
        });
        let inserted = times.as_deref().map_or(Inserted::At(received_at), Inserted::Each);
        let rows = if source.by_record {
            let (rows, failed) = self.each(source, &rows, inserted).await;
            let mut groups = vec![];
            for (range, Refusal { reason, ahead }) in failed {
                let places = decoded.records_of(range.clone());
                // A dead letter says where its message is from, so it has records of one only.
                let alike: Vec<_> = places.chunk_by(|a, b| a.message == b.message).map(<[_]>::to_vec).collect();
                let reason = match (range.len(), alike.len()) {
                    // The lines of one point were told apart from the others.
                    (1, _) => reason,
                    (_, 1) => together(places.len(), reason),
                    (_, n) => format!("at least one of {} records in {n} messages: {reason}", places.len()),
                };
                groups.extend(alike.into_iter().map(|places| (places, reason.clone(), ahead)));
            }
            let places: Vec<_> = groups.iter().map(|(places, ..)| &places[..]).collect();
            let sent = source.decoder.records_at(messages, &places, &mut budget).map_err(whole)?;
            for ((places, reason, ahead), payload) in groups.iter().zip(sent) {
                rejected.push(Rejected { ahead: *ahead, ..Rejected::new(places[0], places.len(), reason, payload) });
            }
            rows
        } else if let Some(Rejected { record, reason, .. }) = rejected.first() {
            let position = record.map_or_default(|r| format!("record {r}: "));
            return Err(whole(format!("{position}{reason}; the processors need every record of a batch")));
        } else {
            let whole = |Refusal { reason, ahead }| Whole { records: count, reason, ahead };
            self.steps(source, rows, inserted).await.map_err(whole)?
        };
        Ok(Prepared { rows: compact(rows), rejected, ignored })
    }

    /// The table's rows made of the decoded `rows`, and the ranges that failed with the reason,
    /// both in order.
    async fn each(
        &self,
        source: &Source,
        rows: &[RecordBatch],
        inserted: Inserted<'_>,
    ) -> (Vec<RecordBatch>, Vec<(Range<usize>, Refusal)>) {
        let rows = Slices::new(rows);
        let (mut done, mut failed) = (vec![], vec![]);
        let mut halves = Halves::new(rows.len(), self.max_bad_records);
        while let Some(range) = halves.pop() {
            let inserted = match inserted {
                Inserted::Each(times) => Inserted::Each(&times[range.clone()]),
                at @ Inserted::At(_) => at,
            };
            match self.steps(source, rows.get(range.clone()), inserted).await {
                Ok(rows) => done.push((range.start, rows)),
                Err(reason) if !halves.split(&range) => failed.push((range, reason)),
                Err(_) => {}
            }
        }
        done.sort_unstable_by_key(|(start, _)| *start);
        failed.sort_unstable_by_key(|(range, _)| range.start);
        let done = done.into_iter().flat_map(|(_, rows)| rows).collect();
        (if failed.is_empty() { done } else { joined(done) }, failed)
    }

    /// Runs the processors over `rows` and fits the result to the table. An error is about the
    /// rows: a lake table that can't be read is tried again.
    async fn steps(
        &self,
        source: &Source,
        rows: Vec<RecordBatch>,
        inserted: Inserted<'_>,
    ) -> Result<Vec<RecordBatch>, Refusal> {
        let times = if let Inserted::Each(times) = inserted { Some(times.to_vec()) } else { None };
        let mut rows = Rows { rows, inserted: times };
        if let Some(transform) = &self.transform {
            let mut retry = self.counters.retry("read a table for a processor");
            rows = loop {
                match transform.apply(rows.clone()).await {
                    Ok(rows) => break rows,
                    Err(Failure::Rows(reason)) => return Err(reason.into()),
                    Err(Failure::Table(e)) => retry.after(format!("input {:?}: {e}", source.name)).await,
                }
            };
        }
        let mut first = 0;
        let fit = |batch: &RecordBatch| {
            let range = first..first + batch.num_rows();
            first = range.end;
            let inserted = rows.inserted.as_ref().map_or(inserted, |times| Inserted::Each(&times[range]));
            (batch.num_rows() > 0).then(|| {
                if self.target.checks_times(source.by_record) {
                    self.target.take(batch, inserted)
                } else {
                    Ok(self.target.fit(batch, inserted)?)
                }
            })
        };
        rows.rows.iter().filter_map(fit).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tempfile::TempDir;
    use timelake::TableOptions;

    use super::*;
    use crate::payload::Payload;

    /// The sender can't do anything about a panic, and would get it again with the same batch.
    #[tokio::test]
    async fn a_panic_is_a_reason_to_reject() {
        let dir = TempDir::new().unwrap();
        let warehouse = dir.path().display().to_string();
        let lake = Lake::open(&warehouse, HashMap::new()).unwrap();
        let schema = timelake::parse_schema("device:string").unwrap();
        let table = lake.create_table("iot.r", &schema, TableOptions::default()).await.unwrap();
        let yaml = format!("name: p\nwarehouse: {warehouse}\noutputs: {{table: {{name: iot.r}}}}");
        let counters = Arc::<Counters>::default();
        let preparer = Preparer::new(&lake, &Config::from_yaml(&yaml).unwrap(), &counters, &table).await.unwrap();

        let messages = [Message::new(Payload::Ndjson("{}\n{}".into()))];
        let origin = Origin { input: "push".into(), ..Origin::default() };
        let read = async { panic!("out of bounds") };
        let whole = preparer.answer(&preparer.sources[0], &messages, &origin, read).await.unwrap_err();
        assert_eq!(whole, Whole { records: 2, reason: "reading it panicked: out of bounds".into(), ahead: false });
        assert_eq!(counters.snapshot().panics, 1);
    }
}
