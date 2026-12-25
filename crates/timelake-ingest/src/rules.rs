//! Rules: what is looked for in the rows once they are committed (spec 36).
//!
//! After a commit, each rule goes through the rows of every series and compares them with what it
//! remembers of the series. What it remembers now is stored together with the events it found, the
//! events are written to their table, and only then are the batches acknowledged:
//!
//! ```text
//! rows → state with its events → events table → acknowledged
//! ```
//!
//! A process that ends between two of these leaves the batches unacknowledged. They come again. Rows
//! that the state has seen are left out then, and the events that were found in them are in the state,
//! from where whoever reads it writes them. Several processes can have the same state: only one can
//! store the next one, and the others look at their rows again.

mod check;
mod condition;
mod events;
mod journal;
mod located;
mod missing;
mod readings;
mod state;

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::datatypes::{FieldRef, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::datafusion::common::DFSchema;
use timelake::datafusion::execution::session_state::SessionState;
use timelake::{Lake, Session, Table, TableName};
use timelake_format::contract::duration_micros;

use self::check::Check;
use self::condition::Condition;
use self::events::Events;
use self::journal::Journal;
use self::missing::{Missing, MissingData};
use self::readings::{Found, ReadingRule};
use crate::config::{Config, RuleConfig, RuleKind};
use crate::destination::AppendError;
use crate::error::{Error, Result, panic_message};
use crate::stats::{Counters, add};

/// The part of the state for rows whose source has no partitions, and the one for missing data.
/// The names of partitions begin with a letter or a digit, so none can have these.
pub(crate) const WHOLE: &str = "_all";
const MISSING: &str = "_missing_data";

/// How often in a row other processes may store the state of a part first, before it is reported.
const REFUSALS: u32 = 20;

/// A pipeline's rules, for the schema its table has now.
#[derive(Debug)]
pub(crate) struct Rules {
    lake: Lake,
    source: TableName,
    schema: SchemaRef,
    /// The columns of the series key, and the time.
    keys: Vec<usize>,
    time: usize,
    readings: Vec<ReadingRule>,
    missing: Option<Missing>,
    events: Events,
    journal: Journal,
    /// `limits.max_rule_series`.
    most_series: usize,
    counters: Arc<Counters>,
}

/// What came of looking at rows.
#[derive(Debug, PartialEq, Eq)]
enum Looked {
    /// What the rules remember of the rows is stored, and so are the events that they found.
    Stored { events: usize },
    /// Another process has stored a state meanwhile. Nothing came of this, and it has to be done again.
    Refused,
}

impl Rules {
    /// The rules of `config` on `table`, if it has any. Errs if one can't work with the table's
    /// columns, or the events table can't take their events ([`Error::Config`]).
    pub(crate) async fn new(
        lake: &Lake,
        config: &Config,
        counters: &Arc<Counters>,
        table: &Table,
    ) -> Result<Option<Self>> {
        if config.rules.is_empty() {
            return Ok(None);
        }
        let (schema, contract) = (table.schema(), table.contract());
        let Some(time) = &contract.time_column else {
            return Err(Error::config(format!("rules: they go by time, and {} has no time column", table.name())));
        };
        let position = |name: &String| {
            let found = schema.index_of(name).ok().filter(|i| !schema.field(*i).data_type().is_nested());
            found.ok_or_else(|| Error::config(format!("rules: they can't use the column {name:?} of {}", table.name())))
        };
        let keys = contract.series_key.iter().map(position).collect::<Result<Vec<_>>>()?;
        let key_fields: Vec<FieldRef> = keys.iter().map(|key| schema.fields()[*key].clone()).collect();
        let events = config.events_table()?;
        let events = Events::new(lake.clone(), events, &config.name, table.name(), &key_fields, &config.rules)?;
        events.check().await?;
        let compiler = Compiler { state: Session::new(lake.clone()).context().state(), schema: schema.clone() };
        let mut readings = vec![];
        for (index, rule) in config.rules.iter().enumerate() {
            readings.extend(compiler.reading_rule(index, rule).map_err(|why| wrong(rule, &why))?);
        }
        Ok(Some(Self {
            lake: lake.clone(),
            source: table.name().clone(),
            time: position(time)?,
            keys,
            readings,
            missing: compiler.missing(&config.rules, &contract.series_key, time)?,
            journal: Journal::of(table, &config.name, events.log(), counters.clone())?,
            events,
            most_series: config.limits.max_rule_series,
            counters: counters.clone(),
            schema,
        }))
    }

    /// Whether these are the rules for `table`, and not for one that had its name before.
    pub(crate) fn is_for(&self, table: &Table) -> bool {
        self.journal.is_for(table)
    }

    /// Looks at committed `rows`, in the order they arrived, and stores what the rules found and what
    /// they remember. `part` is the partition of the source that the rows came from. Returns whether
    /// there are events, which [`Rules::publish`] has to write to their table then. On an error this
    /// has to be done again.
    pub(crate) async fn watch(&self, part: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        if self.readings.is_empty() {
            return Ok(false);
        }
        let mut refused = 0;
        loop {
            match self.look(&self.journal, part, rows).await? {
                Looked::Stored { events } => return Ok(events > 0),
                Looked::Refused => again(part, &mut refused).await?,
            }
        }
    }

    /// Goes on from the state that `journal` has of `part`.
    async fn look(&self, journal: &Journal, part: &str, rows: &[RecordBatch]) -> Result<Looked, AppendError> {
        let mut known = journal.read(part).await?;
        let looked = catch_unwind(AssertUnwindSafe(|| {
            let found = self.look_at(rows, &mut known.state, Utc::now().timestamp_micros())?;
            Ok::<_, ArrowError>((self.events.rows(&found.located, &found.events)?, found))
        }));
        let looked = match looked {
            Ok(looked) => looked.map_err(|e| e.to_string()),
            Err(panic) => Err(format!("it panicked: {}", panic_message(&*panic))),
        };
        let (rows_of_events, Found { located, events, skipped, failed }) = match looked {
            Ok(found) => found,
            // It would be the same the next time, and the rows are in the table. They are acknowledged,
            // or a mistake in the rules would keep the pipeline from storing anything.
            Err(why) => {
                tracing::error!(pipeline = %self.counters.pipeline, "the rules can't look at a commit: {why}");
                add(&self.counters.rule_errors, rows.iter().map(RecordBatch::num_rows).sum());
                return Ok(Looked::Stored { events: 0 });
            }
        };
        if skipped == located.times.len() {
            journal.keep(part, known);
        } else {
            self.forget(known.state.shrink(self.most_series));
            if !journal.write(part, known, rows_of_events).await? {
                return Ok(Looked::Refused);
            }
        }
        add(&self.counters.rule_skips, skipped);
        add(&self.counters.rule_errors, failed);
        Ok(Looked::Stored { events: events.len() })
    }

    /// Writes the events of the newest state of `part` to their table, if they aren't there yet.
    pub(crate) async fn publish(&self, part: &str) -> Result<(), AppendError> {
        self.journal.publish(part).await
    }

    /// Writes the events that a process left which ended before it got to that. Those of a named part
    /// come with its next rows, which the source sends again: they weren't acknowledged.
    pub(crate) async fn publish_left(&self) -> Result<(), AppendError> {
        self.publish(WHOLE).await?;
        self.publish(MISSING).await
    }

    /// How often to look for missing data, if a rule does.
    pub(crate) fn sweeps_every(&self) -> Option<Duration> {
        self.missing.as_ref().map(|missing| missing.every)
    }

    /// Looks for series without new rows. A series counts as heard of at `from` (µs) at the latest,
    /// so that nothing is reported for the time in which the pipeline didn't run.
    pub(crate) async fn sweep(&self, from: i64) -> Result<(), AppendError> {
        let Some(missing) = &self.missing else { return Ok(()) };
        let mut refused = 0;
        loop {
            let mut known = self.journal.read(MISSING).await?;
            // After the state, so that nothing in there is newer.
            let newest = missing.newest(&Session::new(self.lake.clone()), &self.source).await?;
            let before = known.state.clone();
            let found = missing.look_at(&newest, &mut known.state, from, Utc::now().timestamp_micros());
            let events = found.and_then(|(located, events)| self.events.rows(&located, &events));
            let events = events.map_err(timelake::Error::from)?;
            self.forget(known.state.shrink(self.most_series));
            if known.state == before {
                self.journal.keep(MISSING, known);
                return Ok(());
            }
            if self.journal.write(MISSING, known, events).await? {
                return self.publish(MISSING).await;
            }
            again(MISSING, &mut refused).await?;
        }
    }

    /// Says that incidents were forgotten, which means that they are never cleared.
    fn forget(&self, incidents: usize) {
        if incidents > 0 {
            let most = self.most_series;
            tracing::warn!(
                pipeline = %self.counters.pipeline,
                "{incidents} open incidents are forgotten: there are more than {most} series (limits.max_rule_series)"
            );
        }
    }
}

/// Another process has stored a state of `part` first, as it is bound to happen sometimes. Waits for a
/// moment, so that not the same one comes first again.
async fn again(part: &str, refused: &mut u32) -> Result<(), AppendError> {
    *refused += 1;
    if *refused == REFUSALS {
        let why = format!("other processes stored the rules' state of {part} first, {REFUSALS} times in a row");
        return Err(timelake::Error::Invalid(why).into());
    }
    tokio::time::sleep(Duration::from_millis(rand::random_range(0..200))).await;
    Ok(())
}

fn wrong(rule: &RuleConfig, why: &str) -> Error {
    Error::config(format!("rule {:?}: {why}", rule.name))
}

/// Makes rules for the columns of a table.
struct Compiler {
    state: SessionState,
    schema: SchemaRef,
}

impl Compiler {
    fn condition(&self, key: &str, sql: &str) -> Result<Condition, String> {
        let schema = DFSchema::try_from(self.schema.clone()).map_err(|e| e.to_string())?;
        Condition::new(&self.state, &schema, sql).map_err(|why| format!("{key}: {why}"))
    }

    /// A column whose values can be compared.
    fn number(&self, name: &str) -> Result<usize, String> {
        let position = self.schema.index_of(name).map_err(|_| format!("the table has no column {name:?}"))?;
        match self.schema.field(position).data_type() {
            data_type if data_type.is_numeric() => Ok(position),
            data_type => Err(format!("the column {name:?} has the type {data_type}, which isn't a number")),
        }
    }

    fn filter(&self, rule: &RuleConfig) -> Result<Option<Condition>, String> {
        rule.filter.as_ref().map(|sql| self.condition("where", sql)).transpose()
    }

    /// `rule`, unless it is about missing data.
    fn reading_rule(&self, index: usize, rule: &RuleConfig) -> Result<Option<ReadingRule>, String> {
        let (column, conditions, check) = match &rule.kind {
            RuleKind::Range(range) => (Some(&range.column), None, Check::from(range)),
            RuleKind::RateOfChange(rate) => (Some(&rate.column), None, Check::from(rate)),
            RuleKind::Flatline(flat) => (Some(&flat.column), None, Check::from(flat)),
            RuleKind::Sql(sql) => {
                let when = self.condition("sql.when", &sql.when)?;
                let clear = sql.clear_when.as_ref().map(|clear| self.condition("sql.clear_when", clear)).transpose()?;
                (sql.column.as_ref(), Some((when, clear)), Check::from(sql))
            }
            RuleKind::MissingData(_) => return Ok(None),
        };
        let column = column.map(|name| self.number(name)).transpose()?;
        let (name, filter) = (rule.name.as_str().into(), self.filter(rule)?);
        Ok(Some(ReadingRule { index, name, filter, column, conditions, check }))
    }

    /// Those of `rules` that are about missing data.
    fn missing(&self, rules: &[RuleConfig], keys: &[String], time: &String) -> Result<Option<Missing>> {
        let about = |rule: &RuleConfig| match &rule.kind {
            RuleKind::MissingData(missing) => Some(missing.clone()),
            _ => None,
        };
        let Some(every) = rules.iter().filter_map(about).map(|missing| missing.check_every).min() else {
            return Ok(None);
        };
        // Only the columns that are used are read: once to learn which these are, and then for them.
        let mut used: BTreeSet<String> = keys.iter().chain([time]).cloned().collect();
        for rule in rules.iter().filter(|rule| about(rule).is_some()) {
            let filter = self.filter(rule).map_err(|why| wrong(rule, &why))?;
            used.extend(filter.iter().flat_map(Condition::columns));
        }
        let fields = self.schema.fields().iter().filter(|f| used.contains(f.name())).cloned().collect::<Vec<_>>();
        let few = Self { state: self.state.clone(), schema: Arc::new(Schema::new(fields)) };
        let mut compiled = vec![];
        for (index, rule) in rules.iter().enumerate() {
            let Some(missing) = about(rule) else { continue };
            let filter = few.filter(rule).map_err(|why| wrong(rule, &why))?;
            let after = duration_micros(missing.after);
            compiled.push(MissingData { index, name: rule.name.as_str().into(), filter, after });
        }
        let position = |name: &String| few.schema.index_of(name).map_err(timelake::Error::from);
        let keys = keys.iter().map(position).collect::<Result<_, _>>()?;
        Ok(Some(Missing { rules: compiled, every, keys, time: position(time)?, schema: few.schema }))
    }
}

#[cfg(test)]
mod tests;
