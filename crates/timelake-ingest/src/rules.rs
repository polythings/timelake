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
mod skipped;
mod state;
mod stored;
mod telling;
mod waits;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use timelake::arrow::array::RecordBatch;
use timelake::arrow::datatypes::{FieldRef, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::datafusion::common::DFSchema;
use timelake::{Lake, Session, Table, TableName};
use timelake_format::contract::duration_micros;
use uuid::Uuid;

use self::check::Check;
use self::condition::Condition;
use self::events::Event;
pub(crate) use self::events::{Events, NAMESPACE};
use self::journal::{Journal, RowsFile};
use self::missing::{Missing, MissingData, Silent};
use self::readings::{AGAIN, Commit, Found, ReadingRule};
pub(crate) use self::skipped::Otherwise;
use self::state::{Forgotten, State, Whole};
use self::telling::Telling;
use crate::config::{Config, LateRows, RuleConfig, RuleKind};
use crate::destination::AppendError;
use crate::error::{Error, Result, panic_message};
use crate::stats::{Counters, SkippedCommits, add};

/// The part of the state for rows whose source has no partitions, and the one for missing data.
/// The names of partitions begin with a letter or a digit, so none can have these.
pub(crate) const WHOLE: &str = "_all";
const MISSING: &str = "_missing_data";

/// How often in a row other processes may store the state of a part first, before it is reported.
const REFUSALS: u32 = 20;

/// How long a file with rows is left alone that no state refers to. Its writer stores such a state right after it.
const STAYS: TimeDelta = TimeDelta::days(1);

/// A pipeline's rules, for the schema its table has now.
#[derive(Debug)]
pub(crate) struct Rules {
    lake: Lake,
    source: TableName,
    schema: SchemaRef,
    /// The columns that name what rules look at by itself. The first ones are those of the series key, for a series,
    /// and the others are for groups of series.
    groupings: Vec<Vec<usize>>,
    time: usize,
    /// All columns but the insertion time.
    values: Vec<usize>,
    readings: Vec<ReadingRule>,
    missing: Option<Missing>,
    unusable: Vec<Unusable>,
    /// Also if none of the rules about missing data works with the table's columns now.
    sweeps_every: Option<Duration>,
    events: Events,
    journal: Journal,
    /// The names of all rules, and of those about missing data.
    names: HashSet<Arc<str>>,
    /// `limits.max_rule_series`.
    most_series: usize,
    /// `limits.max_occurrences`.
    most_occurrences: usize,
    /// For all series of a part together.
    all_occurrences: usize,
    /// For each part of the source that this process has looked at: when the clock changes something next (µs).
    due: Mutex<HashMap<String, i64>>,
    /// For each of these parts, the number of the state that this is about.
    looked_at: Mutex<HashMap<String, u64>>,
    /// Since when this process has done what it is time for (µs). Rows that were waiting for that get some time to
    /// arrive. `i64::MIN` before.
    from: AtomicI64,
    /// For each part, the newest state that was there when somebody looked at all of them.
    seen: Mutex<BTreeMap<String, Seen>>,
    /// The parts whose failed commits this process has tried again.
    tried: Mutex<HashSet<String>>,
    /// Old files with rows that a state refers to.
    used: Mutex<HashSet<String>>,
    counters: Arc<Counters>,
}

/// A rule that can't work with the columns the table has now.
#[derive(Debug)]
struct Unusable {
    /// Its position in the configuration.
    index: usize,
    name: Arc<str>,
    is_about_groups: bool,
    /// Whether it would look at the rows of a commit.
    misses_rows: bool,
    telling: Telling,
}

/// The state of a part when somebody looked at all of them.
#[derive(Clone, Copy, Debug)]
struct Seen {
    /// The number of its file.
    newest: u64,
    /// Whether this process knows what it waits for.
    looked: bool,
}

/// What the rules look at.
#[derive(Clone, Copy)]
struct Look<'a> {
    /// Committed rows in the order they arrived. Without any, only the clock can change something.
    rows: &'a [RecordBatch],
    /// The ids that they were appended under.
    batches: &'a [Arc<str>],
    /// What the clock says (µs).
    now: i64,
    /// A wait begins then at the earliest (µs).
    from: i64,
    /// Whether to look again at every commit that a rule failed on.
    retry: Option<Otherwise>,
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
    /// The rules of `config` on `table`, if it has any, with a table for their events. Errs if one can't work with the
    /// table's columns and never could, or the events table can't take their events ([`Error::Config`]). One that worked
    /// with columns the table had before is left out, and [`Stats::failing_rules`](crate::Stats::failing_rules) says why.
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
        let values =
            schema.fields().iter().enumerate().filter(|(_, f)| Some(f.name()) != contract.ingest_time_column.as_ref());
        let values = values.map(|(position, _)| position).collect();
        let key_fields: Vec<FieldRef> = keys.iter().map(|key| schema.fields()[*key].clone()).collect();
        let sweeps = config.rules.iter().filter_map(|rule| match &rule.kind {
            RuleKind::MissingData(missing) => Some(missing.check_every),
            _ => None,
        });
        let sweeps_every = sweeps.min();
        let events = config.events_table()?;
        let events = Events::new(lake.clone(), events, counters, table.name(), &key_fields, &config.rules)?;
        let compiler = Compiler {
            session: Session::new(lake.clone()),
            schema: schema.clone(),
            settle: config.buffer.max_age.saturating_mul(2),
        };
        let mut working = vec![];
        let (mut unusable, mut failing) = (vec![], BTreeMap::new());
        for (index, rule) in config.rules.iter().enumerate() {
            let Err(why) = compiler.try_on(rule) else {
                working.push((index, rule));
                continue;
            };
            let worked = |schema| compiler.for_schema(schema).try_on(rule).is_ok();
            if !table.earlier_schemas()?.into_iter().any(worked) {
                return Err(wrong(rule, &why));
            }
            unusable.push(Unusable {
                index,
                name: rule.name.as_str().into(),
                is_about_groups: per(rule, &contract.series_key).is_ok_and(|per| per.is_some()),
                misses_rows: !matches!(rule.kind, RuleKind::MissingData(_)),
                telling: Compiler::telling(rule),
            });
            failing.insert(rule.name.clone(), why);
        }
        let (mut readings, mut groupings) = (vec![], vec![keys]);
        for (index, rule) in &working {
            let per = per(rule, &contract.series_key).map_err(|why| wrong(rule, &why))?;
            let grouping = match per.map(|per| per.iter().map(position).collect::<Result<Vec<_>>>()).transpose()? {
                None => 0,
                Some(per) => groupings.iter().skip(1).position(|known| *known == per).map_or_else(
                    || {
                        groupings.push(per);
                        groupings.len() - 1
                    },
                    |known| known + 1,
                ),
            };
            readings.extend(compiler.reading_rule(*index, rule, grouping).map_err(|why| wrong(rule, &why))?);
        }
        let rules = Self {
            lake: lake.clone(),
            source: table.name().clone(),
            time: position(time)?,
            groupings,
            values,
            readings,
            missing: compiler.missing(&working, &contract.series_key, time, config.limits.max_rule_series)?,
            unusable,
            sweeps_every,
            journal: Journal::of(table, &config.name, events.log(), counters.clone())?,
            events,
            names: config.rules.iter().map(|rule| rule.name.as_str().into()).collect(),
            most_series: config.limits.max_rule_series,
            most_occurrences: config.limits.max_occurrences,
            all_occurrences: config.limits.all_occurrences(),
            due: Mutex::default(),
            looked_at: Mutex::default(),
            from: AtomicI64::new(i64::MIN),
            seen: Mutex::default(),
            tried: Mutex::default(),
            used: Mutex::default(),
            counters: counters.clone(),
            schema,
        };
        // Boxed, or everything that opens a pipeline would have this large future in its own.
        Box::pin(rules.events.create_table()).await?;
        counters.failing_rules(failing);
        Ok(Some(rules))
    }

    /// Whether a rule looks at the rows of a commit, or would if the table had its columns.
    pub(crate) fn look_at_rows(&self) -> bool {
        !self.readings.is_empty() || self.miss_rows().next().is_some()
    }

    /// The rules that would look at the rows of a commit if the table had their columns.
    fn miss_rows(&self) -> impl Iterator<Item = &Arc<str>> {
        self.unusable.iter().filter(|rule| rule.misses_rows).map(|rule| &rule.name)
    }

    /// The rows of a batch that was sent again and accepted at `received_at` (µs), as the table has them: `stored`,
    /// or `None` if they can't be told from others. In the order of `sent`, which `stored` has lost.
    pub(crate) fn as_stored(
        &self,
        sent: &[RecordBatch],
        stored: Option<&[RecordBatch]>,
        received_at: i64,
    ) -> Vec<RecordBatch> {
        let found = guarded(|| match stored {
            Some(stored) => self.found_again(sent, stored, received_at),
            None => self.with_times_of_their_own(sent, received_at),
        });
        found.unwrap_or_else(|why| {
            tracing::error!(
                pipeline = %self.counters.pipeline,
                "the rules look at a batch as it was sent again, and not as the table has it: {why}"
            );
            sent.to_vec()
        })
    }

    /// Whether these are the rules for `table`, and not for one that had its name before.
    pub(crate) fn is_for(&self, table: &Table) -> bool {
        self.journal.is_for(table)
    }

    /// Looks at committed `rows`, in the order they arrived, and stores what the rules found and what
    /// they remember. `part` is the partition of the source that the rows came from, and `batches` are the ids
    /// that they were appended under. Returns whether there are events, which [`Rules::publish`] has to write
    /// to their table then. On an error this has to be done again.
    pub(crate) async fn watch(
        &self,
        part: &str,
        rows: &[RecordBatch],
        batches: &[Arc<str>],
    ) -> Result<bool, AppendError> {
        if !self.look_at_rows() {
            return Ok(false);
        }
        // The first rows can be there before the pipeline gets to `publish_left`.
        self.begin();
        self.until_stored(part, || self.look(&self.journal, part, rows, batches, Utc::now().timestamp_micros())).await
    }

    /// Repeats `look` until no other process stores a state of `part` first. Returns whether there are events.
    async fn until_stored<F: Future<Output = Result<Looked, AppendError>>>(
        &self,
        part: &str,
        look: impl Fn() -> F,
    ) -> Result<bool, AppendError> {
        let mut refused = 0;
        loop {
            match look().await? {
                Looked::Stored { events } => return Ok(events > 0),
                Looked::Refused => again(part, &mut refused).await?,
            }
        }
    }

    /// Goes on from the state that `journal` has of `part`. Without `rows`, only the clock can change something.
    async fn look(
        &self,
        journal: &Journal,
        part: &str,
        rows: &[RecordBatch],
        batches: &[Arc<str>],
        now: i64,
    ) -> Result<Looked, AppendError> {
        self.look_from(journal, part, Look { rows, batches, now, from: self.from(), retry: None }).await
    }

    /// Waits count from now on at the earliest, or from when this was called first.
    fn begin(&self) {
        let now = Utc::now().timestamp_micros();
        let _ = self.from.compare_exchange(i64::MIN, now, Ordering::SeqCst, Ordering::SeqCst);
    }

    fn from(&self) -> i64 {
        self.from.load(Ordering::SeqCst)
    }

    /// A look at the clock.
    fn clock(&self) -> Look<'static> {
        Look { rows: &[], batches: &[], now: Utc::now().timestamp_micros(), from: self.from(), retry: None }
    }

    /// Goes on from the state that `journal` has of `part`.
    async fn look_from(&self, journal: &Journal, part: &str, look: Look<'_>) -> Result<Looked, AppendError> {
        let _held = journal.hold(part).await;
        let mut known = journal.read(part).await?;
        let old_files = known.state.whole.files();
        // Rules that are gone are no reason to store anything.
        known.state.keep_rules(&self.names);
        let before = known.state.whole.clone();
        let mut found = self.catch_up(journal, part, &mut known.state, look.retry).await?;
        // A name of its own: whoever removes a file must not remove one that another process refers to.
        let file = Uuid::new_v4().to_string();
        let commit = Commit { rows: look.rows, batches: look.batches, at: look.now, file: &file };
        let (due, events) = match guarded(|| self.go_on(part, commit, look.from, &mut known.state, &mut found, &before))
        {
            Ok(done) => done,
            Err(reason) => {
                // The state can be half of what it should be. It is read again, and nothing of this look counts.
                tracing::error!(pipeline = %self.counters.pipeline, part, "the rules can't look at a commit: {reason}");
                known = journal.read(part).await?;
                known.state.keep_rules(&self.names);
                let failed = look.rows.iter().map(RecordBatch::num_rows).sum();
                found = Found { failed, ..Found::default() };
                if look.retry == Some(Otherwise::Forget) {
                    for skipped in std::mem::take(&mut known.state.whole.skipped) {
                        found.skipped += skipped.rows;
                        known.state.whole.lose(&skipped);
                    }
                    known.state.never_looks(None);
                    self.forget_lost(&mut known.state);
                    known.state.tidy_behind();
                }
                known.state.whole.all_failed_again(&reason);
                if !look.rows.is_empty() {
                    self.leave_out(commit, &mut known.state, &mut found, &reason);
                }
                let has_changed = known.state.whole != before;
                (Some(look.now.saturating_add(AGAIN)), has_changed.then(Vec::new))
            }
        };
        let (skipped, count) =
            (self.skipped_in(&known.state.whole), events.iter().flatten().map(RecordBatch::num_rows).sum());
        let number = known.number() + u64::from(events.is_some());
        if let Some(events) = events {
            let files = known.state.whole.files();
            let is_new = files.contains(&file);
            if is_new {
                journal.put_rows(part, &file, look.rows).await?;
            }
            if !journal.write(part, known, events).await? {
                // It can have been stored all the same, if another process has gone on from it before this one knew.
                if is_new && let Ok(newest) = journal.read(part).await {
                    let is_used = newest.state.whole.files().contains(&file);
                    journal.keep(part, newest);
                    journal.remove_rows(part, (!is_used).then_some(file)).await;
                }
                return Ok(Looked::Refused);
            }
            journal.remove_rows(part, old_files.into_iter().filter(|file| !files.contains(file))).await;
        } else {
            journal.keep(part, known);
        }
        self.note(journal, part, number, due, skipped);
        add(&self.counters.rule_skips, found.skipped);
        add(&self.counters.rule_errors, found.failed);
        let is_first = found.forgotten > 0 && self.counters.rule_rows_forgotten.load(Ordering::Relaxed) == 0;
        add(&self.counters.rule_rows_forgotten, found.forgotten);
        self.count_dropped(found.dropped);
        if is_first {
            tracing::warn!(
                pipeline = %self.counters.pipeline, part,
                "a series or group has more rows than a rule with late_rows: count remembers: {} (limits.max_occurrences). \
                 A row that is older than those doesn't count. This is said once",
                self.most_occurrences
            );
        }
        Ok(Looked::Stored { events: count })
    }

    /// Looks at `commit` and at the clock, and adds what comes of it to `found`. Returns when the clock changes something
    /// next, and the rows of the events table, unless there is nothing to store: `before` is what was stored.
    fn go_on(
        &self,
        part: &str,
        commit: Commit<'_>,
        from: i64,
        state: &mut State,
        found: &mut Found,
        before: &Whole,
    ) -> Result<(Option<i64>, Option<Vec<RecordBatch>>), ArrowError> {
        if !commit.rows.is_empty() {
            if state.whole.waits(None) {
                self.leave_out(commit, state, found, "the rules have to look at an earlier commit first");
            } else {
                found.join(self.look_at(commit, state)?);
            }
        }
        let due = self.what_is_over(state, commit.at, from, found);
        let has_changed = found.changed || state.whole != *before;
        let events = has_changed.then(|| self.finish(part, state, found)).transpose()?;
        Ok((due, events))
    }

    /// Forgets what there are too many of, and makes the rows of the events table for the events in `found` and for what
    /// ends with that.
    fn finish(&self, part: &str, state: &mut State, found: &mut Found) -> Result<Vec<RecordBatch>, ArrowError> {
        let mut events = std::mem::take(&mut found.events);
        if state.is_over(self.most_series, self.all_occurrences) {
            let before = state.clone();
            match guarded(|| Ok(self.forget_some(part, state))) {
                Ok((more, dropped)) => {
                    events.extend(more);
                    found.dropped = dropped;
                }
                Err(why) => {
                    *state = before;
                    tracing::error!(
                        pipeline = %self.counters.pipeline, part,
                        "the rules can't forget what there are too many of, and remember more: {why}"
                    );
                }
            }
        }
        self.events.rows(part, events, &mut state.whole)
    }

    /// Forgets series and rows of which there are too many. Returns the events with which their incidents end, and how
    /// many series and rows these are.
    fn forget_some(&self, part: &str, state: &mut State) -> (Vec<Event>, (usize, usize)) {
        let mut forgotten = state.shrink(self.most_series);
        let (mut events, mut told, mut incidents) = (vec![], vec![], 0);
        for Forgotten { name, is_group, series } in &mut forgotten {
            for (rule, memory) in &mut series.rules {
                let Some((index, telling)) = self.telling(rule, *is_group) else { continue };
                telling.forget(memory, series.last, &mut told);
                incidents += told.iter().filter(|told| !told.change.raised).count();
                events.extend(told.drain(..).map(|told| Event { rule: index, name: name.clone(), told }));
            }
        }
        if !forgotten.is_empty() {
            state.remember_told(&forgotten);
            tracing::warn!(
                pipeline = %self.counters.pipeline, part, incidents,
                "{} series are forgotten, and their open events cleared: there are more than {} \
                 (limits.max_rule_series)",
                forgotten.len(), self.most_series
            );
        }
        let rows = state.shrink_occurrences(self.all_occurrences);
        if rows > 0 {
            tracing::warn!(
                pipeline = %self.counters.pipeline, part,
                "the rules with late_rows: count forget {rows} rows: there are more than {} (10 times \
                 limits.max_rule_series). A row that is older than those that are left doesn't count",
                self.all_occurrences
            );
        }
        (events, (forgotten.len(), rows))
    }

    /// Counts what a look has forgotten, once that is stored.
    fn count_dropped(&self, (series, rows): (usize, usize)) {
        add(&self.counters.rule_series_forgotten, series);
        add(&self.counters.rule_rows_forgotten, rows);
    }

    /// The position of the rule named `name` in the configuration, and the way out for its events.
    fn telling(&self, name: &str, is_group: bool) -> Option<(usize, Telling)> {
        let readings = self.readings.iter().filter(|rule| (rule.grouping > 0) == is_group);
        let missing =
            self.missing.iter().flat_map(|missing| &missing.rules).filter(|rule| rule.per.is_some() == is_group);
        let unusable = self.unusable.iter().filter(|rule| rule.is_about_groups == is_group);
        let mut all = readings
            .map(|rule| (&rule.name, rule.index, rule.telling))
            .chain(missing.map(|rule| (&rule.name, rule.index, rule.telling)))
            .chain(unusable.map(|rule| (&rule.name, rule.index, rule.telling)));
        all.find(|(known, ..)| ***known == *name).map(|(_, index, telling)| (index, telling))
    }

    /// The commits that rules failed on, for those who watch this process.
    fn skipped_in(&self, whole: &Whole) -> SkippedCommits {
        let mut failing = BTreeMap::new();
        for (rule, why) in whole.given_up() {
            // Without one, it was no rule by itself that failed.
            let all = self.readings.iter().map(|rule| &rule.name).filter(|_| rule.is_none());
            for rule in rule.into_iter().chain(all) {
                failing.entry(rule.to_string()).or_insert_with(|| why.clone());
            }
        }
        SkippedCommits { count: whole.count_skipped(), failing }
    }

    /// Remembers what this process has to know of the state of `part` with this `number` while it does something else.
    fn note(&self, journal: &Journal, part: &str, number: u64, due: Option<i64>, skipped: SkippedCommits) {
        let mut all = lock(&self.due);
        if journal.number(part) > number {
            // Another look has gone on from it meanwhile, and knows more.
            return;
        }
        self.counters.skipped_commits(part, skipped);
        lock(&self.looked_at).insert(part.into(), number);
        match due {
            Some(due) => all.insert(part.into(), due),
            None => all.remove(part),
        };
    }

    /// Writes the events of the newest state of `part` to their table, if they aren't there yet.
    pub(crate) async fn publish(&self, part: &str) -> Result<(), AppendError> {
        self.journal.publish(part).await
    }

    /// Writes the events that a process left which ended before it got to that, and learns when it is time for what.
    /// Those of a named part come with its next rows, which the source sends again, since they weren't
    /// acknowledged, or once somebody [looks around](Self::look_around).
    ///
    /// What this process finds open counts from now on at the earliest. A source that kept rows while no pipeline ran
    /// has to send them first, or each start would tell of rows that didn't come in time.
    pub(crate) async fn publish_left(&self) -> Result<(), AppendError> {
        self.begin();
        self.publish(WHOLE).await?;
        if self.look_at_rows() {
            self.look_at_clock(WHOLE, self.from()).await?;
        }
        self.publish(MISSING).await
    }

    /// Does what it is time for when the clock says `now`, in the parts that this process has looked at: that is
    /// nothing at most times, and takes no request then. Also gives each commit that a rule failed on one more try.
    pub(crate) async fn on_time(&self, now: i64) -> Result<(), AppendError> {
        let due: Vec<_> =
            lock(&self.due).iter().filter(|(_, due)| **due <= now).map(|(part, _)| part.clone()).collect();
        for part in due {
            self.look_at_clock(&part, self.from()).await?;
        }
        for part in self.counters.parts_with_skipped() {
            if !lock(&self.tried).contains(&part) {
                self.retry(&part, Otherwise::Keep).await?;
                lock(&self.tried).insert(part);
            }
        }
        Ok(())
    }

    /// Does what it is time for in `part`, whoever has looked at it last. A wait begins at `from` (µs) at the earliest.
    async fn look_at_clock(&self, part: &str, from: i64) -> Result<(), AppendError> {
        let look = || self.look_from(&self.journal, part, Look { from, ..self.clock() });
        if self.until_stored(part, look).await? {
            self.publish_now(part).await?;
        }
        Ok(())
    }

    /// Writes events that no sender waits for. If it fails, it is time to look at `part` again, which writes them.
    async fn publish_now(&self, part: &str) -> Result<(), AppendError> {
        let published = self.publish(part).await;
        if published.is_err() {
            lock(&self.due).insert(part.into(), i64::MIN);
        }
        published
    }

    /// Looks at the states of all parts of the source, for deadlines that nobody else will notice. With `idle`, only at
    /// those that nobody has written since the last time: the others belong to a process that is there. Also deletes
    /// rows for the rules that no state refers to.
    pub(crate) async fn look_around(&self, idle: bool) -> Result<(), AppendError> {
        self.look_around_at(idle, Utc::now()).await
    }

    async fn look_around_at(&self, idle: bool, now: DateTime<Utc>) -> Result<(), AppendError> {
        let (mut parts, rows) = self.journal.list().await?;
        parts.remove(MISSING);
        lock(&self.seen).retain(|part, _| parts.contains_key(part));
        for (part, newest) in parts {
            let before = lock(&self.seen).insert(part.clone(), Seen { newest, looked: false });
            let before = before.filter(|before| before.newest == newest);
            // Not only read: whoever writes the events of a state doesn't look at what it waits for.
            let is_known = lock(&self.looked_at).get(&part) == Some(&newest);
            if idle && (is_known || before.is_none_or(|before| before.looked)) {
                lock(&self.seen).insert(part, before.unwrap_or(Seen { newest, looked: false }));
                continue;
            }
            self.look_at_clock(&part, if idle { self.from() } else { i64::MIN }).await?;
            lock(&self.seen).insert(part.clone(), Seen { newest, looked: true });
            if part != WHOLE && !is_known {
                // It is another process's, or nobody's. This one only has to know when it is time.
                self.journal.forget(&part);
                lock(&self.looked_at).remove(&part);
            }
        }
        self.remove_unused(rows, now).await
    }

    /// Deletes those of `files` that a process has left which ended before it stored the state that refers to them, or
    /// before it deleted them itself.
    async fn remove_unused(&self, files: Vec<RowsFile>, now: DateTime<Utc>) -> Result<(), AppendError> {
        let mut left = BTreeMap::<String, Vec<String>>::new();
        for file in files {
            if now - file.written > STAYS && !lock(&self.used).contains(&file.name) {
                left.entry(file.part).or_default().push(file.name);
            }
        }
        for (part, mut names) in left {
            let _held = self.journal.hold(&part).await;
            let is_known = self.journal.number(&part) > 0;
            let known = self.journal.read(&part).await?;
            let files = known.state.whole.files();
            if is_known {
                self.journal.keep(&part, known);
            }
            // Whoever ends their use deletes them. If that fails, the next process does.
            lock(&self.used).extend(names.extract_if(.., |name| files.contains(name)));
            self.journal.remove_rows(&part, names).await;
        }
        Ok(())
    }

    /// Looks again at every commit that a rule failed on, in all parts of the source. Returns how many are left.
    ///
    /// The source can hold rows that a wait is for, as when a pipeline [starts](Self::publish_left).
    pub(crate) async fn retry_all(&self, otherwise: Otherwise) -> Result<usize, AppendError> {
        self.begin();
        for part in self.journal.parts().await?.into_keys().filter(|part| part != MISSING) {
            self.retry(&part, otherwise).await?;
        }
        Ok(self.counters.snapshot().rule_skipped_commits)
    }

    /// Lets the first rule fail the next `times` times that it looks at rows.
    #[cfg(test)]
    pub(crate) fn fail(&self, times: u32) {
        self.readings[0].failures.store(times, Ordering::SeqCst);
    }

    /// The ids of each commit that a rule has to look at again.
    #[cfg(test)]
    pub(crate) async fn skipped(&self, part: &str) -> Vec<Vec<Arc<str>>> {
        let known = self.journal.read(part).await.unwrap();
        let skipped = known.state.whole.skipped.iter().map(|skipped| skipped.batches.clone()).collect();
        self.journal.keep(part, known);
        skipped
    }

    /// How often to look for missing data, if a rule does.
    pub(crate) fn sweeps_every(&self) -> Option<Duration> {
        self.sweeps_every
    }

    /// Looks for series without new rows. A series counts as heard of at `from` (µs) at the latest,
    /// so that nothing is reported for the time in which the pipeline didn't run. Returns the table instead if it has
    /// another schema by now, which these rules may not work with.
    pub(crate) async fn sweep(&self, from: i64) -> Result<Option<Table>, AppendError> {
        if self.sweeps_every.is_none() {
            return Ok(None);
        }
        let mut refused = 0;
        loop {
            let held = self.journal.hold(MISSING).await;
            let mut known = self.journal.read(MISSING).await?;
            // After the state, which would be about a newer version of the table otherwise. A query takes one that
            // this process has seen some time ago (`version-check-interval`), and this is the newest.
            let table = self.lake.table(&self.source).await?;
            if !self.is_for(&table) {
                // Dropped and created again: the pipeline finds out with its next rows.
                return Ok(None);
            }
            if table.schema() != self.schema {
                return Ok(Some(table));
            }
            let Some(missing) = &self.missing else { return Ok(None) };
            let newest = missing.newest(&Session::new(self.lake.clone()), &self.source).await?;
            // Rules that are gone are no reason to store anything.
            known.state.keep_rules(&self.names);
            let before = known.state.clone();
            let silent = missing.look_at(&newest, &mut known.state, from, Utc::now().timestamp_micros());
            let Silent { events, unclear, unwatched, failed } = silent.map_err(timelake::Error::from)?;
            self.say_unclear(missing, unclear, unwatched);
            let mut found = Found { events, ..Found::default() };
            let events = self.finish(MISSING, &mut known.state, &mut found).map_err(timelake::Error::from)?;
            if events.is_empty() && known.state == before {
                self.journal.keep(MISSING, known);
            } else if self.journal.write(MISSING, known, events).await? {
                drop(held);
                self.count_dropped(found.dropped);
                self.publish(MISSING).await?;
            } else {
                drop(held);
                again(MISSING, &mut refused).await?;
                continue;
            }
            // Only now, since the other rules have looked.
            return if failed.is_empty() { Ok(None) } else { Err(timelake::Error::Invalid(failed.join("; ")).into()) };
        }
    }

    /// Says in how many series missing data can't be found, if these are more than the last time.
    fn say_unclear(&self, missing: &Missing, unclear: usize, unwatched: usize) {
        if missing.unclear.swap(unclear, Ordering::Relaxed) < unclear {
            tracing::warn!(
                pipeline = %self.counters.pipeline, table = %self.source,
                "the newest row of {unclear} series is from the future, so nothing tells whether they have missing data"
            );
        }
        if missing.unwatched.swap(unwatched, Ordering::Relaxed) < unwatched {
            let most = self.most_series;
            tracing::warn!(
                pipeline = %self.counters.pipeline, table = %self.source,
                "{unwatched} series have missing data and no event, since {most} have one (limits.max_rule_series)"
            );
        }
    }
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The columns that name a group of the series with the key `keys`, in the key's order, or `None` if the rule is about
/// each series by itself.
fn per(rule: &RuleConfig, keys: &[String]) -> Result<Option<Vec<String>>, String> {
    let Some(per) = &rule.per else { return Ok(None) };
    if let Some(other) = per.iter().find(|name| !keys.contains(name)) {
        return Err(format!("per: {other:?} isn't in the table's series key ({})", keys.join(", ")));
    }
    let per: Vec<String> = keys.iter().filter(|key| per.contains(key)).cloned().collect();
    Ok((per.len() < keys.len()).then_some(per))
}

/// What `look` finds, or why it can't, also if it panics: a mistake of ours, which would be made again with the
/// same rows.
fn guarded<T>(look: impl FnOnce() -> Result<T, ArrowError>) -> Result<T, String> {
    match catch_unwind(AssertUnwindSafe(look)) {
        Ok(found) => found.map_err(|e| e.to_string()),
        Err(panic) => Err(format!("it panicked: {}", panic_message(&*panic))),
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
    session: Session,
    schema: SchemaRef,
    /// How long rules wait for rows that are on their way, if they don't say.
    settle: Duration,
}

impl Compiler {
    fn for_schema(&self, schema: SchemaRef) -> Self {
        Self { session: self.session.clone(), schema, settle: self.settle }
    }

    /// Whether `rule` works with these columns, or why not.
    fn try_on(&self, rule: &RuleConfig) -> Result<(), String> {
        // One about missing data has only that.
        self.filter(rule)?;
        self.reading_rule(0, rule, 0).map(drop)
    }

    fn condition(&self, key: &str, sql: &str) -> Result<Condition, String> {
        let schema = DFSchema::try_from(self.schema.clone()).map_err(|e| e.to_string())?;
        Condition::new(&self.session, &schema, sql).map_err(|why| format!("{key}: {why}"))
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

    fn telling(rule: &RuleConfig) -> Telling {
        Telling { interval: duration_micros(rule.min_interval) }
    }

    fn settle(&self, rule: &RuleConfig) -> i64 {
        duration_micros(rule.settle.unwrap_or(self.settle))
    }

    /// `rule`, unless it is about missing data. It looks at each of what `grouping` tells apart.
    fn reading_rule(&self, index: usize, rule: &RuleConfig, grouping: usize) -> Result<Option<ReadingRule>, String> {
        let maybe = |key: &str, sql: &Option<String>| sql.as_ref().map(|sql| self.condition(key, sql)).transpose();
        let (column, conditions, check) = match &rule.kind {
            RuleKind::Range(range) => (Some(&range.column), vec![], Check::from(range)),
            RuleKind::RateOfChange(rate) => (Some(&rate.column), vec![], Check::from(rate)),
            RuleKind::Flatline(flat) => (Some(&flat.column), vec![], Check::from(flat)),
            RuleKind::Sql(sql) => {
                let when = self.condition("sql.when", &sql.when)?;
                let clear = maybe("sql.clear_when", &sql.clear_when)?;
                (sql.column.as_ref(), vec![Some(when), clear], Check::from(sql))
            }
            RuleKind::TooOften(often) => (None, vec![maybe("too_often.when", &often.when)?], Check::from(often)),
            RuleKind::Expected(expected) => {
                let start = self.condition("expected.start", &expected.start)?;
                let expect = self.condition("expected.expect", &expected.expect)?;
                let abort = maybe("expected.abort", &expected.abort)?;
                (None, vec![Some(start), Some(expect), abort], Check::from(expected))
            }
            RuleKind::MissingData(_) => return Ok(None),
        };
        Ok(Some(ReadingRule {
            index,
            name: rule.name.as_str().into(),
            filter: self.filter(rule)?,
            column: column.map(|name| self.number(name)).transpose()?,
            conditions,
            check,
            grouping,
            counts_late_rows: rule.late_rows == LateRows::Count,
            telling: Self::telling(rule),
            settle: self.settle(rule),
            #[cfg(test)]
            failures: std::sync::atomic::AtomicU32::default(),
            #[cfg(test)]
            clock_failures: std::sync::atomic::AtomicU32::default(),
        }))
    }

    /// Those of `rules` that are about missing data.
    fn missing(
        &self,
        rules: &[(usize, &RuleConfig)],
        keys: &[String],
        time: &String,
        most: usize,
    ) -> Result<Option<Missing>> {
        let about = |rule: &RuleConfig| match &rule.kind {
            RuleKind::MissingData(missing) => Some(missing.clone()),
            _ => None,
        };
        let about_missing = || rules.iter().filter_map(|(index, rule)| Some((*index, *rule, about(rule)?)));
        if about_missing().next().is_none() {
            return Ok(None);
        }
        // Only the columns that are used are read: once to learn which these are, and then for them.
        let mut used: BTreeSet<String> = keys.iter().chain([time]).cloned().collect();
        for (_, rule, _) in about_missing() {
            let filter = self.filter(rule).map_err(|why| wrong(rule, &why))?;
            used.extend(filter.iter().flat_map(Condition::columns));
        }
        let fields = self.schema.fields().iter().filter(|f| used.contains(f.name())).cloned().collect::<Vec<_>>();
        let few = self.for_schema(Arc::new(Schema::new(fields)));
        let position = |name: &String| few.schema.index_of(name).map_err(timelake::Error::from);
        let mut compiled = vec![];
        for (index, rule, missing) in about_missing() {
            let filter = few.filter(rule).map_err(|why| wrong(rule, &why))?;
            let after = duration_micros(missing.after);
            let per = per(rule, keys).map_err(|why| wrong(rule, &why))?;
            let per = per.map(|per| per.iter().map(position).collect::<Result<_, _>>()).transpose()?;
            let (name, telling, settle) = (rule.name.as_str().into(), Self::telling(rule), self.settle(rule));
            compiled.push(MissingData { index, name, filter, after, per, telling, settle });
        }
        let keys = keys.iter().map(position).collect::<Result<_, _>>()?;
        let (time, schema) = (position(time)?, few.schema);
        Ok(Some(Missing {
            rules: compiled,
            keys,
            time,
            schema,
            most,
            unclear: AtomicUsize::new(0),
            unwatched: AtomicUsize::new(0),
        }))
    }
}

#[cfg(test)]
mod tests;
