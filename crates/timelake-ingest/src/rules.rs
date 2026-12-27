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

mod change;
mod check;
mod condition;
mod events;
mod in_force;
mod journal;
mod located;
mod missing;
mod readings;
mod select;
mod sets;
mod skipped;
mod state;
mod stored;
mod telling;
mod variant;
mod waits;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use timelake::arrow::array::{BooleanArray, RecordBatch};
use timelake::arrow::compute::filter_record_batch;
use timelake::arrow::error::ArrowError;
use timelake::{Lake, Session, Table};
use uuid::Uuid;

use self::check::Reason;
use self::events::{Event, Events};
pub use self::in_force::LeftOut;
use self::in_force::{InForce, Source};
use self::journal::{Journal, Known, RowsFile};
use self::located::Located;
use self::missing::{Missing, Silent};
use self::readings::{AGAIN, Commit, Found, ReadingRule};
pub(crate) use self::sets::whole;
use self::sets::{FILE, SetStore, Sets, Unreadable, check_name, split};
pub(crate) use self::skipped::Otherwise;
use self::state::{Forgotten, State, Whole};
use crate::config::{Config, RuleSet};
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

/// How often to look for rule sets that others have changed, if the configuration doesn't say.
const LOOK_EVERY: Duration = Duration::from_secs(5);

/// A pipeline's rules, for the schema its table has now.
#[derive(Debug)]
pub(crate) struct Rules {
    lake: Lake,
    source: Source,
    store: SetStore,
    in_force: RwLock<Arc<InForce>>,
    /// The rule sets that were there and are gone, without anybody having stored an empty one.
    lost_sets: Mutex<BTreeMap<String, u64>>,
    /// Those whose newest file can't be read. Each is lost as well, but for that of the YAML file.
    unreadable: Mutex<Unreadable>,
    /// Whether the first rule that looks at rows has come since this was opened.
    has_begun: AtomicBool,
    /// Whether this process has seen rows of a source without parts, and of one with parts.
    has_seen: [AtomicBool; 2],
    /// Held by whoever reads the rule sets.
    reloading: tokio::sync::Mutex<()>,
    /// How often [`Self::in_force`] has become another one.
    changes: AtomicU64,
    look_every: Option<Duration>,
    events: Events,
    journal: Journal,
    /// For each part of the source that this process has looked at: when the clock changes something next (µs).
    due: Mutex<HashMap<String, i64>>,
    /// For each of these parts, the number of the state that this is about.
    looked_at: Mutex<HashMap<String, u64>>,
    /// The parts that have a state from before this process added rows of theirs to the table.
    prepared: Mutex<HashSet<String>>,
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

/// What brings somebody to the rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Opening {
    /// A pipeline begins: the rules of its YAML file count from now on.
    First,
    /// The table has another schema, or is another one. Another pipeline can have opened with other rules since.
    Again,
    /// Somebody looks at the rules or changes them, beside the pipeline.
    Beside,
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
    /// The rules of `config` and of the rule sets on `table`, with a table for their events, or `None` if there are none
    /// and none can come. Errs if a rule of the configuration can't work with the table's columns and never could, or
    /// the events table can't take their events ([`Error::Config`]). One that worked with columns the table had before
    /// is left out, and [`Stats::failing_rules`](crate::Stats::failing_rules) says why.
    pub(crate) async fn new(
        lake: &Lake,
        config: &Config,
        counters: &Arc<Counters>,
        table: &Table,
        opening: Opening,
    ) -> Result<Option<Self>> {
        let own = config.rule_set();
        let look_every = config.rule_engine.look_every;
        let store = SetStore::of(table, &config.name)?;
        let (known, unreadable) = split(store.load(&Sets::new()).await?);
        if let Some(name) = config.rule_engine.rule_sets.iter().find(|name| !known.contains_key(*name))
            && opening == Opening::First
        {
            let why =
                unreadable.get(name).map_or("there is no rule set".into(), |(_, why)| format!("{why}: the rule set"));
            return Err(Error::config(format!("rule_engine.rule_sets: {why} {name:?} in {}", store.uri())));
        }
        let is_wanted = opening == Opening::Beside
            || !own.is_empty()
            || known.values().any(|stored| !stored.content.is_empty())
            || look_every.is_some_and(|every| !every.is_zero())
            || config.rule_engine.http.is_some();
        // Those that have rules look at the states anyway.
        let mut lost = if is_wanted && opening != Opening::Beside {
            BTreeMap::new()
        } else {
            let wholes = Journal::wholes(table, &config.name).await?;
            let mut lost = BTreeMap::<String, u64>::new();
            for (name, number) in wholes.into_iter().flat_map(|whole| whole.rule_sets) {
                // Somebody has removed their files.
                if name != FILE && !known.contains_key(&name) {
                    let last = lost.entry(name).or_default();
                    *last = number.max(*last);
                }
            }
            lost
        };
        lost.extend(unreadable.iter().filter(|(name, _)| *name != FILE).map(|(name, (last, _))| (name.clone(), *last)));
        if !is_wanted && lost.is_empty() {
            counters.failing_rules(BTreeMap::new());
            return Ok(None);
        }
        let Some(source) = Source::new(lake, config, table)? else {
            let why = format!("rules: they go by time, and {} has no time column", table.name());
            return if own.is_empty() && opening != Opening::Beside { Ok(None) } else { Err(Error::config(why)) };
        };
        let events = config.events_table()?;
        let events = Events::new(lake.clone(), events, counters, table.name(), &source.key_fields())?;
        let stores = match opening {
            Opening::First => !own.is_empty() || known.contains_key(FILE),
            Opening::Again => !own.is_empty() && !known.contains_key(FILE) && !unreadable.contains_key(FILE),
            Opening::Beside => false,
        };
        if stores {
            // Tried first: rules that can't work aren't stored.
            let mut with_own = known.clone();
            with_own.insert(FILE.into(), sets::Stored::of(&own)?);
            let new = InForce::new(&source, with_own, counters.clone());
            if opening == Opening::First {
                Self::check_file(&new, &source, table)?;
            }
            if new.has_rules() {
                // Boxed, or everything that opens a pipeline would have this large future in its own.
                Box::pin(events.create_table()).await?;
            }
            store.change(FILE, None, |_| Ok(own.clone())).await?;
        }
        let (mut sets, unreadable) = split(store.load(&known).await?);
        if let Some((number, _)) = unreadable.get(FILE) {
            sets.insert(FILE.into(), sets::Stored { number: *number, ..sets::Stored::of(&own)? });
        }
        lost.retain(|name, _| !sets.contains_key(name));
        let in_force = InForce::new(&source, sets, counters.clone());
        let rules = Self {
            lake: lake.clone(),
            journal: Journal::of(table, &config.name, events.log(), counters.clone())?,
            events,
            source,
            store,
            in_force: RwLock::new(Arc::new(in_force)),
            lost_sets: Mutex::new(lost),
            unreadable: Mutex::new(unreadable),
            has_begun: AtomicBool::default(),
            has_seen: Default::default(),
            reloading: tokio::sync::Mutex::default(),
            changes: AtomicU64::new(0),
            look_every: Some(look_every.unwrap_or(LOOK_EVERY)).filter(|every| !every.is_zero()),
            due: Mutex::default(),
            looked_at: Mutex::default(),
            prepared: Mutex::default(),
            from: AtomicI64::new(i64::MIN),
            seen: Mutex::default(),
            tried: Mutex::default(),
            used: Mutex::default(),
            counters: counters.clone(),
        };
        if opening != Opening::Beside {
            rules.report();
            if rules.in_force().has_rules() {
                Box::pin(rules.events.create_table()).await?;
            }
        }
        Ok(Some(rules))
    }

    /// Whether a rule looks at the rows of a commit, or would if it could be used now.
    pub(crate) fn look_at_rows(&self) -> bool {
        self.in_force().looks_at_rows() || !lock(&self.lost_sets).is_empty()
    }

    /// Errs if something of the YAML file can't be used, unless the same worked with columns that `table` had before:
    /// then another program has changed it since.
    fn check_file(in_force: &InForce, source: &Source, table: &Table) -> Result<()> {
        let of_file = |in_force: &InForce| -> Vec<LeftOut> {
            in_force.left_out.iter().filter(|one| one.rule_set == FILE).cloned().collect()
        };
        let mut wrong = of_file(in_force);
        if !wrong.is_empty() {
            // A setting in another rule set can stop a rule of the file. That is no mistake of the file.
            let mut sets = in_force.sets.clone();
            sets.retain(|name, _| name == FILE);
            let alone = of_file(&InForce::new(source, sets, in_force.counters.clone()));
            wrong.retain(|one| alone.iter().any(|other| (&other.rule, &other.what) == (&one.rule, &one.what)));
        }
        for schema in if wrong.is_empty() { vec![] } else { table.earlier_schemas()? } {
            let Some(before) = source.with_schema(schema) else { continue };
            let before = of_file(&InForce::new(&before, in_force.sets.clone(), in_force.counters.clone()));
            wrong.retain(|one| before.iter().any(|other| (&other.rule, &other.what) == (&one.rule, &one.what)));
        }
        match wrong.first() {
            Some(LeftOut { what, reason, .. }) => {
                Err(Error::config(format!("{}: {reason}", what.strip_prefix("the ").unwrap_or(what))))
            }
            None => Ok(()),
        }
    }

    /// The rules that count now.
    fn in_force(&self) -> Arc<InForce> {
        self.in_force.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Reads the rule sets that others have changed. Returns whether there are any. One that is gone counts as it was
    /// read last.
    pub(crate) async fn reload(&self) -> Result<bool, AppendError> {
        let _alone = self.reloading.lock().await;
        let known = self.in_force();
        let (mut sets, unreadable) = split(self.store.load(&known.sets).await?);
        if let Some((number, _)) = unreadable.get(FILE) {
            let content = known.sets.get(FILE).map_or_default(|file| file.content.clone());
            sets.insert(FILE.into(), sets::Stored { number: *number, content });
        }
        let is_news = {
            let mut lost = lock(&self.lost_sets);
            let before = lost.clone();
            lost.retain(|name, _| !sets.contains_key(name));
            for (name, (number, _)) in unreadable.iter().filter(|(name, _)| *name != FILE) {
                lost.insert(name.clone(), *number);
            }
            for (name, stored) in &known.sets {
                if !sets.contains_key(name) {
                    lost.entry(name.clone()).or_insert(stored.number);
                    sets.insert(name.clone(), stored.clone());
                }
            }
            let before = (before, std::mem::replace(&mut *lock(&self.unreadable), unreadable.clone()));
            before != (lost.clone(), unreadable)
        };
        let numbers = |sets: &Sets| sets.iter().map(|(name, set)| (name.clone(), set.number)).collect::<Vec<_>>();
        if numbers(&sets) == numbers(&known.sets) {
            if is_news {
                self.report();
            }
            return Ok(false);
        }
        let new = InForce::new(&self.source, sets, self.counters.clone());
        if new.has_rules() && !known.has_rules() {
            Box::pin(self.events.create_table()).await.map_err(|e| match e {
                Error::Engine(e) => AppendError::from(e),
                e => AppendError::from(timelake::Error::Invalid(e.to_string())),
            })?;
        }
        if known.readings.is_empty() && !new.readings.is_empty() {
            self.has_begun.store(true, Ordering::SeqCst);
        }
        self.go_by(new);
        Ok(true)
    }

    /// Leaves out the rule sets that somebody else knows a newer version of, as the numbers in `newer` say, if this
    /// process can't read that. Their rules would be undone by one process and done again by the other.
    async fn step_back(&self, newer: &BTreeMap<String, u64>) {
        let _alone = self.reloading.lock().await;
        let known = self.in_force();
        let mut sets = known.sets.clone();
        {
            let lost = lock(&self.lost_sets);
            sets.retain(|name, stored| !lost.contains_key(name) || newer.get(name).is_none_or(|n| *n <= stored.number));
        }
        if sets.len() < known.sets.len() {
            self.go_by(InForce::new(&self.source, sets, self.counters.clone()));
        }
    }

    fn go_by(&self, new: InForce) {
        *self.in_force.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(new);
        // What a rule failed on may be fine for it now.
        lock(&self.tried).clear();
        self.changes.fetch_add(1, Ordering::SeqCst);
        lock(&self.prepared).clear();
        tracing::info!(pipeline = %self.counters.pipeline, "the rules have changed");
        self.report();
    }

    /// Says which rules and rule sets don't do all of their work, and why.
    fn report(&self) {
        let mut all = BTreeMap::<String, (String, usize)>::new();
        for one in self.left_out() {
            let (about, why) = match one.rule {
                Some(rule) if one.what == format!("the rule {rule:?}") => (rule, one.reason),
                Some(rule) => (rule, format!("{}: {}", one.what, one.reason)),
                None => (format!("rule set {:?}", one.rule_set), format!("{}: {}", one.what, one.reason)),
            };
            all.entry(about).and_modify(|(_, more)| *more += 1).or_insert((why, 0));
        }
        let text = |(why, more)| if more == 0 { why } else { format!("{why} (and {more} more)") };
        self.counters.failing_rules(all.into_iter().map(|(about, why)| (about, text(why))).collect());
    }

    /// How often the rules have changed since this was opened.
    pub(crate) fn changes(&self) -> u64 {
        self.changes.load(Ordering::SeqCst)
    }

    /// How often to look for changes that others have made, if ever.
    pub(crate) fn look_every(&self) -> Option<Duration> {
        self.look_every
    }

    /// Each rule set that has something in it, with the number of its file.
    pub(crate) fn rule_sets(&self) -> Vec<(String, u64)> {
        let in_force = self.in_force();
        let there = in_force.sets.iter().filter(|(_, stored)| !stored.content.is_empty());
        there.map(|(name, stored)| (name.clone(), stored.number)).collect()
    }

    pub(crate) fn left_out(&self) -> Vec<LeftOut> {
        let unreadable = lock(&self.unreadable).clone();
        let mut lost: BTreeSet<String> = lock(&self.lost_sets).keys().cloned().collect();
        lost.extend(unreadable.keys().cloned());
        let lost = lost.into_iter().map(|rule_set| {
            let reason = match unreadable.get(&rule_set) {
                Some((number, why)) => format!(
                    "its version {number} can't be read: {why}. Until there is another one, a process goes on with the \
                     version that it knows, and what is open stays open"
                ),
                None => "its files are gone. What its rules remember waits for them, or for an empty rule set".into(),
            };
            LeftOut { rule_set, rule: None, what: "all of it".into(), reason }
        });
        lost.chain(self.in_force().left_out.iter().cloned()).collect()
    }

    pub(crate) async fn read_set(&self, name: &str) -> Result<RuleSet> {
        if name != FILE {
            check_name(name)?;
        }
        self.store.read(name).await
    }

    /// Stores what `change` makes of the rule set `name`, and goes by it from now on. Returns whether anything is
    /// different.
    pub(crate) async fn change_set(&self, name: &str, change: impl Fn(&[u8]) -> Result<RuleSet>) -> Result<bool> {
        check_name(name)?;
        let lost = lock(&self.lost_sets).get(name).copied();
        let changed = self.store.change(name, lost, change).await?;
        self.reload().await?;
        Ok(changed)
    }

    /// The rows of a batch that was sent again and accepted at `received_at` (µs), as the table has them: `stored`,
    /// or `None` if they can't be told from others. In the order of `sent`, which `stored` has lost.
    pub(crate) fn as_stored(
        &self,
        sent: &[RecordBatch],
        stored: Option<&[RecordBatch]>,
        received_at: i64,
    ) -> Vec<RecordBatch> {
        let in_force = self.in_force();
        let found = guarded(|| match stored {
            Some(stored) => in_force.found_again(sent, stored, received_at),
            None => in_force.with_times_of_their_own(sent, received_at),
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

    /// Whether the table was dropped and another one has the name. The states can still be there, also some of other
    /// processes, and their events don't belong into the table that is there for the new one's.
    async fn is_replaced(&self) -> Result<bool, AppendError> {
        match self.lake.table(&self.source.name).await {
            Err(timelake::Error::NotFound(_)) => Ok(false),
            table => Ok(!self.is_for(&table?)),
        }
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
        self.has_seen[usize::from(part != WHOLE)].store(true, Ordering::SeqCst);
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

    /// The newest state of `part` that `journal` has, as the rules in force go on from it, and these rules. If the state
    /// was made with others, some events come of that, and something else to store than what was `before`.
    ///
    /// `to_come` are the rows that they look at next. The table has them already.
    async fn read(
        &self,
        journal: &Journal,
        part: &str,
        to_come: &[RecordBatch],
        now: i64,
    ) -> Result<Read, AppendError> {
        let mut known = journal.read(part).await?;
        let lost = lock(&self.lost_sets).clone();
        if self.in_force().is_behind(&known.state.whole, &lost) {
            // Whoever stored the state knows a newer version of a rule set, or one whose files are gone since.
            self.reload().await?;
            self.step_back(&known.state.whole.rule_sets).await;
        }
        let in_force = self.in_force();
        let lost: Vec<_> =
            in_force.lost_sets(&known.state.whole).map(|(name, number)| (name.clone(), *number)).collect();
        let is_news = {
            let mut known = lock(&self.lost_sets);
            let before = known.len();
            for (name, number) in lost {
                let known = known.entry(name).or_default();
                *known = number.max(*known);
            }
            known.len() > before
        };
        if is_news {
            self.report();
        }
        let before = known.state.whole.clone();
        let mut found = Found::default();
        let begins = self.begins(part, &in_force, &before);
        if in_force.differs_from(&before) {
            if known.state == State::default() {
                // Nobody has looked at anything. That alone is no reason to store something.
                in_force.sign(&mut known.state, part == MISSING);
                let before = known.state.whole.clone();
                let first: Vec<_> =
                    in_force.readings.iter().filter(|rule| begins || rule.only_while.is_some()).collect();
                // The first rows can be in the table before anybody looks at them, and the clock knows nothing of them.
                if part != MISSING && !first.is_empty() && (begins || !to_come.is_empty()) {
                    let state = &mut known.state;
                    let newest = (part, to_come, begins);
                    Box::pin(self.look_at_newest(&in_force, &first, newest, state, now, &mut found)).await?;
                }
                drop(first);
                return Ok(Read { known, in_force, before, found });
            }
            in_force.end_what_is_gone(&mut known.state, part == MISSING, now, &mut found.events);
            let changed = in_force.changed(&before);
            if part != MISSING && !changed.is_empty() {
                let state = &mut known.state;
                let newest = (part, to_come, begins);
                Box::pin(self.look_at_newest(&in_force, &changed, newest, state, now, &mut found)).await?;
            }
            drop(changed);
            in_force.sign(&mut known.state, part == MISSING);
            found.changed = true;
        }
        Ok(Read { known, in_force, before, found })
    }

    /// Whether nobody has looked at rows of `part` before `in_force` does, which came while this process ran: the newest
    /// row of each series is judged then. The rows of parts say themselves where they belong, and only the next ones do.
    fn begins(&self, part: &str, in_force: &InForce, before: &Whole) -> bool {
        part == WHOLE
            && self.has_begun.load(Ordering::SeqCst)
            && self.has_seen.each_ref().map(|seen| seen.load(Ordering::SeqCst)) == [true, false]
            && !in_force.readings.iter().any(|rule| before.made.contains_key(&*rule.name))
    }

    /// Whether [`Self::prepare`] has something to do for `part`.
    pub(crate) fn is_unprepared(&self, part: &str) -> bool {
        let in_force = self.in_force();
        let can_begin = part == WHOLE && !in_force.readings.is_empty() && self.has_begun.load(Ordering::SeqCst);
        let has_conditions = in_force.readings.iter().any(|rule| rule.only_while.is_some());
        (can_begin || has_conditions) && !lock(&self.prepared).contains(part)
    }

    /// Stores a first state of `part` if it has none. That comes before the first rows of this pipeline are in the
    /// table: if it ended after it had added them, nobody could tell them from what was there before, and the
    /// conditions of `while` are about that.
    ///
    /// The first rules about rows that come while the pipeline runs also begin here, whatever state there is. They judge
    /// the newest row of each series. If the clock did that once new rows are in the table, it would take these for old
    /// ones, and nobody would look at any but the newest (#683).
    pub(crate) async fn prepare(&self, part: &str) -> Result<(), AppendError> {
        self.has_seen[usize::from(part != WHOLE)].store(true, Ordering::SeqCst);
        let changes = self.changes();
        if self.begins(part, &self.in_force(), &self.journal.read(part).await?.state.whole) {
            self.look_at_clock(part, self.from()).await?;
            self.has_prepared(part, changes);
            return Ok(());
        }
        let mut refused = 0;
        loop {
            // The look at the clock would read the same file and do the same work. Only that: a state's file is created
            // once, and events with a known batch id aren't written again.
            let held = self.journal.hold(part).await;
            let mut known = self.journal.read(part).await?;
            if known.state != State::default() {
                self.journal.keep(part, known);
                break;
            }
            let (in_force, mut found) = (self.in_force(), Found::default());
            // Nobody else judges the newest rows once this state is there.
            let begins = self.begins(part, &in_force, &known.state.whole);
            in_force.sign(&mut known.state, false);
            let first: Vec<_> = in_force.readings.iter().filter(|rule| begins || rule.only_while.is_some()).collect();
            let (now, state) = (Utc::now().timestamp_micros(), &mut known.state);
            Box::pin(self.look_at_newest(&in_force, &first, (part, &[], begins), state, now, &mut found)).await?;
            drop(first);
            let events = self.finish(&in_force, part, &mut known.state, &mut found).map_err(timelake::Error::from)?;
            let is_stored = self.journal.write(part, known, events).await?;
            drop(held);
            if is_stored {
                self.publish(part).await?;
                break;
            }
            again(part, &mut refused).await?;
        }
        self.has_prepared(part, changes);
        Ok(())
    }

    /// Nobody has to prepare `part` again, unless the rules have changed since there were so many `changes`.
    fn has_prepared(&self, part: &str, changes: u64) {
        let mut prepared = lock(&self.prepared);
        if changes == self.changes() {
            prepared.insert(part.into());
        }
    }

    /// Looks at the newest row of each series with the rules `changed`. If no rule was there when these rows came, it
    /// `begins` with them. It is a query, whose future is large, and a look
    /// is seldom one after a change: so it is boxed there.
    async fn look_at_newest(
        &self,
        in_force: &InForce,
        changed: &[&ReadingRule],
        (part, to_come, begins): (&str, &[RecordBatch], bool),
        state: &mut State,
        now: i64,
        found: &mut Found,
    ) -> Result<(), AppendError> {
        // After the state, which would know rows that the table's older version doesn't have otherwise.
        let table = self.lake.table(&self.source.name).await?;
        if !self.is_for(&table) {
            return Ok(());
        }
        let session = Session::new(self.lake.clone());
        let newest = session.latest(self.source.name.clone()).await?;
        let newest = newest.collect().await.map_err(timelake::Error::from)?;
        if begins {
            found.changed = true;
            let begun = guarded(|| in_force.begin_with(&newest, to_come, state, now));
            begun.map_err(timelake::Error::Invalid)?;
        }
        // What fails here fails below, too.
        let wanted = guarded(|| in_force.before_the_newest(changed, &newest, state, now)).unwrap_or_default();
        let mut before = vec![];
        for (only, times) in wanted {
            before.extend(self.source.rows_at(&session, &only.filter, &times).await?);
        }
        let old = state.clone();
        let rows = (&*newest, &*before, to_come);
        match guarded(|| in_force.look_at_newest(changed, rows, part == WHOLE, state, now)) {
            Ok(more) => {
                found.events.extend(more.events);
                found.failed += more.failed;
                found.changed |= more.changed;
            }
            Err(why) => {
                *state = old;
                tracing::error!(
                    pipeline = %self.counters.pipeline, part,
                    "the rules have changed, and can't look at the newest rows, so they begin with the next ones: {why}"
                );
            }
        }
        Ok(())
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
        let Read { mut known, mut in_force, before, found: mut changes } =
            self.read(journal, part, look.rows, look.now).await?;
        let old_files = before.files();
        // A name of its own: whoever removes a file must not remove one that another process refers to.
        let file = Uuid::new_v4().to_string();
        let commit = Commit { rows: look.rows, batches: look.batches, at: look.now, file: &file };
        changes.join(self.catch_up(journal, &in_force, part, &mut known.state, look.retry).await?);
        let looked =
            guarded(|| self.go_on(&in_force, part, (commit, look.from), &mut known.state, &mut changes, &before));
        let (due, events) = match looked {
            Ok(done) => done,
            Err(reason) => {
                // The state can be half of what it should be. It is read again, and nothing of this look counts.
                tracing::error!(pipeline = %self.counters.pipeline, part, "the rules can't look at a commit: {reason}");
                let events;
                (known, in_force, changes, events) = self.read_again(journal, part, look.rows, look.now).await?;
                changes.failed += look.rows.iter().map(RecordBatch::num_rows).sum::<usize>();
                if look.retry == Some(Otherwise::Forget) {
                    for skipped in std::mem::take(&mut known.state.whole.skipped) {
                        changes.skipped += skipped.rows;
                        known.state.whole.lose(&skipped);
                    }
                    known.state.never_looks(None);
                    in_force.forget_lost(&mut known.state);
                    known.state.tidy_behind();
                }
                for rule in known.state.whole.all_failed_again(&reason) {
                    known.state.forget_while(rule.as_ref());
                }
                if !look.rows.is_empty() {
                    in_force.leave_out(commit, &mut known.state, &mut changes, &reason);
                }
                let has_changed = changes.changed || known.state.whole != before;
                (Some(look.now.saturating_add(AGAIN)), has_changed.then_some(events))
            }
        };
        let found = changes;
        let skipped = skipped_in(&in_force, &known.state.whole);
        let count = events.iter().flatten().map(RecordBatch::num_rows).sum();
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
                self.source.most_occurrences
            );
        }
        Ok(Looked::Stored { events: count })
    }

    /// The newest state of `part` once more, with the rows of the events that come of a change of the rules.
    async fn read_again(
        &self,
        journal: &Journal,
        part: &str,
        to_come: &[RecordBatch],
        now: i64,
    ) -> Result<(Known, Arc<InForce>, Found, Vec<RecordBatch>), AppendError> {
        let Read { mut known, in_force, mut found, .. } = self.read(journal, part, to_come, now).await?;
        let events = std::mem::take(&mut found.events);
        let events = self.events.rows(part, events, &mut known.state.whole).map_err(timelake::Error::from)?;
        Ok((known, in_force, found, events))
    }

    /// Looks at `commit` and at the clock, and adds what comes of it to `found`. Returns when the clock changes something
    /// next, and the rows of the events table, unless there is nothing to store: `before` is what was stored.
    fn go_on(
        &self,
        in_force: &InForce,
        part: &str,
        (commit, from): (Commit<'_>, i64),
        state: &mut State,
        found: &mut Found,
        before: &Whole,
    ) -> Result<(Option<i64>, Option<Vec<RecordBatch>>), ArrowError> {
        if !commit.rows.is_empty() {
            if state.whole.waits(None) {
                in_force.leave_out(commit, state, found, "the rules have to look at an earlier commit first");
            } else {
                found.join(in_force.look_at(commit, state)?);
            }
        }
        let due = in_force.what_is_over(state, commit.at, from, found);
        let has_changed = found.changed || state.whole != *before;
        let events = has_changed.then(|| self.finish(in_force, part, state, found)).transpose()?;
        Ok((due, events))
    }

    /// Forgets what there are too many of, and makes the rows of the events table for the events in `found` and for what
    /// ends with that.
    fn finish(
        &self,
        in_force: &InForce,
        part: &str,
        state: &mut State,
        found: &mut Found,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let mut events = std::mem::take(&mut found.events);
        if state.is_over(self.source.most_series, self.source.all_occurrences) {
            let before = state.clone();
            match guarded(|| Ok(self.forget_some(in_force, part, state))) {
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
    fn forget_some(&self, in_force: &InForce, part: &str, state: &mut State) -> (Vec<Event>, (usize, usize)) {
        let most_series = self.source.most_series;
        let mut forgotten = state.shrink(most_series);
        let (mut events, mut told, mut incidents) = (vec![], vec![], 0);
        for Forgotten { name, is_group, series } in &mut forgotten {
            for (which, memory) in &mut series.rules {
                let (telling, variant) = in_force.last_words(which, name, *is_group, part == MISSING);
                telling.forget(memory, series.last, (series.last, Reason::Forgotten), &mut told);
                incidents += told.iter().filter(|told| !told.change.raised).count();
                events.extend(told.drain(..).map(|told| Event {
                    which: which.clone(),
                    variant: variant.cloned(),
                    name: name.clone(),
                    told,
                }));
            }
        }
        if !forgotten.is_empty() {
            state.remember_told(&forgotten);
            tracing::warn!(
                pipeline = %self.counters.pipeline, part, incidents,
                "{} series are forgotten, and their open events cleared: there are more than {} \
                 (limits.max_rule_series)",
                forgotten.len(), most_series
            );
        }
        let rows = state.shrink_occurrences(self.source.all_occurrences);
        if rows > 0 {
            tracing::warn!(
                pipeline = %self.counters.pipeline, part,
                "the rules with late_rows: count forget {rows} rows: there are more than {} (10 times \
                 limits.max_rule_series). A row that is older than those that are left doesn't count",
                self.source.all_occurrences
            );
        }
        (events, (forgotten.len(), rows))
    }

    /// Counts what a look has forgotten, once that is stored.
    fn count_dropped(&self, (series, rows): (usize, usize)) {
        add(&self.counters.rule_series_forgotten, series);
        add(&self.counters.rule_rows_forgotten, rows);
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
        self.look_at_clock(WHOLE, self.from()).await?;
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
        if self.is_replaced().await? {
            return Ok(());
        }
        let (mut parts, rows) = self.journal.list().await?;
        parts.remove(MISSING);
        lock(&self.seen).retain(|part, _| parts.contains_key(part));
        if !parts.contains_key(WHOLE) && self.has_begun.load(Ordering::SeqCst) {
            self.look_at_clock(WHOLE, i64::MIN).await?;
        }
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
        self.in_force().readings[0].failures.store(times, Ordering::SeqCst);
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
        self.in_force().sweeps_every
    }

    /// Looks for series without new rows. A series counts as heard of at `from` (µs) at the latest,
    /// so that nothing is reported for the time in which the pipeline didn't run. Returns the table instead if it has
    /// another schema by now, which these rules may not work with.
    pub(crate) async fn sweep(&self, from: i64) -> Result<Option<Table>, AppendError> {
        if self.is_replaced().await? {
            return Ok(None);
        }
        let mut refused = 0;
        loop {
            let held = self.journal.hold(MISSING).await;
            let now = Utc::now().timestamp_micros();
            let Read { mut known, in_force, before, mut found } = self.read(&self.journal, MISSING, &[], now).await?;
            // After the state, which would be about a newer version of the table otherwise. A query takes one that
            // this process has seen some time ago (`version-check-interval`), and this is the newest.
            let table = self.lake.table(&self.source.name).await?;
            if !self.is_for(&table) {
                // Dropped and created again: the pipeline finds out with its next rows.
                return Ok(None);
            }
            if table.schema() != self.source.schema {
                return Ok(Some(table));
            }
            let Some(missing) = &in_force.missing else {
                // What the last rules have left ends.
                if !found.changed || known.state == State::default() {
                    self.journal.keep(MISSING, known);
                    return Ok(None);
                }
                let events = self.finish(&in_force, MISSING, &mut known.state, &mut found);
                let is_stored = self.journal.write(MISSING, known, events.map_err(timelake::Error::from)?).await?;
                drop(held);
                if is_stored {
                    self.count_dropped(found.dropped);
                    self.publish(MISSING).await?;
                    return Ok(None);
                }
                again(MISSING, &mut refused).await?;
                continue;
            };
            let newest = missing.newest(&Session::new(self.lake.clone()), &self.source.name).await?;
            let all = newest.clone();
            let newest = without_retired(&in_force, missing, newest).map_err(timelake::Error::from)?;
            let state = (known.state.series.clone(), known.state.groups.clone());
            if !in_force.retired.is_empty() {
                let ended = missing.end_retired_groups([&all, &newest], &mut known.state, now);
                found.events.extend(ended.map_err(timelake::Error::from)?);
            }
            let silent = missing.look_at(&newest, &mut known.state, from, Utc::now().timestamp_micros());
            let Silent { events: more, unclear, unwatched, failed } = silent.map_err(timelake::Error::from)?;
            let events = std::mem::take(&mut found.events).into_iter().chain(more).collect();
            self.say_unclear(missing, unclear, unwatched);
            found.events = events;
            let events =
                self.finish(&in_force, MISSING, &mut known.state, &mut found).map_err(timelake::Error::from)?;
            let is_same = !found.changed && known.state.whole == before;
            if events.is_empty() && is_same && (&known.state.series, &known.state.groups) == (&state.0, &state.1) {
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
                pipeline = %self.counters.pipeline, table = %self.source.name,
                "the newest row of {unclear} series is from the future, so nothing tells whether they have missing data"
            );
        }
        if missing.unwatched.swap(unwatched, Ordering::Relaxed) < unwatched {
            let most = self.source.most_series;
            tracing::warn!(
                pipeline = %self.counters.pipeline, table = %self.source.name,
                "{unwatched} series have missing data and no event, since {most} have one (limits.max_rule_series)"
            );
        }
    }
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A state that somebody goes on from.
struct Read {
    known: Known,
    in_force: Arc<InForce>,
    /// What isn't about a series, as it was read.
    before: Whole,
    /// What came of a change of the rules since it was stored.
    found: Found,
}

/// `newest` without the rows of series that nobody looks at.
fn without_retired(
    in_force: &InForce,
    missing: &Missing,
    newest: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ArrowError> {
    if in_force.retired.is_empty() {
        return Ok(newest);
    }
    let one = |rows: RecordBatch| {
        let located = Located::new(std::slice::from_ref(&rows), &missing.keys, missing.time)?;
        let stays: Vec<bool> = located.names.iter().map(|name| !in_force.is_retired(name)).collect();
        let stays: Vec<bool> = located.series.iter().map(|series| stays[*series]).collect();
        filter_record_batch(&rows, &BooleanArray::from(stays))
    };
    newest.into_iter().map(one).collect()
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

/// The commits that rules failed on, for those who watch this process.
fn skipped_in(in_force: &InForce, whole: &Whole) -> SkippedCommits {
    let mut failing = BTreeMap::new();
    for (rule, why) in whole.given_up() {
        // Without one, it was no rule by itself that failed.
        let all = in_force.readings.iter().map(|rule| &rule.name).filter(|_| rule.is_none());
        for rule in rule.into_iter().chain(all) {
            failing.entry(rule.to_string()).or_insert_with(|| why.clone());
        }
    }
    SkippedCommits { count: whole.count_skipped(), failing }
}

#[cfg(test)]
mod tests;
