//! Looking at the rows of a flush: each series or group by itself, one row after the other.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use timelake::align_batch;
use timelake::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, RecordBatch};
use timelake::arrow::compute::{cast, concat, filter_record_batch};
use timelake::arrow::datatypes::DataType;
use timelake::arrow::error::ArrowError;
use uuid::Uuid;

use super::check::{Check, Memory, Seen};
use super::condition::Condition;
use super::events::{Event, NAMESPACE};
use super::located::{Located, named, without_numbers};
use super::state::{Series, Skipped, State, Whole};
use super::telling::{Telling, Told};
use super::waits::Waits;
use super::{Rules, guarded};
use crate::decode::json_lines;

/// How far ahead of the clock the time of a row may be (µs). A device whose clock is wrong could
/// otherwise keep the rules from looking at anything it sends until that time has come.
pub(super) const AHEAD: i64 = 3_600_000_000;

/// How long after a failure the clock's work is tried again (µs).
pub(super) const AGAIN: i64 = 10_000_000;

/// How often a rule looks at a commit before it is left out: a failure can pass, such as one for lack of memory.
const TRIES: u32 = 3;

/// A rule that looks at each row.
#[derive(Debug)]
pub(super) struct ReadingRule {
    /// Its position in the configuration.
    pub index: usize,
    pub name: Arc<str>,
    pub filter: Option<Condition>,
    /// The column of the value, for a rule about one or for its events.
    pub column: Option<usize>,
    /// What the check asks of a row in SQL: `when` and `clear_when`, or `start`, `expect`, and `abort`.
    pub conditions: Vec<Option<Condition>>,
    pub check: Check,
    /// What it takes for one, as a position in [`Rules::groupings`].
    pub grouping: usize,
    /// Whether each row counts once, whenever it arrives, and not only those that are newer than all before.
    pub counts_late_rows: bool,
    pub telling: Telling,
    /// How long the clock waits for rows that are on their way (µs).
    pub settle: i64,
    /// How often it is to fail from now on.
    #[cfg(test)]
    pub failures: std::sync::atomic::AtomicU32,
    /// The same for the clock.
    #[cfg(test)]
    pub clock_failures: std::sync::atomic::AtomicU32,
}

/// What a rule has to know about each row of a flush.
struct Signals {
    check: Check,
    /// Whether the row counts (`where`).
    counts: Option<BooleanArray>,
    value: Option<Float64Array>,
    conditions: Vec<Option<BooleanArray>>,
}

impl ReadingRule {
    /// The signals of `rows`, and how many rows one of the conditions failed on.
    fn signals(&self, rows: &[RecordBatch]) -> Result<(Signals, usize), ArrowError> {
        let mut failed = 0;
        let mut evaluate = |condition: &Condition| {
            let parts = rows.iter().map(|rows| {
                let (found, more) = condition.evaluate(rows);
                failed += more;
                found
            });
            joined(&parts.collect::<Vec<_>>())
        };
        let counts = self.filter.as_ref().map(&mut evaluate).transpose()?;
        let conditions = self.conditions.iter().map(|condition| condition.as_ref().map(&mut evaluate).transpose());
        let conditions = conditions.collect::<Result<_, _>>()?;
        let value = match self.column {
            Some(column) => {
                let parts = rows.iter().map(|rows| cast(rows.column(column), &DataType::Float64));
                let parts = parts.collect::<Result<Vec<ArrayRef>, _>>()?;
                let parts: Vec<Float64Array> = parts.iter().map(|part| part.as_primitive().clone()).collect();
                Some(joined(&parts)?)
            }
            None => None,
        };
        Ok((Signals { check: self.check, counts, value, conditions }, failed))
    }

    /// Whether it only ever sees rows of a series that are later than all before.
    fn goes_forward(&self) -> bool {
        self.grouping == 0 && !self.counts_late_rows
    }
}

/// `parts` one after the other.
pub(super) fn joined<A: Array + Clone + 'static>(parts: &[A]) -> Result<A, ArrowError> {
    let all = concat(&parts.iter().map(|part| part as &dyn Array).collect::<Vec<_>>())?;
    let all = all.as_any().downcast_ref::<A>().cloned();
    all.ok_or_else(|| ArrowError::ComputeError("joining arrays changed their type".into()))
}

/// Whether a condition is true, unless it is null.
fn at(condition: &BooleanArray, row: usize) -> Option<bool> {
    condition.is_valid(row).then(|| condition.value(row))
}

impl Signals {
    /// The value of a row, if it has one that is a number.
    fn value(&self, row: usize) -> Option<f64> {
        self.value.as_ref().filter(|v| v.is_valid(row)).map(|v| v.value(row))
    }

    /// What `row` says, if it says anything.
    fn seen(&self, row: usize) -> Option<Seen> {
        if self.counts.as_ref().is_some_and(|counts| at(counts, row) != Some(true)) {
            return None;
        }
        let condition = |i: usize| self.conditions.get(i)?.as_ref().map(|condition| at(condition, row));
        let is = |i| condition(i).flatten() == Some(true);
        match self.check {
            Check::Range { .. } | Check::Rate { .. } | Check::Flatline { .. } => self.value(row).map(Seen::Value),
            Check::Sql { .. } => {
                let when = condition(0)??;
                let clear = condition(1).map_or(!when, |clear| clear.unwrap_or(false));
                Some(Seen::Condition { when, clear })
            }
            Check::TooOften { .. } => condition(0).is_none_or(|when| when == Some(true)).then_some(Seen::Counted(true)),
            Check::Expected { .. } => {
                let (start, expect, abort) = (is(0), is(1), is(2));
                (start || expect || abort).then_some(Seen::Answer { start, expect, abort })
            }
        }
    }
}

/// What the rules found in the rows of a flush, or in the newest ones of all series.
#[derive(Debug, Default)]
pub(super) struct Found {
    /// In the order of their times.
    pub events: Vec<Event>,
    /// Rows that weren't gone by: late ones, and those from the future.
    pub skipped: usize,
    /// How often a condition failed on a row.
    pub failed: usize,
    /// Rows that are no longer remembered, since a series or group has more than `limits.max_occurrences`.
    pub forgotten: usize,
    /// Series and groups that are forgotten since there are more than `limits.max_rule_series`, and rows that aren't
    /// remembered any more since there are ten times as many.
    pub dropped: (usize, usize),
    /// Whether the state isn't what it was.
    pub changed: bool,
}

/// Rows that were committed together, which the rules look at now or again.
#[derive(Clone, Copy)]
pub(super) struct Commit<'a> {
    pub rows: &'a [RecordBatch],
    /// The ids that they were appended under.
    pub batches: &'a [Arc<str>],
    /// What the clock said when they came (µs).
    pub at: i64,
    /// The name of the file for the rows, if a rule has to look at them again.
    pub file: &'a str,
}

/// The rows of a flush, and which of them the rules look at.
pub(super) struct Flush {
    rows: Vec<RecordBatch>,
    located: Located,
    /// Those that are newer than every row of their series before them. So what is found depends on the order
    /// of the rows only, and not on how they were cut into batches and commits.
    new: Vec<bool>,
    /// Those with a time, which isn't in the future.
    timely: Vec<bool>,
    /// By position in [`Rules::groupings`]: the group of each row, and the groups' names.
    groups: BTreeMap<usize, (Vec<usize>, Vec<Arc<str>>)>,
}

/// What a rule makes of a flush: nothing of it counts if the rule fails halfway.
#[derive(Default)]
struct Outcome {
    /// What it remembers from now on, with the time of the newest row.
    memories: Vec<(Arc<str>, i64, Memory)>,
    events: Vec<Event>,
    failed: usize,
    /// Rows that are older than all that are remembered.
    too_old: Vec<usize>,
    forgotten: usize,
}

impl Flush {
    /// The groups of the rows in `order`, if `rule` is about groups.
    fn groups_of<'a>(&'a self, rule: &ReadingRule, order: &'a [usize]) -> impl Iterator<Item = &'a Arc<str>> {
        let groups = self.groups.get(&rule.grouping).filter(|_| rule.grouping > 0);
        groups.into_iter().flat_map(|(of_rows, names)| order.iter().map(|row| &names[of_rows[*row]]))
    }
}

impl Rules {
    /// `rows` in the order they arrived, and compared with the time that `last` has for their series: that of the newest
    /// row before them.
    fn flush(&self, rows: &[RecordBatch], last: impl Fn(&str) -> Option<i64>, now: i64) -> Result<Flush, ArrowError> {
        let rows = rows.iter().filter(|rows| rows.num_rows() > 0).map(|rows| self.in_schema(rows));
        let rows = rows.collect::<Result<Vec<_>, _>>()?;
        let located = Located::new(&rows, &self.groupings[0], self.time)?;
        let mut newest: Vec<_> = located.names.iter().map(|name| last(name)).collect();
        let latest = now.saturating_add(AHEAD);
        let timely: Vec<bool> = located.times.iter().map(|time| time.is_some_and(|time| time <= latest)).collect();
        let is_new = |(row, time): (usize, &Option<i64>)| {
            let newest = &mut newest[located.series[row]];
            let is_new = timely[row] && newest.is_none_or(|newest| *time > Some(newest));
            if is_new {
                *newest = *time;
            }
            is_new
        };
        let new = located.times.iter().enumerate().map(is_new).collect();
        let mut groups = BTreeMap::new();
        for grouping in self.readings.iter().map(|rule| rule.grouping).filter(|grouping| *grouping > 0) {
            if let std::collections::btree_map::Entry::Vacant(place) = groups.entry(grouping) {
                place.insert(named(&rows, &self.groupings[grouping])?);
            }
        }
        Ok(Flush { rows, located, new, timely, groups })
    }

    /// The times of the oldest and the newest row of `commit` that a rule could look at.
    pub(super) fn times_of(&self, commit: Commit<'_>) -> Result<Option<(i64, i64)>, ArrowError> {
        let flush = self.flush(commit.rows, |_| None, commit.at)?;
        let times = flush.located.times.iter().zip(&flush.timely);
        let times: Vec<i64> = times.filter(|(_, timely)| **timely).filter_map(|(time, _)| *time).collect();
        Ok(times.iter().copied().min().zip(times.iter().copied().max()))
    }

    /// What the rules find in the rows of `commit`, in the order they arrived, and remember of them in `state`.
    ///
    /// A rule that fails is left out alone, and so is one that has to look at an earlier commit first. `state` remembers
    /// that it has to look at this one again.
    pub(super) fn look_at(&self, commit: Commit<'_>, state: &mut State) -> Result<Found, ArrowError> {
        let flush = self.flush(commit.rows, |name| state.last(name), commit.at)?;
        let before: Vec<_> = flush.located.names.iter().map(|name| state.last(name).unwrap_or(i64::MIN)).collect();
        // Other rules can have the same groups, and see the new rows of them before one fails.
        let all_groups = flush.groups.values().flat_map(|(_, names)| names);
        let groups_before: HashMap<Arc<str>, i64> =
            all_groups.filter_map(|name| Some((name.clone(), state.groups.get(name)?.last))).collect();
        let mut found = Found::default();
        let mut left_out: Vec<bool> = flush.timely.iter().map(|timely| !timely).collect();
        let (mut behind, mut given_up) = (vec![], 0);
        for rule in &self.readings {
            let missed = |series: &Series| series.behind.contains_key(&rule.name);
            let looks_at = if rule.counts_late_rows { &flush.timely } else { &flush.new };
            if !rule.counts_late_rows {
                left_out.iter_mut().zip(looks_at).for_each(|(left_out, new)| *left_out |= !new);
            }
            let order: Vec<usize> = (0..looks_at.len()).filter(|row| looks_at[*row]).collect();
            if order.is_empty() {
                continue;
            }
            let is_held_up = state.whole.waits(Some(&rule.name));
            let looked = if is_held_up {
                Err("the rule has to look at an earlier commit first".to_string())
            } else {
                self.try_with(rule, &flush, &order, state, commit.at, &missed)
            };
            match looked {
                Ok(outcome) => {
                    outcome.too_old.iter().for_each(|row| left_out[*row] = true);
                    found.add(rule, state, outcome);
                    state.whole.has_gone_on(&rule.name);
                    for name in flush.groups_of(rule, &order) {
                        state.groups.get_mut(name).map(|group| group.behind.remove(&rule.name));
                    }
                }
                Err(reason) => {
                    let times = || order.iter().filter_map(|row| flush.located.times[*row]);
                    let is_kept = state.whole.skip(Skipped {
                        rule: Some(rule.name.clone()),
                        file: commit.file.into(),
                        at: commit.at,
                        tries: 0,
                        went_on: false,
                        batches: commit.batches.to_vec(),
                        times: times().min().zip(times().max()),
                        rows: order.len(),
                        reason: reason.clone(),
                        key: None,
                    });
                    if !is_kept {
                        given_up += self.give_up(&rule.name, order.len(), &reason);
                    } else if !is_held_up {
                        tracing::error!(
                            pipeline = %self.counters.pipeline, rule = %rule.name,
                            "the rule can't look at a commit, and tries it again later: {reason}"
                        );
                    }
                    if rule.counts_late_rows {
                        continue;
                    }
                    behind.push(rule.name.clone());
                    for name in flush.groups_of(rule, &order) {
                        let group = state.groups.get_mut(name);
                        let Some(group) = group else { continue };
                        let before = groups_before.get(name).copied().unwrap_or(i64::MIN);
                        // As long as the rule hasn't looked, the first one that it has missed counts.
                        let newest = group.behind.entry(rule.name.clone()).or_insert(before);
                        *newest = if is_kept { *newest } else { i64::MIN };
                    }
                }
            }
        }
        for (row, _) in flush.new.iter().enumerate().filter(|(_, new)| **new) {
            let of = flush.located.series[row];
            let series = state.series.entry(flush.located.names[of].clone()).or_default();
            series.last = flush.located.times[row].unwrap_or(series.last);
            series.behind.retain(|rule, _| behind.contains(rule) || self.miss_rows().any(|other| other == rule));
            let missing = self.miss_rows().filter(|rule| series.rules.contains_key(*rule));
            for rule in behind.iter().chain(missing) {
                series.behind.entry(rule.clone()).or_insert(before[of]);
            }
            found.changed = true;
        }
        if found.changed {
            // Nobody knows of which groups the rows are that such a rule would have looked at.
            for group in state.groups.values_mut() {
                for rule in self.miss_rows().filter(|rule| group.rules.contains_key(*rule)) {
                    group.behind.insert(rule.clone(), i64::MIN);
                }
            }
        }
        found.skipped = left_out.iter().filter(|left_out| **left_out).count() + given_up;
        Ok(found)
    }

    /// Goes through the rows of `flush` in `order` with one rule, a few times if it fails.
    fn try_with(
        &self,
        rule: &ReadingRule,
        flush: &Flush,
        order: &[usize],
        state: &State,
        now: i64,
        missed: &dyn Fn(&Series) -> bool,
    ) -> Result<Outcome, String> {
        let mut tries = 1;
        loop {
            match guarded(|| self.look_with(rule, flush, order, state, now, missed)) {
                Err(_) if tries < TRIES => tries += 1,
                looked => return looked,
            }
        }
    }

    /// What one rule finds in the rows of `skipped`, a commit that it failed on. It looks at them as it would have done
    /// then: no row that it has looked at since is older than one of them that counts. The order matters in a group, too,
    /// except for rows that come too often, and nothing says which of them the rule has looked at since.
    pub(super) fn look_again(
        &self,
        rule: &ReadingRule,
        commit: Commit<'_>,
        skipped: &Skipped,
        state: &mut State,
    ) -> Result<Found, ArrowError> {
        let last = |name: &str| state.series.get(name).map(|series| series.last_of(&rule.name)).or(state.whole.border);
        let flush = self.flush(commit.rows, last, commit.at)?;
        let looks_at = if rule.counts_late_rows { &flush.timely } else { &flush.new };
        let order: Vec<usize> = (0..looks_at.len()).filter(|row| looks_at[*row]).collect();
        let is_too_late = skipped.went_on && rule.grouping > 0 && !rule.is_order_free();
        let (all, order) = (order.clone(), if is_too_late { vec![] } else { order });
        // An earlier commit that the rule goes on without can have had rows of any series, and one that it never looks at
        // of those that it has seen no later row of.
        let has_missed = state.whole.has_given_up(Some(&rule.name));
        let outcome = self.look_with(rule, &flush, &order, state, commit.at, &|series| {
            let last = series.last_of(&rule.name);
            has_missed || rule.grouping > 0 && last == i64::MIN || state.whole.has_lost_after(&rule.name, last)
        })?;
        let newest: HashMap<Arc<str>, i64> =
            outcome.memories.iter().map(|(name, last, _)| (name.clone(), *last)).collect();
        for name in flush.groups_of(rule, &all) {
            let Some(group) = state.groups.get_mut(name) else { continue };
            let Some(marker) = group.behind.get_mut(&rule.name) else { continue };
            if is_too_late {
                *marker = i64::MIN;
            } else {
                *marker = newest.get(name).copied().unwrap_or(*marker).max(*marker);
            }
        }
        let left_out = skipped.rows.saturating_sub(order.len()) + outcome.too_old.len();
        let mut found = Found { skipped: left_out, ..Found::default() };
        state.whole.has_gone_on(&rule.name);
        found.add(rule, state, outcome);
        for row in order.into_iter().filter(|_| !rule.counts_late_rows) {
            let name = &flush.located.names[flush.located.series[row]];
            let (Some(series), Some(time)) = (state.series.get_mut(name), flush.located.times[row]) else { continue };
            if time < series.last {
                series.behind.insert(rule.name.clone(), time);
            } else {
                series.behind.remove(&rule.name);
            }
        }
        Ok(found)
    }

    /// Goes through the rows of `flush` in `order` with one rule. `missed` says of a series or group whether the rule
    /// has missed rows of it.
    fn look_with(
        &self,
        rule: &ReadingRule,
        flush: &Flush,
        order: &[usize],
        state: &State,
        now: i64,
        missed: &dyn Fn(&Series) -> bool,
    ) -> Result<Outcome, ArrowError> {
        let border = state.whole.border;
        #[cfg(test)]
        ReadingRule::fail_if_asked(&rule.failures)?;
        let (signals, failed) = rule.signals(&flush.rows)?;
        let mut outcome = Outcome { failed, ..Outcome::default() };
        let (of_rows, names) =
            flush.groups.get(&rule.grouping).map_or((&flush.located.series, &flush.located.names), |(r, n)| (r, n));
        let mut order = order.to_vec();
        order.sort_by_key(|row| of_rows[*row]);
        let hashes = if rule.counts_late_rows { self.hashes(&flush.rows, &order, &signals)? } else { vec![] };
        let known = if rule.grouping == 0 { &state.series } else { &state.groups };
        let (mut changes, mut told) = (vec![], vec![]);
        for of_group in order.chunk_by(|a, b| of_rows[*a] == of_rows[*b]) {
            let name = &names[of_rows[of_group[0]]];
            let before = known.get(name);
            let old = before.and_then(|series| series.rules.get(&rule.name));
            let mut memory = old.cloned().unwrap_or_else(|| Memory {
                newest_event: state.whole.told(rule.grouping > 0, &rule.name, name),
                ..Memory::default()
            });
            let seen = before.map(|series| series.last_of(&rule.name));
            rule.adopt(&mut memory, border, seen);
            let new = old.is_none().then(|| memory.clone());
            // For a rule that counts late rows, those that are missed can still come, but only the clock waits for them.
            let is_unclear = || rule.counts_late_rows && rule.can_have_missed(&memory, &state.whole);
            if before.is_some_and(missed) || is_unclear() {
                rule.check.go_on_after_missed_rows(&mut memory);
            }
            let mut last = seen.unwrap_or(i64::MIN);
            for &row in of_group {
                let Some(time) = flush.located.times[row] else { continue };
                last = last.max(time);
                let Some(seen) = signals.seen(row) else { continue };
                if let Some(hash) = hashes.get(row).copied().flatten() {
                    let waits = memory.waits.get_or_insert_default();
                    let is_old = waits.border.is_some_and(|border| time <= border);
                    let (is_news, forgotten) = waits.see(time, hash, self.most_occurrences);
                    outcome.forgotten += forgotten;
                    if !is_news {
                        outcome.too_old.extend(is_old.then_some(row));
                        continue;
                    }
                }
                rule.check.next(&mut memory, time, seen, now, &mut changes);
                for change in changes.drain(..) {
                    rule.telling.tell(&mut memory, change, signals.value(row), now, &mut told);
                }
            }
            if rule.goes_forward() {
                rule.telling.tidy(&mut memory, last);
                rule.check.tidy(&mut memory, last);
            }
            outcome.events.extend(told.drain(..).map(|told| rule.event(name, told)));
            if new.is_some_and(|new| memory == new) {
                continue;
            }
            let is_later = before.is_none_or(|before| last > before.last);
            if Some(&memory) != old && (old.is_some() || memory != Memory::default()) || rule.grouping > 0 && is_later {
                outcome.memories.push((name.clone(), last, memory));
            }
        }
        Ok(outcome)
    }

    /// For each row of `order` that says something, what tells it from others: a hash of all its values, but not
    /// of the time at which it was inserted. A row that is sent again has another one of these.
    fn hashes(&self, rows: &[RecordBatch], order: &[usize], signals: &Signals) -> Result<Vec<Option<u64>>, ArrowError> {
        let mut says = vec![false; rows.iter().map(RecordBatch::num_rows).sum()];
        for row in order {
            says[*row] = signals.seen(*row).is_some();
        }
        let mut hashes = vec![None; says.len()];
        let mut first = 0;
        for rows in rows {
            let says = &says[first..first + rows.num_rows()];
            let which = (0..says.len()).filter(|row| says[*row]);
            let rows = filter_record_batch(&rows.project(&self.values)?, &BooleanArray::from(says.to_vec()))?;
            let without_numbers = without_numbers(&rows)?;
            for (at, (row, line)) in which.zip(json_lines(&rows)?.lines()).enumerate() {
                let mut line = std::borrow::Cow::from(line);
                // They are null in the JSON, like a value that is missing.
                for position in without_numbers.get(&at).into_iter().flatten() {
                    let value = cast(&rows.column(*position).slice(at, 1), &DataType::Utf8)?;
                    line.to_mut()
                        .push_str(&[" ", &position.to_string(), "=", value.as_string::<i32>().value(0)].concat());
                }
                let (hash, _) = Uuid::new_v5(&NAMESPACE, line.as_bytes()).as_u64_pair();
                hashes[first + row] = Some(hash);
            }
            first += says.len();
        }
        Ok(hashes)
    }

    /// Adds to `found` what nobody can wait for any longer when the clock says `now`. A wait begins at `from` at the
    /// earliest. Returns when it is time for the next one.
    pub(super) fn what_is_over(&self, state: &mut State, now: i64, from: i64, found: &mut Found) -> Option<i64> {
        // Rows that a rule still has to look at can be what it waits for.
        let waits = |rule: Option<&Arc<str>>| state.whole.waits(rule);
        let is_held_up = waits(None) || self.readings.iter().any(|rule| waits(Some(&rule.name)));
        let mut next = is_held_up.then(|| now.saturating_add(AGAIN));
        if waits(None) {
            return next;
        }
        let rules: BTreeMap<&str, &ReadingRule> =
            self.readings.iter().filter(|rule| !waits(Some(&rule.name))).map(|rule| (&*rule.name, rule)).collect();
        for (name, series) in state.series.iter_mut().chain(&mut state.groups) {
            // Also in a commit that there is no record of any more there can be a row that ends a wait.
            for (rule, last) in &series.behind {
                let is_gone = *last == i64::MIN || !state.whole.has_skipped(rule);
                if let Some((rule, memory)) = rules.get(&**rule).zip(series.rules.get_mut(rule)).filter(|_| is_gone) {
                    let before = memory.clone();
                    rule.check.go_on_after_missed_rows(memory);
                    found.changed |= *memory != before;
                }
            }
            for (rule, memory) in &mut series.rules {
                if memory.waits.is_none() && memory.joined.is_none() {
                    continue;
                }
                let Some(rule) = rules.get(&**rule) else { continue };
                found.changed |= memory.set_right(now);
                let Some((at, _)) = rule.next_wait(memory, from) else { continue };
                if at > now {
                    next = Some(next.map_or(at, |next| next.min(at)));
                    continue;
                }
                if rule.has_lost_what_it_waits_for(memory, &state.whole) {
                    // Nobody can ever tell whether it came. An incident that is open can end all the same.
                    let before = memory.clone();
                    rule.check.go_on_after_missed_rows(memory);
                    if *memory != before {
                        found.changed = true;
                        continue;
                    }
                }
                // A row that the rule went on without could end the wait, or make it longer.
                if rule.can_have_missed(memory, &state.whole) {
                    continue;
                }
                let before = memory.clone();
                let at = match guarded(|| {
                    #[cfg(test)]
                    ReadingRule::fail_if_asked(&rule.clock_failures)?;
                    Ok(rule.what_is_over(memory, now, from))
                }) {
                    Ok((told, at)) => {
                        found.changed = true;
                        found.events.extend(told.into_iter().map(|told| rule.event(name, told)));
                        at
                    }
                    Err(why) => {
                        *memory = before;
                        found.failed += 1;
                        tracing::error!(
                            pipeline = %self.counters.pipeline, rule = %rule.name, about = %name,
                            "the rule can't do what it is time for, and tries it again: {why}"
                        );
                        Some(now.saturating_add(AGAIN))
                    }
                };
                next = [next, at].into_iter().flatten().min();
            }
        }
        next
    }

    /// `rows`, which may be from before a change of the table's schema, in the one it has now.
    pub(super) fn in_schema(&self, rows: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        let schema = rows.schema();
        let there = (0..schema.fields().len()).filter(|i| self.schema.field_with_name(schema.field(*i).name()).is_ok());
        let there: Vec<usize> = there.collect();
        align_batch(&rows.project(&there)?, &self.schema).map_err(|e| ArrowError::ExternalError(e.into()))
    }
}

impl Memory {
    /// Puts right what a clock wrote here that was ahead of the one that says `now`. Otherwise a wait would last for as
    /// much longer. Returns whether there was such a thing.
    pub(super) fn set_right(&mut self, now: i64) -> bool {
        let of_waits = self.waits.as_mut().map(|waits| &mut waits.arrived);
        let of_held = self.joined.as_mut().and_then(|joined| joined.held.as_mut()).map(|held| &mut held.arrived);
        let mut was_wrong = false;
        for arrived in of_waits.into_iter().chain(of_held).filter(|arrived| **arrived > now) {
            // Nobody knows when it arrived. So the rows that could still come get all their time from now on.
            *arrived = now;
            was_wrong = true;
        }
        was_wrong
    }
}

/// What a series or group waits for.
enum Wait {
    /// For rows to come, or not to come.
    OfCheck,
    /// For `min_interval` to be over.
    OfTelling,
}

impl ReadingRule {
    /// What goes out because nobody can wait for more in `memory` when the clock says `now`, and when it is time for the
    /// next thing.
    fn what_is_over(&self, memory: &mut Memory, now: i64, from: i64) -> (Vec<Told>, Option<i64>) {
        let (mut changes, mut told) = (vec![], vec![]);
        while let Some((at, what)) = self.next_wait(memory, from) {
            if at > now {
                return (told, Some(at));
            }
            match what {
                Wait::OfCheck => {
                    self.check.over(memory, &mut changes);
                    for change in changes.drain(..) {
                        self.telling.tell(memory, change, None, now, &mut told);
                    }
                }
                Wait::OfTelling => self.telling.over(memory, &mut told),
            }
        }
        (told, None)
    }

    /// The next thing that `memory` waits for, and when the clock has to act on it. No wait begins before `from`.
    fn next_wait(&self, memory: &Memory, from: i64) -> Option<(i64, Wait)> {
        let at = |(due, arrived): (i64, i64)| due.max(arrived).max(from).saturating_add(self.settle);
        let check = Check::due(memory).map(|due| (due.0, at(due), Wait::OfCheck));
        let telling = self.telling.due(memory).map(|due| (due.0, at(due), Wait::OfTelling));
        // In the order of the times that their events have.
        let first = check.into_iter().chain(telling).min_by_key(|(due, ..)| *due)?;
        Some((first.1, first.2))
    }

    /// Makes `memory` fit the rule, which can have been another one when it was stored, or be new.
    /// It is about rows up to `last`.
    fn adopt(&self, memory: &mut Memory, border: Option<i64>, last: Option<i64>) {
        if !self.counts_late_rows {
            memory.waits.iter_mut().for_each(|waits| waits.hashes.clear());
            return;
        }
        let waits = memory.waits.get_or_insert_with(|| Box::new(Waits { border, ..Waits::default() }));
        if waits.hashes.len() != waits.times.len() {
            // It has counted rows without `late_rows: count`. They may come again, and nothing tells them from others.
            waits.times.clear();
            waits.hashes.clear();
            waits.border = waits.border.max(last);
        }
    }

    /// Whether the rule goes on without a commit in which a row can be that ends what `memory` waits for.
    fn can_have_missed(&self, memory: &Memory, whole: &Whole) -> bool {
        let Some((due, _)) = Check::due(memory) else { return false };
        let is_ours = |skipped: &&Skipped| skipped.rule.as_ref().is_none_or(|other| *other == self.name);
        let began = self.check.began(due);
        whole.skipped.iter().filter(is_ours).any(|skipped| skipped.matters_to(began, due))
    }

    /// Whether a row can be in a commit that nobody can look at any more that ends what `memory` waits for.
    pub(super) fn has_lost_what_it_waits_for(&self, memory: &Memory, whole: &Whole) -> bool {
        Check::due(memory).is_some_and(|(due, _)| whole.has_lost_for(&self.name, (self.check.began(due), due)))
    }

    /// Whether it doesn't matter to what it finds in which order the rows of a group come.
    fn is_order_free(&self) -> bool {
        self.counts_late_rows || matches!(self.check, Check::TooOften { .. })
    }

    pub(super) fn event(&self, name: &Arc<str>, told: Told) -> Event {
        Event { rule: self.index, name: name.clone(), told }
    }

    #[cfg(test)]
    fn fail_if_asked(failures: &std::sync::atomic::AtomicU32) -> Result<(), ArrowError> {
        use std::sync::atomic::Ordering::SeqCst;
        let asked = failures.try_update(SeqCst, SeqCst, |left| left.checked_sub(1));
        if asked.is_ok() { Err(ArrowError::ComputeError("a test wants it to fail".into())) } else { Ok(()) }
    }
}

impl Found {
    /// Adds what was found later.
    pub(super) fn join(&mut self, later: Self) {
        let Self { events, skipped, failed, forgotten, dropped, changed } = later;
        self.events.extend(events);
        self.skipped += skipped;
        self.failed += failed;
        self.forgotten += forgotten;
        self.dropped = (self.dropped.0 + dropped.0, self.dropped.1 + dropped.1);
        self.changed |= changed;
    }

    fn add(&mut self, rule: &ReadingRule, state: &mut State, outcome: Outcome) {
        self.failed += outcome.failed;
        self.forgotten += outcome.forgotten;
        self.events.extend(outcome.events);
        for (name, last, memory) in outcome.memories {
            self.changed = true;
            let known = state.of(rule.grouping > 0).entry(name).or_insert_with(|| Series { last, ..Series::default() });
            if rule.grouping > 0 {
                known.last = known.last.max(last);
            }
            if memory == Memory::default() {
                known.rules.remove(&rule.name);
            } else {
                known.rules.insert(rule.name.clone(), memory);
            }
        }
    }
}
