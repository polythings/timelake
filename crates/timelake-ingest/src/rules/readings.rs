//! Looking at the rows of a flush: each series or group by itself, one row after the other.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use timelake::align_batch;
use timelake::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, RecordBatch};
use timelake::arrow::compute::{cast, concat, filter_record_batch};
use timelake::arrow::datatypes::DataType;
use timelake::arrow::error::ArrowError;
use uuid::Uuid;

use super::check::{Check, Memory, Reading, Seen};
use super::condition::Condition;
use super::events::{Event, NAMESPACE};
use super::guarded;
use super::in_force::{InForce, While};
use super::located::{Located, named, without_numbers};
use super::state::{Series, Skipped, State, Whole};
use super::telling::Told;
use super::variant::{Made, Variant, Variants, Which};
use super::waits::Waits;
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
    pub name: Arc<str>,
    pub filter: Option<Condition>,
    /// The column of the value, for a rule about one or for its events.
    pub column: Option<usize>,
    /// What the check asks of a row in SQL: `when` and `clear_when`, or `start`, `expect`, and `abort`.
    pub conditions: Vec<Option<Condition>>,
    /// Which kind of check it is. The limits are those of the variant.
    pub check: Check,
    /// What it takes for one, as a position in [`InForce::groupings`].
    pub grouping: usize,
    /// Whether each row counts once, whenever it arrives, and not only those that are newer than all before.
    pub counts_late_rows: bool,
    pub only_while: Option<While>,
    pub variants: Variants,
    /// How often it is to fail from now on.
    #[cfg(test)]
    pub failures: std::sync::atomic::AtomicU32,
    /// The same for the clock.
    #[cfg(test)]
    pub clock_failures: std::sync::atomic::AtomicU32,
}

/// What a rule has to know about each row of a flush.
pub(super) struct Signals {
    check: Check,
    /// Whether the condition of another series was true when the row came, as far as somebody knows.
    is_on: Option<Vec<Option<bool>>>,
    /// Whether the row counts (`where`).
    counts: Option<BooleanArray>,
    value: Option<Float64Array>,
    conditions: Vec<Option<BooleanArray>>,
}

impl ReadingRule {
    /// The signals of `rows`, and how many rows one of the conditions failed on.
    pub(super) fn signals(
        &self,
        rows: &[RecordBatch],
        is_on: Option<Vec<Option<bool>>>,
    ) -> Result<(Signals, usize), ArrowError> {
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
        Ok((Signals { check: self.check, is_on, counts, value, conditions }, failed))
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
pub(super) fn at(condition: &BooleanArray, row: usize) -> Option<bool> {
    condition.is_valid(row).then(|| condition.value(row))
}

impl Signals {
    /// The value of a row, if it has one that is a number.
    pub(super) fn value(&self, row: usize) -> Option<f64> {
        self.value.as_ref().filter(|v| v.is_valid(row)).map(|v| v.value(row))
    }

    /// What `row` says, if it says anything.
    pub(super) fn seen(&self, row: usize) -> Option<Seen> {
        self.seen_if(row, self.is_on.as_ref().map_or(Some(true), |is_on| is_on[row]))
    }

    /// Whether `row` would say something to a rule that counts rows or waits for them if the condition of another series
    /// had been true.
    fn is_ignored(&self, row: usize) -> bool {
        self.is_on.is_some() && self.seen(row).is_none() && self.seen_if(row, Some(true)).is_some()
    }

    fn seen_if(&self, row: usize, is_on: Option<bool>) -> Option<Seen> {
        if self.counts.as_ref().is_some_and(|counts| at(counts, row) != Some(true)) {
            return None;
        }
        if is_on != Some(true) && !self.check.counts_rows() {
            return Some(if is_on.is_none() { Seen::Unknown } else { Seen::Off });
        }
        let is_on = is_on == Some(true);
        let condition = |i: usize| self.conditions.get(i)?.as_ref().map(|condition| at(condition, row));
        let is = |i| condition(i).flatten() == Some(true);
        match self.check {
            Check::Range { .. } | Check::Rate { .. } | Check::Flatline { .. } => self.value(row).map(Seen::Value),
            Check::Sql { .. } => {
                let when = condition(0)??;
                let clear = condition(1).map_or(!when, |clear| clear.unwrap_or(false));
                Some(Seen::Condition { when, clear })
            }
            Check::TooOften { .. } if !is_on => None,
            Check::TooOften { .. } => condition(0).is_none_or(|when| when == Some(true)).then_some(Seen::Counted(true)),
            Check::Expected { .. } => {
                // A wait that has begun goes on.
                let (start, expect, abort) = (is_on && is(0), is(1), is(2));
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
    pub rows: Vec<RecordBatch>,
    pub located: Located,
    /// Those that are newer than every row of their series before them. So what is found depends on the order
    /// of the rows only, and not on how they were cut into batches and commits.
    new: Vec<bool>,
    /// Those with a time, which isn't in the future.
    pub timely: Vec<bool>,
    /// Those of series that nobody looks at. They are neither new nor timely.
    retired: Vec<bool>,
    /// By position in [`InForce::groupings`]: the group of each row, and the groups' names.
    groups: BTreeMap<usize, (Vec<usize>, Vec<Arc<str>>)>,
}

/// What a rule makes of a flush: nothing of it counts if the rule fails halfway.
#[derive(Default)]
struct Outcome {
    /// What it remembers from now on, with the time of the newest row.
    memories: Vec<(Arc<str>, i64, Which, Memory)>,
    /// The same for the condition of another series.
    of_while: OfWhile,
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

impl InForce {
    /// `rows` in the order they arrived, and compared with the time that `last` has for their series: that of the newest
    /// row before them.
    pub(super) fn flush(
        &self,
        rows: &[RecordBatch],
        last: impl Fn(&str) -> Option<i64>,
        now: i64,
    ) -> Result<Flush, ArrowError> {
        let rows = rows.iter().filter(|rows| rows.num_rows() > 0).map(|rows| self.in_schema(rows));
        let rows = rows.collect::<Result<Vec<_>, _>>()?;
        let located = Located::new(&rows, &self.groupings[0], self.time)?;
        let mut newest: Vec<_> = located.names.iter().map(|name| last(name)).collect();
        let latest = now.saturating_add(AHEAD);
        let is_retired: Vec<bool> = located.names.iter().map(|name| self.is_retired(name)).collect();
        let retired: Vec<bool> = located.series.iter().map(|series| is_retired[*series]).collect();
        let timely = located.times.iter().zip(&retired);
        let timely = timely.map(|(time, retired)| !retired && time.is_some_and(|time| time <= latest));
        let timely: Vec<bool> = timely.collect();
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
        let of_while = self.readings.iter().filter_map(|rule| Some(rule.only_while.as_ref()?.grouping));
        for grouping in self.readings.iter().map(|rule| rule.grouping).chain(of_while).filter(|grouping| *grouping > 0)
        {
            if let std::collections::btree_map::Entry::Vacant(place) = groups.entry(grouping) {
                place.insert(named(&rows, &self.groupings[grouping])?);
            }
        }
        Ok(Flush { rows, located, new, timely, retired, groups })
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
        let left_out = flush.timely.iter().zip(&flush.retired).map(|(timely, retired)| !timely && !retired);
        let mut left_out: Vec<bool> = left_out.collect();
        let (mut behind, mut given_up) = (vec![], 0);
        for rule in &self.readings {
            let missed = |series: &Series| series.behind.contains_key(&rule.name);
            let looks_at = if rule.counts_late_rows { &flush.timely } else { &flush.new };
            if !rule.counts_late_rows {
                let late = looks_at.iter().zip(&flush.retired).map(|(new, retired)| !new && !retired);
                left_out.iter_mut().zip(late).for_each(|(left_out, late)| *left_out |= late);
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
                    if !is_kept || state.whole.has_given_up(Some(&rule.name)) {
                        state.forget_while(Some(&rule.name));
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
        // Of rules that the state remembers and nobody looks with now.
        let has_others = self.has_others(&state.whole);
        let is_other = |rule: &Arc<str>| has_others && !self.readings.iter().any(|reading| reading.name == *rule);
        for (row, _) in flush.new.iter().enumerate().filter(|(_, new)| **new) {
            let of = flush.located.series[row];
            let series = state.series.entry(flush.located.names[of].clone()).or_default();
            series.last = flush.located.times[row].unwrap_or(series.last);
            series.behind.retain(|rule, _| behind.contains(rule) || is_other(rule));
            let others = series.rules.keys().map(|which| &which.rule).filter(|rule| is_other(rule));
            for rule in behind.iter().chain(others) {
                series.behind.entry(rule.clone()).or_insert(before[of]);
            }
            if has_others {
                self.forget_runs(&flush.located.names[of], false, series);
            }
            found.changed = true;
        }
        if found.changed && has_others {
            // Nobody knows of which groups the rows are that such a rule would have looked at.
            for (name, group) in &mut state.groups {
                group.rules.retain(|which, _| !(which.is_while && is_other(&which.rule)));
                let others = group.rules.keys().map(|which| &which.rule).filter(|rule| is_other(rule));
                group.behind.extend(others.map(|rule| (rule.clone(), i64::MIN)));
                self.forget_runs(name, true, group);
            }
        }
        found.skipped = left_out.iter().filter(|left_out| **left_out).count() + given_up;
        Ok(found)
    }

    /// Whether the state can remember something of rules that aren't among these: they can't be used now, or their rule
    /// set is gone.
    fn has_others(&self, whole: &Whole) -> bool {
        !self.set_aside.is_empty() || self.has_lost_a_set(whole)
    }

    /// Forgets what isn't an incident yet of settings that aren't there now: they miss rows of the series or group.
    fn forget_runs(&self, name: &str, is_group: bool, series: &mut Series) {
        for (which, memory) in series.rules.iter_mut().filter(|(which, _)| which.key.is_some()) {
            if self.variant(which, name, is_group, false).is_none() {
                memory.forget_run();
            }
        }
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
            match guarded(|| self.look_with(rule, flush, order, state, now, Gap { is_late: false, missed })) {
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
        let missed = |series: &Series| {
            let last = series.last_of(&rule.name);
            has_missed || rule.grouping > 0 && last == i64::MIN || state.whole.has_lost_after(&rule.name, last)
        };
        let gap = Gap { is_late: skipped.went_on, missed: &missed };
        let mut outcome = self.look_with(rule, &flush, &order, state, commit.at, gap)?;
        // One of those can have had a later row for it.
        outcome.of_while.retain(|(_, last, _)| !has_missed && !state.whole.has_lost_after(&rule.name, *last));
        let newest: HashMap<Arc<str>, i64> =
            outcome.memories.iter().map(|(name, last, ..)| (name.clone(), *last)).collect();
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

    /// Goes through the rows of `flush` in `order` with one rule.
    fn look_with(
        &self,
        rule: &ReadingRule,
        flush: &Flush,
        order: &[usize],
        state: &State,
        now: i64,
        Gap { is_late, missed }: Gap<'_>,
    ) -> Result<Outcome, ArrowError> {
        let border = state.whole.border;
        #[cfg(test)]
        ReadingRule::fail_if_asked(&rule.failures)?;
        let mut outcome = Outcome::default();
        let is_on = match &rule.only_while {
            None => None,
            Some(only) => {
                let (is_on, of_while) = only.look(flush, order, state, is_late)?;
                outcome.of_while = of_while;
                Some(is_on)
            }
        };
        let (signals, failed) = rule.signals(&flush.rows, is_on)?;
        outcome.failed = failed;
        let (of_rows, names) = flush.named(rule.grouping);
        let mut order = order.to_vec();
        order.sort_by_key(|row| of_rows[*row]);
        let hashes = if rule.counts_late_rows { self.hashes(&flush.rows, &order, &signals)? } else { vec![] };
        let known = if rule.grouping == 0 { &state.series } else { &state.groups };
        for of_group in order.chunk_by(|a, b| of_rows[*a] == of_rows[*b]) {
            let name = &names[of_rows[of_group[0]]];
            let before = known.get(name);
            let times = &flush.located.times;
            let seen = before.map(|series| series.last_of(&rule.name));
            let last = of_group.iter().filter_map(|row| times[*row]).fold(seen.unwrap_or(i64::MIN), i64::max);
            let is_later = before.is_none_or(|before| last > before.last);
            for variant in rule.variants.of(name) {
                let old = before.and_then(|series| series.rules.get(&variant.which));
                let nothing = || variant.nothing(state.whole.told(rule.grouping > 0, &variant.which, name));
                let mut memory = old.cloned().unwrap_or_else(nothing);
                rule.adopt(&mut memory, border, seen);
                let new = old.is_none().then(|| memory.clone());
                let check = rule.check_of(variant);
                // For a rule that counts late rows, those that are missed can still come, but only the clock waits for
                // them.
                let is_unclear = || rule.counts_late_rows && rule.can_have_missed(check, &memory, &state.whole);
                if before.is_some_and(missed) || is_unclear() {
                    check.go_on_after_missed_rows(&mut memory);
                }
                let look = Look { rule, variant, signals: &signals, hashes: &hashes, times, now };
                self.look_at_group(&look, of_group, name, &mut memory, &mut outcome);
                if rule.goes_forward() {
                    variant.telling.tidy(&mut memory, last);
                    check.tidy(&mut memory, last);
                }
                if new.is_some_and(|new| memory == new) {
                    continue;
                }
                let is_other = Some(&memory) != old && (old.is_some() || !memory.is_empty());
                if is_other || rule.grouping > 0 && is_later {
                    outcome.memories.push((name.clone(), last, variant.which.clone(), memory));
                }
            }
        }
        Ok(outcome)
    }

    /// Goes through the rows `of_group`, which belong to the series or group `name`.
    fn look_at_group(
        &self,
        look: &Look<'_>,
        of_group: &[usize],
        name: &Arc<str>,
        memory: &mut Memory,
        outcome: &mut Outcome,
    ) {
        let Look { rule, variant, signals, hashes, times, now } = *look;
        let (mut changes, mut told) = (vec![], vec![]);
        for &row in of_group {
            let (Some(time), seen) = (times[row], signals.seen(row)) else { continue };
            if let Some(hash) = hashes.get(row).copied().flatten() {
                let waits = memory.waits.get_or_insert_default();
                let is_old = waits.border.is_some_and(|border| time <= border);
                let (is_news, forgotten) = waits.see(time, hash, seen.is_none(), self.most_occurrences);
                outcome.forgotten += forgotten;
                if !is_news {
                    outcome.too_old.extend(is_old.then_some(row));
                    continue;
                }
            }
            let Some(seen) = seen else { continue };
            rule.check_of(variant).next(memory, time, seen, now, &mut changes);
            for change in changes.drain(..) {
                variant.telling.tell(memory, change, signals.value(row), now, &mut told);
            }
        }
        outcome.events.extend(told.drain(..).map(|told| Event::of(variant, name, told)));
    }

    /// For each row of `order` that says something, or would if a condition on another series was true, what tells it from others: a hash of all its values, but not
    /// of the time at which it was inserted. A row that is sent again has another one of these.
    fn hashes(&self, rows: &[RecordBatch], order: &[usize], signals: &Signals) -> Result<Vec<Option<u64>>, ArrowError> {
        let mut says = vec![false; rows.iter().map(RecordBatch::num_rows).sum()];
        for row in order {
            says[*row] = signals.seen(*row).is_some() || signals.is_ignored(*row);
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
            let is_gone = |(rule, last): &(&Arc<str>, &i64)| **last == i64::MIN || !state.whole.has_skipped(rule);
            let gone: Vec<_> = series.behind.iter().filter(is_gone).map(|(rule, _)| rule.clone()).collect();
            for rule in gone.iter().filter_map(|rule| rules.get(&**rule)) {
                for (_, memory) in series.of_rule(&rule.name) {
                    let before = memory.clone();
                    rule.check.go_on_after_missed_rows(memory);
                    found.changed |= *memory != before;
                }
            }
            for (which, memory) in &mut series.rules {
                if memory.waits.is_none() && memory.joined.is_none() {
                    continue;
                }
                let Some(rule) = rules.get(&*which.rule) else { continue };
                let Some(variant) = rule.variants.find(name, which.key.as_deref()) else { continue };
                let check = rule.check_of(variant);
                found.changed |= memory.set_right(now);
                let Some((at, _)) = variant.next_wait(memory, from) else { continue };
                if at > now {
                    next = Some(next.map_or(at, |next| next.min(at)));
                    continue;
                }
                if rule.has_lost_what_it_waits_for(check, memory, &state.whole) {
                    // Nobody can ever tell whether it came. An incident that is open can end all the same.
                    let before = memory.clone();
                    check.go_on_after_missed_rows(memory);
                    if *memory != before {
                        found.changed = true;
                        continue;
                    }
                }
                // A row that the rule went on without could end the wait, or make it longer.
                if rule.can_have_missed(check, memory, &state.whole) {
                    continue;
                }
                let before = memory.clone();
                let at = match guarded(|| {
                    #[cfg(test)]
                    ReadingRule::fail_if_asked(&rule.clock_failures)?;
                    Ok(variant.what_is_over(check, memory, now, from))
                }) {
                    Ok((told, at)) => {
                        found.changed = true;
                        found.events.extend(told.into_iter().map(|told| Event::of(variant, name, told)));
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

/// What a rule hasn't looked at before the rows that it looks at now.
struct Gap<'a> {
    /// Whether it has looked at later ones.
    is_late: bool,
    /// Whether it has missed rows of a series or group.
    missed: &'a dyn Fn(&Series) -> bool,
}

/// What a rule goes by when it looks at the rows of a series or group.
struct Look<'a> {
    rule: &'a ReadingRule,
    variant: &'a Arc<Variant>,
    signals: &'a Signals,
    /// See [`InForce::hashes`].
    hashes: &'a [Option<u64>],
    times: &'a [Option<i64>],
    now: i64,
}

impl Flush {
    /// The group of each row and the names of the groups, for a grouping.
    pub(super) fn named(&self, grouping: usize) -> (&[usize], &[Arc<str>]) {
        self.groups.get(&grouping).map_or((&self.located.series, &self.located.names), |(rows, names)| (rows, names))
    }
}

/// What a condition of another series remembers of each group whose newest row is another one now: the group's name and
/// the time of that row besides.
pub(super) type OfWhile = Vec<(Arc<str>, i64, Memory)>;

impl While {
    /// Whether the condition was true when each row of `flush` came, going by those in `order` and what `state` knows.
    /// It doesn't matter how the rows were cut into batches, only in which order they came. `None` if nobody knows: no
    /// row has said it yet, or the rule has missed some. If it `is_late`, the rule has looked at later rows, and what
    /// `state` knows can be of those.
    pub(super) fn look(
        &self,
        flush: &Flush,
        order: &[usize],
        state: &State,
        is_late: bool,
    ) -> Result<(Vec<Option<bool>>, OfWhile), ArrowError> {
        let evaluate = |condition: &Condition| {
            joined(&flush.rows.iter().map(|rows| condition.evaluate(rows).0).collect::<Vec<_>>())
        };
        let (counts, when) = (evaluate(&self.filter)?, evaluate(&self.when)?);
        let (of_rows, names) = flush.named(self.grouping);
        let known = |name: &Arc<str>| state.groups.get(name)?.rules.get(&self.which)?.before;
        let mut newest: Vec<Option<Reading>> = names.iter().map(|name| known(name).filter(|_| !is_late)).collect();
        let mut changed = vec![false; names.len()];
        let mut is_on = vec![None; of_rows.len()];
        for &row in order {
            let newest = &mut newest[of_rows[row]];
            if let Some(time) = flush.located.times[row].filter(|_| at(&counts, row) == Some(true))
                && newest.is_none_or(|newest| time > newest.time)
            {
                let value = if at(&when, row) == Some(true) { 1.0 } else { 0.0 };
                *newest = Some(Reading { time, value });
                changed[of_rows[row]] = true;
            }
            is_on[row] = newest.map(|newest| newest.value > 0.0);
        }
        let changed = (0..names.len()).filter(|group| changed[*group]);
        let of_while = changed.filter_map(|group| {
            let before = newest[group]?;
            let made = Made { limits: 0, meaning: self.made };
            Some((names[group].clone(), before.time, Memory { before: Some(before), made, ..Memory::default() }))
        });
        Ok((is_on, of_while.collect()))
    }

    /// Whether the condition is true for each row of `flush` by what `state` knows now, if it does.
    pub(super) fn is_on_now(&self, flush: &Flush, state: &State) -> Vec<Option<bool>> {
        let (of_rows, names) = flush.named(self.grouping);
        let is_on = |name: &Arc<str>| {
            let newest = state.groups.get(name).and_then(|group| group.rules.get(&self.which)?.before);
            newest.map(|newest| newest.value > 0.0)
        };
        let is_on: Vec<Option<bool>> = names.iter().map(is_on).collect();
        of_rows.iter().map(|group| is_on[*group]).collect()
    }
}

/// What a series or group waits for.
enum Wait {
    /// For rows to come, or not to come.
    OfCheck,
    /// For `min_interval` to be over.
    OfTelling,
}

impl Variant {
    /// What goes out because nobody can wait for more in `memory` when the clock says `now`, and when it is time for the
    /// next thing.
    fn what_is_over(&self, check: Check, memory: &mut Memory, now: i64, from: i64) -> (Vec<Told>, Option<i64>) {
        let (mut changes, mut told) = (vec![], vec![]);
        while let Some((at, what)) = self.next_wait(memory, from) {
            if at > now {
                return (told, Some(at));
            }
            match what {
                Wait::OfCheck => {
                    check.over(memory, &mut changes);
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
}

impl ReadingRule {
    /// What it compares for a series or group.
    pub(super) fn check_of(&self, variant: &Variant) -> Check {
        variant.check.unwrap_or(self.check)
    }

    /// Makes `memory` fit the rule, which can have been another one when it was stored, or be new.
    /// It is about rows up to `last`.
    pub(super) fn adopt(&self, memory: &mut Memory, border: Option<i64>, last: Option<i64>) {
        if !self.counts_late_rows {
            if let Some(waits) = &mut memory.waits {
                waits.hashes.clear();
                waits.ignored.clear();
            }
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
    fn can_have_missed(&self, check: Check, memory: &Memory, whole: &Whole) -> bool {
        let Some((due, _)) = Check::due(memory) else { return false };
        let is_ours = |skipped: &&Skipped| skipped.rule.as_ref().is_none_or(|other| *other == self.name);
        let began = check.began(due);
        whole.skipped.iter().filter(is_ours).any(|skipped| skipped.matters_to(began, due))
    }

    /// Whether a row can be in a commit that nobody can look at any more that ends what `memory` waits for.
    pub(super) fn has_lost_what_it_waits_for(&self, check: Check, memory: &Memory, whole: &Whole) -> bool {
        Check::due(memory).is_some_and(|(due, _)| whole.has_lost_for(&self.name, (check.began(due), due)))
    }

    /// Whether it doesn't matter to what it finds in which order the rows of a group come.
    fn is_order_free(&self) -> bool {
        self.counts_late_rows || matches!(self.check, Check::TooOften { .. })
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
        for (name, last, which, memory) in outcome.memories {
            self.changed = true;
            let known = state.of(rule.grouping > 0).entry(name).or_insert_with(|| Series { last, ..Series::default() });
            if rule.grouping > 0 {
                known.last = known.last.max(last);
            }
            if memory.is_empty() {
                known.rules.remove(&which);
            } else {
                known.rules.insert(which, memory);
            }
        }
        if let Some(only) = &rule.only_while {
            self.remember_while(only, state, outcome.of_while);
        }
    }

    pub(super) fn remember_while(&mut self, only: &While, state: &mut State, memories: OfWhile) {
        for (name, last, memory) in memories {
            let known = state.groups.entry(name).or_default();
            // A commit that is looked at again can have older rows.
            if known.rules.get(&only.which).and_then(|known| known.before).is_some_and(|before| before.time > last) {
                continue;
            }
            self.changed = true;
            known.last = known.last.max(last);
            known.rules.insert(only.which.clone(), memory);
        }
    }
}
