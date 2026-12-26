//! What happens when the rules have changed since a state was stored: rules and settings that are gone, others that are
//! new, and limits that are other ones. The state says which rule sets it was made with, so this is done once for each
//! part of the source, by whoever stores its next state (spec 36).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use timelake::arrow::array::RecordBatch;
use timelake::arrow::error::ArrowError;

use super::check::{Change, Check, Memory, Reason};
use super::events::Event;
use super::in_force::{InForce, While};
use super::readings::{Found, ReadingRule};
use super::sets::FILE;
use super::state::{Series, State, Whole};
use super::variant::{Variant, Which};
use super::waits::Waits;
use crate::config::OnChange;

impl InForce {
    /// Whether the state was made with a newer version of a rule set than this process knows, or with one that isn't
    /// among those that are `lost`.
    pub(super) fn is_behind(&self, whole: &Whole, lost: &BTreeMap<String, u64>) -> bool {
        whole.rule_sets.iter().any(|(name, number)| match self.numbers.get(name) {
            Some(known) => known < number,
            None => name != FILE && !lost.contains_key(name),
        })
    }

    /// The rule sets that the state was made with and whose files are gone, with their numbers. Nobody knows what they said, so what the
    /// state remembers of their rules stays.
    pub(super) fn lost_sets<'a>(&'a self, whole: &'a Whole) -> impl Iterator<Item = (&'a String, &'a u64)> {
        whole.rule_sets.iter().filter(|(name, _)| *name != FILE && !self.numbers.contains_key(*name))
    }

    pub(super) fn has_lost_a_set(&self, whole: &Whole) -> bool {
        self.lost_sets(whole).next().is_some()
    }

    /// Whether the state was made with other rule sets, or with others that had the same numbers: somebody can have
    /// removed the files and stored new ones.
    pub(super) fn differs_from(&self, whole: &Whole) -> bool {
        let is_gone = |rule: &String| !self.made.contains_key(rule) && !self.set_aside.contains_key(rule.as_str());
        self.numbers.iter().any(|(name, number)| whole.rule_sets.get(name) != Some(number))
            || whole.rule_sets.contains_key(FILE) && !self.numbers.contains_key(FILE)
            || self.made.iter().any(|(rule, made)| whole.made.get(rule) != Some(made))
            || whole.made.keys().any(is_gone) && !self.has_lost_a_set(whole)
    }

    /// Whether `rule` is one of these, also if it can't be used now.
    fn has(&self, rule: &Arc<str>) -> bool {
        let mut about_missing = self.missing.iter().flat_map(|missing| &missing.rules);
        self.set_aside.contains_key(rule)
            || self.readings.iter().any(|reading| reading.name == *rule)
            || about_missing.any(|missing| missing.name == *rule)
    }

    /// The rules that find something else now than those that `whole` was made with. The newest rows have to be looked
    /// at again with them.
    pub(super) fn changed<'a>(&'a self, whole: &Whole) -> Vec<&'a ReadingRule> {
        let is_other = |rule: &&ReadingRule| self.made.get(&*rule.name) != whole.made.get(&*rule.name);
        self.readings.iter().filter(is_other).collect()
    }

    /// Ends what is open of rules, settings, and series that nobody looks at any more, or that have become something
    /// else, and fits the rest to the limits that are in force now. `about_missing` says that it is the state of the
    /// rules about missing data.
    pub(super) fn end_what_is_gone(&self, state: &mut State, about_missing: bool, now: i64, events: &mut Vec<Event>) {
        let is_lost = self.has_lost_a_set(&state.whole);
        let mut gone = vec![];
        // The state about missing data doesn't have all series; the next look at the newest rows ends these groups.
        let retired_groups = if about_missing { HashSet::new() } else { self.retired_groups(state) };
        for is_group in [false, true] {
            for (name, series) in state.of(is_group) {
                let retired = if is_group { retired_groups.contains(name) } else { self.is_retired(name) };
                let last = series.last;
                series.rules.retain(|which, memory| {
                    if !retired && (self.set_aside.contains_key(&which.rule) || is_lost && !self.has(&which.rule)) {
                        // What is open stays so until somebody knows more.
                        return true;
                    }
                    if which.is_while {
                        return self.keeps_while(which, memory);
                    }
                    if !retired && self.is_unclear(which, name, is_group, about_missing) {
                        return true;
                    }
                    let variant = self.variant(which, name, is_group, about_missing);
                    if let Some(variant) = variant.filter(|variant| !retired && variant.goes_on(memory)) {
                        let event = variant.fit(memory, now);
                        events.extend(event.into_iter().map(|told| Event::of(variant, name, told)));
                        return true;
                    }
                    if is_lost && !retired && variant.is_none() && which.key.is_some() {
                        // The setting can be one of the rule set that is gone.
                        return true;
                    }
                    let (telling, variant) = self.last_words(which, name, is_group, about_missing);
                    let mut told = vec![];
                    telling.forget(memory, last, (now, Reason::Change), &mut told);
                    events.extend(told.into_iter().map(|told| Event {
                        which: which.clone(),
                        variant: variant.cloned(),
                        name: name.clone(),
                        told,
                    }));
                    gone.push((is_group, which.clone(), name.clone(), memory.clone()));
                    false
                });
            }
        }
        // They begin anew, or can come back some day.
        for (is_group, which, name, memory) in gone {
            state.whole.remember_told(is_group, &which, &name, &memory);
        }
        state.whole.limit_told();
        state.keep_rules(|rule| is_lost || self.has(rule));
        state.groups.retain(|_, group| !group.rules.is_empty() || !group.behind.is_empty());
    }

    /// Whether what is remembered of the condition of another series is still about that condition.
    fn keeps_while(&self, which: &Which, memory: &Memory) -> bool {
        let rule = self.readings.iter().find(|rule| rule.name == which.rule);
        rule.and_then(|rule| rule.only_while.as_ref()).is_some_and(|only| only.made == memory.made.meaning)
    }

    /// For each of the rules `changed` with a condition on another series that nothing is known of yet: the times (µs) of
    /// the rows to read for it. They are the last ones that the rules have seen of series whose row in `newest` is later:
    /// that one is still to come.
    pub(super) fn before_the_newest<'a>(
        &self,
        changed: &[&'a ReadingRule],
        newest: &[RecordBatch],
        state: &State,
        now: i64,
    ) -> Result<Vec<(&'a While, BTreeSet<i64>)>, ArrowError> {
        let mut wanted = vec![];
        let flush = self.flush(newest, |name| state.last(name), now)?;
        for only in changed.iter().filter_map(|rule| rule.only_while.as_ref()) {
            let (of_rows, names) = flush.named(only.grouping);
            let is_known = |row: &usize| {
                state.groups.get(&names[of_rows[*row]]).is_some_and(|group| group.rules.contains_key(&only.which))
            };
            let last = |row: usize| Some(state.series.get(&flush.located.names[flush.located.series[row]])?.last);
            let rows = (0..of_rows.len()).filter(|row| !is_known(row));
            let times: BTreeSet<i64> =
                rows.filter_map(|row| last(row).filter(|last| flush.located.times[row] > Some(*last))).collect();
            if !times.is_empty() {
                wanted.push((only, times));
            }
        }
        Ok(wanted)
    }

    /// Takes the rows in `newest` as ones that the rules have seen, unless they are among those `to_come`: nobody had
    /// rules about rows when they came.
    pub(super) fn begin_with(
        &self,
        newest: &[RecordBatch],
        to_come: &[RecordBatch],
        state: &mut State,
        now: i64,
    ) -> Result<(), ArrowError> {
        let to_come = self.flush(to_come, |_| None, now)?.located;
        let to_come: HashSet<&Arc<str>> = to_come.names.iter().collect();
        let flush = self.flush(newest, |_| None, now)?;
        for (row, time) in flush.located.times.iter().enumerate().filter(|(row, _)| flush.timely[*row]) {
            let name = &flush.located.names[flush.located.series[row]];
            if let Some(time) = time.filter(|_| !to_come.contains(name)) {
                let series = state.series.entry(name.clone());
                let series = series.or_insert_with(|| Series { last: time, ..Series::default() });
                series.last = series.last.max(time);
            }
        }
        Ok(())
    }

    /// Looks at `newest`, the newest row of each series, with the rules `changed`. A row counts only if it is the last
    /// one that the rules have seen of its series: a later one is still to come. The conditions on other series also go
    /// by the rows `before` those ([`Self::before_the_newest`]), and by those of series that the rules haven't seen,
    /// unless they are among the rows `to_come`.
    pub(super) fn look_at_newest(
        &self,
        changed: &[&ReadingRule],
        (newest, before, to_come): (&[RecordBatch], &[RecordBatch], &[RecordBatch]),
        is_whole: bool,
        state: &mut State,
        now: i64,
    ) -> Result<Found, ArrowError> {
        let mut found = Found::default();
        if newest.iter().all(|rows| rows.num_rows() == 0) {
            return Ok(found);
        }
        let count: usize = newest.iter().map(RecordBatch::num_rows).sum();
        let flush = self.flush(&[newest, before].concat(), |name| state.last(name), now)?;
        let to_come = self.flush(to_come, |_| None, now)?.located;
        let to_come: HashSet<(&str, Option<i64>)> =
            to_come.series.iter().zip(&to_come.times).map(|(series, time)| (&*to_come.names[*series], *time)).collect();
        let (names, times) = (&flush.located.names, &flush.located.times);
        let series = |state: &State, row: usize| state.series.get(&names[flush.located.series[row]]).cloned();
        let timely: Vec<usize> = (0..times.len()).filter(|row| flush.timely[*row]).collect();
        let has_come = |row: &usize| match series(state, *row) {
            Some(series) => times[*row] <= Some(series.last),
            // It can be one of another part of the source, whose rows don't come here.
            None => is_whole && !to_come.contains(&(&*names[flush.located.series[*row]], times[*row])),
        };
        let of_while: Vec<usize> = timely.iter().copied().filter(has_come).collect();
        for rule in changed {
            let last = |row: usize| Some(series(state, row)?.last_of(&rule.name));
            let order = timely.iter().copied().filter(|row| *row < count && last(*row) == times[*row]);
            let order: Vec<usize> = order.collect();
            Self::go_on_with_other_limits(rule, state);
            let is_on = match &rule.only_while {
                None => None,
                Some(only) => {
                    let (_, memories) = only.look(&flush, &of_while, state, false)?;
                    found.remember_while(only, state, memories);
                    Some(only.is_on_now(&flush, state))
                }
            };
            if rule.check.counts_rows() {
                continue;
            }
            let (signals, failed) = rule.signals(&flush.rows, is_on)?;
            found.failed += failed;
            let (of_rows, names) = flush.named(rule.grouping);
            // The newest row of each group that says something.
            let mut rows: BTreeMap<usize, (i64, usize)> = BTreeMap::new();
            for &row in &order {
                if let Some(time) = times[row].filter(|_| signals.seen(row).is_some()) {
                    let known = rows.entry(of_rows[row]).or_insert((time, row));
                    *known = (*known).max((time, row));
                }
            }
            for (group, (time, row)) in rows {
                let name = &names[group];
                let Some(seen) = signals.seen(row) else { continue };
                if rule.grouping > 0 && state.groups.get(name).is_some_and(|g| g.behind.contains_key(&rule.name)) {
                    // Nobody knows whether this is what the rule has looked at last.
                    continue;
                }
                for variant in rule.variants.of(name) {
                    let told = state.whole.told(rule.grouping > 0, &variant.which, name);
                    let series = state.of(rule.grouping > 0).entry(name.clone()).or_default();
                    let old = series.rules.get(&variant.which);
                    if old.is_some_and(|memory| memory.made == variant.made) {
                        continue;
                    }
                    let mut memory = old.cloned().unwrap_or_else(|| variant.nothing(told));
                    let new = old.is_none().then(|| memory.clone());
                    memory.made = variant.made;
                    let change = rule.check_of(variant).again(&mut memory, time, seen, now);
                    let mut told = vec![];
                    if let Some(change) = change {
                        variant.telling.tell(&mut memory, change, signals.value(row), now, &mut told);
                    }
                    found.events.extend(told.into_iter().map(|told| Event::of(variant, name, told)));
                    if rule.grouping > 0 {
                        series.last = series.last.max(time);
                    }
                    if memory.is_empty() || new.is_some_and(|new| memory == new) {
                        series.rules.remove(&variant.which);
                    } else {
                        series.rules.insert(variant.which.clone(), memory);
                    }
                }
            }
        }
        Ok(found)
    }

    /// Of a series or group of which `rule` has missed rows, no row can be looked at again with limits that have changed.
    /// What isn't an incident yet begins anew.
    fn go_on_with_other_limits(rule: &ReadingRule, state: &mut State) {
        for (name, series) in state.of(rule.grouping > 0) {
            if !series.behind.contains_key(&rule.name) {
                continue;
            }
            for (which, memory) in series.of_rule(&rule.name) {
                let variant = rule.variants.find(name, which.key.as_deref());
                if let Some(variant) = variant.filter(|variant| variant.made != memory.made) {
                    rule.check_of(variant).go_on_after_missed_rows(memory);
                }
            }
        }
    }

    /// Says in `state` that it is made with these rules. What they remember has their limits from now on, but for
    /// missing data, whose rules find out by that that theirs are others.
    pub(super) fn sign(&self, state: &mut State, about_missing: bool) {
        if !about_missing {
            for is_group in [false, true] {
                for (name, series) in state.of(is_group) {
                    for (which, memory) in &mut series.rules {
                        if let Some(variant) = self.variant(which, name, is_group, false) {
                            memory.made = variant.made;
                        }
                    }
                }
            }
        }
        let lost: Vec<_> = self.lost_sets(&state.whole).map(|(name, _)| name.clone()).collect();
        let set_aside = |rule: &String| {
            self.set_aside.contains_key(rule.as_str()) || !lost.is_empty() && !self.has(&rule.as_str().into())
        };
        let mut made = std::mem::take(&mut state.whole.made);
        made.retain(|rule, _| set_aside(rule));
        made.extend(self.made.clone());
        state.whole.made = made;
        state.whole.rule_sets.retain(|name, _| lost.contains(name));
        state.whole.rule_sets.extend(self.numbers.clone());
    }
}

impl Variant {
    /// Whether what `memory` has is still of use.
    fn goes_on(&self, memory: &Memory) -> bool {
        let same_limits = memory.made.limits == self.made.limits;
        memory.made.meaning == self.made.meaning && (same_limits || self.on_change == OnChange::Continue)
    }

    /// Fits what a rule that counts rows or waits for them remembers to limits that have changed. The others go by the
    /// newest row ([`InForce::look_at_newest`]).
    fn fit(&self, memory: &mut Memory, now: i64) -> Vec<super::telling::Told> {
        let mut told = vec![];
        if memory.made.limits != self.made.limits {
            let change = match self.check {
                Some(Check::TooOften { count, within }) => Waits::count_again(memory, count as usize, within, now),
                Some(Check::Expected { within }) => {
                    if let (Some(since), Some(waits)) = (memory.since, &mut memory.waits) {
                        waits.due = waits.due.map(|_| since.saturating_add(within));
                    }
                    None
                }
                _ => return told,
            };
            if let Some(change) = change {
                self.telling.tell(memory, change, None, now, &mut told);
            }
            memory.made = self.made;
        }
        told
    }
}

impl Waits {
    /// Counts the rows that are remembered again, `count` of them being too many now if they are `within` of each other.
    /// An incident that is one by the new limits, too, stays the same.
    fn count_again(memory: &mut Memory, count: usize, within: i64, now: i64) -> Option<Change> {
        let old = memory.clone();
        let waits = old.waits.as_deref()?;
        // What ended before has been told.
        let ignored = waits.ignored.clone();
        let known = Self { ended: waits.ended, border: waits.border, ignored, ..Self::default() };
        let mut again = Memory { waits: Some(Box::new(known)), ..Memory::default() };
        for (i, time) in waits.times.iter().enumerate() {
            let known = again.waits.get_or_insert_default();
            if let Some(hash) = waits.hashes.get(i) {
                known.times.push(*time);
                known.hashes.push(*hash);
            }
            Self::count(&mut again, *time, count, within, now, &mut vec![]);
        }
        let mut new = *again.waits.take().unwrap_or_default();
        if new.hashes.is_empty() {
            // More than `count` can matter once the limit is higher again.
            new.times.clone_from(&waits.times);
        }
        let last = waits.times.last().copied().unwrap_or(now);
        let is_over = new.due.is_none_or(|due| due < now);
        let is_open = again.raised && (old.raised || !is_over);
        let (since, rows) = (again.since.unwrap_or_default(), again.rows);
        if !is_open {
            // Of an incident that ends by this, only the rows until now are told. Later ones can be too many again.
            new.ended = new.ended.max(new.due.take()).max(old.raised.then_some(last));
        }
        memory.waits = Some(Box::new(new));
        let change = |raised, since, rows| {
            let until = last.saturating_add(1);
            Some(Change { raised, time: now, since, until, rows: Some(rows), reason: Reason::Change })
        };
        match (old.raised, is_open) {
            (false, true) => {
                (memory.raised, memory.since, memory.rows) = (true, Some(since), rows);
                change(true, since, rows)
            }
            (true, false) => {
                (memory.raised, memory.since, memory.rows) = (false, None, 0);
                change(false, old.since.unwrap_or(last), old.rows)
            }
            _ => None,
        }
    }
}
