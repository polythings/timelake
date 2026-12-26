//! What the rules remember between commits, series by series, and how it is stored: as Parquet, with
//! a row for each series and rule, which is fast to write and can be queried. The events that were
//! found on the way to this state are in the same file, a row each in a column of their own.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use timelake::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    new_null_array,
};
use timelake::arrow::buffer::OffsetBuffer;
use timelake::arrow::compute::{cast, filter, is_not_null};
use timelake::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, TimeUnit};
use timelake::arrow::error::ArrowError;
use timelake::datafusion::parquet::arrow::ArrowWriter;
use timelake::datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use timelake::datafusion::parquet::basic::{Compression, Encoding, ZstdLevel};
use timelake::datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use timelake::datafusion::parquet::file::metadata::KeyValue;
use timelake::datafusion::parquet::file::properties::WriterProperties;

use uuid::Uuid;

use super::check::{Memory, Reading};
use super::events::NAMESPACE;
use super::readings::AHEAD;
use super::telling::{Held, Joined, Open};
use super::variant::Which;
use super::waits::Waits;

/// The form it is stored in, in the file's metadata. A new kind of rule adds columns, which are null in
/// older files, and needs no new version. What an older Timelake would read wrongly does.
const VERSION: &str = "1";
const VERSION_KEY: &str = "timelake.rules-state-version";

/// The id of the table that the state is about, in the file's metadata: one that was dropped and
/// created again has other rows.
const TABLE_KEY: &str = "timelake.table-uuid";

/// What isn't about a series or group ([`Whole`]), in the file's metadata as JSON.
const WHOLE_KEY: &str = "timelake.rules-state";

/// The column with the events: a struct of their table's columns, null for what the rules remember.
/// Only a file with events has it.
const EVENT: &str = "event";

/// The rows that are written and read at a time.
const ROWS: usize = 8_192;

/// What the rules remember of the series they have seen.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct State {
    pub series: HashMap<Arc<str>, Series>,
    /// The groups of rules about several series ([`RuleConfig::per`](crate::config::RuleConfig::per)). They are apart,
    /// since a group can have the name of a series: one with a null in the other columns of the key.
    pub groups: HashMap<Arc<str>, Series>,
    pub whole: Whole,
}

/// What the rules remember of a part of the source as a whole.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Whole {
    /// The number of the next event.
    next: Option<i64>,
    /// The time of the newest row (µs) of all series and groups that were forgotten, since there were too many.
    /// Those that aren't known count from then on only.
    pub border: Option<i64>,
    /// Of the series and of the groups that were forgotten, those that a row can still come of with the time of their last
    /// event.
    told: [LastEvents; 2],
    /// By rule, the latest of the times that there was no place for in `told`. It counts for all that aren't there.
    told_others: [BTreeMap<Arc<str>, i64>; 2],
    /// The commits that a rule failed on.
    pub skipped: Vec<Skipped>,
    /// The commits that no rule can look at again: there was no place for them.
    lost: Vec<Lost>,
    /// The numbers of the rule sets that this was made with. A process that knows older ones has to read them first.
    pub rule_sets: BTreeMap<String, u64>,
    /// For each rule, a hash of all that decides what it finds, its settings included. If it is another one now, the
    /// newest rows have to be looked at again.
    pub made: BTreeMap<String, u64>,
}

/// By rule, the time of the last event (µs) about a series or group, by the key of the setting, if it is one of those.
type LastEvents = BTreeMap<Arc<str>, ByName>;

/// A list in JSON, whose objects have no such keys.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(from = "Vec<Last>", into = "Vec<Last>")]
struct ByName(BTreeMap<(Arc<str>, Option<Arc<str>>), i64>);

/// The name, the key, and the time.
type Last = (Arc<str>, Option<Arc<str>>, i64);

impl From<Vec<Last>> for ByName {
    fn from(all: Vec<Last>) -> Self {
        Self(all.into_iter().map(|(name, key, time)| ((name, key), time)).collect())
    }
}

impl From<ByName> for Vec<Last> {
    fn from(all: ByName) -> Self {
        all.0.into_iter().map(|((name, key), time)| (name, key, time)).collect()
    }
}

/// Commits that a rule failed on and never looks at.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Lost {
    /// `None` if it was no rule by itself that failed.
    rule: Option<Arc<str>>,
    count: usize,
    /// From when to when their rows are (µs), as far as that is known: in ascending order, and apart from each other.
    times: Vec<(i64, i64)>,
    /// When the last one came whose rows' times aren't known (µs).
    unknown: Option<i64>,
    /// The [key](Skipped::key) of the last one.
    last: Option<u64>,
}

/// A commit that rules couldn't look at.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Skipped {
    /// `None` if it was no rule by itself that failed.
    pub rule: Option<Arc<str>>,
    /// The file with its rows, as they came ([`Journal::put_rows`](super::journal::Journal::put_rows)).
    pub file: String,
    /// When they came (µs).
    pub at: i64,
    /// How many looks have failed since the one that it came with.
    pub tries: u32,
    /// Whether the rule has looked at later ones without having looked at this.
    pub went_on: bool,
    /// The first ids that its rows were appended under.
    pub batches: Vec<Arc<str>>,
    /// The times of its first and its last row (µs).
    pub times: Option<(i64, i64)>,
    pub rows: usize,
    pub reason: String,
    /// What tells the commit from others when its batches are sent again, unless they have no ids.
    pub key: Option<u64>,
}

/// So many looks a rule tries a commit again before it goes on without it. Until then, the later ones wait, so that a
/// failure that passes changes nothing.
const LOOKS: u32 = 5;

/// Of how many series and groups that were forgotten the time of the last event is remembered, for each rule.
const MOST_TOLD: usize = 1_000;

/// How many commits are remembered that rules failed on.
const MOST_SKIPPED: usize = 100;

/// How many spans of time are remembered of the commits that a rule never looks at. With more, the two that are the
/// nearest to each other become one.
const MOST_SPANS: usize = 20;

impl Whole {
    /// The numbers of `count` more events, from the returned one on. A state that begins anew has higher
    /// ones than all before it, also if somebody removed the files.
    pub(super) fn number(&mut self, count: usize) -> i64 {
        let first = self.next.unwrap_or_else(|| Utc::now().timestamp_micros());
        self.next = Some(first.saturating_add(count.try_into().unwrap_or(i64::MAX)));
        first
    }

    /// The time of the last event of `rule` about a series or group that was forgotten, if a new one could have the same.
    pub(super) fn told(&self, is_group: bool, which: &Which, name: &Arc<str>) -> Option<i64> {
        let of = usize::from(is_group);
        let own = self.told[of].get(&which.rule).and_then(|times| times.0.get(&(name.clone(), which.key.clone())));
        own.or_else(|| self.told_others[of].get(&which.rule)).copied()
    }

    /// Remembers the time of the last event of what `memory` was about. If it comes back, its next event has to be later,
    /// or it could have the same id. [`Self::limit_told`] has to follow.
    pub(super) fn remember_told(&mut self, is_group: bool, which: &Which, name: &Arc<str>, memory: &Memory) {
        let Some(time) = memory.newest_event else { return };
        let times = self.told[usize::from(is_group)].entry(which.rule.clone()).or_default();
        let newest = times.0.entry((name.clone(), which.key.clone())).or_insert(time);
        *newest = time.max(*newest);
    }

    /// Remembers only the latest one of the oldest of these times beyond a limit.
    pub(super) fn limit_told(&mut self) {
        for (told, others) in self.told.iter_mut().zip(&mut self.told_others) {
            for (rule, ByName(times)) in told {
                let extra = times.len().saturating_sub(MOST_TOLD);
                if extra == 0 {
                    continue;
                }
                let mut order: Vec<_> = times.iter().map(|(name, time)| (*time, name.clone())).collect();
                order.sort_unstable();
                for (time, name) in order.drain(..extra) {
                    times.remove(&name);
                    let latest = others.entry(rule.clone()).or_insert(time);
                    *latest = time.max(*latest);
                }
            }
        }
    }

    /// Remembers that a commit has to be looked at again, once if its batches are sent again. Returns whether there is
    /// place for it.
    pub(super) fn skip(&mut self, mut skipped: Skipped) -> bool {
        skipped.key = skipped.make_key();
        let is_same =
            |rule: &Option<Arc<str>>, key| skipped.key.is_some() && (rule, key) == (&skipped.rule, skipped.key);
        if self.skipped.iter().any(|other| is_same(&other.rule, other.key)) {
            return true;
        }
        if self.lost.iter().any(|lost| is_same(&lost.rule, lost.last)) {
            return false;
        }
        if self.skipped.len() == MOST_SKIPPED {
            self.lose(&skipped);
            return false;
        }
        if self.has_given_up(skipped.rule.as_ref()) {
            skipped.tries = LOOKS;
        }
        skipped.shorten();
        self.skipped.push(skipped);
        true
    }

    /// Remembers that another look at `skipped` has failed. If there is no hope, the rule goes on without it at once.
    pub(super) fn skip_again(&mut self, mut skipped: Skipped, reason: String, is_hopeless: bool) {
        let is_last = is_hopeless || self.has_given_up(skipped.rule.as_ref());
        (skipped.tries, skipped.reason) = (if is_last { LOOKS } else { skipped.tries + 1 }, reason);
        skipped.shorten();
        self.skipped.push(skipped);
    }

    /// Remembers that a look failed in which rules looked at commits again. Any of these can be the reason. Returns the
    /// rules that go on without one from now on, with `None` for all at once.
    pub(super) fn all_failed_again(&mut self, reason: &str) -> Vec<Option<Arc<str>>> {
        let waited: Vec<_> = self.skipped.iter().map(Skipped::waits).collect();
        for skipped in self.skipped.iter_mut().filter(|skipped| skipped.waits()) {
            skipped.tries += 1;
            skipped.reason = reason.into();
            skipped.shorten();
        }
        if self.skipped.iter().any(|skipped| skipped.tries == LOOKS) {
            self.skipped.iter_mut().for_each(|skipped| skipped.tries = LOOKS);
        }
        let given_up = self.skipped.iter().zip(waited).filter(|(skipped, waited)| *waited && !skipped.waits());
        given_up.map(|(skipped, _)| skipped.rule.clone()).collect()
    }

    /// Remembers that `rule` has looked at something else after the commits that it goes on without.
    pub(super) fn has_gone_on(&mut self, rule: &Arc<str>) {
        let of_rule = self.skipped.iter_mut().filter(|skipped| skipped.rule.as_ref() == Some(rule));
        of_rule.filter(|skipped| !skipped.waits()).for_each(|skipped| skipped.went_on = true);
    }

    /// Remembers only that `skipped` was there. No rule looks at it again.
    pub(super) fn lose(&mut self, skipped: &Skipped) {
        let place = self.lost.iter().position(|lost| lost.rule == skipped.rule).unwrap_or_else(|| {
            self.lost.push(Lost { rule: skipped.rule.clone(), count: 0, times: vec![], unknown: None, last: None });
            self.lost.len() - 1
        });
        let lost = &mut self.lost[place];
        lost.count += 1;
        lost.last = skipped.key;
        match skipped.times {
            Some(times) => lost.add(times),
            None => lost.unknown = lost.unknown.max(Some(skipped.at)),
        }
    }

    /// Whether no rule can look any more at a commit that `rule` failed on.
    pub(super) fn has_lost(&self, rule: &Arc<str>) -> bool {
        self.lost.iter().any(|lost| lost.rule.as_ref().is_none_or(|other| other == rule))
    }

    /// Whether `rule` can have missed rows for good of a series or group whose newest row that it has looked at is of
    /// the time `last`. Those of an unknown time are at most [`AHEAD`] of the commit.
    pub(super) fn has_lost_after(&self, rule: &Arc<str>, last: i64) -> bool {
        self.lost.iter().filter(|lost| lost.rule.as_ref().is_none_or(|other| other == rule)).any(|lost| {
            let newest = lost.times.last().map(|(_, to)| *to);
            newest.max(lost.newest_unknown()).is_some_and(|newest| last <= newest)
        })
    }

    /// Whether a row can be in one of these commits that matters to a wait of `rule` for rows of the times from `began`
    /// to `due`.
    pub(super) fn has_lost_for(&self, rule: &Arc<str>, (began, due): (i64, i64)) -> bool {
        let of_rule = self.lost.iter().filter(|lost| lost.rule.as_ref().is_none_or(|other| other == rule));
        of_rule.into_iter().any(|lost| {
            lost.times.iter().any(|(first, last)| *first <= due && began <= *last)
                || lost.newest_unknown().is_some_and(|newest| began <= newest)
        })
    }

    /// The commits that were lost don't count any more. Returns how many these were.
    pub(super) fn forget_lost(&mut self) -> usize {
        std::mem::take(&mut self.lost).into_iter().map(|lost| lost.count).sum()
    }

    /// Whether the rule goes on without a commit that it failed on. Then the failure isn't one that passes, and holding
    /// up the rule for the next one would only make its events late.
    pub(super) fn has_given_up(&self, rule: Option<&Arc<str>>) -> bool {
        self.skipped.iter().any(|skipped| skipped.rule.as_ref() == rule && !skipped.waits())
    }

    /// Whether there is a commit that `rule` can look at again.
    pub(super) fn has_skipped(&self, rule: &Arc<str>) -> bool {
        self.skipped.iter().any(|skipped| skipped.rule.as_ref() == Some(rule))
    }

    /// Whether `rule` has to look at an earlier commit first, or all rules, for `None`.
    pub(super) fn waits(&self, rule: Option<&Arc<str>>) -> bool {
        self.skipped.iter().any(|skipped| skipped.rule.as_ref() == rule && skipped.waits())
    }

    /// The files with rows that have to be looked at again.
    pub(super) fn files(&self) -> BTreeSet<String> {
        self.skipped.iter().map(|skipped| skipped.file.clone()).collect()
    }

    /// The rules that go on without a commit that they failed on, and why, with `None` for all at once.
    pub(super) fn given_up(&self) -> BTreeMap<Option<&Arc<str>>, String> {
        let mut given_up = BTreeMap::<_, (usize, &str)>::new();
        for skipped in self.skipped.iter().filter(|skipped| !skipped.waits()) {
            let (count, reason) = given_up.entry(skipped.rule.as_ref()).or_default();
            (*count, *reason) = (*count + 1, &skipped.reason);
        }
        let why = |(count, reason)| format!("it goes on without {count} commits that it failed on: {reason}");
        given_up.into_iter().map(|(rule, given_up)| (rule, why(given_up))).collect()
    }

    pub(super) fn count_skipped(&self) -> usize {
        self.skipped.len() + self.lost.iter().map(|lost| lost.count).sum::<usize>()
    }
}

impl Lost {
    /// The time that the newest row can have of those whose times aren't known.
    fn newest_unknown(&self) -> Option<i64> {
        self.unknown.map(|at| at.saturating_add(AHEAD))
    }

    /// Adds the times of one more commit.
    fn add(&mut self, (mut first, mut last): (i64, i64)) {
        self.times.retain(|(from, to)| {
            let is_apart = *to < first || last < *from;
            if !is_apart {
                (first, last) = (first.min(*from), last.max(*to));
            }
            is_apart
        });
        let place = self.times.partition_point(|(from, _)| *from < first);
        self.times.insert(place, (first, last));
        if self.times.len() > MOST_SPANS {
            let gap = |next: &usize| self.times[*next].0.saturating_sub(self.times[next - 1].1);
            if let Some(next) = (1..self.times.len()).min_by_key(gap) {
                let (_, last) = self.times.remove(next);
                self.times[next - 1].1 = last;
            }
        }
    }
}

impl Skipped {
    fn make_key(&self) -> Option<u64> {
        let Self { batches, times, rows, .. } = self;
        let text = (!batches.is_empty()).then(|| serde_json::json!([batches, times, rows]).to_string())?;
        Some(Uuid::new_v5(&NAMESPACE, text.as_bytes()).as_u64_pair().0)
    }

    /// Cuts what only a person reads. All records are read and written with every commit, and a commit can have
    /// thousands of batches.
    fn shorten(&mut self) {
        let cut = |text: &str, most| text.char_indices().nth(most).map(|(end, _)| format!("{}...", &text[..end]));
        self.batches.truncate(3);
        for id in &mut self.batches {
            *id = cut(id, 100).map_or_else(|| id.clone(), Arc::from);
        }
        self.reason = cut(&self.reason, 300).unwrap_or_else(|| std::mem::take(&mut self.reason));
    }

    /// Whether a row of this commit can matter to a wait for rows of the times from `began` to `due`.
    pub(super) fn matters_to(&self, began: i64, due: i64) -> bool {
        self.times.map_or(began <= self.at.saturating_add(AHEAD), |(first, last)| first <= due && began <= last)
    }

    /// Whether the rule looks at nothing else before it has looked at this.
    pub(super) fn waits(&self) -> bool {
        self.tries < LOOKS
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Series {
    /// The time of the newest row the rules have looked at (µs). Of a series, they look at later ones only.
    pub last: i64,
    /// For those that remember something.
    pub rules: BTreeMap<Which, Memory>,
    /// For a rule that has missed the newest rows: the time of the newest one that it has looked at, or `i64::MIN`. Of
    /// a group, `i64::MIN` also says that the rule never looks at them.
    pub behind: BTreeMap<Arc<str>, i64>,
}

impl Series {
    /// The time of the newest row that `rule` has looked at.
    pub(super) fn last_of(&self, rule: &str) -> i64 {
        self.behind.get(rule).copied().unwrap_or(self.last)
    }

    /// Whether there is something that `rule` remembers.
    pub(super) fn remembers(&self, rule: &str) -> bool {
        self.rules.keys().any(|which| *which.rule == *rule && !which.is_while)
    }

    /// What `rule` remembers, with its own limits and with those of settings.
    pub(super) fn of_rule<'a>(&'a mut self, rule: &'a str) -> impl Iterator<Item = (&'a Which, &'a mut Memory)> {
        self.rules.iter_mut().filter(move |(which, _)| *which.rule == *rule && !which.is_while)
    }

    fn has_raised(&self) -> bool {
        self.rules.values().any(|memory| memory.raised || memory.joined.as_ref().is_some_and(|j| j.held.is_some()))
    }
}

/// A series or group that was forgotten. Rules can have open incidents of it.
pub(super) struct Forgotten {
    pub name: Arc<str>,
    pub is_group: bool,
    pub series: Series,
}

impl State {
    /// The time up to which rows of `series` don't count any more.
    pub(super) fn last(&self, series: &str) -> Option<i64> {
        self.series.get(series).map(|s| s.last).or(self.whole.border)
    }

    /// Those that belong to rules about whole series, or about groups.
    pub(super) fn of(&mut self, groups: bool) -> &mut HashMap<Arc<str>, Series> {
        if groups { &mut self.groups } else { &mut self.series }
    }

    /// Forgets the rules that aren't `there`, apart from their memories.
    pub(super) fn keep_rules(&mut self, there: impl Fn(&Arc<str>) -> bool) {
        for series in self.series.values_mut().chain(self.groups.values_mut()) {
            series.behind.retain(|rule, _| there(rule));
        }
        self.whole.skipped.retain(|skipped| skipped.rule.as_ref().is_none_or(&there));
        self.whole.lost.retain(|lost| lost.rule.as_ref().is_none_or(&there));
        for (told, others) in self.whole.told.iter_mut().zip(&mut self.whole.told_others) {
            // It can come back, and one time for all is enough for that.
            for (rule, ByName(times)) in told.extract_if(.., |rule, _| !there(rule)) {
                let latest = times.into_values().chain(others.get(&rule).copied()).max();
                others.extend(latest.map(|latest| (rule, latest)));
            }
            while others.len() > MOST_TOLD {
                let oldest = others.iter().min_by_key(|(_, time)| **time).map(|(rule, _)| rule.clone());
                oldest.map(|rule| others.remove(&rule));
            }
        }
    }

    /// Puts right how far rules have come that have nothing to look at again.
    pub(super) fn tidy_behind(&mut self) {
        let behind: HashSet<&Arc<str>> =
            self.whole.skipped.iter().filter_map(|skipped| skipped.rule.as_ref()).collect();
        for series in self.series.values_mut().filter(|series| !series.behind.is_empty()) {
            // The rule never looks at those rows, and still has missed them.
            let left = series.behind.iter_mut().filter(|(rule, _)| !behind.contains(rule));
            left.for_each(|(_, last)| *last = series.last);
        }
        for group in self.groups.values_mut().filter(|group| !group.behind.is_empty()) {
            group.behind.retain(|rule, last| behind.contains(rule) || *last == i64::MIN);
        }
    }

    /// Remembers that `rule` never looks at rows that it has missed. Which groups they are of isn't known any more.
    pub(super) fn never_looks(&mut self, rule: Option<&Arc<str>>) {
        for (other, last) in self.groups.values_mut().flat_map(|group| &mut group.behind) {
            if rule.is_none_or(|rule| rule == other) {
                *last = i64::MIN;
            }
        }
        self.forget_while(rule);
    }

    /// Forgets what the condition of another series was for `rule`, or for all of them: a row that it goes on without
    /// can have said something else.
    pub(super) fn forget_while(&mut self, rule: Option<&Arc<str>>) {
        for group in self.groups.values_mut() {
            group.rules.retain(|which, _| !which.is_while || rule.is_some_and(|rule| *rule != which.rule));
        }
    }

    /// Forgets series until there are at most `most`, first those without an incident, and of these
    /// the ones with the oldest rows. The same for groups. Returns the forgotten ones.
    pub(super) fn shrink(&mut self, most: usize) -> Vec<Forgotten> {
        let mut forgotten = vec![];
        for is_group in [false, true] {
            let all = self.of(is_group);
            let extra = all.len().saturating_sub(most);
            if extra == 0 {
                continue;
            }
            // Some more than needed, so that this isn't done for each new series.
            let extra = extra.saturating_add(most / 10).min(all.len());
            let mut order: Vec<_> = all.iter().map(|(name, s)| (s.has_raised(), s.last, name.clone())).collect();
            order.sort_unstable();
            for (_, last, name) in order.drain(..extra) {
                if let Some(series) = self.of(is_group).remove(&name) {
                    self.whole.border = self.whole.border.max(Some(last));
                    forgotten.push(Forgotten { name, is_group, series });
                }
            }
        }
        forgotten
    }

    /// [Remembers](Whole::remember_told) the last events of what was `forgotten`, as long as a row that counts can come
    /// with the time of one.
    pub(super) fn remember_told(&mut self, forgotten: &[Forgotten]) {
        for Forgotten { name, is_group, series } in forgotten {
            for (which, memory) in &series.rules {
                self.whole.remember_told(*is_group, which, name, memory);
            }
        }
        // A group can get rows of any series that is still known. A rule that looks at a commit again gets some that aren't
        // later than the series' last one.
        let of_series = |series: &Series| series.behind.values().copied().fold(series.last, i64::min);
        let of_known = self.series.values().map(of_series).min();
        let border = self.whole.border.unwrap_or(i64::MIN);
        let gone = [border, of_known.map_or(border, |last| last.min(border))];
        for ((all, others), gone) in self.whole.told.iter_mut().zip(&mut self.whole.told_others).zip(gone) {
            for ByName(times) in all.values_mut() {
                times.retain(|_, time| *time > gone);
            }
            all.retain(|_, times| !times.0.is_empty());
            others.retain(|_, time| *time > gone);
        }
        self.whole.limit_told();
    }

    /// Whether there are more than `most` series or groups, or more than `most_occurrences` of the rows that are
    /// remembered since each may count only once.
    pub(super) fn is_over(&self, most: usize, most_occurrences: usize) -> bool {
        self.series.len().max(self.groups.len()) > most || self.count_occurrences() > most_occurrences
    }

    fn count_occurrences(&self) -> usize {
        let all = self.series.values().chain(self.groups.values()).flat_map(|series| series.rules.values());
        all.map(|memory| memory.waits.as_ref().map_or(0, |waits| waits.remembered().len() + waits.ignored.len())).sum()
    }

    /// Forgets the oldest of the rows that are remembered since each may count only once, until there are at
    /// most `most`. They don't count from then on. Returns how many are forgotten. The first to go are those that don't
    /// count, about which nobody has to hear.
    pub(super) fn shrink_occurrences(&mut self, most: usize) -> usize {
        let mut count = self.count_occurrences();
        if count <= most {
            return 0;
        }
        let extra = (count - most).saturating_add(most / 10);
        let mut ignored: Vec<i64> = self.waits_mut().flat_map(|waits| &waits.ignored).map(|(time, _)| *time).collect();
        let border = if ignored.len() <= extra { i64::MAX } else { *ignored.select_nth_unstable(extra - 1).1 };
        self.waits_mut().for_each(|waits| waits.ignored.retain(|(time, _)| *time > border));
        count = self.count_occurrences();
        if count <= most {
            return 0;
        }
        let all = self.series.values().chain(self.groups.values()).flat_map(|series| series.rules.values());
        let waits = all.filter_map(|memory| memory.waits.as_ref());
        let mut times: Vec<i64> = waits.flat_map(|waits| waits.remembered()).copied().collect();
        let extra = (count - most).saturating_add(most / 10).min(count) - 1;
        let (_, border, _) = times.select_nth_unstable(extra);
        let border = *border;
        self.waits_mut().for_each(|waits| waits.forget_up_to(border));
        count - self.count_occurrences()
    }

    fn waits_mut(&mut self) -> impl Iterator<Item = &mut Waits> {
        let all = self.series.values_mut().chain(self.groups.values_mut()).flat_map(|series| series.rules.values_mut());
        all.filter_map(|memory| memory.waits.as_deref_mut())
    }

    /// The state for storage, with the id of the `table` it is about, and with `events`, which have
    /// one schema.
    pub(super) fn encode(&self, table: &str, events: &[RecordBatch]) -> ParquetResult<Vec<u8>> {
        // In order, since names that begin alike take little space then.
        let mut rows = vec![];
        for (is_group, all) in [(false, &self.series), (true, &self.groups)] {
            let mut all: Vec<_> = all.iter().collect();
            all.sort_unstable_by_key(|(name, _)| *name);
            rows.extend(all.into_iter().flat_map(|(name, series)| rows_of(is_group, name, series)));
        }
        let whole = serde_json::to_string(&self.whole).map_err(|e| ParquetError::External(e.into()))?;
        let metadata = [(VERSION_KEY, VERSION), (TABLE_KEY, table), (WHOLE_KEY, &whole)];
        let metadata = metadata.map(|(key, value)| KeyValue::new(key.into(), value.to_string()));
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_column_dictionary_enabled("series".into(), false)
            .set_column_encoding("series".into(), Encoding::DELTA_BYTE_ARRAY)
            .set_key_value_metadata(Some(metadata.into()))
            .build();
        let event = events.first().map(|events| DataType::Struct(events.schema_ref().fields().clone()));
        let fields = own_fields().into_iter().chain(event.clone().map(|event| Field::new(EVENT, event, true)));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let mut out = vec![];
        let mut writer = ArrowWriter::try_new(&mut out, schema.clone(), Some(properties))?;
        for rows in rows.chunks(ROWS) {
            let no_events = event.iter().map(|event| new_null_array(event, rows.len()));
            let columns = columns(rows)?.into_iter().chain(no_events).collect();
            writer.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
        }
        for events in events {
            let nothing = own_fields().into_iter().map(|field| new_null_array(field.data_type(), events.num_rows()));
            let events: ArrayRef = Arc::new(StructArray::from(events.clone()));
            writer.write(&RecordBatch::try_new(schema.clone(), nothing.chain([events]).collect())?)?;
        }
        writer.close()?;
        Ok(out)
    }

    /// The state in `file` and the events, or none if they are about another table.
    pub(super) fn decode(file: Bytes, table: &str) -> Result<Option<(Self, Vec<RecordBatch>)>, String> {
        let file = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| e.to_string())?;
        let metadata = file.metadata().file_metadata().key_value_metadata();
        let value = |key| metadata?.iter().find(|entry| entry.key == key)?.value.as_deref();
        // The version first: another one can have anything after it.
        match value(VERSION_KEY) {
            Some(VERSION) => {}
            Some(version) => {
                return Err(format!("it has version {version}, and this Timelake reads version {VERSION}"));
            }
            None => return Err("it isn't a state of rules".into()),
        }
        if value(TABLE_KEY) != Some(table) {
            return Ok(None);
        }
        let whole = value(WHOLE_KEY).map_or_else(|| Ok(Whole::default()), serde_json::from_str);
        let mut state = Self { whole: whole.map_err(|e| format!("its metadata: {e}"))?, ..Self::default() };
        let (mut names, mut events) = (Names::default(), vec![]);
        for rows in file.with_batch_size(ROWS).build().map_err(|e| e.to_string())? {
            let rows = rows.map_err(|e| e.to_string())?;
            state.add(&rows, &mut names)?;
            events.extend(events_of(&rows)?);
        }
        Ok(Some((state, events)))
    }

    /// Adds stored `rows`, with the names of rules and settings from `names` or added there.
    fn add(&mut self, rows: &RecordBatch, names: &mut Names) -> Result<(), String> {
        let columns = Columns::of(rows)?;
        for row in (0..rows.num_rows()).filter(|row| columns.series.is_valid(*row)) {
            let is_group =
                columns.is_group.as_ref().is_some_and(|is_group| is_group.is_valid(row) && is_group.value(row));
            let series = self.of(is_group).entry(columns.series.value(row).into()).or_default();
            series.last = columns.last.value(row);
            let Some(rule) = columns.rule.is_valid(row).then(|| columns.rule.value(row)) else { continue };
            let key = columns.key.as_ref().filter(|key| key.is_valid(row)).map(|key| names.get(key.value(row)));
            let is_while =
                columns.is_while.as_ref().is_some_and(|is_while| is_while.is_valid(row) && is_while.value(row));
            let rule = names.get(rule);
            let behind = columns.behind.as_ref().filter(|behind| behind.is_valid(row)).map(|behind| behind.value(row));
            let memory = columns.memory(row)?;
            if behind.is_none() || memory != Memory::default() {
                series.rules.insert(Which { rule: rule.clone(), key, is_while }, memory);
            }
            series.behind.extend(behind.map(|behind| (rule, behind)));
        }
        Ok(())
    }
}

/// Names that many rows have, each once.
#[derive(Default)]
struct Names(HashSet<Arc<str>>);

impl Names {
    fn get(&mut self, name: &str) -> Arc<str> {
        self.0.get(name).cloned().unwrap_or_else(|| {
            let name = Arc::<str>::from(name);
            self.0.insert(name.clone());
            name
        })
    }
}

/// A row of the stored form: a series or group, and a rule with what it remembers of it.
struct Row<'a> {
    is_group: bool,
    name: &'a str,
    /// The time of the newest row.
    last: i64,
    rule: Option<(Cow<'a, Which>, &'a Memory)>,
    /// The time of the newest row that the rule has looked at, if it isn't that.
    behind: Option<i64>,
}

/// The rows of `series`: one for each rule, or one without a rule.
fn rows_of<'a>(is_group: bool, name: &'a str, series: &'a Series) -> impl Iterator<Item = Row<'a>> {
    static NOTHING: LazyLock<Memory> = LazyLock::new(Memory::default);
    let only_behind = series.behind.keys().filter(|rule| !series.remembers(rule));
    let only_behind = only_behind.map(|rule| Some((Cow::Owned(Which::new(rule, None)), &*NOTHING)));
    let rules = series.rules.iter().map(|(which, memory)| Some((Cow::Borrowed(which), memory)));
    let none = (series.rules.is_empty() && series.behind.is_empty()).then_some(None);
    rules.chain(only_behind).chain(none).map(move |rule| {
        let which = rule.as_ref().map(|(which, _)| which).filter(|which| !which.is_while);
        let behind = which.and_then(|which| series.behind.get(&which.rule).copied());
        Row { is_group, name, last: series.last, rule, behind }
    })
}

/// The events among stored `rows`.
fn events_of(rows: &RecordBatch) -> Result<Option<RecordBatch>, String> {
    let Some(events) = typed(rows, EVENT, |column| column.as_struct_opt())? else { return Ok(None) };
    let events = is_not_null(events).and_then(|is_event| filter(events, &is_event)).map_err(|e| e.to_string())?;
    Ok((!events.is_empty()).then(|| events.as_struct().into()))
}

/// A time, a number, or a yes or no that a rule remembers, each in a column of its own. Null if there is none.
struct Number {
    name: &'static str,
    kind: Kind,
    get: fn(&Memory) -> Option<i64>,
    set: fn(&mut Memory, i64),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Time,
    Count,
    /// 1 is yes. No is null.
    Flag,
}

impl Kind {
    fn data_type(self) -> DataType {
        match self {
            Self::Time => time_type(),
            Self::Count => DataType::Int64,
            Self::Flag => DataType::Boolean,
        }
    }
}

fn time_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// `n`, unless it is 0 or a no.
fn more(n: i64) -> Option<i64> {
    (n != 0).then_some(n)
}

fn waits(memory: &Memory) -> Option<&Waits> {
    memory.waits.as_deref()
}

fn waits_mut(memory: &mut Memory) -> &mut Waits {
    memory.waits.get_or_insert_default()
}

fn joined_mut(memory: &mut Memory) -> &mut Joined {
    memory.joined.get_or_insert_default()
}

fn open(memory: &Memory) -> Option<&Open> {
    memory.joined.as_ref()?.open.as_ref()
}

fn open_mut(memory: &mut Memory) -> &mut Open {
    joined_mut(memory).open.get_or_insert_default()
}

fn held(memory: &Memory) -> Option<&Held> {
    memory.joined.as_ref()?.held.as_ref()
}

fn held_mut(memory: &mut Memory) -> &mut Held {
    joined_mut(memory).held.get_or_insert_default()
}

#[rustfmt::skip]
const NUMBERS: [Number; 25] = {
    use Kind::{Count, Flag, Time};
    const fn column(
        name: &'static str,
        kind: Kind,
        get: fn(&Memory) -> Option<i64>,
        set: fn(&mut Memory, i64),
    ) -> Number {
        Number { name, kind, get, set }
    }
    [
        column("since", Time, |m| m.since, |m, n| m.since = Some(n)),
        column("raised", Flag, |m| more(m.raised.into()), |m, n| m.raised = n != 0),
        column("rows", Count, |m| more(m.rows), |m, n| m.rows = n),
        column("newest_event", Time, |m| m.newest_event, |m, n| m.newest_event = Some(n)),
        column("arrived", Time, |m| Some(waits(m)?.arrived), |m, n| waits_mut(m).arrived = n),
        column("due", Time, |m| waits(m)?.due, |m, n| waits_mut(m).due = Some(n)),
        column("border", Time, |m| waits(m)?.border, |m, n| waits_mut(m).border = Some(n)),
        column("ended", Time, |m| waits(m)?.ended, |m, n| waits_mut(m).ended = Some(n)),
        column("start", Time, |m| waits(m)?.start, |m, n| waits_mut(m).start = Some(n)),
        column("answered", Time, |m| waits(m)?.answered, |m, n| waits_mut(m).answered = Some(n)),
        column("aborted", Time, |m| waits(m)?.aborted, |m, n| waits_mut(m).aborted = Some(n)),
        column("last_raised", Time, |m| Some(m.joined.as_ref()?.last), |m, n| joined_mut(m).last = n),
        column("open_since", Time, |m| Some(open(m)?.since), |m, n| open_mut(m).since = n),
        column("open_periods", Count, |m| Some(open(m)?.periods), |m, n| open_mut(m).periods = n),
        column("open_rows", Count, |m| more(open(m)?.rows), |m, n| open_mut(m).rows = n),
        column("held_since", Time, |m| Some(held(m)?.since), |m, n| held_mut(m).since = n),
        column("held_until", Time, |m| Some(held(m)?.until), |m, n| held_mut(m).until = n),
        column("held_periods", Count, |m| Some(held(m)?.periods), |m, n| held_mut(m).periods = n),
        column("held_rows", Count, |m| more(held(m)?.rows), |m, n| held_mut(m).rows = n),
        column("held_last_rows", Count, |m| more(held(m)?.last_rows), |m, n| held_mut(m).last_rows = n),
        column("held_open", Flag, |m| more(held(m)?.is_open.into()), |m, n| held_mut(m).is_open = n != 0),
        column("held_arrived", Time, |m| Some(held(m)?.arrived), |m, n| held_mut(m).arrived = n),
        column("made_limits", Count, |m| more(m.made.limits.cast_signed()), |m, n| m.made.limits = n.cast_unsigned()),
        column("made_meaning", Count, |m| more(m.made.meaning.cast_signed()), |m, n| m.made.meaning = n.cast_unsigned()),
        column("before_time", Time, |m| Some(m.before?.time), |m, n| {
            m.before.get_or_insert(Reading { time: 0, value: 0.0 }).time = n;
        }),
    ]
};

/// The columns of the stored form for what the rules remember. All of them are null for an event.
fn own_fields() -> Vec<Field> {
    let first = [
        // Null for a series.
        Field::new("is_group", DataType::Boolean, true),
        Field::new("series", DataType::Utf8, true),
        Field::new("last", time_type(), true),
        // Null if no rule remembers anything of the series.
        Field::new("rule", DataType::Utf8, true),
        // Null if the rule has looked at all rows up to `last`.
        Field::new("behind", time_type(), true),
        // The key of its setting.
        Field::new("setting", DataType::Utf8, true),
        // Yes for what is known of the condition without which the rule doesn't look. No is null.
        Field::new("is_while", DataType::Boolean, true),
    ];
    let numbers = NUMBERS.iter().map(|number| Field::new(number.name, number.kind.data_type(), true));
    let last = [
        Field::new("before_value", DataType::Float64, true),
        Field::new("held_value", DataType::Float64, true),
        Field::new_list("times", Field::new_list_field(time_type(), true), true),
        Field::new_list("hashes", Field::new_list_field(DataType::Int64, true), true),
        // The time (µs) and the hash of each, one after the other.
        Field::new_list("ignored", Field::new_list_field(DataType::Int64, true), true),
    ];
    first.into_iter().chain(numbers).chain(last).collect()
}

/// The columns of [`own_fields`] for `rows`.
fn columns(rows: &[Row<'_>]) -> Result<Vec<ArrayRef>, ArrowError> {
    fn which<'a>(row: &'a Row<'_>) -> Option<&'a Which> {
        row.rule.as_ref().map(|(which, _)| &**which)
    }
    let memories = || rows.iter().map(|row| row.rule.as_ref().map(|(_, memory)| *memory));
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from_iter(rows.iter().map(|row| row.is_group.then_some(true)))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.name))),
        cast(&Int64Array::from_iter_values(rows.iter().map(|row| row.last)), &time_type())?,
        Arc::new(StringArray::from_iter(rows.iter().map(|row| which(row).map(|which| &*which.rule)))),
        cast(&rows.iter().map(|row| row.behind).collect::<Int64Array>(), &time_type())?,
        Arc::new(StringArray::from_iter(rows.iter().map(|row| which(row)?.key.as_deref()))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|row| which(row)?.is_while.then_some(true)))),
    ];
    for Number { kind, get, .. } in &NUMBERS {
        let numbers: Int64Array = memories().map(|memory| get(memory?)).collect();
        columns.push(cast(&numbers, &kind.data_type())?);
    }
    let value = |value: fn(&Memory) -> Option<f64>| -> ArrayRef {
        Arc::new(memories().map(|memory| value(memory?)).collect::<Float64Array>())
    };
    let list = |of: fn(&Waits) -> Vec<i64>, data_type: &DataType| -> Result<ArrayRef, ArrowError> {
        let lists: Vec<_> = memories().map(|memory| memory.and_then(waits).map_or_default(of)).collect();
        let offsets = OffsetBuffer::from_lengths(lists.iter().map(Vec::len));
        let items = cast(&Int64Array::from(lists.concat()), data_type)?;
        Ok(Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(data_type.clone(), true)),
            offsets,
            items,
            None,
        )?))
    };
    columns.extend([
        value(|memory| Some(memory.before?.value)),
        value(|memory| held(memory)?.value),
        list(|waits| waits.times.clone(), &time_type())?,
        list(|waits| waits.hashes.iter().map(|hash| hash.cast_signed()).collect(), &DataType::Int64)?,
        list(
            |waits| waits.ignored.iter().flat_map(|(time, hash)| [*time, hash.cast_signed()]).collect(),
            &DataType::Int64,
        )?,
    ]);
    Ok(columns)
}

/// The columns of stored rows, by name: a file can lack those that a later Timelake has added.
struct Columns {
    is_group: Option<BooleanArray>,
    series: StringArray,
    last: Int64Array,
    rule: StringArray,
    behind: Option<Int64Array>,
    key: Option<StringArray>,
    is_while: Option<BooleanArray>,
    /// Those of [`NUMBERS`].
    numbers: Vec<Option<Int64Array>>,
    before_value: Option<Float64Array>,
    held_value: Option<Float64Array>,
    times: Option<ListArray>,
    hashes: Option<ListArray>,
    ignored: Option<ListArray>,
}

impl Columns {
    fn of(rows: &RecordBatch) -> Result<Self, String> {
        let text = |name| {
            let column = typed(rows, name, |column| column.as_string_opt::<i32>())?;
            column.cloned().ok_or_else(|| format!("it has no column {name:?}"))
        };
        let number = |name: &str, kind: Kind| -> Result<Option<Int64Array>, String> {
            let data_type = kind.data_type();
            let column = typed(rows, name, |column| (*column.data_type() == data_type).then_some(column))?;
            let numbers = column.map(|column| cast(column, &DataType::Int64)).transpose().map_err(|e| e.to_string())?;
            Ok(numbers.map(|numbers| numbers.as_primitive::<Int64Type>().clone()))
        };
        let value = |name| typed(rows, name, |column| column.as_primitive_opt::<Float64Type>());
        let list = |name| typed(rows, name, |column| column.as_list_opt::<i32>());
        let (series, last) = (text("series")?, number("last", Kind::Time)?);
        let numbers = NUMBERS.iter().map(|n| number(n.name, n.kind)).collect::<Result<_, _>>()?;
        Ok(Self {
            is_group: typed(rows, "is_group", |column| column.as_boolean_opt())?.cloned(),
            series,
            last: last.ok_or(r#"it has no column "last""#)?,
            rule: text("rule")?,
            behind: number("behind", Kind::Time)?,
            key: typed(rows, "setting", |column| column.as_string_opt::<i32>())?.cloned(),
            is_while: typed(rows, "is_while", |column| column.as_boolean_opt())?.cloned(),
            numbers,
            before_value: value("before_value")?.cloned(),
            held_value: value("held_value")?.cloned(),
            times: list("times")?.cloned(),
            hashes: list("hashes")?.cloned(),
            ignored: list("ignored")?.cloned(),
        })
    }

    /// What the rule of `row` remembers.
    fn memory(&self, row: usize) -> Result<Memory, String> {
        let mut memory = Memory::default();
        for (Number { set, .. }, column) in NUMBERS.iter().zip(&self.numbers) {
            if let Some(column) = column.as_ref().filter(|column| column.is_valid(row)) {
                set(&mut memory, column.value(row));
            }
        }
        let value = |column: &Option<Float64Array>| column.as_ref().filter(|c| c.is_valid(row)).map(|c| c.value(row));
        // Neither counts without the other.
        memory.before = memory.before.and_then(|before| Some(Reading { value: value(&self.before_value)?, ..before }));
        if let Some(held) = memory.joined.as_mut().and_then(|joined| joined.held.as_mut()) {
            held.value = value(&self.held_value);
        }
        let list = |column: &Option<ListArray>| -> Result<Vec<i64>, String> {
            let Some(column) = column.as_ref().filter(|column| column.value_length(row) > 0) else { return Ok(vec![]) };
            let items = cast(&column.value(row), &DataType::Int64).map_err(|e| e.to_string())?;
            Ok(items.as_primitive::<Int64Type>().values().to_vec())
        };
        let times = list(&self.times)?;
        if !times.is_empty() {
            let hashes: Vec<u64> = list(&self.hashes)?.into_iter().map(i64::cast_unsigned).collect();
            if !hashes.is_empty() && hashes.len() != times.len() {
                return Err(format!("it has {} times and {} hashes in one row", times.len(), hashes.len()));
            }
            let waits = waits_mut(&mut memory);
            (waits.times, waits.hashes) = (times, hashes);
        }
        let ignored = list(&self.ignored)?;
        if !ignored.is_empty() {
            let pairs = ignored.as_chunks().0.iter();
            waits_mut(&mut memory).ignored = pairs.map(|&[time, hash]| (time, hash.cast_unsigned())).collect();
        }
        Ok(memory)
    }
}

/// The column `name` of `rows`, if there is one, as the type that `cast` gives it.
fn typed<'a, T>(
    rows: &'a RecordBatch,
    name: &str,
    cast: impl Fn(&'a ArrayRef) -> Option<&'a T>,
) -> Result<Option<&'a T>, String> {
    let Some(column) = rows.column_by_name(name) else { return Ok(None) };
    let wrong = || format!("its column {name:?} has the type {}", column.data_type());
    cast(column).ok_or_else(wrong).map(Some)
}

/// `memory` after it was stored and read.
#[cfg(test)]
pub(super) fn stored(memory: &Memory) -> Memory {
    let series = Series { rules: BTreeMap::from([(Which::new("r", None), memory.clone())]), ..Series::default() };
    let state = State { series: HashMap::from([("s".into(), series)]), ..State::default() };
    let file = state.encode("t", &[]).unwrap();
    State::decode(file.into(), "t").unwrap().unwrap().0.series["s"].rules[&Which::new("r", None)].clone()
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::TimestampMicrosecondArray;
    use timelake::arrow::compute::concat_batches;

    use super::super::variant::Made;
    use super::*;

    fn series(last: i64, raised: bool) -> Series {
        let before = Some(Reading { time: last, value: 0.1 + 0.2 });
        let memory = Memory { since: Some(last - 1), raised, before, ..Memory::default() };
        Series { last, rules: BTreeMap::from([(Which::new("hot", None), memory)]), ..Series::default() }
    }

    /// A memory with everything that there is, each with a value of its own.
    fn everything() -> Memory {
        let waits = Waits {
            due: Some(1),
            arrived: 2,
            times: vec![3, 4, 4],
            hashes: vec![u64::MAX, 0, 1 << 63],
            ignored: vec![(1, 1 << 63), (5, 0)],
            border: Some(5),
            ended: Some(6),
            start: Some(7),
            answered: Some(8),
            aborted: Some(9),
        };
        let held = Held {
            since: 10,
            until: 11,
            periods: 12,
            rows: 13,
            last_rows: 14,
            value: Some(0.3),
            is_open: true,
            arrived: 15,
        };
        let joined = Joined { last: 16, open: Some(Open { since: 17, periods: 18, rows: 19 }), held: Some(held) };
        Memory {
            since: Some(20),
            raised: true,
            rows: 21,
            before: Some(Reading { time: 22, value: 0.2 }),
            newest_event: Some(23),
            waits: Some(Box::new(waits)),
            joined: Some(Box::new(joined)),
            made: Made { limits: u64::MAX, meaning: 24 },
        }
    }

    #[test]
    fn all_that_a_rule_remembers_comes_back() {
        assert_eq!(stored(&everything()), everything());
        // Without hashes: the times are those of the rows that were counted.
        let waits = Waits { times: vec![1, 2], ..Waits::default() };
        let few = Memory { waits: Some(Box::new(waits)), ..Memory::default() };
        assert_eq!(stored(&few), few);
        // The last event of a rule was sent when nothing was open.
        let few = Memory { joined: Some(Box::new(Joined { last: 5, open: None, held: None })), ..Memory::default() };
        assert_eq!(stored(&few), few);
    }

    /// A file with `rows` and `metadata`.
    fn file(rows: &RecordBatch, metadata: &[(&str, &str)]) -> Bytes {
        let metadata = metadata.iter().map(|(key, value)| KeyValue::new((*key).into(), (*value).to_string()));
        let properties = WriterProperties::builder().set_key_value_metadata(Some(metadata.collect())).build();
        let mut writer = ArrowWriter::try_new(vec![], rows.schema(), Some(properties)).unwrap();
        writer.write(rows).unwrap();
        writer.into_inner().unwrap().into()
    }

    #[test]
    fn a_time_is_remembered_as_long_as_a_rule_that_is_behind_can_get_rows_of_it() {
        let (mut state, hot, name) = (State::default(), Which::new("hot", None), Arc::<str>::from("x"));
        state.whole.border = Some(9);
        state.whole.remember_told(true, &hot, &name, &Memory { newest_event: Some(5), ..Memory::default() });
        let mut told = |last, behind| {
            let behind = BTreeMap::from([("other".into(), behind)]);
            state.series.insert("a".into(), Series { last, behind, ..Series::default() });
            state.remember_told(&[]);
            state.whole.told(true, &hot, &name)
        };
        assert_eq!([told(8, 4), told(4, 8), told(8, 5)], [Some(5), Some(5), None]);
    }

    /// Beyond the limit, a new event is later than it has to be, and never at the time of an earlier one.
    #[test]
    fn beyond_a_limit_one_time_is_remembered_for_all_that_were_forgotten() {
        let (mut state, hot) = (State::default(), Which::new("hot", None));
        let name = |n: i64| -> Arc<str> { format!("{n:04}").into() };
        let most = i64::try_from(MOST_TOLD).unwrap();
        let forgotten = |n: i64| {
            let memory = Memory { newest_event: Some(n), ..Memory::default() };
            let series = Series { rules: BTreeMap::from([(hot.clone(), memory)]), ..Series::default() };
            Forgotten { name: name(n), is_group: true, series }
        };
        state.remember_told(&(1..=most + 2).map(forgotten).collect::<Vec<_>>());
        let told = |state: &State, n| state.whole.told(true, &hot, &name(n));
        // Those at 1 and 2 had no place.
        assert_eq!([1, 2, 3, most + 2, most + 3].map(|n| told(&state, n)), [2, 2, 3, most + 2, 2].map(Some));
        assert_eq!(state.whole.told(false, &hot, &name(1)), None);
        // No row can be older than what is known by now.
        state.whole.border = Some(3);
        state.remember_told(&[]);
        assert_eq!([1, 3, 4].map(|n| told(&state, n)), [None, None, Some(4)]);
        // Of a rule that is gone, only the latest time is left.
        state.keep_rules(|_| false);
        assert_eq!([1, 4].map(|n| told(&state, n)), [most + 2; 2].map(Some));
        assert_eq!(state.whole.told[1].len(), 0);
    }

    #[test]
    fn a_state_comes_back_as_it_was_stored() {
        let mut state = State::default();
        let mut several = series(5, true);
        several.rules.insert(
            Which::new("stuck", None),
            Memory { before: None, ..several.rules[&Which::new("hot", None)].clone() },
        );
        several.rules.insert(Which::new("often", None), everything());
        several.rules.insert(Which::new("fast", None), Memory::default());
        state.series.insert(r#"{"device":"a\"\n"}"#.into(), several);
        state.series.insert("{}".into(), Series { last: i64::MIN, ..Series::default() });
        // A group can have the name of a series.
        state.groups.insert("{}".into(), series(9, true));
        let skipped = Skipped {
            file: "f".into(),
            at: 7,
            tries: 1,
            went_on: true,
            rule: Some("hot".into()),
            batches: vec!["a".into(), "b".into()],
            times: Some((1, 2)),
            rows: 3,
            reason: "\"why\"".into(),
            key: None,
        };
        state.whole.skip(skipped.clone());
        state.whole.skip(Skipped { rule: None, times: None, ..skipped });
        state.whole.border = Some(-5);
        for (key, newest_event) in [(None, 6), (Some("night"), 7)] {
            let told = Memory { newest_event: Some(newest_event), ..Memory::default() };
            state.whole.remember_told(true, &Which::new("hot", key), &"{\"site\":\"é\"}".into(), &told);
        }
        state.whole.told_others[0].insert("hot".into(), 7);
        let first = state.whole.number(3);
        assert_eq!(state.whole.number(1), first + 3);
        // More than are written or read at a time.
        for n in 0..ROWS {
            state.series.insert(n.to_string().into(), series(5, n % 2 == 0));
        }
        let bytes = Bytes::from(state.encode("one", &[]).unwrap());
        assert_eq!(State::decode(bytes.clone(), "another"), Ok(None));
        assert_eq!(State::decode(bytes, "one"), Ok(Some((state, vec![]))));
        let none = State::default().encode("one", &[]).unwrap();
        assert_eq!(State::decode(none.into(), "one"), Ok(Some((State::default(), vec![]))));
    }

    /// Whoever finds events in a state writes them as they are. So each has its values and types, a
    /// column that has the name of one of the state's own included.
    #[test]
    fn events_come_back_as_they_were_stored() {
        let schema = timelake::parse_schema("time:timestamptz, series:string, device:long, value:double").unwrap();
        let events = |from: i64, count: i64| {
            let numbers = || (from..from + count).map(|n| (n % 3 > 0).then_some(n));
            let times = TimestampMicrosecondArray::from_iter_values(from..from + count);
            let columns: Vec<ArrayRef> = vec![
                Arc::new(times.with_data_type(schema.field(0).data_type().clone())),
                Arc::new(StringArray::from_iter(numbers().map(|n| n.map(|n| n.to_string())))),
                Arc::new(Int64Array::from_iter(numbers())),
                Arc::new(Float64Array::from_iter(numbers().map(|n| n.map(|_| 0.1 + 0.2)))),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let mut state = State::default();
        for n in 0..10 {
            state.series.insert(n.to_string().into(), series(n, true));
        }
        // More than are read at a time, and none that the rules remember.
        let many = i64::try_from(ROWS).unwrap() + 5;
        let both = [(&state, vec![events(0, 2), events(2, many)]), (&State::default(), vec![events(0, 1)])];
        for (state, stored) in both {
            let bytes = state.encode("one", &stored).unwrap();
            let (back, read) = State::decode(bytes.into(), "one").unwrap().unwrap();
            assert_eq!(&back, state);
            let together = |events: &[RecordBatch]| concat_batches(&schema, events).unwrap();
            assert_eq!(together(&read), together(&stored));
        }
    }

    #[test]
    fn a_value_that_is_not_finite_comes_back_too() {
        for value in [f64::NAN, f64::NEG_INFINITY, -0.0] {
            let back = stored(&Memory { before: Some(Reading { time: 1, value }), ..Memory::default() });
            assert_eq!(back.before.unwrap().value.to_bits(), value.to_bits());
        }
    }

    /// Never an empty state: the rules would begin anew without a word.
    #[test]
    fn a_state_that_cannot_be_read_is_an_error() {
        let refused = |name: &str, metadata: &[(&str, &str)]| {
            let rows = RecordBatch::try_from_iter([(name, Arc::new(Float64Array::from(vec![1.0])) as _)]).unwrap();
            State::decode(file(&rows, metadata), "one").unwrap_err()
        };
        let known = [(VERSION_KEY, VERSION), (TABLE_KEY, "one")];
        let newer = refused("other", &[(VERSION_KEY, "2"), (TABLE_KEY, "one")]);
        assert_eq!(newer, "it has version 2, and this Timelake reads version 1");
        assert_eq!(refused("other", &known), r#"it has no column "series""#);
        assert_eq!(refused("series", &known), r#"its column "series" has the type Float64"#);
        assert_eq!(refused("series", &[(TABLE_KEY, "one")]), "it isn't a state of rules");
        State::decode(Bytes::from_static(b"{}"), "one").unwrap_err();
    }

    /// An incident that is held back is one that somebody will hear of.
    #[test]
    fn a_series_with_an_event_that_is_held_is_forgotten_last() {
        let mut state = State::default();
        for (name, last) in [("held", 1), ("newer", 2)] {
            state.series.insert(name.into(), series(last, false));
        }
        let held = Joined { last: 0, open: None, held: Some(Held::default()) };
        let memory = Memory { joined: Some(Box::new(held)), ..Memory::default() };
        state.series.get_mut("held").unwrap().rules.insert(Which::new("r", None), memory);
        state.shrink(1);
        assert!(state.series.keys().map(|name| &**name).eq(["held"]));
    }

    /// The records are read and written with each commit.
    #[test]
    fn what_was_skipped_takes_little_space() {
        let mut whole = Whole::default();
        for n in 0..=MOST_SKIPPED {
            whole.skip(Skipped {
                rule: Some("r".into()),
                file: "0".repeat(36),
                at: 1,
                tries: 0,
                went_on: false,
                batches: vec!["i".repeat(1_000).into(); 10_000],
                times: Some((1, 2)),
                rows: n,
                reason: "\u{e9}".repeat(10_000),
                key: None,
            });
        }
        assert_eq!(whole.count_skipped(), MOST_SKIPPED + 1);
        let size = serde_json::to_string(&whole).unwrap().len();
        assert!(size < 150_000, "{size}");
    }

    #[test]
    fn how_far_a_rule_has_come_is_stored() {
        let mut state = State::default();
        for (name, behind) in [("a", 3), ("b", i64::MIN)] {
            let mut series = series(7, name == "a");
            // One remembers something of the series, and the other one doesn't.
            series.behind = [("hot", behind), ("other", 5)].map(|(rule, time)| (rule.into(), time)).into();
            state.series.insert(name.into(), series);
        }
        let read = State::decode(state.encode("t", &[]).unwrap().into(), "t").unwrap().unwrap().0;
        assert_eq!(read, state);
        assert_eq!((read.series["b"].last_of("hot"), read.series["b"].last_of("third")), (i64::MIN, 7));
        // It is as far as all others once there is nothing to look at again.
        let mut state = read;
        state.tidy_behind();
        assert!(state.series.values().all(|series| series.last_of("hot") == 7));
    }

    /// The columns of a kind of rule that came later are missing in an older file, and those of one that
    /// this version doesn't know are left alone.
    #[test]
    fn a_state_with_other_columns_is_read() {
        let memory = everything();
        let schema = Arc::new(Schema::new(own_fields()));
        let which = Cow::Owned(Which::new("hot", None));
        let row = Row { is_group: false, name: "s", last: 7, rule: Some((which, &memory)), behind: None };
        let rows = RecordBatch::try_new(schema, columns(&[row]).unwrap()).unwrap();
        let read = |names: &[&str]| {
            let kept = names.iter().map(|name| (*name, rows[*name].clone(), true));
            let rows = RecordBatch::try_from_iter_with_nullable(kept.chain([("later", rows["last"].clone(), true)]));
            let bytes = file(&rows.unwrap(), &[(VERSION_KEY, VERSION), (TABLE_KEY, "one")]);
            let series = State::decode(bytes, "one").unwrap().unwrap().0.series["s"].clone();
            (series.last, series.rules[&Which::new("hot", None)].clone())
        };
        assert_eq!(read(&["last", "rule", "series"]), (7, Memory::default()));
        assert_eq!(read(&["since", "last", "rule", "series"]), (7, Memory { since: Some(20), ..Memory::default() }));
        let all: Vec<_> = rows.schema_ref().fields().iter().map(|field| field.name().as_str()).collect();
        assert_eq!(read(&all), (7, memory));
    }

    /// Whoever hears that an incident is forgotten learns nothing, so those go last.
    #[test]
    fn the_series_heard_of_longest_ago_are_forgotten_first() {
        let mut state = State::default();
        for (name, last, raised) in [("a", 1, true), ("b", 3, false), ("c", 2, false), ("d", 4, true)] {
            state.series.insert(name.into(), series(last, raised));
        }
        let names = |state: &State| {
            let mut names: Vec<_> = state.series.keys().map(ToString::to_string).collect();
            names.sort();
            names.concat()
        };
        let shrink = |state: &mut State, most| {
            let gone: Vec<_> = state.shrink(most).into_iter().map(|one| one.name.to_string()).collect();
            (gone.concat(), names(state), state.whole.border)
        };
        assert_eq!(shrink(&mut state, 4), (String::new(), "abcd".into(), None));
        assert_eq!(shrink(&mut state, 3), ("c".into(), "abd".into(), Some(2)));
        assert_eq!(shrink(&mut state, 1), ("ba".into(), "d".into(), Some(3)));
        // One that isn't known counts from there on.
        assert_eq!((state.last("d"), state.last("a")), (Some(4), Some(3)));
    }

    #[test]
    fn the_oldest_occurrences_are_forgotten_first() {
        let mut state = State::default();
        for (name, times) in [("a", vec![1, 5, 9]), ("b", vec![2, 3])] {
            let waits = Waits { hashes: vec![7; times.len()], times, ..Waits::default() };
            let memory = Memory { waits: Some(Box::new(waits)), ..Memory::default() };
            state.series.insert(
                name.into(),
                Series { last: 9, rules: BTreeMap::from([(Which::new("r", None), memory)]), ..Series::default() },
            );
        }
        let times = |state: &State, name| {
            let waits = state.series[name].rules[&Which::new("r", None)].waits.clone().unwrap();
            assert_eq!(waits.times.len(), waits.hashes.len());
            (waits.times, waits.border)
        };
        assert_eq!(state.shrink_occurrences(5), 0);
        assert_eq!((times(&state, "a"), times(&state, "b")), ((vec![1, 5, 9], None), (vec![2, 3], None)));
        // Those that don't count make place first, and set no border.
        state.waits_mut().next().unwrap().ignored = vec![(6, 1), (7, 1), (8, 1)];
        assert_eq!(state.shrink_occurrences(6), 0);
        assert_eq!(state.waits_mut().next().unwrap().ignored, [(8, 1)]);
        assert_eq!((times(&state, "a"), times(&state, "b")), ((vec![1, 5, 9], None), (vec![2, 3], None)));
        assert_eq!(state.shrink_occurrences(3), 2);
        assert_eq!((times(&state, "a"), times(&state, "b")), ((vec![5, 9], Some(2)), (vec![3], Some(2))));
    }
}
