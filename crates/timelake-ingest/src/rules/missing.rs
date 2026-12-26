//! Series without new rows. No row shows that, so the newest one of each series is compared with
//! the clock from time to time.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use timelake::arrow::array::{Array, BooleanArray, RecordBatch};
use timelake::arrow::datatypes::SchemaRef;
use timelake::arrow::error::ArrowError;
use timelake::{Session, TableName, align_batch};

use super::check::{Change, Memory, Reason};
use super::condition::Condition;
use super::events::Event;
use super::guarded;
use super::located::{Located, named};
use super::readings::{AHEAD, joined};
use super::state::State;
use super::telling::{Telling, Told};

/// The rules about missing data, and what they need of the table.
#[derive(Debug)]
pub(super) struct Missing {
    pub rules: Vec<MissingData>,
    /// The columns of the series key, the time, and those that the conditions use.
    pub schema: SchemaRef,
    /// The positions of the series key's columns in `schema`, and of the time.
    pub keys: Vec<usize>,
    pub time: usize,
    /// `limits.max_rule_series`: so many can have an open incident.
    pub most: usize,
    /// How many series had a row from the future as their newest one when somebody looked last, and how many had no
    /// place in the state.
    pub unclear: AtomicUsize,
    pub unwatched: AtomicUsize,
}

#[derive(Debug)]
pub(super) struct MissingData {
    /// Its position in the configuration.
    pub index: usize,
    pub name: Arc<str>,
    /// On the columns of [`Missing::schema`].
    pub filter: Option<Condition>,
    /// How old the newest row may be (µs).
    pub after: i64,
    /// For a rule about groups: the positions in [`Missing::schema`] of the columns that name one.
    pub per: Option<Vec<usize>>,
    pub telling: Telling,
    /// How long what is held back waits for rows that are on their way (µs).
    pub settle: i64,
}

/// What every rule goes by when it looks.
struct Look<'a> {
    /// The newest rows of all series, and their times, without those from the future.
    rows: &'a [RecordBatch],
    times: Vec<Option<i64>>,
    from: i64,
    now: i64,
    most: usize,
}

/// What a look at the newest rows finds.
#[derive(Clone, Debug, Default)]
pub(super) struct Silent {
    pub events: Vec<Event>,
    /// Series that have a row from the future as their newest one.
    pub unclear: usize,
    /// Series and groups that are silent and have no place in the state, by rule.
    pub unwatched: usize,
    /// The rules that couldn't look, and why.
    pub failed: Vec<String>,
}

/// The newest rows of a series or group (µs).
#[derive(Clone, Copy, Debug, Default)]
struct Newest {
    /// Of the rows that the rule is about, and of all, if there is one that isn't from the future.
    counting: Option<i64>,
    any: Option<i64>,
    /// Whether the rule is about one of them.
    counts: bool,
    /// Whether the rule is about one that is from the future, which hides when its series was last heard of.
    is_hidden: bool,
}

impl Missing {
    /// The newest row of each series in `table`: from its last-value index, if it has one.
    pub(super) async fn newest(&self, session: &Session, table: &TableName) -> timelake::Result<Vec<RecordBatch>> {
        let columns: Vec<&str> = self.schema.fields().iter().map(|f| f.name().as_str()).collect();
        let rows = session.latest(table.clone()).await?.select_columns(&columns)?.collect().await?;
        rows.iter().map(|rows| Ok(align_batch(rows, &self.schema)?)).collect()
    }

    /// The incidents that begin or end with `newest`, the newest rows of all series. Those that are
    /// open are in `state`. A series counts as heard of at `from` at the latest. Times are in µs.
    ///
    /// Nothing says which row is the newest one of a series that has a row from the future. The state may know an
    /// older one, but others can have come since. So neither the series nor a group with it is said to be silent, what
    /// is open stays open, and [`Silent::unclear`] counts these series.
    pub(super) fn look_at(
        &self,
        newest: &[RecordBatch],
        state: &mut State,
        from: i64,
        now: i64,
    ) -> Result<Silent, ArrowError> {
        let located = Located::new(newest, &self.keys, self.time)?;
        let latest = now.saturating_add(AHEAD);
        let times: Vec<_> = located.times.iter().map(|time| time.filter(|time| *time <= latest)).collect();
        let is_unclear = |(all, timely): (&Option<i64>, &Option<i64>)| all.is_some() && timely.is_none();
        let unclear = located.times.iter().zip(&times).filter(|both| is_unclear(*both)).count();
        let mut silent = Silent { unclear, ..Silent::default() };
        let look = Look { rows: newest, times, from, now, most: self.most };
        for rule in &self.rules {
            let before = (state.clone(), silent.clone());
            let looked = guarded(|| match &rule.per {
                None => rule.look_at(&look, &located.series, &located.names, state, &mut silent),
                Some(per) => {
                    let (of_rows, names) = named(newest, per)?;
                    rule.look_at(&look, &of_rows, &names, state, &mut silent)
                }
            });
            if let Err(why) = looked {
                (*state, silent) = before;
                silent.failed.push(format!("rule {:?}: {why}", rule.name));
            }
        }
        state.series.retain(|_, series| !series.rules.is_empty());
        state.groups.retain(|_, group| !group.rules.is_empty());
        Ok(silent)
    }
}

impl MissingData {
    /// Compares the newest rows of each series or group with the clock. `of_rows` is the position in `names` of each
    /// row's series or group.
    fn look_at(
        &self,
        &Look { rows, ref times, from, now, most }: &Look<'_>,
        of_rows: &[usize],
        names: &[Arc<str>],
        state: &mut State,
        silent: &mut Silent,
    ) -> Result<(), ArrowError> {
        let counts = self.counts(rows)?;
        let mut newest = vec![Newest::default(); names.len()];
        for (row, (of_row, time)) in of_rows.iter().zip(times).enumerate() {
            let newest = &mut newest[*of_row];
            let counts = counts.as_ref().is_none_or(|counts| counts.is_valid(row) && counts.value(row));
            newest.counts |= counts;
            newest.is_hidden |= counts && time.is_none();
            newest.any = newest.any.max(*time);
            if counts {
                newest.counting = newest.counting.max(*time);
            }
        }
        let border = state.whole.border;
        let is_group = self.per.is_some();
        let State { series, groups, whole } = state;
        let known = if is_group { groups } else { series };
        let mut told = vec![];
        for (name, newest) in names.iter().zip(newest) {
            let before = known.get(name).map(|series| series.last);
            let heard = newest.counting.or(newest.any);
            let Some(last) = heard.or(before) else { continue };
            let memory = known.get(name).and_then(|series| series.rules.get(&self.name)).cloned();
            let mut memory = memory.unwrap_or_else(|| Memory {
                newest_event: whole.told(is_group, &self.name, name),
                ..Memory::default()
            });
            let old = memory.clone();
            memory.set_right(now);
            // Only a row says so. What the state knows of a group can be from another rule, which is about other rows.
            if let Some(since) = memory.since.filter(|since| heard.is_some_and(|heard| heard > *since)) {
                (memory.raised, memory.since) = (false, None);
                let until = last.saturating_add(1);
                let change = Change { raised: false, time: last, since, until, rows: None, reason: Reason::Rows };
                self.telling.tell(&mut memory, change, None, now, &mut told);
            }
            let overdue = now.saturating_sub(last.max(from)) > self.after;
            if newest.counts && !newest.is_hidden && overdue && !memory.raised {
                let has_place = before.is_some() || known.len() < most && border.is_none_or(|border| last > border);
                if has_place {
                    (memory.raised, memory.since) = (true, Some(last));
                    // Not the time of looking: the event is the same whenever that was.
                    let time = last.saturating_add(self.after);
                    let (until, rows, reason) = (time, None, Reason::Overdue);
                    let change = Change { raised: true, time, since: last, until, rows, reason };
                    self.telling.tell(&mut memory, change, None, now, &mut told);
                } else {
                    silent.unwatched += 1;
                }
            }
            let is_over = |(due, arrived): (i64, i64)| due.max(arrived).saturating_add(self.settle) <= now;
            if self.telling.due(&memory).is_some_and(is_over) {
                self.telling.over(&mut memory, &mut told);
            }
            self.telling.tidy(&mut memory, last);
            if !memory.raised && memory.joined.is_none() {
                memory = Memory::default();
            }
            if memory == Memory::default() {
                known.get_mut(name).map(|series| series.rules.remove(&self.name));
            } else {
                let series = known.entry(name.clone()).or_default();
                series.last = last;
                if memory != old {
                    series.rules.insert(self.name.clone(), memory);
                }
            }
            silent.events.extend(told.drain(..).map(|told| self.event(name, told)));
        }
        // Those that aren't in the table any more: no row can end what is open.
        let there: HashSet<&Arc<str>> = names.iter().collect();
        for (name, series) in known.iter_mut().filter(|(name, _)| !there.contains(name)) {
            if let Some(mut memory) = series.rules.remove(&self.name) {
                // The time in the state can be the one of rows that another rule is about.
                let last = memory.since.unwrap_or(series.last);
                self.telling.forget(&mut memory, last, &mut told);
                whole.remember_told(is_group, &self.name, name, &memory);
                silent.events.extend(told.drain(..).map(|told| self.event(name, told)));
            }
        }
        whole.limit_told();
        Ok(())
    }

    fn event(&self, name: &Arc<str>, told: Told) -> Event {
        Event { rule: self.index, name: name.clone(), told }
    }

    /// Whether the rule is about each of `rows`.
    fn counts(&self, rows: &[RecordBatch]) -> Result<Option<BooleanArray>, ArrowError> {
        let Some(filter) = &self.filter else { return Ok(None) };
        let parts: Vec<BooleanArray> = rows.iter().map(|rows| filter.evaluate(rows).0).collect();
        // Without rows there is nothing to join.
        if parts.is_empty() { Ok(None) } else { joined(&parts).map(Some) }
    }
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{ArrayRef, StringArray, TimestampMicrosecondArray};
    use timelake::datafusion::common::DFSchema;
    use timelake::datafusion::prelude::SessionContext;

    use super::*;

    const HOUR: i64 = 3_600_000_000;

    fn missing() -> Missing {
        let rule = |index, name: &str, hours| MissingData {
            index,
            name: name.into(),
            filter: None,
            after: hours * HOUR,
            per: None,
            telling: Telling { interval: 0 },
            settle: 0,
        };
        Missing {
            rules: vec![rule(0, "silent", 2), rule(1, "longer", 24)],
            schema: timelake::parse_schema("time:timestamptz, device:string").unwrap(),
            keys: vec![1],
            time: 0,
            most: 3,
            unclear: AtomicUsize::new(0),
            unwatched: AtomicUsize::new(0),
        }
    }

    /// The events of a look at hour `now`, when the newest rows are those: `device state rule time since`, in
    /// hours. And how many series it couldn't say anything new about.
    fn look(missing: &Missing, state: &mut State, now: i64, newest: &[(&str, i64)]) -> (Vec<String>, usize) {
        let silent = look_at(missing, state, now, newest);
        let line = |Event { rule, name, told }: &Event| {
            let state = if told.change.raised { "raised" } else { "cleared" };
            let device: serde_json::Value = serde_json::from_str(name).unwrap();
            let device = device["device"].as_str().unwrap_or("all");
            let (time, since) = (told.change.time / HOUR, told.change.since / HOUR);
            format!("{device} {state} {} {time} {since}", missing.rules[*rule].name)
        };
        (silent.events.iter().map(line).collect(), silent.unclear)
    }

    fn look_at(missing: &Missing, state: &mut State, now: i64, newest: &[(&str, i64)]) -> Silent {
        let times = TimestampMicrosecondArray::from_iter_values(newest.iter().map(|(_, hour)| hour * HOUR));
        let devices = StringArray::from_iter_values(newest.iter().map(|(device, _)| device));
        let columns: Vec<ArrayRef> = vec![Arc::new(times.with_timezone("+00:00")), Arc::new(devices)];
        let rows = RecordBatch::try_new(missing.schema.clone(), columns).unwrap();
        missing.look_at(&[rows], state, 0, now * HOUR).unwrap()
    }

    #[test]
    fn an_event_that_is_held_goes_out_when_its_time_has_come() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        missing.rules[0].telling = Telling { interval: 10 * HOUR };
        let mut look = |now, newest| look(&missing, &mut state, now, &[("a", newest)]).0;
        assert_eq!(look(100, 95), ["a raised silent 97 95"]);
        assert_eq!(look(102, 101), ["a cleared silent 101 95"]);
        assert_eq!(look(104, 101), [""; 0]);
        assert_eq!(look(106, 101), [""; 0]);
        assert_eq!(look(107, 101), ["a raised silent 107 101"]);
    }

    /// The event that `min_interval` held goes out when the series leaves the table, with a time that is later than all of
    /// its rows. The next incident can have the same time.
    #[test]
    fn a_series_that_comes_back_to_the_table_has_no_event_at_the_time_of_an_earlier_one() {
        for per in [None, Some(vec![1])] {
            let (mut missing, mut state) = (missing(), State::default());
            missing.rules.truncate(1);
            (missing.rules[0].telling, missing.rules[0].per) = (Telling { interval: 10 * HOUR }, per);
            let mut look = |now, newest: &[(&str, i64)]| {
                let silent = look_at(&missing, &mut state, now, newest);
                let events: Vec<_> = silent.events.iter().map(|event| event.told.change).collect();
                (events.iter().map(|change| (change.raised, change.time)).collect::<Vec<_>>(), state.clone())
            };
            assert_eq!(look(100, &[("a", 95)]).0, [(true, 97 * HOUR)]);
            assert_eq!(look(102, &[("a", 101)]).0, [(false, 101 * HOUR)]);
            assert_eq!(look(104, &[("a", 101)]).0, []);
            assert_eq!(look(104, &[]).0, [(true, 107 * HOUR), (false, 107 * HOUR + 1)]);
            // Nothing of it is stored as long as there is no event.
            let (events, state) = look(106, &[("a", 105)]);
            assert_eq!((events.len(), state.series.len(), state.groups.len()), (0, 0, 0));
            assert_eq!(look(110, &[("a", 105)]).0, [(true, 107 * HOUR + 2)]);
        }
    }

    /// The rows that the incident is about are deleted, then the others.
    #[test]
    fn an_incident_does_not_end_before_it_began_when_its_rows_are_gone() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        let mut look = |now, newest: &[(&str, i64)]| {
            let events = look_at(&missing, &mut state, now, newest).events;
            events.iter().map(|event| event.told.change).map(|it| (it.raised, it.since, it.until)).collect::<Vec<_>>()
        };
        assert_eq!(look(100, &[("a", 95)]), [(true, 95 * HOUR, 97 * HOUR)]);
        assert_eq!(look(101, &[("a", 90)]), []);
        assert_eq!(look(102, &[]), [(false, 95 * HOUR, 95 * HOUR + 1)]);
    }

    /// As for everything else that is forgotten, there is a limit for what is remembered of it.
    #[test]
    fn the_last_events_of_only_so_many_series_are_remembered_that_left_the_table() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        missing.most = 2_000;
        let names: Vec<_> = (0..1_001).map(|n| format!("{n:04}")).collect();
        let newest: Vec<_> = names.iter().map(|name| (&**name, 95)).collect();
        assert_eq!(look(&missing, &mut state, 100, &newest).0.len(), 1_001);
        assert_eq!(state.whole.told(false, &"silent".into(), &"another".into()), None);
        assert_eq!(look(&missing, &mut state, 100, &[]).0.len(), 1_001);
        // There is no place for one of them, so its time counts for all others.
        assert_eq!(state.whole.told(false, &"silent".into(), &"another".into()), Some(97 * HOUR + 1));
    }

    /// Rules share the time of a group's newest row, and it can be the one of a row that only the other is about.
    #[test]
    fn an_incident_whose_rows_are_gone_ends_as_if_no_other_rule_was_there() {
        let (context, columns) = (SessionContext::new().state(), DFSchema::try_from(missing().schema).unwrap());
        let events = |rules: usize| {
            let (mut missing, mut state) = (missing(), State::default());
            missing.rules.truncate(rules);
            missing.rules.iter_mut().for_each(|rule| rule.per = Some(vec![]));
            missing.rules[0].filter = Some(Condition::new(&context, &columns, "device = 'a'").unwrap());
            let mut look = |now, newest: &[(&str, i64)]| look_at(&missing, &mut state, now, newest).events;
            let mut events = look(100, &[("a", 95), ("b", 95)]);
            events.extend(look(130, &[("a", 95), ("b", 101)]));
            events.extend(look(131, &[]));
            assert_eq!(events.len(), 2 * rules);
            events.into_iter().filter(|event| event.rule == 0).map(|event| event.told.change).collect::<Vec<_>>()
        };
        assert_eq!(events(2), events(1));
    }

    /// Another machine's clock was ahead when it found the event, and nobody waits until that time has come.
    #[test]
    fn an_event_that_is_held_does_not_wait_for_a_clock_that_was_ahead() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        (missing.rules[0].telling, missing.rules[0].settle) = (Telling { interval: 10 * HOUR }, HOUR);
        let mut look = |now, newest| look(&missing, &mut state, now, &[("a", newest)]).0;
        assert_eq!(look(100, 95), ["a raised silent 97 95"]);
        assert_eq!(look(102, 101), ["a cleared silent 101 95"]);
        assert_eq!(look(9_000, 101), [""; 0]);
        assert_eq!(look(107, 101), [""; 0]);
        assert_eq!(look(108, 101), ["a raised silent 107 101"]);
    }

    /// One rule is about one series of the group, and the other one about all of them. What the second one knows of the
    /// group is no news for the first one.
    #[test]
    fn a_rule_is_not_cleared_by_what_another_one_knows_of_the_group() {
        let (mut missing, mut state) = (missing(), State::default());
        let schema = DFSchema::try_from(missing.schema.clone()).unwrap();
        let of_a = Condition::new(&SessionContext::new().state(), &schema, "device = 'a'").unwrap();
        (missing.rules[0].filter, missing.rules[1].after) = (Some(of_a), 2 * HOUR);
        missing.rules.iter_mut().for_each(|rule| rule.per = Some(vec![]));
        let mut look = |now, newest: &[(&str, i64)]| look(&missing, &mut state, now, newest).0;
        let both = look(103, &[("a", 50), ("b", 99)]);
        assert_eq!(both, ["all raised silent 52 50", "all raised longer 101 99"]);
        // Nobody knows whether they were heard of.
        assert_eq!(look(104, &[("a", 9_000), ("b", 9_000)]), [""; 0]);
        let both = look(104, &[("a", 103), ("b", 99)]);
        assert_eq!(both, ["all cleared silent 103 50", "all cleared longer 103 99"]);
    }

    /// The series can have been heard of a moment ago, whatever the state knows of it.
    #[test]
    fn a_row_from_the_future_is_not_gone_by() {
        let (missing, mut state) = (missing(), State::default());
        let mut look = |now, newest: &[(&str, i64)]| look(&missing, &mut state, now, newest);
        assert_eq!(look(100, &[("a", 95), ("b", 99)]), (vec!["a raised silent 97 95".to_string()], 0));
        assert_eq!(look(100, &[("a", 9_000), ("b", 9_000)]), (vec![], 2));
        assert_eq!(look(120, &[("a", 9_000), ("b", 9_000)]), (vec![], 2));
        assert_eq!(look(121, &[("a", 9_000), ("b", 9_000), ("c", 122)]), (vec![], 2));
        // The rows are gone, or another program has corrected them.
        let cleared = ["a cleared silent 120 95"].map(String::from);
        assert_eq!(look(121, &[("a", 120), ("b", 120), ("c", 122)]), (cleared.into(), 0));
        let time_has_come = ["a", "b"].map(|device| format!("{device} raised silent 9002 9000"));
        assert_eq!(look(9_003, &[("a", 9_000), ("b", 9_000)]), (time_has_come.into(), 0));
    }

    #[test]
    fn a_group_is_silent_once_all_of_its_series_are() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        missing.rules[0].per = Some(vec![]);
        let mut look = |now, newest: &[(&str, i64)]| look(&missing, &mut state, now, newest).0;
        assert_eq!(look(100, &[("a", 10), ("b", 99)]), [""; 0]);
        assert_eq!(look(102, &[("a", 10), ("b", 99)]), ["all raised silent 101 99"]);
        assert_eq!(look(103, &[("a", 10), ("b", 99)]), [""; 0]);
        assert_eq!(look(103, &[("a", 102), ("b", 99)]), ["all cleared silent 102 99"]);
        // One of them has a row from the future, and may have been heard of since.
        assert_eq!(look(110, &[("a", 102), ("b", 9_000)]), [""; 0]);
        assert_eq!(look(111, &[("a", 102), ("b", 103)]), ["all raised silent 105 103"]);
        // What is open ends with a row of the others.
        assert_eq!(look(112, &[("a", 112), ("b", 9_000)]), ["all cleared silent 112 103"]);
    }

    /// Without a place in the state, the next look would raise them again. And what is open stays open: whatever is
    /// forgotten would be raised again, too.
    #[test]
    fn more_silent_series_than_there_is_place_for_are_not_raised() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        let all: Vec<_> = ["a", "b", "c", "d", "e"].map(|device| (device, 10)).into();
        let silent = look_at(&missing, &mut state, 100, &all);
        assert_eq!((silent.events.len(), silent.unwatched, state.series.len()), (3, 2, 3));
        let silent = look_at(&missing, &mut state, 101, &all);
        assert_eq!((silent.events.len(), silent.unwatched), (0, 2));
        // One is back, and another one gets its place.
        let known = state.series.keys().any(|name| name.contains('a'));
        assert!(known, "they are looked at in their order");
        let back = [("a", 101), ("b", 10), ("c", 10), ("d", 10), ("e", 10)];
        let (events, _) = look(&missing, &mut state, 102, &back);
        assert_eq!(events, ["a cleared silent 101 10"]);
        let (events, _) = look(&missing, &mut state, 102, &back);
        assert_eq!(events, ["d raised silent 12 10"]);
    }

    #[test]
    fn a_series_that_left_the_table_is_cleared() {
        let (missing, mut state) = (missing(), State::default());
        let (raised, _) = look(&missing, &mut state, 100, &[("a", 97), ("b", 99)]);
        assert_eq!(raised, ["a raised silent 99 97"]);
        let gone = look_at(&missing, &mut state, 100, &[("b", 99)]);
        let [Event { told, .. }] = &gone.events[..] else { panic!("{gone:?}") };
        // Its row is older than the event that it was silent.
        assert_eq!((told.change.raised, told.change.reason), (false, Reason::Forgotten));
        assert_eq!((told.change.time, told.change.since), (99 * HOUR + 1, 97 * HOUR));
        assert!(state.series.is_empty() && state.groups.is_empty(), "{state:?}");
    }
}
