//! Series without new rows. No row shows that, so the newest one of each series is compared with
//! the clock from time to time.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use timelake::arrow::array::{BooleanArray, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::compute::{cast, filter_record_batch};
use timelake::arrow::datatypes::SchemaRef;
use timelake::arrow::error::ArrowError;
use timelake::{Session, TableName, align_batch};
use timelake_format::contract::duration_micros;

use super::check::{Change, Memory, Reading, Reason};
use super::condition::Condition;
use super::events::Event;
use super::guarded;
use super::located::{Located, named};
use super::readings::{AHEAD, at, joined};
use super::state::{Series, State};
use super::telling::{Telling, Told};
use super::variant::{Variant, Variants};
use crate::config::RuleKind;

/// The rules about missing data, and what they need of the table.
#[derive(Debug)]
pub(super) struct Missing {
    pub rules: Vec<MissingData>,
    /// The columns of the series key, the time, and those that the conditions use.
    pub schema: SchemaRef,
    /// The positions of the series key's columns in `schema`, and of the time.
    pub keys: Vec<usize>,
    pub time: usize,
    /// The series that are known although they may never have sent a row.
    pub awaited: Awaited,
    /// `limits.max_rule_series`: so many can have an open incident.
    pub most: usize,
    /// How many series had a row from the future as their newest one when somebody looked last, and how many had no
    /// place in the state.
    pub unclear: AtomicUsize,
    pub unwatched: AtomicUsize,
}

/// Series that may never have sent a row.
#[derive(Debug, Default)]
pub(super) struct Awaited {
    pub names: Vec<Arc<str>>,
    /// One for each, in the columns of [`Missing::schema`], with nothing but the values of the series key.
    pub rows: Option<RecordBatch>,
}

#[derive(Debug)]
pub(super) struct MissingData {
    pub name: Arc<str>,
    /// On the columns of [`Missing::schema`].
    pub filter: Option<Condition>,
    /// For a rule about groups: the positions in [`Missing::schema`] of the columns that name one.
    pub per: Option<Vec<usize>>,
    /// The condition of another series: the positions of the columns that name its group, `where`, and `when`.
    pub only_while: Option<(Vec<usize>, Condition, Condition)>,
    pub variants: Variants,
}

/// What every rule goes by when it looks.
struct Look<'a> {
    /// The newest rows of all series, and their times, without those from the future.
    rows: &'a [RecordBatch],
    times: Vec<Option<i64>>,
    /// Whether each of them is one that never came, and has the time at which its series became known.
    never: Vec<bool>,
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
    /// When a series became known that has never sent a row, if none of the others has.
    awaited_since: Option<i64>,
    /// If the condition of another series isn't true: the time of the row that says so.
    is_off: Option<i64>,
}

impl Newest {
    /// When it was last heard of.
    fn heard(&self) -> Option<i64> {
        self.counting.or(self.any)
    }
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
        let mut rows = newest.to_vec();
        let mut located = Located::new(newest, &self.keys, self.time)?;
        let awaited = self.awaited(&located, state, now, &mut rows)?;
        if !awaited.is_empty() {
            located = Located::new(&rows, &self.keys, self.time)?;
        }
        let count: usize = newest.iter().map(RecordBatch::num_rows).sum();
        let never = (0..located.times.len()).map(|row| row >= count).collect();
        let latest = now.saturating_add(AHEAD);
        let times: Vec<_> = located.times.iter().map(|time| time.filter(|time| *time <= latest)).collect();
        let is_unclear = |(all, timely): (&Option<i64>, &Option<i64>)| all.is_some() && timely.is_none();
        let unclear = located.times.iter().zip(&times).filter(|both| is_unclear(*both)).count();
        let mut silent = Silent { unclear, ..Silent::default() };
        let look = Look { rows: &rows, times, never, from, now, most: self.most };
        for rule in &self.rules {
            let before = (state.clone(), silent.clone());
            let looked = guarded(|| match &rule.per {
                None => rule.look_at(&look, &located.series, &located.names, state, &mut silent),
                Some(per) => {
                    let (of_rows, names) = named(&rows, per)?;
                    rule.look_at(&look, &of_rows, &names, state, &mut silent)
                }
            });
            if let Err(why) = looked {
                (*state, silent) = before;
                silent.failed.push(format!("rule {:?}: {why}", rule.name));
            }
        }
        state.series.retain(|name, series| !series.rules.is_empty() || awaited.contains(name));
        state.groups.retain(|_, group| !group.rules.is_empty());
        Ok(silent)
    }

    /// Ends what is open of groups that have rows in `all`, those of every series, and none in `newest`, those of the
    /// series that somebody looks at.
    pub(super) fn end_retired_groups(
        &self,
        [all, newest]: [&[RecordBatch]; 2],
        state: &mut State,
        now: i64,
    ) -> Result<Vec<Event>, ArrowError> {
        let mut events = vec![];
        for rule in &self.rules {
            let Some(per) = &rule.per else { continue };
            let looked_at: HashSet<Arc<str>> = named(newest, per)?.1.into_iter().collect();
            for name in named(all, per)?.1.into_iter().filter(|name| !looked_at.contains(name)) {
                let Some(group) = state.groups.get_mut(&name) else { continue };
                let last = group.last;
                for (which, mut memory) in group.rules.extract_if(.., |which, _| which.rule == rule.name) {
                    let variant = rule.variants.find(&name, which.key.as_deref());
                    let telling = variant.map_or(Telling { interval: 0 }, |variant| variant.telling);
                    let mut told = vec![];
                    telling.forget(&mut memory, last, (now, Reason::Change), &mut told);
                    state.whole.remember_told(true, &which, &name, &memory);
                    let event =
                        |told| Event { which: which.clone(), variant: variant.cloned(), name: name.clone(), told };
                    events.extend(told.into_iter().map(event));
                }
            }
        }
        state.groups.retain(|_, group| !group.rules.is_empty());
        Ok(events)
    }

    /// Adds to `rows` one for each series that is known and isn't in `located`, with the time at which somebody saw
    /// that first, which `state` remembers. Returns their names.
    fn awaited(
        &self,
        located: &Located,
        state: &mut State,
        now: i64,
        rows: &mut Vec<RecordBatch>,
    ) -> Result<HashSet<Arc<str>>, ArrowError> {
        let Some(all) = &self.awaited.rows else { return Ok(HashSet::new()) };
        let there: HashSet<&Arc<str>> = located.names.iter().collect();
        let is_awaited: Vec<bool> = self.awaited.names.iter().map(|name| !there.contains(name)).collect();
        let names: Vec<_> = self.awaited.names.iter().zip(&is_awaited).filter(|(_, is)| **is).map(|(n, _)| n).collect();
        let mut since = vec![];
        for name in &names {
            let full = state.series.len() >= self.most;
            since.push(match state.series.get(*name) {
                Some(series) => series.last,
                None if full => now,
                None => {
                    state.series.insert((*name).clone(), Series { last: now, ..Series::default() });
                    now
                }
            });
        }
        if names.is_empty() {
            return Ok(HashSet::new());
        }
        let mut columns = filter_record_batch(all, &BooleanArray::from(is_awaited))?.columns().to_vec();
        columns[self.time] = cast(
            &TimestampMicrosecondArray::from(since).with_timezone("UTC"),
            self.schema.field(self.time).data_type(),
        )?;
        rows.push(RecordBatch::try_new(self.schema.clone(), columns)?);
        Ok(names.into_iter().cloned().collect())
    }
}

impl MissingData {
    /// Compares the newest rows of each series or group with the clock. `of_rows` is the position in `names` of each
    /// row's series or group.
    fn look_at(
        &self,
        look: &Look<'_>,
        of_rows: &[usize],
        names: &[Arc<str>],
        state: &mut State,
        silent: &mut Silent,
    ) -> Result<(), ArrowError> {
        let newest = self.newest(look, of_rows, names.len())?;
        let border = state.whole.border;
        let is_group = self.per.is_some();
        let State { series, groups, whole } = state;
        let known = if is_group { groups } else { series };
        for (name, newest) in names.iter().zip(newest) {
            let before = known.get(name).map(|series| series.last);
            let Some(last) = newest.heard().or(newest.awaited_since).or(before) else { continue };
            let has_place = before.is_some() || known.len() < look.most && border.is_none_or(|border| last > border);
            for variant in self.variants.of(name) {
                let stored = known.get(name).and_then(|series| series.rules.get(&variant.which));
                let is_new = stored.is_none();
                let nothing = || variant.nothing(whole.told(is_group, &variant.which, name));
                let old = stored.cloned().unwrap_or_else(nothing);
                let mut memory = old.clone();
                let told = compare(variant, newest, last, &mut memory, has_place, look);
                silent.unwatched += usize::from(told.is_none());
                if memory.is_empty() {
                    known.get_mut(name).map(|series| series.rules.remove(&variant.which));
                } else if !is_new || memory != old {
                    let series = known.entry(name.clone()).or_default();
                    series.last = last;
                    if memory != old {
                        series.rules.insert(variant.which.clone(), memory);
                    }
                }
                let told = told.into_iter().flatten();
                silent.events.extend(told.map(|told| Event::of(variant, name, told)));
            }
        }
        // Those that aren't in the table any more: no row can end what is open.
        let there: HashSet<&Arc<str>> = names.iter().collect();
        for (name, series) in known.iter_mut().filter(|(name, _)| !there.contains(name)) {
            let (of_this, others) =
                std::mem::take(&mut series.rules).into_iter().partition(|(which, _)| which.rule == self.name);
            series.rules = others;
            let of_this: BTreeMap<_, Memory> = of_this;
            for (which, mut memory) in of_this {
                if self.variants.is_unclear(name, which.key.as_deref()) {
                    series.rules.insert(which, memory);
                    continue;
                }
                if let Some(variant) = self.variants.find(name, which.key.as_deref()) {
                    // The time in the state can be the one of rows that another rule is about.
                    let last = memory.since.unwrap_or(series.last);
                    let mut told = vec![];
                    variant.telling.forget(&mut memory, last, (last, Reason::Forgotten), &mut told);
                    silent.events.extend(told.into_iter().map(|told| Event::of(variant, name, told)));
                }
                whole.remember_told(is_group, &which, name, &memory);
            }
        }
        whole.limit_told();
        Ok(())
    }

    /// The newest rows of each of `count` series or groups.
    fn newest(&self, look: &Look<'_>, of_rows: &[usize], count: usize) -> Result<Vec<Newest>, ArrowError> {
        let counts = self.filter.as_ref().map(|filter| evaluate(filter, look.rows)).transpose()?;
        let is_off = self.is_off(look)?;
        let mut newest = vec![Newest::default(); count];
        for (row, (of_row, time)) in of_rows.iter().zip(&look.times).enumerate() {
            let newest = &mut newest[*of_row];
            let counts = counts.as_ref().is_none_or(|counts| at(counts, row) == Some(true));
            newest.counts |= counts;
            newest.is_off = newest.is_off.max(is_off.get(row).copied().flatten());
            if look.never[row] {
                newest.awaited_since = newest.awaited_since.max(time.filter(|_| counts));
                continue;
            }
            newest.is_hidden |= counts && time.is_none();
            newest.any = newest.any.max(*time);
            if counts {
                newest.counting = newest.counting.max(*time);
            }
        }
        Ok(newest)
    }

    /// For each row, if the condition of another series isn't true: the time of the row that says so.
    fn is_off(&self, look: &Look<'_>) -> Result<Vec<Option<i64>>, ArrowError> {
        let Some((per, filter, when)) = &self.only_while else { return Ok(vec![]) };
        let (counts, when) = (evaluate(filter, look.rows)?, evaluate(when, look.rows)?);
        let (of_rows, names) = named(look.rows, per)?;
        let mut newest: Vec<Option<Reading>> = vec![None; names.len()];
        for (row, of_row) in of_rows.iter().enumerate().filter(|(row, _)| !look.never[*row]) {
            let newest = &mut newest[*of_row];
            if let Some(time) = look.times[row].filter(|_| at(&counts, row) == Some(true))
                && newest.is_none_or(|newest| time > newest.time)
            {
                let value = if at(&when, row) == Some(true) { 1.0 } else { 0.0 };
                *newest = Some(Reading { time, value });
            }
        }
        let is_off = |of_row: &usize| match newest[*of_row] {
            Some(newest) => (newest.value == 0.0).then_some(newest.time),
            None => Some(i64::MIN),
        };
        Ok(of_rows.iter().map(is_off).collect())
    }
}

/// What the rule with these limits finds in a series or group that was last heard of at `last`. `None` if it is silent
/// and has no place in the state.
fn compare(
    variant: &Variant,
    newest: Newest,
    last: i64,
    memory: &mut Memory,
    has_place: bool,
    &Look { from, now, .. }: &Look<'_>,
) -> Option<Vec<Told>> {
    let RuleKind::MissingData(rule) = &variant.kind else { return Some(vec![]) };
    let after = duration_micros(rule.after);
    let mut told = vec![];
    memory.set_right(now);
    let limits_changed = std::mem::replace(&mut memory.made, variant.made) != variant.made;
    let has_sent = newest.any.is_some();
    let is_late = now.saturating_sub(last) > after;
    let ends = memory.since.and_then(|since| {
        // The row that it is about can have been corrected, so that an older one is the newest.
        let until = last.max(since).saturating_add(1);
        let change = |time, reason| Change { raised: false, time, since, until, rows: None, reason };
        // Only a row says so. What the state knows of a group can be from another rule, which is about other rows.
        let is_heard = newest.heard().is_some_and(|heard| heard > since);
        if is_heard || last < since && has_sent && !is_late {
            // It can be older than the time at which the series became known.
            return Some(change(last.max(since), Reason::Rows));
        }
        if let Some(time) = newest.is_off {
            return Some(change(time.max(last), Reason::While));
        }
        (limits_changed && !is_late).then(|| change(now, Reason::Change))
    });
    if let Some(change) = ends {
        (memory.raised, memory.since) = (false, None);
        variant.telling.tell(memory, change, None, now, &mut told);
    }
    let is_watched = newest.counts && !newest.is_hidden && newest.is_off.is_none() && (has_sent || rule.never_sent);
    let overdue = now.saturating_sub(last.max(from)) > after;
    let mut has_room = true;
    if is_watched && overdue && !memory.raised {
        has_room = has_place;
        if has_place {
            (memory.raised, memory.since) = (true, Some(last));
            // Not the time of looking: the event is the same whenever that was.
            let time = last.saturating_add(after);
            let reason = if has_sent { Reason::Overdue } else { Reason::NeverSent };
            let change = Change { raised: true, time, since: last, until: time, rows: None, reason };
            variant.telling.tell(memory, change, None, now, &mut told);
        }
    }
    let is_over = |(due, arrived): (i64, i64)| due.max(arrived).saturating_add(variant.settle) <= now;
    if variant.telling.due(memory).is_some_and(is_over) {
        variant.telling.over(memory, &mut told);
    }
    variant.telling.tidy(memory, last);
    if !memory.raised && memory.joined.is_none() {
        // An event that a change has caused can be later than the next one.
        let newest_event = memory.newest_event.filter(|time| *time > last);
        *memory = variant.nothing(newest_event);
    }
    has_room.then_some(told)
}

/// Whether `condition` is true for each of `rows`.
fn evaluate(condition: &Condition, rows: &[RecordBatch]) -> Result<BooleanArray, ArrowError> {
    // Without rows there is nothing to join.
    if rows.is_empty() {
        return Ok(BooleanArray::from(Vec::<bool>::new()));
    }
    joined(&rows.iter().map(|rows| condition.evaluate(rows).0).collect::<Vec<_>>())
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{ArrayRef, StringArray, TimestampMicrosecondArray};
    use timelake::datafusion::common::DFSchema;

    use super::super::select::Index;
    use super::super::variant::Setting;
    use super::*;
    use crate::config::Selector;

    const HOUR: i64 = 3_600_000_000;
    const HOLDS: &str = "{name: silent, min_interval: 10h, missing_data: {after: 2h}}";

    fn variants(place: usize, config: &str) -> Variants {
        let own = Variant::new(&yaml_serde::from_str(config).unwrap(), None, place, 0).unwrap();
        Variants::new(Some(Arc::new(own)), vec![], Index::default())
    }

    fn missing() -> Missing {
        let rule = |place, name: &str, hours| {
            let variants = variants(place, &format!("{{name: {name}, missing_data: {{after: {hours}h}}}}"));
            MissingData { name: name.into(), filter: None, per: None, only_while: None, variants }
        };
        Missing {
            rules: vec![rule(0, "silent", 2), rule(1, "longer", 24)],
            schema: timelake::parse_schema("time:timestamptz, device:string").unwrap(),
            keys: vec![1],
            time: 0,
            awaited: Awaited::default(),
            most: 3,
            unclear: AtomicUsize::new(0),
            unwatched: AtomicUsize::new(0),
        }
    }

    /// The events of a look at hour `now`, when the newest rows are those: `device state rule time since`, in
    /// hours. And how many series it couldn't say anything new about.
    fn look(missing: &Missing, state: &mut State, now: i64, newest: &[(&str, i64)]) -> (Vec<String>, usize) {
        let silent = look_at(missing, state, now, newest);
        let line = |Event { which, name, told, .. }: &Event| {
            let state = if told.change.raised { "raised" } else { "cleared" };
            let device: serde_json::Value = serde_json::from_str(name).unwrap();
            let device = device["device"].as_str().unwrap_or("all");
            let (time, since) = (told.change.time / HOUR, told.change.since / HOUR);
            format!("{device} {state} {} {time} {since}", which.rule)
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
        missing.rules[0].variants = variants(0, HOLDS);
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
            (missing.rules[0].variants, missing.rules[0].per) = (variants(0, HOLDS), per);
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

    /// Nobody can tell what the setting for `a` says, so nothing ends, also if the series leaves the table.
    #[test]
    fn an_incident_whose_setting_cannot_be_used_stays() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        assert_eq!(look(&missing, &mut state, 100, &[("a", 95)]).0, ["a raised silent 97 95"]);
        let rule = yaml_serde::from_str("{name: silent, missing_data: {after: 2h}}").unwrap();
        let own = Arc::new(Variant::new(&rule, None, 0, 0).unwrap());
        let selector: Selector = serde_json::from_str(r#"{"device": "a"}"#).unwrap();
        let (index, wrong) = Index::new([(0, &selector)], &missing.schema);
        assert_eq!(wrong, []);
        let unusable = Setting { key: None, variant: None };
        missing.rules[0].variants = Variants::new(Some(own), vec![unusable], index);
        for newest in [&[("a", 101)][..], &[]] {
            assert_eq!(look(&missing, &mut state, 102, newest).0, [""; 0]);
        }
        missing.rules[0].variants = variants(0, "{name: silent, missing_data: {after: 2h}}");
        assert_eq!(look(&missing, &mut state, 102, &[("a", 101)]).0, ["a cleared silent 101 95"]);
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

    /// The row from which it was counted is corrected, and the one before isn't old enough.
    #[test]
    fn an_incident_does_not_end_before_it_began_when_its_row_is_corrected() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        let mut look = |now, last| {
            let events = look_at(&missing, &mut state, now, &[("a", last)]).events;
            events.iter().map(|event| event.told.change).map(|it| (it.raised, it.since, it.until)).collect::<Vec<_>>()
        };
        // This process's clock is ahead.
        assert_eq!(look(100, 95), [(true, 95 * HOUR, 97 * HOUR)]);
        assert_eq!(look(96, 94), [(false, 95 * HOUR, 95 * HOUR + 1)]);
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
        let silent = super::super::variant::Which::new(&missing.rules[0].name, None);
        assert_eq!(state.whole.told(false, &silent, &"another".into()), None);
        assert_eq!(look(&missing, &mut state, 100, &[]).0.len(), 1_001);
        // There is no place for one of them, so its time counts for all others.
        assert_eq!(state.whole.told(false, &silent, &"another".into()), Some(97 * HOUR + 1));
    }

    /// Rules share the time of a group's newest row, and it can be the one of a row that only the other is about.
    #[test]
    fn an_incident_whose_rows_are_gone_ends_as_if_no_other_rule_was_there() {
        let columns = DFSchema::try_from(missing().schema).unwrap();
        let events = |rules: usize| {
            let (mut missing, mut state) = (missing(), State::default());
            missing.rules.truncate(rules);
            missing.rules.iter_mut().for_each(|rule| rule.per = Some(vec![]));
            missing.rules[0].filter = Some(Condition::alone(&columns, "device = 'a'").unwrap());
            let mut look = |now, newest: &[(&str, i64)]| look_at(&missing, &mut state, now, newest).events;
            let mut events = look(100, &[("a", 95), ("b", 95)]);
            events.extend(look(130, &[("a", 95), ("b", 101)]));
            events.extend(look(131, &[]));
            assert_eq!(events.len(), 2 * rules);
            events
                .into_iter()
                .filter(|event| &*event.which.rule == "silent")
                .map(|event| event.told.change)
                .collect::<Vec<_>>()
        };
        assert_eq!(events(2), events(1));
    }

    /// Another machine's clock was ahead when it found the event, and nobody waits until that time has come.
    #[test]
    fn an_event_that_is_held_does_not_wait_for_a_clock_that_was_ahead() {
        let (mut missing, mut state) = (missing(), State::default());
        missing.rules.truncate(1);
        missing.rules[0].variants = variants(0, &HOLDS.replace("silent,", "silent, settle: 1h,"));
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
        let of_a = Condition::alone(&schema, "device = 'a'").unwrap();
        missing.rules[0].filter = Some(of_a);
        missing.rules[1].variants = variants(1, "{name: longer, missing_data: {after: 2h}}");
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
