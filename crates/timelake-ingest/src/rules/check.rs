//! What one rule finds in one series or group, row after row.

use timelake_format::contract::duration_micros;

use super::telling::Joined;
use super::variant::Made;
use super::waits::Waits;
use crate::config::{ExpectedRule, FlatlineRule, RangeRule, RateRule, RuleKind, SqlRule, TooOftenRule};

/// What a rule remembers of a series, or of a group of them.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Memory {
    /// Since when the rule's condition holds (µs), if it does. Of an expected row, since when it is waited for.
    pub since: Option<i64>,
    /// Whether the rule has found an incident that hasn't ended.
    pub raised: bool,
    /// How many rows it has counted since then.
    pub rows: i64,
    /// The reading that the next one is compared with: the last one, or the first with the same value.
    pub before: Option<Reading>,
    /// The time of the newest event (µs), as long as another one could have the same.
    pub newest_event: Option<i64>,
    /// Of a rule that counts rows or waits for them.
    pub waits: Option<Box<Waits>>,
    /// Of a rule with `min_interval`.
    pub joined: Option<Box<Joined>>,
    /// The rule and limits that all of this comes from.
    pub made: Made,
}

impl Memory {
    /// Forgets what the rows before said of an incident that hasn't begun: some were missed, and they can have said
    /// something else.
    pub(super) fn forget_run(&mut self) {
        if self.raised {
            return;
        }
        (self.since, self.rows, self.before) = (None, 0, None);
        if let Some(waits) = &mut self.waits {
            (waits.due, waits.start, waits.answered, waits.aborted) = (None, None, None, None);
        }
    }

    /// Whether nothing is remembered.
    pub(super) fn is_empty(&self) -> bool {
        let Self { since, raised, rows, before, newest_event, waits, joined, made: _ } = self;
        !raised
            && *rows == 0
            && since.is_none()
            && before.is_none()
            && newest_event.is_none()
            && waits.is_none()
            && joined.is_none()
    }
}

/// A value and its time (µs).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Reading {
    pub time: i64,
    pub value: f64,
}

/// What a row says about a rule.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Seen {
    Value(f64),
    /// Of a condition in SQL: whether it is true, and whether what clears it is.
    Condition {
        when: bool,
        clear: bool,
    },
    /// Whether it is one of the rows that are counted.
    Counted(bool),
    /// Whether it begins a wait, is what is waited for, and ends the wait without that.
    Answer {
        start: bool,
        expect: bool,
        abort: bool,
    },
    /// The condition without which the rule doesn't look isn't true.
    Off,
    /// Nobody knows whether it is.
    Unknown,
}

/// Why there is an event at its time: the column `reason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reason {
    /// A row shows it.
    Rows,
    /// The time for it is over.
    Overdue,
    /// A row says that what is expected won't come.
    Aborted,
    /// It had to wait for `min_interval`.
    Delay,
    /// The series is forgotten, or isn't in the table any more.
    Forgotten,
    /// The rule or one of its settings has changed, or is gone.
    Change,
    /// The condition without which the rule doesn't look (`while`) isn't true any more.
    While,
    /// A series that is known has never sent a row.
    NeverSent,
}

impl Reason {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Rows => "rows",
            Self::Overdue => "overdue",
            Self::Aborted => "aborted",
            Self::Delay => "delay",
            Self::Forgotten => "forgotten",
            Self::Change => "change",
            Self::While => "while",
            Self::NeverSent => "never_sent",
        }
    }
}

/// An incident that begins or ends. Times are in µs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Change {
    pub raised: bool,
    pub time: i64,
    /// When the condition began to hold.
    pub since: i64,
    /// The end of the span that this is about, which isn't in it.
    pub until: i64,
    /// How many rows the rule has counted in the span, if it counts any.
    pub rows: Option<i64>,
    pub reason: Reason,
}

/// What a rule compares, in the units of the rows' times.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Check {
    Range { min: f64, max: f64, hysteresis: f64, held_for: i64, count: u32 },
    Rate { max: f64, per: i64 },
    Flatline { tolerance: f64, held_for: i64 },
    Sql { held_for: i64, count: u32 },
    TooOften { count: u32, within: i64 },
    Expected { within: i64 },
}

impl From<&RangeRule> for Check {
    fn from(rule: &RangeRule) -> Self {
        Self::Range {
            min: rule.min.unwrap_or(f64::NEG_INFINITY),
            max: rule.max.unwrap_or(f64::INFINITY),
            hysteresis: rule.hysteresis,
            held_for: duration_micros(rule.held_for),
            count: rule.count,
        }
    }
}

impl From<&RateRule> for Check {
    fn from(rule: &RateRule) -> Self {
        Self::Rate { max: rule.max, per: duration_micros(rule.per) }
    }
}

impl From<&FlatlineRule> for Check {
    fn from(rule: &FlatlineRule) -> Self {
        Self::Flatline { tolerance: rule.tolerance, held_for: duration_micros(rule.held_for) }
    }
}

impl From<&SqlRule> for Check {
    fn from(rule: &SqlRule) -> Self {
        Self::Sql { held_for: duration_micros(rule.held_for), count: rule.count }
    }
}

impl From<&TooOftenRule> for Check {
    fn from(rule: &TooOftenRule) -> Self {
        Self::TooOften { count: rule.count, within: duration_micros(rule.within) }
    }
}

impl From<&ExpectedRule> for Check {
    fn from(rule: &ExpectedRule) -> Self {
        Self::Expected { within: duration_micros(rule.within) }
    }
}

impl Check {
    /// What a rule of this kind compares, unless it is about missing data.
    pub(super) fn of(kind: &RuleKind) -> Option<Self> {
        match kind {
            RuleKind::Range(rule) => Some(rule.into()),
            RuleKind::RateOfChange(rule) => Some(rule.into()),
            RuleKind::Flatline(rule) => Some(rule.into()),
            RuleKind::Sql(rule) => Some(rule.into()),
            RuleKind::TooOften(rule) => Some(rule.into()),
            RuleKind::Expected(rule) => Some(rule.into()),
            RuleKind::MissingData(_) => None,
        }
    }
}

/// Whether the condition holds with a reading.
struct Holds {
    /// It does, since this time at the latest.
    since: Option<i64>,
    /// What was raised is over.
    clear: bool,
}

impl Check {
    /// What the row at `time` changes, which the rules look at when the clock says `now`. Adds it to `changes`.
    /// `NaN` says nothing. Only the times of rows count, and not the clock, so the same rows always give the
    /// same changes.
    pub(super) fn next(self, memory: &mut Memory, time: i64, seen: Seen, now: i64, changes: &mut Vec<Change>) {
        match (self, seen) {
            (Self::TooOften { count, within }, Seen::Counted(true)) => {
                Waits::count(memory, time, count as usize, within, now, changes);
            }
            (Self::Expected { within }, Seen::Answer { start, expect, abort }) => {
                Waits::answer(memory, time, [start, expect, abort], within, now, changes);
            }
            _ => changes.extend(self.compare(memory, time, seen)),
        }
    }

    fn compare(self, memory: &mut Memory, time: i64, seen: Seen) -> Option<Change> {
        let Holds { since, clear } = self.holds(memory, time, seen)?;
        // In a group, a row can be older than those before it. No span ends before it begins.
        let until = memory.since.map_or(time, |since| since.max(time)).saturating_add(1);
        let reason = if seen == Seen::Off { Reason::While } else { Reason::Rows };
        let change = |raised, since, rows| Some(Change { raised, time, since, until, rows: Some(rows), reason });
        if memory.raised {
            memory.rows += 1;
            if !clear || since.is_some() {
                return None;
            }
            memory.raised = false;
            return change(false, memory.since.take().unwrap_or(time), std::mem::take(&mut memory.rows));
        }
        let Some(since) = since else {
            (memory.since, memory.rows) = (None, 0);
            return None;
        };
        // The first of the same values counts too, and only the second one shows that they are the same.
        let first = if matches!(self, Self::Flatline { .. }) { 2 } else { 1 };
        memory.rows = if memory.since.is_some() { memory.rows + 1 } else { first };
        let known = memory.since.get_or_insert(since);
        if self.held_for() == 0 {
            // Only the number of rows counts, and not in which order they come.
            *known = since.min(*known);
        }
        let since = *known;
        memory.raised = time.saturating_sub(since) >= self.held_for() && memory.rows >= self.count();
        if memory.raised { change(true, since, memory.rows) } else { None }
    }

    /// What the row at `time`, which the series had before the limits changed, says with the new ones when the clock
    /// says `now`. It counts as one row, whether it was counted before or not.
    pub(super) fn again(self, memory: &mut Memory, time: i64, seen: Seen, now: i64) -> Option<Change> {
        if matches!(self, Self::Rate { .. }) && memory.before.is_some() {
            // It can't be compared with the one before it any more.
            return None;
        }
        let Holds { since, clear } = self.holds(memory, time, seen)?;
        let change = |raised, since, rows| {
            let until = time.saturating_add(1);
            Some(Change { raised, time: now, since, until, rows: Some(rows), reason: Reason::Change })
        };
        if memory.raised {
            if !clear || since.is_some() {
                return None;
            }
            memory.raised = false;
            return change(false, memory.since.take().unwrap_or(time), std::mem::take(&mut memory.rows));
        }
        let Some(since) = since else {
            (memory.since, memory.rows) = (None, 0);
            return None;
        };
        memory.rows = memory.rows.max(1);
        let since = *memory.since.get_or_insert(since);
        memory.raised = time.saturating_sub(since) >= self.held_for() && memory.rows >= self.count();
        if memory.raised { change(true, since, memory.rows) } else { None }
    }

    fn held_for(self) -> i64 {
        match self {
            Self::Range { held_for, .. } | Self::Flatline { held_for, .. } | Self::Sql { held_for, .. } => held_for,
            Self::Rate { .. } | Self::TooOften { .. } | Self::Expected { .. } => 0,
        }
    }

    fn count(self) -> i64 {
        match self {
            Self::Range { count, .. } | Self::Sql { count, .. } => count.into(),
            _ => 0,
        }
    }

    fn holds(self, memory: &mut Memory, time: i64, seen: Seen) -> Option<Holds> {
        let value = match (self, seen) {
            (_, Seen::Off) => {
                // What comes once the condition is true again isn't compared with what was before.
                memory.before = None;
                return Some(Holds { since: None, clear: true });
            }
            (_, Seen::Unknown) => {
                memory.forget_run();
                return None;
            }
            (Self::Sql { .. }, Seen::Condition { when, clear }) => {
                return Some(Holds { since: when.then_some(time), clear });
            }
            (_, Seen::Value(value)) if !value.is_nan() => value,
            _ => return None,
        };
        let outcome = |holds: bool, clear| Some(Holds { since: holds.then_some(time), clear });
        match self {
            Self::Range { min, max, hysteresis, .. } => {
                outcome(value < min || value > max, value >= min + hysteresis && value <= max - hysteresis)
            }
            Self::Rate { max, per } => {
                // In a group, a row can be older than the last one. There is no rate between the two.
                if memory.before.is_some_and(|before| time <= before.time) {
                    return None;
                }
                let before = memory.before.replace(Reading { time, value })?;
                #[expect(clippy::cast_precision_loss, reason = "a time between readings, compared with a limit")]
                let steps = time.saturating_sub(before.time) as f64 / per as f64;
                let rate = (value - before.value).abs() / steps;
                (!rate.is_nan()).then_some(())?;
                outcome(rate > max, rate <= max)
            }
            Self::Flatline { tolerance, .. } => {
                // The difference of two infinite values isn't a number.
                let same =
                    |first: &Reading| value.total_cmp(&first.value).is_eq() || (value - first.value).abs() <= tolerance;
                if let Some(first) = memory.before.filter(same) {
                    return Some(Holds { since: Some(first.time), clear: false });
                }
                memory.before = Some(Reading { time, value });
                outcome(false, true)
            }
            Self::Sql { .. } | Self::TooOften { .. } | Self::Expected { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::state::stored;
    use super::*;

    const SECOND: i64 = 1_000_000;

    /// The events of `check` for values at each second from 0 on: `+since` raised, `-since` cleared.
    fn events(check: Check, values: &[f64]) -> Vec<String> {
        let mut memory = Memory::default();
        let mut events = vec![];
        for (second, value) in (0..).zip(values) {
            // What is remembered has to survive being stored at any time.
            memory = stored(&memory);
            let mut changes = vec![];
            check.next(&mut memory, second * SECOND, Seen::Value(*value), 0, &mut changes);
            for Change { raised, since, rows, until, .. } in changes {
                let (sign, since) = (if raised { '+' } else { '-' }, since / SECOND);
                events.push(format!("{second}: {sign}{since}"));
                // Every value is a row that counts.
                let counted = values.iter().take(usize::try_from(second + 1).unwrap()).filter(|v| !v.is_nan());
                let from = usize::try_from(since).unwrap();
                let before = values.iter().take(from).filter(|v| !v.is_nan()).count();
                let counted = i64::try_from(counted.count() - before).unwrap();
                // Between two infinite values there is no rate.
                let has_rates = values.iter().all(|value| !value.is_infinite());
                assert!(rows == Some(counted) || matches!(check, Check::Rate { .. }) && !has_rates, "{events:?}");
                assert_eq!(until, second * SECOND + 1);
            }
        }
        events
    }

    #[test]
    fn a_range_is_cleared_inside_of_the_hysteresis() {
        let check =
            |min, max, hysteresis, seconds| Check::Range { min, max, hysteresis, held_for: seconds * SECOND, count: 1 };
        let over = check(f64::NEG_INFINITY, 80.0, 5.0, 0);
        // 80 itself is fine, and so is 75 to clear.
        assert_eq!(events(over, &[80.0, 81.0, 79.0, 90.0, 75.1, 75.0, 79.0, 82.0]), ["1: +1", "5: -1", "7: +7"]);
        let both = check(0.0, 10.0, 1.0, 0);
        assert_eq!(events(both, &[5.0, -1.0, 0.5, 11.0, 9.5, 9.0]), ["1: +1", "5: -1"]);
        assert_eq!(events(both, &[f64::INFINITY, f64::NAN, 5.0]), ["0: +0", "2: -0"]);

        // Two seconds over the limit, without a reading in between that isn't.
        let held = check(f64::NEG_INFINITY, 80.0, 5.0, 2);
        assert_eq!(events(held, &[81.0, 82.0, 79.0, 81.0, 82.0, 83.0, 84.0, 70.0]), ["5: +3", "7: -3"]);
        // One without a value doesn't say that it was over.
        assert_eq!(events(held, &[81.0, f64::NAN, 82.0]), ["2: +0"]);
    }

    #[test]
    fn several_readings_in_a_row_have_to_be_outside() {
        let check = |count, seconds| Check::Range {
            min: f64::NEG_INFINITY,
            max: 80.0,
            hysteresis: 5.0,
            held_for: seconds * SECOND,
            count,
        };
        // A value that is only inside of the limit breaks the run, and one that says nothing doesn't.
        let values = [90.0, 90.0, 79.0, 90.0, f64::NAN, 90.0, 90.0, 79.0, 70.0, 90.0];
        assert_eq!(events(check(3, 0), &values), ["6: +3", "8: -3"]);
        assert_eq!(events(check(1, 0), &values), ["0: +0", "8: -0", "9: +9"]);
        // With a time, both have to be true.
        assert_eq!(events(check(2, 3), &[90.0; 5]), ["3: +0"]);
        assert_eq!(events(check(4, 1), &[90.0; 5]), ["3: +0"]);
    }

    /// The rows of a group come in any order, and `count` without `for` says nothing about their times.
    #[test]
    fn readings_that_come_out_of_order_count_too() {
        let next = |check: Check, rows: &[(i64, f64)]| {
            let (mut memory, mut changes) = (Memory::default(), vec![]);
            for (time, value) in rows {
                check.next(&mut memory, *time, Seen::Value(*value), 0, &mut changes);
            }
            let line = |Change { raised, time, since, until, .. }| (raised, time, since, until);
            changes.into_iter().map(line).collect::<Vec<_>>()
        };
        let check = |held_for| Check::Range { min: f64::NEG_INFINITY, max: 80.0, hysteresis: 0.0, held_for, count: 2 };
        // No span ends before it begins.
        assert_eq!(next(check(0), &[(100, 90.0), (50, 90.0)]), [(true, 50, 50, 101)]);
        assert_eq!(next(check(0), &[(50, 90.0), (100, 90.0), (40, 20.0)])[1..], [(false, 40, 50, 51)]);
        // Nothing remembers the newest one of the rows before.
        let three = Check::Range { min: f64::NEG_INFINITY, max: 80.0, hysteresis: 0.0, held_for: 0, count: 3 };
        assert_eq!(next(three, &[(100, 90.0), (50, 90.0), (70, 90.0)]), [(true, 70, 50, 71)]);
        // The row between the two could have ended it, so nothing says that it held for that long.
        assert_eq!(next(check(5), &[(100, 90.0), (50, 90.0), (104, 90.0)]), []);
        assert_eq!(next(check(5), &[(100, 90.0), (50, 90.0), (105, 90.0)]), [(true, 105, 100, 106)]);
    }

    #[test]
    fn a_rate_is_the_change_from_one_reading_to_the_next() {
        let check = Check::Rate { max: 60.0, per: 60 * SECOND };
        assert_eq!(events(check, &[5.0, 6.0, 7.1, 6.0, 5.5, 5.5, 3.0]), ["2: +2", "4: -2", "6: +6"]);
        assert_eq!(events(check, &[0.0, f64::INFINITY, f64::INFINITY, 0.0, 0.0]), ["1: +1", "4: -1"]);
        // The time between them counts, not that they follow each other.
        let mut memory = Memory::default();
        let mut raises = |second, value| {
            let mut changes = vec![];
            check.next(&mut memory, second * SECOND, Seen::Value(value), 0, &mut changes);
            changes.iter().any(|change| change.raised)
        };
        assert!(!raises(0, 0.0) && !raises(20, 20.0) && raises(39, 40.0));
        // In a group, readings of several series come together, and not always in order.
        memory = Memory::default();
        let mut raises = |second, value| {
            let mut changes = vec![];
            check.next(&mut memory, second * SECOND, Seen::Value(value), 0, &mut changes);
            !changes.is_empty()
        };
        assert!(!raises(10, 5.0) && !raises(10, 90.0) && !raises(9, 90.0) && !raises(11, 5.5));
    }

    #[test]
    fn a_flatline_begins_with_the_first_of_the_same_values() {
        let check = |tolerance| Check::Flatline { tolerance, held_for: 2 * SECOND };
        assert_eq!(events(check(0.0), &[1.0, 2.0, 2.0, 2.0, 2.0, 3.0, 3.0, 2.0]), ["3: +1", "5: -1"]);
        assert_eq!(events(check(0.0), &[1.0, 1.0, f64::NAN, 1.0]), ["3: +0"]);
        assert_eq!(events(check(0.0), &[f64::INFINITY; 3]), ["2: +0"]);
        // The first value is the measure, so a slow drift isn't flat.
        assert_eq!(events(check(0.5), &[1.0, 1.3, 1.5, 1.6, 1.9, 2.0, 2.2]), ["2: +0", "3: -0", "5: +3", "6: -3"]);
        // A value that JSON readers may round: it has to come back as the same.
        let value = 0.1 + 0.2;
        assert_eq!(events(check(0.0), &[value; 3]), ["2: +0"]);
    }

    #[test]
    fn a_condition_can_have_another_one_that_clears_it() {
        let check = Check::Sql { held_for: 0, count: 1 };
        let mut memory = Memory::default();
        let mut next = |time, when, clear| {
            let mut changes = vec![];
            check.next(&mut memory, time, Seen::Condition { when, clear }, 0, &mut changes);
            changes.into_iter().map(|change| (change.raised, change.since)).next()
        };
        assert_eq!(next(1, false, true), None);
        assert_eq!(next(2, true, false), Some((true, 2)));
        assert_eq!(next(3, false, false), None);
        // Both at once: it still holds.
        assert_eq!(next(4, true, true), None);
        assert_eq!(next(5, false, true), Some((false, 2)));
    }
}
