//! What one rule finds in one series, reading after reading.

use timelake_format::contract::duration_micros;

use crate::config::{FlatlineRule, RangeRule, RateRule, SqlRule};

/// What a rule remembers of a series.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Memory {
    /// Since when the rule's condition holds (µs), if it does.
    pub since: Option<i64>,
    /// Whether there was an event about it.
    pub raised: bool,
    /// The reading that the next one is compared with: the last one, or the first with the same value.
    pub before: Option<Reading>,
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
}

/// An incident that begins or ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Change {
    pub raised: bool,
    /// When the condition began to hold (µs).
    pub since: i64,
}

/// A rule on readings, in the units of the readings' times.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Check {
    Range { min: f64, max: f64, hysteresis: f64, held_for: i64 },
    Rate { max: f64, per: i64 },
    Flatline { tolerance: f64, held_for: i64 },
    Sql { held_for: i64 },
}

impl From<&RangeRule> for Check {
    fn from(rule: &RangeRule) -> Self {
        Self::Range {
            min: rule.min.unwrap_or(f64::NEG_INFINITY),
            max: rule.max.unwrap_or(f64::INFINITY),
            hysteresis: rule.hysteresis,
            held_for: duration_micros(rule.held_for),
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
        Self::Sql { held_for: duration_micros(rule.held_for) }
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
    /// What the row at `time`, later than every one before, changes. `NaN` says nothing. Only the
    /// times of rows count, not the clock, so the same rows always give the same changes.
    pub(super) fn next(self, memory: &mut Memory, time: i64, seen: Seen) -> Option<Change> {
        let Holds { since, clear } = self.holds(memory, time, seen)?;
        if memory.raised {
            if !clear || since.is_some() {
                return None;
            }
            memory.raised = false;
            return Some(Change { raised: false, since: memory.since.take().unwrap_or(time) });
        }
        memory.since = since.map(|since| memory.since.unwrap_or(since));
        let since = memory.since?;
        memory.raised = time.saturating_sub(since) >= self.held_for();
        memory.raised.then_some(Change { raised: true, since })
    }

    fn held_for(self) -> i64 {
        match self {
            Self::Range { held_for, .. } | Self::Flatline { held_for, .. } | Self::Sql { held_for } => held_for,
            Self::Rate { .. } => 0,
        }
    }

    fn holds(self, memory: &mut Memory, time: i64, seen: Seen) -> Option<Holds> {
        let value = match (self, seen) {
            (Self::Sql { .. }, Seen::Condition { when, clear }) => {
                return Some(Holds { since: when.then_some(time), clear });
            }
            (Self::Sql { .. }, Seen::Value(_)) | (_, Seen::Condition { .. }) => return None,
            (_, Seen::Value(value)) if value.is_nan() => return None,
            (_, Seen::Value(value)) => value,
        };
        let outcome = |holds: bool, clear| Some(Holds { since: holds.then_some(time), clear });
        match self {
            Self::Range { min, max, hysteresis, .. } => {
                outcome(value < min || value > max, value >= min + hysteresis && value <= max - hysteresis)
            }
            Self::Rate { max, per } => {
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
            Self::Sql { .. } => None,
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
            memory = stored(memory);
            if let Some(Change { raised, since }) = check.next(&mut memory, second * SECOND, Seen::Value(*value)) {
                events.push(format!("{second}: {}{}", if raised { '+' } else { '-' }, since / SECOND));
            }
        }
        events
    }

    #[test]
    fn a_range_is_cleared_inside_of_the_hysteresis() {
        let check = |min, max, hysteresis, seconds| Check::Range { min, max, hysteresis, held_for: seconds * SECOND };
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
    fn a_rate_is_the_change_from_one_reading_to_the_next() {
        let check = Check::Rate { max: 60.0, per: 60 * SECOND };
        assert_eq!(events(check, &[5.0, 6.0, 7.1, 6.0, 5.5, 5.5, 3.0]), ["2: +2", "4: -2", "6: +6"]);
        assert_eq!(events(check, &[0.0, f64::INFINITY, f64::INFINITY, 0.0, 0.0]), ["1: +1", "4: -1"]);
        // The time between them counts, not that they follow each other.
        let mut memory = Memory::default();
        assert_eq!(check.next(&mut memory, 0, Seen::Value(0.0)), None);
        assert_eq!(check.next(&mut memory, 20 * SECOND, Seen::Value(20.0)), None);
        assert_eq!(check.next(&mut memory, 39 * SECOND, Seen::Value(40.0)).map(|c| c.raised), Some(true));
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
        let check = Check::Sql { held_for: 0 };
        let mut memory = Memory::default();
        let mut next = |time, when, clear| check.next(&mut memory, time, Seen::Condition { when, clear });
        assert_eq!(next(1, false, true), None);
        assert_eq!(next(2, true, false), Some(Change { raised: true, since: 2 }));
        assert_eq!(next(3, false, false), None);
        // Both at once: it still holds.
        assert_eq!(next(4, true, true), None);
        assert_eq!(next(5, false, true), Some(Change { raised: false, since: 2 }));
    }
}
