//! From what a rule finds to the events that go out.
//!
//! With `min_interval`, a rule raises at most one event in that time for each series or group. What it finds
//! meanwhile is held in the state, joined into one, and goes out when the time is over: it says how many
//! incidents it stands for. Nothing is dropped (spec 36, D38):
//!
//! - The incidents that the rule has found are those that the events `raised` stand for, and those that are
//!   held.
//! - An event `raised` is followed by one `cleared`, which is never held.
//!
//! Each event of a rule and group is also later than the one before it, by a microsecond if there is no
//! other reason. The events table keeps one row for each time, so none replaces another (spec 37, D50).

use super::check::{Change, Memory, Reason};

/// What a rule with `min_interval` remembers of the events of a series or group. Times are in µs.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Joined {
    /// The time of the last event `raised`.
    pub last: i64,
    /// What that event was about, as long as it isn't cleared.
    pub open: Option<Open>,
    pub held: Option<Held>,
}

/// An incident of which an event `raised` went out.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Open {
    pub since: i64,
    pub periods: i64,
    /// The rows of the incidents before the last one that the event stands for.
    pub rows: i64,
}

/// Incidents that nobody has heard of.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Held {
    /// The span of all of them.
    pub since: i64,
    pub until: i64,
    pub periods: i64,
    /// The rows of all of them, and of the last one.
    pub rows: i64,
    pub last_rows: i64,
    /// The value that raised the last one.
    pub value: Option<f64>,
    /// Whether the last one is still open.
    pub is_open: bool,
    /// When the first of them was found.
    pub arrived: i64,
}

/// What an event says, apart from the rule and what it is about.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Told {
    pub change: Change,
    pub value: Option<f64>,
    /// How many incidents it stands for.
    pub periods: i64,
    /// The time of the event `raised`: its own, or that of the one which it ends. No other one of the same rule and
    /// group has it.
    pub raised_at: i64,
}

/// The way out for the events of one rule.
#[derive(Clone, Copy, Debug)]
pub(super) struct Telling {
    /// `min_interval` (µs).
    pub interval: i64,
}

impl Telling {
    /// Adds the events that go out because of `change`, found when the clock says `now`.
    pub(super) fn tell(self, memory: &mut Memory, change: Change, value: Option<f64>, now: i64, out: &mut Vec<Told>) {
        if self.interval == 0 && memory.joined.is_none() {
            out.push(told(memory, change, value, 1));
            return;
        }
        let mut joined = memory.joined.take().unwrap_or_else(|| {
            // The rule may have raised it before it had an interval.
            let open = (!change.raised).then_some(Open { since: change.since, periods: 1, rows: 0 });
            Box::new(Joined { last: i64::MIN, open, held: None })
        });
        if let Some(ends) = self.ends(&joined).filter(|ends| change.time >= *ends) {
            Self::release(memory, &mut joined, (ends, Reason::Delay), out);
        }
        if change.raised {
            if joined.last > i64::MIN && change.time < joined.last.saturating_add(self.interval) {
                let new = Held { since: change.since, until: change.until, arrived: now, ..Held::default() };
                let held = joined.held.get_or_insert(new);
                held.since = held.since.min(change.since);
                held.until = held.until.max(change.until);
                held.periods += 1;
                held.last_rows = change.rows.unwrap_or(0);
                held.rows += held.last_rows;
                (held.value, held.is_open) = (value, true);
            } else {
                let event = told(memory, change, value, 1);
                joined.last = event.change.time;
                joined.open = Some(Open { since: change.since, periods: 1, rows: 0 });
                out.push(event);
            }
        } else if let Some(open) = joined.open.take() {
            let rows = change.rows.map(|rows| rows + open.rows);
            out.push(told(memory, Change { since: open.since, rows, ..change }, value, open.periods));
        } else if let Some(held) = &mut joined.held {
            let rows = change.rows.unwrap_or(0);
            held.rows += rows - held.last_rows;
            (held.last_rows, held.is_open) = (rows, false);
            held.until = held.until.max(change.until);
        }
        memory.joined = Some(joined);
    }

    /// Until when the clock has to get before what is held goes out, and when that wait began.
    pub(super) fn due(self, memory: &Memory) -> Option<(i64, i64)> {
        let joined = memory.joined.as_deref()?;
        Some((self.ends(joined)?, joined.held.as_ref()?.arrived))
    }

    /// Lets out what is held.
    pub(super) fn over(self, memory: &mut Memory, out: &mut Vec<Told>) {
        if let Some(mut joined) = memory.joined.take() {
            if let Some(ends) = self.ends(&joined) {
                Self::release(memory, &mut joined, (ends, Reason::Delay), out);
            }
            memory.joined = Some(joined);
        }
    }

    /// Drops what can't matter any more of a rule that will only see rows later than `last`.
    pub(super) fn tidy(self, memory: &mut Memory, last: i64) {
        let is_over = |joined: &Joined| {
            let Joined { last: raised, open, held } = joined;
            open.is_none() && held.is_none() && raised.saturating_add(self.interval) <= last
        };
        if memory.joined.as_deref().is_some_and(is_over) {
            memory.joined = None;
        }
    }

    /// When the time is over for which `joined` holds something: not before what it holds, whose interval can have been a
    /// longer one.
    fn ends(self, joined: &Joined) -> Option<i64> {
        joined.held.as_ref().map(|held| joined.last.saturating_add(self.interval).max(held.until))
    }

    fn release(memory: &mut Memory, joined: &mut Joined, (time, reason): (i64, Reason), out: &mut Vec<Told>) {
        let Some(held) = joined.held.take() else { return };
        let Held { since, until, periods, rows, last_rows, value, is_open, .. } = held;
        // Rules that don't count rows have none here.
        let of = |raised| {
            let rows = (rows > 0).then_some(rows);
            Change { raised, time, since, until, rows, reason }
        };
        let raised = told(memory, of(true), value, periods);
        joined.last = raised.change.time;
        out.push(raised);
        if is_open {
            joined.open = Some(Open { since, periods, rows: rows - last_rows });
        } else {
            out.push(told(memory, of(false), value, periods));
        }
    }

    /// The events with which everything ends that went out, and what is held goes out: the rule forgets `memory` for
    /// this `reason`, at `time`. What is open is about rows up to `last`.
    pub(super) fn forget(self, memory: &mut Memory, last: i64, (time, reason): (i64, Reason), out: &mut Vec<Told>) {
        if let Some(mut joined) = memory.joined.take() {
            if let Some(ends) = self.ends(&joined) {
                // A change is about no row, and nobody waits for the interval any more.
                let when = if reason == Reason::Change { (time, reason) } else { (ends, Reason::Delay) };
                Self::release(memory, &mut joined, when, out);
            }
            memory.joined = Some(joined);
        }
        let open = match memory.joined.as_deref() {
            Some(joined) => joined.open,
            None => memory.raised.then(|| Open { since: memory.since.unwrap_or(last), periods: 1, rows: 0 }),
        };
        if let Some(Open { since, periods, rows }) = open {
            let rows = (memory.rows > 0).then_some(memory.rows + rows);
            // The rows that it was about can be gone from the table, so that only older ones are left.
            let until = since.max(last).saturating_add(1);
            let change = Change { raised: false, time, since, until, rows, reason };
            out.push(told(memory, change, None, periods));
        }
        *memory = Memory { newest_event: memory.newest_event, ..Memory::default() };
    }
}

/// The event about `change`, later than every one before it.
fn told(memory: &mut Memory, mut change: Change, value: Option<f64>, periods: i64) -> Told {
    if let Some(newest) = memory.newest_event {
        change.time = change.time.max(newest.saturating_add(1));
    }
    // Nothing goes out between an event `raised` and its end.
    let raised_at = memory.newest_event.filter(|_| !change.raised).unwrap_or(change.time);
    memory.newest_event = Some(change.time);
    Told { change, value, periods, raised_at }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    fn change(raised: bool, time: i64, since: i64) -> Change {
        Change { raised, time, since, until: time + 1, rows: Some(1), reason: Reason::Rows }
    }

    fn line(told: &Told) -> String {
        let Told { change, periods, .. } = told;
        let state = if change.raised { "raised" } else { "cleared" };
        format!("{} {state} {} x{periods}", change.time, change.since)
    }

    /// The events for incidents, each from its first time to its second, and what is held in the end.
    fn events(interval: i64, incidents: &[(i64, i64)], until: i64) -> Vec<String> {
        let (telling, mut memory, mut out) = (Telling { interval }, Memory::default(), vec![]);
        for (from, to) in incidents {
            memory.raised = true;
            telling.tell(&mut memory, change(true, *from, *from), None, 0, &mut out);
            if *to < until {
                memory.raised = false;
                telling.tell(&mut memory, change(false, *to, *from), None, 0, &mut out);
            }
        }
        if telling.due(&memory).is_some_and(|(due, _)| due <= until) {
            telling.over(&mut memory, &mut out);
        }
        out.iter().map(line).collect()
    }

    #[test]
    fn incidents_within_the_interval_are_one_event() {
        let incidents = [(1, 3), (5, 6), (8, 9), (30, 40)];
        let without = ["1 raised 1 x1", "3 cleared 1 x1", "5 raised 5 x1", "6 cleared 5 x1"];
        assert_eq!(events(0, &incidents[..2], 100), without);
        // The two in the middle go out when the time is over, and the last one waits for that event's time.
        let joined = ["1 raised 1 x1", "3 cleared 1 x1", "21 raised 5 x2", "22 cleared 5 x2"];
        assert_eq!(events(20, &incidents[..3], 100), joined);
        assert_eq!(events(20, &incidents, 35), joined);
        // One that is still open then isn't cleared before it ends, and its two events belong together.
        assert_eq!(events(20, &[(1, 3), (5, 6), (8, 60)], 100)[2..], ["21 raised 5 x2", "60 cleared 5 x2"]);
        // One that ends before anybody heard of it.
        assert_eq!(events(20, &[(1, 3), (5, 6)], 20).len(), 2);
    }

    /// The state can know an older row by then: the one that it is about was corrected.
    #[test]
    fn what_is_forgotten_does_not_end_before_it_began() {
        let (telling, mut out) = (Telling { interval: 0 }, vec![]);
        for last in [5, 20] {
            let mut memory = Memory { raised: true, since: Some(10), ..Memory::default() };
            telling.forget(&mut memory, last, (30, Reason::Rows), &mut out);
        }
        assert_eq!(out.iter().map(|told| told.change.until).collect::<Vec<_>>(), [11, 21]);
    }

    #[test]
    fn an_event_that_is_held_keeps_its_value() {
        let (telling, mut memory, mut out) = (Telling { interval: 20 }, Memory::default(), vec![]);
        for (raised, time, value) in [(true, 1, 1.0), (false, 2, 2.0), (true, 3, 3.0)] {
            telling.tell(&mut memory, change(raised, time, time), Some(value), 0, &mut out);
        }
        telling.over(&mut memory, &mut out);
        let values: Vec<_> = out.iter().map(|told| told.value).collect();
        assert_eq!(values, [Some(1.0), Some(2.0), Some(3.0)]);
    }

    /// Whatever is joined, the incidents that the events stand for and those that are still held are all that the
    /// rule has found. And none ends without an event `cleared` if there was one `raised`.
    #[test]
    fn nothing_is_dropped() {
        let (mut joined_some, mut forgot_some) = (0, 0);
        for seed in 0..5_000 {
            let mut rng = StdRng::seed_from_u64(seed);
            let telling = Telling { interval: rng.random_range(0..40) };
            let (mut memory, mut out, mut found, mut time) = (Memory::default(), vec![], 0, 0);
            for _ in 0..rng.random_range(1..40) {
                time += rng.random_range(0..12);
                if telling.due(&memory).is_some_and(|(due, _)| due <= time) && rng.random_bool(0.5) {
                    telling.over(&mut memory, &mut out);
                }
                // In a group, rows aren't always in the order of their times.
                let at = time - if rng.random_bool(0.2) { rng.random_range(0..10) } else { 0 };
                memory.raised = !memory.raised;
                let since = if memory.raised { at } else { memory.since.unwrap() };
                memory.since = Some(since);
                found += i64::from(memory.raised);
                let next = change(memory.raised, at, since);
                telling.tell(&mut memory, next, None, 0, &mut out);
                // Of every event `raised`, the next one is the end.
                let open = out.last().is_some_and(|told| told.change.raised);
                assert_eq!(open, memory.joined.as_ref().map_or(memory.raised, |j| j.open.is_some()), "{seed}");
                // Nobody waits for the end of an incident that is over.
                assert!(memory.raised || !open, "{seed}");
            }
            if rng.random_bool(0.3) {
                forgot_some += usize::from(memory.raised);
                telling.forget(&mut memory, time, (time, Reason::Forgotten), &mut out);
                assert_eq!(out.last().map_or(0, |told| i64::from(told.change.raised)), 0, "{seed}");
            }
            let told: i64 = out.iter().filter(|told| told.change.raised).map(|told| told.periods).sum();
            let held = memory.joined.as_ref().and_then(|joined| joined.held).map_or(0, |held| held.periods);
            assert_eq!(told + held, found, "{seed}");
            joined_some += usize::from(out.iter().any(|told| told.periods > 1));
            for pair in out.windows(2) {
                let [a, b] = [&pair[0], &pair[1]];
                assert!(a.change.time < b.change.time, "{seed}: {} {}", line(a), line(b));
                assert_ne!(a.change.raised, b.change.raised, "{seed}");
                assert!(!a.change.raised || (a.change.since, a.periods) == (b.change.since, b.periods), "{seed}");
            }
            // At most one in the time.
            let raised: Vec<_> = out.iter().filter(|told| told.change.raised).map(|told| told.change.time).collect();
            assert!(raised.windows(2).all(|pair| pair[1] - pair[0] >= telling.interval), "{seed}: {raised:?}");
        }
        assert!(joined_some > 1_000 && forgot_some > 100, "{joined_some} {forgot_some}");
    }
}
