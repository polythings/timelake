//! Rules that count rows or wait for them: `too_often` and `expected`.
//!
//! The times of the rows decide what came first and what came in time. What no row can show is that
//! nothing more came, so the clock tells that (spec 36, D37): the time [`Waits::due`] has to be over, and
//! rows that are on their way get some more to arrive. The change has the time `due`, so it is the same
//! whenever somebody notices. A row that shows it first makes the same change.

use super::check::{Change, Check, Memory, Reason};

/// What such a rule remembers besides. Times are in µs.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Waits {
    /// Until when the expected row may come, or until when rows come too often if no more do.
    pub due: Option<i64>,
    /// When the clock said that `due` begins, so that rows sent long after their time still get theirs.
    pub arrived: i64,
    /// The times of rows, in ascending order: the newest ones that were counted or, with `hashes`, all that
    /// are remembered.
    pub times: Vec<i64>,
    /// Of a rule with `late_rows: count`: what tells the row at each of `times` from others.
    pub hashes: Vec<u64>,
    /// Besides, in the order of their times: the rows that came while the condition on another series wasn't true. They
    /// don't count, and neither do they if they are sent again once it is.
    pub ignored: Vec<(i64, u64)>,
    /// Rows up to this time don't count, since those that did are forgotten.
    pub border: Option<i64>,
    /// When the last incident of rows that came too often ended.
    pub ended: Option<i64>,
    /// The newest row that began a wait, while an earlier one is open.
    pub start: Option<i64>,
    /// The newest row that was expected, and the newest that ends a wait without it.
    pub answered: Option<i64>,
    pub aborted: Option<i64>,
}

impl Check {
    /// Whether every row matters to it, and not only the newest one.
    pub(super) fn counts_rows(self) -> bool {
        matches!(self, Self::TooOften { .. } | Self::Expected { .. })
    }

    /// The first time (µs) of which a row can matter to the wait that is over at `due`.
    pub(super) fn began(self, due: i64) -> i64 {
        match self {
            Self::TooOften { within, .. } | Self::Expected { within } => due.saturating_sub(within),
            _ => due,
        }
    }

    /// Goes on after rows of the series or group that the rule has missed. Rows that come too often do so whatever else
    /// came.
    pub(super) fn go_on_after_missed_rows(self, memory: &mut Memory) {
        if !matches!(self, Self::TooOften { .. }) {
            memory.forget_run();
        }
    }

    /// Until when the clock has to get for a change that no row has made, and when that wait began.
    pub(super) fn due(memory: &Memory) -> Option<(i64, i64)> {
        let waits = memory.waits.as_deref()?;
        Some((waits.due?, waits.arrived))
    }

    /// The change at the time that [`Check::due`] says.
    pub(super) fn over(self, memory: &mut Memory, changes: &mut Vec<Change>) {
        match self {
            Self::TooOften { .. } => Waits::no_more(memory, changes),
            Self::Expected { .. } => Waits::did_not_come(memory, changes),
            // The rule was of another kind when it began to wait.
            _ => memory.waits = None,
        }
    }
}

impl Waits {
    /// Counts a row at `time`. `count` of them are too many if they are `within` of each other.
    ///
    /// Each such run of rows says that they come too often from its last row until `within` after its first.
    /// Runs whose times touch are one incident.
    pub(super) fn count(
        memory: &mut Memory,
        time: i64,
        count: usize,
        within: i64,
        now: i64,
        changes: &mut Vec<Change>,
    ) {
        let waits = memory.waits.get_or_insert_default();
        let remembers = !waits.hashes.is_empty();
        let position = waits.times.partition_point(|other| *other <= time);
        if !remembers {
            waits.times.insert(position, time);
        }
        let times = std::mem::take(&mut waits.times);
        let position = times.partition_point(|other| *other <= time) - 1;
        let was_raised = memory.raised;
        let mut new_run = None;
        for first in (position + 1).saturating_sub(count)..=position {
            let Some(last) = times.get(first + count - 1).copied() else { break };
            let (first, until) = (times[first], times[first].saturating_add(within));
            if last > until || memory.waits.as_ref().is_some_and(|waits| waits.ended.is_some_and(|ended| last <= ended))
            {
                continue;
            }
            if memory.raised && memory.waits.as_ref().and_then(|waits| waits.due).is_some_and(|due| last > due) {
                Self::no_more(memory, changes);
            }
            let waits = memory.waits.get_or_insert_default();
            waits.due = waits.due.max(Some(until));
            waits.arrived = now;
            if !memory.raised {
                (memory.raised, memory.since) = (true, Some(first));
                new_run = Some(changes.len());
                let (rows, reason) = (None, Reason::Rows);
                let until = last.saturating_add(1);
                changes.push(Change { raised: true, time: last, since: first, until, rows, reason });
            }
        }
        let (since, waits) = (memory.since.unwrap_or(time), memory.waits.get_or_insert_default());
        let counts = |other: &&i64| (since..=waits.due.unwrap_or(since)).contains(*other);
        if let Some(run) = new_run {
            memory.rows = times.iter().filter(counts).count().try_into().unwrap_or(i64::MAX);
            changes[run].rows = Some(memory.rows);
        } else if was_raised && counts(&&time) {
            memory.rows += 1;
        }
        waits.times = times;
        if !remembers {
            let old = waits.times.len().saturating_sub(count);
            waits.times.drain(..old);
        }
    }

    /// Rows don't come too often any more.
    fn no_more(memory: &mut Memory, changes: &mut Vec<Change>) {
        let waits = memory.waits.get_or_insert_default();
        let Some(due) = waits.due.take() else { return };
        waits.ended = Some(due);
        // It was another kind of rule that began to wait, and it hasn't raised anything.
        if !std::mem::take(&mut memory.raised) {
            return;
        }
        let (since, rows) = (memory.since.take().unwrap_or(due), Some(std::mem::take(&mut memory.rows)));
        changes.push(Change { raised: false, time: due, since, until: due, rows, reason: Reason::Overdue });
    }

    /// Looks at a row at `time` that is one or more of these: one that begins a wait, the one that is expected
    /// `within` after that, and one that ends the wait without it.
    pub(super) fn answer(
        memory: &mut Memory,
        time: i64,
        [start, expect, abort]: [bool; 3],
        within: i64,
        now: i64,
        changes: &mut Vec<Change>,
    ) {
        // One that is waited for since `since`, as long as nothing was raised.
        let awaited = |memory: &Memory| {
            let due = memory.waits.as_ref()?.due?;
            memory.since.filter(|since| time >= *since && !memory.raised).map(|_| due)
        };
        if expect {
            if let Some(due) = awaited(memory) {
                if time <= due {
                    memory.since = None;
                    memory.waits.get_or_insert_default().due = None;
                } else {
                    Self::did_not_come(memory, changes);
                }
            }
            if memory.raised && memory.since.is_none_or(|since| time >= since) {
                let (since, until) = (memory.since.take().unwrap_or(time), time.saturating_add(1));
                memory.raised = false;
                changes.push(Change { raised: false, time, since, until, rows: None, reason: Reason::Rows });
                // Another wait may have begun since.
                let next = memory.waits.get_or_insert_default().start.take();
                if let Some(next) = next.filter(|next| *next > time) {
                    Self::begin(memory, next, within, now, changes);
                }
            }
        }
        if abort && let Some(due) = awaited(memory) {
            if time <= due {
                Self::raise(memory, time, Reason::Aborted, changes);
            } else {
                Self::did_not_come(memory, changes);
            }
        }
        if start {
            // The one before it had no answer in time.
            if awaited(memory).is_some_and(|due| time > due) {
                Self::did_not_come(memory, changes);
            }
            if memory.raised {
                let waits = memory.waits.get_or_insert_default();
                waits.start = waits.start.max(Some(time));
            } else if memory.since.is_none_or(|since| time >= since) {
                Self::begin(memory, time, within, now, changes);
            }
        }
        // After that: a row doesn't answer itself.
        let waits = memory.waits.get_or_insert_default();
        waits.answered = waits.answered.max(expect.then_some(time));
        waits.aborted = waits.aborted.max(abort.then_some(time));
    }

    /// Waits for a row from `start` on, unless a later one has come before `start` did.
    fn begin(memory: &mut Memory, start: i64, within: i64, now: i64, changes: &mut Vec<Change>) {
        let waits = memory.waits.get_or_insert_default();
        (waits.due, memory.since) = (None, None);
        if waits.answered >= Some(start) {
            return;
        }
        let due = start.saturating_add(within);
        (waits.due, waits.arrived, memory.since) = (Some(due), now, Some(start));
        if let Some(aborted) = waits.aborted.filter(|aborted| (start..=due).contains(aborted)) {
            Self::raise(memory, aborted, Reason::Aborted, changes);
        }
    }

    /// Nothing came until the time for it was over.
    fn did_not_come(memory: &mut Memory, changes: &mut Vec<Change>) {
        if let Some(due) = memory.waits.as_ref().and_then(|waits| waits.due) {
            Self::raise(memory, due, Reason::Overdue, changes);
        }
    }

    fn raise(memory: &mut Memory, time: i64, reason: Reason, changes: &mut Vec<Change>) {
        memory.waits.get_or_insert_default().due = None;
        // It was another kind of rule that began to wait, and it has raised this.
        if std::mem::replace(&mut memory.raised, true) {
            return;
        }
        let until = if reason == Reason::Overdue { time } else { time.saturating_add(1) };
        let since = *memory.since.get_or_insert(time);
        changes.push(Change { raised: true, time, since, until, rows: None, reason });
    }
}

impl Waits {
    /// Whether the row at `time` with the `hash` is a new one: not if it is remembered, or not later than all that were
    /// forgotten. It is remembered from now on, and as one that doesn't count if it `is_ignored`. At most `most` of each
    /// are remembered. Also returns how many of those that count are forgotten for that.
    pub(super) fn see(&mut self, time: i64, hash: u64, is_ignored: bool, most: usize) -> (bool, usize) {
        let same =
            self.times.partition_point(|other| *other < time)..self.times.partition_point(|other| *other <= time);
        let Err(place) = self.ignored.binary_search(&(time, hash)) else { return (false, 0) };
        if self.border.is_some_and(|border| time <= border) || self.hashes[same.clone()].contains(&hash) {
            return (false, 0);
        }
        if is_ignored {
            self.ignored.insert(place, (time, hash));
            // They set no border: however long the condition isn't true, late rows from before that still count.
            self.ignored.drain(..self.ignored.len().saturating_sub(most));
            return (true, 0);
        }
        self.times.insert(same.end, time);
        self.hashes.insert(same.end, hash);
        let count = self.hashes.len();
        if count > most {
            self.forget_up_to(self.times[count - most - 1]);
        }
        // It can be the oldest one itself.
        (self.border.is_none_or(|border| time > border), count - self.hashes.len())
    }

    /// The times of the rows that count and are remembered since each may do so only once.
    pub(super) fn remembered(&self) -> &[i64] {
        &self.times[..self.hashes.len()]
    }

    /// Forgets rows up to the time `border`, if this remembers which ones it has seen. None of them counts any more.
    pub(super) fn forget_up_to(&mut self, border: i64) {
        if self.remembered().is_empty() {
            return;
        }
        let old = self.remembered().partition_point(|time| *time <= border);
        self.times.drain(..old);
        self.hashes.drain(..old);
        self.ignored.drain(..self.ignored.partition_point(|(time, _)| *time <= border));
        self.border = self.border.max(Some(border));
    }
}

impl Check {
    /// Drops what can't matter any more of a rule that will only see rows later than `last`.
    pub(super) fn tidy(self, memory: &mut Memory, last: i64) {
        // What is held has a time from before the rows that came meanwhile.
        if !memory.raised && memory.joined.is_none() {
            memory.newest_event = memory.newest_event.filter(|time| *time > last);
        }
        let Some(waits) = memory.waits.as_deref_mut() else { return };
        for time in [&mut waits.ended, &mut waits.answered, &mut waits.aborted] {
            *time = time.filter(|time| *time > last);
        }
        if let Self::TooOften { within, .. } = self {
            waits.times.retain(|time| time.saturating_add(within) > last);
        }
        waits.arrived = if waits.due.is_some() { waits.arrived } else { 0 };
        if *waits == Waits::default() {
            memory.waits = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::super::check::Seen;
    use super::*;

    /// The events, each as `+time since`, or `-time since` if something ended.
    fn lines(changes: &[Change]) -> Vec<String> {
        let line = |change: &Change| {
            let sign = if change.raised { '+' } else { '-' };
            let rows = change.rows.map_or(String::new(), |rows| format!(" x{rows}"));
            format!("{sign}{} {}{rows}", change.time, change.since)
        };
        changes.iter().map(line).collect()
    }

    fn too_often(count: u32, within: i64, times: &[i64]) -> Vec<String> {
        let (check, mut memory, mut changes) = (Check::TooOften { count, within }, Memory::default(), vec![]);
        for time in times {
            check.next(&mut memory, *time, Seen::Counted(true), 0, &mut changes);
        }
        if Check::due(&memory).is_some() {
            check.over(&mut memory, &mut changes);
        }
        lines(&changes)
    }

    #[test]
    fn rows_come_too_often_from_the_last_one_until_the_time_after_the_first() {
        assert_eq!(too_often(3, 10, &[0, 5, 11, 20]), [""; 0]);
        assert_eq!(too_often(3, 10, &[0, 5, 10]), ["+10 0 x3", "-10 0 x3"]);
        assert_eq!(too_often(3, 10, &[0, 1, 2, 9, 30]), ["+2 0 x3", "-11 0 x4"]);
        // More runs that overlap are the same incident, and one after that is another.
        assert_eq!(too_often(2, 10, &[0, 4, 8, 12, 40, 41]), ["+4 0 x2", "-18 0 x4", "+41 40 x2", "-50 40 x2"]);
        assert_eq!(too_often(2, 10, &[5, 5]), ["+5 5 x2", "-15 5 x2"]);
    }

    /// Each time is a row with these letters: `s` starts, `e` is expected, and `a` aborts. Until `until`, by the clock.
    fn expected(rows: &[(i64, &str)], until: i64) -> Vec<String> {
        let (check, mut memory, mut changes) = (Check::Expected { within: 10 }, Memory::default(), vec![]);
        for (time, what) in rows {
            let [start, expect, abort] = ['s', 'e', 'a'].map(|letter| what.contains(letter));
            check.next(&mut memory, *time, Seen::Answer { start, expect, abort }, 0, &mut changes);
        }
        if Check::due(&memory).is_some_and(|(due, _)| due <= until) {
            check.over(&mut memory, &mut changes);
        }
        lines(&changes)
    }

    #[test]
    fn a_row_that_is_expected_comes_or_does_not() {
        assert_eq!(expected(&[(0, "s"), (10, "e")], 99), [""; 0]);
        assert_eq!(expected(&[(0, "s")], 9), [""; 0]);
        assert_eq!(expected(&[(0, "s")], 10), ["+10 0"]);
        assert_eq!(expected(&[(0, "s"), (11, "e")], 99), ["+10 0", "-11 0"]);
        // The rows alone show it.
        assert_eq!(expected(&[(0, "s"), (11, "s")], 0), ["+10 0"]);
        assert_eq!(expected(&[(0, "s"), (3, "a")], 0), ["+3 0"]);
        assert_eq!(expected(&[(0, "s"), (3, "a"), (4, "e")], 0), ["+3 0", "-4 0"]);
        // An answer ends the wait, so nothing aborts it.
        assert_eq!(expected(&[(0, "s"), (3, "e"), (4, "a")], 99), [""; 0]);
        // One row for all: it answers the one before, and begins the next wait.
        assert_eq!(expected(&[(0, "s"), (8, "se")], 17), [""; 0]);
        assert_eq!(expected(&[(0, "s"), (8, "se")], 18), ["+18 8"]);
        // Another one that begins later moves the time, and one that nobody answered isn't forgotten.
        assert_eq!(expected(&[(0, "s"), (8, "s")], 17), [""; 0]);
        assert_eq!(expected(&[(0, "s"), (30, "s"), (31, "e"), (50, "s")], 60), ["+10 0", "-31 0", "+60 50"]);
    }

    #[test]
    fn rows_that_come_in_another_order_answer_the_same() {
        assert_eq!(expected(&[(5, "e"), (0, "s")], 99), [""; 0]);
        assert_eq!(expected(&[(5, "a"), (0, "s")], 0), ["+5 0"]);
        // It is older than the row that began the wait, or than the incident.
        assert_eq!(expected(&[(5, "s"), (3, "e")], 99), ["+15 5"]);
        assert_eq!(expected(&[(5, "s"), (30, "s"), (3, "e")], 0), ["+15 5"]);
        // Both came after the time was over, the later one first.
        assert_eq!(expected(&[(0, "s"), (40, "s"), (20, "e")], 50), ["+10 0", "-20 0", "+50 40"]);
    }

    #[test]
    fn each_row_is_seen_once_and_old_ones_not_at_all() {
        let mut waits = Waits::default();
        assert!(waits.see(5, 1, false, 3).0 && waits.see(5, 2, false, 3).0 && waits.see(4, 1, false, 3).0);
        assert!(!waits.see(5, 1, false, 3).0 && !waits.see(5, 2, false, 3).0 && !waits.see(4, 1, false, 3).0);
        // The oldest ones make place, and don't count again.
        assert!(waits.see(6, 1, false, 3).0);
        assert_eq!((&waits.times[..], &waits.hashes[..], waits.border), (&[5, 5, 6][..], &[1, 2, 1][..], Some(4)));
        assert!(!waits.see(4, 9, false, 3).0 && !waits.see(1, 9, false, 3).0);
        // Those with the time of the border go together.
        assert!(waits.see(7, 1, false, 3).0);
        assert_eq!((&waits.times[..], waits.border), (&[6, 7][..], Some(5)));
    }

    /// They are remembered besides those that count, and take no place from them.
    #[test]
    fn rows_that_are_ignored_are_seen_once_too() {
        let mut waits = Waits::default();
        assert!(waits.see(5, 1, true, 3).0 && waits.see(5, 2, false, 3).0 && waits.see(4, 1, true, 3).0);
        assert!(!waits.see(5, 1, false, 3).0 && !waits.see(5, 2, true, 3).0 && !waits.see(4, 1, false, 3).0);
        for time in 6..9 {
            assert_eq!(waits.see(time, 1, true, 3), (true, 0));
        }
        assert_eq!(
            (&waits.times[..], &waits.ignored[..], waits.border),
            (&[5][..], &[(6, 1), (7, 1), (8, 1)][..], None)
        );
        // A late one counts all the same.
        assert_eq!(waits.see(1, 1, false, 3), (true, 0));
        assert_eq!(waits.times, [1, 5]);
    }

    /// The time of what is held is that of the last event and the interval, and rows can be later than that.
    #[test]
    fn the_time_of_the_last_event_is_known_as_long_as_one_is_held() {
        let check = Check::TooOften { count: 2, within: 5 };
        for joined in [None, Some(Box::default())] {
            let expected = joined.is_some().then_some(7);
            let mut memory = Memory { newest_event: Some(7), joined, ..Memory::default() };
            check.tidy(&mut memory, 10);
            assert_eq!(memory.newest_event, expected);
        }
    }

    #[test]
    fn a_rule_that_does_not_remember_rows_has_none_to_forget() {
        let mut waits = Waits { times: vec![1, 2], ..Waits::default() };
        waits.forget_up_to(1);
        assert_eq!(waits, Waits { times: vec![1, 2], ..Waits::default() });
    }

    /// What waits must come to an end, and each event `raised` is followed by one `cleared`.
    #[test]
    fn a_wait_ends_also_if_the_rule_has_become_another_one() {
        let checks = [
            Check::TooOften { count: 2, within: 10 },
            Check::Expected { within: 10 },
            Check::Rate { max: 1.0, per: 1 },
        ];
        for (before, after) in checks[..2].iter().flat_map(|before| checks.map(|after| (*before, after))) {
            let (mut memory, mut changes) = (Memory::default(), vec![]);
            if matches!(before, Check::TooOften { .. }) {
                Waits::count(&mut memory, 1, 2, 10, 0, &mut changes);
                Waits::count(&mut memory, 2, 2, 10, 0, &mut changes);
            } else {
                Waits::answer(&mut memory, 1, [true, false, false], 10, 0, &mut changes);
            }
            assert!(Check::due(&memory).is_some());
            after.over(&mut memory, &mut changes);
            assert_eq!(Check::due(&memory), None, "{before:?} {after:?}");
            let raised: Vec<bool> = changes.iter().map(|change| change.raised).collect();
            assert!(raised.iter().enumerate().all(|(i, raised)| *raised == (i % 2 == 0)), "{before:?} {after:?}");
            assert_eq!(raised.last().copied().unwrap_or(false), memory.raised, "{before:?} {after:?}");
        }
    }

    /// What is dropped changes nothing: rows in order give the same events with it.
    #[test]
    fn tidying_up_changes_nothing() {
        let mut events = 0;
        for (seed, check) in (0..4_000).flat_map(|seed| {
            [Check::TooOften { count: 3, within: 10 }, Check::Expected { within: 10 }].map(|check| (seed, check))
        }) {
            let mut rng = StdRng::seed_from_u64(seed);
            let (mut kept, mut tidy) = (Memory::default(), Memory::default());
            let (mut all, mut some) = (vec![], vec![]);
            let mut time = 0;
            for _ in 0..30 {
                time += rng.random_range(1..9);
                let seen = match check {
                    Check::TooOften { .. } => Seen::Counted(true),
                    _ => {
                        Seen::Answer { start: rng.random(), expect: rng.random_bool(0.3), abort: rng.random_bool(0.1) }
                    }
                };
                let is_over = Check::due(&kept).is_some_and(|(due, _)| due < time) && rng.random();
                for (memory, changes) in [(&mut kept, &mut all), (&mut tidy, &mut some)] {
                    if is_over {
                        check.over(memory, changes);
                    }
                    check.next(memory, time, seen, 0, changes);
                }
                check.tidy(&mut tidy, time);
                assert_eq!(all, some, "{seed}");
                assert_eq!(Check::due(&kept).map(|due| due.0), Check::due(&tidy).map(|due| due.0), "{seed}");
            }
            events += all.len();
        }
        assert!(events > 10_000, "{events}");
    }
}
