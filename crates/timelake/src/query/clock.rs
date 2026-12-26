//! Time buckets on the clock of a time zone (spec 48): days that start at 6:00 in Chicago, their weeks and months, and
//! the shifts in them.
//!
//! The buckets' edges are times that the clock shows. An edge is the instant when the clock shows its time. If a change
//! of the clock skips that time, the offset from before the change counts, so 2:30 is the instant that reads 3:30. If the
//! clock shows it twice, a bucket of days or more starts at the first of them, and a narrower one at both: so a day is one
//! bucket, and an hour is an hour long.
//!
//! The rules of the time zones are those of the IANA database in `jiff-tzdb`, compiled in, so an answer doesn't depend on
//! the machine.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{LazyLock, PoisonError, RwLock};
use std::time::Duration;

use datafusion::common::ScalarValue;
use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::{AmbiguousOffset, Offset, TimeZone};

use super::time::{self, DAY_MICROS, SECOND_MICROS};

const MINUTE_MICROS: i64 = 60 * SECOND_MICROS;
/// Monday, 3 January 2000, in days since the epoch: where weeks start, as in `DuckDB`.
const MONDAY: i64 = 10_959;
/// January 2000, in months since the year 0.
const JANUARY: i64 = 2000 * 12;

/// Longer than any change of a clock: Samoa left out a day in 2011.
const LONGEST_CHANGE: i64 = 2 * DAY_MICROS;
/// How many starts of buckets are looked at to see whether they fit a rollup: 270 years of days.
const MAX_EDGES: usize = 100_000;

/// How the clock of a day is divided, or how many days or months make a bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Step {
    /// A part of a day, in microseconds: it divides 24 hours.
    Part(i64),
    Days(i64),
    Months(i64),
}

/// The width of buckets on a clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Width(Step);

impl fmt::Display for Width {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Step::Part(micros) => write!(f, "{:?}", Duration::from_micros(micros.unsigned_abs())),
            Step::Days(n) => write!(f, "{n} days"),
            Step::Months(n) => write!(f, "{n} months"),
        }
    }
}

impl Width {
    /// The width that an interval gives, or why it can't be one.
    pub(super) fn of(interval: &ScalarValue) -> Result<Self, String> {
        let (months, rest) = match interval {
            ScalarValue::IntervalMonthDayNano(Some(i)) if i.months != 0 => {
                (i64::from(i.months), (i.days != 0 || i.nanoseconds != 0).then_some(0))
            }
            other => (0, time::interval_micros(other)),
        };
        let step = match (months, rest) {
            (1.., None) => Step::Months(months),
            (0, Some(micros)) if micros > 0 && micros % DAY_MICROS == 0 => Step::Days(micros / DAY_MICROS),
            (0, Some(micros)) if micros > 0 && DAY_MICROS % micros == 0 && whole_micros(interval) => Step::Part(micros),
            _ => {
                return Err(format!(
                    "with a time zone, the width is a number of months, a number of days, or a part of a day that divides \
                     24 hours, not {interval}"
                ));
            }
        };
        Ok(Self(step))
    }

    /// One day.
    pub(super) const DAY: Self = Self(Step::Days(1));

    /// A width whose buckets have a start wherever those of either width have one.
    pub(super) fn common(self, other: Self) -> Self {
        Self(match (self.0, other.0) {
            (Step::Part(a), Step::Part(b)) => Step::Part(gcd(a, b)),
            (part @ Step::Part(_), _) | (_, part @ Step::Part(_)) => part,
            (Step::Days(a), Step::Days(b)) => Step::Days(gcd(a, b)),
            (Step::Months(a), Step::Months(b)) => Step::Months(gcd(a, b)),
            _ => Step::Days(1),
        })
    }
}

pub(super) fn gcd(a: i64, b: i64) -> i64 {
    if b == 0 { a } else { gcd(b, a % b) }
}

/// Whether an interval has no fractions of a microsecond.
fn whole_micros(interval: &ScalarValue) -> bool {
    !matches!(interval, ScalarValue::IntervalMonthDayNano(Some(i)) if i.nanoseconds % 1000 != 0)
}

/// When a day starts, in minutes after midnight on the clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(super) struct DayStart(i64);

impl DayStart {
    pub(super) fn of_minutes(minutes: i64) -> Result<Self, String> {
        if (0..DAY_MICROS / MINUTE_MICROS).contains(&minutes) {
            Ok(Self(minutes))
        } else {
            Err(format!("a day starts 0 to 1439 minutes after midnight, not {minutes}"))
        }
    }

    pub(super) fn of_micros(micros: i64) -> Result<Self, String> {
        if micros % MINUTE_MICROS != 0 {
            return Err("a day starts at a whole minute".into());
        }
        Self::of_minutes(micros / MINUTE_MICROS)
    }

    pub(super) fn minutes(self) -> i64 {
        self.0
    }

    fn micros(self) -> i64 {
        self.0 * MINUTE_MICROS
    }
}

/// A time zone of the IANA database.
#[derive(Clone, Debug)]
pub(super) struct Zone {
    name: &'static str,
    rules: TimeZone,
}

impl PartialEq for Zone {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for Zone {}

impl Hash for Zone {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl fmt::Display for Zone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name)
    }
}

/// The zones that were asked for so far: reading the rules of one takes some microseconds.
static ZONES: LazyLock<RwLock<HashMap<&'static str, TimeZone>>> = LazyLock::new(RwLock::default);

impl Zone {
    /// The zone called `name`, in upper or lower case. `None` if there is none.
    pub(super) fn named(name: &str) -> Option<Self> {
        let (name, rules) = jiff_tzdb::get(name)?;
        if let Some(rules) = ZONES.read().unwrap_or_else(PoisonError::into_inner).get(name) {
            return Some(Self { name, rules: rules.clone() });
        }
        let rules = TimeZone::tzif(name, rules).ok()?;
        ZONES.write().unwrap_or_else(PoisonError::into_inner).insert(name, rules.clone());
        Some(Self { name, rules })
    }

    /// How far the clock is ahead of UTC at `t`, in microseconds.
    fn offset(&self, t: i64) -> Option<i64> {
        Some(micros(self.rules.to_offset(Timestamp::from_microsecond(t).ok()?)))
    }

    /// The instant when the clock shows `clock`: the first of two, and a skipped one by the offset from before the change.
    fn instant(&self, clock: i64) -> Option<i64> {
        let shown = Offset::UTC.to_datetime(Timestamp::from_microsecond(clock).ok()?);
        let offset = match self.rules.to_ambiguous_timestamp(shown).offset() {
            AmbiguousOffset::Unambiguous { offset } => offset,
            AmbiguousOffset::Gap { before, .. } | AmbiguousOffset::Fold { before, .. } => before,
        };
        clock.checked_sub(micros(offset))
    }

    /// The time around `t` in which the clock doesn't change.
    fn period(&self, t: i64) -> Option<Period> {
        let offset = self.offset(t)?;
        let begin = self.rules.preceding(Timestamp::from_microsecond(t.checked_add(1)?).ok()?).next();
        let begin = begin.and_then(|change| {
            let at = change.timestamp().as_microsecond();
            Some(Change { at, before: self.offset(at.checked_sub(1)?)? })
        });
        let end = self.rules.following(Timestamp::from_microsecond(t).ok()?).next();
        Some(Period { offset, begin, end: end.map(|change| change.timestamp().as_microsecond()) })
    }
}

fn micros(offset: Offset) -> i64 {
    i64::from(offset.seconds()) * SECOND_MICROS
}

/// A time in which a clock doesn't change.
#[derive(Clone, Copy, Debug)]
struct Period {
    offset: i64,
    begin: Option<Change>,
    /// The next change.
    end: Option<i64>,
}

/// A change of a clock.
#[derive(Clone, Copy, Debug)]
struct Change {
    at: i64,
    /// The offset until then.
    before: i64,
}

/// Buckets on the clock of a zone.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct ClockBuckets {
    pub(super) zone: Zone,
    pub(super) width: Width,
    pub(super) day_start: DayStart,
}

impl ClockBuckets {
    /// The number of the bucket in which the clock shows `clock`, if it runs through without a change.
    fn number(&self, clock: i64) -> Option<i64> {
        let clock = clock.checked_sub(self.day_start.micros())?;
        Some(match self.width.0 {
            Step::Part(micros) => clock.div_euclid(micros),
            Step::Days(days) => (clock.div_euclid(DAY_MICROS) - MONDAY).div_euclid(days),
            Step::Months(months) => {
                let day = Offset::UTC.to_datetime(Timestamp::from_microsecond(clock).ok()?).date();
                let month = i64::from(day.year()) * 12 + i64::from(day.month()) - 1;
                (month - JANUARY).div_euclid(months)
            }
        })
    }

    /// What the clock shows when bucket `number` starts.
    fn shown(&self, number: i64) -> Option<i64> {
        let midnight = match self.width.0 {
            Step::Part(micros) => number.checked_mul(micros)?,
            Step::Days(days) => number.checked_mul(days)?.checked_add(MONDAY)?.checked_mul(DAY_MICROS)?,
            Step::Months(months) => {
                let month = number.checked_mul(months)?.checked_add(JANUARY)?;
                let year = i16::try_from(month.div_euclid(12)).ok()?;
                let first = Date::new(year, i8::try_from(month.rem_euclid(12) + 1).ok()?, 1).ok()?;
                Offset::UTC.to_timestamp(first.at(0, 0, 0, 0)).ok()?.as_microsecond()
            }
        };
        midnight.checked_add(self.day_start.micros())
    }

    /// The bucket of days or months that `t` is in.
    fn days(&self, t: i64) -> Option<Range<i64>> {
        let starts = |number: i64| self.zone.instant(self.shown(number)?);
        let mut number = self.number(t.checked_add(self.zone.offset(t)?)?)?;
        // Near a change the clock can show the time of the bucket before, or of the one after.
        let mut start = starts(number)?;
        while start > t {
            number -= 1;
            start = starts(number)?;
        }
        let mut end = starts(number + 1)?;
        while end <= t {
            number += 1;
            (start, end) = (end, starts(number + 1)?);
        }
        Some(start..end)
    }

    /// The bucket that `t` is in, from its start to the next one's; `None` outside the years -9999 to 9999.
    pub(super) fn bucket(&self, t: i64) -> Option<Range<i64>> {
        match self.width.0 {
            Step::Part(_) => Some(self.last_edge(t)?..self.next_edge(t)?),
            Step::Days(_) | Step::Months(_) => self.days(t),
        }
    }

    /// The last start of a part of a day until `t`.
    fn last_edge(&self, t: i64) -> Option<i64> {
        let edge = |clock: i64| self.shown(self.number(clock)?);
        let mut t = t;
        loop {
            let period = self.zone.period(t)?;
            let shown = edge(t + period.offset)? - period.offset;
            let Some(change) = period.begin else { return Some(shown) };
            // Edges that this change skipped come after it.
            let resumed = change.at + period.offset;
            let skipped = edge((resumed - 1).min(t + change.before))?;
            let skipped = (skipped >= change.at + change.before).then_some(skipped - change.before);
            if let Some(last) = skipped.max((shown >= change.at).then_some(shown)) {
                return Some(last);
            }
            t = change.at - 1;
        }
    }

    /// The first start of a part of a day after `t`.
    fn next_edge(&self, t: i64) -> Option<i64> {
        let next = |clock: i64| self.shown(self.number(clock)? + 1);
        let mut t = t;
        loop {
            let period = self.zone.period(t)?;
            let shown = next(t + period.offset)? - period.offset;
            let skipped = period.begin.and_then(|change| {
                let edge = next(t + change.before)?;
                (edge < change.at + period.offset).then_some(edge - change.before)
            });
            let first = skipped.map_or(shown, |skipped| skipped.min(shown));
            match period.end {
                Some(end) if first >= end => {
                    if self.last_edge(end)? == end {
                        return Some(end);
                    }
                    t = end;
                }
                _ => return Some(first),
            }
        }
    }

    /// The date of the day that starts at `start`, in days since the epoch.
    pub(super) fn date(&self, start: i64) -> Option<i32> {
        let shown = start.checked_add(self.zone.offset(start)?)?.checked_sub(self.day_start.micros())?;
        i32::try_from(shown.div_euclid(DAY_MICROS)).ok()
    }

    /// Whether every start of a bucket in `within` is a multiple of `step`, so that no bucket of that width, aligned to the
    /// epoch, has times of two of these. It may say no if the clock changes in the last bucket, or where it would take
    /// long to tell.
    pub(super) fn fit(&self, step: i64, within: &Range<i64>) -> bool {
        match self.width.0 {
            Step::Part(part) if part % step != 0 => false,
            // An edge is some days, or parts of one, after a start of a day by an offset of the time. So the offsets tell.
            // Weeks and months are looked at one by one, since a change can come and go between two of their starts.
            Step::Part(_) | Step::Days(1) if DAY_MICROS % step == 0 => self
                .offsets(within)
                .is_some_and(|offsets| offsets.iter().all(|offset| (self.day_start.micros() - offset) % step == 0)),
            _ => self.edges_fit(step, within),
        }
    }

    /// Every offset by which the clock starts a bucket in `within`.
    fn offsets(&self, within: &Range<i64>) -> Option<BTreeSet<i64>> {
        let first = self.zone.period(within.start)?;
        let mut offsets = BTreeSet::from([first.offset]);
        // A start that a change skipped comes after it.
        offsets.extend(first.begin.filter(|change| change.at > within.start - LONGEST_CHANGE).map(|c| c.before));
        let mut end = first.end;
        while let Some(at) = end.filter(|&at| at < within.end) {
            let period = self.zone.period(at)?;
            offsets.insert(period.offset);
            end = period.end;
        }
        Some(offsets)
    }

    /// [`Self::fit`], by looking at each start.
    fn edges_fit(&self, step: i64, within: &Range<i64>) -> bool {
        let mut t = within.start;
        for _ in 0..MAX_EDGES {
            let Some(bucket) = self.bucket(t) else { return false };
            if bucket.start > within.start && bucket.start % step != 0 {
                return false;
            }
            t = bucket.end;
            if t >= within.end {
                return true;
            }
        }
        false
    }

    /// The starts of the buckets from the one that `from` is in to the last one before `to`, but no more than `max` + 1.
    /// `None` outside the years -9999 to 9999.
    pub(super) fn starts(&self, from: i64, to: i64, max: usize) -> Option<Vec<i64>> {
        let mut starts = vec![];
        let mut t = from;
        while t < to && starts.len() <= max {
            let bucket = self.bucket(t)?;
            starts.push(bucket.start);
            t = bucket.end;
        }
        Some(starts)
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    const HOUR: i64 = 3600 * SECOND_MICROS;

    fn at(t: &str) -> i64 {
        t.parse::<Timestamp>().unwrap().as_microsecond()
    }

    fn text(t: i64) -> String {
        Timestamp::from_microsecond(t).unwrap().to_string()
    }

    fn buckets(zone: &str, step: Step, minutes: i64) -> ClockBuckets {
        let day_start = DayStart::of_minutes(minutes).unwrap();
        ClockBuckets { zone: Zone::named(zone).unwrap(), width: Width(step), day_start }
    }

    fn starts(b: &ClockBuckets, from: &str, to: &str) -> Vec<String> {
        b.starts(at(from), at(to), 1000).unwrap().into_iter().map(text).collect()
    }

    #[test]
    fn a_day_has_23_or_25_hours_when_the_clock_changes() {
        let days = buckets("America/Chicago", Step::Days(1), 360);
        assert_eq!(
            starts(&days, "2026-03-07T15:00:00Z", "2026-03-10T00:00:00Z"),
            ["2026-03-07T12:00:00Z", "2026-03-08T11:00:00Z", "2026-03-09T11:00:00Z"]
        );
        assert_eq!(
            starts(&days, "2026-10-31T15:00:00Z", "2026-11-03T00:00:00Z"),
            ["2026-10-31T11:00:00Z", "2026-11-01T12:00:00Z", "2026-11-02T12:00:00Z"]
        );
    }

    #[test]
    fn a_start_that_is_skipped_or_comes_twice() {
        // 2:30 doesn't exist on 8 March: the day starts when the clock shows 3:30.
        let days = buckets("America/Chicago", Step::Days(1), 150);
        assert_eq!(starts(&days, "2026-03-08T08:30:00Z", "2026-03-08T09:00:00Z"), ["2026-03-08T08:30:00Z"]);
        assert_eq!(starts(&days, "2026-03-08T08:29:59Z", "2026-03-08T08:30:00Z"), ["2026-03-07T08:30:00Z"]);
        // 1:30 comes twice on 1 November: the day starts at the first, and the second is in it.
        let days = buckets("America/Chicago", Step::Days(1), 90);
        assert_eq!(
            starts(&days, "2026-11-01T07:10:00Z", "2026-11-02T08:00:00Z"),
            ["2026-11-01T06:30:00Z", "2026-11-02T07:30:00Z"]
        );
    }

    #[test]
    fn parts_of_a_day_follow_the_clock() {
        // An hour stays an hour, also the one that comes twice.
        let hours = buckets("America/Chicago", Step::Part(HOUR), 0);
        let starts_of = |b: &ClockBuckets, from, to| b.starts(at(from), at(to), 100).unwrap();
        let day = starts_of(&hours, "2026-11-01T05:00:00Z", "2026-11-02T06:00:00Z");
        assert_eq!(day.len(), 25);
        assert!(day.windows(2).all(|pair| pair[1] - pair[0] == HOUR));
        // Shifts of 8 hours from 6:00: the night of a change has 9 or 7.
        let shifts = buckets("America/Chicago", Step::Part(8 * HOUR), 360);
        let lengths = |from, to| -> Vec<i64> {
            starts_of(&shifts, from, to).windows(2).map(|pair| (pair[1] - pair[0]) / HOUR).collect()
        };
        assert_eq!(lengths("2026-10-31T11:00:00Z", "2026-11-01T21:00:00Z"), [8, 8, 9, 8]);
        assert_eq!(lengths("2026-03-07T12:00:00Z", "2026-03-08T20:00:00Z"), [8, 8, 7, 8]);
    }

    #[test]
    fn weeks_start_on_mondays_and_months_on_the_first() {
        let weeks = buckets("Europe/Berlin", Step::Days(7), 360);
        assert_eq!(
            starts(&weeks, "2026-03-25T00:00:00Z", "2026-04-01T00:00:00Z"),
            ["2026-03-23T05:00:00Z", "2026-03-30T04:00:00Z"]
        );
        let quarters = buckets("Europe/Berlin", Step::Months(3), 0);
        assert_eq!(
            starts(&quarters, "2026-03-31T21:59:59Z", "2026-07-01T00:00:00Z"),
            ["2025-12-31T23:00:00Z", "2026-03-31T22:00:00Z", "2026-06-30T22:00:00Z"]
        );
    }

    /// The rules of 2026: release 2026b of the database moved British Columbia to UTC-7 for good, and 2026c Alberta to
    /// UTC-6. If this fails, the database is older than that.
    #[test]
    fn the_rules_of_time_zones_are_those_of_2026() {
        for (zone, offset) in [("America/Vancouver", -7), ("America/Edmonton", -6)] {
            let zone = Zone::named(zone).unwrap();
            for time in ["2027-01-15T12:00:00Z", "2027-07-15T12:00:00Z"] {
                assert_eq!(zone.offset(at(time)), Some(offset * HOUR), "{zone} {time}");
            }
        }
        assert!(jiff_tzdb::VERSION >= "2026f", "{}", jiff_tzdb::VERSION);
    }

    /// Every bucket holds the times it is asked for, follows the one before it, and starts when the clock shows an edge.
    /// The check for a rollup agrees with a look at every start.
    #[test]
    fn buckets_follow_each_other_in_every_zone() {
        let mut rng = StdRng::seed_from_u64(596);
        let steps = [
            Step::Part(HOUR / 4),
            Step::Part(HOUR),
            Step::Part(8 * HOUR),
            Step::Days(1),
            Step::Days(7),
            Step::Months(1),
        ];
        let rollups = [HOUR / 60, HOUR / 4, HOUR / 2, HOUR, 6 * HOUR, 7 * HOUR, 24 * HOUR, 48 * HOUR];
        for name in jiff_tzdb::available() {
            for step in steps {
                let minutes = if rng.random_bool(0.5) { rng.random_range(0..240) } else { rng.random_range(0..1440) };
                let b = buckets(name, step, minutes);
                let from = at("1990-01-01T00:00:00Z") + rng.random_range(0..50 * 365) * 24 * HOUR;
                // Many short buckets: only the days around a change of the clock, if there is one.
                let (from, days) = match (step, b.zone.period(from).unwrap().end) {
                    (Step::Part(..=HOUR), end) => {
                        (end.map_or(from, |end| end - end.rem_euclid(24 * HOUR) - 24 * HOUR), 4)
                    }
                    _ => (from, 90),
                };
                let to = from + days * 24 * HOUR;
                let mut t = from;
                let mut edges = vec![];
                while t < to {
                    let bucket = b.bucket(t).unwrap();
                    assert!(bucket.contains(&t), "{b:?} {}", text(t));
                    let inside = rng.random_range(bucket.clone());
                    assert_eq!(b.bucket(inside), Some(bucket.clone()), "{b:?} {}", text(inside));
                    assert_eq!(b.bucket(bucket.end - 1), Some(bucket.clone()), "{b:?} {}", text(t));
                    assert!(shows_an_edge(&b, bucket.start), "{b:?} {}", text(bucket.start));
                    if let Step::Part(_) = step {
                        // Nor does the clock show another edge until the next one starts.
                        let quarter = inside - inside.rem_euclid(HOUR / 4);
                        let within = quarter > bucket.start && shows_an_edge(&b, quarter);
                        assert!(!within, "{b:?} {}", text(quarter));
                    }
                    edges.extend((bucket.start > from).then_some(bucket.start));
                    t = bucket.end;
                }
                for rollup in rollups {
                    let all = edges.iter().all(|edge| edge % rollup == 0);
                    let fit = b.fit(rollup, &(from..to));
                    // It may say no to a rollup that is narrower than the buckets by no whole number.
                    let strict = matches!(step, Step::Part(part) if part % rollup != 0) || edges.is_empty();
                    assert!(
                        if fit { all } else { !all || strict || near_change(&b, from) || near_change(&b, to) },
                        "{b:?} {rollup} {}",
                        text(from)
                    );
                }
            }
        }
    }

    /// Whether the clock shows an edge at `t`, by its date and time of day; or would show one if it hadn't changed since.
    fn shows_an_edge(b: &ClockBuckets, t: i64) -> bool {
        let is_edge = |offset: i64| {
            let shown = Timestamp::from_microsecond(t + offset - b.day_start.micros()).unwrap();
            let shown = Offset::UTC.to_datetime(shown);
            let time = shown.time().duration_since(jiff::civil::Time::midnight()).as_micros();
            match b.width.0 {
                Step::Part(part) => time % i128::from(part) == 0,
                Step::Days(1) => time == 0,
                Step::Days(_) => time == 0 && shown.weekday() == jiff::civil::Weekday::Monday,
                Step::Months(_) => time == 0 && shown.day() == 1,
            }
        };
        let period = b.zone.period(t).unwrap();
        // A time that a change skipped comes at most as long after the change as that skipped.
        let skipped = period.begin.filter(|change| t - change.at < period.offset - change.before);
        is_edge(period.offset) || skipped.is_some_and(|change| is_edge(change.before))
    }

    /// Whether the clock changed in the days before `t`. The check then looks at an offset that no start has: that from
    /// before the change at its beginning, or from after it at its end.
    fn near_change(b: &ClockBuckets, t: i64) -> bool {
        b.zone.period(t).unwrap().begin.is_some_and(|change| change.at > t - LONGEST_CHANGE)
    }
}
