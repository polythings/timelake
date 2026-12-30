//! How much a refresh reads (spec 27), to decide how long a step is, and where a limit ends it.

use std::ops::Range;

use crate::ranges::{Ranges, subtract};
use crate::table::{LiveEntry, Table};

/// About how many rows a table has up to a time, by the times and row counts of its data files: as if those of a file
/// were spread evenly over its time.
#[derive(Debug, Default)]
pub(super) struct RowsByTime {
    /// Times, sorted, each with the rows before it.
    before: Vec<(i64, f64)>,
}

impl RowsByTime {
    /// Of `raw`, whose live files are `files`. Those without a time or a count aren't counted.
    pub(super) fn of(raw: &Table, files: &[LiveEntry]) -> Self {
        let Some(id) = raw.time_field_id() else { return Self::default() };
        Self::new(files.iter().filter_map(|file| {
            let (first, last) = file.time_bounds(id);
            Some((first?..last?.saturating_add(1), file.data_file.record_count()))
        }))
    }

    pub(super) fn new(files: impl Iterator<Item = (Range<i64>, u64)>) -> Self {
        let mut changes: Vec<(i64, f64)> = vec![];
        for (times, rows) in files.filter(|(times, _)| times.start < times.end) {
            #[expect(clippy::cast_precision_loss, reason = "an estimate")]
            let rate = rows as f64 / times.end.abs_diff(times.start) as f64;
            changes.extend([(times.start, rate), (times.end, -rate)]);
        }
        changes.sort_by_key(|(at, _)| *at);
        let (mut before, mut rows, mut rate) = (Vec::<(i64, f64)>::with_capacity(changes.len()), 0.0, 0.0);
        for (at, change) in changes {
            if let Some((last, _)) = before.last() {
                #[expect(clippy::cast_precision_loss, reason = "an estimate")]
                let since = at.abs_diff(*last) as f64;
                rows += rate * since;
            }
            rate += change;
            before.push((at, rows));
        }
        Self { before }
    }

    fn until(&self, time: i64) -> f64 {
        let i = self.before.partition_point(|(at, _)| *at <= time);
        match (i.checked_sub(1).map(|i| self.before[i]), self.before.get(i)) {
            (Some((from, rows)), Some((to, more))) => {
                #[expect(clippy::cast_precision_loss, reason = "an estimate")]
                let part = time.abs_diff(from) as f64 / to.abs_diff(from) as f64;
                rows + (more - rows) * part
            }
            (Some((_, rows)), None) => rows,
            (None, _) => 0.0,
        }
    }

    /// About how many rows it has in `times`.
    pub(super) fn within(&self, times: &Range<i64>) -> f64 {
        self.until(times.end) - self.until(times.start)
    }
}

/// What a refresh reads of a table.
#[derive(Debug)]
struct Source {
    rows: RowsByTime,
    /// Values per row.
    columns: u64,
}

impl Source {
    fn of(table: &Table, files: &[LiveEntry]) -> Self {
        let columns = u64::try_from(table.schema().fields().len()).unwrap_or(u64::MAX);
        Self { rows: RowsByTime::of(table, files), columns }
    }

    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "an estimate, and none is negative")]
    fn values(&self, times: &Range<i64>) -> u64 {
        (self.rows.within(times).max(0.0).ceil() as u64).saturating_mul(self.columns)
    }
}

/// How much a refresh of one rollup may read.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Share {
    /// About how many values.
    pub values: u64,
    /// Whether it computes a bucket also if that one alone has more.
    pub one_at_least: bool,
}

/// What a refresh reads, by time.
#[derive(Debug)]
pub(super) struct Costs {
    raw: Source,
    /// A narrower rollup, and the times that are read from it instead.
    instead: Option<(Source, Ranges)>,
}

impl Costs {
    /// For reading `raw`, whose live files are `files`.
    pub(super) fn of(raw: &Table, files: &[LiveEntry]) -> Self {
        Self { raw: Source::of(raw, files), instead: None }
    }

    /// How many values a row of the raw table has.
    pub(super) fn columns(&self) -> u64 {
        self.raw.columns
    }

    /// If it reads `rollup`, whose live files are `files`, in `times`.
    pub(super) fn instead(&mut self, rollup: &Table, files: &[LiveEntry], times: Ranges) {
        self.instead = Some((Source::of(rollup, files), times));
    }

    /// About how many values it reads for this `part` of the work that `times` are.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        clippy::cast_sign_loss,
        reason = "an estimate, and none is negative"
    )]
    pub(super) fn values(&self, times: &Range<i64>, part: f64) -> u64 {
        (self.whole(times) as f64 * part).ceil() as u64
    }

    /// The same for all series.
    fn whole(&self, times: &Range<i64>) -> u64 {
        let Some((rollup, from_rollup)) = &self.instead else { return self.raw.values(times) };
        let first = from_rollup.partition_point(|r| r.end <= times.start);
        let there = from_rollup[first..].iter().take_while(|r| r.start < times.end);
        let there: Ranges = there.map(|r| r.start.max(times.start)..r.end.min(times.end)).collect();
        let rest = subtract(std::slice::from_ref(times), &there);
        let values =
            |source: &Source, times: &Ranges| times.iter().map(|t| source.values(t)).fold(0, u64::saturating_add);
        values(rollup, &there).saturating_add(values(&self.raw, &rest))
    }

    /// How many buckets of `width` at the start of `times`, or at the end if they are taken from the newest on, have at
    /// most `most` values, for this `part` of the work.
    pub(super) fn buckets(&self, times: &Range<i64>, part: f64, (width, newest): (i64, bool), most: u64) -> i64 {
        let all = times.end.saturating_sub(times.start).saturating_add(width - 1) / width;
        let (mut fits, mut too_many) = (0, all.saturating_add(1));
        while fits + 1 < too_many {
            let n = fits + (too_many - fits) / 2;
            let long = n.saturating_mul(width);
            let some = if newest {
                times.end.saturating_sub(long).max(times.start)..times.end
            } else {
                times.start..times.start.saturating_add(long).min(times.end)
            };
            if self.values(&some, part) <= most { fits = n } else { too_many = n }
        }
        fits
    }

    /// `ranges` cut at buckets of `width`, so that each has at most `most` values, or one bucket.
    pub(super) fn cut(&self, ranges: &[Range<i64>], width: i64, most: u64) -> Ranges {
        let mut out = vec![];
        for range in ranges {
            let mut rest = range.clone();
            while !rest.is_empty() {
                let long = self.buckets(&rest, 1.0, (width, false), most).max(1).saturating_mul(width);
                let end = rest.start.saturating_add(long).min(rest.end);
                out.push(rest.start..end);
                rest.start = end;
            }
        }
        out
    }

    /// Of a table with one column and these numbers of rows.
    #[cfg(test)]
    pub(super) fn of_rows(files: impl Iterator<Item = (Range<i64>, u64)>) -> Self {
        Self { raw: Source { rows: RowsByTime::new(files), columns: 1 }, instead: None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 100 rows in each ten.
    fn table(columns: u64) -> Source {
        Source { rows: RowsByTime::new((0..100).map(|i| (i * 10..i * 10 + 10, 100))), columns }
    }

    #[test]
    fn buckets_are_counted_from_either_end() {
        let costs = Costs { raw: table(3), instead: None };
        assert_eq!(costs.buckets(&(0..20), 1.0, (1, false), 450), 15);
        assert_eq!(costs.buckets(&(0..20), 1.0, (10, true), 450), 1);
        assert_eq!(costs.buckets(&(0..20), 0.5, (10, true), 450), 2);
        assert_eq!(costs.buckets(&(0..20), 1.0, (10, true), 299), 0);
    }

    #[test]
    fn times_are_cut_at_buckets() {
        let costs = Costs { raw: table(1), instead: None };
        assert_eq!(costs.cut(&[0..45, 60..70], 10, 240), [0..20, 20..40, 40..45, 60..70]);
        assert_eq!(costs.cut(&[0..30; 1], 10, 1), [0..10, 10..20, 20..30]);
        assert_eq!(costs.cut(&[0..45, 60..70], 10, u64::MAX), [0..45, 60..70]);
    }

    #[test]
    fn what_a_narrower_rollup_has_counts_by_its_rows() {
        let of_rollup = Source { rows: RowsByTime::new([(0..1000, 100)].into_iter()), columns: 2 };
        let costs = Costs { raw: table(1), instead: Some((of_rollup, vec![0..400, 500..1000])) };
        assert_eq!(costs.whole(&(0..400)), 80);
        assert_eq!(costs.whole(&(300..600)), 20 + 1000 + 20);
        assert_eq!(costs.buckets(&(0..1000), 1.0, (1, false), 180), 410);
    }
}
