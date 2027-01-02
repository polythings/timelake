//! How much a refresh reads (spec 27), to decide how long a step is, and where a limit ends it.

use std::ops::Range;

use super::plan::Part;
use super::series::Queries;
use crate::ranges::{FAR, Ranges, both, ceil, complement, floor, merge, one, subtract};
use crate::table::{LiveEntry, Table};

/// A cut counts as free if the files with rows on both sides of it, which are read twice, have fewer than one of this many
/// of the rows that a query gives or a step reads.
const FEW_OF: u64 = 4;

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

/// The times at which a cut leaves each of `files`, their times and rows, on one side, but for those with `few` rows
/// together. Their rows are sorted by series, so a query for a part of the time of one reads nearly all of it.
fn free_cuts(files: impl Iterator<Item = (Range<i64>, u64)>, few: u64) -> Ranges {
    let (mut starts, mut ends): (Vec<_>, Vec<_>) =
        files.filter(|(times, _)| times.start < times.end).map(|(t, rows)| ((t.start, rows), (t.end, rows))).unzip();
    starts.sort_unstable();
    ends.sort_unstable();
    let mut at: Vec<i64> = starts.iter().chain(&ends).map(|(at, _)| *at).collect();
    at.sort_unstable();
    at.dedup();
    let (mut free, mut started, mut ended) = (one(-FAR..at.first().map_or(FAR, |at| *at)), 0, 0);
    // The rows of the files that go on at a time, those which begin there apart.
    let mut across = 0;
    for (i, at_this) in at.iter().enumerate() {
        while let Some((_, rows)) = ends.get(ended).filter(|(end, _)| end == at_this) {
            (across, ended) = (across - rows, ended + 1);
        }
        if across < few {
            free.push(*at_this..at_this + 1);
        }
        while let Some((_, rows)) = starts.get(started).filter(|(start, _)| start == at_this) {
            (across, started) = (across + rows, started + 1);
        }
        if across < few {
            free.push(*at_this..at.get(i + 1).map_or(FAR, |next| next + 1));
        }
    }
    merge(free)
}

/// What a refresh reads of a table.
#[derive(Debug)]
struct Source {
    rows: RowsByTime,
    /// [`free_cuts`] of its files.
    free: Ranges,
    /// Values per row.
    columns: u64,
}

impl Source {
    fn of(table: &Table, files: &[LiveEntry], few: u64) -> Self {
        let columns = u64::try_from(table.schema().fields().len()).unwrap_or(u64::MAX);
        let of = |id| {
            files.iter().filter_map(move |file| {
                let (first, last) = file.time_bounds(id);
                Some((first?..last?.saturating_add(1), file.data_file.record_count()))
            })
        };
        let free = table.time_field_id().map_or_default(|id| free_cuts(of(id), few));
        Self { rows: RowsByTime::of(table, files), free, columns }
    }

    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "an estimate, and none is negative")]
    fn rows(&self, times: &Range<i64>) -> u64 {
        self.rows.within(times).max(0.0).ceil() as u64
    }

    fn values(&self, times: &Range<i64>) -> u64 {
        self.rows(times).saturating_mul(self.columns)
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
    /// The files on both sides of a free cut have fewer rows than this.
    few: u64,
    /// A narrower rollup, and the times that are read from it instead.
    instead: Option<(Source, Ranges)>,
    /// Where a cut is free in what is read.
    free: Ranges,
}

impl Costs {
    /// For reading `raw`, whose live files are `files`, in steps or queries of `rows` at least.
    pub(super) fn of(raw: &Table, files: &[LiveEntry], rows: u64) -> Self {
        let few = (rows / FEW_OF).max(1);
        Self::new(Source::of(raw, files, few), few)
    }

    fn new(raw: Source, few: u64) -> Self {
        Self { free: raw.free.clone(), raw, few, instead: None }
    }

    /// How many values a row of the raw table has.
    pub(super) fn columns(&self) -> u64 {
        self.raw.columns
    }

    /// If it reads `rollup`, whose live files are `files`, in `times`.
    pub(super) fn instead(&mut self, rollup: &Table, files: &[LiveEntry], times: Ranges) {
        let rollup = Source::of(rollup, files, self.few);
        // Where one ends and the other begins, each is read up to there anyway.
        let between = times.iter().flat_map(|t| [t.start..t.start + 1, t.end..t.end + 1]);
        let of_raw = both(&self.raw.free, &complement(&times, -FAR, FAR));
        self.free = merge(both(&rollup.free, &times).into_iter().chain(of_raw).chain(between).collect());
        self.instead = Some((rollup, times));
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
        self.sum(times, Source::values)
    }

    /// About how many rows it reads for all series in `times`.
    fn rows(&self, times: &Range<i64>) -> u64 {
        self.sum(times, Source::rows)
    }

    /// What `of` counts in the source of each of the `times`.
    fn sum(&self, times: &Range<i64>, of: impl Fn(&Source, &Range<i64>) -> u64) -> u64 {
        let Some((rollup, from_rollup)) = &self.instead else { return of(&self.raw, times) };
        let first = from_rollup.partition_point(|r| r.end <= times.start);
        let there = from_rollup[first..].iter().take_while(|r| r.start < times.end);
        let there: Ranges = there.map(|r| r.start.max(times.start)..r.end.min(times.end)).collect();
        let rest = subtract(std::slice::from_ref(times), &there);
        let all = |source: &Source, times: &Ranges| times.iter().map(|t| of(source, t)).fold(0, u64::saturating_add);
        all(rollup, &there).saturating_add(all(&self.raw, &rest))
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

    /// The first start of a bucket of `width` within `times`, or the last, at which a cut is free.
    pub(super) fn free_cut(&self, times: &Range<i64>, width: i64, last: bool) -> Option<i64> {
        let within = times.start.saturating_add(1)..times.end;
        let in_one = |free: &Range<i64>| {
            let (from, to) = (free.start.max(within.start), free.end.min(within.end));
            let at = if last { floor(to.saturating_sub(1), width) } else { ceil(from, width) };
            (from < to && (from..to).contains(&at)).then_some(at)
        };
        let first = self.free.partition_point(|free| free.end <= within.start);
        let mut free = self.free[first..].iter().take_while(|free| free.start < within.end);
        if last { free.filter_map(in_one).last() } else { free.find_map(in_one) }
    }

    /// About how many buckets of `width` come from all rows in `times`, if the table has this many `series`.
    fn groups(&self, times: &Range<i64>, width: i64, series: Option<u64>) -> u64 {
        let long = times.end.saturating_sub(times.start).saturating_add(width - 1) / width;
        let most = series.map(|series| series.saturating_mul(u64::try_from(long).unwrap_or(0)));
        self.rows(times).min(most.unwrap_or(u64::MAX))
    }

    /// The queries for all buckets of `width` in `ranges`. Each gives at most `size.groups` of them, about, or one
    /// bucket of time if it can't be taken apart by series. They are cut where that is free. A file that has more is read
    /// by series, each part of it once.
    pub(super) fn queries(&self, ranges: &[Range<i64>], width: i64, size: &Queries) -> Vec<Part> {
        let mut out = vec![];
        for range in ranges {
            let mut rest = range.clone();
            while !rest.is_empty() {
                let fits = self.first_with(&rest, width, size);
                let end = if fits == rest.end {
                    fits
                } else if let Some(at) = self.free_cut(&(rest.start..fits + 1), width, true) {
                    at
                } else {
                    let end = self.free_cut(&rest, width, false).unwrap_or(rest.end);
                    let parts = self.groups(&(rest.start..end), width, size.series()).div_ceil(size.groups.max(1));
                    if let Some(keys) = size.by_series(parts) {
                        out.extend(keys.into_iter().map(|keys| Part::of_keys(rest.start..end, keys)));
                        rest.start = end;
                        continue;
                    }
                    fits
                };
                out.push(Part::whole(Some(rest.start..end)));
                rest.start = end;
            }
        }
        out
    }

    /// Up to where the first buckets of `times` are few enough for one query, and one bucket at least.
    fn first_with(&self, times: &Range<i64>, width: i64, size: &Queries) -> i64 {
        let all = times.end.saturating_sub(times.start).saturating_add(width - 1) / width;
        let end = |n: i64| times.start.saturating_add(n.saturating_mul(width)).min(times.end);
        let (mut fits, mut too_many) = (1, all.saturating_add(1));
        while fits + 1 < too_many {
            let n = fits + (too_many - fits) / 2;
            if self.groups(&(times.start..end(n)), width, size.series()) <= size.groups {
                fits = n;
            } else {
                too_many = n;
            }
        }
        end(fits)
    }

    /// Of a table with one column and these numbers of rows.
    #[cfg(test)]
    pub(super) fn of_rows(files: impl Iterator<Item = (Range<i64>, u64)>) -> Self {
        Self::new(Source::of_rows(files, 1), 1)
    }
}

#[cfg(test)]
impl Source {
    fn of_rows(files: impl Iterator<Item = (Range<i64>, u64)>, columns: u64) -> Self {
        let files: Vec<_> = files.collect();
        Self { rows: RowsByTime::new(files.iter().cloned()), free: free_cuts(files.into_iter(), 1), columns }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 100 rows in each ten.
    fn table(columns: u64) -> Source {
        Source::of_rows((0..100).map(|i| (i * 10..i * 10 + 10, 100)), columns)
    }

    #[test]
    fn buckets_are_counted_from_either_end() {
        let costs = Costs::new(table(3), 1);
        assert_eq!(costs.buckets(&(0..20), 1.0, (1, false), 450), 15);
        assert_eq!(costs.buckets(&(0..20), 1.0, (10, true), 450), 1);
        assert_eq!(costs.buckets(&(0..20), 0.5, (10, true), 450), 2);
        assert_eq!(costs.buckets(&(0..20), 1.0, (10, true), 299), 0);
    }

    /// The times of the queries, and how many there are for each.
    fn queries(costs: &Costs, ranges: &[Range<i64>], width: i64, size: &Queries) -> Vec<(Range<i64>, usize)> {
        let mut out: Vec<(Range<i64>, usize)> = vec![];
        for part in costs.queries(ranges, width, size) {
            let range = part.range.unwrap();
            match out.last_mut().filter(|(last, _)| *last == range) {
                Some((_, n)) => *n += 1,
                None => out.push((range, 1)),
            }
        }
        out
    }

    #[test]
    fn queries_end_between_files() {
        let costs = Costs::new(table(1), 1);
        let ends = |ranges: &[Range<i64>], width, groups| {
            let parts = queries(&costs, ranges, width, &Queries::of(groups, None));
            parts.into_iter().map(|(range, n)| (range.end, n)).collect::<Vec<_>>()
        };
        assert_eq!(ends(&[0..45, 60..70], 5, 240), [(20, 1), (40, 1), (45, 1), (70, 1)]);
        assert_eq!(ends(&[0..45, 60..70], 5, u64::MAX), [(45, 1), (70, 1)]);
        // One file has more, and nothing tells its series.
        assert_eq!(ends(&[0..20; 1], 5, 60), [(5, 1), (10, 1), (15, 1), (20, 1)]);
        assert_eq!(ends(&[0..30; 1], 10, 1), [(10, 1), (20, 1), (30, 1)]);
    }

    #[test]
    fn a_file_with_many_buckets_is_read_by_series() {
        // Ten series with ten readings each in a file.
        let costs = Costs::new(table(1), 1);
        let size = |groups| Queries::of(groups, Some(10));
        // 20 buckets in each file.
        assert_eq!(queries(&costs, &[0..40; 1], 5, &size(40)), [(0..20, 1), (20..40, 1)]);
        assert_eq!(queries(&costs, &[0..40; 1], 5, &size(1000)), [(0..40, 1)]);
        assert_eq!(queries(&costs, &[0..20; 1], 5, &size(10)), [(0..10, 2), (10..20, 2)]);
        // One series each at least.
        assert_eq!(queries(&costs, &[0..10; 1], 5, &size(1)), [(0..10, 10)]);
    }

    #[test]
    fn a_cut_is_free_where_few_rows_are_on_both_sides() {
        let files = [(0..100, 50), (100..200, 50), (250..300, 50), (90..110, 3)];
        let free = |few| free_cuts(files.iter().cloned(), few);
        assert_eq!(free(1), [-FAR..1, 200..251, 300..FAR]);
        assert_eq!(free(10), [-FAR..1, 100..101, 200..251, 300..FAR]);
        let costs = Costs { free: free(10), ..Costs::new(table(1), 1) };
        assert_eq!(costs.free_cut(&(0..300), 20, false), Some(100));
        assert_eq!(costs.free_cut(&(0..300), 20, true), Some(240));
        assert_eq!(costs.free_cut(&(0..300), 90, true), None);
        assert_eq!(costs.free_cut(&(100..200), 20, true), None);
    }

    #[test]
    fn what_a_narrower_rollup_has_counts_by_its_rows() {
        let of_rollup = Source::of_rows([(0..1000, 100)].into_iter(), 2);
        let costs = Costs { instead: Some((of_rollup, vec![0..400, 500..1000])), ..Costs::new(table(1), 1) };
        assert_eq!(costs.whole(&(0..400)), 80);
        assert_eq!(costs.whole(&(300..600)), 20 + 1000 + 20);
        assert_eq!(costs.buckets(&(0..1000), 1.0, (1, false), 180), 410);
    }
}
