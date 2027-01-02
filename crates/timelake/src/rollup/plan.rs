//! Which buckets a refresh computes, and with which queries: all series of a bucket, or only those that changed.
//!
//! One query for the changed series is less work than all of them, up to a point: it looks up each row it reads, and
//! the rows of the others are in the same files. So a bucket is computed for all series once many of them changed.

use std::ops::Range;
use std::sync::Arc;

use timelake_format::progress::Progress;

use super::Reflects;
use super::series::KeyRange;
use crate::changes::Changes;
use crate::error::Result;
use crate::query::time::HOUR_MICROS;
use crate::ranges::{FAR, Ranges, both, joined, merge, subtract};

/// A bucket is computed for all series once at least one of this many of them changed. With a
/// tenth of them, the changed ones alone took no longer than all, and with a quarter a fifth longer, for a quarter of the
/// rows (spec 27).
const ONE_OF: usize = 4;
/// Next to such a bucket, one of this many is enough: otherwise, chance would make every other bucket whole if about a
/// quarter of the series change in each, and many short queries take longer than one.
const ONE_OF_BESIDE: usize = 8;
/// Changes with less time than this between them are computed by one query, which skips what is in between.
const GAP_MICROS: i64 = 6 * HOUR_MICROS;
/// Into how many stretches of time changes are taken apart, at most: each has a query, and a commit has few files.
const MAX_STRETCHES: usize = 16;
/// How many rows one query for some series gives, about.
const ROWS_AT_ONCE: u64 = 1 << 20;

/// The buckets that one step of a refresh takes out of a rollup, and those that it computes.
pub(crate) struct Buckets {
    /// Rows of them can be gone from the raw table, of any series.
    pub outdated: Ranges,
    /// What to compute, with one query for each.
    pub computed: Vec<Part>,
    /// Series can be gone from buckets that aren't outdated: those that are stored and not computed again.
    pub gone: bool,
    /// What the rollup reflects once these are written.
    pub reflects: Reflects,
    /// How far the refresh has come then.
    pub progress: Progress,
}

/// What a refresh computes with one query.
#[derive(Clone, Debug, Default)]
pub(crate) struct Part {
    /// The buckets in this time, or all.
    pub range: Option<Range<i64>>,
    /// Only the series that changed, in the buckets in which they did.
    pub among: Option<Arc<Changes>>,
    /// Only the series in this range, or all.
    pub keys: Option<KeyRange>,
}

impl Part {
    /// All series in `range`.
    pub(crate) fn whole(range: Option<Range<i64>>) -> Self {
        Self { range, ..Self::default() }
    }

    /// The series of `keys` in `range`.
    pub(super) fn of_keys(range: Range<i64>, keys: KeyRange) -> Self {
        Self { range: Some(range), among: None, keys: Some(keys) }
    }

    /// How long its time is, if it has an end.
    pub(super) fn long(&self) -> Option<i64> {
        let range = self.range.as_ref().filter(|range| range.start > -FAR && range.end < FAR)?;
        Some(range.end.saturating_sub(range.start))
    }

    /// Its first buckets, `long` in all, and the others. `None` if it has no more.
    pub(super) fn cut(&self, long: i64) -> Result<Option<(Self, Self)>> {
        let Some(range) = self.range.as_ref().filter(|_| self.long().is_some_and(|all| all > long)) else {
            return Ok(None);
        };
        let at = range.start.saturating_add(long);
        let of = |range: Range<i64>| {
            let among = self.among.as_ref().map(|among| among.within(std::slice::from_ref(&range))).transpose()?;
            Ok::<_, crate::Error>(Self { range: Some(range), among: among.map(Arc::new), keys: self.keys.clone() })
        };
        Ok(Some((of(range.start..at)?, of(at..range.end)?)))
    }
}

impl Buckets {
    /// The buckets that files which leave the rollup have for nothing: they are gone, or computed again.
    pub(super) fn dropped(&self) -> Ranges {
        let whole = self.computed.iter().filter(|part| part.among.is_none());
        let computed = whole.map(|part| part.range.clone().unwrap_or(-FAR..FAR));
        merge(self.outdated.iter().cloned().chain(computed).collect())
    }
}

/// How to compute `changes` of a table with about `series` series. With `always`, only for the series that changed,
/// however many did. `queries` are those for all series in some times.
pub(super) fn parts(
    changes: &Changes,
    series: usize,
    always: bool,
    queries: impl Fn(&[Range<i64>]) -> Vec<Part>,
) -> Result<Vec<Part>> {
    let (width, counts) = (changes.width(), changes.series_by_time());
    let all = counts.iter().map(|(_, n)| *n).max().unwrap_or(0).max(series);
    let of = |one_of: usize| {
        let many = counts.iter().filter(move |(_, n)| !always && n.saturating_mul(one_of) >= all);
        many.map(|(times, _)| times.clone()).chain(changes.everywhere().iter().cloned())
    };
    let many = merge(of(ONE_OF).collect());
    let whole: Ranges = merge(of(ONE_OF_BESIDE).collect());
    let whole: Ranges = whole.into_iter().filter(|t| !both(&many, std::slice::from_ref(t)).is_empty()).collect();
    let mut out = queries(&whole);
    let some = subtract(&changes.times(), &whole);
    for stretch in joined(&some, GAP_MICROS.max(width), MAX_STRETCHES) {
        for range in with_rows(&counts, &stretch, width) {
            let among = changes.within(&both(&some, std::slice::from_ref(&range)))?;
            out.push(Part { range: Some(range), among: Some(Arc::new(among)), keys: None });
        }
    }
    Ok(out)
}

/// The times of `changes`, each with the part of the work for a whole bucket that the changed series are, about.
pub(super) fn work(changes: &Changes, series: usize) -> Vec<(Range<i64>, f64)> {
    let counts = changes.series_by_time();
    let all = counts.iter().map(|(_, n)| *n).max().unwrap_or(0).max(series).max(1);
    #[expect(clippy::cast_precision_loss, reason = "an estimate")]
    let part = |n: usize| (n.saturating_mul(ONE_OF) as f64 / all as f64).min(1.0);
    let whole = changes.everywhere().iter().map(|times| (times.clone(), 1.0));
    let mut out: Vec<_> = counts.iter().map(|(times, n)| (times.clone(), part(*n))).chain(whole).collect();
    out.sort_by_key(|(times, _)| times.start);
    out
}

/// `stretch` cut at buckets of `width`, so that about [`ROWS_AT_ONCE`] of them changed in each piece, by the `counts` of
/// series that did.
fn with_rows(counts: &[(Range<i64>, usize)], stretch: &Range<i64>, width: i64) -> Ranges {
    let (mut out, mut start, mut rows) = (vec![], stretch.start, 0u64);
    for (times, series) in counts {
        let (from, to) = (times.start.max(stretch.start), times.end.min(stretch.end));
        let series = u64::try_from(*series).unwrap_or(u64::MAX).max(1);
        let mut at = from;
        while at < to {
            let left = u64::try_from((to - at) / width).unwrap_or(0);
            let fit = (ROWS_AT_ONCE.saturating_sub(rows) / series).max(1);
            if left < fit {
                rows += left * series;
                break;
            }
            at = at.saturating_add(i64::try_from(fit).unwrap_or(i64::MAX).saturating_mul(width));
            out.push(start..at);
            (start, rows) = (at, 0);
        }
    }
    if start < stretch.end {
        out.push(start..stretch.end);
    }
    out
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int32Array, RecordBatch, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field};

    use super::*;

    fn changes(rows: impl IntoIterator<Item = (i32, i64)>) -> Changes {
        let (devices, times): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
        let columns: [(&str, ArrayRef); 2] = [
            ("device", Arc::new(Int32Array::from(devices))),
            ("time", Arc::new(TimestampMicrosecondArray::from(times))),
        ];
        let mut changes = Changes::new(vec![Field::new("device", DataType::Int32, false)], 60).unwrap();
        changes.add(&RecordBatch::try_from_iter(columns).unwrap()).unwrap();
        changes
    }

    /// One query for each of the times.
    fn each(times: &[Range<i64>]) -> Vec<Part> {
        times.iter().map(|range| Part::whole(Some(range.clone()))).collect()
    }

    fn planned(parts: &[Part]) -> Vec<(Range<i64>, bool)> {
        parts.iter().map(|p| (p.range.clone().unwrap(), p.among.is_none())).collect()
    }

    #[test]
    fn a_bucket_is_computed_for_all_series_once_many_changed() {
        // All of ten series changed in the bucket at 600, and one in the one at 0.
        let of = changes((0..10).map(|d| (d, 600)).chain([(3, 0)]));
        assert_eq!(planned(&parts(&of, 10, false, each).unwrap()), [(600..660, true), (0..60, false)]);
        assert_eq!(planned(&parts(&of, 10, true, each).unwrap()), [(0..660, false)]);
        // The table has more series than changed anywhere.
        assert_eq!(planned(&parts(&of, 100, false, each).unwrap()), [(0..660, false)]);
        let mut of = changes([(3, 0), (3, 600)]);
        of.add_everywhere(&[600..601; 1]);
        assert_eq!(planned(&parts(&of, 100, true, each).unwrap()), [(600..660, true), (0..60, false)]);
    }

    #[test]
    fn a_bucket_with_some_changes_is_computed_whole_beside_one_with_many() {
        // Of eight series, two changed at 0 and 120, and one in between and after a gap.
        let of = changes([(1, 0), (2, 0), (3, 60), (1, 120), (2, 120), (3, 600)]);
        assert_eq!(planned(&parts(&of, 8, false, each).unwrap()), [(0..180, true), (600..660, false)]);
        // Of nine, that is too few in between.
        let of = changes([(1, 0), (2, 0), (4, 0), (3, 60), (1, 120), (2, 120), (4, 120)]);
        let planned = planned(&parts(&of, 9, false, each).unwrap());
        assert_eq!(planned, [(0..60, true), (120..180, true), (60..120, false)]);
    }

    #[test]
    fn a_long_time_of_few_series_is_cut_by_rows() {
        let counts = [(0..60_000_000, 50)];
        let cut = with_rows(&counts, &(0..60_000_000), 60);
        assert_eq!(cut.len(), 48);
        assert_eq!((cut[0].start, cut[47].end), (0, 60_000_000));
        assert!(cut.windows(2).all(|c| c[0].end == c[1].start && c[0].end % 60 == 0));
        assert_eq!(with_rows(&[(0..60, 9)], &(0..60), 60), [0..60; 1]);
        // More series than fit into one query: one bucket each.
        assert_eq!(with_rows(&[(0..120, 1 << 21)], &(0..120), 60), [0..60, 60..120]);
    }

    /// How much memory changes take, from what was found to the parts of a refresh. `EXACT=1` is without a limit.
    ///
    /// ```bash
    /// SERIES=1000000 cargo test --release -p timelake --lib memory_of_changes -- --ignored --nocapture
    /// ```
    #[test]
    #[ignore = "a measurement"]
    fn memory_of_changes() {
        let number = |name: &str, or| std::env::var(name).ok().and_then(|n| n.parse().ok()).unwrap_or(or);
        let (series, exact) = (number("SERIES", 1_000_000), number("EXACT", 0) == 1);
        let mb = |field: &str| -> u64 {
            let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
            let line = status.lines().find(|l| l.starts_with(field)).unwrap_or("0 0").to_string();
            line.split_whitespace().nth(1).and_then(|n| n.parse::<u64>().ok()).unwrap_or(0) / 1024
        };
        let none = || {
            let keys = vec![Field::new("device", DataType::Int32, false)];
            if exact { Changes::exact(keys, 60).unwrap() } else { Changes::new(keys, 60).unwrap() }
        };
        let first = mb("VmRSS");
        let mut found = none();
        for from in (0..series).step_by(8192) {
            let devices = from..(from + 8192).min(series);
            let columns: [(&str, ArrayRef); 2] = [
                ("device", Arc::new(Int32Array::from_iter_values(devices.clone()))),
                (
                    "time",
                    Arc::new(TimestampMicrosecondArray::from_iter_values(devices.map(|d| i64::from(d % 1000) * 60))),
                ),
            ];
            found.add(&RecordBatch::try_from_iter(columns).unwrap()).unwrap();
        }
        let all = !found.everywhere().is_empty();
        println!("{series} series, all of some times count as changed: {all}; found: {} MB", mb("VmRSS") - first);
        let mut changes = none();
        changes.add_all(&found).unwrap();
        println!("with a copy for one rollup: {} MB", mb("VmRSS") - first);
        let parts = parts(&changes, 0, true, each).unwrap();
        println!("with {} parts: {} MB, at most {} MB", parts.len(), mb("VmRSS") - first, mb("VmHWM") - first);
    }
}
