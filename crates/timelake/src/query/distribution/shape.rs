//! What can be read from a distribution's parts ([`super::bins`]): percentiles, the share and the mean of a range of
//! values, and groups of values.
//!
//! Groups are found in two ways:
//! - by density: windows of one width slide over the values, and a group ends where they have far fewer rows than on both
//!   sides, by more than chance would do. Windows of several widths are tried, since groups can be narrow or far apart, and
//!   those that find the most groups count;
//! - by gaps that are wider than the groups on either side of them, which also few rows can show.
//!
//! Rows count for that, whatever their weight: chance depends on how many there are.

use super::bins::{Bins, Part};

/// By how many standard deviations of chance two densities differ, with so many rows or more: many rows have more places
/// where chance can look like a valley.
const SURE: [(f64, f64); 2] = [(120.0, 4.0), (0.0, 3.5)];
/// A valley between groups has at most this share of the density beside it.
const VALLEY: f64 = 0.5;
/// A group has at least this share of the rows or of the weight, and [`LEAST_ROWS`].
const LEAST_SHARE: f64 = 0.02;
const LEAST_ROWS: f64 = 5.0;
/// A few fixed levels have at least so many rows each. Values that vary don't repeat.
const LEVEL_ROWS: f64 = 3.0;
/// More groups than that are no groups, and no answer.
const MOST_GROUPS: usize = 8;
/// The span of the values divided by the width of the windows.
const WINDOWS: [u32; 12] = [3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 128, 256];
/// Windows start this many times in their width.
const STEPS: usize = 4;

/// The values of a range.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Group {
    pub(super) low: f64,
    pub(super) high: f64,
    pub(super) mean: f64,
    pub(super) stddev: f64,
    /// Its share of all values.
    pub(super) share: f64,
}

/// The parts of a distribution, with sums to look up.
pub(super) struct Shape {
    parts: Vec<Part>,
    /// Before each part, and of all.
    before: Vec<Sum>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Sum {
    rows: f64,
    weight: f64,
}

impl Shape {
    pub(super) fn of(bins: &Bins) -> Self {
        let bins = bins.settled();
        let parts = bins.parts();
        let mut before = vec![Sum::default()];
        before.extend(parts.iter().scan(Sum::default(), |sum, part| {
            sum.rows += part.rows;
            sum.weight += part.weight;
            Some(*sum)
        }));
        Self { parts, before }
    }

    /// The start, the end, and the share of each bin.
    pub(super) fn bins(&self) -> Vec<[f64; 3]> {
        self.parts.iter().map(|part| [part.low, part.high, part.weight / self.total().weight]).collect()
    }

    fn total(&self) -> Sum {
        self.before.last().copied().unwrap_or_default()
    }

    /// The value that a share `q` of the values is at or below. `None` without values.
    pub(super) fn quantile(&self, q: f64) -> Option<f64> {
        let rank = q.clamp(0.0, 1.0) * self.total().weight;
        // 7% of 100 rows are 7, and not 7.000000000000001, which would be the eighth value.
        let whole = rank.round();
        let rank = if (rank - whole).abs() <= whole * 4.0 * f64::EPSILON { whole } else { rank };
        let at = self.before[1..].partition_point(|sum| sum.weight < rank).min(self.parts.len().checked_sub(1)?);
        let part = self.parts[at];
        Some(part.low + (part.high - part.low) * ((rank - self.before[at].weight) / part.weight).clamp(0.0, 1.0))
    }

    /// The values up to `x`.
    fn up_to(&self, x: f64) -> Sum {
        let at = self.parts.partition_point(|part| part.high <= x);
        let Sum { rows, weight } = self.before[at];
        match self.parts.get(at) {
            Some(part) if part.low < x => {
                let share = part.share_up_to(x);
                Sum { rows: rows + share * part.rows, weight: weight + share * part.weight }
            }
            _ => Sum { rows, weight },
        }
    }

    /// The share of the values above `low` and up to `high`. `None` without values.
    pub(super) fn share(&self, low: f64, high: f64) -> Option<f64> {
        let total = self.total().weight;
        (total > 0.0).then(|| (self.up_to(high).weight - self.up_to(low).weight).max(0.0) / total)
    }

    /// The values above `low` and up to `high`, if there are any.
    pub(super) fn range(&self, low: f64, high: f64) -> Option<Group> {
        let kept: Vec<Part> =
            self.parts.iter().map(|part| part.cut(low, high)).filter(|part| part.weight > 0.0).collect();
        let (from, to) = (kept.first()?.low, kept.last()?.high);
        // Of large values, neither the sum nor a square may become infinite. A power of two changes no digit.
        let scale = if from.abs().max(to.abs()) > 1e140 { 2.0_f64.powi(-600) } else { 1.0 };
        let weight: f64 = kept.iter().map(|part| part.weight).sum();
        let mean = kept.iter().map(|part| part.weight * (part.middle() * scale)).sum::<f64>() / weight;
        // The values of a bin are spread over it.
        let spread =
            |part: &Part| (part.middle() * scale - mean).powi(2) + ((part.high - part.low) * scale).powi(2) / 12.0;
        let variance = kept.iter().map(|part| part.weight * spread(part)).sum::<f64>() / weight;
        let (mean, stddev) = (mean / scale, variance.sqrt() / scale);
        Some(Group { low: from, high: to, mean, stddev, share: weight / self.total().weight })
    }

    /// The groups of values, in order. `None` without values, and if only one group is found but there can be more: with
    /// fewer than `enough` rows, or if a few rows with much weight are far from the others. Nor if there are too many.
    pub(super) fn groups(&self, enough: f64) -> Option<Vec<Group>> {
        let few = self.parts.len() <= MOST_GROUPS && self.parts.iter().all(|part| part.low >= part.high);
        let step = if few { 0.0 } else { self.usual_step() };
        let cuts = if few && self.parts.iter().all(|part| self.is_group(part.rows, part.weight, LEVEL_ROWS)) {
            // A few fixed levels.
            self.parts.windows(2).map(|pair| f64::midpoint(pair[0].high, pair[1].low)).collect()
        } else {
            let mut cuts = self.valleys(step);
            self.gaps(0, self.parts.len(), step, &mut cuts);
            cuts.sort_unstable_by(f64::total_cmp);
            // A valley and a gap can be the same, or leave next to nothing between them.
            self.with_enough(cuts)
        };
        if cuts.len() >= MOST_GROUPS
            || self.parts.is_empty()
            || cuts.is_empty() && (self.total().rows < enough || self.few_apart(step))
        {
            return None;
        }
        let ends = cuts.iter().copied().chain([f64::INFINITY]);
        let starts = [f64::NEG_INFINITY].into_iter().chain(cuts.iter().copied());
        Some(starts.zip(ends).filter_map(|(low, high)| self.range(low, high)).collect())
    }

    /// Whether so many rows with this weight are enough for a group.
    fn is_group(&self, rows: f64, weight: f64, least: f64) -> bool {
        let total = self.total();
        rows >= least && (rows >= LEAST_SHARE * total.rows || weight >= LEAST_SHARE * total.weight)
    }

    /// The first parts after the widest gaps between the parts `from..to`: as many as are all wider than `step` and the
    /// groups on either side, each of which `is_group`.
    fn wide_gaps(&self, from: usize, to: usize, step: f64, is_group: impl Fn(Sum) -> bool) -> Vec<usize> {
        let gap = |i: usize| self.parts[i].low - self.parts[i - 1].high;
        let mut widest: Vec<usize> = (from + 1..to).collect();
        widest.sort_by(|&a, &b| gap(b).total_cmp(&gap(a)));
        for gaps in (1..MOST_GROUPS.min(widest.len() + 1)).rev() {
            let mut cuts = widest[..gaps].to_vec();
            cuts.sort_unstable();
            let ends: Vec<usize> = [from].into_iter().chain(cuts.iter().copied()).chain([to]).collect();
            let span = |i: usize| self.parts[ends[i + 1] - 1].high - self.parts[ends[i]].low;
            let apart = cuts.iter().enumerate().all(|(i, &cut)| gap(cut) > span(i).max(span(i + 1)).max(step));
            if apart && ends.windows(2).all(|ends| is_group(self.between(ends[0], ends[1]))) {
                return cuts;
            }
        }
        vec![]
    }

    /// The parts `from..to` together.
    fn between(&self, from: usize, to: usize) -> Sum {
        let (before, after) = (self.before[from], self.before[to]);
        Sum { rows: after.rows - before.rows, weight: after.weight - before.weight }
    }

    /// Whether values with enough weight for a group are apart from the others, but too few rows.
    fn few_apart(&self, step: f64) -> bool {
        let enough = LEAST_SHARE * self.total().weight;
        !self.wide_gaps(0, self.parts.len(), step, |group| group.weight >= enough).is_empty()
    }

    /// Adds cuts in the gaps between the parts `from..to` that are wider than the groups on either side.
    fn gaps(&self, from: usize, to: usize, step: f64, cuts: &mut Vec<f64>) {
        let at = self.wide_gaps(from, to, step, |group| self.is_group(group.rows, group.weight, LEAST_ROWS));
        cuts.extend(at.iter().map(|&at| f64::midpoint(self.parts[at - 1].high, self.parts[at].low)));
        if !at.is_empty() {
            let ends: Vec<usize> = [from].into_iter().chain(at).chain([to]).collect();
            ends.windows(2).for_each(|ends| self.gaps(ends[0], ends[1], step, cuts));
        }
    }

    /// The least width of a window or a gap: wider than a bin, and than the steps of values that are rounded.
    fn usual_step(&self) -> f64 {
        let widest = self.parts.iter().map(|part| part.high - part.low).fold(0.0, f64::max);
        let mut steps: Vec<f64> = self.parts.windows(2).map(|pair| pair[1].low - pair[0].low).collect();
        steps.sort_unstable_by(f64::total_cmp);
        (2.0 * widest).max(steps.get(steps.len() / 2).map_or(0.0, |step| 2.5 * step))
    }

    /// Where the values fall into groups, seen through windows of at least `narrowest`.
    fn valleys(&self, narrowest: f64) -> Vec<f64> {
        if self.parts.is_empty() {
            return vec![];
        }
        // Without the outermost values: one that is far away would make every window too wide.
        let total = self.total().rows;
        let first = self.before[1..].partition_point(|sum| sum.rows <= 0.01 * total);
        let last = self.before[1..].partition_point(|sum| sum.rows < 0.99 * total);
        let outer = |first: usize, last: usize| (self.parts[first].low, self.parts[last].high);
        let mut span = outer(first, last.min(self.parts.len() - 1));
        if span.0 >= span.1 {
            span = outer(0, self.parts.len() - 1);
        }
        let mut best: Vec<f64> = vec![];
        for windows in WINDOWS {
            let width = (span.1 - span.0) / f64::from(windows);
            if width <= 0.0 || width < narrowest && windows > WINDOWS[0] {
                break;
            }
            let cuts = self.valleys_by(span.0 - width, width, windows as usize + 2);
            if cuts.len() > best.len() && cuts.len() < MOST_GROUPS {
                best = cuts;
            }
        }
        best
    }

    /// [`Self::valleys`] by `windows` windows of `width` beside each other from `start`, and those between them.
    fn valleys_by(&self, start: f64, width: f64, windows: usize) -> Vec<f64> {
        #[expect(clippy::cast_precision_loss, reason = "at most some thousand steps")]
        let edge = |i: usize| start + i as f64 * width / STEPS as f64;
        let sums: Vec<f64> = (0..=windows * STEPS).map(|i| self.up_to(edge(i)).rows).collect();
        let density: Vec<f64> = sums.windows(STEPS + 1).map(|s| s[STEPS] - s[0]).collect();
        let rows = self.total().rows;
        let sure = SURE.iter().find(|&&(least, _)| rows >= least).map_or(0.0, |&(_, sure)| sure);
        let differ = |more: f64, less: f64| more - less > sure * (more + less).sqrt() && less < VALLEY * more;

        let mut cuts: Vec<f64> = vec![];
        let (mut peak, mut valley): (f64, Option<(f64, usize, usize)>) = (0.0, None);
        for (i, &rows) in density.iter().enumerate() {
            match valley {
                None => {
                    peak = peak.max(rows);
                    if peak >= LEAST_ROWS && differ(peak, rows) {
                        valley = Some((rows, i, i));
                    }
                }
                Some((lowest, ..)) if rows < lowest => valley = Some((rows, i, i)),
                Some((lowest, from, _)) if rows <= lowest => valley = Some((rows, from, i)),
                Some((lowest, from, to)) if rows >= LEAST_ROWS && differ(rows, lowest) => {
                    // The middle of the valley's windows.
                    cuts.push(f64::midpoint(edge(from), edge(to)) + width / 2.0);
                    (peak, valley) = (rows, None);
                }
                Some(_) => {}
            }
        }
        self.with_enough(cuts)
    }

    /// The `cuts`, which are in order, without those that leave too few rows for a group on a side. Of the two beside such
    /// a group, the one in the narrower gap goes.
    fn with_enough(&self, mut cuts: Vec<f64>) -> Vec<f64> {
        loop {
            let sums: Vec<Sum> = [Sum::default()]
                .into_iter()
                .chain(cuts.iter().map(|&cut| self.up_to(cut)))
                .chain([self.total()])
                .collect();
            let is_group = |i: usize| {
                self.is_group(sums[i + 1].rows - sums[i].rows, sums[i + 1].weight - sums[i].weight, LEAST_ROWS)
            };
            let beside_few = (0..cuts.len()).filter(|&i| !is_group(i) || !is_group(i + 1));
            let Some(narrowest) = beside_few.min_by(|&a, &b| self.gap_at(cuts[a]).total_cmp(&self.gap_at(cuts[b])))
            else {
                return cuts;
            };
            cuts.remove(narrowest);
        }
    }

    /// How far the parts on both sides of `cut` are apart: 0 if it is within one.
    fn gap_at(&self, cut: f64) -> f64 {
        let at = self.parts.partition_point(|part| part.high <= cut);
        match (at.checked_sub(1).and_then(|before| self.parts.get(before)), self.parts.get(at)) {
            (Some(before), Some(after)) => (after.low - before.high).max(0.0),
            _ => 0.0,
        }
    }
}

impl Part {
    fn middle(&self) -> f64 {
        f64::midpoint(self.low, self.high)
    }

    /// How much of the part is up to `x`, which is at or after its start.
    fn share_up_to(&self, x: f64) -> f64 {
        if self.low >= self.high { 1.0 } else { ((x - self.low) / (self.high - self.low)).clamp(0.0, 1.0) }
    }

    /// The part above `low` and up to `high`.
    fn cut(&self, low: f64, high: f64) -> Self {
        if self.low >= self.high {
            let within = low < self.low && self.low <= high;
            return Self {
                rows: if within { self.rows } else { 0.0 },
                weight: if within { self.weight } else { 0.0 },
                ..*self
            };
        }
        let share = if high <= self.low || low >= self.high {
            0.0
        } else {
            self.share_up_to(high) - if low > self.low { self.share_up_to(low) } else { 0.0 }
        };
        Self { low: self.low.max(low), high: self.high.min(high), rows: self.rows * share, weight: self.weight * share }
    }
}
