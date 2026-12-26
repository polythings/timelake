//! Sets of time as sorted, merged ranges: which rollup buckets a table has rows in, which changed, and which are left.

use std::ops::Range;

/// Half-open ranges of time, in microseconds since the epoch.
pub(crate) type Ranges = Vec<Range<i64>>;

/// Stands for no bound: beyond any time a table holds (about ±73,000 years), with room to add a
/// bucket width without overflow.
pub(crate) const FAR: i64 = i64::MAX / 2;

/// The start of the bucket holding `t`.
pub(crate) fn floor(t: i64, width: i64) -> i64 {
    t.div_euclid(width).saturating_mul(width)
}

/// The start of the first bucket at or after `t`.
pub(crate) fn ceil(t: i64, width: i64) -> i64 {
    let f = floor(t, width);
    if f == t { f } else { f.saturating_add(width) }
}

/// Only this range.
pub(crate) fn one(range: Range<i64>) -> Ranges {
    std::iter::once(range).collect()
}

/// Sorts ranges and merges those that overlap or touch.
pub(crate) fn merge(mut ranges: Ranges) -> Ranges {
    ranges.sort_unstable_by_key(|r| (r.start, r.end));
    let mut out: Ranges = vec![];
    for r in ranges {
        match out.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => out.push(r),
        }
    }
    out
}

/// Adds `r` to sorted, merged `ranges`.
pub(crate) fn insert(ranges: &mut Ranges, r: Range<i64>) {
    let first = ranges.partition_point(|there| there.end < r.start);
    let after = ranges.partition_point(|there| there.start <= r.end);
    let start = ranges[first..after].first().map_or(r.start, |there| there.start.min(r.start));
    let end = ranges[first..after].last().map_or(r.end, |there| there.end.max(r.end));
    ranges.splice(first..after, std::iter::once(start..end));
}

/// Sorted, merged `ranges`, each widened to whole buckets of `width`.
pub(crate) fn widened(ranges: &[Range<i64>], width: i64) -> Ranges {
    merge(ranges.iter().map(|r| floor(r.start, width)..ceil(r.end, width)).collect())
}

/// What is in both `a` and `b`, sorted and merged.
pub(crate) fn both(a: &[Range<i64>], b: &[Range<i64>]) -> Ranges {
    subtract(a, &subtract(a, b))
}

/// Sorted, merged `ranges` with those joined that have less than `gap` between them, and then the closest ones, until
/// there are at most `most`.
pub(crate) fn joined(ranges: &[Range<i64>], gap: i64, most: usize) -> Ranges {
    let mut gaps: Vec<i64> = ranges.windows(2).map(|r| r[1].start.saturating_sub(r[0].end)).collect();
    gaps.sort_unstable_by(|a, b| b.cmp(a));
    // Only the widest `most - 1` stay, and of those only the ones that are wide enough.
    let narrowest = most.checked_sub(1).and_then(|n| gaps.get(n)).map_or(gap, |g| g.saturating_add(1).max(gap));
    let mut out: Ranges = vec![];
    for r in ranges {
        match out.last_mut() {
            Some(last) if r.start.saturating_sub(last.end) < narrowest => last.end = r.end,
            _ => out.push(r.clone()),
        }
    }
    out
}

/// `[from, to)` minus the (sorted, merged) `ranges`.
pub(crate) fn complement(ranges: &[Range<i64>], from: i64, to: i64) -> Ranges {
    let mut out = vec![];
    let mut start = from;
    for r in ranges {
        if r.start > start {
            out.push(start..r.start.min(to));
        }
        start = start.max(r.end);
    }
    if start < to {
        out.push(start..to);
    }
    out.retain(|r| !r.is_empty());
    out
}

/// `a` minus `b`, both sorted and merged.
pub(crate) fn subtract(a: &[Range<i64>], b: &[Range<i64>]) -> Ranges {
    let mut out = vec![];
    let mut b = b.iter().peekable();
    for r in a {
        let mut start = r.start;
        while b.next_if(|b| b.end <= start).is_some() {}
        while let Some(hole) = b.peek().filter(|b| b.start < r.end) {
            if hole.start > start {
                out.push(start..hole.start);
            }
            start = start.max(hole.end);
            if hole.end > r.end {
                break;
            }
            b.next();
        }
        if start < r.end {
            out.push(start..r.end);
        }
    }
    out
}

/// Whether sorted, merged `ranges` contain `t`.
pub(crate) fn contains(ranges: &[Range<i64>], t: i64) -> bool {
    let after = ranges.partition_point(|r| r.start <= t);
    after.checked_sub(1).and_then(|i| ranges.get(i)).is_some_and(|r| t < r.end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_behave_as_the_sets_they_stand_for() {
        // Every pair of sets of the times 0 to 6.
        let set = |bits: u32| merge((0..7).filter(|i| bits >> i & 1 == 1).map(|i| i..i + 1).collect());
        for a in 0..1 << 7 {
            for b in 0..1 << 7 {
                assert_eq!(subtract(&set(a), &set(b)), set(a & !b), "{a:b} minus {b:b}");
                assert_eq!(both(&set(a), &set(b)), set(a & b), "{a:b} and {b:b}");
            }
            for start in 0..7 {
                for end in start + 1..8 {
                    let mut with = set(a);
                    insert(&mut with, start..end);
                    let new = (start..end).map(|i| 1 << i).sum::<u32>();
                    assert_eq!(with, set(a | new), "{a:b} with {start}..{end}");
                }
            }
            assert_eq!(complement(&set(a), 0, 7), set(!a), "{a:b}");
            assert_eq!(complement(&set(a), 2, 5), set(!a & 0b1_1100), "{a:b}");
            for t in -1..8 {
                assert_eq!(contains(&set(a), t), t >= 0 && a >> t & 1 == 1, "{t} in {a:b}");
            }
        }
        let apart = [0..1, 3..4, 5..6, 15..16];
        assert_eq!(joined(&apart, 0, 9), apart);
        assert_eq!(joined(&apart, 2, 9), [0..1, 3..6, 15..16]);
        assert_eq!(joined(&apart, 0, 2), [0..6, 15..16]);
        assert_eq!(joined(&apart, 0, 1), [0..16; 1]);
        assert_eq!(widened(&[-1..1, 12..13], 10), [-10..20; 1]);
        assert_eq!((floor(-1, 10), ceil(-1, 10), ceil(10, 10)), (-10, 0, 10));
    }
}
