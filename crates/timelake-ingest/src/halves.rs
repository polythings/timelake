//! Finding the rows at fault when a step fails for many rows at once.

use std::collections::VecDeque;
use std::ops::Range;

/// The rows still to try. A range that fails is split until its rows are alone, so `k` bad rows
/// among `n` cost about `2k·log₂(n/k)` tries.
///
/// Every try runs the step again, so there is a limit to the bad rows that are looked for. Larger
/// ranges come first: once the batch is known to have more, the ranges that failed are all about as
/// small.
#[derive(Debug)]
pub(crate) struct Halves {
    ranges: VecDeque<Range<usize>>,
    max_bad: usize,
    /// How many bad rows are known: the ranges that failed and don't overlap.
    bad: usize,
    /// Ranges taken so far. After the first they come in pairs, the halves of a range that failed.
    taken: usize,
    /// Whether the last range was a first half, and failed.
    first_failed: bool,
}

impl Halves {
    pub(crate) fn new(rows: usize, max_bad: usize) -> Self {
        let ranges = (rows > 0).then_some(0..rows).into_iter().collect();
        Self { ranges, max_bad, bad: 0, taken: 0, first_failed: false }
    }

    /// The next rows to try.
    pub(crate) fn pop(&mut self) -> Option<Range<usize>> {
        self.taken += 1;
        if self.is_first_half() {
            self.first_failed = false;
        }
        self.ranges.pop_front()
    }

    /// Tries the halves of `failed`, the range taken last, later. False if it stays as it is: a
    /// single row, or part of a batch with too many bad ones.
    pub(crate) fn split(&mut self, failed: &Range<usize>) -> bool {
        // That one half fails follows from the whole. The other means one more bad row.
        self.bad += usize::from(self.taken == 1 || self.first_failed);
        self.first_failed = self.is_first_half();
        if failed.len() < 2 || self.bad > self.max_bad {
            return false;
        }
        let half = failed.start + failed.len() / 2;
        self.ranges.extend([failed.start..half, half..failed.end]);
        true
    }

    /// How many more bad rows may be looked for, in other rows of the same batch.
    pub(crate) fn left(&self) -> usize {
        self.max_bad.saturating_sub(self.bad)
    }

    fn is_first_half(&self) -> bool {
        self.taken.is_multiple_of(2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The good ranges, the failed ones, and the tries it took, when the rows `bad` fail.
    fn search(rows: usize, max_bad: usize, bad: &[usize]) -> (Vec<Range<usize>>, Vec<Range<usize>>, usize) {
        let (mut halves, mut good, mut failed, mut tries) = (Halves::new(rows, max_bad), vec![], vec![], 0);
        while let Some(range) = halves.pop() {
            tries += 1;
            if !bad.iter().any(|b| range.contains(b)) {
                good.push(range);
            } else if !halves.split(&range) {
                failed.push(range);
            }
        }
        good.sort_unstable_by_key(|r| r.start);
        failed.sort_unstable_by_key(|r| r.start);
        (good, failed, tries)
    }

    #[test]
    fn finds_the_rows_at_fault() {
        let (good, failed, _) = search(10, 100, &[2, 3, 9]);
        assert_eq!(good.into_iter().flatten().collect::<Vec<_>>(), [0, 1, 4, 5, 6, 7, 8]);
        assert_eq!(failed.into_iter().flatten().collect::<Vec<_>>(), [2, 3, 9]);
        assert!(Halves::new(0, 100).pop().is_none());

        let mut good = Halves::new(10, 5);
        assert_eq!((good.pop(), good.pop(), good.left()), (Some(0..10), None, 5));
        let mut bad = Halves::new(4, 5);
        while let Some(range) = bad.pop() {
            bad.split(&range);
        }
        assert_eq!(bad.left(), 1);
    }

    /// As many bad rows as the limit are found, wherever they are.
    #[test]
    fn finds_all_up_to_the_limit() {
        for bad in [(0..100).collect(), (0..100).map(|i| i * 10).collect(), (900..1000).collect::<Vec<_>>()] {
            let (good, failed, tries) = search(1000, 100, &bad);
            assert!(failed.iter().cloned().flatten().eq(bad), "{failed:?}");
            assert_eq!(good.into_iter().flatten().count(), 900);
            assert!(tries < 2 * 100 * 5, "{tries}");
        }
    }

    /// Every row is in one range or the other. How long it takes depends on the limit, not on the rows.
    #[test]
    fn stops_at_a_batch_with_more() {
        for max_bad in [0, 1, 7, 100] {
            for bad in [(0..1000).collect(), (0..1000).step_by(2).collect(), (0..=max_bad).collect::<Vec<_>>()] {
                let (good, failed, tries) = search(1000, max_bad, &bad);
                assert!((1..=2 * max_bad + 2).contains(&failed.len()), "{max_bad}: {}", failed.len());
                assert!(tries <= 2 * (max_bad + 1) * 10, "{max_bad}: {tries}");
                let mut rows: Vec<usize> = good.into_iter().chain(failed.clone()).flatten().collect();
                rows.sort_unstable();
                assert!(rows.into_iter().eq(0..1000));
                assert!(bad.iter().all(|row| failed.iter().any(|range| range.contains(row))));
            }
        }
    }
}
