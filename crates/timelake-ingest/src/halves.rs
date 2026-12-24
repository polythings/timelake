//! Finding the rows at fault when a step fails for many rows at once.

use std::ops::Range;

/// The rows still to try, in order. A range that fails is split until its rows are alone, so `k`
/// bad rows among `n` cost about `2k·log₂(n)` tries.
#[derive(Debug)]
pub(crate) struct Halves(Vec<Range<usize>>);

impl Halves {
    pub(crate) fn of(rows: usize) -> Self {
        let all = 0..rows;
        Self(if all.is_empty() { vec![] } else { Vec::from([all]) })
    }

    /// The next rows to try.
    pub(crate) fn pop(&mut self) -> Option<Range<usize>> {
        self.0.pop()
    }

    /// Tries the halves of `failed` next. False if it is a single row: that is the one at fault.
    pub(crate) fn split(&mut self, failed: &Range<usize>) -> bool {
        if failed.len() < 2 {
            return false;
        }
        let half = failed.start + failed.len() / 2;
        // The later half is below, so that rows stay in order.
        self.0.push(half..failed.end);
        self.0.push(failed.start..half);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_rows_at_fault_and_keeps_the_order() {
        let bad = [2, 3, 9];
        let (mut halves, mut good, mut found) = (Halves::of(10), vec![], vec![]);
        while let Some(range) = halves.pop() {
            if !bad.iter().any(|b| range.contains(b)) {
                good.extend(range);
            } else if !halves.split(&range) {
                found.push(range.start);
            }
        }
        assert_eq!((good, found.as_slice()), (vec![0, 1, 4, 5, 6, 7, 8], &bad[..]));
        assert!(Halves::of(0).pop().is_none());
    }
}
