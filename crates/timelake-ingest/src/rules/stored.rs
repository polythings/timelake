//! A batch that was sent again, as the table has it.
//!
//! The rows that are made of it now can be others than those that the table has: a record without a
//! time gets that of its arrival, and a processor can join a lake table that has changed since. The
//! rules are about what is in the table. But the table keeps its rows sorted, and rules go by the
//! order in which rows arrived, which is that of the records as they were sent.
//!
//! The table has a batch's own rows as long as the snapshot of its commit, also after their files were compacted. After
//! that, they can't be told from others with the same series and time.

use std::collections::{BTreeMap, HashMap};

use timelake::arrow::array::{BooleanArray, RecordBatch};
use timelake::arrow::compute::{filter_record_batch, interleave_record_batch};
use timelake::arrow::error::ArrowError;

use super::Rules;
use super::located::Located;
use crate::stats::add;

impl Rules {
    /// The rows of `sent` that are in `stored`, in the order of `sent`, with the values they have in
    /// `stored`. Rows of `stored` whose time isn't in `sent` are put where the first row of their series is
    /// that `stored` doesn't have, and at the end if there is none.
    pub(super) fn found_again(
        &self,
        sent: &[RecordBatch],
        stored: &[RecordBatch],
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let rows = sent.iter().chain(stored).map(|rows| self.in_schema(rows)).collect::<Result<Vec<_>, _>>()?;
        let located = Located::new(&rows, &self.groupings[0], self.time)?;
        let order = as_stored(&located, sent.iter().map(RecordBatch::num_rows).sum());
        if order.is_empty() {
            return Ok(vec![]);
        }
        let places: Vec<_> = rows
            .iter()
            .enumerate()
            .flat_map(|(batch, rows)| (0..rows.num_rows()).map(move |row| (batch, row)))
            .collect();
        let order: Vec<_> = order.into_iter().map(|row| places[row]).collect();
        Ok(vec![interleave_record_batch(&rows.iter().collect::<Vec<_>>(), &order)?])
    }

    /// `sent` without the rows that have the time of their arrival, `received_at` (µs). The table has them with the
    /// time of their first arrival, and nobody can tell any more which one that is. The others brought their time, and
    /// are looked at as they are here.
    pub(super) fn with_times_of_their_own(
        &self,
        sent: &[RecordBatch],
        received_at: i64,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let mut left_out = 0;
        let mut kept = vec![];
        for rows in sent {
            let rows = self.in_schema(rows)?;
            let times = Located::new(std::slice::from_ref(&rows), &[], self.time)?.times;
            let own = BooleanArray::from_iter(times.iter().map(|time| Some(*time != Some(received_at))));
            left_out += own.false_count();
            kept.push(filter_record_batch(&rows, &own)?);
        }
        if left_out > 0 {
            tracing::warn!(
                pipeline = %self.counters.pipeline, table = %self.source,
                "the rules don't look at {left_out} rows without a time of their own: their batch was sent again after \
                 the table's history had lost its commit, so nobody can tell which times they have in the table. If the \
                 rules hadn't seen them the first time, an event is missing"
            );
            add(&self.counters.rule_unknown_times, left_out);
        }
        Ok(kept)
    }
}

/// The rows to look at. The first `sent` rows of `located` are those that were sent, and the others are
/// the stored ones.
fn as_stored(located: &Located, sent: usize) -> Vec<usize> {
    let of = |row: usize| (located.series[row], located.times[row]);
    let mut times_sent: HashMap<_, usize> = HashMap::new();
    for row in 0..sent {
        *times_sent.entry(of(row)).or_default() += 1;
    }
    let stored: HashMap<_, _> = (sent..located.times.len()).map(|row| (of(row), row)).collect();
    let mut others: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (key, row) in &stored {
        if !times_sent.contains_key(key) {
            others.entry(key.0).or_default().push(*row);
        }
    }
    for rows in others.values_mut() {
        rows.sort_unstable_by_key(|row| located.times[*row]);
    }
    let mut order = vec![];
    for row in 0..sent {
        match stored.get(&of(row)) {
            // The table has the last one of these. The rules look at the first, as they do at any time.
            Some(_) if times_sent[&of(row)] > 1 => order.push(row),
            Some(stored) => order.push(*stored),
            None => order.extend(others.remove(&of(row).0).into_iter().flatten()),
        }
    }
    order.extend(others.into_values().flatten());
    order
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows by series and time.
    fn order(sent: &[(usize, i64)], stored: &[(usize, i64)]) -> Vec<usize> {
        let (series, times) = sent.iter().chain(stored).map(|(series, time)| (*series, Some(*time))).unzip();
        as_stored(&Located { series, times, ..Located::default() }, sent.len())
    }

    #[test]
    fn rows_that_are_stored_keep_the_order_in_which_they_were_sent() {
        assert_eq!(order(&[(0, 5), (1, 9), (0, 4)], &[(0, 4), (0, 5), (1, 9)]), [4, 5, 3]);
        // Of two rows with one time, the table has the last one.
        assert_eq!(order(&[(0, 5), (0, 4), (0, 5)], &[(0, 4), (0, 5)]), [0, 3, 2]);
        // It has never had the second row.
        assert_eq!(order(&[(0, 5), (0, 6)], &[(0, 5)]), [2]);
    }

    #[test]
    fn rows_with_the_time_of_their_arrival_take_the_place_of_those_sent_again() {
        // Both devices sent a row without a time, which arrived at 100, and again at 200.
        let sent = [(0, 90), (1, 200), (0, 200), (0, 95), (1, 150)];
        let stored = [(0, 90), (0, 95), (0, 100), (1, 100), (1, 150)];
        assert_eq!(order(&sent, &stored), [5, 8, 7, 6, 9]);
        // Rows of series that weren't sent this time, since a processor names them in another way.
        assert_eq!(order(&[(0, 1)], &[(2, 7), (2, 6), (1, 8)]), [3, 2, 1]);
        assert_eq!(order(&[(0, 1)], &[]), [0_usize; 0]);
        assert_eq!(order(&[], &[(0, 1)]), [0]);
    }
}
