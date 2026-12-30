//! Compares the rows that a commit removed with those it added, by series and bucket, in a limited amount of memory.

use std::collections::HashMap;

use arrow::array::ArrayRef;

use super::{Changes, micros};
use crate::error::Result;
use crate::ranges::{both, floor};

/// How much memory (bytes) the sums take, at most. With more, the buckets get wider.
const MAX_BYTES: usize = 256 << 20;
/// What a series takes besides its keys, and what one of its buckets takes, about: maps have room for more than they
/// hold.
const SERIES_BYTES: usize = 192;
const BUCKET_BYTES: usize = 40;
/// Buckets that are wider than this (µs, about 140 years) don't get fewer.
const WIDEST: i64 = 1 << 52;

/// For each series and bucket, the sum of what tells its rows apart: 0 if the same ones were added and taken away.
pub(super) struct Sums {
    /// The width of the buckets (µs): that of the changes, or a multiple of it.
    width: i64,
    of: HashMap<Box<[u8]>, HashMap<i64, u64>>,
    /// The memory that they take, about, and how much it can be.
    bytes: usize,
    most_bytes: usize,
}

impl Sums {
    /// None yet, by buckets of `width`.
    pub(super) fn new(width: i64) -> Self {
        Self { width, of: HashMap::new(), bytes: 0, most_bytes: MAX_BYTES }
    }

    /// Adds the `hashes` of rows whose columns are the keys of `changes` and then the time, or takes them away if the
    /// rows are `removed`. Returns whether there is room for them: not if there are too many series.
    pub(super) fn add(
        &mut self,
        changes: &Changes,
        columns: &[ArrayRef],
        hashes: &[u64],
        removed: bool,
    ) -> Result<bool> {
        let (time, keys) = changes.split(columns)?;
        let (encoded, times) = (changes.encoded(keys)?, micros(time)?);
        let mut i = 0;
        while i < times.len() {
            let (series, bucket, mut sum) = (encoded.row(i), floor(times[i], self.width), 0u64);
            while i < times.len() && encoded.row(i) == series && floor(times[i], self.width) == bucket {
                sum = sum.wrapping_add(hashes[i]);
                i += 1;
            }
            self.add_sum(series, bucket, if removed { sum.wrapping_neg() } else { sum });
            if self.bytes > self.most_bytes && !self.widen() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn add_sum(&mut self, series: &[u8], bucket: i64, sum: u64) {
        let Some(buckets) = self.of.get_mut(series) else {
            self.of.insert(series.into(), HashMap::from([(bucket, sum)]));
            self.bytes += series.len() + SERIES_BYTES + BUCKET_BYTES;
            return;
        };
        let before = buckets.len();
        let of = buckets.entry(bucket).or_default();
        *of = of.wrapping_add(sum);
        self.bytes += (buckets.len() - before) * BUCKET_BYTES;
    }

    /// Makes the buckets so wide that the sums take at most half of the memory. Returns whether that is possible.
    fn widen(&mut self) -> bool {
        while self.bytes > self.most_bytes / 2 {
            if self.width > WIDEST {
                return false;
            }
            self.width *= 2;
            self.bytes = 0;
            for (series, buckets) in &mut self.of {
                let mut wider: HashMap<i64, u64> = HashMap::new();
                for (bucket, sum) in buckets.iter() {
                    let of = wider.entry(floor(*bucket, self.width)).or_default();
                    *of = of.wrapping_add(*sum);
                }
                self.bytes += series.len() + SERIES_BYTES + wider.len() * BUCKET_BYTES;
                *buckets = wider;
            }
        }
        true
    }

    /// Adds the buckets that have other rows than before to `changes`, and those that `can_tie` has a part of.
    pub(super) fn add_differing(&self, changes: &mut Changes, can_tie: &Changes) {
        for (series, buckets) in &self.of {
            let ties = can_tie.series.get(series);
            for (bucket, sum) in buckets {
                let range = *bucket..bucket.saturating_add(self.width);
                if *sum != 0 || ties.is_some_and(|ties| !both(ties, std::slice::from_ref(&range)).is_empty()) {
                    changes.add_range(series, range);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int32Array, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field};

    use super::*;
    use crate::ranges::one;

    fn none() -> Changes {
        Changes::new(vec![Field::new("device", DataType::Int32, false)], 10).unwrap()
    }

    /// A row for each of `devices` at each of `times`, sorted.
    fn columns(devices: i32, times: i64) -> Vec<ArrayRef> {
        let rows = || (0..devices).flat_map(|d| (-times..times).map(move |t| (d, t * 10)));
        vec![
            Arc::new(Int32Array::from_iter_values(rows().map(|r| r.0))),
            Arc::new(TimestampMicrosecondArray::from_iter_values(rows().map(|r| r.1))),
        ]
    }

    /// The sums after the same rows were removed and added, but for the hash of the last one, with this much memory.
    fn compared(columns: &[ArrayRef], most_bytes: usize) -> Option<Sums> {
        let mut sums = Sums { most_bytes, ..Sums::new(10) };
        let mut hashes: Vec<u64> = (1..=columns[0].len() as u64).collect();
        let mut fit = sums.add(&none(), columns, &hashes, true).unwrap();
        *hashes.last_mut().unwrap() += 1;
        fit = fit && sums.add(&none(), columns, &hashes, false).unwrap();
        fit.then_some(sums)
    }

    #[test]
    fn with_little_memory_buckets_get_wider_and_no_change_is_lost() {
        let columns = columns(3, 500);
        let mut width = 0;
        for most_bytes in [usize::MAX, 40_000, 10_000, 2_000] {
            let sums = compared(&columns, most_bytes).unwrap();
            assert!(sums.bytes <= most_bytes && sums.width > width, "{} bytes of {most_bytes}", sums.bytes);
            width = sums.width;
            let mut changes = none();
            sums.add_differing(&mut changes, &none());
            let start = floor(499 * 10, width);
            assert_eq!(changes.times(), one(start..start + width), "only the bucket of the last row");
            assert_eq!(changes.series.len(), 1);
        }
    }

    #[test]
    fn too_many_series_are_not_compared() {
        assert!(compared(&columns(100, 1), 100 * SERIES_BYTES).is_none());
    }
}
