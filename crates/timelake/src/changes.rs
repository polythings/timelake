//! What changed in a table since some version of it: for each series the times, and times in which any series can have
//! changed. Whatever is derived from the table (a rollup, a metric) computes those again and nothing else.
//!
//! Finding the changes and computing from them are apart: whoever knows what it wrote can say so without reading it back.

mod find;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use arrow::buffer::ScalarBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, TimeUnit, TimestampMicrosecondType};
use arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::ScalarValue;
use datafusion::common::utils::normalize_float_zero;

use crate::error::{Error, Result};
use crate::ranges::{FAR, Ranges, both, contains, floor, insert, merge, subtract, widened};

pub(crate) use find::{Finder, Rewrite, Search};

/// How much memory (bytes) the series and their times take, at most. With more, these times count as changed for all
/// series. A refresh has up to three copies of them.
const MAX_BYTES: usize = 64 << 20;
/// What a series takes besides its keys, about: its place in the map, and two small allocations.
const SERIES_BYTES: usize = 128;
/// What one more range takes, about: a list has room for up to twice as many.
const RANGE_BYTES: usize = 32;

/// Series, and the times in which each changed, in whole buckets.
pub(crate) struct Changes {
    /// The columns that name a series.
    keys: Vec<Field>,
    converter: RowConverter,
    /// The width of the buckets (µs).
    width: i64,
    /// Any series can have changed in these.
    everywhere: Ranges,
    series: HashMap<Box<[u8]>, Ranges>,
    /// The memory that the series take, about, and how much it can be.
    bytes: usize,
    most_bytes: usize,
}

impl std::fmt::Debug for Changes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keys: Vec<_> = self.keys.iter().map(Field::name).collect();
        let (n, width, all) = (self.series.len(), self.width, &self.everywhere);
        write!(f, "{n} series by {keys:?} per {width} µs, all in {all:?}")
    }
}

/// For each series and bucket, the sum of what tells its rows apart: 0 if the same ones were added and taken away.
type Sums = HashMap<Box<[u8]>, HashMap<i64, u64>>;

/// The encoded keys of some rows. Without key columns, all rows are of one series.
struct Encoded(Option<Rows>);

impl Encoded {
    fn row(&self, i: usize) -> &[u8] {
        self.0.as_ref().map_or(&[], |rows| rows.row(i).data())
    }
}

impl Changes {
    /// None yet, of series with the columns `keys`, in buckets of `width`.
    pub(crate) fn new(keys: Vec<Field>, width: i64) -> Result<Self> {
        let converter = RowConverter::new(keys.iter().map(|k| SortField::new(k.data_type().clone())).collect())?;
        let series = HashMap::new();
        Ok(Self { keys, converter, width, everywhere: vec![], series, bytes: 0, most_bytes: MAX_BYTES })
    }

    /// The same, for what has to be exact: its ranges stay apart, however many there are.
    pub(crate) fn exact(keys: Vec<Field>, width: i64) -> Result<Self> {
        Ok(Self { most_bytes: usize::MAX, ..Self::new(keys, width)? })
    }

    /// None, with the same columns and buckets.
    pub(crate) fn none(&self) -> Result<Self> {
        Ok(Self { most_bytes: self.most_bytes, ..Self::new(self.keys.clone(), self.width)? })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.everywhere.is_empty() && self.series.is_empty()
    }

    pub(crate) fn width(&self) -> i64 {
        self.width
    }

    /// The names of the columns that name a series.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &str> {
        self.keys.iter().map(|k| k.name().as_str())
    }

    /// Any series can have changed in `times`.
    pub(crate) fn add_everywhere(&mut self, times: &[Range<i64>]) {
        self.everywhere = merge([std::mem::take(&mut self.everywhere), widened(times, self.width)].concat());
    }

    /// The rows of `rows` changed, whose columns are the keys and then the time.
    pub(crate) fn add(&mut self, rows: &RecordBatch) -> Result<()> {
        let (time, keys) = self.split(rows.columns())?;
        let (encoded, times) = (self.encoded(keys)?, micros(time)?);
        let mut i = 0;
        while i < rows.num_rows() {
            // Files are sorted by series and time, so most rows are in the bucket of the one before or the next.
            let (series, start) = (encoded.row(i), floor(times[i], self.width));
            let mut range = start..start.saturating_add(self.width);
            while i < rows.num_rows() && encoded.row(i) == series && (range.start..=range.end).contains(&times[i]) {
                range.end = range.end.max(floor(times[i], self.width).saturating_add(self.width));
                i += 1;
            }
            self.add_range(series, range);
        }
        Ok(())
    }

    /// Adds the `hashes` of rows whose columns are the keys and then the time to `sums`, by buckets of `width`, or takes
    /// them away if the rows are `removed`.
    fn sum(&self, columns: &[ArrayRef], hashes: &[u64], removed: bool, width: i64, sums: &mut Sums) -> Result<()> {
        let (time, keys) = self.split(columns)?;
        let (encoded, times) = (self.encoded(keys)?, micros(time)?);
        let mut i = 0;
        while i < times.len() {
            let (series, bucket, mut sum) = (encoded.row(i), floor(times[i], width), 0u64);
            while i < times.len() && encoded.row(i) == series && floor(times[i], width) == bucket {
                sum = sum.wrapping_add(hashes[i]);
                i += 1;
            }
            if !sums.contains_key(series) {
                sums.insert(series.into(), HashMap::new());
            }
            let of = sums.get_mut(series).map(|buckets| buckets.entry(bucket).or_default());
            if let Some(of) = of {
                *of = if removed { of.wrapping_sub(sum) } else { of.wrapping_add(sum) };
            }
        }
        Ok(())
    }

    /// Adds the buckets of `width` in `sums` that have other rows than before, and those that `can_tie` has a part of.
    fn add_differing(&mut self, sums: &Sums, width: i64, can_tie: &Self) {
        for (series, buckets) in sums {
            let ties = can_tie.series.get(series);
            for (bucket, sum) in buckets {
                let range = *bucket..bucket.saturating_add(width);
                if *sum != 0 || ties.is_some_and(|ties| !both(ties, std::slice::from_ref(&range)).is_empty()) {
                    self.add_range(series, range);
                }
            }
        }
    }

    /// Adds what changed in a table with at least these keys, and buckets that these are made of.
    pub(crate) fn add_all(&mut self, more: &Self) -> Result<()> {
        self.add_everywhere(&more.everywhere);
        let (names, values): (Vec<_>, _) = (more.keys().collect(), more.values()?);
        let of = |name: &str| {
            let i = names.iter().position(|n| *n == name);
            i.map(|i| Arc::clone(&values[i])).ok_or_else(|| Error::invalid(format!("no changes by {name}")))
        };
        let encoded = self.encoded(&self.keys().map(of).collect::<Result<Vec<_>>>()?)?;
        for (i, ranges) in more.series.values().enumerate() {
            for range in widened(ranges, self.width) {
                self.add_range(encoded.row(i), range);
            }
        }
        Ok(())
    }

    fn add_range(&mut self, series: &[u8], range: Range<i64>) {
        if let Some(ranges) = self.series.get_mut(series) {
            let before = ranges.len();
            insert(ranges, range);
            self.bytes = (self.bytes + ranges.len() * RANGE_BYTES).saturating_sub(before * RANGE_BYTES);
        } else {
            self.series.insert(series.into(), vec![range]);
            self.bytes += series.len() + SERIES_BYTES;
        }
        if self.bytes > self.most_bytes {
            self.everywhere = self.times();
            self.series = HashMap::new();
            self.bytes = 0;
        }
    }

    /// All times in which something changed.
    pub(crate) fn times(&self) -> Ranges {
        merge(self.everywhere.iter().chain(self.series.values().flatten()).cloned().collect())
    }

    /// The times in which any series can have changed.
    pub(crate) fn everywhere(&self) -> &[Range<i64>] {
        &self.everywhere
    }

    /// How many series changed, by time, where only some did.
    pub(crate) fn series_by_time(&self) -> Vec<(Range<i64>, usize)> {
        let mut steps: BTreeMap<i64, (usize, usize)> = BTreeMap::new();
        for ranges in self.series.values() {
            for r in subtract(ranges, &self.everywhere) {
                steps.entry(r.start).or_default().0 += 1;
                steps.entry(r.end).or_default().1 += 1;
            }
        }
        let (mut out, mut last, mut n) = (vec![], None, 0);
        for (time, (begin, end)) in steps {
            out.extend(last.filter(|_| n > 0).map(|last| (last..time, n)));
            n = n + begin - end;
            last = Some(time);
        }
        out
    }

    /// Those in `times`, which begin and end with a bucket.
    pub(crate) fn within(&self, times: &[Range<i64>]) -> Result<Self> {
        let mut out = self.none()?;
        out.everywhere = both(&self.everywhere, times);
        let series = self.series.iter().map(|(key, ranges)| (key.clone(), both(ranges, times)));
        out.series = series.filter(|(_, ranges)| !ranges.is_empty()).collect();
        out.bytes = out.series.iter().map(|(key, ranges)| bytes_of(key, ranges)).sum();
        Ok(out)
    }

    /// Leaves out what is before `from`, which begins a bucket.
    pub(crate) fn starting_at(mut self, from: i64) -> Self {
        let times = from..FAR;
        let times = std::slice::from_ref(&times);
        self.everywhere = both(&self.everywhere, times);
        self.series.retain(|_, ranges| {
            if ranges.first().is_some_and(|first| first.start < from) {
                *ranges = both(ranges, times);
            }
            !ranges.is_empty()
        });
        self.bytes = self.series.iter().map(|(key, ranges)| bytes_of(key, ranges)).sum();
        self
    }

    /// The key columns of the series.
    fn values(&self) -> Result<Vec<ArrayRef>> {
        if self.keys.is_empty() {
            return Ok(vec![]);
        }
        let parser = self.converter.parser();
        Ok(self.converter.convert_rows(self.series.keys().map(|key| parser.parse(key)))?)
    }

    /// The values that each key column has in the series that changed, to find their files by. Without those columns that
    /// have more than `most`, or a null, or that are floats, and without any if all series can have changed.
    pub(crate) fn few_values(&self, most: usize) -> Result<Vec<(&str, Vec<ScalarValue>)>> {
        if !self.everywhere.is_empty() {
            return Ok(vec![]);
        }
        let mut out = vec![];
        for (key, column) in self.keys().zip(self.values()?) {
            // Files can have the other zero.
            if column.data_type().is_floating() {
                continue;
            }
            let mut values = HashSet::new();
            for i in 0..column.len() {
                if values.len() > most || column.is_null(i) {
                    break;
                }
                values.insert(ScalarValue::try_from_array(&column, i)?);
            }
            if values.len() <= most && column.null_count() == 0 {
                out.push((key, values.into_iter().collect()));
            }
        }
        Ok(out)
    }

    /// Which rows are in the changed times of their series: `columns` are the keys and then the time.
    pub(crate) fn contain(&self, columns: &[ArrayRef]) -> Result<BooleanArray> {
        let (time, keys) = self.split(columns)?;
        let (encoded, times) = (self.encoded(keys)?, micros(time)?);
        let mut last: Option<(&[u8], Option<&Ranges>)> = None;
        let is_in = |i: usize| {
            let series = encoded.row(i);
            let ranges = match last {
                Some((of, ranges)) if of == series => ranges,
                _ => self.series.get(series),
            };
            last = Some((series, ranges));
            Some(ranges.is_some_and(|ranges| contains(ranges, times[i])) || contains(&self.everywhere, times[i]))
        };
        Ok((0..times.len()).map(is_in).collect())
    }

    fn split<'a>(&self, columns: &'a [ArrayRef]) -> Result<(&'a ArrayRef, &'a [ArrayRef])> {
        let split = columns.split_last().filter(|(_, keys)| keys.len() == self.keys.len());
        split.ok_or_else(|| Error::invalid("changed rows need the keys and the time"))
    }

    fn encoded(&self, keys: &[ArrayRef]) -> Result<Encoded> {
        if keys.is_empty() {
            return Ok(Encoded(None));
        }
        let fitted = keys.iter().zip(&self.keys).map(|(key, field)| fitted(key, field.data_type()));
        Ok(Encoded(Some(self.converter.convert_columns(&fitted.collect::<Result<Vec<_>>>()?)?)))
    }
}

/// About how much memory a series takes.
fn bytes_of(key: &[u8], ranges: &Ranges) -> usize {
    key.len() + SERIES_BYTES + ranges.len().saturating_sub(1) * RANGE_BYTES
}

/// `column` with this type: a file from before the column was widened, or a dictionary. Of floats, `-0.0` and `0.0` are
/// the same series, as in `GROUP BY`.
fn fitted(column: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let column = if column.data_type() == to { column.clone() } else { cast(column, to)? };
    Ok(normalize_float_zero(&column))
}

/// Times in microseconds. Those of buckets that were just computed are in nanoseconds.
fn micros(time: &ArrayRef) -> Result<ScalarBuffer<i64>> {
    let time = match time.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => Arc::clone(time),
        DataType::Timestamp(_, zone) => cast(time, &DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))?,
        other => return Err(Error::invalid(format!("changed rows need a time, not {other}"))),
    };
    if time.null_count() > 0 {
        return Err(Error::invalid("changed rows need a time"));
    }
    Ok(time.as_primitive::<TimestampMicrosecondType>().values().clone())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use arrow::array::{Int32Array, StringArray, TimestampMicrosecondArray};
    use lakekit_core::{Rng, SeededRng};

    use super::*;

    /// A device, a site that can be missing, and a time.
    type Row = (i32, Option<&'static str>, i64);

    fn fields() -> Vec<Field> {
        vec![Field::new("device", DataType::Int32, false), Field::new("site", DataType::Utf8, true)]
    }

    fn batch(rows: &[Row]) -> RecordBatch {
        let columns: [(&str, ArrayRef); 3] = [
            ("device", Arc::new(rows.iter().map(|r| Some(r.0)).collect::<Int32Array>())),
            ("site", Arc::new(rows.iter().map(|r| r.1).collect::<StringArray>())),
            ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.2)))),
        ];
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, c)| (name, c, true))).unwrap()
    }

    /// All rows there are.
    fn all() -> Vec<Row> {
        let sites = [None, Some(""), Some("a")];
        (0..3).flat_map(|d| sites.into_iter().flat_map(move |s| (-20..20).map(move |t| (d, s, t)))).collect()
    }

    fn found(changes: &Changes) -> BTreeSet<Row> {
        let all = all();
        let is_in = changes.contain(batch(&all).columns()).unwrap();
        all.into_iter().zip(is_in.iter()).filter(|(_, is_in)| *is_in == Some(true)).map(|(row, _)| row).collect()
    }

    /// Buckets that were just computed have theirs in nanoseconds.
    #[test]
    fn times_can_have_another_unit() {
        for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            let rows = batch(&[(1, None, 0), (1, None, 5_000_000), (2, None, 0)]);
            let mut columns = rows.columns().to_vec();
            columns[2] = cast(&columns[2], &DataType::Timestamp(unit, None)).unwrap();
            let mut changes = Changes::new(fields(), 2_000_000).unwrap();
            changes.add(&batch(&[(1, None, 1_000_000)])).unwrap();
            let is_in = changes.contain(&columns).unwrap();
            assert_eq!(is_in.iter().collect::<Vec<_>>(), [Some(true), Some(false), Some(false)], "{unit:?}");
        }
    }

    /// Against the plain set of rows that share the series and the bucket of a changed one.
    #[test]
    fn changes_are_the_buckets_of_the_series_with_changed_rows() {
        for seed in 0..200 {
            let mut random = SeededRng::new(seed);
            let mut below = |n: usize| usize::try_from(random.next_u64()).unwrap_or(usize::MAX) % n;
            let (all, mut changes, mut rows) = (all(), Changes::new(fields(), 2).unwrap(), vec![]);
            for _ in 0..below(4) {
                let mut new: Vec<Row> = (0..below(20)).map(|_| all[below(all.len())]).collect();
                if below(2) == 0 {
                    new.sort_unstable();
                }
                changes.add(&batch(&new)).unwrap();
                rows.extend(new);
            }
            let anywhere = (below(2) == 0).then(|| i64::try_from(below(20)).unwrap());
            changes.add_everywhere(&anywhere.map(|t| t..t + 1).into_iter().collect::<Vec<_>>());
            let is_in = |r: &Row| {
                rows.iter().any(|c| (c.0, c.1) == (r.0, r.1) && floor(c.2, 2) == floor(r.2, 2))
                    || anywhere.is_some_and(|t| floor(t, 2) == floor(r.2, 2))
            };
            let expected: BTreeSet<_> = all.iter().filter(|r| is_in(r)).copied().collect();
            assert_eq!(found(&changes), expected, "{seed}");
            // For a table that only the site tells apart, or nothing, by wider buckets.
            for (keys, width) in [(vec![fields().remove(1)], 4), (vec![], 8)] {
                let mut coarser = Changes::new(keys.clone(), width).unwrap();
                coarser.add_all(&changes).unwrap();
                let columns = if keys.is_empty() { vec![2] } else { vec![1, 2] };
                let is_in = coarser.contain(batch(&all).project(&columns).unwrap().columns()).unwrap();
                for (r, is_in) in all.iter().zip(is_in.iter()) {
                    let same = |c: &Row| (keys.is_empty() || c.1 == r.1) && floor(c.2, width) == floor(r.2, width);
                    let expected =
                        rows.iter().any(same) || anywhere.is_some_and(|t| floor(t, width) == floor(r.2, width));
                    assert_eq!(is_in, Some(expected), "{seed}: {r:?} by {width}");
                }
            }

            // A part of the time, and how many series changed in it.
            let part = [-8..0, 8..12];
            let within = changes.within(&part).unwrap();
            let of_part = found(&changes).into_iter().filter(|r| contains(&part, r.2)).collect();
            assert_eq!(found(&within), of_part, "{seed}");
            for (times, n) in changes.series_by_time() {
                for t in times {
                    let series: BTreeSet<_> = rows.iter().filter(|r| floor(r.2, 2) == floor(t, 2)).collect();
                    let series: BTreeSet<_> = series.into_iter().map(|r| (r.0, r.1)).collect();
                    assert_eq!(n, series.len(), "{seed} at {t}");
                }
            }
        }
    }

    #[test]
    fn too_much_memory_counts_for_all_series() {
        let mut changes = Changes::new(fields(), 1).unwrap();
        // Two series, one with a second range.
        changes.most_bytes = 2 * (SERIES_BYTES + RANGE_BYTES) + 8;
        changes.add(&batch(&[(1, None, 0), (1, None, 1), (1, None, 5), (2, None, 5)])).unwrap();
        assert_eq!((changes.everywhere().len(), changes.series.len()), (0, 2));
        changes.add(&batch(&[(2, None, 9)])).unwrap();
        assert_eq!((changes.everywhere(), changes.series.len()), (&[0..2, 5..6, 9..10][..], 0));
        assert_eq!(found(&changes).len(), 4 * 9);
    }

    #[test]
    fn values_to_find_files_by_leave_out_what_they_cannot_say() {
        let mut changes = Changes::new(fields(), 1).unwrap();
        changes.add(&batch(&[(1, Some("a"), 0), (2, Some("a"), 1)])).unwrap();
        let names = |changes: &Changes, most| -> Vec<String> {
            changes.few_values(most).unwrap().iter().map(|(name, _)| (*name).to_string()).collect()
        };
        assert_eq!(names(&changes, 2), ["device", "site"]);
        assert_eq!(names(&changes, 1), ["site"]);
        changes.add(&batch(&[(1, None, 0)])).unwrap();
        assert_eq!(names(&changes, 2), ["device"]);
        changes.add_everywhere(&[0..1; 1]);
        assert_eq!(names(&changes, 2), Vec::<String>::new());
    }
}
