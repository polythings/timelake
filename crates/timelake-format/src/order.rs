//! The order of rows by their key.
//!
//! An append has a few series with many readings each, which mostly come in the order of their time. Comparing rows with
//! each other makes little of that. [`stable_order`] numbers the values of the key's first columns instead, such as the
//! series, and puts the rows into a bucket for each combination, in the order of the input. In a bucket, only the rest
//! of the key counts, such as the time, and most buckets are in its order already.
//!
//! A column with few rows per value isn't worth its numbers. Its rows are sorted by as much of the values as fits into
//! 64 bits, and compared where that is the same. Rows with a key of another type, such as a decimal, are compared.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::Hash;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, UInt32Array};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_ord::sort::{LexicographicalComparator, SortColumn, lexsort_to_indices};
use arrow_schema::{ArrowError, DataType};

use crate::rows::ASCENDING;

/// Fewer rows than these are compared: the rest has a fixed cost.
const FEW_ROWS: usize = 128;
/// A column's values are numbered if each has this many rows on average. The distinct ones are sorted, after all.
const ROWS_PER_VALUE: usize = 8;
/// Numbers up to this are used as they are, and up to the number of rows.
const SMALL: usize = 1 << 12;
/// Values that are the same in this many bytes are compared.
const MOST_BYTES: usize = 64;

/// Row indices that sort by `keys` (ascending, nulls first), keeping the order of the input among equal keys. `None` if
/// the rows are in that order already.
pub fn stable_order(keys: &[ArrayRef], rows: usize) -> Result<Option<UInt32Array>, ArrowError> {
    if keys.is_empty() || rows < 2 {
        return Ok(None);
    }
    let by = comparator(keys)?;
    if (1..rows).all(|row| by.compare(row - 1, row).is_le()) {
        return Ok(None);
    }
    if rows < FEW_ROWS {
        return compared(keys, rows).map(Some);
    }
    match keys.iter().map(Column::new).collect::<Option<Vec<_>>>() {
        Some(columns) => Ok(Some(Plan::new(columns, rows)?.order(rows).into())),
        None => compared(keys, rows).map(Some),
    }
}

/// The order by comparing rows column by column.
pub fn compared(keys: &[ArrayRef], rows: usize) -> Result<UInt32Array, ArrowError> {
    let mut columns = sort_columns(keys);
    let places = UInt32Array::from_iter_values(0..count(rows));
    columns.push(SortColumn { values: std::sync::Arc::new(places), options: None });
    lexsort_to_indices(&columns, None)
}

fn sort_columns(keys: &[ArrayRef]) -> Vec<SortColumn> {
    keys.iter().map(|k| SortColumn { values: k.clone(), options: Some(ASCENDING) }).collect()
}

fn comparator(keys: &[ArrayRef]) -> Result<LexicographicalComparator, ArrowError> {
    LexicographicalComparator::try_new(&sort_columns(keys))
}

/// Rows are counted with 32 bits, as an index into them is one. The callers check that.
fn count(rows: usize) -> u32 {
    u32::try_from(rows).expect("at most 2^32 rows")
}

/// How the key's columns are used.
struct Plan<'a> {
    /// The first columns, some of them joined.
    buckets: Vec<Codes>,
    rest: Rest<'a>,
}

/// Numbers in place of a column's values, in the same order, and all below `size`.
struct Codes {
    codes: Vec<u32>,
    size: usize,
}

/// The key's other columns.
enum Rest<'a> {
    Nothing,
    /// As one number for each row.
    Packed(Vec<u64>),
    /// As a number for each row, which leaves some of it out.
    Partly(Vec<u64>, LexicographicalComparator),
    /// With text or bytes as the next column.
    Bytes(Bytes<'a>, LexicographicalComparator),
}

impl<'a> Plan<'a> {
    fn new(mut columns: Vec<Column<'a>>, rows: usize) -> Result<Self, ArrowError> {
        columns.retain(|column| column.size() != Some(1));
        let mut buckets: Vec<Codes> = vec![];
        let mut columns = columns.into_iter();
        while let Some(column) = columns.next() {
            let Some(codes) = column.codes(rows, columns.len() == 0) else {
                let rest: Vec<_> = std::iter::once(column).chain(columns).collect();
                return Ok(Self { buckets, rest: Rest::new(rest, rows)? });
            };
            match buckets.last_mut() {
                Some(last) if last.size.saturating_mul(codes.size) <= rows.max(SMALL) => last.join(&codes),
                _ => buckets.push(codes),
            }
        }
        Ok(Self { buckets, rest: Rest::Nothing })
    }

    fn order(&self, rows: usize) -> Vec<u32> {
        let mut order: Vec<u32> = (0..count(rows)).collect();
        for column in self.buckets.iter().rev() {
            order = column.scattered(&order);
        }
        let mut pairs = vec![];
        let same = |a: &u32, b: &u32| self.buckets.iter().all(|column| column.of(*a) == column.of(*b));
        if !matches!(self.rest, Rest::Nothing) {
            order.chunk_by_mut(same).for_each(|bucket| self.rest.sort(bucket, &mut pairs));
        }
        order
    }
}

impl Codes {
    fn of(&self, row: u32) -> u32 {
        self.codes[row as usize]
    }

    /// Makes one column of this one and the `next`.
    fn join(&mut self, next: &Self) {
        let size = count(next.size);
        self.codes.iter_mut().zip(&next.codes).for_each(|(code, next)| *code = *code * size + next);
        self.size *= next.size;
    }

    /// `rows` by their code, in the same order among equal ones.
    fn scattered(&self, rows: &[u32]) -> Vec<u32> {
        let mut places = vec![0_u32; self.size + 1];
        self.codes.iter().for_each(|code| places[*code as usize + 1] += 1);
        let mut end = 0;
        for place in &mut places {
            end += *place;
            *place = end;
        }
        let mut order = vec![0; rows.len()];
        for row in rows {
            let place = &mut places[self.of(*row) as usize];
            order[*place as usize] = *row;
            *place += 1;
        }
        order
    }
}

impl<'a> Rest<'a> {
    fn new(columns: Vec<Column<'a>>, rows: usize) -> Result<Self, ArrowError> {
        if let Some(packed) = packed(&columns, rows) {
            return Ok(Self::Packed(packed));
        }
        let by = comparator(&columns.iter().map(|column| column.array.clone()).collect::<Vec<_>>())?;
        let some = (1..columns.len()).rev().find_map(|n| packed(&columns[..n], rows));
        Ok(match (some, columns.into_iter().next().map(|column| column.values)) {
            (Some(some), _) => Self::Partly(some, by),
            (None, Some(Values::Bytes(bytes))) => Self::Bytes(bytes, by),
            (None, _) => Self::Partly(vec![0; rows], by),
        })
    }

    /// Sorts the rows of a bucket, which are in the order of the input.
    fn sort(&self, bucket: &mut [u32], pairs: &mut Vec<(u64, u32)>) {
        match self {
            Self::Nothing => {}
            Self::Packed(keys) => {
                if !bucket.is_sorted_by_key(|row| keys[*row as usize]) {
                    sort_by_number(bucket, pairs, |row| keys[row as usize], |_, _| Ordering::Equal);
                }
            }
            Self::Partly(keys, by) => {
                sort_by_number(bucket, pairs, |row| keys[row as usize], |a, b| by.compare(a as usize, b as usize));
            }
            Self::Bytes(bytes, by) => bytes.sort(bucket, pairs, 0, by),
        }
    }
}

/// Sorts `rows` by their `number`, then by `next`, and then by their place in the input.
fn sort_by_number(
    rows: &mut [u32],
    pairs: &mut Vec<(u64, u32)>,
    number: impl Fn(u32) -> u64,
    next: impl Fn(u32, u32) -> Ordering,
) {
    pairs.clear();
    pairs.extend(rows.iter().map(|row| (number(*row), *row)));
    pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| next(a.1, b.1)).then(a.1.cmp(&b.1)));
    rows.iter_mut().zip(pairs).for_each(|(row, pair)| *row = pair.1);
}

/// `columns` as one number for each row, if 64 bits are enough.
fn packed(columns: &[Column<'_>], rows: usize) -> Option<Vec<u64>> {
    let sizes = columns.iter().map(Column::size).collect::<Option<Vec<_>>>()?;
    let all = sizes.iter().try_fold(1_u128, |all, size| all.checked_mul((*size).into()))?;
    if all > 1 << 64 {
        return None;
    }
    let mut packed = vec![0_u64; rows];
    for (column, size) in columns.iter().zip(sizes) {
        column.each(|row, code| packed[row] = packed[row].wrapping_mul(size).wrapping_add(code));
    }
    Some(packed)
}

/// A column of the key.
struct Column<'a> {
    array: &'a ArrayRef,
    nulls: Option<&'a NullBuffer>,
    values: Values<'a>,
}

enum Values<'a> {
    /// Whole numbers in the order of the values, the smallest, and the largest.
    I32(ScalarBuffer<i32>, i64, i64),
    I64(ScalarBuffer<i64>, i64, i64),
    Bytes(Bytes<'a>),
}

impl<'a> Column<'a> {
    /// `None` for a type that isn't handled here.
    fn new(array: &'a ArrayRef) -> Option<Self> {
        use DataType as T;
        let nulls = array.nulls().filter(|nulls| nulls.null_count() > 0);
        let whole = || (array.to_data().buffers()[0].clone(), array.offset(), array.len());
        let narrow = |values: ScalarBuffer<i32>| {
            let (min, max) = limits(&values, nulls);
            Values::I32(values, min, max)
        };
        let wide = |values: ScalarBuffer<i64>| {
            let (min, max) = limits(&values, nulls);
            Values::I64(values, min, max)
        };
        let bytes = |lengths, all| Values::Bytes(Bytes { nulls, lengths, all });
        let values = match array.data_type() {
            T::Boolean => narrow(array.as_boolean().values().iter().map(i32::from).collect()),
            T::Int32 | T::Date32 => {
                let (values, offset, len) = whole();
                narrow(ScalarBuffer::new(values, offset, len))
            }
            T::Int64 | T::Timestamp(..) => {
                let (values, offset, len) = whole();
                wide(ScalarBuffer::new(values, offset, len))
            }
            T::Float64 => wide(array.as_primitive::<Float64Type>().values().iter().map(|v| total_order(*v)).collect()),
            T::Utf8 => {
                let array = array.as_string::<i32>();
                bytes(Lengths::Ends(array.value_offsets()), array.value_data())
            }
            T::Binary => {
                let array = array.as_binary::<i32>();
                bytes(Lengths::Ends(array.value_offsets()), array.value_data())
            }
            T::FixedSizeBinary(_) => {
                let array = array.as_fixed_size_binary();
                bytes(Lengths::Each(usize::try_from(array.value_length()).ok()?), array.value_data())
            }
            _ => return None,
        };
        Some(Self { array, nulls, values })
    }

    /// All codes of a column of numbers are below this. A null has the code 0.
    fn size(&self) -> Option<u64> {
        let (Values::I32(_, min, max) | Values::I64(_, min, max)) = &self.values else { return None };
        max.abs_diff(*min).checked_add(1 + u64::from(self.nulls.is_some()))
    }

    /// Whether the codes of the numbers can be used as they are.
    fn is_small(&self, rows: usize) -> bool {
        self.size().is_some_and(|size| size <= rows.max(SMALL) as u64)
    }

    /// Calls `f` with the code of each row's number.
    fn each(&self, f: impl FnMut(usize, u64)) {
        match &self.values {
            Values::I32(values, min, _) => self.each_of(values, *min, f),
            Values::I64(values, min, _) => self.each_of(values, *min, f),
            Values::Bytes(_) => {}
        }
    }

    fn each_of<T: Copy + Into<i64>>(&self, values: &[T], min: i64, mut f: impl FnMut(usize, u64)) {
        let code = |value: T| value.into().wrapping_sub(min).cast_unsigned();
        match self.nulls {
            None => values.iter().enumerate().for_each(|(row, value)| f(row, code(*value))),
            Some(nulls) => values.iter().zip(nulls).enumerate().for_each(|(row, (value, valid))| {
                f(row, if valid { code(*value) + 1 } else { 0 });
            }),
        }
    }

    /// The column as numbers, or `None` if it has too few rows per value, as the time has: it's the last column that
    /// matters, so its values aren't even tried.
    fn codes(&self, rows: usize, is_last: bool) -> Option<Codes> {
        if self.is_small(rows) {
            let mut codes = vec![0; rows];
            self.each(|row, code| codes[row] = u32::try_from(code).expect("a small number"));
            return Some(Codes { codes, size: usize::try_from(self.size()?).ok()? });
        }
        let valid = |row: usize| self.nulls.is_none_or(|nulls| nulls.is_valid(row));
        match &self.values {
            Values::I32(..) | Values::I64(..) if is_last => None,
            Values::I32(values, ..) => numbered(rows, |row| valid(row).then(|| values[row])),
            Values::I64(values, ..) => numbered(rows, |row| valid(row).then(|| values[row])),
            Values::Bytes(bytes) => numbered(rows, |row| valid(row).then(|| bytes.of(row))),
        }
    }
}

/// The smallest and the largest value.
fn limits<T: Copy + Ord + Into<i64>>(values: &[T], nulls: Option<&NullBuffer>) -> (i64, i64) {
    let limits = match nulls {
        None => values.iter().min().zip(values.iter().max()),
        Some(nulls) => {
            let valid = || nulls.valid_indices().map(|row| &values[row]);
            valid().min().zip(valid().max())
        }
    };
    limits.map_or((0, 0), |(min, max)| ((*min).into(), (*max).into()))
}

/// A number in the order of [`f64::total_cmp`].
fn total_order(value: f64) -> i64 {
    let bits = value.to_bits().cast_signed();
    bits ^ ((bits >> 63).cast_unsigned() >> 1).cast_signed()
}

/// Numbers the values in their order, from 1, and nulls 0.
fn numbered<T: Copy + Ord + Hash>(rows: usize, value: impl Fn(usize) -> Option<T>) -> Option<Codes> {
    let mut numbers: HashMap<T, u32> = HashMap::new();
    let mut distinct: Vec<T> = vec![];
    // What came after each number the last time: rows often have the same series again and again, in the same order.
    let mut following = vec![0_u32];
    let mut last = 0;
    let mut codes = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(value) = value(row) else {
            codes.push(0);
            continue;
        };
        let is = |number: u32| number > 0 && distinct[number as usize - 1] == value;
        let number = if is(following[last as usize]) {
            following[last as usize]
        } else if is(last) {
            last
        } else {
            match numbers.entry(value) {
                Entry::Occupied(number) => *number.get(),
                Entry::Vacant(_) if distinct.len() == rows / ROWS_PER_VALUE => return None,
                Entry::Vacant(place) => {
                    distinct.push(value);
                    following.push(0);
                    *place.insert(count(distinct.len()))
                }
            }
        };
        following[last as usize] = number;
        last = number;
        codes.push(number);
    }
    let mut order: Vec<u32> = (0..count(distinct.len())).collect();
    order.sort_unstable_by_key(|number| distinct[*number as usize]);
    let mut ranks = vec![0; distinct.len() + 1];
    for (rank, number) in (1..).zip(order) {
        ranks[number as usize + 1] = rank;
    }
    for code in &mut codes {
        *code = ranks[*code as usize];
    }
    Some(Codes { codes, size: ranks.len() })
}

/// A column of text or bytes.
struct Bytes<'a> {
    nulls: Option<&'a NullBuffer>,
    lengths: Lengths<'a>,
    /// The bytes of all values.
    all: &'a [u8],
}

enum Lengths<'a> {
    Each(usize),
    Ends(&'a [i32]),
}

impl<'a> Bytes<'a> {
    fn of(&self, row: usize) -> &'a [u8] {
        let at = |offset: i32| usize::try_from(offset).expect("offsets aren't negative");
        match self.lengths {
            Lengths::Each(length) => &self.all[row * length..(row + 1) * length],
            Lengths::Ends(ends) => &self.all[at(ends[row])..at(ends[row + 1])],
        }
    }

    /// Sorts rows that have the same first `skip` bytes, and equal ones with `by`.
    fn sort(&self, rows: &mut [u32], pairs: &mut Vec<(u64, u32)>, skip: usize, by: &LexicographicalComparator) {
        // The next eight bytes. What is shorter has zeros, as another value can have, so equal ones are compared.
        let next = |row: u32| {
            let valid = self.nulls.is_none_or(|nulls| nulls.is_valid(row as usize));
            let value = if valid { self.of(row as usize).get(skip..).unwrap_or_default() } else { &[] };
            let mut bytes = [0; 8];
            let n = value.len().min(8);
            bytes[..n].copy_from_slice(&value[..n]);
            u64::from_be_bytes(bytes)
        };
        sort_by_number(rows, pairs, next, |_, _| Ordering::Equal);
        let mut end = 0;
        let equal = pairs.chunk_by(|a, b| a.0 == b.0).map(|same| {
            end += same.len();
            end - same.len()..end
        });
        for same in equal.filter(|same| same.len() > 1).collect::<Vec<_>>() {
            let same = &mut rows[same];
            if skip < MOST_BYTES && same.iter().all(|row| self.of(*row as usize).len() > skip + 8) {
                self.sort(same, pairs, skip + 8, by);
            } else {
                same.sort_unstable_by(|a, b| by.compare(*a as usize, *b as usize).then(a.cmp(b)));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float64Array, Int32Array,
        Int64Array, StringArray, StringViewArray, TimestampMicrosecondArray,
    };
    use arrow_cast::cast;

    use super::*;

    /// A few random numbers, the same each time.
    struct Random(u64);

    impl Random {
        fn below(&mut self, n: i64) -> i64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 8).cast_signed() % n
        }

        /// `rows` values from `distinct` ones that `make` gives, a tenth of them null if `nulls`.
        fn values<T>(&mut self, rows: usize, distinct: i64, nulls: bool, make: impl Fn(i64) -> T) -> Vec<Option<T>> {
            let mut value = || (!nulls || self.below(10) > 0).then(|| make(self.below(distinct)));
            (0..rows).map(|_| value()).collect()
        }

        fn one_of<T: Copy>(&mut self, values: &[T]) -> T {
            values[usize::try_from(self.below(values.len().try_into().unwrap())).unwrap()]
        }

        fn column(&mut self, rows: usize) -> ArrayRef {
            let distinct = self.one_of(&[1, 2, 7, 60, 1_000, 1 << 40]);
            let nulls = self.below(3) == 0;
            let spread = |v: i64| v.wrapping_mul(0x1E37_79B9_7F4A_7C15);
            let few = |v: i64| usize::try_from(v % 90).unwrap();
            // Some values are the start of others, or differ late.
            let text = |v: i64| match v % 5 {
                0 => format!("{v}"),
                1 => format!("device-{v:03}"),
                2 => format!("a name that is longer than the bytes that are looked at before values are compared {v}"),
                3 => "\0".repeat(few(v) % 20),
                _ => "a".repeat(few(v)),
            };
            match self.below(12) {
                0 => Arc::new(Int32Array::from(
                    self.values(rows, distinct, nulls, |v| i32::try_from(spread(v) >> 32).unwrap()),
                )),
                1 => Arc::new(Int64Array::from(self.values(rows, distinct, nulls, spread))),
                2 => Arc::new(Int64Array::from(
                    self.values(rows, distinct, nulls, |v| if v % 2 == 0 { i64::MIN } else { i64::MAX }),
                )),
                3 => Arc::new(StringArray::from(self.values(rows, distinct, nulls, text))),
                4 => Arc::new(BinaryArray::from_iter(self.values(rows, distinct, nulls, |v| spread(v).to_le_bytes()))),
                5 => {
                    let values = self.values(rows, distinct, nulls, |v| (i128::from(spread(v)) << 60).to_be_bytes());
                    Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.into_iter(), 16).unwrap())
                }
                6 => Arc::new(BooleanArray::from(self.values(rows, distinct, nulls, |v| v % 2 == 0))),
                7 => {
                    let special = [0.0, -0.0, f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MIN_POSITIVE];
                    let number = |v: i64| special.get(few(v)).copied().unwrap_or(spread(v) as f64);
                    Arc::new(Float64Array::from(self.values(rows, distinct, nulls, number)))
                }
                8 => {
                    Arc::new(Date32Array::from(self.values(rows, distinct, nulls, |v| i32::try_from(v % 400).unwrap())))
                }
                9 => Arc::new(StringViewArray::from(self.values(rows, distinct, nulls, text))),
                10 => {
                    let values = StringArray::from(self.values(rows, distinct, nulls, text));
                    cast(&values, &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))).unwrap()
                }
                _ => Arc::new(Decimal128Array::from(self.values(rows, distinct, nulls, |v| i128::from(spread(v))))),
            }
        }
    }

    fn check(keys: &[ArrayRef], what: &str) {
        let rows = keys[0].len();
        let expected = compared(keys, rows).unwrap();
        let order = stable_order(keys, rows).unwrap();
        let is_in_order = expected.values().is_sorted();
        assert_eq!(order.is_none(), is_in_order, "{what}");
        assert!(order.is_none_or(|order| order == expected), "{what}");
    }

    /// The same order as comparing rows gives, for keys of all types.
    #[test]
    fn random_keys() {
        let mut random = Random(88_172_645_463_325_252);
        for round in 0..600 {
            let rows = random.one_of(&[2, 40, 130, 700, 3_000]);
            let columns = 1 + random.below(4);
            // Slices, so that the values don't begin where their buffers do.
            let keys: Vec<_> = (0..columns).map(|_| random.column(rows + 5).slice(3, rows)).collect();
            let types: Vec<_> = keys.iter().map(|k| k.data_type().to_string()).collect();
            check(&keys, &format!("round {round}: {rows} rows by {types:?}"));
        }
    }

    /// Readings as they come: some series in turns, with late and repeated ones among them.
    #[test]
    fn readings() {
        let mut random = Random(1);
        for (series, late) in [(1, 0), (1, 5), (20, 0), (20, 50), (500, 10), (5_000, 0)] {
            let rows = 5_000;
            let device = StringArray::from_iter_values((0..rows).map(|i| format!("device-{}", i % series)));
            let time = (0..rows).map(|i| i / series * 10_000_000);
            let time: Vec<_> =
                time.map(|t| if random.below(100) < late { t - random.below(1 << 36) } else { t }).collect();
            let day =
                Int32Array::from_iter_values(time.iter().map(|t| i32::try_from(t.div_euclid(86_400_000_000)).unwrap()));
            let inserted = TimestampMicrosecondArray::from_value(7, time.len());
            let keys: [ArrayRef; 4] =
                [Arc::new(day), Arc::new(device), Arc::new(TimestampMicrosecondArray::from(time)), Arc::new(inserted)];
            check(&keys, &format!("{series} series, {late}% late"));
            // The time alone, and first.
            check(&keys[2..3], "by time");
            check(&[keys[2].clone(), keys[1].clone()], "by time and series");
        }
    }

    /// Long values that are all the same must not take a level of the stack for each part.
    #[test]
    fn long_values() {
        let long = "x".repeat(1 << 20);
        let text = StringArray::from_iter_values((0..200).map(|i| if i == 3 { "a" } else { &long }));
        let number = Int64Array::from_iter_values((0..200).map(|i| (i % 7) << 50));
        check(&[Arc::new(text), Arc::new(number)], "long values");
    }

    #[test]
    fn no_rows_and_no_keys() {
        assert!(stable_order(&[], 5).unwrap().is_none());
        assert!(stable_order(&[Arc::new(Int32Array::from(vec![0; 0]))], 0).unwrap().is_none());
    }
}
