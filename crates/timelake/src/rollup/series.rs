//! Takes the series of a table apart (spec 27). Files are sorted by series, so a query for some of them that are next to
//! each other reads only their part of each file. One for a part of its time reads nearly all of it.

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::SortOptions;
use arrow::datatypes::DataType;
use arrow::row::{RowConverter, SortField};
use datafusion::scalar::ScalarValue;

use super::Definition;
use crate::error::Result;
use crate::table::Table;

/// Series that are next to each other in a file: from one with these values in the first key columns on, and up to
/// before another one. A null comes after all values.
#[derive(Clone, Debug)]
pub(crate) struct KeyRange {
    pub names: Arc<[String]>,
    /// None of them is null. `None` for the first series.
    pub from: Option<Arc<[ScalarValue]>>,
    /// The same, and `None` for after the last one.
    pub until: Option<Arc<[ScalarValue]>>,
}

/// How a step is cut into queries.
#[derive(Debug)]
pub(super) struct Queries {
    /// How many buckets, each of one series, a query may give, about.
    pub groups: u64,
    series: Option<Series>,
}

/// The series of a rollup.
#[derive(Debug)]
struct Series {
    /// How many there are.
    count: u64,
    /// The key columns that the files are sorted by first, as far as the rollup has them, and a row for each series,
    /// sorted by them.
    names: Arc<[String]>,
    values: Vec<ArrayRef>,
}

impl Queries {
    /// For queries that give `groups` buckets at most, of a rollup with the series `def` takes from `raw`, if its
    /// last-value index tells them.
    pub(super) async fn new(raw: &Table, def: &Definition, groups: u64) -> Result<Self> {
        let index = crate::lvi::for_query(raw).await?;
        let series = index.map(|index| Series::of(&index, &raw.contract().series_key, &def.keys)).transpose()?;
        Ok(Self { groups, series })
    }

    /// Where nothing tells the series.
    pub(super) fn without_series(groups: u64) -> Self {
        Self { groups, series: None }
    }

    /// How many series there are.
    pub(super) fn series(&self) -> Option<u64> {
        self.series.as_ref().map(|series| series.count)
    }

    /// The series in this many parts, about, or one each if there are fewer. `None` if they can't be taken apart.
    pub(super) fn by_series(&self, parts: u64) -> Option<Vec<KeyRange>> {
        self.series.as_ref()?.cut(parts).filter(|parts| parts.len() > 1)
    }
}

impl Series {
    /// The series in `index`, with one row for each of a table sorted by `sorted_by`, of a rollup by `keys`.
    fn of(index: &RecordBatch, sorted_by: &[String], keys: &[String]) -> Result<Self> {
        let type_of = |name: &String| index.schema().field_with_name(name).ok().map(|field| field.data_type().clone());
        let first = sorted_by.iter().take_while(|name| keys.contains(name) && type_of(name).is_some_and(has_order));
        let names: Vec<String> = first.cloned().collect();
        let others = keys.iter().filter(|name| !names.contains(name));
        let columns: Vec<ArrayRef> = names
            .iter()
            .chain(others)
            .map(|name| Ok(index.column(index.schema().index_of(name)?).clone()))
            .collect::<Result<_>>()?;
        if columns.is_empty() {
            return Ok(Self { count: 1, names: names.into(), values: vec![] });
        }
        let last = SortOptions { descending: false, nulls_first: false };
        let fields = columns.iter().map(|c| SortField::new_with_options(c.data_type().clone(), last)).collect();
        let converter = RowConverter::new(fields)?;
        let encoded = converter.convert_columns(&columns)?;
        let mut rows: Vec<_> = encoded.iter().collect();
        rows.sort_unstable();
        rows.dedup();
        let count = rows.len() as u64;
        let mut values = converter.convert_rows(rows)?;
        values.truncate(names.len());
        Ok(Self { count, names: names.into(), values })
    }

    fn cut(&self, parts: u64) -> Option<Vec<KeyRange>> {
        if self.values.is_empty() {
            return None;
        }
        let parts = parts.min(self.count);
        let mut out = vec![];
        let mut from: Option<Arc<[ScalarValue]>> = None;
        for part in 1..parts {
            let row = usize::try_from(u128::from(self.count) * u128::from(part) / u128::from(parts)).ok()?;
            let at = self.values.iter().map(|column| ScalarValue::try_from_array(column, row));
            let at: Arc<[ScalarValue]> = at.collect::<Result<_, _>>().ok()?;
            // Series that only differ in other columns stay together.
            if at.iter().any(ScalarValue::is_null) || from.as_ref() == Some(&at) {
                continue;
            }
            out.push(KeyRange { names: self.names.clone(), from: from.replace(at.clone()), until: Some(at) });
        }
        out.push(KeyRange { names: self.names.clone(), from, until: None });
        Some(out)
    }
}

/// Whether a comparison in a query orders the values of this type as the index does. Not floating-point numbers, of which
/// 0.0 and -0.0 are equal there.
fn has_order(of: DataType) -> bool {
    match of {
        DataType::Dictionary(_, values) => has_order(*values),
        DataType::Boolean
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Date32
        | DataType::Timestamp(..)
        | DataType::Decimal128(..) => true,
        other => other.is_integer(),
    }
}

#[cfg(test)]
impl Queries {
    /// With this number of series, each with a number as its key.
    pub(super) fn of(groups: u64, series: Option<i32>) -> Self {
        let series = series.map(|n| Series {
            count: u64::try_from(n).unwrap(),
            names: Arc::new(["device".to_string()]),
            values: vec![Arc::new(arrow::array::Int32Array::from_iter_values(0..n))],
        });
        Self { groups, series }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int32Array, StringArray};

    use super::*;

    fn index() -> RecordBatch {
        let columns: [(&str, ArrayRef); 3] = [
            ("site", Arc::new(StringArray::from(vec![Some("b"), Some("a"), Some("a"), None, Some("a"), Some("b")]))),
            ("device", Arc::new(Int32Array::from(vec![Some(1), Some(3), Some(1), Some(1), Some(2), None]))),
            ("height", Arc::new(Float64Array::from(vec![0.0; 6]))),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    }

    /// The values that each part begins with.
    fn cut(sorted_by: &[&str], keys: &[&str], parts: u64) -> (u64, Option<Vec<String>>) {
        let owned = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        let series = Series::of(&index(), &owned(sorted_by), &owned(keys)).unwrap();
        let count = series.count;
        let parts = Queries { groups: 1, series: Some(series) }.by_series(parts);
        let first = |part: KeyRange| {
            let values = part.from.unwrap_or_default().iter().map(ToString::to_string).collect::<Vec<_>>();
            values.join(" ")
        };
        (count, parts.map(|parts| parts.into_iter().map(first).collect()))
    }

    #[test]
    fn series_are_cut_in_the_order_of_the_files() {
        let parts = |names: &[&str]| Some(names.iter().map(ToString::to_string).collect::<Vec<_>>());
        assert_eq!(cut(&["site", "device"], &["device", "site"], 2), (6, parts(&["", "b 1"])));
        // None begins with a null.
        assert_eq!(cut(&["site", "device"], &["device", "site"], 9), (6, parts(&["", "a 2", "a 3", "b 1"])));
        // Series of one site stay together if the rollup has no devices.
        assert_eq!(cut(&["site", "device"], &["site"], 9), (3, parts(&["", "b"])));
        assert_eq!(cut(&["site", "device"], &["site"], 1), (3, None));
        // The files aren't sorted by what this one has, or only by numbers that compare in another way.
        assert_eq!(cut(&["site", "device"], &["device"], 9), (4, None));
        assert_eq!(cut(&["height", "device"], &["height", "device"], 9), (4, None));
        assert_eq!(cut(&["device", "height"], &["height", "device"], 9), (4, parts(&["", "2", "3"])));
        // One bucket for all.
        assert_eq!(cut(&["device"], &[], 9), (1, None));
    }
}
