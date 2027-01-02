//! What a load has to respect in the table it is published into (spec 15): which live files can have rows with the same
//! series and time as loaded ones, and which of the two rows counts.

use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch};
use arrow::compute::{cast, filter_record_batch};
use arrow::datatypes::{DataType, Int64Type};
use arrow::row::{RowConverter, SortField};
use iceberg::spec::DataFile;
use serde::{Deserialize, Serialize};

use super::in_order;
use crate::error::{Error, Result};
use crate::lvi;
use crate::table::{LiveEntry, Table};

/// Which row counts if a load and the table have one with the same series and time. The table's rows are those that it has
/// when the load is published, not when it was begun. Rows that arrive later count as after any other append.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnConflict {
    /// The table's: loading history changes no value that arrived live or was corrected since.
    #[default]
    Existing,
    /// The loaded one, for corrections.
    Loaded,
}

impl FromStr for OnConflict {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "existing" => Ok(Self::Existing),
            "loaded" => Ok(Self::Loaded),
            _ => Err(Error::Invalid(format!("on-conflict is `existing` or `loaded`, not {s:?}"))),
        }
    }
}

impl std::fmt::Display for OnConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Existing => "existing",
            Self::Loaded => "loaded",
        })
    }
}

/// The series keys of rows, in a form that can be compared.
#[derive(Debug)]
pub(super) struct SeriesKeys {
    columns: Vec<String>,
    converter: Option<RowConverter>,
}

impl SeriesKeys {
    fn new(table: &Table) -> Result<Self> {
        let (schema, columns) = (table.schema(), table.contract().series_key.clone());
        let fields = columns.iter().map(|name| Ok(SortField::new(schema.field_with_name(name)?.data_type().clone())));
        let fields = fields.collect::<Result<Vec<_>>>()?;
        let converter = if fields.is_empty() { None } else { Some(RowConverter::new(fields)?) };
        Ok(Self { columns, converter })
    }

    /// One key a row of `batch`, which has the series columns with the table's types.
    pub(super) fn of(&self, batch: &RecordBatch) -> Result<Vec<Box<[u8]>>> {
        let Some(converter) = &self.converter else { return Ok(vec![Box::default(); batch.num_rows()]) };
        let column = |name: &String| {
            let column = batch.column_by_name(name);
            column.cloned().ok_or_else(|| Error::Invalid(format!("the column {name:?} is missing")))
        };
        let columns = self.columns.iter().map(column).collect::<Result<Vec<ArrayRef>>>()?;
        Ok(converter.convert_columns(&columns)?.iter().map(|row| row.as_ref().into()).collect())
    }
}

/// The series of a load that the table has too.
#[derive(Debug)]
pub(super) struct Known {
    pub(super) keys: SeriesKeys,
    /// The newest time that the table has of each. All of the load's, with the highest time, if the table can't tell.
    newest: HashMap<Box<[u8]>, i64>,
    /// Whether the table could tell.
    told: bool,
}

impl Known {
    /// Of the load whose newest rows are `latest`. The table's last-value index tells, which is one small object.
    pub(super) async fn new(table: &Table, latest: Option<&RecordBatch>) -> Result<Self> {
        let keys = SeriesKeys::new(table)?;
        let Some(latest) = latest else { return Ok(Self { keys, newest: HashMap::new(), told: true }) };
        let loaded = keys.of(latest)?;
        let index = lvi::for_query(table).await?;
        let told = index.is_some();
        let newest = match index {
            Some(index) => {
                let loaded: HashSet<_> = loaded.into_iter().collect();
                let times = times(table, &index)?;
                let rows = keys.of(&index)?.into_iter().zip(times.iter());
                rows.filter(|(key, _)| loaded.contains(key)).map(|(key, at)| (key, at.unwrap_or(i64::MAX))).collect()
            }
            None if table.files().await?.is_empty() => HashMap::new(),
            None => loaded.into_iter().map(|key| (key, i64::MAX)).collect(),
        };
        Ok(Self { keys, newest, told })
    }

    /// Those of which the table has rows at `from` or later.
    pub(super) fn since(&self, from: i64) -> HashSet<Box<[u8]>> {
        self.newest.iter().filter(|(_, newest)| **newest >= from).map(|(key, _)| key.clone()).collect()
    }

    /// `latest`, the newest rows of a load, without those whose time is that of the table's newest row of the series. Such a
    /// row can have lost against the table's, so it must not get into the last-value index. If others take the table's row
    /// out first, with a retention or a rollback, the load is prepared again. Older ones lose in the index, unless the
    /// newer row was taken out: then it needs them.
    pub(super) fn newer(&self, table: &Table, latest: &RecordBatch) -> Result<RecordBatch> {
        if !self.told {
            return Ok(latest.clone());
        }
        let times = times(table, latest)?;
        let newer =
            |(key, at): (Box<[u8]>, Option<i64>)| self.newest.get(&key).is_none_or(|newest| at != Some(*newest));
        let newer: BooleanArray =
            self.keys.of(latest)?.into_iter().zip(times.iter()).map(|row| Some(newer(row))).collect();
        Ok(filter_record_batch(latest, &newer)?)
    }
}

/// The values of the time column, in its own unit.
pub(super) fn times(table: &Table, rows: &RecordBatch) -> Result<Int64Array> {
    let column = table.contract().time_column.as_ref().and_then(|name| rows.column_by_name(name));
    let column = column.ok_or_else(|| Error::Invalid(format!("{}: no time column", table.name())))?;
    numbers(column)
}

/// The values of a column with times, in its own unit.
pub(super) fn numbers(column: &ArrayRef) -> Result<Int64Array> {
    Ok(cast(column, &DataType::Int64)?.as_primitive::<Int64Type>().clone())
}

/// The loaded files of a time partition, as conflicts are looked for.
#[derive(Clone, Debug)]
pub(super) struct Loaded {
    /// Their oldest and newest time.
    pub(super) times: (i64, i64),
    /// The earliest and latest insertion time of their rows, if the table has a column for it.
    inserted: Option<(i64, i64)>,
}

impl Loaded {
    pub(super) fn new(table: &Table, files: &[DataFile]) -> Self {
        let files = in_order(files);
        let bounds = |id: i32| {
            files.iter().fold((i64::MAX, i64::MIN), |(low, high), file| {
                let (first, last) = file.time_bounds(id);
                (low.min(first.unwrap_or(i64::MIN)), high.max(last.unwrap_or(i64::MAX)))
            })
        };
        Self {
            times: table.time_field_id().map_or((i64::MIN, i64::MAX), bounds),
            inserted: table.ingest_time_field_id().map(bounds),
        }
    }

    /// The live files of `table` that can have a row which counts instead of the one that should, going by their bounds.
    pub(super) async fn conflicts(&self, table: &Table, on_conflict: OnConflict) -> Result<Vec<LiveEntry>> {
        let Some(time) = table.time_field_id() else { return Ok(vec![]) };
        let in_the_way = |file: &&LiveEntry| {
            let (first, last) = file.time_bounds(time);
            let overlaps =
                first.is_none_or(|first| first <= self.times.1) && last.is_none_or(|last| last >= self.times.0);
            overlaps && self.decides_wrong(table, file, on_conflict)
        };
        Ok(table.files().await?.iter().filter(in_the_way).cloned().collect())
    }

    /// Whether a query can take the wrong one of a row of `file` and a loaded one: the one that was inserted last counts,
    /// and of those inserted at the same time the one that was committed last, which is the loaded one.
    fn decides_wrong(&self, table: &Table, file: &LiveEntry, on_conflict: OnConflict) -> bool {
        let Some((id, (earliest, latest))) = table.ingest_time_field_id().zip(self.inserted) else {
            return on_conflict == OnConflict::Existing;
        };
        let (first, last) = file.time_bounds(id);
        match on_conflict {
            // A row without an insertion time counts as inserted before all others, and the bounds don't tell of it.
            OnConflict::Existing => {
                let all = file.values(Some(id)) == Some(file.data_file.record_count());
                !(all && first.is_some_and(|first| first > latest))
            }
            OnConflict::Loaded => last.is_none_or(|last| last > earliest),
        }
    }

    /// The insertion time that makes the loaded rows count instead of those of `files`: `now`, or later if theirs is.
    pub(super) fn inserted_after(table: &Table, files: &[LiveEntry], now: i64) -> Option<i64> {
        let id = table.ingest_time_field_id()?;
        if files.is_empty() { None } else { files.iter().filter_map(|file| file.time_bounds(id).1).chain([now]).max() }
    }
}

/// `micros` in the unit of the column `name` of `table`.
pub(super) fn in_unit_of(table: &Table, name: &str, micros: i64) -> Result<i64> {
    let to = table.schema().field_with_name(name)?.data_type().clone();
    let micros = arrow::array::TimestampMicrosecondArray::from(vec![micros]);
    let zone = match &to {
        DataType::Timestamp(_, zone) => zone.clone(),
        _ => None,
    };
    let time: ArrayRef = Arc::new(micros.with_timezone_opt(zone));
    Ok(numbers(&cast(&time, &to)?)?.value(0))
}
