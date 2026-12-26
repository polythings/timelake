//! What a program says about one of its functions, and how that fits the table whose rows it gets.

use std::collections::HashSet;
use std::sync::Arc;

use serde::Deserialize;
use timelake::arrow::array::{ArrayRef, RecordBatch};
use timelake::arrow::compute::cast;
use timelake::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use timelake::arrow::error::ArrowError;
use timelake::{Table, TableName};

use super::python::ANSWERS;

/// The column with the time that orders the rows of a group (µs), and that a function takes for the present.
pub(super) const CLOCK: &str = "_clock";
/// The columns that every state has: when to call the function again, and since when its incident is open (µs).
pub(super) const WAKE: &str = "_wake";
pub(super) const OPEN: &str = "_open";

/// Which functions there are.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    /// It sees each row once, in the order in which they arrived, and remembers what it likes.
    Function,
    /// Its result for a row depends on nothing but the rows of a time before it.
    Metric,
}

/// By which time a function sees the rows of a group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Order {
    /// When they arrived: what it would have done then. A late row comes after those that arrived before it.
    #[default]
    Arrival,
    /// Their own time: what it would have done had every row come at once.
    EventTime,
}

/// A function, as its program describes it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub(super) struct Told {
    pub name: String,
    pub kind: Kind,
    /// The columns of the series key that name its group.
    pub per: Vec<String>,
    pub reads: Vec<String>,
    /// The names and types of what it remembers.
    pub state: Vec<(String, String)>,
    /// The names and types of the columns that it returns.
    pub rows: Vec<(String, String)>,
    /// How far back it looks (µs).
    pub recent: Option<i64>,
    /// How old a row may be when it arrives (µs).
    pub max_age: Option<i64>,
}

/// How the rows of a table become those of a function.
#[derive(Debug)]
pub(super) struct Shape {
    pub told: Told,
    /// [`CLOCK`], `time`, the columns that the function reads, those that name the group, and the others of the series
    /// key.
    pub rows: SchemaRef,
    /// The columns of the table that these are made of.
    from: Vec<String>,
    /// What the function remembers, with [`WAKE`] and [`OPEN`].
    pub state: SchemaRef,
    /// The columns that name a group, and what it returns, with its time. `None` if it returns no rows.
    pub output: Option<SchemaRef>,
    pub table: TableName,
}

/// The type of a time, as tables have it.
fn time_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
}

/// The fields of `columns`, which any row can be without.
fn fields(columns: &[(String, String)]) -> Result<Vec<FieldRef>, String> {
    let texts: Vec<_> = columns.iter().map(|(name, kind)| format!("{name}:{kind}")).collect();
    if texts.is_empty() {
        return Ok(vec![]);
    }
    Ok(timelake::parse_schema(&texts.join(", ")).map_err(|e| e.to_string())?.fields().to_vec())
}

impl Shape {
    /// Errs with the reason if the function can't have the rows of `table`.
    pub(super) fn new(told: Told, table: &Table, order: Order) -> Result<Self, String> {
        let (schema, contract) = (table.schema(), table.contract());
        let time = contract.time_column.as_ref().ok_or("the table has no time column")?;
        let clock = contract.ingest_time_column.as_ref().ok_or(
            "the table doesn't keep when a row arrived (`dedup` is off), so nobody can tell in which order they came",
        )?;
        let field =
            |name: &String| schema.field_with_name(name).map_err(|_| format!("the table has no column {name:?}"));
        if let Some(name) = told.per.iter().find(|name| !contract.series_key.contains(name)) {
            return Err(format!("per: {name:?} isn't a column of the series key"));
        }
        let rest: Vec<_> = contract.series_key.iter().filter(|name| !told.per.contains(name)).collect();
        let mut rows =
            vec![Arc::new(Field::new(CLOCK, DataType::Int64, false)), Arc::new(Field::new("time", time_type(), false))];
        let clock = if order == Order::EventTime { time } else { clock };
        let mut from = vec![clock.clone(), time.clone()];
        for name in told.reads.iter().chain(&told.per).chain(rest) {
            rows.push(Arc::new(field(name)?.clone()));
            from.push(name.clone());
        }
        if told.reads.iter().any(|name| name == "time" || name == CLOCK) {
            return Err(format!("reads: the rows have a column \"time\" of their own, the table's {time:?}"));
        }
        let mut state = fields(&told.state)?;
        for name in [WAKE, OPEN] {
            state.push(Arc::new(Field::new(name, DataType::Int64, true)));
        }
        let per = told.per.iter().map(|name| Ok(Arc::new(field(name)?.clone().with_nullable(true))));
        let per = per.collect::<Result<Vec<FieldRef>, String>>()?;
        let output = (!told.rows.is_empty()).then(|| {
            let time = Arc::new(Field::new("time", time_type(), false));
            Ok::<_, String>(Arc::new(Schema::new([per.clone(), vec![time], fields(&told.rows)?].concat())))
        });
        let output = output.transpose()?;
        let named = per.iter().chain(output.iter().flat_map(|schema| schema.fields()).skip(per.len()));
        for columns in [named.collect::<Vec<_>>(), per.iter().chain(&state).collect()] {
            let mut names = HashSet::new();
            if let Some(twice) = columns.iter().find(|field| !names.insert(field.name())) {
                return Err(format!("there are two columns {:?}", twice.name()));
            }
        }
        let (rows, state) = (Arc::new(Schema::new(rows)), Arc::new(Schema::new(state)));
        Ok(Self { told, rows, from, state, output, table: table.name().clone() })
    }

    /// How many of the first columns the function gets.
    pub(super) fn shown(&self) -> usize {
        2 + self.told.reads.len()
    }

    /// Where the columns are that name the group.
    pub(super) fn per(&self) -> std::ops::Range<usize> {
        self.shown()..self.shown() + self.told.per.len()
    }

    /// The columns that name a group as they are stored, and the others of its state.
    pub(super) fn stored(&self) -> (Vec<FieldRef>, SchemaRef) {
        let names = &self.rows.fields()[self.per()];
        (names.iter().map(|name| Arc::new(name.as_ref().clone().with_nullable(true))).collect(), self.state.clone())
    }

    pub(super) fn stored_schema(&self) -> SchemaRef {
        let (names, states) = self.stored();
        Arc::new(Schema::new(names.iter().chain(states.fields()).cloned().collect::<Vec<_>>()))
    }

    /// The columns of the table that the rows are made of.
    pub(super) fn columns(&self) -> &[String] {
        &self.from
    }

    /// Rows of the table as the function gets them.
    pub(super) fn take(&self, rows: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        let column = |(name, field): (&String, &FieldRef)| -> Result<ArrayRef, ArrowError> {
            let column = rows.column_by_name(name);
            let column = column.ok_or_else(|| ArrowError::SchemaError(format!("there is no column {name:?}")))?;
            // By way of the time, whose unit can be another one.
            let column = if field.name() == CLOCK { cast(column, &time_type())? } else { column.clone() };
            cast(&column, field.data_type())
        };
        let columns = self.from.iter().zip(self.rows.fields()).map(column).collect::<Result<_, _>>()?;
        RecordBatch::try_new(self.rows.clone(), columns)
    }

    /// What the program answers with: what it remembers, its rows, and its events, each with the place of its group.
    pub(super) fn answers(&self) -> [SchemaRef; 3] {
        let first = ["group:int", "time:long"].map(|column| column.split_once(':').unwrap_or_default());
        let first = first.map(|(name, kind)| (name.to_string(), kind.to_string()));
        let mut rows = fields(&first).unwrap_or_default();
        rows.extend(
            self.output.iter().flat_map(|schema| schema.fields().iter().skip(self.told.per.len() + 1).cloned()),
        );
        [self.state.clone(), Arc::new(Schema::new(rows)), ANSWERS.clone()]
    }
}
