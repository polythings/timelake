//! Where a function's results go: its rows to a table of its own, and its events to the table of the rules' events.

use std::collections::HashMap;
use std::sync::Arc;

use timelake::arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, new_null_array,
};
use timelake::arrow::compute::{cast, concat_batches};
use timelake::arrow::datatypes::{Int32Type, Int64Type, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::arrow::util::display::array_value_to_string;
use timelake::{Lake, Table, TableName, TableOptions};
use uuid::Uuid;

use super::groups::{Entry, Groups};
use super::python::Answer;
use super::shape::Shape;
use crate::destination::AppendError;
use crate::error::Result;
use crate::rules::{Events, NAMESPACE};
use crate::side_table::{Needs, SideTable};
use crate::stats::Counters;

/// The rows and events of a function, as their tables have them.
#[derive(Debug, Default)]
pub(super) struct Made {
    pub rows: Vec<RecordBatch>,
    pub events: Vec<RecordBatch>,
}

/// How a function's results become rows of the two tables, and the tables.
#[derive(Debug)]
pub(super) struct Results {
    /// `None` if it returns no rows.
    rows: Option<SideTable>,
    rows_schema: SchemaRef,
    events: Events,
    pipeline: String,
    source: String,
    function: String,
}

/// The names of the tables for a function's rows and events.
#[derive(Clone, Debug)]
pub(crate) struct Tables {
    pub rows: TableName,
    pub events: TableName,
}

impl Results {
    /// Those of the function `shape` on `table`.
    pub(super) fn new(lake: &Lake, tables: Tables, counters: &Counters, shape: &Shape, table: &Table) -> Result<Self> {
        let schema = table.schema();
        let keys = table.contract().series_key.iter().filter_map(|key| schema.field_with_name(key).ok());
        let keys: Vec<_> = keys.map(|field| Arc::new(field.clone())).collect();
        let events = Events::new(lake.clone(), tables.events, counters, table.name(), &keys, &[])?;
        let needs = |schema: &SchemaRef| Needs {
            key: "functions.table",
            schema: schema.clone(),
            optional: schema.fields().iter().map(|field| field.name().clone()).filter(|name| name != "time").collect(),
            options: TableOptions {
                time_column: Some("time".into()),
                series_key: shape.told.per.clone(),
                // A result that is computed again takes the place of the one before.
                dedup: Some(true),
                ..TableOptions::default()
            },
            follows: true,
            dedup: "a result that is computed again would be in it twice",
        };
        let maintenance = &counters.maintenance;
        let rows = |schema| SideTable::new(lake.clone(), tables.rows, needs(schema), maintenance.clone());
        Ok(Self {
            rows: shape.output.as_ref().map(rows),
            rows_schema: shape.output.clone().unwrap_or_else(|| Arc::new(Schema::empty())),
            events,
            pipeline: counters.pipeline.clone(),
            source: table.name().to_string(),
            function: shape.told.name.clone(),
        })
    }

    /// Creates the tables that aren't there.
    pub(super) async fn create_tables(&self) -> Result<()> {
        if let Some(rows) = &self.rows {
            rows.create_now().await?;
        }
        self.events.create_table().await
    }

    /// `made` as one batch of rows and one of events.
    pub(super) fn joined(&self, made: &Made) -> Result<[RecordBatch; 2], ArrowError> {
        Ok([concat_batches(&self.rows_schema, &made.rows)?, concat_batches(self.events.schema(), &made.events)?])
    }

    /// Writes rows and events to their tables. The same `id` again writes nothing.
    pub(super) async fn append(&self, id: Uuid, rows: &RecordBatch, events: &RecordBatch) -> Result<(), String> {
        let id = format!("{}/function/{}/{id}", self.pipeline, self.function);
        let append_rows = async {
            match &self.rows {
                Some(table) if rows.num_rows() > 0 => table.append(&id, std::slice::from_ref(rows)).await.map(drop),
                _ => Ok(()),
            }
        };
        let append_events = async {
            match events.num_rows() {
                0 => Ok(()),
                _ => self.events.log().append(&id, std::slice::from_ref(events)).await.map(drop),
            }
        };
        let (rows, events) = futures::join!(append_rows, append_events);
        rows.and(events).map_err(|e| match e {
            AppendError::Retry(e) => e.to_string(),
            AppendError::Never(why) => why,
        })
    }

    /// Adds what the tables get of `answer`, to a call with `entries`. `next` is the number of the next event.
    pub(super) fn add(
        &self,
        made: &mut Made,
        groups: &Groups,
        (entries, answer): (&[Entry], &Answer),
        next: &mut i64,
    ) -> Result<(), ArrowError> {
        let names = |batch: &RecordBatch| {
            let places = batch.column(0).as_primitive::<Int32Type>().values();
            let group = |place: &i32| usize::try_from(*place).ok().and_then(|place| entries.get(place));
            let found: Option<Vec<_>> = places.iter().map(|place| group(place).map(|entry| entry.group)).collect();
            groups.names(found.ok_or_else(|| ArrowError::ComputeError("a result of no group of the call".into()))?)
        };
        if answer.rows.num_rows() > 0 {
            let mut columns = names(&answer.rows)?;
            columns.extend(answer.rows.columns()[1..].iter().cloned());
            made.rows.push(as_rows(&self.rows_schema, &columns)?);
        }
        if answer.events.num_rows() > 0 {
            made.events.push(self.events_of(&answer.events, &names(&answer.events)?, groups, next)?);
        }
        Ok(())
    }

    /// `events` as rows of their table. `keys` are the columns that name the group of each.
    fn events_of(
        &self,
        events: &RecordBatch,
        keys: &[ArrayRef],
        groups: &Groups,
        next: &mut i64,
    ) -> Result<RecordBatch, ArrowError> {
        let count = events.num_rows();
        let column = |name: &str| events.column_by_name(name).ok_or_else(|| ArrowError::SchemaError(name.into()));
        let (raised_at, state) =
            (column("raised_at")?.as_primitive::<Int64Type>(), column("state")?.as_string::<i32>());
        let mut times = column("time")?.as_primitive::<Int64Type>().values().to_vec();
        let (mut ids, mut incidents, mut last) = (vec![], vec![], HashMap::new());
        for (row, time) in times.iter_mut().enumerate() {
            let group = keys.iter().map(|key| array_value_to_string(key, row)).collect::<Result<Vec<_>, _>>()?;
            // Two events of a group with one time would be one row of the table.
            let taken = last.entry((group.clone(), state.value(row))).or_insert(i64::MIN);
            *time = (*time).max(taken.saturating_add(1));
            *taken = *time;
            let at = if state.value(row) == "fired" { *time } else { raised_at.value(row) };
            let about = serde_json::json!([self.pipeline, self.source, "function", self.function, group, at]);
            let incident = Uuid::new_v5(&NAMESPACE, about.to_string().as_bytes());
            ids.push(Uuid::new_v5(&incident, state.value(row).as_bytes()).to_string());
            incidents.push(incident.to_string());
        }
        let first = *next;
        *next += i64::try_from(count).unwrap_or(i64::MAX);
        let same = |value: &str| -> ArrayRef { Arc::new(StringArray::from(vec![value; count])) };
        let messages = column("message")?.as_string::<i32>().iter().map(|message| message.unwrap_or(&self.function));
        let mut columns: HashMap<&str, ArrayRef> = HashMap::from([
            ("time", Arc::new(TimestampMicrosecondArray::from(times)) as ArrayRef),
            ("rule", same(&self.function)),
            ("periods", Arc::new(Int64Array::from(vec![1; count]))),
            ("reason", same("function")),
            ("message", Arc::new(StringArray::from_iter_values(messages))),
            ("params", params(column("params")?.as_string(), column("expires")?.as_primitive())),
            ("id", Arc::new(StringArray::from(ids))),
            ("incident", Arc::new(StringArray::from(incidents))),
            ("pipeline", same(&self.pipeline)),
            ("source", same(&self.source)),
            ("part", same(&format!("_function_{}", self.function))),
            ("seq", Arc::new(Int64Array::from_iter_values((first..).take(count)))),
        ]);
        for name in ["state", "since", "until", "rows", "value", "severity", "target"] {
            columns.insert(name, column(name)?.clone());
        }
        let fields = self.events.schema().fields();
        // The columns of the series key have other names there if these are taken.
        for (key, values) in groups.per().zip(keys) {
            if let Some(place) = self.events.keys().position(|name| name == key) {
                columns.insert(fields[Events::FIRST_KEY + place].name(), values.clone());
            }
        }
        let columns = fields.iter().map(|field| match columns.remove(field.name().as_str()) {
            Some(column) => column,
            None => new_null_array(field.data_type(), count),
        });
        as_rows(self.events.schema(), &columns.collect::<Vec<_>>())
    }
}

/// `columns` with the types of `schema`.
fn as_rows(schema: &SchemaRef, columns: &[ArrayRef]) -> Result<RecordBatch, ArrowError> {
    let columns = columns.iter().zip(schema.fields()).map(|(column, field)| {
        // A number is a time in microseconds.
        cast(column, field.data_type())
    });
    RecordBatch::try_new(schema.clone(), columns.collect::<Result<_, _>>()?)
}

/// What the function gave each event, with the time until which a request is valid.
fn params(params: &StringArray, expires: &Int64Array) -> ArrayRef {
    let text = |row| {
        let given = params.is_valid(row).then(|| params.value(row));
        let expires =
            expires.is_valid(row).then(|| expires.value(row)).and_then(chrono::DateTime::from_timestamp_micros);
        let Some(expires) = expires else { return given.map(ToString::to_string) };
        let given = given.and_then(|given| serde_json::from_str(given).ok());
        let mut all: serde_json::Map<String, serde_json::Value> = given.unwrap_or_default();
        all.insert("expires".into(), expires.to_rfc3339_opts(chrono::SecondsFormat::Micros, true).into());
        Some(serde_json::Value::from(all).to_string())
    };
    Arc::new((0..params.len()).map(text).collect::<StringArray>())
}
