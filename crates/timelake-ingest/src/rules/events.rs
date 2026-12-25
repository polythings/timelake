//! The events table: one row when an incident begins, and one when it ends.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use timelake::arrow::array::{
    ArrayRef, AsArray, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray, UInt64Array,
};
use timelake::arrow::compute::take;
use timelake::arrow::datatypes::{Field, FieldRef, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::{Lake, TableName, TableOptions};
use uuid::Uuid;

use super::journal::EventLog;
use super::located::Located;
use crate::config::{FlatlineRule, MissingRule, RangeRule, RateRule, RuleConfig, RuleKind, SqlRule};
use crate::destination::AppendError;
use crate::error::Result;
use crate::side_table::{Needs, SideTable};

/// The columns before those of the series key. A column of the series key that has the name of one
/// of these, or of those after it, gets `series_` in front, or more of them if that is taken as well.
const FIRST: &str = "time:timestamptz, rule:string, state:string";
/// The columns after the series key's.
const LAST: &str = "since:timestamptz, value:double, severity:string, message:string, id:string, incident:string, \
                    pipeline:string, source:string";

/// What the ids of events are made in: a UUID of version 5 needs a namespace.
const NAMESPACE: Uuid = Uuid::from_u128(0x5f0c_8f0e_3b0d_5c39_9a55_6d2b_71c4_e8a1);

/// An incident that begins or ends.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Event {
    /// The rule's position in the configuration.
    pub rule: usize,
    /// The series' position among those that were looked at.
    pub series: usize,
    pub raised: bool,
    /// The time of the row that showed it (µs).
    pub time: i64,
    /// When the condition began to hold (µs).
    pub since: i64,
    pub value: Option<f64>,
}

#[derive(Debug)]
pub(super) struct Events {
    table: Arc<SideTable>,
    schema: SchemaRef,
    pipeline: String,
    source: String,
    rules: Vec<RuleConfig>,
}

impl Events {
    /// The events of `rules` about `source`, whose series key has the columns `keys`, in the table
    /// `name`.
    pub(super) fn new(
        lake: Lake,
        name: TableName,
        pipeline: &str,
        source: &TableName,
        keys: &[FieldRef],
        rules: &[RuleConfig],
    ) -> Result<Self> {
        let (first, last) = (timelake::parse_schema(FIRST)?, timelake::parse_schema(LAST)?);
        let own: Vec<_> = first.fields().iter().chain(last.fields()).cloned().collect();
        let has = |fields: &[FieldRef], name: &str| fields.iter().any(|f| f.name().eq_ignore_ascii_case(name));
        let key = |key: &FieldRef| {
            let mut name = key.name().clone();
            if has(&own, &name) {
                while has(&own, &name) || has(keys, &name) {
                    name.insert_str(0, "series_");
                }
            }
            Arc::new(Field::new(name, key.data_type().clone(), true))
        };
        let keys: Vec<FieldRef> = keys.iter().map(key).collect();
        let names = || keys.iter().map(|key| key.name().clone());
        let texts = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        let fields = first.fields().iter().chain(&keys).chain(last.fields()).cloned();
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let needs = Needs {
            key: "outputs.events.table",
            schema: schema.clone(),
            optional: texts(&["value", "severity"]).into_iter().chain(names()).collect(),
            options: TableOptions {
                time_column: Some("time".into()),
                series_key: texts(&["pipeline", "source", "rule"])
                    .into_iter()
                    .chain(names())
                    .chain(["state".into()])
                    .collect(),
                // Events are written again if a process ends right after it wrote them, and the table
                // may have forgotten their batch by then.
                dedup: Some(true),
                ..TableOptions::default()
            },
            follows: true,
            dedup: "an event written again would be in it twice, or would replace another one",
        };
        let table = Arc::new(SideTable::new(lake, name, needs));
        Ok(Self { table, schema, pipeline: pipeline.into(), source: source.to_string(), rules: rules.to_vec() })
    }

    /// Creates the table if it isn't there, and errs if it can't take the events. Not only when there is one:
    /// then every batch would have to wait for it.
    pub(super) async fn create_table(&self) -> Result<()> {
        self.table.create_now().await
    }

    /// The table, to write rows to.
    pub(super) fn log(&self) -> Arc<dyn EventLog> {
        self.table.clone()
    }

    /// The id of each event, and that of its incident. They depend only on what the event is about,
    /// so one that is found again has the same ids.
    fn ids(&self, series: &Located, events: &[Event]) -> Vec<(Uuid, Uuid)> {
        let id = |event: &Event| {
            let (rule, series) = (&self.rules[event.rule].name, &*series.names[event.series]);
            let about = serde_json::json!([self.pipeline, self.source, rule, series, event.since]);
            let incident = Uuid::new_v5(&NAMESPACE, about.to_string().as_bytes());
            (Uuid::new_v5(&incident, state(event).as_bytes()), incident)
        };
        events.iter().map(id).collect()
    }

    /// The table's rows for `events` about `series`, without the insertion time that the engine adds.
    pub(super) fn rows(&self, series: &Located, events: &[Event]) -> Result<Vec<RecordBatch>, ArrowError> {
        if events.is_empty() {
            return Ok(vec![]);
        }
        let ids = self.ids(series, events);
        let timestamp = self.schema.field(0).data_type();
        let time = |f: fn(&Event) -> i64| -> ArrayRef {
            let times = TimestampMicrosecondArray::from_iter_values(events.iter().map(f));
            Arc::new(times.with_data_type(timestamp.clone()))
        };
        let text = |f: &dyn Fn(&Event) -> Option<String>| -> ArrayRef {
            Arc::new(events.iter().map(f).collect::<StringArray>())
        };
        let id = |f: fn(&(Uuid, Uuid)) -> Uuid| -> ArrayRef {
            Arc::new(StringArray::from_iter_values(ids.iter().map(|both| f(both).to_string())))
        };
        let mut columns =
            vec![time(|e| e.time), text(&|e| Some(self.rules[e.rule].name.clone())), text(&|e| Some(state(e).into()))];
        let positions = UInt64Array::from_iter_values(events.iter().map(|e| e.series as u64));
        for key in &series.keys {
            columns.push(take(key, &positions, None)?);
        }
        columns.extend([
            time(|e| e.since),
            Arc::new(events.iter().map(|e| e.value).collect::<Float64Array>()),
            text(&|e| self.rules[e.rule].severity.clone()),
            text(&|e| Some(message(&self.rules[e.rule].kind, e))),
            id(|(id, _)| *id),
            id(|(_, incident)| *incident),
            text(&|_| Some(self.pipeline.clone())),
            text(&|_| Some(self.source.clone())),
        ]);
        Ok(vec![RecordBatch::try_new(self.schema.clone(), columns)?])
    }
}

#[async_trait]
impl EventLog for SideTable {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        self.append(id, rows).await
    }
}

/// The id that rows of the events table are appended under. It is made from the events' ids, so it is
/// the same whoever writes them, and another one for other events: a number of the state wouldn't be,
/// since the numbers begin anew if somebody removes the files.
pub(super) fn batch_id(rows: &[RecordBatch]) -> Result<String, ArrowError> {
    let mut all = String::new();
    for rows in rows {
        let ids = rows.column_by_name("id").and_then(|ids| ids.as_string_opt::<i32>());
        let ids = ids.ok_or_else(|| ArrowError::SchemaError("events without ids".into()))?;
        all.extend(ids.iter().flatten());
    }
    Ok(format!("events/{}", Uuid::new_v5(&NAMESPACE, all.as_bytes())))
}

/// The value of the column `state`.
fn state(event: &Event) -> &'static str {
    if event.raised { "raised" } else { "cleared" }
}

/// What happened, for people.
fn message(kind: &RuleKind, event: &Event) -> String {
    let value = event.value.unwrap_or(f64::NAN);
    match (kind, event.raised) {
        (RuleKind::Range(RangeRule { column, min: Some(min), .. }), true) if value < *min => {
            format!("{column} is {value}, under {min}")
        }
        (RuleKind::Range(RangeRule { column, max, .. }), true) => {
            format!("{column} is {value}, over {}", max.unwrap_or(f64::INFINITY))
        }
        (RuleKind::Range(RangeRule { column, .. }), false) => format!("{column} is {value}, back in its range"),
        (RuleKind::RateOfChange(RateRule { column, max, per }), raised) => {
            let by = if raised { "more" } else { "no more" };
            format!("{column} is {value}, and changed by {by} than {max} per {}", span(*per))
        }
        (RuleKind::Flatline(FlatlineRule { column, held_for, .. }), true) => {
            format!("{column} has been {value} for {}", span(*held_for))
        }
        (RuleKind::Flatline(FlatlineRule { column, .. }), false) => format!("{column} changed to {value}"),
        (RuleKind::MissingData(MissingRule { after, .. }), true) => format!("no new row for {}", span(*after)),
        (RuleKind::MissingData(_), false) => "there is a new row".into(),
        (RuleKind::Sql(SqlRule { when, .. }), true) => when.clone(),
        (RuleKind::Sql(SqlRule { clear_when: Some(clear), .. }), false) => clear.clone(),
        (RuleKind::Sql(SqlRule { when, clear_when: None, .. }), false) => format!("not true any more: {when}"),
    }
}

/// `d` as the configuration has it: `90s`, `5m`, `1h`.
fn span(d: Duration) -> String {
    let millis = d.as_millis();
    for (unit, size) in [("d", 86_400_000), ("h", 3_600_000), ("m", 60_000), ("s", 1_000)] {
        if millis >= size && millis.is_multiple_of(size) {
            return format!("{}{unit}", millis / size);
        }
    }
    format!("{d:?}")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tempfile::TempDir;
    use timelake::arrow::array::{Array, Int64Array};

    use super::*;

    #[test]
    fn a_span_reads_as_it_is_written() {
        for (millis, expected) in
            [(90_000, "90s"), (300_000, "5m"), (3_600_000, "1h"), (172_800_000, "2d"), (1_500, "1.5s"), (0, "0ns")]
        {
            assert_eq!(span(Duration::from_millis(millis)), expected);
        }
    }

    fn events(pipeline: &str, keys: &str) -> Events {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
        let rule = |name: &str| RuleConfig {
            name: name.into(),
            severity: None,
            filter: None,
            kind: RuleKind::Range(RangeRule {
                column: "v".into(),
                min: Some(0.0),
                max: Some(80.0),
                hysteresis: 0.0,
                held_for: Duration::ZERO,
            }),
        };
        let (name, source) = ("iot.r_events".parse().unwrap(), "iot.r".parse().unwrap());
        let keys = timelake::parse_schema(keys).unwrap();
        Events::new(lake, name, pipeline, &source, keys.fields(), &[rule("hot"), rule("hotter")]).unwrap()
    }

    fn series(names: &[&str], keys: Vec<ArrayRef>) -> Located {
        Located { names: names.iter().map(|name| Arc::from(*name)).collect(), keys, ..Located::default() }
    }

    /// A consumer removes what it has seen by the id. So the two events of an incident have
    /// different ones, and an event that is found again has the one it had.
    #[test]
    fn only_the_same_event_has_the_same_id() {
        let two = series(&["{\"a\":1}", "{\"a\":2}"], vec![]);
        let event = Event { rule: 0, series: 0, raised: true, time: 5, since: 3, value: None };
        let id = |events: &Events, series: &Located, event: Event| events.ids(series, &[event])[0];
        let p = events("p", "a:long");
        let (raised, incident) = id(&p, &two, event);
        let (cleared, same_incident) = id(&p, &two, Event { raised: false, time: 9, ..event });
        assert_eq!(incident, same_incident);
        assert_ne!(raised, cleared);
        // Where the series stood among others doesn't matter.
        let other_place = series(&["{\"a\":2}", "{\"a\":1}"], vec![]);
        assert_eq!(id(&p, &other_place, Event { series: 1, ..event }), (raised, incident));
        for other in [Event { rule: 1, ..event }, Event { series: 1, ..event }, Event { since: 4, ..event }] {
            assert_ne!(id(&p, &two, other), (raised, incident), "{other:?}");
        }
        assert_ne!(id(&events("q", "a:long"), &two, event), (raised, incident));
    }

    /// A series key can have a column with the name of one that every event has.
    #[test]
    fn columns_of_the_series_key_keep_apart_from_the_others() {
        let events = events("p", "site:string, State:string, value:long");
        let names: Vec<_> = events.schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names[..7], ["time", "rule", "state", "site", "series_State", "series_value", "since"]);
        let text = |values: [Option<&str>; 2]| Arc::new(StringArray::from(values.to_vec())) as ArrayRef;
        let numbers = Arc::new(Int64Array::from(vec![7, 8]));
        let two = series(&["one", "two"], vec![text([Some("x"), None]), text([Some("on"), Some("off")]), numbers]);
        let event = Event { rule: 0, series: 1, raised: true, time: 5, since: 3, value: Some(-2.0) };
        let rows = events.rows(&two, &[event]).unwrap();
        let column = |name: &str| rows[0].column_by_name(name).unwrap().clone();
        assert!(column("site").is_null(0));
        assert_eq!(column("series_State").as_string::<i32>().value(0), "off");
        assert_eq!(column("message").as_string::<i32>().value(0), "v is -2, under 0");
    }
}
