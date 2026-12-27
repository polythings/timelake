//! The events table: one row when an incident begins, and one when it ends.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use timelake::arrow::array::{
    ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use timelake::arrow::datatypes::{Field, FieldRef, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::{Lake, TableName, TableOptions};
use uuid::Uuid;

use super::check::{Change, Reason};
use super::journal::EventLog;
use super::located::{values_of, widest};
use super::state::Whole;
use super::telling::Told;
use super::variant::{Variant, Which};
use crate::config::{ExpectedRule, FlatlineRule, MissingRule, RangeRule, RateRule, RuleKind, SqlRule, TooOftenRule};
use crate::destination::AppendError;
use crate::error::Result;
use crate::side_table::{Needs, SideTable};
use crate::stats::Counters;

/// The columns before those of the series key. A column of the series key that has the name of one
/// of these, or of those after it, gets `series_` in front, or more of them if that is taken as well.
const FIRST: &str = "time:timestamptz, rule:string, state:string";
/// The columns after the series key's. Those that nothing fills yet are here too, since a table can't get more of them.
const LAST: &str = "since:timestamptz, until:timestamptz, rows:long, periods:long, value:double, reason:string, \
                    severity:string, message:string, target:string, params:string, id:string, incident:string, \
                    pipeline:string, source:string, setting:string, rule_version:string, part:string, seq:long";
/// Those of them that an event can be without.
const OPTIONAL: [&str; 7] = ["rows", "value", "severity", "target", "params", "setting", "rule_version"];

/// What the ids of events are made in: a UUID of version 5 needs a namespace.
pub(crate) const NAMESPACE: Uuid = Uuid::from_u128(0x5f0c_8f0e_3b0d_5c39_9a55_6d2b_71c4_e8a1);

/// What a rule says about a series or group.
#[derive(Clone, Debug)]
pub(super) struct Event {
    pub which: Which,
    /// The rule with the limits that it has for this series or group. `None` if it is gone.
    pub variant: Option<Arc<Variant>>,
    /// The name of the series or group.
    pub name: Arc<str>,
    pub told: Told,
}

impl Event {
    pub(super) fn of(variant: &Arc<Variant>, name: &Arc<str>, told: Told) -> Self {
        Self { which: variant.which.clone(), variant: Some(variant.clone()), name: name.clone(), told }
    }
}

#[derive(Debug)]
pub(crate) struct Events {
    table: Arc<SideTable>,
    pub schema: SchemaRef,
    /// The columns of the series key with the names they have in the source, and the types they have here.
    keys: SchemaRef,
    pipeline: String,
    source: String,
}

impl Events {
    /// The place of the first column of the series key.
    pub(crate) const FIRST_KEY: usize = 3;

    /// The names that the columns of the series key have in the source.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &String> {
        self.keys.fields().iter().map(|key| key.name())
    }

    /// The events of rules about `source`, whose series key has the columns `keys`, in the table
    /// `name`.
    pub(crate) fn new(
        lake: Lake,
        name: TableName,
        counters: &Counters,
        source: &TableName,
        keys: &[FieldRef],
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
            Arc::new(Field::new(name, widest(key.data_type()), true))
        };
        let of_source = keys.iter().map(|key| Field::new(key.name(), widest(key.data_type()), true));
        let of_source = Arc::new(Schema::new(of_source.collect::<Vec<_>>()));
        let keys: Vec<FieldRef> = keys.iter().map(key).collect();
        let names = || keys.iter().map(|key| key.name().clone());
        let texts = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        let fields = first.fields().iter().chain(&keys).chain(last.fields()).cloned();
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let needs = Needs {
            key: "outputs.events.table",
            schema: schema.clone(),
            optional: texts(&OPTIONAL).into_iter().chain(names()).collect(),
            options: TableOptions {
                time_column: Some("time".into()),
                series_key: texts(&["pipeline", "source", "part", "rule", "setting"])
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
        let table = Arc::new(SideTable::new(lake, name, needs, counters.maintenance.clone()));
        let pipeline = counters.pipeline.clone();
        Ok(Self { table, schema, keys: of_source, pipeline, source: source.to_string() })
    }

    /// Creates the table if it isn't there, and errs if it can't take the events. Not only when there is one:
    /// then every batch would have to wait for it.
    pub(crate) async fn create_table(&self) -> Result<()> {
        self.table.create_now().await
    }

    /// The table, to write rows to.
    pub(crate) fn log(&self) -> Arc<dyn EventLog> {
        self.table.clone()
    }

    /// The id of each event, and that of its incident. They depend only on what the event is about,
    /// so one that is found again has the same ids. The `part` is in them since each part has a state of its own, and
    /// two can tell of one rule, group, and time.
    fn ids(&self, part: &str, events: &[Event]) -> Vec<(Uuid, Uuid)> {
        let id = |Event { which, name, told, .. }: &Event| {
            // Not `since`: rows of a group can have the same time, and more than one incident with it.
            let at = told.raised_at;
            let about = serde_json::json!([self.pipeline, self.source, part, which.rule, which.key, name, at]);
            let incident = Uuid::new_v5(&NAMESPACE, about.to_string().as_bytes());
            (Uuid::new_v5(&incident, state(told).as_bytes()), incident)
        };
        events.iter().map(id).collect()
    }

    /// The table's rows for `events`, in the order of their times, without the insertion time that the engine adds.
    /// They come from `part` of the source, and are counted in its state.
    pub(super) fn rows(
        &self,
        part: &str,
        mut events: Vec<Event>,
        whole: &mut Whole,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        if events.is_empty() {
            return Ok(vec![]);
        }
        let place = |event: &Event| {
            let rule = event.variant.as_ref().map_or(usize::MAX, |variant| variant.place);
            (event.told.change.time, rule, event.which.clone(), event.name.clone())
        };
        events.sort_by_cached_key(place);
        let ids = self.ids(part, &events);
        let timestamp = self.schema.field(0).data_type();
        let time = |f: fn(&Change) -> i64| -> ArrayRef {
            let times = TimestampMicrosecondArray::from_iter_values(events.iter().map(|e| f(&e.told.change)));
            Arc::new(times.with_data_type(timestamp.clone()))
        };
        let text = |f: &dyn Fn(&Event) -> Option<String>| -> ArrayRef {
            Arc::new(events.iter().map(f).collect::<StringArray>())
        };
        let id = |f: fn(&(Uuid, Uuid)) -> Uuid| -> ArrayRef {
            Arc::new(StringArray::from_iter_values(ids.iter().map(|both| f(both).to_string())))
        };
        let number =
            |f: fn(&Event) -> Option<i64>| -> ArrayRef { Arc::new(events.iter().map(f).collect::<Int64Array>()) };
        let mut columns = vec![
            time(|change| change.time),
            text(&|e| Some(e.which.rule.to_string())),
            text(&|e| Some(state(&e.told).into())),
        ];
        columns.extend(values_of(events.iter().map(|event| &*event.name), &self.keys)?);
        let first = whole.number(events.len());
        columns.extend([
            time(|change| change.since),
            time(|change| change.until),
            number(|e| e.told.change.rows),
            number(|e| Some(e.told.periods)),
            Arc::new(events.iter().map(|e| e.told.value).collect::<Float64Array>()),
            text(&|e| Some(e.told.change.reason.as_str().into())),
            text(&|e| e.variant.as_ref()?.severity.clone()),
            text(&|e| Some(message(e.variant.as_ref().map(|variant| &variant.kind), &e.told))),
            text(&|e| e.variant.as_ref()?.target.clone()),
            text(&|e| e.variant.as_ref()?.params.clone()),
            id(|(id, _)| *id),
            id(|(_, incident)| *incident),
            text(&|_| Some(self.pipeline.clone())),
            text(&|_| Some(self.source.clone())),
            text(&|e| e.which.key.as_ref().map(ToString::to_string)),
            text(&|e| e.variant.as_ref()?.version.clone()),
            text(&|_| Some(part.into())),
            Arc::new(Int64Array::from_iter_values((first..).take(events.len()))),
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
fn state(told: &Told) -> &'static str {
    if told.change.raised { "raised" } else { "cleared" }
}

/// What happened, for people.
fn message(kind: Option<&RuleKind>, told: &Told) -> String {
    let Told { change, value, periods, .. } = told;
    let message = match (change.reason, change.raised) {
        (Reason::Forgotten, _) => "forgotten: nothing is known of it any more".into(),
        (Reason::While, _) => "the rule doesn't look now: its condition `while` isn't true".into(),
        (Reason::Change, false) => "over, since the rule or its setting has changed or is gone".into(),
        (Reason::NeverSent, _) => "it has never sent a row".into(),
        (_, true) => kind.map_or_else(String::new, |kind| raised(kind, change.reason, value.unwrap_or(f64::NAN))),
        // What cleared it isn't known any more.
        (Reason::Delay, false) => "over since".into(),
        (_, false) => kind.map_or_else(String::new, |kind| cleared(kind, value.unwrap_or(f64::NAN))),
    };
    if *periods > 1 { format!("{message}; {periods} times since the last event") } else { message }
}

fn raised(kind: &RuleKind, reason: Reason, value: f64) -> String {
    match kind {
        RuleKind::Range(RangeRule { column, min: Some(min), .. }) if value < *min => {
            format!("{column} is {value}, under {min}")
        }
        RuleKind::Range(RangeRule { column, max, .. }) => {
            format!("{column} is {value}, over {}", max.unwrap_or(f64::INFINITY))
        }
        RuleKind::RateOfChange(RateRule { column, max, per }) => {
            format!("{column} is {value}, and changed by more than {max} per {}", span(*per))
        }
        RuleKind::Flatline(FlatlineRule { column, held_for, .. }) => {
            format!("{column} has been {value} for {}", span(*held_for))
        }
        RuleKind::MissingData(MissingRule { after, .. }) => format!("no new row for {}", span(*after)),
        RuleKind::Sql(SqlRule { when, .. }) => when.clone(),
        RuleKind::TooOften(TooOftenRule { when, count, within }) => {
            let which = when.as_ref().map_or(String::new(), |when| format!(": {when}"));
            format!("at least {count} rows within {}{which}", span(*within))
        }
        RuleKind::Expected(ExpectedRule { expect, abort: Some(abort), .. }) if reason == Reason::Aborted => {
            format!("{abort}, and before that no row with {expect}")
        }
        // Which of the two it was isn't known any more.
        RuleKind::Expected(ExpectedRule { expect, abort: Some(_), .. }) if reason == Reason::Delay => {
            format!("no row with {expect}")
        }
        RuleKind::Expected(ExpectedRule { expect, within, .. }) => {
            format!("no row within {} with {expect}", span(*within))
        }
    }
}

fn cleared(kind: &RuleKind, value: f64) -> String {
    match kind {
        RuleKind::Range(RangeRule { column, .. }) => format!("{column} is {value}, back in its range"),
        RuleKind::RateOfChange(RateRule { column, max, per }) => {
            format!("{column} is {value}, and changed by no more than {max} per {}", span(*per))
        }
        RuleKind::Flatline(FlatlineRule { column, .. }) => format!("{column} changed to {value}"),
        RuleKind::MissingData(_) => "there is a new row".into(),
        RuleKind::Sql(SqlRule { clear_when: Some(clear), .. }) => clear.clone(),
        RuleKind::Sql(SqlRule { when, clear_when: None, .. }) => format!("not true any more: {when}"),
        RuleKind::TooOften(TooOftenRule { count, within, .. }) => {
            format!("fewer than {count} rows within {}", span(*within))
        }
        RuleKind::Expected(ExpectedRule { expect, .. }) => format!("there is a row with {expect}"),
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
    use timelake::arrow::array::Array;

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
        let (name, source) = ("iot.r_events".parse().unwrap(), "iot.r".parse().unwrap());
        let keys = timelake::parse_schema(keys).unwrap();
        Events::new(lake, name, &Counters::new(pipeline, 0), &source, keys.fields()).unwrap()
    }

    fn variant(rule: &str) -> Arc<Variant> {
        let config = format!("name: p\noutputs: {{table: {{name: iot.r}}}}\nrules: [{rule}]");
        let rule = crate::Config::from_yaml(&config).unwrap().rules.remove(0);
        Arc::new(Variant::new(&rule, None, 0, 0).unwrap())
    }

    /// About the incident of `name` that began at `since`, and was raised 2 µs later if this is its end.
    fn event(name: &str, raised: bool, time: i64, since: i64) -> Event {
        let change = Change { raised, time, since, until: time + 1, rows: Some(4), reason: Reason::Rows };
        let raised_at = if raised { time } else { since + 2 };
        let told = Told { change, value: Some(-2.0), periods: 1, raised_at };
        Event::of(&variant("{name: hot, range: {column: v, min: 0, max: 80}}"), &name.into(), told)
    }

    /// A consumer removes what it has seen by the id. So the two events of an incident have
    /// different ones, and an event that is found again has the one it had.
    #[test]
    fn only_the_same_event_has_the_same_id() {
        let p = events("p", "a:long");
        let id = |events: &Events, event: &Event| events.ids("_all", std::slice::from_ref(event))[0];
        let first = event("one", true, 5, 3);
        let (raised, incident) = id(&p, &first);
        let (cleared, same_incident) = id(&p, &event("one", false, 9, 3));
        assert_eq!(incident, same_incident);
        assert_ne!(raised, cleared);
        // What was counted doesn't matter, nor how it was noticed.
        let mut again = first.clone();
        (again.told.periods, again.told.change.rows, again.told.change.reason) = (2, None, Reason::Delay);
        assert_eq!(id(&p, &again), (raised, incident));
        let (hotter, high) = (Which::new("hotter", None), Which::new("hot", Some("high")));
        let others = [hotter, high].map(|which| Event { which, ..first.clone() });
        for other in others.into_iter().chain([event("two", true, 5, 3), event("one", true, 6, 3)]) {
            assert_ne!(id(&p, &other).1, incident, "{other:?}");
        }
        assert_ne!(id(&events("q", "a:long"), &first).1, incident);
    }

    /// Who reads the events of a part one after the other goes by the numbers.
    #[test]
    fn events_are_numbered_in_the_order_of_their_times() {
        let (events, mut whole) = (events("p", "a:long"), Whole::default());
        let first = whole.number(0);
        let found = vec![event("{}", false, 9, 3), event("{}", true, 5, 3), event("{\"a\":1}", true, 5, 3)];
        let rows = events.rows("part", found, &mut whole).unwrap();
        let numbers =
            |name: &str| rows[0][name].as_primitive::<timelake::arrow::datatypes::Int64Type>().values().to_vec();
        assert_eq!(numbers("seq"), [first, first + 1, first + 2]);
        assert_eq!(
            rows[0]["state"].as_string::<i32>().iter().flatten().collect::<Vec<_>>(),
            ["raised", "raised", "cleared"]
        );
        assert_eq!(rows[0]["part"].as_string::<i32>().value(0), "part");
        assert_eq!(whole.number(0), first + 3);
        assert_eq!(events.rows("part", vec![], &mut whole).unwrap().len(), 0);
    }

    #[test]
    fn a_message_says_what_happened() {
        let kinds = [
            "too_often: {when: a = 1, count: 3, within: 1m}",
            "expected: {start: a = 1, expect: a = 2, abort: a = 3, within: 30s}",
        ];
        let kinds = kinds.map(|kind| {
            let config = format!("name: p\noutputs: {{table: {{name: iot.r}}}}\nrules: [{{name: r, {kind}}}]");
            crate::Config::from_yaml(&config).unwrap().rules.remove(0).kind
        });
        let text = |kind: usize, raised, reason, periods| {
            let mut told = event("one", raised, 5, 3).told;
            (told.change.reason, told.periods) = (reason, periods);
            message(Some(&kinds[kind]), &told)
        };
        assert_eq!(text(0, true, Reason::Rows, 1), "at least 3 rows within 1m: a = 1");
        assert_eq!(text(0, true, Reason::Delay, 7), "at least 3 rows within 1m: a = 1; 7 times since the last event");
        assert_eq!(text(0, false, Reason::Overdue, 1), "fewer than 3 rows within 1m");
        assert_eq!(text(1, true, Reason::Overdue, 1), "no row within 30s with a = 2");
        assert_eq!(text(1, true, Reason::Aborted, 1), "a = 3, and before that no row with a = 2");
        assert_eq!(text(1, true, Reason::Delay, 1), "no row with a = 2");
        assert_eq!(text(1, false, Reason::Rows, 1), "there is a row with a = 2");
        assert_eq!(text(1, false, Reason::Forgotten, 1), "forgotten: nothing is known of it any more");
    }

    /// A series key can have a column with the name of one that every event has.
    #[test]
    fn columns_of_the_series_key_keep_apart_from_the_others() {
        let events = events("p", "site:string, State:string, value:long");
        let names: Vec<_> = events.schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names[..7], ["time", "rule", "state", "site", "series_State", "series_value", "since"]);
        let found = event(r#"{"State":"off","value":8}"#, true, 5, 3);
        let rows = events.rows("part", vec![found], &mut Whole::default()).unwrap();
        let column = |name: &str| rows[0].column_by_name(name).unwrap().clone();
        assert!(column("site").is_null(0));
        assert_eq!(column("series_State").as_string::<i32>().value(0), "off");
        assert_eq!(column("message").as_string::<i32>().value(0), "v is -2, under 0");
    }
}
