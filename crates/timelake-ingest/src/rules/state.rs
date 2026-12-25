//! What the rules remember between commits, series by series, and how it is stored: as Parquet, with
//! a row for each series and rule, which is fast to write and can be queried. The events that were
//! found on the way to this state are in the same file, a row each in a column of their own.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use timelake::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use timelake::arrow::compute::{filter, is_not_null};
use timelake::arrow::datatypes::{DataType, Field, Float64Type, Schema, TimeUnit, TimestampMicrosecondType};
use timelake::datafusion::parquet::arrow::ArrowWriter;
use timelake::datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use timelake::datafusion::parquet::basic::{Compression, Encoding, ZstdLevel};
use timelake::datafusion::parquet::errors::Result as ParquetResult;
use timelake::datafusion::parquet::file::metadata::KeyValue;
use timelake::datafusion::parquet::file::properties::WriterProperties;

use super::check::{Memory, Reading};

/// The form it is stored in, in the file's metadata. A new kind of rule adds columns, which are null in
/// older files, and needs no new version. What an older Timelake would read wrongly does.
const VERSION: &str = "1";
const VERSION_KEY: &str = "timelake.rules-state-version";

/// The id of the table that the state is about, in the file's metadata: one that was dropped and
/// created again has other rows.
const TABLE_KEY: &str = "timelake.table-uuid";

/// The column with the events: a struct of their table's columns, null for what the rules remember.
/// Only a file with events has it.
const EVENT: &str = "event";

/// The rows that are written and read at a time.
const ROWS: usize = 8_192;

/// What the rules remember of the series they have seen.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct State {
    pub series: HashMap<Arc<str>, Series>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Series {
    /// The time of the newest row the rules have looked at (µs). They look at later ones only.
    pub last: i64,
    /// By the rule's name, for those that remember something.
    pub rules: BTreeMap<Arc<str>, Memory>,
}

impl Series {
    fn has_raised(&self) -> bool {
        self.rules.values().any(|memory| memory.raised)
    }
}

impl State {
    /// The time of the newest row of `series` that the rules have looked at.
    pub(super) fn last(&self, series: &str) -> Option<i64> {
        self.series.get(series).map(|s| s.last)
    }

    /// Forgets series until there are at most `most`, first those without an incident, and of these
    /// the ones with the oldest rows. Returns how many incidents were forgotten: they are never
    /// cleared.
    pub(super) fn shrink(&mut self, most: usize) -> usize {
        let extra = self.series.len().saturating_sub(most);
        if extra == 0 {
            return 0;
        }
        // Some more than needed, so that this isn't done for each new series.
        let extra = extra.saturating_add(most / 10).min(self.series.len());
        let mut order: Vec<_> = self.series.iter().map(|(name, s)| (s.has_raised(), s.last, name.clone())).collect();
        order.sort_unstable();
        let forgotten = order.drain(..extra);
        forgotten.filter(|(raised, _, name)| self.series.remove(name).is_some() && *raised).count()
    }

    /// The state for storage, with the id of the `table` it is about, and with `events`, which have
    /// one schema.
    pub(super) fn encode(&self, table: &str, events: &[RecordBatch]) -> ParquetResult<Vec<u8>> {
        // In order, since names that begin alike take little space then.
        let mut series: Vec<_> = self.series.iter().collect();
        series.sort_unstable_by_key(|(name, _)| *name);
        let rows: Vec<_> = series.into_iter().flat_map(|(name, series)| rows_of(name, series)).collect();
        let metadata = [(VERSION_KEY, VERSION), (TABLE_KEY, table)];
        let metadata = metadata.map(|(key, value)| KeyValue::new(key.into(), value.to_string()));
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_column_dictionary_enabled("series".into(), false)
            .set_column_encoding("series".into(), Encoding::DELTA_BYTE_ARRAY)
            .set_key_value_metadata(Some(metadata.into()))
            .build();
        let event = events.first().map(|events| DataType::Struct(events.schema_ref().fields().clone()));
        let fields = own_fields().into_iter().chain(event.clone().map(|event| Field::new(EVENT, event, true)));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let mut out = vec![];
        let mut writer = ArrowWriter::try_new(&mut out, schema.clone(), Some(properties))?;
        for rows in rows.chunks(ROWS) {
            let no_events = event.iter().map(|event| new_null_array(event, rows.len()));
            let columns = columns(rows).into_iter().chain(no_events).collect();
            writer.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
        }
        for events in events {
            let nothing = own_fields().into_iter().map(|field| new_null_array(field.data_type(), events.num_rows()));
            let events: ArrayRef = Arc::new(StructArray::from(events.clone()));
            writer.write(&RecordBatch::try_new(schema.clone(), nothing.chain([events]).collect())?)?;
        }
        writer.close()?;
        Ok(out)
    }

    /// The state in `file` and the events, or none if they are about another table.
    pub(super) fn decode(file: Bytes, table: &str) -> Result<Option<(Self, Vec<RecordBatch>)>, String> {
        let file = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| e.to_string())?;
        let metadata = file.metadata().file_metadata().key_value_metadata();
        let value = |key| metadata?.iter().find(|entry| entry.key == key)?.value.as_deref();
        // The version first: another one can have anything after it.
        match value(VERSION_KEY) {
            Some(VERSION) => {}
            Some(version) => {
                return Err(format!("it has version {version}, and this Timelake reads version {VERSION}"));
            }
            None => return Err("it isn't a state of rules".into()),
        }
        if value(TABLE_KEY) != Some(table) {
            return Ok(None);
        }
        let mut state = Self::default();
        let (mut names, mut events) = (HashSet::new(), vec![]);
        for rows in file.with_batch_size(ROWS).build().map_err(|e| e.to_string())? {
            let rows = rows.map_err(|e| e.to_string())?;
            state.add(&rows, &mut names)?;
            events.extend(events_of(&rows)?);
        }
        Ok(Some((state, events)))
    }

    /// Adds stored `rows`, with the rules' names from `names` or added there.
    fn add(&mut self, rows: &RecordBatch, names: &mut HashSet<Arc<str>>) -> Result<(), String> {
        let columns = Columns::of(rows)?;
        for row in (0..rows.num_rows()).filter(|row| columns.series.is_valid(*row)) {
            let series = self.series.entry(columns.series.value(row).into()).or_default();
            series.last = columns.last.value(row);
            let Some(rule) = columns.rule.is_valid(row).then(|| columns.rule.value(row)) else { continue };
            let rule = names.get(rule).cloned().unwrap_or_else(|| {
                let rule = Arc::<str>::from(rule);
                names.insert(rule.clone());
                rule
            });
            series.rules.insert(rule, columns.memory(row));
        }
        Ok(())
    }
}

/// A row of the stored form: a series, the time of its newest row, and a rule with what it remembers.
type Row<'a> = (&'a str, i64, Option<(&'a str, Memory)>);

/// The rows of `series`: one for each rule, or one without a rule.
fn rows_of<'a>(name: &'a str, series: &'a Series) -> impl Iterator<Item = Row<'a>> {
    let rules = series.rules.iter().map(|(rule, memory)| Some((&**rule, *memory)));
    let none = series.rules.is_empty().then_some(None);
    rules.chain(none).map(move |rule| (name, series.last, rule))
}

/// The events among stored `rows`.
fn events_of(rows: &RecordBatch) -> Result<Option<RecordBatch>, String> {
    let Some(events) = typed(rows, EVENT, |column| column.as_struct_opt())? else { return Ok(None) };
    let events = is_not_null(events).and_then(|is_event| filter(events, &is_event)).map_err(|e| e.to_string())?;
    Ok((!events.is_empty()).then(|| events.as_struct().into()))
}

/// The columns of the stored form for what the rules remember. All of them are null for an event.
fn own_fields() -> Vec<Field> {
    let time = || DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    vec![
        Field::new("series", DataType::Utf8, true),
        Field::new("last", time(), true),
        // Null if no rule remembers anything of the series.
        Field::new("rule", DataType::Utf8, true),
        Field::new("since", time(), true),
        Field::new("raised", DataType::Boolean, true),
        Field::new("before_time", time(), true),
        Field::new("before_value", DataType::Float64, true),
    ]
}

/// The columns of [`own_fields`] for `rows`.
fn columns(rows: &[Row<'_>]) -> Vec<ArrayRef> {
    let memories = || rows.iter().map(|(_, _, rule)| rule.map(|(_, memory)| memory));
    let before = || memories().map(|memory| memory?.before);
    let time = |times: TimestampMicrosecondArray| Arc::new(times.with_timezone("UTC"));
    vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|(series, ..)| series))),
        time(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|(_, last, _)| *last))),
        Arc::new(StringArray::from_iter(rows.iter().map(|(_, _, rule)| rule.map(|(name, _)| name)))),
        time(TimestampMicrosecondArray::from_iter(memories().map(|memory| memory?.since))),
        Arc::new(BooleanArray::from_iter(memories().map(|memory| Some(memory?.raised)))),
        time(TimestampMicrosecondArray::from_iter(before().map(|before| Some(before?.time)))),
        Arc::new(Float64Array::from_iter(before().map(|before| Some(before?.value)))),
    ]
}

/// The columns of stored rows, by name: a file can lack those that a later Timelake has added.
struct Columns<'a> {
    series: &'a StringArray,
    last: &'a TimestampMicrosecondArray,
    rule: &'a StringArray,
    since: Option<&'a TimestampMicrosecondArray>,
    raised: Option<&'a BooleanArray>,
    before: Option<(&'a TimestampMicrosecondArray, &'a Float64Array)>,
}

impl<'a> Columns<'a> {
    fn of(rows: &'a RecordBatch) -> Result<Self, String> {
        let text = |name| typed(rows, name, |column| column.as_string_opt::<i32>());
        let time = |name| typed(rows, name, |column| column.as_primitive_opt::<TimestampMicrosecondType>());
        let missing = |name: &str| format!("it has no column {name:?}");
        let value = typed(rows, "before_value", |column| column.as_primitive_opt::<Float64Type>())?;
        Ok(Self {
            series: text("series")?.ok_or_else(|| missing("series"))?,
            last: time("last")?.ok_or_else(|| missing("last"))?,
            rule: text("rule")?.ok_or_else(|| missing("rule"))?,
            since: time("since")?,
            raised: typed(rows, "raised", |column| column.as_boolean_opt())?,
            before: time("before_time")?.zip(value),
        })
    }

    /// What the rule of `row` remembers.
    fn memory(&self, row: usize) -> Memory {
        let before = self.before.filter(|(time, value)| time.is_valid(row) && value.is_valid(row));
        Memory {
            since: self.since.filter(|since| since.is_valid(row)).map(|since| since.value(row)),
            raised: self.raised.is_some_and(|raised| raised.is_valid(row) && raised.value(row)),
            before: before.map(|(time, value)| Reading { time: time.value(row), value: value.value(row) }),
        }
    }
}

/// The column `name` of `rows`, if there is one, as the type that `cast` gives it.
fn typed<'a, T>(
    rows: &'a RecordBatch,
    name: &str,
    cast: impl Fn(&'a ArrayRef) -> Option<&'a T>,
) -> Result<Option<&'a T>, String> {
    let Some(column) = rows.column_by_name(name) else { return Ok(None) };
    let wrong = || format!("its column {name:?} has the type {}", column.data_type());
    cast(column).ok_or_else(wrong).map(Some)
}

/// `memory` after it was stored and read.
#[cfg(test)]
pub(super) fn stored(memory: Memory) -> Memory {
    let series = Series { last: 0, rules: BTreeMap::from([("r".into(), memory)]) };
    let file = State { series: HashMap::from([("s".into(), series)]) }.encode("t", &[]).unwrap();
    State::decode(file.into(), "t").unwrap().unwrap().0.series["s"].rules["r"]
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::Int64Array;
    use timelake::arrow::compute::concat_batches;

    use super::*;

    fn series(last: i64, raised: bool) -> Series {
        let memory = Memory { since: Some(last - 1), raised, before: Some(Reading { time: last, value: 0.1 + 0.2 }) };
        Series { last, rules: BTreeMap::from([("hot".into(), memory)]) }
    }

    /// A file with `rows` and `metadata`.
    fn file(rows: &RecordBatch, metadata: &[(&str, &str)]) -> Bytes {
        let metadata = metadata.iter().map(|(key, value)| KeyValue::new((*key).into(), (*value).to_string()));
        let properties = WriterProperties::builder().set_key_value_metadata(Some(metadata.collect())).build();
        let mut writer = ArrowWriter::try_new(vec![], rows.schema(), Some(properties)).unwrap();
        writer.write(rows).unwrap();
        writer.into_inner().unwrap().into()
    }

    #[test]
    fn a_state_comes_back_as_it_was_stored() {
        let mut state = State::default();
        let mut several = series(5, true);
        several.rules.insert("stuck".into(), Memory { before: None, ..several.rules["hot"] });
        several.rules.insert("fast".into(), Memory::default());
        state.series.insert(r#"{"device":"a\"\n"}"#.into(), several);
        state.series.insert("{}".into(), Series { last: i64::MIN, rules: BTreeMap::new() });
        // More than are written or read at a time.
        for n in 0..ROWS {
            state.series.insert(n.to_string().into(), series(5, n % 2 == 0));
        }
        let bytes = Bytes::from(state.encode("one", &[]).unwrap());
        assert_eq!(State::decode(bytes.clone(), "another"), Ok(None));
        assert_eq!(State::decode(bytes, "one"), Ok(Some((state, vec![]))));
        let none = State::default().encode("one", &[]).unwrap();
        assert_eq!(State::decode(none.into(), "one"), Ok(Some((State::default(), vec![]))));
    }

    /// Whoever finds events in a state writes them as they are. So each has its values and types, a
    /// column that has the name of one of the state's own included.
    #[test]
    fn events_come_back_as_they_were_stored() {
        let schema = timelake::parse_schema("time:timestamptz, series:string, device:long, value:double").unwrap();
        let events = |from: i64, count: i64| {
            let numbers = || (from..from + count).map(|n| (n % 3 > 0).then_some(n));
            let times = TimestampMicrosecondArray::from_iter_values(from..from + count);
            let columns: Vec<ArrayRef> = vec![
                Arc::new(times.with_data_type(schema.field(0).data_type().clone())),
                Arc::new(StringArray::from_iter(numbers().map(|n| n.map(|n| n.to_string())))),
                Arc::new(Int64Array::from_iter(numbers())),
                Arc::new(Float64Array::from_iter(numbers().map(|n| n.map(|_| 0.1 + 0.2)))),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let mut state = State::default();
        for n in 0..10 {
            state.series.insert(n.to_string().into(), series(n, true));
        }
        // More than are read at a time, and none that the rules remember.
        let many = i64::try_from(ROWS).unwrap() + 5;
        for (state, stored) in [(&state, vec![events(0, 2), events(2, many)]), (&State::default(), vec![events(0, 1)])]
        {
            let bytes = state.encode("one", &stored).unwrap();
            let (back, read) = State::decode(bytes.into(), "one").unwrap().unwrap();
            assert_eq!(&back, state);
            let together = |events: &[RecordBatch]| concat_batches(&schema, events).unwrap();
            assert_eq!(together(&read), together(&stored));
        }
    }

    #[test]
    fn a_value_that_is_not_finite_comes_back_too() {
        for value in [f64::NAN, f64::NEG_INFINITY, -0.0] {
            let back = stored(Memory { before: Some(Reading { time: 1, value }), ..Memory::default() });
            assert_eq!(back.before.unwrap().value.to_bits(), value.to_bits());
        }
    }

    /// Never an empty state: the rules would begin anew without a word.
    #[test]
    fn a_state_that_cannot_be_read_is_an_error() {
        let refused = |name: &str, metadata: &[(&str, &str)]| {
            let rows = RecordBatch::try_from_iter([(name, Arc::new(Float64Array::from(vec![1.0])) as _)]).unwrap();
            State::decode(file(&rows, metadata), "one").unwrap_err()
        };
        let known = [(VERSION_KEY, VERSION), (TABLE_KEY, "one")];
        let newer = refused("other", &[(VERSION_KEY, "2"), (TABLE_KEY, "one")]);
        assert_eq!(newer, "it has version 2, and this Timelake reads version 1");
        assert_eq!(refused("other", &known), r#"it has no column "series""#);
        assert_eq!(refused("series", &known), r#"its column "series" has the type Float64"#);
        assert_eq!(refused("series", &[(TABLE_KEY, "one")]), "it isn't a state of rules");
        State::decode(Bytes::from_static(b"{}"), "one").unwrap_err();
    }

    /// The columns of a kind of rule that came later are missing in an older file, and those of one that
    /// this version doesn't know are left alone.
    #[test]
    fn a_state_with_other_columns_is_read() {
        let memory = Memory { since: Some(3), raised: true, before: Some(Reading { time: 5, value: 1.5 }) };
        let schema = Arc::new(Schema::new(own_fields()));
        let rows = RecordBatch::try_new(schema, columns(&[("s", 7, Some(("hot", memory)))])).unwrap();
        let read = |names: &[&str]| {
            let kept = names.iter().map(|name| (*name, rows[*name].clone(), true));
            let rows = RecordBatch::try_from_iter_with_nullable(kept.chain([("later", rows["last"].clone(), true)]));
            let bytes = file(&rows.unwrap(), &[(VERSION_KEY, VERSION), (TABLE_KEY, "one")]);
            let series = State::decode(bytes, "one").unwrap().unwrap().0.series["s"].clone();
            (series.last, series.rules["hot"])
        };
        assert_eq!(read(&["last", "rule", "series"]), (7, Memory::default()));
        assert_eq!(read(&["since", "last", "rule", "series"]), (7, Memory { since: Some(3), ..Memory::default() }));
        let all: Vec<_> = rows.schema_ref().fields().iter().map(|field| field.name().as_str()).collect();
        assert_eq!(read(&all), (7, memory));
    }

    /// An incident that is forgotten is never cleared, so those go last.
    #[test]
    fn the_series_heard_of_longest_ago_are_forgotten_first() {
        let mut state = State::default();
        for (name, last, raised) in [("a", 1, true), ("b", 3, false), ("c", 2, false), ("d", 4, true)] {
            state.series.insert(name.into(), series(last, raised));
        }
        let names = |state: &State| {
            let mut names: Vec<_> = state.series.keys().map(ToString::to_string).collect();
            names.sort();
            names.concat()
        };
        assert_eq!((state.shrink(4), names(&state)), (0, "abcd".into()));
        assert_eq!((state.shrink(3), names(&state)), (0, "abd".into()));
        assert_eq!((state.shrink(1), names(&state)), (1, "d".into()));
    }
}
