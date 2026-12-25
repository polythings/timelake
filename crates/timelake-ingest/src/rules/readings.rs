//! Looking at the rows of a flush: each series by itself, one row after the other.

use std::sync::Arc;

use timelake::align_batch;
use timelake::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, RecordBatch};
use timelake::arrow::compute::{cast, concat};
use timelake::arrow::datatypes::DataType;
use timelake::arrow::error::ArrowError;

use super::Rules;
use super::check::{Change, Check, Memory, Seen};
use super::condition::Condition;
use super::events::Event;
use super::located::Located;
use super::state::State;

/// How far ahead of the clock the time of a row may be (µs). A device whose clock is wrong could
/// otherwise keep the rules from looking at anything it sends until that time has come.
pub(super) const AHEAD: i64 = 3_600_000_000;

/// A rule that looks at each row.
#[derive(Debug)]
pub(super) struct ReadingRule {
    /// Its position in the configuration.
    pub index: usize,
    pub name: Arc<str>,
    pub filter: Option<Condition>,
    /// The column of the value, for a rule about one or for its events.
    pub column: Option<usize>,
    /// `when` and `clear_when` of a rule in SQL.
    pub conditions: Option<(Condition, Option<Condition>)>,
    pub check: Check,
}

/// What a rule has to know about each row of a flush.
struct Signals {
    /// Whether the row counts (`where`).
    counts: Option<BooleanArray>,
    value: Option<Float64Array>,
    conditions: Option<(BooleanArray, Option<BooleanArray>)>,
}

impl ReadingRule {
    /// The signals of `rows`, and how many rows one of the conditions failed on.
    fn signals(&self, rows: &[RecordBatch]) -> Result<(Signals, usize), ArrowError> {
        let mut failed = 0;
        let mut evaluate = |condition: &Condition| {
            let parts = rows.iter().map(|rows| {
                let (found, more) = condition.evaluate(rows);
                failed += more;
                found
            });
            joined(&parts.collect::<Vec<_>>())
        };
        let counts = self.filter.as_ref().map(&mut evaluate).transpose()?;
        let conditions = match &self.conditions {
            Some((when, clear)) => Some((evaluate(when)?, clear.as_ref().map(&mut evaluate).transpose()?)),
            None => None,
        };
        let value = match self.column {
            Some(column) => {
                let parts = rows.iter().map(|rows| cast(rows.column(column), &DataType::Float64));
                let parts = parts.collect::<Result<Vec<ArrayRef>, _>>()?;
                let parts: Vec<Float64Array> = parts.iter().map(|part| part.as_primitive().clone()).collect();
                Some(joined(&parts)?)
            }
            None => None,
        };
        Ok((Signals { counts, value, conditions }, failed))
    }
}

/// `parts` one after the other.
pub(super) fn joined<A: Array + Clone + 'static>(parts: &[A]) -> Result<A, ArrowError> {
    let all = concat(&parts.iter().map(|part| part as &dyn Array).collect::<Vec<_>>())?;
    let all = all.as_any().downcast_ref::<A>().cloned();
    all.ok_or_else(|| ArrowError::ComputeError("joining arrays changed their type".into()))
}

/// Whether a condition is true, unless it is null.
fn at(condition: &BooleanArray, row: usize) -> Option<bool> {
    condition.is_valid(row).then(|| condition.value(row))
}

impl Signals {
    /// The value of a row, if it has one that is a number.
    fn value(&self, row: usize) -> Option<f64> {
        self.value.as_ref().filter(|v| v.is_valid(row)).map(|v| v.value(row))
    }

    /// What `row` says, if it says anything.
    fn seen(&self, row: usize) -> Option<Seen> {
        if self.counts.as_ref().is_some_and(|counts| at(counts, row) != Some(true)) {
            return None;
        }
        let Some((when, clear)) = &self.conditions else { return self.value(row).map(Seen::Value) };
        let when = at(when, row)?;
        let clear = match clear {
            Some(clear) => at(clear, row).unwrap_or(false),
            None => !when,
        };
        Some(Seen::Condition { when, clear })
    }
}

/// What the rules found in the rows of a flush, or in the newest ones of all series.
#[derive(Debug, Default)]
pub(super) struct Found {
    pub located: Located,
    /// In the order of their times.
    pub events: Vec<Event>,
    /// Rows that weren't gone by: late ones, and those from the future.
    pub skipped: usize,
    /// How often a condition failed on a row.
    pub failed: usize,
}

impl Rules {
    /// Whether the rules would look at one of `rows`, going on from `state`.
    pub(super) fn is_new(&self, rows: &[RecordBatch], state: &State, now: i64) -> Result<bool, ArrowError> {
        let rows = rows.iter().map(|rows| self.in_schema(rows)).collect::<Result<Vec<_>, _>>()?;
        Ok(!in_order(&Located::new(&rows, &self.keys, self.time)?, state, now).is_empty())
    }

    /// What the rules find in `rows`, in the order they arrived, and remember of them in `state`.
    /// `now` is the time of the clock (µs).
    pub(super) fn look_at(&self, rows: &[RecordBatch], state: &mut State, now: i64) -> Result<Found, ArrowError> {
        let rows = rows.iter().filter(|rows| rows.num_rows() > 0).map(|rows| self.in_schema(rows));
        let rows = rows.collect::<Result<Vec<_>, _>>()?;
        let located = Located::new(&rows, &self.keys, self.time)?;
        let order = in_order(&located, state, now);
        let mut found = Found { skipped: located.times.len() - order.len(), ..Found::default() };
        let mut signals = vec![];
        for rule in self.readings.iter().filter(|_| !order.is_empty()) {
            let (of_rule, failed) = rule.signals(&rows)?;
            signals.push(of_rule);
            found.failed += failed;
        }
        for of_series in order.chunk_by(|a, b| located.series[*a] == located.series[*b]) {
            let series = located.series[of_series[0]];
            let known = state.series.entry(located.names[series].clone()).or_default();
            for (rule, signals) in self.readings.iter().zip(&signals) {
                let mut memory = known.rules.remove(&rule.name).unwrap_or_default();
                for &row in of_series {
                    let (Some(time), Some(seen)) = (located.times[row], signals.seen(row)) else { continue };
                    if let Some(Change { raised, since }) = rule.check.next(&mut memory, time, seen) {
                        let value = signals.value(row);
                        found.events.push(Event { rule: rule.index, series, raised, time, since, value });
                    }
                }
                if memory != Memory::default() {
                    known.rules.insert(rule.name.clone(), memory);
                }
            }
            known.last = of_series.last().and_then(|row| located.times[*row]).unwrap_or(known.last);
        }
        found.events.sort_by_key(|event| event.time);
        found.located = located;
        Ok(found)
    }

    /// `rows`, which may be from before a change of the table's schema, in the one it has now.
    pub(super) fn in_schema(&self, rows: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        let schema = rows.schema();
        let there = (0..schema.fields().len()).filter(|i| self.schema.field_with_name(schema.field(*i).name()).is_ok());
        let there: Vec<usize> = there.collect();
        align_batch(&rows.project(&there)?, &self.schema).map_err(|e| ArrowError::ExternalError(e.into()))
    }
}

/// The rows to look at, series by series and in the order they arrived. One that isn't newer than
/// every earlier row of its series is left out. So what is found depends on the order of the rows
/// only, and not on how they were cut into batches and commits. A row from the future is left out
/// too.
fn in_order(located: &Located, state: &State, now: i64) -> Vec<usize> {
    let mut newest: Vec<_> = located.names.iter().map(|name| state.last(name)).collect();
    let latest = now.saturating_add(AHEAD);
    let mut rows: Vec<usize> = (0..located.times.len()).collect();
    rows.retain(|row| {
        let newest = &mut newest[located.series[*row]];
        let Some(time) = located.times[*row] else { return false };
        let is_new = time <= latest && newest.is_none_or(|newest| time > newest);
        if is_new {
            *newest = Some(time);
        }
        is_new
    });
    rows.sort_by_key(|row| located.series[*row]);
    rows
}
