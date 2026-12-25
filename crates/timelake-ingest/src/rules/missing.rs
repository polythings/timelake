//! Series without new rows. No row shows that, so the newest one of each series is compared with
//! the clock from time to time.

use std::sync::Arc;
use std::time::Duration;

use timelake::arrow::array::{Array, BooleanArray, RecordBatch};
use timelake::arrow::datatypes::SchemaRef;
use timelake::arrow::error::ArrowError;
use timelake::{Session, TableName, align_batch};

use super::check::Memory;
use super::condition::Condition;
use super::events::Event;
use super::located::Located;
use super::readings::joined;
use super::state::{Series, State};

/// The rules about missing data, and what they need of the table.
#[derive(Debug)]
pub(super) struct Missing {
    pub rules: Vec<MissingData>,
    /// How often to look.
    pub every: Duration,
    /// The columns of the series key, the time, and those that the conditions use.
    pub schema: SchemaRef,
    /// The positions of the series key's columns in `schema`, and of the time.
    pub keys: Vec<usize>,
    pub time: usize,
}

#[derive(Debug)]
pub(super) struct MissingData {
    /// Its position in the configuration.
    pub index: usize,
    pub name: Arc<str>,
    /// On the columns of [`Missing::schema`].
    pub filter: Option<Condition>,
    /// How old the newest row may be (µs).
    pub after: i64,
}

impl Missing {
    /// The newest row of each series in `table`: from its last-value index, if it has one.
    pub(super) async fn newest(&self, session: &Session, table: &TableName) -> timelake::Result<Vec<RecordBatch>> {
        let columns: Vec<&str> = self.schema.fields().iter().map(|f| f.name().as_str()).collect();
        let rows = session.latest(table.clone()).await?.select_columns(&columns)?.collect().await?;
        rows.iter().map(|rows| Ok(align_batch(rows, &self.schema)?)).collect()
    }

    /// The incidents that begin or end with `newest`, the newest rows of all series. Those that are
    /// open are in `state`. A series counts as heard of at `from` at the latest. Times are in µs.
    pub(super) fn look_at(
        &self,
        newest: &[RecordBatch],
        state: &mut State,
        from: i64,
        now: i64,
    ) -> Result<(Located, Vec<Event>), ArrowError> {
        let located = Located::new(newest, &self.keys, self.time)?;
        let counts = self.rules.iter().map(|rule| rule.counts(newest)).collect::<Result<Vec<_>, _>>()?;
        let mut open = std::mem::take(&mut state.series);
        let mut events = vec![];
        for (row, (&series, last)) in located.series.iter().zip(&located.times).enumerate() {
            let Some(last) = *last else { continue };
            let name = &located.names[series];
            let Series { mut rules, .. } = open.remove(name).unwrap_or_default();
            for (rule, counts) in self.rules.iter().zip(&counts) {
                let event = |raised, time, since| Event { rule: rule.index, series, raised, time, since, value: None };
                if let Some(since) = rules.get(&rule.name).and_then(|memory| memory.since).filter(|since| last > *since)
                {
                    rules.remove(&rule.name);
                    events.push(event(false, last, since));
                }
                let counts = counts.as_ref().is_none_or(|counts| counts.is_valid(row) && counts.value(row));
                let overdue = now.saturating_sub(last.max(from)) > rule.after;
                if counts && overdue && !rules.contains_key(&rule.name) {
                    rules.insert(rule.name.clone(), Memory { since: Some(last), raised: true, before: None });
                    // Not the time of looking: the event is the same whenever that was.
                    events.push(event(true, last.saturating_add(rule.after), last));
                }
            }
            if !rules.is_empty() {
                state.series.insert(name.clone(), Series { last, rules });
            }
        }
        // What is left in `open` isn't in the table any more, so no row can end it.
        Ok((located, events))
    }
}

impl MissingData {
    /// Whether the rule is about each of `rows`.
    fn counts(&self, rows: &[RecordBatch]) -> Result<Option<BooleanArray>, ArrowError> {
        let Some(filter) = &self.filter else { return Ok(None) };
        let parts: Vec<BooleanArray> = rows.iter().map(|rows| filter.evaluate(rows).0).collect();
        // Without rows there is nothing to join.
        if parts.is_empty() { Ok(None) } else { joined(&parts).map(Some) }
    }
}
