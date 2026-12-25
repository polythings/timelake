//! Series without new rows. No row shows that, so the newest one of each series is compared with
//! the clock from time to time.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use timelake::arrow::array::{Array, BooleanArray, RecordBatch};
use timelake::arrow::datatypes::SchemaRef;
use timelake::arrow::error::ArrowError;
use timelake::{Session, TableName, align_batch};

use super::check::Memory;
use super::condition::Condition;
use super::events::Event;
use super::located::Located;
use super::readings::{AHEAD, Found, joined};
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
    /// How many series had a row from the future as their newest one when somebody looked last.
    pub unclear: AtomicUsize,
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
    ///
    /// Nothing says which row is the newest one of a series that has a row from the future. If the state
    /// has the series, it knows the last row before. Of the others nothing is said, and
    /// [`Found::skipped`] counts all of them.
    pub(super) fn look_at(
        &self,
        newest: &[RecordBatch],
        state: &mut State,
        from: i64,
        now: i64,
    ) -> Result<Found, ArrowError> {
        let located = Located::new(newest, &self.keys, self.time)?;
        let counts = self.rules.iter().map(|rule| rule.counts(newest)).collect::<Result<Vec<_>, _>>()?;
        let mut open = std::mem::take(&mut state.series);
        let (mut events, mut skipped) = (vec![], 0);
        for (row, (&series, last)) in located.series.iter().zip(&located.times).enumerate() {
            let Some(last) = *last else { continue };
            let name = &located.names[series];
            let known = open.remove(name);
            let last = if last <= now.saturating_add(AHEAD) {
                last
            } else {
                skipped += 1;
                let Some(known) = &known else { continue };
                known.last
            };
            let mut rules = known.map_or_default(|known| known.rules);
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
        Ok(Found { located, events, skipped, ..Found::default() })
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

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{ArrayRef, StringArray, TimestampMicrosecondArray};

    use super::*;

    const HOUR: i64 = 3_600_000_000;

    fn missing() -> Missing {
        let rule =
            |index, name: &str, hours| MissingData { index, name: name.into(), filter: None, after: hours * HOUR };
        Missing {
            rules: vec![rule(0, "silent", 2), rule(1, "longer", 24)],
            every: Duration::from_secs(60),
            schema: timelake::parse_schema("time:timestamptz, device:string").unwrap(),
            keys: vec![1],
            time: 0,
            unclear: AtomicUsize::new(0),
        }
    }

    /// The events of a look at hour `now`, when the newest rows are those: `device state rule time since`, in
    /// hours. And how many series it couldn't say anything new about.
    fn look(missing: &Missing, state: &mut State, now: i64, newest: &[(&str, i64)]) -> (Vec<String>, usize) {
        let times = TimestampMicrosecondArray::from_iter_values(newest.iter().map(|(_, hour)| hour * HOUR));
        let devices = StringArray::from_iter_values(newest.iter().map(|(device, _)| device));
        let columns: Vec<ArrayRef> = vec![Arc::new(times.with_timezone("+00:00")), Arc::new(devices)];
        let rows = RecordBatch::try_new(missing.schema.clone(), columns).unwrap();
        let found = missing.look_at(&[rows], state, 0, now * HOUR).unwrap();
        let line = |event: &Event| {
            let state = if event.raised { "raised" } else { "cleared" };
            let device = newest[event.series].0;
            format!("{device} {state} {} {} {}", missing.rules[event.rule].name, event.time / HOUR, event.since / HOUR)
        };
        (found.events.iter().map(line).collect(), found.skipped)
    }

    /// Which row is the newest one that can be right is known only of a series with an open incident.
    #[test]
    fn a_row_from_the_future_is_not_gone_by() {
        let (missing, mut state) = (missing(), State::default());
        let mut look = |now, newest: &[(&str, i64)]| look(&missing, &mut state, now, newest);
        assert_eq!(look(100, &[("a", 95), ("b", 99)]), (vec!["a raised silent 97 95".to_string()], 0));
        assert_eq!(look(100, &[("a", 9_000), ("b", 9_000)]), (vec![], 2));
        assert_eq!(look(120, &[("a", 9_000), ("b", 9_000)]), (vec!["a raised longer 119 95".to_string()], 2));
        assert_eq!(look(121, &[("a", 9_000), ("b", 9_000), ("c", 122)]), (vec![], 2));
        // The rows are gone, or another program has corrected them.
        let cleared = ["a cleared silent 120 95", "a cleared longer 120 95"].map(String::from);
        assert_eq!(look(121, &[("a", 120), ("b", 120), ("c", 122)]), (cleared.into(), 0));
        let time_has_come = ["a", "b"].map(|device| format!("{device} raised silent 9002 9000"));
        assert_eq!(look(9_003, &[("a", 9_000), ("b", 9_000)]), (time_has_come.into(), 0));
    }
}
