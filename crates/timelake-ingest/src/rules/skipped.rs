//! Commits that a rule failed on. Their rows are in the table and acknowledged, and the other rules have looked at
//! them. The state remembers the commit until the rule has done so, too (spec 36, D48): when a pipeline starts,
//! and when somebody asks for it.

use chrono::Utc;
use timelake::Table;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::compute::interleave_record_batch;
use timelake::arrow::error::ArrowError;

use super::located::Located;
use super::readings::Found;
use super::state::{Skipped, State};
use super::{Looked, Rules, WHOLE, guarded};
use crate::destination::AppendError;

/// What to do with a commit whose rows can't be told from others any more, or on which the rule fails again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Otherwise {
    Keep,
    Forget,
}

impl Rules {
    /// Looks again at the commits that a rule failed on in `part`, and stores what comes of it.
    pub(crate) async fn retry(&self, part: &str, otherwise: Otherwise) -> Result<(), AppendError> {
        if self.until_stored(part, || self.look_at_skipped(part, otherwise)).await? {
            self.publish_now(part).await?;
        }
        Ok(())
    }

    async fn look_at_skipped(&self, part: &str, otherwise: Otherwise) -> Result<Looked, AppendError> {
        let mut known = self.journal.read(part).await?;
        let state = &mut known.state;
        state.keep_rules(&self.names);
        let before = state.whole.clone();
        let table = self.lake.table(&self.source).await?;
        if !self.is_for(&table) {
            return Ok(Looked::Stored { events: 0 });
        }
        let mut events = vec![];
        for mut skipped in std::mem::take(&mut state.whole.skipped) {
            let now = Utc::now().timestamp_micros();
            let found = match rows_of(&table, &skipped).await? {
                Some(rows) => self.look_at_one(&skipped, &rows, part == WHOLE, state, now),
                None => Err("the table's history doesn't have the commit any more".into()),
            };
            match found {
                Ok(found) => events.extend(found.events),
                Err(reason) => {
                    let left = if otherwise == Otherwise::Keep { "still can't look" } else { "never looks" };
                    let rule = skipped.rule.as_deref().unwrap_or("all rules");
                    tracing::error!(
                        pipeline = %self.counters.pipeline, part, rule, batches = ?skipped.batches,
                        "the rule {left} at {} rows that it failed on: {reason}", skipped.rows
                    );
                    if otherwise == Otherwise::Keep {
                        skipped.reason = reason;
                        state.whole.skipped.push(skipped);
                    }
                }
            }
        }
        if otherwise == Otherwise::Forget {
            state.whole.more_skipped = 0;
        }
        if state.whole == before {
            self.journal.keep(part, known);
            return Ok(Looked::Stored { events: 0 });
        }
        let due = self.what_is_over(state, i64::MIN, self.from(), &mut Found::default());
        let events = self.finish(part, state, events).map_err(timelake::Error::from)?;
        let (count, left) = (events.iter().map(RecordBatch::num_rows).sum(), state.whole.count_skipped());
        if !self.journal.write(part, known, events).await? {
            return Ok(Looked::Refused);
        }
        self.note(&self.journal, part, due, left);
        Ok(Looked::Stored { events: count })
    }

    fn look_at_one(
        &self,
        skipped: &Skipped,
        rows: &[RecordBatch],
        is_whole: bool,
        state: &mut State,
        now: i64,
    ) -> Result<Found, String> {
        let before = state.clone();
        let found = if let Some(name) = &skipped.rule {
            let rule = self.readings.iter().find(|rule| rule.name == *name);
            let rule = rule.ok_or_else(|| format!("there is no rule {name:?} any more"))?;
            self.look_again(rule, rows, is_whole, state, now)
        } else {
            guarded(|| self.look_at(&self.in_time_order(rows, is_whole, state)?, &skipped.batches, state, now))
        };
        // A rule that failed on it again by itself has left its own note.
        let fails_again = state.whole.skipped.len() > before.whole.skipped.len();
        found.and_then(|found| if fails_again { Err("a rule fails on it".into()) } else { Ok(found) }).inspect_err(
            |_| {
                *state = before;
            },
        )
    }

    /// `rows` of a commit, which files have in another order. A commit can have rows that came through other parts of
    /// the source: unless this one `is_whole`, only those of series that it knows are returned.
    fn in_time_order(
        &self,
        rows: &[RecordBatch],
        is_whole: bool,
        state: &State,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let rows = rows.iter().map(|rows| self.in_schema(rows)).collect::<Result<Vec<_>, _>>()?;
        let located = Located::new(&rows, &self.groupings[0], self.time)?;
        let is_known = |row: &usize| is_whole || state.series.contains_key(&located.names[located.series[*row]]);
        let mut order: Vec<usize> = (0..located.times.len()).filter(is_known).collect();
        if order.is_empty() {
            return Ok(vec![]);
        }
        order.sort_by_key(|row| located.times[*row]);
        let places: Vec<_> =
            rows.iter().enumerate().flat_map(|(b, rows)| (0..rows.num_rows()).map(move |row| (b, row))).collect();
        let order: Vec<_> = order.into_iter().map(|row| places[row]).collect();
        Ok(vec![interleave_record_batch(&rows.iter().collect::<Vec<_>>(), &order)?])
    }
}

/// The rows of the commit, if the table still has all of them.
async fn rows_of(table: &Table, skipped: &Skipped) -> Result<Option<Vec<RecordBatch>>, AppendError> {
    let mut all = vec![];
    for batch in &skipped.batches {
        let Some(rows) = table.rows_of_batch(batch).await? else { return Ok(None) };
        all.extend(rows);
    }
    Ok(Some(all))
}
