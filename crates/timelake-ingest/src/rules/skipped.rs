//! Commits that a rule failed on. Their rows are in the table and acknowledged, and the other rules have looked at
//! them. The state remembers the commit until the rule has done so, too, and its rows are in a file beside the state
//! (spec 36, D48).
//!
//! A failure can pass, such as one for lack of memory. So the rule tries the commit again with each of the next looks,
//! and those that come after it wait: it finds what it would have found without the failure, only later. If it fails too
//! often, it goes on without the commit, and looks at it again when a pipeline starts, or when somebody asks for it.

use std::sync::Arc;

use timelake::arrow::array::RecordBatch;

use super::in_force::InForce;
use super::journal::Journal;
use super::readings::{Commit, Found};
use super::state::{Skipped, State};
use super::{Look, Rules, guarded};
use crate::destination::AppendError;
use crate::error::Error;

/// What to do with a commit whose rows are gone, or on which the rule fails again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Otherwise {
    Keep,
    Forget,
}

impl Rules {
    /// Looks again at the commits that a rule failed on in `part`, and stores what comes of it.
    pub(crate) async fn retry(&self, part: &str, otherwise: Otherwise) -> Result<(), AppendError> {
        let look = Look { retry: Some(otherwise), ..self.clock() };
        if self.until_stored(part, || self.look_from(&self.journal, part, look)).await? {
            self.publish_now(part).await?;
        }
        Ok(())
    }

    /// Looks again at the commits in `state` for which their rules wait, or with `retry` at all of them.
    pub(super) async fn catch_up(
        &self,
        journal: &Journal,
        in_force: &InForce,
        part: &str,
        state: &mut State,
        retry: Option<Otherwise>,
    ) -> Result<Found, AppendError> {
        let mut found = Found::default();
        if retry != Some(Otherwise::Forget)
            && !state.whole.skipped.iter().any(|skipped| retry.is_some() || skipped.waits())
        {
            return Ok(found);
        }
        for skipped in std::mem::take(&mut state.whole.skipped) {
            // In their order: one that has to be tried once more holds up those after it.
            let is_held_up = state.whole.waits(None) || state.whole.waits(skipped.rule.as_ref());
            if is_held_up || retry.is_none() && !skipped.waits() {
                state.whole.skipped.push(skipped);
                continue;
            }
            // Not an error of the look: a file that can't be read would keep later rows from the table.
            let rows = journal.rows(part, &skipped.file).await;
            let is_gone = matches!(rows, Ok(None));
            let looked = match rows {
                Ok(Some(rows)) => in_force.look_at_one(&skipped, &rows, state),
                Ok(None) => Err("somebody has removed the file with its rows".into()),
                Err(e) => Err(format!("the file with its rows can't be read: {}", Error::from(e))),
            };
            match looked {
                Ok(more) => found.join(more),
                Err(reason) => {
                    let left = if retry == Some(Otherwise::Forget) { "never looks" } else { "still can't look" };
                    let rule = skipped.rule.as_deref().unwrap_or("all rules");
                    tracing::error!(
                        pipeline = %self.counters.pipeline, part, rule, batches = ?skipped.batches,
                        "the rule {left} at {} rows that it failed on: {reason}", skipped.rows
                    );
                    if retry == Some(Otherwise::Forget) {
                        found.skipped += skipped.rows;
                        state.never_looks(skipped.rule.as_ref());
                        state.whole.lose(&skipped);
                    } else {
                        let (rule, has_waited) = (skipped.rule.clone(), skipped.waits());
                        state.whole.skip_again(skipped, reason, is_gone);
                        if has_waited && state.whole.has_given_up(rule.as_ref()) {
                            state.forget_while(rule.as_ref());
                        }
                    }
                }
            }
        }
        if retry == Some(Otherwise::Forget) {
            in_force.forget_lost(state);
        }
        state.tidy_behind();
        Ok(found)
    }
}

impl InForce {
    /// Forgets the commits that no rule can look at again, and with them the waits that a row in one of them could end:
    /// nobody could tell later why these say nothing.
    pub(super) fn forget_lost(&self, state: &mut State) {
        let State { series, groups, whole } = state;
        for rule in self.readings.iter().filter(|rule| whole.has_lost(&rule.name)) {
            for (name, series) in series.iter_mut().chain(groups.iter_mut()) {
                for (which, memory) in series.of_rule(&rule.name) {
                    let Some(variant) = rule.variants.find(name, which.key.as_deref()) else { continue };
                    let check = rule.check_of(variant);
                    if rule.has_lost_what_it_waits_for(check, memory, whole) {
                        check.go_on_after_missed_rows(memory);
                    }
                }
            }
        }
        whole.forget_lost();
    }

    fn look_at_one(&self, skipped: &Skipped, rows: &[RecordBatch], state: &mut State) -> Result<Found, String> {
        let commit = Commit { rows, batches: &skipped.batches, at: skipped.at, file: &skipped.file };
        let before = state.clone();
        let found = if let Some(name) = &skipped.rule {
            let rule = self.readings.iter().find(|rule| rule.name == *name);
            let rule = rule.ok_or_else(|| format!("the table has no columns for the rule {name:?} now"))?;
            guarded(|| self.look_again(rule, commit, skipped, state))
        } else {
            guarded(|| self.look_at(commit, state))
        };
        found.inspect_err(|_| *state = before)
    }

    /// No rule looks at the rows of `commit` now. They are in the table, and acknowledged: otherwise a mistake in the
    /// rules would keep the pipeline from storing anything.
    pub(super) fn leave_out(&self, commit: Commit<'_>, state: &mut State, found: &mut Found, reason: &str) {
        let rows = commit.rows.iter().map(RecordBatch::num_rows).sum();
        let is_kept = state.whole.skip(Skipped {
            rule: None,
            file: commit.file.into(),
            at: commit.at,
            tries: 0,
            went_on: false,
            batches: commit.batches.iter().map(Arc::clone).collect(),
            times: guarded(|| self.times_of(commit)).ok().flatten(),
            rows,
            reason: reason.into(),
            key: None,
        });
        if !is_kept || state.whole.has_given_up(None) {
            state.forget_while(None);
        }
        if !is_kept {
            found.skipped += self.give_up("all rules", rows, reason);
        }
    }

    /// Says that there is no place for `rows` that `rule` failed on. Returns how many these are.
    pub(super) fn give_up(&self, rule: &str, rows: usize, why: &str) -> usize {
        tracing::error!(
            pipeline = %self.counters.pipeline, rule,
            "the rule can't look at a commit, and never does: there are too many such commits already. Its {rows} rows \
             are given up: {why}"
        );
        rows
    }
}
