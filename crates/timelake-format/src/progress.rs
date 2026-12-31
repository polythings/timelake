//! How far a refresh of a rollup has come (spec 27). It writes the buckets in steps, a commit for each, and the snapshot of
//! each step says which times are done. The rollup as a whole still reflects an older version of the raw table then.
//!
//! All steps go to one commit of the raw table, the goal. Once they have been through all times, the rollup reflects that
//! commit, and what came later is next. So writers that go on can't keep a refresh from getting there.
//!
//! The next refresh leaves out what is done, and queries use those buckets. For all other times, the rollup reflects what
//! its snapshot says ([`crate::summary::ROLLUP_SOURCE_SEQUENCE`]). So a note that is lost costs work, and no answer is
//! wrong.
//!
//! Buckets are computed from the newest version there is, so they can have rows from after the goal. These can be gone
//! after a rollback of the raw table, and a reader can still be at an older version. So the note says up to which version
//! there can be some.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::FormatError;
use crate::history::RolledBack;

/// The commit of the raw table that a refresh is on its way to, and what is done.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Goal {
    /// The snapshot id of that commit.
    pub id: i64,
    /// Its sequence number.
    pub sequence: i64,
    /// All buckets that start from this time on (µs since the epoch) and before `until` have all rows up to that commit.
    pub from: i64,
    /// See `from`.
    pub until: i64,
    /// If the rollup had no buckets before: up to when partitions of the raw table had been dropped as its first refresh
    /// began (µs since the epoch).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first: Option<i64>,
}

/// The note in the snapshot of a rollup ([`crate::summary::ROLLUP_PROGRESS`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    /// `None` if no refresh is on its way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<Goal>,
    /// The highest sequence number of the raw table's versions that the rollup has buckets from, if that can be after the
    /// one that it reflects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newest: Option<i64>,
}

impl Progress {
    /// What the snapshot of a rollup that reflects the commit `reflected` says in `note`. `in_parts` is whether its
    /// refresh was ever spread. If it was, and there is no note, a program without it has committed since. The rollup can
    /// then have rows of any version up to `last`, the last sequence number of the raw table.
    pub fn of(note: Option<&str>, in_parts: bool, reflected: i64, last: i64) -> Self {
        let read = note.and_then(|note| note.parse().ok());
        read.unwrap_or(Self { goal: None, newest: (in_parts && reflected < last).then_some(last) })
    }

    /// Whether the rollup, which reflects the commit `reflected`, can have rows of the raw table that a rollback took
    /// away, by the table's record. Those are in buckets that aren't done, or that a refresh was through with before.
    pub fn is_rolled_back(&self, reflected: i64, record: &RolledBack) -> bool {
        self.newest.is_some_and(|newest| record.any_of(&(reflected.saturating_add(1)..=newest)))
    }

    /// The goal, unless a rollback took away rows that the done buckets can have, by the table's record.
    pub fn goal_in(&self, record: &RolledBack) -> Option<Goal> {
        self.goal.filter(|goal| !record.any_of(&(goal.sequence..=self.newest.unwrap_or(goal.sequence))))
    }
}

impl fmt::Display for Progress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&serde_json::to_string(self).map_err(|_| fmt::Error)?)
    }
}

impl FromStr for Progress {
    type Err = FormatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(serde_json::from_str(s)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HALFWAY: Progress =
        Progress { goal: Some(Goal { id: 70, sequence: 7, from: 50, until: 100, first: None }), newest: Some(9) };

    #[test]
    fn a_rollback_shows_in_what_it_took_out() {
        let gone = |record: &str| HALFWAY.is_rolled_back(5, &record.parse().unwrap());
        assert!(gone("9-9") && gone("4-6") && !gone("10-12") && !gone("1-5"));
        let goal = |record: &str| HALFWAY.goal_in(&record.parse().unwrap()).is_some();
        assert!(goal("4-6") && goal("10-12") && !goal("7-7") && !goal("9-9"));
        // Without a later version, only the one that the rollup reflects matters.
        assert!(!Progress::default().is_rolled_back(5, &"1-9".parse().unwrap()));
    }

    #[test]
    fn a_rollup_without_its_note_can_have_rows_of_any_version() {
        let newest = |note, in_parts, reflected| Progress::of(note, in_parts, reflected, 9).newest;
        assert_eq!(newest(None, false, 7), None);
        assert_eq!((newest(None, true, 7), newest(None, true, 9)), (Some(9), None));
        assert_eq!(newest(Some("from the future"), true, 7), Some(9));
        assert_eq!(newest(Some(&Progress::default().to_string()), true, 7), None);
    }

    #[test]
    fn a_note_reads_back() {
        assert_eq!(HALFWAY.to_string(), r#"{"goal":{"id":70,"sequence":7,"from":50,"until":100},"newest":9}"#);
        assert_eq!(HALFWAY.to_string().parse::<Progress>().unwrap(), HALFWAY);
        assert_eq!(Progress::default().to_string(), "{}");
    }
}
