//! What an ingestion keeps in the table that it writes to (spec 2): the properties in a snapshot's summary whose names
//! start with `timelake.ingest.` ([`summary::INGEST_STATE`]).
//!
//! They are part of the snapshot, so a rollback takes them back together with the rows. Every commit of Timelake copies
//! them. Those of other engines don't, and after one the state is that of the newest snapshot before it that has some.
//! That one can expire, whoever runs the expiry. So a commit also puts the state into a property of the table
//! ([`property::INGEST_STATE`]), which other engines keep. It counts only if no snapshot of the history has a state.

use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::history::{Commit, RolledBack};
use crate::{FormatError, Result, property, summary};

/// The state of an ingestion, as one version of a table has it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IngestState(BTreeMap<String, String>);

/// The state as a table's property has it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Stored {
    /// The number of the snapshot that has it, too.
    sequence_number: i64,
    state: BTreeMap<String, String>,
}

impl FromStr for Stored {
    type Err = FormatError;

    fn from_str(s: &str) -> Result<Self> {
        serde_json::from_str(s).map_err(|e| FormatError::new(format!("{}: {e}", property::INGEST_STATE)))
    }
}

impl IngestState {
    /// The state of the table whose current snapshot and its ancestors are `history`, newest first, each with its
    /// summary. The table has these `properties`. `rolled_back` is what it knows of rollbacks. A property that can't be
    /// read counts as none: batches may be written again then, but none is left out.
    pub fn of<'a>(
        history: impl IntoIterator<Item = (Commit, &'a HashMap<String, String>)>,
        properties: &HashMap<String, String>,
        rolled_back: &RolledBack,
    ) -> Self {
        let mut without = vec![];
        for (commit, summary) in history {
            let state = Self::in_summary(summary);
            if !state.0.is_empty() {
                return state;
            }
            without.push(commit);
        }
        let stored = properties.get(property::INGEST_STATE).and_then(|json| json.parse::<Stored>().ok());
        let stored = stored.filter(|stored| rolled_back.keeps(without, stored.sequence_number));
        stored.map_or_else(Self::default, |stored| Self(stored.state))
    }

    /// The state that a snapshot with this `summary` has by itself.
    pub fn in_summary<S: BuildHasher>(summary: &HashMap<String, String, S>) -> Self {
        let state = summary.iter().filter(|(key, _)| key.starts_with(summary::INGEST_STATE));
        Self(state.map(|(key, value)| (key.clone(), value.clone())).collect())
    }

    /// Puts it into the `summary` of the current snapshot, which the next one builds on.
    pub fn add_to<S: BuildHasher>(self, summary: &mut HashMap<String, String, S>) {
        summary.extend(self.0);
    }

    /// The table's property for it, if its snapshot has the number `sequence_number`. `None` without a state.
    pub fn property(self, sequence_number: i64) -> Result<Option<String>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let json = serde_json::to_string(&Stored { sequence_number, state: self.0 });
        json.map(Some).map_err(|e| FormatError::new(format!("{}: {e}", property::INGEST_STATE)))
    }

    /// The number of the last batch of `of` that the table has ([`crate::batch_ids::BatchNumber`]).
    pub fn batch_number(&self, of: &str) -> Option<u64> {
        self.0.get(&batch_number_key(of))?.parse().ok()
    }
}

/// The property in a snapshot's summary with the number of the last batch of `of`.
pub(crate) fn batch_number_key(of: &str) -> String {
    format!("{}{of}", summary::BATCH_NUMBER)
}

#[cfg(test)]
mod tests {
    use super::*;

    const OFFSET: &str = "timelake.ingest.offset";
    const EPOCH: &str = "timelake.ingest.epoch";

    fn map(kv: &[(&str, &str)]) -> HashMap<String, String> {
        kv.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
    }

    /// The offset that a table has whose history is `history`, newest first: the number of each snapshot, whether it has
    /// a parent, and its offset. Its property is of the snapshot `stored`, with the offset "p".
    fn offset(history: &[(i64, bool, &str)], stored: Option<i64>, rolled_back: &str) -> Option<String> {
        let summaries: Vec<_> = history
            .iter()
            .map(|(_, _, offset)| if offset.is_empty() { map(&[("app.note", "x")]) } else { map(&[(OFFSET, offset)]) })
            .collect();
        let commits = history.iter().map(|&(n, parent, _)| Commit { id: n, parent: parent.then_some(n), sequence: n });
        let json = stored.and_then(|n| IngestState::in_summary(&map(&[(OFFSET, "p")])).property(n).unwrap());
        let properties = json.map(|json| (property::INGEST_STATE.to_string(), json)).into_iter().collect();
        let rolled_back = if rolled_back.is_empty() { RolledBack::default() } else { rolled_back.parse().unwrap() };
        IngestState::of(commits.zip(&summaries), &properties, &rolled_back).0.remove(OFFSET)
    }

    #[test]
    fn the_newest_snapshot_with_a_state_has_it() {
        assert_eq!(offset(&[(3, true, "3"), (2, true, "2")], Some(3), "").as_deref(), Some("3"));
        // The last ones were made by another engine.
        assert_eq!(offset(&[(4, true, ""), (3, true, ""), (2, true, "2")], Some(2), "").as_deref(), Some("2"));
        assert_eq!(offset(&[(4, true, "")], None, ""), None);
        assert_eq!(offset(&[], Some(3), ""), None, "a table without a snapshot");
    }

    #[test]
    fn the_property_counts_once_its_snapshot_has_expired() {
        assert_eq!(offset(&[(5, true, ""), (4, true, "")], Some(3), "").as_deref(), Some("p"));
        // Its snapshot was taken out of the history by a rollback, to one before it or after another engine's.
        assert_eq!(offset(&[(5, true, "")], Some(3), "2-4"), None);
        assert_eq!(offset(&[(2, true, "")], Some(3), ""), None);
        assert_eq!(offset(&[(5, true, ""), (2, true, "")], Some(3), ""), None);
        // Or by a first snapshot in place of all others.
        assert_eq!(offset(&[(5, true, ""), (4, false, "")], Some(3), ""), None);
        // Another program took the state out of this one.
        assert_eq!(offset(&[(5, true, ""), (3, true, "")], Some(3), "").as_deref(), Some("p"));
    }

    #[test]
    fn a_state_goes_on_to_the_next_snapshot() {
        let mut summary = map(&[(summary::TOTAL_RECORDS, "7")]);
        IngestState::in_summary(&map(&[(OFFSET, "5"), (EPOCH, "1"), ("app.note", "x")])).add_to(&mut summary);
        assert_eq!(summary, map(&[(summary::TOTAL_RECORDS, "7"), (OFFSET, "5"), (EPOCH, "1")]));
        let json = IngestState::in_summary(&summary).property(8).unwrap().unwrap();
        assert_eq!(json, r#"{"sequence-number":8,"state":{"timelake.ingest.epoch":"1","timelake.ingest.offset":"5"}}"#);
        assert_eq!(IngestState::default().property(8).unwrap(), None);
    }

    #[test]
    fn a_property_that_makes_no_sense_counts_as_none() {
        let commit = Commit { id: 5, parent: Some(4), sequence: 5 };
        for json in ["", "{}", r#"{"sequence-number":"3","state":{}}"#] {
            let properties = map(&[(property::INGEST_STATE, json)]);
            let state = IngestState::of([(commit, &map(&[]))], &properties, &RolledBack::default());
            assert_eq!(state, IngestState::default(), "{json}");
        }
    }

    #[test]
    fn the_number_of_a_batch_is_part_of_it() {
        let state = IngestState::in_summary(&map(&[
            ("timelake.ingest.batch-number.plant/telemetry", "17"),
            ("timelake.ingest.batch-number.odd", "x"),
        ]));
        assert_eq!(state.batch_number("plant/telemetry"), Some(17));
        assert_eq!((state.batch_number("plant"), state.batch_number("odd")), (None, None));
    }
}
