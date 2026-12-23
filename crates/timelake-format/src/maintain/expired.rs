//! When the files of expired snapshots are deleted (spec 20). A query that planned against a
//! snapshot reads its files for as long as it runs, however soon the snapshot expires: with many
//! writers, `max-snapshots` commits pass in minutes. So files stay for `expired-file-retention`
//! after the last snapshot using them stopped being the current one. Those still waiting when
//! their snapshots leave the metadata are listed in an object next to it ([`ExpiredFiles`]), which
//! a later expiry works through.

use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;

use serde::{Deserialize, Serialize};

use crate::error::{WriteError, WriteResult};
use crate::layout::{expired_files_due, metadata_version};
use crate::{Contract, duration_millis};

/// Files only expired snapshots used, to delete at `delete_after_ms`. Stored as JSON at
/// [`crate::layout::expired_files_uri`]; readers never look at it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ExpiredFiles {
    /// When they may be deleted (ms since the epoch).
    pub delete_after_ms: i64,
    /// Their URIs.
    pub files: Vec<String>,
}

impl ExpiredFiles {
    /// The object's bytes.
    pub fn to_json(&self) -> WriteResult<Vec<u8>> {
        serde_json::to_vec(self).map_err(|e| WriteError::Corrupt(format!("a list of expired files: {e}")))
    }

    /// Reads [`Self::to_json`]'s bytes.
    pub fn from_json(bytes: &[u8]) -> WriteResult<Self> {
        serde_json::from_slice(bytes).map_err(|e| WriteError::Corrupt(format!("a list of expired files: {e}")))
    }
}

/// When each snapshot stopped being the current one, from the metadata's snapshot log: `(snapshot
/// id, when it became current)`, oldest first. The current snapshot, and one the log no longer
/// has, aren't in the result.
pub fn replaced_at(log: impl IntoIterator<Item = (i64, i64)>) -> HashMap<i64, i64> {
    let log: Vec<(i64, i64)> = log.into_iter().collect();
    let mut out: HashMap<i64, i64> = log.windows(2).map(|w| (w[0].0, w[1].1)).collect();
    if let Some((current, _)) = log.last() {
        // Current again after a rollback.
        out.remove(current);
    }
    out
}

/// Expired snapshots by when their files go.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExpiredSnapshots {
    /// Those whose files can be deleted now.
    pub due: HashSet<i64>,
    /// Those whose files a running query may still read.
    pub waiting: HashSet<i64>,
    /// When the files of the last of `waiting` can be deleted (ms since the epoch).
    pub delete_after_ms: i64,
}

/// Splits the `expired` snapshots of a table with `contract` at `now_ms`, given when each was
/// `replaced` ([`replaced_at`]; one it doesn't know counts as replaced now).
pub fn split_expired<S: BuildHasher>(
    contract: &Contract,
    expired: &[i64],
    replaced: &HashMap<i64, i64, S>,
    now_ms: i64,
) -> ExpiredSnapshots {
    let mut out = ExpiredSnapshots::default();
    let Some(retention) = contract.expired_file_retention.map(duration_millis) else {
        out.due = expired.iter().copied().collect();
        return out;
    };
    for &id in expired {
        let delete_after = replaced.get(&id).map_or(now_ms, |&t| t.min(now_ms)).saturating_add(retention);
        if delete_after <= now_ms {
            out.due.insert(id);
        } else {
            out.waiting.insert(id);
            out.delete_after_ms = out.delete_after_ms.max(delete_after);
        }
    }
    out
}

/// The lists of expired files (of `listed`, the URIs under `layout::expired_files_prefix`) whose
/// files can be deleted at `now_ms`.
pub fn due_lists(listed: impl IntoIterator<Item = String>, now_ms: i64) -> Vec<String> {
    listed.into_iter().filter(|uri| expired_files_due(uri).is_some_and(|due| due <= now_ms)).collect()
}

/// The newest version of the table at `location` by the metadata files `listed`, for a run that has
/// `version`. An error if they don't go that far: then what the table uses is unknown, and nothing
/// may be deleted.
pub fn newest_version(location: &str, version: u64, listed: &[String]) -> WriteResult<u64> {
    let newest = listed.iter().filter_map(|uri| metadata_version(uri)).max();
    newest.filter(|&v| v >= version).ok_or_else(|| {
        WriteError::NotFound(format!(
            "{location}: the newest version isn't known (v{version} isn't listed), so nothing is deleted"
        ))
    })
}

/// `doomed` without what is `in_use`, and how many that were: files someone took for unused who
/// had an outdated version of the table.
pub fn unused<S: BuildHasher>(
    doomed: impl IntoIterator<Item = String>,
    in_use: &HashSet<String, S>,
) -> (Vec<String>, usize) {
    let (kept, unused): (Vec<_>, Vec<_>) = doomed.into_iter().partition(|f| in_use.contains(f));
    (unused, kept.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::property;

    const NOW: i64 = 10_000_000;

    fn contract(retention: &str) -> Contract {
        let p = HashMap::from([(property::EXPIRED_FILE_RETENTION.to_string(), retention.to_string())]);
        Contract::from_properties(&p).unwrap()
    }

    #[test]
    fn a_snapshot_is_replaced_when_the_next_one_becomes_current() {
        assert_eq!(replaced_at([(1, 10), (2, 20), (3, 30)]), HashMap::from([(1, 20), (2, 30)]));
        // Rolled back to 1 at 30, then 3 committed at 40: 1 was current until then.
        assert_eq!(replaced_at([(1, 10), (2, 20), (1, 30), (3, 40)]), HashMap::from([(1, 40), (2, 30)]));
        assert_eq!(replaced_at([(1, 10), (2, 20), (1, 30)]), HashMap::from([(2, 30)]), "1 is current");
        assert!(replaced_at([]).is_empty());
    }

    #[test]
    fn files_wait_from_when_their_snapshot_was_replaced() {
        let replaced = HashMap::from([(1, NOW - 60_000), (2, NOW - 59_999), (3, NOW - 1), (5, NOW + 5_000)]);
        let split = split_expired(&contract("1m"), &[1, 2, 3], &replaced, NOW);
        assert_eq!((split.due, split.waiting), (HashSet::from([1]), HashSet::from([2, 3])));
        assert_eq!(split.delete_after_ms, NOW - 1 + 60_000);
        // One the log doesn't know, or replaced by a writer whose clock is ahead: from now.
        for id in [4, 5] {
            let split = split_expired(&contract("1m"), &[id], &replaced, NOW);
            assert_eq!((split.waiting, split.delete_after_ms), (HashSet::from([id]), NOW + 60_000));
        }
        for off in ["off", "0s"] {
            let split = split_expired(&contract(off), &[1, 2, 3, 4], &replaced, NOW);
            assert_eq!((split.due.len(), split.waiting.len()), (4, 0), "{off}");
        }
    }

    #[test]
    fn lists_are_due_by_their_name() {
        let uri = |due: i64| crate::layout::expired_files_uri("s3://b/t", due, "u");
        let listed = [uri(NOW - 1), uri(NOW), uri(NOW + 1), "s3://b/t/metadata/timelake-expired-x.json".to_string()];
        assert_eq!(due_lists(listed, NOW), [uri(NOW - 1), uri(NOW)]);
    }

    #[test]
    fn the_newest_version_is_at_least_the_one_at_hand() {
        let listed = |versions: &[u64]| -> Vec<String> {
            versions.iter().map(|&v| crate::layout::metadata_uri("s3://b/t", v)).collect()
        };
        assert_eq!(newest_version("s3://b/t", 3, &listed(&[2, 30, 9])).unwrap(), 30);
        assert_eq!(newest_version("s3://b/t", 3, &listed(&[2, 3])).unwrap(), 3);
        for unknown in [&[][..], &[1, 2]] {
            let error = newest_version("s3://b/t", 3, &listed(unknown)).unwrap_err().to_string();
            assert!(error.contains("nothing is deleted"), "{error}");
        }
    }

    #[test]
    fn files_in_use_are_left_out() {
        let doomed = ["a", "b", "c"].map(String::from);
        let in_use = HashSet::from(["b", "x"].map(String::from));
        assert_eq!(unused(doomed, &in_use), (vec!["a".to_string(), "c".to_string()], 1));
    }

    #[test]
    fn lists_round_trip() {
        let list =
            ExpiredFiles { delete_after_ms: 5, files: vec!["s3://b/t/data/time_day=2026-01-01/a b%20.parquet".into()] };
        assert_eq!(ExpiredFiles::from_json(&list.to_json().unwrap()).unwrap(), list);
    }
}
