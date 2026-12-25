//! When the files of expired snapshots are deleted (spec 20). A query that planned against a
//! snapshot reads its files for as long as it runs, however soon the snapshot expires: with many
//! writers, `max-snapshots` commits pass in minutes. So files stay for `expired-file-retention`
//! after the last snapshot using them stopped being the current one. Those still waiting when
//! their snapshots leave the metadata are listed in an object next to it ([`ExpiredFiles`]), which
//! a later expiry works through.
//!
//! Expiry writes its lists before it publishes the version without the snapshots ([`RunLists`]),
//! the files it deletes itself included, so a run cut short at any point leaves nothing that no
//! later run finds.

use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;

use serde::{Deserialize, Serialize};

use crate::error::{WriteError, WriteResult};
use crate::layout::{expired_files_due, expired_files_uri};
use crate::{Contract, duration_millis};

/// Files only expired snapshots used, to delete at `delete_after_ms`. Stored as JSON at
/// [`crate::layout::expired_files_uri`]; readers never look at it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ExpiredFiles {
    /// The `table-uuid` of the table whose files they are. Another table can be created in its place.
    pub table_uuid: String,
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

    /// Reads the list at `uri` ([`Self::to_json`]'s bytes).
    pub fn from_json(uri: &str, bytes: &[u8]) -> WriteResult<Self> {
        serde_json::from_slice(bytes)
            .map_err(|e| WriteError::Corrupt(format!("{uri}, a list of expired files, can't be read: {e}")))
    }
}

/// How long after it is written a list is due at the earliest (ms). Until the version that stops
/// using its files is published, another run finds them in use and drops the list; if this one is
/// then cut short right after publishing, nobody knows the files.
const LIST_DUE_AFTER_MS: i64 = 10 * 60 * 1000;

/// How many lists a run fails to work through before it leaves the rest to later runs. A writer that
/// may not delete would try more with every expiry.
pub const MAX_FAILED_LISTS: usize = 3;

/// The lists an expiry run has written, over all its attempts to publish.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunLists {
    /// The table's location and `table-uuid`.
    location: String,
    table_uuid: String,
    /// The snapshots the first attempt expired.
    snapshots: Option<HashSet<i64>>,
    /// Files to delete once a version without them is published, and the lists that have them.
    due: HashSet<String>,
    due_lists: Vec<String>,
    /// Those of `due` that an attempt wrote for the version it was about to publish.
    written: HashSet<String>,
    /// Files listed for a later run, and from when it may delete them, and the lists that have them.
    listed: HashMap<String, i64>,
    later_lists: Vec<String>,
    /// Those of the last attempt.
    waiting: HashSet<String>,
}

/// What an attempt of an expiry run takes out of use, and what it puts in place of it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Replaced {
    /// Files to delete as soon as the version is published.
    pub due: HashSet<String>,
    /// Files to delete later.
    pub waiting: HashSet<String>,
    /// When (ms since the epoch).
    pub delete_after_ms: i64,
    /// A file that only this attempt's version uses. The other attempts' are deleted.
    pub written: Option<String>,
}

impl Replaced {
    /// Adds the record of batch ids `before` this version's, if there is one. Another writer may be reading it,
    /// so it goes with the files that queries read, if there are some.
    pub fn record(&mut self, before: Option<String>) {
        let files = if self.waiting.is_empty() { &mut self.due } else { &mut self.waiting };
        files.extend(before);
    }
}

impl RunLists {
    /// None yet, for the table at `location`.
    pub fn new(location: &str, table_uuid: &str) -> Self {
        Self { location: location.to_string(), table_uuid: table_uuid.to_string(), ..Self::default() }
    }

    /// The snapshots an attempt expires: those of `expired` that the first attempt had too. On a busy
    /// table each attempt finds more, and would write another list for them before it can publish.
    pub fn snapshots(&mut self, mut expired: Vec<i64>) -> Vec<i64> {
        let first = self.snapshots.get_or_insert_with(|| expired.iter().copied().collect());
        expired.retain(|id| first.contains(id));
        expired
    }

    /// What to write (URI and bytes) before an attempt publishes a version that stops using `replaced`'s
    /// files, and before the file that it writes. Files that an attempt before this one listed aren't
    /// listed again.
    pub fn add(
        &mut self,
        replaced: Replaced,
        now_ms: i64,
        mut unique: impl FnMut() -> String,
    ) -> WriteResult<Vec<(String, Vec<u8>)>> {
        let Replaced { mut due, waiting, delete_after_ms, written } = replaced;
        due.extend(written.clone());
        self.written.extend(written);
        let earliest = now_ms.saturating_add(LIST_DUE_AFTER_MS);
        let mut list = |files: Vec<String>, delete_after_ms: i64| -> WriteResult<Option<(String, Vec<u8>)>> {
            if files.is_empty() {
                return Ok(None);
            }
            let delete_after_ms = delete_after_ms.max(earliest);
            let uri = expired_files_uri(&self.location, delete_after_ms, unique());
            let table_uuid = self.table_uuid.clone();
            Ok(Some((uri, ExpiredFiles { table_uuid, delete_after_ms, files }.to_json()?)))
        };
        let later: Vec<String> =
            waiting.iter().filter(|f| self.listed.get(*f).is_none_or(|&at| at < delete_after_ms)).cloned().collect();
        self.listed.extend(later.iter().map(|f| (f.clone(), delete_after_ms)));
        self.waiting = waiting;
        let now: Vec<String> = due.difference(&self.due).cloned().collect();
        self.due.extend(due);
        let now = list(now, now_ms)?;
        self.due_lists.extend(now.iter().map(|(uri, _)| uri.clone()));
        let later = list(later, delete_after_ms)?;
        self.later_lists.extend(later.iter().map(|(uri, _)| uri.clone()));
        Ok(now.into_iter().chain(later).collect())
    }

    /// How many files wait for a later run.
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// The lists to delete when an attempt finds nothing to expire any more. Other runs expired the
    /// first attempt's snapshots, and their lists have the files, or the snapshots stay after all. The
    /// files written for the attempts go, too.
    pub fn superseded(self) -> Vec<String> {
        self.written.into_iter().chain(self.due_lists).chain(self.later_lists).collect()
    }

    /// Once a version is published: the files to delete now, and the lists to delete after them.
    /// Files that wait for a later run are added to those `in_use`, for the lists of other runs.
    pub fn published(self, in_use: &mut InUse) -> (Vec<String>, Vec<String>) {
        let used = |f: &String| self.waiting.contains(f) || (self.written.contains(f) && in_use.newest.contains(f));
        let due = self.due.iter().filter(|f| !used(f)).cloned().collect();
        in_use.newest.extend(self.waiting);
        (due, self.due_lists)
    }
}

/// What must stay when a run deletes files.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InUse {
    /// What the snapshots of the newest version use.
    pub newest: HashSet<String>,
    /// What those of the version this run committed use, if there is a newer one. It doesn't have
    /// to have all of them.
    pub committed: HashSet<String>,
}

/// Files a run took for unused, checked against what is [`InUse`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Checked {
    /// Those to delete.
    pub unused: Vec<String>,
    /// How many stay.
    pub kept: usize,
    /// How many aren't in the table's store.
    pub outside: usize,
    /// Whether their list is done with once `unused` is deleted. A file only the version this run
    /// committed uses may be on no other list, so its list stays for a later run.
    pub done: bool,
}

impl InUse {
    /// Checks `files`, of which `in_store` tells those that can be deleted at all.
    pub fn check(&self, files: impl IntoIterator<Item = String>, in_store: impl Fn(&str) -> bool) -> Checked {
        let mut out = Checked { done: true, ..Checked::default() };
        for f in files {
            if self.newest.contains(&f) {
                out.kept += 1;
            } else if self.committed.contains(&f) {
                out.kept += 1;
                out.done = false;
            } else if in_store(&f) {
                out.unused.push(f);
            } else {
                out.outside += 1;
            }
        }
        out
    }
}

/// The first error of steps that don't depend on each other: the rest still run.
#[derive(Debug)]
pub struct FirstError<E>(Option<E>);

impl<E> Default for FirstError<E> {
    fn default() -> Self {
        Self(None)
    }
}

impl<E> FirstError<E> {
    /// Notes how a step went. Its result, or the default if it failed.
    pub fn note<T: Default>(&mut self, result: Result<T, E>) -> T {
        result.unwrap_or_else(|e| {
            self.0.get_or_insert(e);
            T::default()
        })
    }

    /// How they went together.
    pub fn into_result(self) -> Result<(), E> {
        self.0.map_or(Ok(()), Err)
    }
}

/// When each snapshot stopped being the current one, from the metadata's snapshot log: `(snapshot
/// id, when it became current)`, oldest first. The current snapshot, and one the log no longer
/// has, aren't in the result. Writers' clocks differ: an entry dated before one ahead of it counts
/// as made at that one's time, so that files stay long enough.
pub fn replaced_at(log: impl IntoIterator<Item = (i64, i64)>) -> HashMap<i64, i64> {
    let mut latest = i64::MIN;
    let in_order = log.into_iter().map(|(id, time)| {
        latest = latest.max(time);
        (id, latest)
    });
    let log: Vec<(i64, i64)> = in_order.collect();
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
/// files can be deleted at `now_ms`, in the order of their times, from a `random` one on: a run stops
/// after [`MAX_FAILED_LISTS`], which must not be the same ones every time.
pub fn due_lists(listed: impl IntoIterator<Item = String>, now_ms: i64, random: u64) -> Vec<String> {
    let due = |uri: String| expired_files_due(&uri).filter(|due| *due <= now_ms).map(|due| (due, uri));
    let mut lists: Vec<(i64, String)> = listed.into_iter().filter_map(due).collect();
    lists.sort_unstable();
    let start = random.checked_rem(lists.len() as u64).and_then(|i| usize::try_from(i).ok());
    lists.rotate_left(start.unwrap_or(0));
    lists.into_iter().map(|(_, uri)| uri).collect()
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
        // Written by a clock behind the one before it: 2 and 3 were replaced at 50 at the earliest.
        assert_eq!(replaced_at([(1, 10), (2, 50), (3, 20), (4, 30)]), HashMap::from([(1, 50), (2, 50), (3, 50)]));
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
        let listed = [uri(NOW), uri(NOW - 1), uri(NOW + 1), "s3://b/t/metadata/timelake-expired-x.json".to_string()];
        assert_eq!(due_lists(listed.clone(), NOW, 0), [uri(NOW - 1), uri(NOW)]);
        assert_eq!(due_lists(listed.clone(), NOW, 7), [uri(NOW), uri(NOW - 1)], "from any one on");
        assert_eq!(due_lists(listed, 0, 7), Vec::<String>::new());
    }

    fn files(names: &[&str]) -> HashSet<String> {
        names.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn files_in_use_and_files_from_elsewhere_are_left_out() {
        let mut in_use = InUse { newest: files(&["b", "x"]), committed: files(&["x", "y"]) };
        let check = |in_use: &InUse, names: &[&str]| {
            in_use.check(names.iter().map(ToString::to_string), |f| !f.starts_with("s3://other/"))
        };
        let done = Checked { unused: vec!["a".into(), "c".into()], kept: 2, outside: 1, done: true };
        assert_eq!(check(&in_use, &["a", "b", "s3://other/f", "c", "x"]), done);
        // Nothing but this list may know a file that only the committed version uses.
        let again = Checked { unused: vec!["a".into()], kept: 2, outside: 0, done: false };
        assert_eq!(check(&in_use, &["a", "x", "y"]), again);
        in_use.committed.clear();
        assert!(check(&in_use, &["x", "y"]).done);
    }

    /// Every file is on a list before a version without it is published, once per run, and no list
    /// is due while that may not have happened yet.
    #[test]
    fn a_run_lists_its_files_once() {
        let mut n = 0;
        let mut lists = RunLists::new("s3://b/t", "aaaa");
        let mut add = |lists: &mut RunLists, due: &[&str], waiting: &[&str], delete_after: i64, now: i64| {
            let unique = || {
                n += 1;
                n.to_string()
            };
            let replaced =
                Replaced { due: files(due), waiting: files(waiting), delete_after_ms: delete_after, written: None };
            let new = lists.add(replaced, now, unique).unwrap();
            let read = |(uri, bytes): (String, Vec<u8>)| {
                let list = ExpiredFiles::from_json(&uri, &bytes).unwrap();
                assert!(uri.starts_with("s3://b/t/metadata/"), "{uri}");
                assert_eq!((expired_files_due(&uri), &*list.table_uuid), (Some(list.delete_after_ms), "aaaa"));
                (list.delete_after_ms, list.files.into_iter().collect::<HashSet<_>>())
            };
            new.into_iter().map(read).collect::<Vec<_>>()
        };
        let (hour, soon) = (3_600_000, LIST_DUE_AFTER_MS);
        assert_eq!(add(&mut lists, &[], &[], NOW, NOW), []);
        assert_eq!((lists.clone().superseded(), lists.waiting()), (vec![], 0));
        let first = add(&mut lists, &["a"], &["w"], NOW + hour, NOW);
        assert_eq!(first, [(NOW + soon, files(&["a"])), (NOW + hour, files(&["w"]))]);
        // Lost: the next attempt lists only what is new, or waits longer now.
        assert_eq!(add(&mut lists, &["a"], &["w"], NOW + hour, NOW + 1), []);
        let third = add(&mut lists, &["a", "b"], &["w", "v"], NOW + hour + 5, NOW + 2);
        assert_eq!(third, [(NOW + 2 + soon, files(&["b"])), (NOW + hour + 5, files(&["w", "v"]))]);
        assert_eq!((lists.clone().superseded().len(), lists.waiting()), (4, 2));
        // A file that has to wait by the last attempt isn't deleted, and a wait is never too short.
        assert_eq!(add(&mut lists, &["b"], &["a"], NOW + 1, NOW + 3), [(NOW + 3 + soon, files(&["a"]))]);
        let mut in_use = InUse::default();
        let (due, due_lists) = lists.published(&mut in_use);
        assert_eq!((due, due_lists.len(), in_use.newest), (vec!["b".to_string()], 2, files(&["a"])));
    }

    /// A file written for a version is on a list before it is there, and stays only if that version was published.
    #[test]
    fn files_of_lost_attempts_are_deleted() {
        let mut lists = RunLists::new("s3://b/t", "aaaa");
        for name in ["first", "second"] {
            let replaced = Replaced { written: Some(name.into()), ..Replaced::default() };
            let new = lists.add(replaced, NOW, || name.into()).unwrap();
            assert_eq!(ExpiredFiles::from_json("u", &new[0].1).unwrap().files, [name]);
        }
        assert_eq!(lists.clone().superseded().into_iter().filter(|f| !f.contains("/timelake-expired-")).count(), 2);
        let mut in_use = InUse { newest: files(&["second"]), ..InUse::default() };
        let (due, due_lists) = lists.published(&mut in_use);
        assert_eq!((due, due_lists.len()), (vec!["first".to_string()], 2));
    }

    #[test]
    fn every_attempt_expires_what_the_first_did() {
        let mut lists = RunLists::default();
        assert_eq!(lists.snapshots(vec![1, 2, 3]), [1, 2, 3]);
        assert_eq!(lists.snapshots(vec![2, 3, 4]), [2, 3], "1 went with another run, 4 is for the next");
        assert_eq!(lists.snapshots(vec![1, 4, 5]), [1]);
        assert_eq!(lists.snapshots(vec![4, 5]), Vec::<i64>::new());
    }

    #[test]
    fn the_first_error_is_kept_and_the_steps_go_on() {
        let mut failed = FirstError::<&str>::default();
        assert_eq!(failed.note(Ok(3)), 3);
        assert_eq!(failed.note::<usize>(Err("one")), 0);
        assert_eq!(failed.note(Ok(vec![1])), [1]);
        failed.note::<()>(Err("two"));
        assert_eq!(failed.into_result(), Err("one"));
        assert_eq!(FirstError::<&str>::default().into_result(), Ok(()));
    }

    #[test]
    fn lists_round_trip() {
        let files = vec!["s3://b/t/data/time_day=2026-01-01/a b%20.parquet".into()];
        let list = ExpiredFiles { table_uuid: "aaaa".into(), delete_after_ms: 5, files };
        assert_eq!(ExpiredFiles::from_json("u", &list.to_json().unwrap()).unwrap(), list);
        let error = ExpiredFiles::from_json("s3://b/t/list.json", b"{\"delete-after-ms\":5,\"fi").unwrap_err();
        assert!(error.to_string().contains("s3://b/t/list.json"), "{error}");
    }
}
