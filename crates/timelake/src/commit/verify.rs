//! Whether a version this process put is one of the table's, and which one is the table's newest:
//! the requests around [`timelake_format::commit::Check`], which has the rules.

use std::collections::BTreeSet;

use bytes::Bytes;
use timelake_format::commit::{
    COMMITTED_AND_KEPT, Check, NewVersion, Outcome, Put, Step, Verdict, VersionId, other_table,
};
use timelake_format::layout::metadata_uri;

use super::PutResult;
use crate::TableName;
use crate::error::{Error, Result};
use crate::maintain::is_not_found;
use crate::storage::{ETag, Storage};
use crate::table::Table;

/// The metadata file of the version a writer builds on, as it is now.
#[derive(Clone, Debug)]
pub(crate) enum BaseFile {
    /// Still there, as far as can be told, with its `ETag`.
    There(ETag),
    /// Not there, or another one is: expiry deleted it, so newer versions exist, or the table was
    /// dropped.
    Gone,
}

/// The error of a process with version `base` that finds another table's version as the `newest` one.
pub(super) fn replaced(base: &Table, newest: Option<&VersionId>) -> Error {
    Error::Conflict(format!("{}: {}", base.name(), other_table(base.location(), &base.id(), newest)))
}

/// The error where the marker of a dropped table is.
pub(crate) fn dropped(name: &TableName) -> Error {
    Error::NotFound(format!("{name}: the table was dropped"))
}

/// Looks at `base`'s metadata file.
pub(crate) async fn look(base: &Table) -> Result<BaseFile> {
    let (storage, uri) = (base.lake().storage(), metadata_uri(base.location(), base.version()));
    let known = base.metadata_file();
    if known.confirmed && known.e_tag.is_known() {
        match storage.e_tag(&uri).await? {
            None => return Ok(BaseFile::Gone),
            Some(tag) if tag.matches(&known.e_tag) => return Ok(BaseFile::There(tag)),
            Some(_) => {}
        }
    }
    let Some((bytes, tag)) = storage.read_tagged(&uri).await? else { return Ok(BaseFile::Gone) };
    Ok(if base.id().is(&bytes) == Some(false) { BaseFile::Gone } else { BaseFile::There(tag) })
}

/// The `ETag` of `base`'s metadata file, if this process read or wrote that file.
fn own_tag(base: &Table) -> ETag {
    let known = base.metadata_file();
    if known.confirmed { known.e_tag.clone() } else { ETag::default() }
}

/// [`look`], for a writer that prepares the next version. A writer that was idle until its version expired
/// goes on from the newest one, where [`confirm`] often couldn't tell any more what became of a put. A
/// failed request says nothing, and [`confirm`] checks again.
pub(super) async fn look_ahead(base: &Table) -> BaseFile {
    look(base).await.unwrap_or_else(|_| BaseFile::There(own_tag(base)))
}

/// What a new version turned out to be.
pub(super) enum Confirmed {
    /// A version of the table, and the newest one known by now.
    Committed { newest: u64 },
    /// Another writer committed one of its number: the version to go on from.
    Lost { newest: Option<VersionId> },
}

/// Judges `next`, whose `bytes` were put on top of `base` as `put` says. If it took the name of a
/// version expiry had deleted, it is removed. An error if the table was dropped or replaced (the
/// version is removed), or if it can't be told ([`Error::CommitUnknown`]: nothing the version
/// references may be deleted).
pub(super) async fn confirm(
    base: &Table,
    base_tag: &ETag,
    next: &Table,
    bytes: &Bytes,
    put: PutResult,
) -> Result<Confirmed> {
    let unknown = |e: String| Error::CommitUnknown(format!("{} v{}: {e}", next.name(), next.version()));
    let PutResult { put, failure, .. } = put;
    let landed = put == Put::Landed;
    let snapshot = next.current_snapshot().filter(|s| base.metadata().snapshot_by_id(s.snapshot_id()).is_none());
    let new = NewVersion {
        id: next.id(),
        snapshot: snapshot.map(|s| (s.snapshot_id(), s.sequence_number())),
        manifest_list: snapshot.map(|s| s.manifest_list().to_string()),
    };
    let mut check = Check::new(base.id(), new, put);
    let Outcome { verdict, newest } = settle(base, base_tag, &mut check).await.map_err(|e| unknown(e.to_string()))?;
    if landed && matches!(verdict, Verdict::Outdated | Verdict::Replaced | Verdict::Dropped) {
        // Nobody reads it, unless the table's files were deleted by hand: then nothing newer is there.
        let removed = remove_own(next.lake().storage(), &metadata_uri(next.location(), next.version()), bytes).await;
        if verdict != Verdict::Outdated {
            removed.map_err(|e| unknown(format!("the table was dropped, and removing this version failed: {e}")))?;
        }
    }
    match verdict {
        Verdict::Committed => {
            Ok(Confirmed::Committed { newest: newest.map_or_else(|| next.version(), |newest| newest.version) })
        }
        Verdict::Outdated => Ok(Confirmed::Lost { newest }),
        Verdict::Replaced => Err(replaced(base, newest.as_ref())),
        Verdict::Dropped => Err(dropped(base.name())),
        Verdict::Kept => Err(unknown(COMMITTED_AND_KEPT.into())),
        Verdict::Unknown(doubt) => {
            let failure = failure.map_or_default(|e| format!(" ({e})"));
            let other = newest
                .map_or_default(|newest| format!(". {}", other_table(base.location(), &base.id(), Some(&newest))));
            Err(unknown(format!("can't tell whether the version is one of the table's: {doubt}{failure}{other}")))
        }
    }
}

/// The newest version of the table `base` is a version of, and every version listed. An error if the table
/// was dropped or replaced, or if it can't be told.
pub(crate) async fn find(base: &Table) -> Result<(VersionId, BTreeSet<u64>)> {
    let mut check = Check::find(base.id());
    let Outcome { verdict, newest } = settle(base, &own_tag(base), &mut check).await?;
    match (verdict, newest) {
        (Verdict::Outdated, Some(newest)) => Ok((newest, check.into_listed())),
        (Verdict::Unknown(doubt), _) => {
            let what = "can't tell which version is the table's newest";
            Err(Error::Conflict(format!("{}: {what}: {doubt}", base.name())))
        }
        (Verdict::Dropped, _) => Err(dropped(base.name())),
        (_, newest) => Err(replaced(base, newest.as_ref())),
    }
}

/// The version to go on from, if `e`, from building the next version on `base`, only says that the table has
/// gone on: a file that `base` uses expired. The metadata file of `base` can still be there, if its delete
/// hasn't arrived yet, or failed, or with settings that keep metadata files longer than snapshots. A load
/// can then take `base` for the newest version, as the next one is gone. Any other `e` is returned.
pub(crate) async fn has_expired(base: &Table, e: Error) -> Result<Option<VersionId>> {
    if !is_not_found(&e) && !matches!(e, Error::BatchIdsLost(_)) {
        return Err(e);
    }
    let (newest, _) = find(base).await?;
    if newest.version > base.version() { Ok(Some(newest)) } else { Err(e) }
}

/// What reading the last-value index of `base` gave, or `None` if its file is gone though `base` is the newest version.
/// Iceberg's metadata doesn't name the file, so a program that removes orphan files takes it (#555). If the table has
/// gone on, the file expired with `base`, and the error stays, for [`has_expired`].
pub(super) async fn unless_deleted<T>(base: &Table, read: Result<T>) -> Result<Option<T>> {
    match read {
        Ok(index) => Ok(Some(index)),
        Err(e) if is_not_found(&e) && find(base).await?.0.version <= base.version() => Ok(None),
        Err(e) => Err(e),
    }
}

/// Does what `check` asks for, until it is settled. `base_tag` is the `ETag` of `base`'s metadata
/// file when the writer looked at it.
async fn settle(base: &Table, base_tag: &ETag, check: &mut Check) -> Result<Outcome> {
    let storage = base.lake().storage();
    loop {
        match check.next() {
            Step::List => {
                let versions = base.lake().listed_versions(base.location()).await?;
                let unchanged = versions.get(&base.version()).is_some_and(|file| file.e_tag.matches(base_tag));
                check.listed(versions.into_iter().map(|(version, file)| (version, file.size)), unchanged);
            }
            Step::Read(version) => {
                check.read(storage.read_opt(&metadata_uri(base.location(), version)).await?.as_deref());
            }
            Step::Done(outcome) => return Ok(outcome),
        }
    }
}

/// Deletes the metadata file `uri` if it still holds the `bytes` this process put there. An error if the file
/// may still be there.
pub(crate) async fn remove_own(storage: &Storage, uri: &str, bytes: &Bytes) -> Result<()> {
    let there = async || Ok::<_, Error>(storage.read_opt(uri).await?.is_some_and(|found| found == bytes));
    if there().await? {
        // Sent again, it could delete what another writer has put there since. The file tells whether it worked.
        let deleted = storage.delete_once(&[uri.to_string()]).await;
        if deleted.is_err() && there().await? {
            return deleted;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use timelake_format::layout::hint_uri;
    use timelake_format::property;

    use super::*;
    use crate::testing::commits::{
        append, devices, expire, expiring, more, recreate, rows, stopped_append, table_with, thirty_more, versions,
    };
    use crate::testing::{
        Cut, FaultyStore, Held, Op, T0, answer, batch, faulty_lake, no_maintenance, opts, reopen, reopen_hint_lookup,
        reopen_remote, schema,
    };
    use crate::{AppendOptions, MaintainOptions, Session};

    /// Metadata files expiry keeps before the newest, with the 20 log entries of a new table.
    const KEPT: u64 = 21;

    /// #256: a writer that stood still until the version after its own was deleted put that version
    /// again, and went on alone from there.
    #[tokio::test]
    async fn an_idle_writer_goes_on_from_the_newest_version() {
        let (lake, store) = faulty_lake();
        let mut t = table_with(&lake, expiring(1), 0..1).await;
        let newest = thirty_more(&store).await.version();
        for i in 1..4 {
            t = append(&t, i).await.unwrap();
        }
        crate::flush().await;
        assert_eq!(t.version(), newest + 3);
        assert_eq!(devices(&store).await, rows((0..4).chain(100..130)));
        let line: Vec<u64> = (newest - KEPT..=newest + 3).collect();
        assert_eq!(versions(&store).await, line, "nothing below the table's versions");
    }

    /// The same for a writer that only opened the table, with the settings of a new one, after many
    /// commits. Reloading the table gets it a version it can write to.
    #[tokio::test]
    async fn a_writer_that_only_opened_the_table_and_is_far_behind() {
        for refresh in [false, true] {
            let (lake, store) = faulty_lake();
            table_with(&lake, opts(), 0..3).await;
            crate::flush().await;
            let mut t = reopen(&store).table("iot.r").await.unwrap();
            let newest = more(&store, 150).await.version();
            assert!(!versions(&store).await.contains(&t.version()), "expired");
            if refresh {
                t = t.refresh().await.unwrap();
                assert_eq!(t.version(), newest);
            }
            for i in 3..5 {
                t = append(&t, i).await.unwrap();
            }
            assert_eq!(t.version(), newest + 2);
            assert_eq!(devices(&store).await, rows((0..5).chain(100..250)), "refresh: {refresh}");
        }
    }

    /// Commits without a snapshot of their own: settings, expiry, and a rollback, which finds that
    /// the snapshot to go back to is gone.
    #[tokio::test]
    async fn other_changes_go_on_from_the_newest_version() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..2).await;
        let first = t.metadata().snapshots().map(|s| s.snapshot_id()).min().unwrap();
        let newest = thirty_more(&store).await.version();

        let changed = t.set_properties(&[("retention", Some("30d"))]).await.unwrap();
        assert_eq!(changed.version(), newest + 1);
        let err = t.rollback(first).await.unwrap_err();
        assert!(!matches!(err, Error::CommitUnknown(_)), "{err}");
        // One snapshot is left, so expiry has nothing to do.
        assert_eq!(expire(&t).await.version(), newest + 1);
        assert_eq!(devices(&store).await, rows((0..2).chain(100..130)));
        assert_eq!(versions(&store).await, (newest - KEPT..=newest + 1).collect::<Vec<_>>());
    }

    /// Readers took "the next version is missing" for "this one is current" too.
    #[tokio::test]
    async fn an_idle_reader_sees_the_newest_version() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..1).await;
        crate::flush().await;
        // One process has the version it wrote, another loaded the table from its head.
        let from_head = reopen(&store);
        let sessions = [Session::new(lake.clone()), Session::new(from_head.clone())];
        let count = "SELECT count(*) AS n FROM iot.r";
        for s in &sessions {
            answer(s, "SET timelake.version_check_interval = '0s'").await.unwrap();
            assert!(answer(s, count).await.unwrap().contains("| 1 "));
        }
        let newest = thirty_more(&store).await.version();
        for s in &sessions {
            let n = answer(s, count).await.unwrap();
            assert!(n.contains("| 31 "), "{n}");
        }
        assert_eq!(t.refresh().await.unwrap().version(), newest);
        for lake in [&lake, &from_head] {
            assert_eq!(lake.table("iot.r").await.unwrap().version(), newest);
        }
    }

    /// The version is still there when the writer looks, and deleted before its put: the check
    /// after the put finds that the version belongs to nobody.
    #[tokio::test]
    async fn expiry_between_the_look_and_the_put() {
        let (lake, store) = faulty_lake();
        // Thirty snapshots stay, the one that took the writer's sequence number among them.
        let t = table_with(&lake, expiring(30), 0..9).await;
        assert_eq!(t.version(), 10);
        let mut put = store.hold(Op::Put, "/v11.metadata.json");
        let (appended, newest) = tokio::join!(append(&t, 9), async {
            put.arrived().await;
            let newest = thirty_more(&store).await.version();
            assert!(!versions(&store).await.contains(&11));
            put.release();
            newest
        });
        assert_eq!(appended.unwrap().version(), newest + 1);
        assert_eq!(devices(&store).await, rows((0..10).chain(100..130)));
        assert!(!versions(&store).await.contains(&11), "the version it put first is removed");
        crate::flush().await;
        assert_eq!(reopen(&store).table("iot.r").await.unwrap().version(), newest + 1, "the head is the table's");
    }

    /// The same, but every snapshot that could tell is expired. The version may be the table's as
    /// far as the writer can see, so it says so and deletes nothing.
    #[tokio::test]
    async fn a_version_nothing_tells_of_any_more_is_unknown() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..9).await;
        let mut put = store.hold(Op::Put, "/v11.metadata.json");
        let (appended, deleted) = tokio::join!(append(&t, 9), async {
            put.arrived().await;
            thirty_more(&store).await;
            let deleted = store.deleted();
            put.release();
            deleted
        });
        assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{appended:?}");
        assert_eq!(store.deleted(), deleted);
        // The table goes on without it, for this process too.
        assert_eq!(devices(&store).await, rows((0..9).chain(100..130)));
        append(&lake.table("iot.r").await.unwrap(), 10).await.unwrap();
        assert_eq!(devices(&store).await, rows((0..9).chain(10..11).chain(100..130)));
    }

    /// Expiry has committed, and its deletes haven't arrived yet, or failed. The writer's version is still
    /// there, and the one after it, which refuses the put. The newest version says nothing about either any more.
    /// The one after those was built on the version that refused it, so it is a lost race. Without that one, the
    /// writer's own version could have landed there, and expired. If only the version it began with is left, the put
    /// lands. Neither can be told from a commit that expired, so the writer goes on from the newest version. If the
    /// manifest list of its version is gone, too, a writer that only opened the table doesn't get that far: that says
    /// the same.
    #[tokio::test]
    async fn an_idle_writer_whose_version_expiry_has_not_deleted_yet() {
        let cases = [2, 3, 4]
            .into_iter()
            .flat_map(|left| [(left, "off", false), (left, "off", true), (left, "1h", false), (left, "1h", true)]);
        for (last_left, retention, only_opened) in cases {
            let case = format!("versions 2 to {last_left} are left, {retention}, only opened: {only_opened}");
            let tells = last_left == 4;
            let (lake, store) = faulty_lake();
            let mut o = expiring(1);
            o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), retention.into());
            let mut t = table_with(&lake, o, 0..1).await;
            crate::flush().await;
            if only_opened {
                t = reopen(&store).table("iot.r").await.unwrap();
            }
            // Others commit: this process would go on from the newest version that it has made.
            append(&reopen(&store).table("iot.r").await.unwrap(), 1).await.unwrap();
            append(&reopen(&store).table("iot.r").await.unwrap(), 50).await.unwrap();
            crate::flush().await;
            let left: Vec<_> = (2..=last_left).map(|v| metadata_uri(t.location(), v)).collect();
            let files = futures::future::join_all(left.iter().map(|uri| lake.storage().read(uri))).await;
            let newest = thirty_more(&store).await.version();
            for (uri, file) in left.iter().zip(files) {
                lake.storage().write(uri, file.unwrap()).await.unwrap();
            }
            let one = || AppendOptions { batch_id: Some("b".into()), ..no_maintenance() };
            let row = [batch(&[(T0 + 2, 2, 2.0)])];
            let mut appended = t.append(&row, one()).await;
            if !tells && (!only_opened || retention == "1h") {
                assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{case}: {appended:?}");
                t = t.caught_up().await;
                assert_eq!(t.version(), newest);
                appended = t.append(&row, one()).await;
            }
            let (table, _) = appended.unwrap_or_else(|e| panic!("{case}: {e}"));
            assert_eq!(table.version(), newest + 1, "{case}");
            // The version it began with is no worse than before, for other changes neither.
            let again = append(&t, 3).await.unwrap_or_else(|e| panic!("{case}: {e}"));
            assert_eq!(again.version(), newest + 2, "{case}");
            let settings = [("min-snapshots", Some("2"))];
            let mut set = t.set_properties(&settings).await;
            if !tells && only_opened && retention == "off" {
                // The appends noticed that files of the snapshot had expired. This reads none of them.
                assert!(matches!(set, Err(Error::CommitUnknown(_))), "{case}: {set:?}");
                set = t.caught_up().await.set_properties(&settings).await;
            }
            assert_eq!(set.unwrap_or_else(|e| panic!("{case}: {e}")).version(), newest + 3, "{case}");
            assert_eq!(devices(&store).await, rows((0..4).chain([50]).chain(100..130)), "{case}");
        }
    }

    /// An append finds that the manifest list of its version has expired, while a query of the same process waits for the
    /// same list. It goes on from the newest version all the same, whoever of the two began to read it.
    #[tokio::test]
    async fn an_append_that_reads_an_expired_list_together_with_a_query() {
        for append_first in [true, false] {
            let (lake, store) = faulty_lake();
            let mut o = expiring(1);
            o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "off".into());
            table_with(&lake, o, 0..1).await;
            crate::flush().await;
            let lake = reopen(&store);
            let t = lake.table("iot.r").await.unwrap();
            let uri = metadata_uri(t.location(), t.version());
            let metadata = lake.storage().read(&uri).await.unwrap();
            let newest = thirty_more(&store).await.version();
            lake.storage().write(&uri, metadata).await.unwrap();

            let list = t.metadata().current_snapshot().unwrap().manifest_list().to_string();
            let mut held = store.hold(Op::Get, list.rsplit('/').next().unwrap());
            let version = t.metadata().format_version();
            let appended = async { append(&t, 1).await };
            let read = lake.manifest_list(&list, version);
            let both_wait = async {
                held.arrived().await;
                while lake.caches().loading.manifest_lists.waiting(&list) < 2 {
                    tokio::task::yield_now().await;
                }
                held.release();
            };
            let (appended, read) = if append_first {
                let (appended, read, ()) = tokio::join!(biased; appended, read, both_wait);
                (appended, read)
            } else {
                let (read, appended, ()) = tokio::join!(biased; read, appended, both_wait);
                (appended, read)
            };
            let expired = matches!(read, Err(Error::ObjectStore(object_store::Error::NotFound { .. })));
            assert!(expired, "the append first: {append_first}: {read:?}");
            assert_eq!(appended.unwrap().version(), newest + 1, "the append first: {append_first}");
        }
    }

    /// A commit whose check runs only after many more commits is the table's all the same.
    #[tokio::test]
    async fn a_commit_is_found_many_versions_later() {
        for (more, expires) in [(1, false), (2, false), (15, true), (30, false)] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, expiring(60), 0..4).await;
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            let (appended, ()) = tokio::join!(append(&t, 4), async {
                listing.arrived().await;
                let mut other = reopen(&store).table("iot.r").await.unwrap();
                assert_eq!(other.version(), 6, "the commit is there for others");
                for i in 100..100 + more {
                    other = append(&other, i).await.unwrap();
                }
                if expires {
                    // Down to three snapshots: this commit's is gone, but the metadata log has it.
                    let few = other.set_properties(&[("min-snapshots", Some("3"))]).await.unwrap();
                    expire(&few).await;
                }
                listing.release();
            });
            assert_eq!(appended.unwrap().version(), 6, "{more} more");
            assert_eq!(devices(&store).await, rows((0..5).chain(100..100 + more)), "{more} more");
        }
    }

    /// The newest version is deleted before the check reads it: it lists again, and gives up after a
    /// few times, with nothing deleted.
    #[tokio::test]
    async fn the_check_lists_again_when_the_newest_version_is_gone() {
        for times in [1, 3, 4] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, expiring(200), 0..4).await;
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            let (appended, ()) = tokio::join!(append(&t, 4), async {
                listing.arrived().await;
                let mut other = reopen(&store).table("iot.r").await.unwrap();
                other = append(&append(&other, 100).await.unwrap(), 101).await.unwrap();
                let mut listing = Some(listing);
                for i in 0..times {
                    let mut read = store.hold(Op::Get, &format!("/v{}.metadata.json", other.version()));
                    listing.take().into_iter().for_each(Held::release);
                    read.arrived().await;
                    // Expiry keeps the version before the newest, so two more have to come.
                    let was = other.version();
                    other = append(&append(&other, 102 + 2 * i).await.unwrap(), 103 + 2 * i).await.unwrap();
                    lake.storage().delete(&metadata_uri(t.location(), was)).await.unwrap();
                    read.release();
                }
            });
            match appended {
                Ok(t) => assert!(times < 4 && t.version() == 6, "{times} times"),
                Err(e) => assert!(times == 4 && matches!(e, Error::CommitUnknown(_)), "{times} times: {e}"),
            }
            assert_eq!(devices(&store).await, rows((0..5).chain(100..102 + 2 * times)), "{times} times");
        }
    }

    /// A writer stops after putting a version nobody reads. Others that are as far behind find it,
    /// before and after they look, and go on from the newest version instead.
    #[tokio::test]
    async fn outdated_writers_do_not_build_on_each_other() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(30), 0..9).await;
        crate::flush().await;
        let looked = reopen(&store).table("iot.r").await.unwrap();
        let idle = reopen(&store).table("iot.r").await.unwrap();
        let mut first_put = store.hold(Op::Put, "/v11.metadata.json");
        let mut second_put = store.hold(Op::Put, "/v11.metadata.json");
        let (first, second, ()) = tokio::join!(append(&t, 9), append(&looked, 10), async {
            first_put.arrived().await;
            second_put.arrived().await;
            thirty_more(&store).await;
            // One version 11 lands, and its check waits.
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            first_put.release();
            listing.arrived().await;
            assert!(versions(&store).await.contains(&11));
            append(&idle, 11).await.unwrap();
            assert_eq!(devices(&store).await, rows((0..9).chain(11..12).chain(100..130)));
            // The other one's put finds it.
            second_put.release();
            append(&idle, 12).await.unwrap();
            listing.release();
        });
        first.unwrap();
        second.unwrap();
        assert_eq!(devices(&store).await, rows((0..13).chain(100..130)));
        assert!(!versions(&store).await.contains(&11));
    }

    /// The files of a version nobody reads are the ones its writer commits again on the newest
    /// version. Another writer that loaded it meanwhile can't compact and expire them away.
    #[tokio::test]
    async fn files_of_an_outdated_version_are_not_deleted_before_the_retry() {
        for (snapshots_left, retention) in [("33", "off"), ("1", "off"), ("33", "1h"), ("1", "1h")] {
            let (lake, store) = faulty_lake();
            let mut o = expiring(3);
            o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), retention.into());
            let t = table_with(&lake, o, 0..9).await;
            let mut put = store.hold(Op::Put, "/v11.metadata.json");
            let (appended, (files, theirs)) = tokio::join!(append(&t, 9), async {
                put.arrived().await;
                let keep = |n| [("min-snapshots", Some(n))];
                // Enough that the snapshots version 11 keeps are still there.
                reopen(&store).table("iot.r").await.unwrap().set_properties(&keep("33")).await.unwrap();
                let theirs = thirty_more(&store).await;
                let mut listing = store.hold(Op::List, "iot/r/metadata");
                put.release();
                listing.arrived().await;

                // On it, compaction finds that the files are no longer the table's, and merges those of the newest
                // version. Expiry goes on from the newest version if it finds files gone, and else can't tell what
                // became of its version. Neither deletes the file that only version 11 has.
                let stray = reopen(&store).load_from(t.name(), 11).await.unwrap();
                assert_eq!((stray.version(), stray.metadata().snapshots().count()), (11, 10));
                let compact = MaintainOptions { expire: false, ..MaintainOptions::default() };
                let (compacted, report) = stray.maintain_this(compact).await.unwrap();
                assert!(compacted.version() > theirs.version() && report.files_rewritten > 0, "{report:?}");
                let only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
                match (stray.maintain_this(only).await, retention) {
                    (Ok((expired, _)), "off") => assert!(expired.version() >= theirs.version(), "{expired:?}"),
                    (expired, _) => assert!(matches!(expired, Err(Error::CommitUnknown(_))), "{retention}"),
                }

                expire(&theirs.set_properties(&keep(snapshots_left)).await.unwrap()).await;
                listing.release();
                (stray.files().await.unwrap(), theirs.files().await.unwrap())
            });
            // With the snapshots that could tell expired, this outcome is unknown too.
            let expected = match appended {
                Ok(_) => rows((0..10).chain(100..130)),
                Err(e) => {
                    assert!(snapshots_left == "1" && matches!(e, Error::CommitUnknown(_)), "{e}");
                    rows((0..9).chain(100..130))
                }
            };
            assert_eq!(devices(&store).await, expected);
            // Those that both versions have were merged on the newest one, and go when their snapshots do.
            let path = |f: &crate::table::LiveEntry| f.data_file.file_path().to_string();
            let (theirs, mut only_there) = (theirs.iter().map(path).collect::<Vec<_>>(), 0);
            for file in files.iter().map(path) {
                let merged = theirs.contains(&file);
                only_there += usize::from(!merged);
                let there = lake.storage().exists(&file).await.unwrap();
                let may_go = merged && (snapshots_left, retention) == ("1", "off");
                assert!(there || may_go, "{snapshots_left} left, {retention}: {file}");
            }
            assert_eq!((files.len(), only_there), (10, 1));
        }
    }

    /// Timelake 0.7.0 keeps only as many metadata files as the metadata log has entries, however few.
    #[tokio::test]
    async fn metadata_deleted_by_an_older_timelake_with_a_short_log() {
        for others in 3..8 {
            let (lake, store) = faulty_lake();
            let mut o = expiring(30);
            o.properties.insert(property::METADATA_PREVIOUS_VERSIONS_MAX.into(), "1".into());
            let t = table_with(&lake, o, 0..2).await;
            let mut put = store.hold(Op::Put, "/v4.metadata.json");
            let (appended, newest) = tokio::join!(append(&t, 2), async {
                put.arrived().await;
                let mut other = reopen(&store).table("iot.r").await.unwrap();
                for i in 100..100 + others {
                    other = append(&other, i).await.unwrap();
                }
                // As 0.7.0 does: all but the newest version, its log, and the one before.
                let keep_from = other.version() - (other.metadata().metadata_log().len() as u64 + 1);
                for v in 1..keep_from {
                    other.lake().storage().delete(&metadata_uri(other.location(), v)).await.unwrap();
                }
                put.release();
                other.version()
            });
            assert_eq!(appended.unwrap().version(), newest + 1, "{others} others");
            assert_eq!(devices(&store).await, rows((0..3).chain(100..100 + others)), "{others} others");
            assert_eq!(versions(&store).await, (newest - 2..=newest + 1).collect::<Vec<_>>(), "{others} others");
        }
    }

    /// The data file can't be uploaded while the version it goes on top of is gone too. That is an
    /// error, not a race to try again without the file.
    #[tokio::test]
    async fn a_failed_upload_is_reported_when_the_version_is_gone_too() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..4).await;
        thirty_more(&store).await;
        store.fail(Op::Put, "/data/");
        let appended = append(&t, 4).await;
        store.heal();
        assert!(appended.as_ref().is_err_and(|e| e.to_string().contains("/data/")), "{appended:?}");
        assert_eq!(devices(&store).await, rows((0..4).chain(100..130)));
        append(&t, 4).await.unwrap();
        assert_eq!(devices(&store).await, rows((0..5).chain(100..130)));
    }

    /// The version lands, and the answer is lost. By the time the writer reads it back, expiry has
    /// deleted it. Another outdated writer may have taken its name, or the writer takes it itself when
    /// it sends the version again.
    #[tokio::test]
    async fn a_commit_that_expired_before_it_was_read_back() {
        for (snapshots, taken, remote) in [
            (60, false, false),
            (60, true, false),
            (60, false, true),
            (60, true, true),
            (1, false, false),
            (1, true, false),
            (1, false, true),
            (1, true, true),
        ] {
            let what = format!("{snapshots} snapshots, taken: {taken}, remote: {remote}");
            let store = Arc::new(FaultyStore::default());
            let lake = if remote { reopen_remote(&store) } else { reopen(&store) };
            let t = table_with(&lake, expiring(snapshots), 0..4).await;
            crate::flush().await;
            let other = reopen(&store).table("iot.r").await.unwrap();
            store.fail(Op::LandThenFail, "/v6.metadata.json");
            let mut read = store.hold(Op::Get, "/v6.metadata.json");
            let (done, until_done) = tokio::sync::oneshot::channel();
            let ours = async {
                let appended = append(&t, 4).await;
                let _ = done.send(());
                appended
            };
            let (appended, ()) = tokio::join!(ours, async {
                read.arrived().await;
                store.heal();
                if !taken {
                    thirty_more(&store).await;
                    return read.release();
                }
                let mut put = store.hold(Op::Put, "/v6.metadata.json");
                let (theirs, ()) = tokio::join!(append(&other, 5), async {
                    put.arrived().await;
                    thirty_more(&store).await;
                    let mut listing = store.hold(Op::List, "iot/r/metadata");
                    put.release();
                    listing.arrived().await;
                    read.release();
                    until_done.await.unwrap();
                    listing.release();
                });
                assert_eq!(theirs.is_ok(), snapshots > 1, "{theirs:?}");
            });
            match appended {
                Ok(t) => assert!(snapshots > 1 && t.version() == 6, "{what}"),
                Err(e) => assert!(snapshots == 1 && matches!(e, Error::CommitUnknown(_)), "{what}: {e}"),
            }
            let theirs = if taken && snapshots > 1 { 5..6 } else { 0..0 };
            assert_eq!(devices(&store).await, rows((0..5).chain(theirs).chain(100..130)), "{what}");
        }
    }

    /// Whether the version landed or not, what the writer reads back tells, and it sends it again if it
    /// isn't there. That is one commit, and the same goes for the first version of a table.
    #[tokio::test]
    async fn a_version_without_a_clear_answer_is_sent_again() {
        let paused = || {
            let store = Arc::new(FaultyStore::default());
            (reopen_remote(&store), store)
        };
        for op in [Op::Put, Op::LandThenFail] {
            let (lake, store) = paused();
            store.fail(op, "/v1.metadata.json");
            let mut read = store.hold(Op::Get, "/v1.metadata.json");
            let schema = schema();
            let (created, ()) = tokio::join!(lake.create_table("iot.r", &schema, opts()), async {
                read.arrived().await;
                store.heal();
                read.release();
            });
            let t = created.unwrap_or_else(|e| panic!("{op:?}: {e}"));
            let again = lake.create_table("iot.r", &schema, opts()).await;
            assert!(matches!(again, Err(Error::AlreadyExists(_))), "{op:?}: {again:?}");

            store.fail(op, "/v2.metadata.json");
            let mut read = store.hold(Op::Get, "/v2.metadata.json");
            let row = [batch(&[(T0, 0, 0.0)])];
            let (appended, ()) = tokio::join!(t.append(&row, no_maintenance()), async {
                read.arrived().await;
                store.heal();
                read.release();
            });
            let (t, report) = appended.unwrap_or_else(|e| panic!("{op:?}: {e}"));
            assert_eq!((t.version(), report.commit.attempts), (2, 1), "{op:?}");
            append(&t, 1).await.unwrap();
            assert_eq!(devices(&store).await, rows(0..2), "{op:?}");
        }
    }

    /// The first request timed out, and lands while the second is on its way, which is then refused by it.
    #[tokio::test]
    async fn a_version_that_lands_late_is_one_commit() {
        for more in [0, 1] {
            let store = Arc::new(FaultyStore::default());
            let t = table_with(&reopen_remote(&store), opts(), 0..4).await;
            let (uri, storage) = (metadata_uri(t.location(), 6), t.lake().storage().clone());
            store.fail(Op::LandThenFail, "/v6.metadata.json");
            let mut read = store.hold(Op::Get, "/v6.metadata.json");
            let (appended, ()) = tokio::join!(append(&t, 4), async {
                read.arrived().await;
                store.heal();
                // As if it hadn't arrived yet.
                let late = storage.read(&uri).await.unwrap();
                storage.delete(&uri).await.unwrap();
                let mut second = store.hold(Op::Put, "/v6.metadata.json");
                read.release();
                second.arrived().await;
                storage.write(&uri, late).await.unwrap();
                for i in 100..100 + more {
                    append(&reopen(&store).table("iot.r").await.unwrap(), i).await.unwrap();
                }
                second.release();
            });
            assert_eq!(appended.unwrap().version(), 6, "{more} more");
            assert_eq!(devices(&store).await, rows((0..5).chain(100..100 + more)), "{more} more");
        }
    }

    /// The writer sent its version once, but the store got it twice, and refused the second. The version
    /// is there, or was, and its snapshot is the table's.
    #[tokio::test]
    async fn a_version_that_reached_the_store_twice_is_one_commit() {
        for more in [0, 1, 30] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, expiring(60), 0..4).await;
            store.fail(Op::SendTwice, "/v6.metadata.json");
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            let (appended, ()) = tokio::join!(append(&t, 4), async {
                listing.arrived().await;
                store.heal();
                if more > 0 {
                    self::more(&store, more).await;
                }
                listing.release();
            });
            assert_eq!(appended.unwrap().version(), 6, "{more} more");
            assert_eq!(devices(&store).await, rows((0..5).chain(100..100 + more)), "{more} more");
        }
    }

    /// The store got the writer's version twice, and refused the second. Until the writer reads it back, others
    /// build on it, and then the version and its snapshot expire. Nothing says any more what became of it, so the
    /// writer deletes nothing: the newest version still has its manifest.
    #[tokio::test]
    async fn a_version_put_twice_that_expired_is_an_unknown_outcome() {
        let (lake, store) = faulty_lake();
        let mut o = expiring(1);
        o.properties.insert(property::METADATA_PREVIOUS_VERSIONS_MAX.into(), "1".into());
        let t = table_with(&lake, o, 0..4).await;
        store.fail(Op::SendTwice, "/v6.metadata.json");
        let mut read = store.hold(Op::Get, "/v6.metadata.json");
        let (appended, newest) = tokio::join!(append(&t, 4), async {
            read.arrived().await;
            store.heal();
            // Few appends, so that the manifests aren't merged.
            let mut t = append(&reopen(&store).table("iot.r").await.unwrap(), 100).await.unwrap();
            for retention in ["1000d", "2000d", "3000d"] {
                t = t.set_properties(&[("retention", Some(retention))]).await.unwrap();
            }
            let t = expire(&t).await;
            crate::flush().await;
            read.release();
            t
        });
        assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{appended:?}");
        let paths = store.paths().await;
        assert!(!paths.iter().any(|path| path.ends_with("/v6.metadata.json")), "{paths:?}");
        let manifests = newest.manifests().await.unwrap();
        assert_eq!(manifests.len(), 6);
        for manifest in manifests.iter() {
            let name = manifest.manifest_path.rsplit('/').next().unwrap();
            assert!(paths.iter().any(|path| path.ends_with(name)), "{name} is deleted");
        }
        assert_eq!(devices(&store).await, rows((0..5).chain([100])));
    }

    /// A table gives each sequence number to one snapshot, which [`Check`] goes by: the last one never goes down.
    #[tokio::test]
    async fn no_change_gives_a_sequence_number_again() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..3).await;
        let first = t.metadata().snapshots().min_by_key(|s| s.sequence_number()).unwrap().snapshot_id();
        let last = |t: &Table| t.metadata().last_sequence_number();
        let t = t.rollback(first).await.unwrap();
        assert_eq!((last(&t), t.current_snapshot().unwrap().sequence_number()), (3, 1));
        let t = expire(&t).await;
        assert_eq!(last(&t), 3);
        assert!(t.metadata().snapshots().count() < 3);
        let t = append(&t, 9).await.unwrap();
        assert_eq!((last(&t), t.current_snapshot().unwrap().sequence_number()), (4, 4));
        assert_eq!(devices(&store).await, [0, 9]);
    }

    /// A version put twice, as above, but a writer that is as far behind has put its own under the number by the time it
    /// is read, and not removed it yet. "Already exists" and another writer's file look like a lost race. The outcome is
    /// unknown all the same, whether the snapshot has expired as well (#518), or the check fails. A compaction would
    /// delete the only copy of its rows, and an append write them again.
    #[tokio::test]
    async fn a_version_put_twice_is_an_unknown_outcome_with_another_writers_in_its_place() {
        for (compacts, expired) in [(false, true), (false, false), (true, true), (true, false)] {
            let case = format!("compaction: {compacts}, the snapshot expired: {expired}");
            let (lake, store) = faulty_lake();
            let mut o = expiring(if expired { 1 } else { 3 });
            o.properties.insert(property::METADATA_PREVIOUS_VERSIONS_MAX.into(), "1".into());
            let t = table_with(&lake, o, 0..8).await;
            let storage = lake.storage();
            let [base, own] = [t.version(), t.version() + 1].map(|v| metadata_uri(t.location(), v));
            // Another change of the same version.
            let mut behind: serde_json::Value = serde_json::from_slice(&storage.read(&base).await.unwrap()).unwrap();
            behind["last-updated-ms"] = (behind["last-updated-ms"].as_i64().unwrap() + 7).into();

            let file = "/v10.metadata.json";
            store.fail(Op::SendTwice, file);
            let mut read = store.hold(Op::Get, file);
            let write = async {
                let compact = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
                if compacts { t.maintain(compact).await.map(|(t, _)| t) } else { append(&t, 8).await }
            };
            let (written, ()) = tokio::join!(write, async {
                read.arrived().await;
                // A compaction looks for a newer version first.
                while !store.paths().await.iter().any(|path| path.ends_with(file)) {
                    let next = store.hold(Op::Get, file);
                    read.release();
                    read = next;
                    read.arrived().await;
                }
                store.heal();
                let mut t = append(&reopen(&store).table("iot.r").await.unwrap(), 100).await.unwrap();
                for retention in ["1000d", "2000d", "3000d"] {
                    t = t.set_properties(&[("retention", Some(retention))]).await.unwrap();
                }
                expire(&t).await;
                crate::flush().await;
                assert!(!storage.exists(&own).await.unwrap(), "{case}");
                storage.write(&own, serde_json::to_vec(&behind).unwrap().into()).await.unwrap();
                let mut listing = store.hold(Op::List, "iot/r/metadata");
                read.release();
                listing.arrived().await;
                if !expired {
                    store.cut(Some(Cut { request: 1, takes_effect: false, stays_down: false }));
                }
                listing.release();
            });
            assert!(matches!(written, Err(Error::CommitUnknown(_))), "{case}: {written:?}");
            assert_eq!(devices(&store).await, rows((0..if compacts { 8 } else { 9 }).chain([100])), "{case}");
        }
    }

    /// The writer's own file refused its put, and then the check fails. The commit may be the table's, so
    /// nothing that it references is deleted, whether or not the store works again right after.
    #[tokio::test]
    async fn a_failed_check_of_a_version_put_twice_is_an_unknown_outcome() {
        for (id, stays_down) in [(Some("b1"), false), (Some("b1"), true), (None, false), (None, true)] {
            let case = format!("batch id: {id:?}, the store stays down: {stays_down}");
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, opts(), 0..1).await;
            crate::flush().await;
            let deleted = store.deleted();
            store.fail(Op::SendTwice, "/v3.metadata.json");
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            let one = || AppendOptions { batch_id: id.map(Into::into), ..no_maintenance() };
            let row = [batch(&[(T0 + 1, 1, 1.0)])];
            let (appended, ()) = tokio::join!(t.append(&row, one()), async {
                listing.arrived().await;
                store.heal();
                store.cut(Some(Cut { request: 1, takes_effect: false, stays_down }));
                listing.release();
            });
            store.cut(None);
            assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{case}: {appended:?}");
            assert_eq!(store.deleted(), deleted, "{case}");
            assert_eq!(devices(&store).await, rows(0..2), "{case}");
            let mut table = lake.table("iot.r").await.unwrap();
            if id.is_some() {
                let (known, report) = table.append(&row, one()).await.unwrap();
                assert!(report.commit.duplicate, "{case}");
                table = known;
            }
            append(&table, 2).await.unwrap();
            assert_eq!(devices(&store).await, rows(0..3), "{case}");
        }
    }

    /// An expiry finds that its version is there, and not another run's: the lists that name the expired
    /// files stay.
    #[tokio::test]
    async fn an_expiry_put_twice_keeps_its_lists() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..3).await;
        store.fail(Op::SendTwice, "/v5.metadata.json");
        let only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        let (expired, report) = t.maintain(only).await.unwrap();
        assert_eq!((expired.version(), report.snapshots_expired), (5, 2), "{report:?}");
        assert!(report.objects_waiting > 0, "{report:?}");
        let files = store.paths().await;
        assert_eq!(files.iter().filter(|path| path.contains("/timelake-expired-")).count(), 1, "{files:?}");
    }

    /// Another writer appends to the version that a rollback made. The rollback isn't made again on top of
    /// that, which would take the row out.
    #[tokio::test]
    async fn a_rollback_put_twice_runs_once() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..3).await;
        let first = t.metadata().snapshots().min_by_key(|s| s.sequence_number()).unwrap().snapshot_id();
        store.fail(Op::SendTwice, "/v5.metadata.json");
        let mut listing = store.hold(Op::List, "iot/r/metadata");
        let (rolled_back, ()) = tokio::join!(t.rollback(first), async {
            listing.arrived().await;
            store.heal();
            let other = append(&reopen(&store).table("iot.r").await.unwrap(), 100).await.unwrap();
            assert_eq!(other.version(), 6);
            listing.release();
        });
        assert_eq!(rolled_back.unwrap().version(), 5);
        assert_eq!(devices(&store).await, [0, 100]);
    }

    /// The first version of a new table isn't taken for another table's.
    #[tokio::test]
    async fn a_first_version_put_twice_creates_the_table() {
        let (lake, store) = faulty_lake();
        store.fail(Op::SendTwice, "/v1.metadata.json");
        let t = table_with(&lake, opts(), 0..2).await;
        assert_eq!(t.version(), 3);
        assert_eq!(devices(&store).await, rows(0..2));
    }

    /// The writer's own version isn't in the listing, though the one before it is: a listing that
    /// lags, or another process deleted the version. Neither is a commit.
    #[tokio::test]
    async fn a_commit_missing_from_the_listings_is_unknown() {
        for (listings, committed) in [(1, true), (3, true), (4, false)] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, opts(), 0..3).await;
            crate::flush().await;
            store.hide(listings, |path| path.ends_with("/metadata/v5.metadata.json"));
            let appended = append(&t, 3).await;
            if committed {
                assert_eq!(appended.unwrap().version(), 5);
            } else {
                assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{appended:?}");
            }
            assert_eq!(devices(&store).await, rows(0..4), "nothing was deleted");
        }

        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..3).await;
        let mut listing = store.hold(Op::List, "iot/r/metadata");
        let (appended, ()) = tokio::join!(append(&t, 3), async {
            listing.arrived().await;
            lake.storage().delete(&metadata_uri(t.location(), 5)).await.unwrap();
            listing.release();
        });
        assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{appended:?}");
        assert_eq!(devices(&store).await, rows(0..3));
    }

    /// Someone deleted the version before the newest one. The newest one is still the table's, and
    /// a writer that has the one before both doesn't take the number between them.
    #[tokio::test]
    async fn a_newest_version_without_the_one_before_it() {
        let (lake, store) = faulty_lake();
        let mut held = None;
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for i in 0..9 {
            t = append(&t, i).await.unwrap();
            if t.version() == 8 {
                crate::flush().await;
                held = Some(reopen(&store).table("iot.r").await.unwrap());
            }
        }
        crate::flush().await;
        assert_eq!(t.version(), 10);
        lake.storage().delete(&metadata_uri(t.location(), 9)).await.unwrap();
        for head in [true, false] {
            if !head {
                lake.storage().delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
            }
            for reopen in [reopen, reopen_hint_lookup] {
                assert_eq!(reopen(&store).table("iot.r").await.unwrap().version(), 10, "head: {head}");
            }
            assert_eq!(devices(&store).await, rows(0..9));
        }
        let appended = append(&held.unwrap(), 9).await;
        assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{appended:?}");
        assert_eq!(devices(&store).await, rows(0..9));
        let t = append(&reopen(&store).table("iot.r").await.unwrap(), 9).await.unwrap();
        assert_eq!(t.version(), 11);
        assert_eq!(devices(&store).await, rows(0..10));
    }

    /// A file above the table's newest version that can't be read may be a newer one, whose version
    /// before it someone deleted. It is nobody's to delete, and loads and commits say what is there.
    #[tokio::test]
    async fn an_unreadable_file_stays_and_is_reported() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..3).await;
        let uri = metadata_uri(t.location(), 6);
        lake.storage().write(&uri, Bytes::from("{}")).await.unwrap();
        let loaded = reopen(&store).table("iot.r").await.unwrap_err();
        assert!(loaded.to_string().contains("v6.metadata.json"), "{loaded}");
        let err = append(&t, 3).await.unwrap_err();
        assert!(matches!(&err, Error::CommitUnknown(e) if e.contains("v6.metadata.json")), "{err}");
        assert_eq!(lake.storage().read(&uri).await.unwrap(), "{}");
        lake.storage().delete(&uri).await.unwrap();
        assert_eq!(devices(&store).await, rows(0..4));
        append(&t, 4).await.unwrap();
        assert_eq!(devices(&store).await, rows(0..5));
    }

    /// A rollback whose outcome can't be told is the current snapshot, or followed by it, if it
    /// went through. Repeated then, it takes out what others appended since.
    #[tokio::test]
    async fn an_unknown_rollback_can_be_looked_up() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..2).await;
        let target = t.metadata().current_snapshot_id().unwrap();
        let t = append(&t, 2).await.unwrap();
        crate::flush().await;
        // The rollback loads the table with one listing, or none, before it puts its version.
        let mut put = store.hold(Op::Put, "/v5.metadata.json");
        let (rolled, ()) = tokio::join!(t.rollback(target), async {
            put.arrived().await;
            store.fail(Op::List, "iot/r/metadata");
            put.release();
        });
        let err = rolled.unwrap_err();
        assert!(matches!(err, Error::CommitUnknown(_)) && err.to_string().contains("current snapshot"), "{err}");
        store.heal();
        let found = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(found.metadata().current_snapshot_id(), Some(target), "it went through");
        let after = append(&found, 300).await.unwrap();
        let snapshot = after.current_snapshot().unwrap();
        assert_eq!(snapshot.parent_snapshot_id(), Some(target), "and the next append is on top of it");
        assert_eq!(devices(&store).await, rows((0..2).chain(300..301)));
        after.rollback(target).await.unwrap();
        crate::flush().await;
        assert_eq!(devices(&store).await, rows(0..2), "row 300 is out again");
    }

    /// A version put by a writer that stopped before its check is a commit like any other, or,
    /// with the name of a deleted version, a file nobody reads.
    #[tokio::test]
    async fn a_writer_that_stops_before_the_check() {
        for outdated in [false, true] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, expiring(30), 0..4).await;
            crate::flush().await;
            let mut put = store.hold(Op::Put, "/v6.metadata.json");
            stopped_append(&t, 4, async {
                put.arrived().await;
                if outdated {
                    thirty_more(&store).await;
                }
                let mut listing = store.hold(Op::List, "iot/r/metadata");
                put.release();
                listing.arrived().await;
            })
            .await;
            assert!(versions(&store).await.contains(&6), "outdated: {outdated}");
            let found = if outdated { rows((0..4).chain(100..130)) } else { rows(0..5) };
            assert_eq!(devices(&store).await, found, "outdated: {outdated}");
            append(&t, 300).await.unwrap();
            assert_eq!(devices(&store).await, rows(found.into_iter().chain(300..301)), "outdated: {outdated}");
        }
    }

    /// With more metadata files than fit a page, versions committed and expired while the pages are
    /// read can hide every newer one. That is no reason to take the table for dropped.
    #[tokio::test]
    async fn a_listing_that_misses_the_newer_versions() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(60), 0..4).await;
        let mut listing = store.hold(Op::List, "iot/r/metadata");
        let (appended, ()) = tokio::join!(append(&t, 4), async {
            listing.arrived().await;
            thirty_more(&store).await;
            store.hide(1, |path| path.contains("/metadata/v"));
            listing.release();
        });
        assert_eq!(appended.unwrap().version(), 6);
        assert_eq!(devices(&store).await, rows((0..5).chain(100..130)));
    }

    /// Without `ETag`s the metadata files themselves tell which table they are of.
    #[tokio::test]
    async fn a_store_without_e_tags() {
        let (lake, store) = faulty_lake();
        store.forget_e_tags();
        let t = table_with(&lake, expiring(30), 0..4).await;
        thirty_more(&store).await;
        append(&t, 4).await.unwrap();
        assert_eq!(devices(&store).await, rows((0..5).chain(100..130)));

        let held = lake.table("iot.r").await.unwrap();
        let new = recreate(&store, 3).await;
        assert!(matches!(append(&held, 5).await, Err(Error::Conflict(_))));
        for found in [held.refresh().await.unwrap(), lake.table("iot.r").await.unwrap()] {
            assert_eq!(found.metadata().uuid(), new.metadata().uuid());
        }
    }

    /// If the check itself fails, the version may be the table's: nothing is deleted. A retry with
    /// the batch id finds it.
    #[tokio::test]
    async fn a_failed_check_is_an_unknown_outcome() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..1).await;
        let one = || AppendOptions { batch_id: Some("b1".into()), ..no_maintenance() };
        let row = [batch(&[(T0 + 1, 1, 1.0)])];
        // Creating the table deleted the object it tested the store with.
        let before = store.deleted();
        store.fail(Op::List, "iot/r/metadata");
        let err = t.append(&row, one()).await.unwrap_err();
        assert!(matches!(err, Error::CommitUnknown(_)), "{err}");
        assert_eq!(store.deleted(), before);
        store.heal();
        let (_, report) = lake.table("iot.r").await.unwrap().append(&row, one()).await.unwrap();
        assert!(report.commit.duplicate);
        assert_eq!(devices(&store).await, rows(0..2));
    }

    /// A second DELETE could arrive when another writer has put a version there.
    #[tokio::test(start_paused = true)]
    async fn the_delete_after_a_check_is_sent_once() {
        use crate::commit::put::tests::storage_on;
        use crate::requests::tests::{FakeServer, respond};

        for worked in [false, true] {
            let sent = Arc::new(AtomicBool::new(false));
            let server = FakeServer::new(move |r| match r.method().as_str() {
                "GET" if worked && sent.load(Ordering::Relaxed) => respond(404, ""),
                "GET" => respond(200, "ours"),
                _ => {
                    sent.store(true, Ordering::Relaxed);
                    respond(503, "SlowDown")
                }
            });
            let uri = "s3://lake/iot/r/metadata/v2.metadata.json";
            let removed = remove_own(&storage_on(server.clone()), uri, &Bytes::from("ours")).await;
            assert_eq!(removed.is_ok(), worked, "{removed:?}");
            let requests = server.seen();
            let methods: Vec<_> = requests.iter().filter_map(|r| r.split(' ').next()).collect();
            assert_eq!(methods, ["GET", "POST", "GET"], "{requests:?}");
        }
    }

    /// A table that lost its version hint, and its version 1 to expiry, still exists.
    #[tokio::test]
    async fn a_table_is_not_created_over_one_without_its_first_version() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, expiring(1), 0..1).await;
        let newest = thirty_more(&store).await.version();
        lake.storage().delete(&hint_uri(t.location())).await.unwrap();
        let created = reopen(&store).create_table("iot.r", &schema(), opts()).await;
        assert!(matches!(created, Err(Error::AlreadyExists(_))), "{created:?}");
        assert_eq!(versions(&store).await, (newest - KEPT..=newest).collect::<Vec<_>>());
        assert_eq!(devices(&store).await, rows((0..1).chain(100..130)));
    }

    /// Beside the listing, the check sends one HEAD: nothing is read when all is well.
    #[tokio::test]
    async fn the_check_reads_no_metadata() {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..3).await;
        crate::flush().await;
        store.fail(Op::Put, "/version-hint.text");
        store.fail(Op::Put, "/timelake-head");
        let gets = store.gets();
        append(&t, 3).await.unwrap();
        assert_eq!(store.gets() - gets, 1);
    }
}
