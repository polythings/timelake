//! Whether a version this process put is one of the table's: the requests around
//! [`timelake_format::commit::NewVersion`], which has the rules.

use bytes::Bytes;
use timelake_format::commit::{Listing, MAX_LISTINGS, NewVersion, Verdict};
use timelake_format::layout::metadata_uri;

use crate::error::{Error, Result};
use crate::storage::ETag;
use crate::table::Table;

/// The metadata file of the version a writer builds on, as it is now.
#[derive(Clone, Debug)]
pub(super) enum BaseFile {
    /// Still the table's, as far as can be told, with its `ETag`.
    There(ETag),
    /// Expiry deleted it, so newer versions exist (or the table was dropped).
    Gone,
}

/// The error of a writer whose table was dropped and created again.
pub(super) fn replaced(base: &Table) -> Error {
    Error::Conflict(format!(
        "{}: the table was dropped and created again since version {} was loaded; load it again",
        base.name(),
        base.version()
    ))
}

/// Looks at `base`'s metadata file, before or while a writer prepares the next version. An error if
/// it is another table's. This only saves commits that would fail: a failed request says nothing,
/// and [`confirm`] checks again.
pub(super) async fn look(base: &Table) -> Result<BaseFile> {
    let (storage, uri) = (base.lake().storage(), metadata_uri(base.location(), base.version()));
    let known = base.metadata_file();
    if known.confirmed {
        match storage.e_tag(&uri).await {
            Ok(None) => return Ok(BaseFile::Gone),
            Ok(Some(tag)) if tag.matches(&known.e_tag) => return Ok(BaseFile::There(tag)),
            Ok(Some(_)) => {}
            Err(_) => return Ok(BaseFile::There(known.e_tag.clone())),
        }
    }
    match storage.read_tagged(&uri).await {
        Ok(None) => Ok(BaseFile::Gone),
        Ok(Some((bytes, tag))) => match base.owns(&bytes) {
            Some(true) => Ok(BaseFile::There(tag)),
            Some(false) => Err(replaced(base)),
            None => Ok(BaseFile::There(ETag::default())),
        },
        Err(_) => Ok(BaseFile::There(ETag::default())),
    }
}

/// Makes sure that `next`, whose `bytes` were just put on top of `base`, is a version of the table.
/// `None` if it is; if it took the name of a version expiry had deleted, it is removed, and the
/// newest version is returned: the writer lost the race to it. An error if the table was dropped or
/// replaced (the version is removed), or if it can't be told ([`Error::CommitUnknown`]: nothing the
/// version references may be deleted).
pub(super) async fn confirm(base: &Table, base_tag: &ETag, next: &Table, bytes: &Bytes) -> Result<Option<u64>> {
    let unknown = |e: String| Error::CommitUnknown(format!("{} v{}: {e}", next.name(), next.version()));
    let (verdict, newest) = judge(base, base_tag, next).await.map_err(|e| unknown(e.to_string()))?;
    if matches!(verdict, Verdict::Outdated | Verdict::Replaced | Verdict::Dropped) {
        // Beside the table, or hiding the one created in its place. Left there, it is only safe
        // where newer versions exist.
        let removed = remove_own(next, bytes).await;
        if verdict != Verdict::Outdated {
            removed.map_err(|e| unknown(format!("the table was dropped, and removing this version failed: {e}")))?;
        }
    }
    match verdict {
        Verdict::Committed => Ok(None),
        Verdict::Outdated => Ok(Some(newest)),
        Verdict::Replaced => Err(replaced(base)),
        Verdict::Dropped => Err(Error::NotFound(format!("{}: the table was dropped", base.name()))),
        Verdict::Unknown => Err(unknown("can't tell whether the version is one of the table's".into())),
    }
}

/// Makes sure that `table`, version 1 of a new table whose `bytes` were just put, isn't hidden by an
/// older table of its name: a table can have lost its version hint, and its version 1 to expiry.
pub(crate) async fn confirm_created(table: &Table, bytes: &Bytes) -> Result<()> {
    let unknown = |e: String| Error::CommitUnknown(format!("{} v{}: {e}", table.name(), table.version()));
    for _ in 0..MAX_LISTINGS {
        let versions = table.lake().listed_versions(table.location()).await.map_err(|e| unknown(e.to_string()))?;
        let Some(newest) = versions.into_keys().next_back().filter(|&newest| newest > table.version()) else {
            return Ok(());
        };
        let uri = metadata_uri(table.location(), newest);
        let found = table.lake().storage().read_opt(&uri).await.map_err(|e| unknown(e.to_string()))?;
        match found.map(|metadata| table.owns(&metadata)) {
            // Another writer committed to the new table already.
            Some(Some(true)) => return Ok(()),
            Some(Some(false)) => {
                // Left there, it is far behind the table's newest version, so nobody reads it.
                let _ = remove_own(table, bytes).await;
                return Err(Error::AlreadyExists(table.name().to_string()));
            }
            Some(None) => return Err(unknown(format!("can't read version {newest}"))),
            // Deleted since: others are committing that fast.
            None => {}
        }
    }
    Err(unknown("can't tell whether an older table of its name is there".into()))
}

/// What became of `next`, and the newest version listed.
async fn judge(base: &Table, base_tag: &ETag, next: &Table) -> Result<(Verdict, u64)> {
    let snapshot = next.current_snapshot().filter(|s| base.metadata().snapshot_by_id(s.snapshot_id()).is_none());
    let new = NewVersion {
        version: next.version(),
        table_uuid: base.metadata().uuid().to_string(),
        updated_ms: next.metadata().last_updated_ms(),
        snapshot: snapshot.map(|s| (s.snapshot_id(), s.sequence_number())),
    };
    let storage = base.lake().storage();
    for _ in 0..MAX_LISTINGS {
        let versions = base.lake().listed_versions(base.location()).await?;
        let newest = versions.keys().next_back().copied().unwrap_or_default();
        let unchanged = versions.get(&base.version()).is_some_and(|tag| tag.matches(base_tag));
        let verdict = match new.listed(versions.keys().copied(), unchanged) {
            // A file missing from a listing is no reason to delete one: read the version before.
            Listing::Settled(Verdict::Dropped) => dropped(base).await?,
            Listing::Settled(verdict) => verdict,
            Listing::Read(version) => {
                match storage.read_opt(&metadata_uri(base.location(), version)).await?.map(|b| new.judge(version, &b)) {
                    Some(Verdict::Dropped) => dropped(base).await?,
                    Some(verdict) => verdict,
                    // Deleted since: others are committing that fast.
                    None => continue,
                }
            }
        };
        return Ok((verdict, newest));
    }
    Ok((Verdict::Unknown, 0))
}

/// Whether the table of `base` was dropped, once a listing says so.
async fn dropped(base: &Table) -> Result<Verdict> {
    let found = base.lake().storage().read_opt(&metadata_uri(base.location(), base.version())).await?;
    Ok(Verdict::dropped(found.map(|bytes| base.owns(&bytes))))
}

/// Deletes the metadata file of `table` if it still holds the `bytes` this process put there.
async fn remove_own(table: &Table, bytes: &Bytes) -> Result<()> {
    let (storage, uri) = (table.lake().storage(), metadata_uri(table.location(), table.version()));
    if storage.read_opt(&uri).await?.is_some_and(|found| found == bytes) {
        storage.delete(&uri).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;

    use timelake_format::layout::hint_uri;
    use timelake_format::property;

    use super::*;
    use crate::testing::{FaultyStore, Held, Op, T0, answer, batch, faulty_lake, no_maintenance, opts, reopen, schema};
    use crate::{AppendOptions, Lake, MaintainOptions, Session, TableOptions};

    /// Metadata files expiry keeps before the newest, with the 20 log entries of a new table.
    const KEPT: u64 = 21;

    /// A table that expires all but its newest `min_snapshots` snapshots at every maintenance.
    fn expiring(min_snapshots: usize) -> TableOptions {
        let mut o = opts();
        o.properties.insert(property::SNAPSHOT_RETENTION.into(), "0s".into());
        o.properties.insert(property::MIN_SNAPSHOTS.into(), min_snapshots.to_string());
        o
    }

    /// Appends row `i`, by itself.
    async fn append(table: &Table, i: i32) -> Result<Table> {
        let rows = [batch(&[(T0 + i64::from(i), i, f64::from(i))])];
        Ok(table.append(&rows, no_maintenance()).await?.0)
    }

    /// Creates `iot.r` with one append per row of `rows`.
    async fn table_with(lake: &Lake, o: TableOptions, rows: Range<i32>) -> Table {
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in rows {
            t = append(&t, i).await.unwrap();
        }
        t
    }

    async fn expire(table: &Table) -> Table {
        let only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        table.maintain(only).await.unwrap().0
    }

    /// What another process does while the test's writer stands still: appends rows 100 to 129 and
    /// expires, so that versions the writer knows are deleted.
    async fn thirty_more(store: &Arc<FaultyStore>) -> Table {
        let mut t = reopen(store).table("iot.r").await.unwrap();
        for i in 100..130 {
            t = append(&t, i).await.unwrap();
        }
        let t = expire(&t).await;
        crate::flush().await;
        t
    }

    /// Drops `iot.r` in another process and creates it again, with rows 200 to 200 + `n`.
    async fn recreate(store: &Arc<FaultyStore>, n: i32) -> Table {
        let lake = reopen(store);
        lake.drop_table("iot.r").await.unwrap();
        let t = table_with(&lake, opts(), 200..200 + n).await;
        crate::flush().await;
        t
    }

    /// The `device` of every row, as a new process reads them. The files have no row twice.
    async fn devices(store: &Arc<FaultyStore>) -> Vec<i32> {
        use arrow::array::AsArray;
        use arrow::datatypes::Int32Type;

        let table = reopen(store).table("iot.r").await.unwrap();
        let s = Session::new(reopen(store));
        let rows = s.sql("SELECT device FROM iot.r ORDER BY device").await.unwrap().collect().await.unwrap();
        let devices: Vec<i32> =
            rows.iter().flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec()).collect();
        let in_files: u64 = table.files().await.unwrap().iter().map(|f| f.data_file.record_count()).sum();
        assert_eq!(in_files, devices.len() as u64);
        devices
    }

    fn rows(values: impl Iterator<Item = i32>) -> Vec<i32> {
        values.collect()
    }

    /// The versions whose metadata files are there.
    async fn versions(store: &Arc<FaultyStore>) -> Vec<u64> {
        reopen(store).listed_versions("memory://test/wh/iot/r").await.unwrap().into_keys().collect()
    }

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
        for times in [1, 2, 3] {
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
                    // All but the newest, as 0.7.0 leaves them with the shortest log.
                    let was = other.version();
                    other = append(&other, 102 + i).await.unwrap();
                    lake.storage().delete(&metadata_uri(t.location(), was)).await.unwrap();
                    read.release();
                }
            });
            match appended {
                Ok(t) => assert!(times < 3 && t.version() == 6, "{times} times"),
                Err(e) => assert!(times == 3 && matches!(e, Error::CommitUnknown(_)), "{times} times: {e}"),
            }
            assert_eq!(devices(&store).await, rows((0..5).chain(100..102 + times)), "{times} times");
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
        for snapshots_left in ["33", "1"] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, expiring(3), 0..9).await;
            let mut put = store.hold(Op::Put, "/v11.metadata.json");
            let (appended, files) = tokio::join!(append(&t, 9), async {
                put.arrived().await;
                let keep = |n| [("min-snapshots", Some(n))];
                // Enough that the snapshots version 11 keeps are still there.
                reopen(&store).table("iot.r").await.unwrap().set_properties(&keep("33")).await.unwrap();
                let theirs = thirty_more(&store).await;
                let mut listing = store.hold(Op::List, "iot/r/metadata");
                put.release();
                listing.arrived().await;

                // Compaction finds that the table is further; what expiry wrote can't be told.
                let stray = reopen(&store).load_from(t.name(), 11).await.unwrap();
                assert_eq!((stray.version(), stray.metadata().snapshots().count()), (11, 10));
                let compact = MaintainOptions { expire: false, ..MaintainOptions::default() };
                let compacted = stray.maintain(compact).await.map(|_| ());
                assert!(matches!(compacted, Err(Error::Conflict(_))), "{compacted:?}");
                let only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
                let expired = stray.maintain(only).await.map(|_| ());
                assert!(matches!(expired, Err(Error::CommitUnknown(_))), "{expired:?}");

                expire(&theirs.set_properties(&keep(snapshots_left)).await.unwrap()).await;
                listing.release();
                stray.files().await.unwrap()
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
            assert_eq!(files.len(), 10);
            for file in files.iter() {
                assert!(lake.storage().exists(file.data_file.file_path()).await.unwrap(), "{snapshots_left} left");
            }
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

    /// A table dropped and created again since the writer loaded it is another table: nothing is
    /// written to it, whether it has more versions than the writer knows, as many, or fewer.
    #[tokio::test]
    async fn a_recreated_table_gets_nothing_of_the_old_one() {
        for n in [0, 1, 4, 5, 6, 20] {
            // At once, and with the drop between the look and the put.
            for held in [false, true] {
                let what = format!("{n} rows, held: {held}");
                let (lake, store) = faulty_lake();
                let t = table_with(&lake, opts(), 0..4).await;
                crate::flush().await;
                let (appended, paths) = if held {
                    let mut put = store.hold(Op::Put, "/v6.metadata.json");
                    tokio::join!(append(&t, 4), async {
                        put.arrived().await;
                        recreate(&store, n).await;
                        let paths = store.paths().await;
                        put.release();
                        paths
                    })
                } else {
                    recreate(&store, n).await;
                    let paths = store.paths().await;
                    (append(&t, 4).await, paths)
                };
                assert!(matches!(appended, Err(Error::Conflict(_))), "{what}: {appended:?}");
                // The drop deleted what was uploaded before it.
                assert_eq!(store.paths().await, paths, "{what}");
                assert_eq!(devices(&store).await, rows(200..200 + n), "{what}");
                // The old handle stays refused; the table it refreshes to is the new one.
                assert!(matches!(append(&t, 4).await, Err(Error::Conflict(_))), "{what}");
                let new = t.refresh().await.unwrap();
                assert_eq!(new.version(), u64::try_from(n).unwrap() + 1, "{what}");
                append(&new, 300).await.unwrap();
                assert_eq!(lake.table("iot.r").await.unwrap().version(), new.version() + 1, "{what}");
                assert_eq!(devices(&store).await, rows((200..200 + n).chain(300..301)), "{what}");
            }
        }
    }

    /// Appending to a dropped table leaves nothing where it was.
    #[tokio::test]
    async fn a_dropped_table_stays_dropped() {
        for held in [false, true] {
            let (lake, store) = faulty_lake();
            let t = table_with(&lake, opts(), 0..4).await;
            crate::flush().await;
            let appended = if held {
                let mut put = store.hold(Op::Put, "/v6.metadata.json");
                let drop = async {
                    put.arrived().await;
                    reopen(&store).drop_table("iot.r").await.unwrap();
                    put.release();
                };
                tokio::join!(append(&t, 4), drop).0
            } else {
                reopen(&store).drop_table("iot.r").await.unwrap();
                append(&t, 4).await
            };
            assert!(matches!(appended, Err(Error::NotFound(_))), "held: {held}: {appended:?}");
            let left: Vec<_> = store.paths().await.into_iter().filter(|p| p.contains("iot/r/")).collect();
            assert_eq!(left, Vec::<String>::new(), "held: {held}");
            assert!(matches!(t.refresh().await, Err(Error::NotFound(_))), "held: {held}");
            assert!(matches!(lake.table("iot.r").await, Err(Error::NotFound(_))), "held: {held}");
            assert_eq!(recreate(&store, 1).await.version(), 2);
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
        store.fail(Op::List, "iot/r/metadata");
        let err = t.append(&row, one()).await.unwrap_err();
        assert!(matches!(err, Error::CommitUnknown(_)), "{err}");
        assert_eq!(store.deleted(), Vec::<String>::new());
        store.heal();
        let (_, report) = lake.table("iot.r").await.unwrap().append(&row, one()).await.unwrap();
        assert!(report.commit.duplicate);
        assert_eq!(devices(&store).await, rows(0..2));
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
