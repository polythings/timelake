//! Whether a version this process put is one of the table's, and which one is the table's newest:
//! the requests around [`timelake_format::commit::Check`], which has the rules.

use std::collections::BTreeSet;

use bytes::Bytes;
use timelake_format::commit::{Check, NewVersion, Newest, Outcome, Put, Step, Verdict, VersionId, newest_version};
use timelake_format::layout::metadata_uri;

use super::PutResult;
use crate::error::{Error, Result};
use crate::storage::ETag;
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

/// The error of a writer whose table was dropped and created again.
fn replaced(base: &Table) -> Error {
    Error::Conflict(format!(
        "{}: the table was dropped and created again since version {} was loaded; load it again",
        base.name(),
        base.version()
    ))
}

fn dropped(base: &Table) -> Error {
    Error::NotFound(format!("{}: the table was dropped", base.name()))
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

/// [`look`], before or while a writer prepares the next version. This only saves commits that would
/// fail: a failed request says nothing, and [`confirm`] checks again.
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
    let (landed, refused) = (put == Put::Landed, put == Put::Refused);
    let snapshot = next.current_snapshot().filter(|s| base.metadata().snapshot_by_id(s.snapshot_id()).is_none());
    let new = NewVersion { id: next.id(), snapshot: snapshot.map(|s| (s.snapshot_id(), s.sequence_number())) };
    let mut check = Check::new(base.id(), new, put);
    let outcome = match settle(base, base_tag, &mut check).await {
        Err(_) if refused => return Ok(Confirmed::Lost { newest: None }),
        outcome => outcome.map_err(|e| unknown(e.to_string()))?,
    };
    let verdict = outcome.verdict;
    if landed && matches!(verdict, Verdict::Outdated | Verdict::Replaced | Verdict::Dropped) {
        // Beside the table, or hiding the one created in its place. Left there, it is only safe
        // where newer versions exist.
        let removed = remove_own(next, bytes).await;
        if verdict != Verdict::Outdated {
            removed.map_err(|e| unknown(format!("the table was dropped, and removing this version failed: {e}")))?;
        }
    }
    remove_leftovers(base, &outcome).await;
    match verdict {
        Verdict::Committed => {
            Ok(Confirmed::Committed { newest: outcome.newest.map_or_else(|| next.version(), |newest| newest.version) })
        }
        Verdict::Outdated => Ok(Confirmed::Lost { newest: outcome.newest }),
        Verdict::Replaced => Err(replaced(base)),
        Verdict::Dropped => Err(dropped(base)),
        // Only which version to go on from.
        Verdict::Unknown(_) if refused => Ok(Confirmed::Lost { newest: None }),
        Verdict::Unknown(doubt) => {
            let failure = failure.map_or_default(|e| format!(" ({e})"));
            Err(unknown(format!("can't tell whether the version is one of the table's: {doubt}{failure}")))
        }
    }
}

/// What [`find`] found.
pub(crate) enum Found {
    /// The table's newest version, and the files above it.
    There {
        newest: VersionId,
        outcome: Outcome,
        /// Every version listed.
        listed: BTreeSet<u64>,
    },
    /// The table was dropped, or replaced, as this error says.
    Gone(Error),
}

/// Finds the newest version of the table `base` is a version of, where a file that a writer of a
/// dropped table left hides it from a load. An error if it can't be told.
pub(crate) async fn find(base: &Table) -> Result<Found> {
    let mut check = Check::find(base.id());
    let outcome = settle(base, &own_tag(base), &mut check).await?;
    match (outcome.verdict, outcome.newest.clone()) {
        (Verdict::Outdated, Some(newest)) => Ok(Found::There { newest, outcome, listed: check.into_listed() }),
        (Verdict::Unknown(doubt), _) => {
            let what = "can't tell which version is the table's newest";
            Err(Error::Conflict(format!("{}: {what}: {doubt}", base.name())))
        }
        (Verdict::Dropped, _) => Ok(Found::Gone(dropped(base))),
        _ => Ok(Found::Gone(replaced(base))),
    }
}

/// The version to go on from, if `e`, from building the next version on `base`, only says that the table has
/// gone on: a file that `base` uses expired. The metadata file of `base` can still be there, if its delete
/// hasn't arrived yet, or failed, or with settings that keep metadata files longer than snapshots. A load
/// can then take `base` for the newest version, as the next one is gone. Any other `e` is returned.
pub(super) async fn has_expired(base: &Table, e: Error) -> Result<Option<VersionId>> {
    if !matches!(e, Error::ObjectStore(object_store::Error::NotFound { .. })) {
        return Err(e);
    }
    match find(base).await {
        Ok(Found::There { newest, .. }) if newest.version > base.version() => Ok(Some(newest)),
        Ok(Found::Gone(gone)) => Err(gone),
        _ => Err(e),
    }
}

/// Whether `table`, loaded since `base`, is a version of the same table to go on from. Another writer
/// of a dropped table may have left a file with its `table-uuid`, right after the newest version of
/// the one created in its place. So it has to be `newest`, which a [`Check`] found, or the version
/// before it is the table's too, once this one is loaded.
pub(super) async fn is_next(base: &Table, table: &Table, newest: Option<&VersionId>) -> Result<bool> {
    if !table.same_table(base) {
        return Ok(false);
    }
    let id = table.id();
    if newest == Some(&id) || id == base.id() || id.version == 1 {
        return Ok(true);
    }
    Ok(owns_the_one_before(table).await? == Some(true))
}

/// Whether the version before `table`, now, is a version of the same table. `None` if there is none,
/// or it can't be read.
pub(crate) async fn owns_the_one_before(table: &Table) -> Result<Option<bool>> {
    let uri = metadata_uri(table.location(), table.version().saturating_sub(1));
    Ok(table.lake().storage().read_opt(&uri).await?.and_then(|file| table.owns(&file)))
}

/// Makes sure that `table`, version 1 of a new table whose `bytes` were just put, isn't hidden by an
/// older table of its name: a table can have lost its version hint, and its version 1 to expiry.
pub(crate) async fn confirm_created(table: &Table, bytes: &Bytes) -> Result<()> {
    let unknown = |e: String| Error::CommitUnknown(format!("{} v{}: {e}", table.name(), table.version()));
    let found = async {
        let versions = table.lake().listed_versions(table.location()).await?;
        let newest = match newest_version(&versions.into_keys().collect()) {
            Newest::None | Newest::Version(1) => return Ok(None),
            Newest::Version(newest) => newest,
            Newest::Unclear { sure, .. } if sure > 1 => sure,
            // One without another before it, after version 1: a table's whose older files someone
            // deleted, or one that a dropped table left. Dropping the table again removes it.
            Newest::Unclear { above, .. } => above.first().copied().unwrap_or(1),
        };
        table.lake().storage().read(&metadata_uri(table.location(), newest)).await.map(Some)
    };
    match found.await.map_err(|e| unknown(e.to_string()))?.map(|metadata| table.owns(&metadata)) {
        // Another writer committed to the new table already.
        None | Some(Some(true)) => Ok(()),
        Some(Some(false)) => {
            // Left there, it is far behind the table's newest version, so nobody reads it.
            let _ = remove_own(table, bytes).await;
            Err(Error::AlreadyExists(table.name().to_string()))
        }
        Some(None) => Err(unknown("the newest version of the table can't be read".into())),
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
                let unchanged = versions.get(&base.version()).is_some_and(|tag| tag.matches(base_tag));
                check.listed(versions.into_keys(), unchanged);
            }
            Step::Read(version) => {
                check.read(storage.read_opt(&metadata_uri(base.location(), version)).await?.as_deref());
            }
            Step::Done(outcome) => return Ok(outcome),
        }
    }
}

/// Deletes the metadata file of `table` if it still holds the `bytes` this process put there.
async fn remove_own(table: &Table, bytes: &Bytes) -> Result<()> {
    let (storage, uri) = (table.lake().storage(), metadata_uri(table.location(), table.version()));
    if storage.read_opt(&uri).await?.is_some_and(|found| found == bytes) {
        // Sent again, it could delete what another writer has put there since.
        storage.delete_once(&[uri]).await?;
    }
    Ok(())
}

/// Deletes the metadata files that writers of dropped tables left above the newest version of
/// `base`'s table, as [`Outcome::above`] says. One that can't be read or deleted now stays: the next
/// commit finds it again.
pub(super) async fn remove_leftovers(base: &Table, outcome: &Outcome) {
    let Some(newest) = &outcome.newest else { return };
    let storage = base.lake().storage();
    let read = async |version| storage.read_opt(&metadata_uri(base.location(), version)).await;
    for &version in &outcome.above {
        match read(version).await.map(|file| file.and_then(|file| base.owns(&file))) {
            Ok(Some(false)) => {}
            Ok(None) => continue,
            Ok(Some(true)) | Err(_) => return,
        }
        if !matches!(read(newest.version).await, Ok(Some(file)) if newest.is(&file) == Some(true)) {
            return;
        }
        let _ = storage.delete_once(&[metadata_uri(base.location(), version)]).await;
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::ops::Range;
    use std::sync::Arc;

    use futures::FutureExt;
    use futures::future::LocalBoxFuture;
    use timelake_format::layout::{head_uri, hint_uri, metadata_version};
    use timelake_format::property;

    use super::*;
    use crate::testing::{
        Cut, FaultyStore, Held, Op, T0, answer, batch, faulty_lake, no_maintenance, opts, reopen, reopen_hint_lookup,
        reopen_remote, schema,
    };
    use crate::{AppendOptions, Lake, MaintainOptions, Session, TableOptions};

    /// Metadata files expiry keeps before the newest, with the 20 log entries of a new table.
    const KEPT: u64 = 21;

    fn without_a_head() -> TableOptions {
        let mut o = opts();
        o.properties.insert(property::HEAD_FORMAT.into(), "none".into());
        o
    }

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
        more(store, 30).await
    }

    /// The same, with `n` rows from 100 on.
    async fn more(store: &Arc<FaultyStore>, n: i32) -> Table {
        let mut t = reopen(store).table("iot.r").await.unwrap();
        for i in 100..100 + n {
            t = append(&t, i).await.unwrap();
        }
        let t = expire(&t).await;
        crate::flush().await;
        t
    }

    /// Drops `iot.r` in another process and creates it again, with rows 200 to 200 + `n`.
    async fn recreate(store: &Arc<FaultyStore>, n: i32) -> Table {
        recreate_with(store, opts(), n).await
    }

    async fn recreate_with(store: &Arc<FaultyStore>, o: TableOptions, n: i32) -> Table {
        let lake = reopen(store);
        lake.drop_table("iot.r").await.unwrap();
        let t = table_with(&lake, o, 200..200 + n).await;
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
    /// there, and the one after it, which refuses the put: a lost race, though the newest version says
    /// nothing about either any more. If only the writer's own version is left, the put lands. That can't be
    /// told from a commit that expired, but the next try finds the number taken. If the manifest list of its
    /// version is gone, too, a writer that only opened the table doesn't get that far: that says the same.
    #[tokio::test]
    async fn an_idle_writer_whose_version_expiry_has_not_deleted_yet() {
        let cases = [(true, "off"), (false, "off"), (true, "1h"), (false, "1h")]
            .into_iter()
            .flat_map(|(next, retention)| [(next, retention, false), (next, retention, true)]);
        for (next_is_there, retention, only_opened) in cases {
            let case = format!("the next version is there: {next_is_there}, {retention}, only opened: {only_opened}");
            let (lake, store) = faulty_lake();
            let mut o = expiring(1);
            o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), retention.into());
            let mut t = table_with(&lake, o, 0..1).await;
            crate::flush().await;
            if only_opened {
                t = reopen(&store).table("iot.r").await.unwrap();
            }
            append(&lake.table("iot.r").await.unwrap(), 1).await.unwrap();
            crate::flush().await;
            let left: Vec<_> = (2..=if next_is_there { 3 } else { 2 }).map(|v| metadata_uri(t.location(), v)).collect();
            let files = futures::future::join_all(left.iter().map(|uri| lake.storage().read(uri))).await;
            let newest = thirty_more(&store).await.version();
            for (uri, file) in left.iter().zip(files) {
                lake.storage().write(uri, file.unwrap()).await.unwrap();
            }
            let one = || AppendOptions { batch_id: Some("b".into()), ..no_maintenance() };
            let row = [batch(&[(T0 + 2, 2, 2.0)])];
            let mut appended = t.append(&row, one()).await;
            if !next_is_there && (!only_opened || retention == "1h") {
                assert!(matches!(appended, Err(Error::CommitUnknown(_))), "{case}: {appended:?}");
                assert_eq!(t.caught_up().await.version(), newest);
                appended = t.append(&row, one()).await;
            }
            let (table, _) = appended.unwrap_or_else(|e| panic!("{case}: {e}"));
            assert_eq!(table.version(), newest + 1, "{case}");
            // The version it began with is no worse than before, for other changes neither.
            let again = append(&t, 3).await.unwrap_or_else(|e| panic!("{case}: {e}"));
            assert_eq!(again.version(), newest + 2, "{case}");
            let settings = [("min-snapshots", Some("2"))];
            let mut set = t.set_properties(&settings).await;
            if !next_is_there && only_opened && retention == "off" {
                // The appends noticed that files of the snapshot had expired. This reads none of them.
                assert!(matches!(set, Err(Error::CommitUnknown(_))), "{case}: {set:?}");
                // Made in the same millisecond, the change is the same file again, and as unclear.
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                set = t.set_properties(&settings).await;
            }
            assert_eq!(set.unwrap_or_else(|e| panic!("{case}: {e}")).version(), newest + 3, "{case}");
            assert_eq!(devices(&store).await, rows((0..4).chain(100..130)), "{case}");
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
                // The old handle stays refused, and at its table; the one it refreshes to is the new one.
                assert!(matches!(append(&t, 4).await, Err(Error::Conflict(_))), "{what}");
                let caught_up = t.caught_up().await;
                assert!(caught_up.same_table(&t) && caught_up.version() == t.version(), "{what}");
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

    /// Stops an append of row `i` (a crash, or a caller that gave up) once `until` is done.
    fn stopped_append<'a>(table: &'a Table, i: i32, until: impl Future<Output = ()> + 'a) -> LocalBoxFuture<'a, ()> {
        let stopped = async move {
            tokio::select! {
                appended = append(table, i) => panic!("{appended:?}"),
                () = until => {}
            }
        };
        stopped.boxed_local()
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

    /// A version of a dropped table lands on top of the new one's while another writer's commit
    /// stands before its check. That commit is the new table's, and versions are built on it.
    #[tokio::test]
    async fn a_version_of_a_dropped_table_does_not_undo_a_commit() {
        let (lake, store) = faulty_lake();
        let old = table_with(&lake, opts(), 0..5).await;
        assert_eq!(old.version(), 6);
        let mut old_put = store.hold(Op::Put, "/v7.metadata.json");
        let (old_append, ()) = tokio::join!(append(&old, 5), async {
            old_put.arrived().await;
            let new = recreate(&store, 3).await;
            assert_eq!(new.version(), 4);
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            let (first, old_listing) = tokio::join!(append(&new, 300), async {
                listing.arrived().await;
                let second = append(&reopen(&store).table("iot.r").await.unwrap(), 301).await.unwrap();
                assert_eq!(second.version(), 6);
                let mut old_listing = store.hold(Op::List, "iot/r/metadata");
                old_put.release();
                old_listing.arrived().await;
                assert_eq!(versions(&store).await, [1, 2, 3, 4, 5, 6, 7]);
                listing.release();
                old_listing
            });
            assert_eq!(first.unwrap().version(), 5);
            old_listing.release();
        });
        assert!(matches!(old_append, Err(Error::Conflict(_))), "{old_append:?}");
        assert_eq!(devices(&store).await, rows((200..203).chain(300..302)));
        assert_eq!(versions(&store).await, [1, 2, 3, 4, 5, 6]);
    }

    /// A writer of a dropped table stops between putting a version and checking it, so the file
    /// stays, above the versions of the new table. The new table is the one that is read, and its
    /// next commit removes the file.
    #[tokio::test]
    async fn a_version_a_dropped_table_left_does_not_hide_the_new_one() {
        for n in [0, 1, 3, 4, 5] {
            let (lake, store) = faulty_lake();
            let old = table_with(&lake, opts(), 0..5).await;
            crate::flush().await;
            let (mut put, mut new) = (store.hold(Op::Put, "/v7.metadata.json"), None);
            stopped_append(&old, 5, async {
                put.arrived().await;
                new = Some(recreate(&store, n).await);
                let mut listing = store.hold(Op::List, "iot/r/metadata");
                put.release();
                listing.arrived().await;
            })
            .await;
            let mut new = new.unwrap();
            assert!(versions(&store).await.contains(&7), "{n} rows");
            assert_eq!(devices(&store).await, rows(200..200 + n), "{n} rows");
            // The hint of a Timelake that doesn't check its commits.
            lake.storage().write(&hint_uri(new.location()), Bytes::from("7")).await.unwrap();
            for reopen in [reopen, reopen_hint_lookup] {
                new = reopen(&store).table("iot.r").await.unwrap();
                assert_eq!(new.version(), u64::try_from(n).unwrap() + 1, "{n} rows");
            }
            for i in 300..310 {
                new = append(&new, i).await.unwrap();
            }
            assert_eq!(devices(&store).await, rows((200..200 + n).chain(300..310)), "{n} rows");
            assert_eq!(versions(&store).await, (1..=new.version()).collect::<Vec<_>>(), "{n} rows");
        }
    }

    /// A new table of `n` rows, and above it the version 7 of a writer of the table dropped before,
    /// which stopped before its check.
    async fn table_below_a_leftover(n: i32) -> (Arc<FaultyStore>, Table) {
        let (store, _, new) = tables_below_a_leftover(opts(), n).await;
        (store, new)
    }

    /// The same, with version 6 of the dropped table, as another of its writers holds it. `o`: the
    /// options of both tables.
    async fn tables_below_a_leftover(o: TableOptions, n: i32) -> (Arc<FaultyStore>, Table, Table) {
        let (lake, store) = faulty_lake();
        let old = table_with(&lake, o.clone(), 0..5).await;
        crate::flush().await;
        let held = reopen(&store).table("iot.r").await.unwrap();
        // The writer looked at its version before the drop, and uploads after it.
        let (mut put, mut new) = (store.hold(Op::Put, "/metadata/snap-"), None);
        stopped_append(&old, 5, async {
            put.arrived().await;
            new = Some(recreate_with(&store, o, n).await);
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            put.release();
            listing.arrived().await;
        })
        .await;
        (store, held, new.unwrap())
    }

    /// Two writers of a dropped table: one leaves a version right after the new table's newest. The
    /// other finds its own version gone, and must not go on from that one.
    #[tokio::test]
    async fn a_writer_does_not_go_on_from_a_leftover() {
        for o in [opts(), without_a_head()] {
            let (store, old, new) = tables_below_a_leftover(o, 5).await;
            assert_eq!((old.version(), new.version()), (6, 6));
            let appended = append(&old, 6).await;
            assert!(matches!(appended, Err(Error::Conflict(_))), "{appended:?}");
            // Nor does a process that loads the table for each append.
            let loaded = old.lake().table("iot.r").await.unwrap();
            assert_eq!((loaded.version(), loaded.metadata().uuid()), (6, new.metadata().uuid()));
            append(&loaded, 300).await.unwrap();
            assert_eq!(devices(&store).await, rows((200..205).chain(300..301)));
        }
    }

    /// The writer that puts that version is only slow: it takes its version back, as nobody built
    /// on it.
    #[tokio::test]
    async fn a_version_on_its_way_out_is_not_built_on() {
        for o in [opts(), without_a_head()] {
            let (lake, store) = faulty_lake();
            let slow = table_with(&lake, o.clone(), 0..5).await;
            crate::flush().await;
            let other = reopen(&store).table("iot.r").await.unwrap();
            let mut put = store.hold(Op::Put, "/metadata/snap-");
            let (appended, ()) = tokio::join!(append(&slow, 5), async {
                put.arrived().await;
                recreate_with(&store, o, 5).await;
                let mut listing = store.hold(Op::List, "iot/r/metadata");
                put.release();
                listing.arrived().await;
                let appended = append(&other, 6).await;
                assert!(matches!(appended, Err(Error::Conflict(_))), "{appended:?}");
                listing.release();
            });
            assert!(matches!(appended, Err(Error::Conflict(_))), "{appended:?}");
            assert_eq!(versions(&store).await, (1..=6).collect::<Vec<_>>());
            assert_eq!(devices(&store).await, rows(200..205));
        }
    }

    /// A new process of the new table (a cron job, the CLI) finds it below a leftover right after
    /// its newest version: its head says which table that is.
    #[tokio::test]
    async fn a_new_process_does_not_go_on_from_a_leftover() {
        for reopen in [reopen, reopen_hint_lookup] {
            let (store, new) = table_below_a_leftover(5).await;
            let loaded = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!((loaded.version(), loaded.metadata().uuid()), (6, new.metadata().uuid()));
            assert_eq!(devices(&store).await, rows(200..205));
            append(&loaded, 300).await.unwrap();
            assert_eq!(versions(&store).await, (1..=7).collect::<Vec<_>>());
            assert_eq!(devices(&store).await, rows((200..205).chain(300..301)));
        }
    }

    /// A process that knows a version of the table that has expired finds its newest version below a
    /// leftover, too. If it can't tell, that is an error, and not another table.
    #[tokio::test]
    async fn an_expired_version_is_not_replaced_by_a_leftover() {
        for readable in [true, false] {
            let (lake, store) = faulty_lake();
            let dropped = table_with(&lake, opts(), 0..1).await;
            let leftover = lake.storage().read(&metadata_uri(dropped.location(), 2)).await.unwrap();
            lake.drop_table("iot.r").await.unwrap();
            let mut o = expiring(1);
            o.properties.insert(property::HEAD_FORMAT.into(), "none".into());
            let known = table_with(&lake, o, 0..3).await;
            let newest = thirty_more(&store).await;
            let uri = |version| metadata_uri(known.location(), version);
            lake.storage().write(&uri(newest.version() + 1), leftover).await.unwrap();
            if readable {
                let loaded = lake.table("iot.r").await.unwrap();
                assert_eq!((loaded.version(), loaded.metadata().uuid()), (newest.version(), known.metadata().uuid()));
            } else {
                lake.storage().write(&uri(newest.version()), Bytes::from("{}")).await.unwrap();
                let loaded = lake.table("iot.r").await;
                assert!(loaded.is_err(), "{loaded:?}");
            }
        }
    }

    /// A table dropped and created again has another newest version, however many it has.
    #[tokio::test]
    async fn a_known_table_that_was_replaced_by_one_with_many_versions() {
        let (lake, store) = faulty_lake();
        let known = table_with(&lake, opts(), 0..2).await;
        let new = recreate(&store, 130).await;
        assert!(matches!(append(&known, 2).await, Err(Error::Conflict(_))));
        for loaded in [known.refresh().await.unwrap(), lake.table("iot.r").await.unwrap()] {
            assert_eq!((loaded.version(), loaded.metadata().uuid()), (131, new.metadata().uuid()));
        }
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

    /// Before a writer deletes a leftover, the version it confirmed has to be there still, and not
    /// another one of the same table and number.
    #[tokio::test]
    async fn a_leftover_stays_if_the_table_is_another_one_by_now() {
        let (store, t) = table_below_a_leftover(3).await;
        let (storage, uri) = (t.lake().storage(), |version| metadata_uri(t.location(), version));
        let mut live = store.hold(Op::Get, "/v5.metadata.json");
        let (appended, ()) = tokio::join!(append(&t, 300), async {
            live.arrived().await;
            let other = storage.read(&uri(4)).await.unwrap();
            storage.write(&uri(5), other).await.unwrap();
            live.release();
        });
        assert_eq!(appended.unwrap().version(), 5, "confirmed before that");
        assert!(versions(&store).await.contains(&7));
    }

    /// The table is dropped and created again after a commit is confirmed, and before its writer
    /// reads the file above it. That number is a version of the newest table by then.
    #[tokio::test]
    async fn a_file_above_the_table_may_be_a_newer_table_s() {
        let (store, t) = table_below_a_leftover(3).await;
        let mut read = store.hold(Op::Get, "/v7.metadata.json");
        let (appended, ()) = tokio::join!(append(&t, 300), async {
            read.arrived().await;
            let newest = recreate(&store, 8).await;
            assert_eq!(newest.version(), 9);
            read.release();
        });
        assert_eq!(appended.unwrap().version(), 5, "confirmed before the drop");
        assert_eq!(versions(&store).await, (1..=9).collect::<Vec<_>>());
        assert_eq!(devices(&store).await, rows(200..208));
        assert!(matches!(append(&t, 301).await, Err(Error::Conflict(_))));
    }

    /// Timelake 0.7.0 didn't check, so its writers can leave several versions in a row. They are
    /// removed from the last to the first: whenever a writer stops, those left are in a row still.
    #[tokio::test]
    async fn several_leftovers_go_from_the_last_to_the_first() {
        let (store, t) = table_below_a_leftover(3).await;
        let uri = |version| metadata_uri(t.location(), version);
        let left = t.lake().storage().read(&uri(7)).await.unwrap();
        for version in [8, 9] {
            t.lake().storage().write(&uri(version), left.clone()).await.unwrap();
        }
        // The writer reads its own version before each deletion, and stops before the second.
        let mut own = store.hold(Op::Get, "/v5.metadata.json");
        stopped_append(&t, 300, async {
            own.arrived().await;
            assert_eq!(versions(&store).await, (1..=5).chain(7..=9).collect::<Vec<_>>());
            let mut again = store.hold(Op::Get, "/v5.metadata.json");
            own.release();
            again.arrived().await;
        })
        .await;
        assert_eq!(versions(&store).await, (1..=5).chain(7..=8).collect::<Vec<_>>());
        store.heal();
        let t = append(&t, 301).await.unwrap();
        assert_eq!(versions(&store).await, (1..=6).collect::<Vec<_>>());
        assert_eq!(t.version(), 6);
        assert_eq!(devices(&store).await, rows((200..203).chain(300..302)));
    }

    /// The writer of a dropped table goes on after the new table removed its version, and has one of
    /// its own under that number.
    #[tokio::test]
    async fn a_writer_whose_version_was_removed_leaves_the_new_table_alone() {
        let (lake, store) = faulty_lake();
        let old = table_with(&lake, opts(), 0..5).await;
        let mut put = store.hold(Op::Put, "/v7.metadata.json");
        let (appended, ()) = tokio::join!(append(&old, 5), async {
            put.arrived().await;
            let mut new = recreate(&store, 3).await;
            let mut listing = store.hold(Op::List, "iot/r/metadata");
            put.release();
            listing.arrived().await;
            for i in 300..304 {
                new = append(&new, i).await.unwrap();
            }
            assert_eq!(new.version(), 8);
            listing.release();
        });
        assert!(matches!(appended, Err(Error::Conflict(_))), "{appended:?}");
        assert_eq!(versions(&store).await, (1..=8).collect::<Vec<_>>());
        assert_eq!(devices(&store).await, rows((200..203).chain(300..304)));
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

    /// A process that loads the table by name each time finds its newest version below a leftover
    /// right after it, too.
    #[tokio::test]
    async fn a_known_table_is_not_taken_for_the_leftover_above_it() {
        let (store, new) = table_below_a_leftover(5).await;
        assert_eq!(new.version(), 6);
        for loaded in [new.lake().table("iot.r").await.unwrap(), new.refresh().await.unwrap()] {
            assert_eq!((loaded.version(), loaded.metadata().uuid()), (6, new.metadata().uuid()));
        }
        assert!(versions(&store).await.contains(&7), "loading deletes nothing");
        append(&new.refresh().await.unwrap(), 300).await.unwrap();
        assert_eq!(devices(&store).await, rows((200..205).chain(300..301)));
    }

    /// A load that finds a leftover first, and then fails, or takes its time: the next one, or
    /// another one meanwhile, must not get the leftover.
    #[tokio::test]
    async fn a_leftover_found_by_a_load_is_not_kept() {
        for (known, fails) in [(true, true), (true, false), (false, true), (false, false)] {
            let case = format!("known: {known}, fails: {fails}");
            let (store, new) = table_below_a_leftover(5).await;
            crate::flush().await;
            let lake = if known { new.lake().clone() } else { reopen(&store) };
            let mut read = store.hold(Op::Get, "/v7.metadata.json");
            let (first, ()) = tokio::join!(lake.table("iot.r"), async {
                read.arrived().await;
                if known {
                    // That was the look for a newer version than the known one.
                    let next = store.hold(Op::Get, "/v7.metadata.json");
                    std::mem::replace(&mut read, next).release();
                    read.arrived().await;
                }
                if fails {
                    store.fail(Op::List, "iot/r/metadata");
                    read.release();
                    return;
                }
                let mut listing = store.hold(Op::List, "iot/r/metadata");
                read.release();
                listing.arrived().await;
                let second = lake.table("iot.r").await.unwrap();
                assert_eq!(second.id(), new.id(), "{case}");
                let count = answer(&Session::new(lake.clone()), "SELECT count(*) FROM iot.r").await.unwrap();
                assert!(count.contains("| 5 "), "{case}: {count}");
                listing.release();
            });
            assert_eq!(first.is_err(), fails, "{case}");
            store.heal();
            let found = lake.table("iot.r").await.unwrap();
            assert_eq!(found.id(), new.id(), "{case}");
            append(&found, 300).await.unwrap();
            assert_eq!(devices(&store).await, rows((200..205).chain(300..301)), "{case}");
        }
    }

    /// A process with Timelake 0.7.0 doesn't notice that its table was dropped and created again. Its
    /// versions, here 5 to 7, end up right above the new table's, or below them, under numbers that
    /// expiry has freed, and with each it writes the hint and the head. Two such processes can leave
    /// some below and some above, here 40 to 42. Whichever table a process opens then, its append
    /// deletes no version of the new one, and that one goes on.
    #[tokio::test]
    async fn versions_of_a_dropped_table_beside_those_of_the_new_one() {
        for (below, above) in [(false, true), (true, false), (true, true)] {
            for pointers in [false, true] {
                Box::pin(beside(below, above, pointers)).await;
            }
        }
    }

    async fn beside(below: bool, above: bool, pointers: bool) {
        let left = |v: u64| (5..=7).contains(&v) || below && above && (40..=42).contains(&v);
        let case = format!("below: {below}, above: {above}, with its hint and head: {pointers}");
        let (lake, store) = faulty_lake();
        let old = table_with(&lake, opts(), 0..if below && above { 41 } else { 6 }).await;
        crate::flush().await;
        let storage = lake.storage();
        let mut files = vec![];
        for file in storage.list(old.location()).await.unwrap() {
            files.push((file.uri.clone(), storage.read(&file.uri).await.unwrap()));
        }
        let mut new = recreate_with(&store, expiring(1), if below { 27 } else { 3 }).await;
        if below {
            new = expire(&new).await;
            crate::flush().await;
        }
        let own = versions(&store).await;
        assert_eq!(own, if below { 8..=29 } else { 1..=4 }.collect::<Vec<_>>(), "{case}");
        for (uri, file) in files {
            let pointer = [hint_uri(old.location()), head_uri(old.location())].contains(&uri);
            if metadata_version(&uri).map_or(pointers || !pointer, left) {
                storage.write(&uri, file).await.unwrap();
            }
        }

        let found = reopen(&store).table("iot.r").await.unwrap();
        // Several versions right above the new table's look like the table that is there (#51).
        let misled = above;
        assert_eq!(found.same_table(&new), !misled, "{case}");
        let _ = append(&found, 300).await;
        crate::flush().await;
        let there = versions(&store).await;
        assert!(own.iter().all(|version| there.contains(version)), "{case}: {there:?}");

        let t = append(&new, 301).await.unwrap();
        assert!(t.same_table(&new), "{case}");
        crate::flush().await;
        let appended = 200 + if below { 27 } else { 3 };
        let ours = (200..appended).chain((!misled).then_some(300)).chain([301]);
        assert_eq!(devices(&store).await, rows(ours), "{case}");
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

        // As many versions as before: only the file's content is another one.
        let held = lake.table("iot.r").await.unwrap();
        let new = recreate(&store, i32::try_from(held.version()).unwrap() - 1).await;
        assert_eq!(new.version(), held.version());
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

    /// The writer's own file, and one that a dropped table left: a second DELETE could arrive when another
    /// writer has put a version there.
    #[tokio::test(start_paused = true)]
    async fn deletes_after_a_check_are_sent_once() {
        use crate::commit::put::tests::storage_on;
        use crate::requests::tests::{FakeServer, respond};

        let (lake, store) = faulty_lake();
        let ours = table_with(&lake, opts(), 0..1).await;
        let bytes = lake.storage().read(&metadata_uri(ours.location(), 2)).await.unwrap();
        recreate(&store, 2).await;
        let theirs = lake.storage().read(&metadata_uri(ours.location(), 3)).await.unwrap();
        let text = |bytes: &Bytes| -> &'static str { String::from_utf8(bytes.to_vec()).unwrap().leak() };
        let (v2, v3) = (text(&bytes), text(&theirs));
        let server = FakeServer::new(move |r| match (r.method().as_str(), r.uri().path()) {
            ("GET", path) if path.ends_with("/v2.metadata.json") => respond(200, v2),
            ("GET", path) if path.ends_with("/v3.metadata.json") => respond(200, v3),
            _ => respond(503, "SlowDown"),
        });
        let lake = Lake::with_storage(storage_on(server.clone()), "s3://lake");
        let ours = Table::new(lake, ours.name().clone(), "s3://lake/iot/r".into(), 2, ours.metadata().clone()).unwrap();
        let deletes = || server.seen().iter().filter(|r| !r.starts_with("GET")).count();
        assert!(remove_own(&ours, &bytes).await.is_err());
        assert_eq!(deletes(), 1, "{:?}", server.seen());
        let outcome = Outcome { verdict: Verdict::Committed, newest: Some(ours.id()), above: vec![3] };
        remove_leftovers(&ours, &outcome).await;
        assert_eq!(deletes(), 2, "{:?}", server.seen());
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
