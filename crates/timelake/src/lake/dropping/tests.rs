use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use timelake_format::commit::Dropped;
use timelake_format::layout::{head_uri, hint_uri, metadata_uri, metadata_version};
use timelake_format::property;

use crate::error::Error;
use crate::testing::commits::{
    append, devices, drop_without_a_marker, expire, expiring, make_lists_due, more, recreate, recreate_with, rows,
    stopped_append, table_with, versions,
};
use crate::testing::{Cut, FaultyStore, Held, Op, faulty_lake, opts, reopen, reopen_hint_lookup, schema, waits};
use crate::{MaintainOptions, Table, TableOptions};

mod staged;

const LOCATION: &str = "memory://test/wh/iot/r";

/// The marker at version `version`, if the file there is one.
async fn marker(store: &Arc<FaultyStore>, version: u64) -> Option<Dropped> {
    let file = reopen(store).storage().read_opt(&metadata_uri(LOCATION, version)).await.unwrap();
    file.and_then(|file| Dropped::read(&file))
}

/// The files at the table's location.
async fn files(store: &Arc<FaultyStore>) -> Vec<String> {
    store.paths().await.into_iter().filter_map(|path| path.strip_prefix("wh/iot/r/").map(str::to_string)).collect()
}

/// The version hint.
async fn hint(store: &Arc<FaultyStore>) -> u64 {
    super::super::parse_hint(&reopen(store).storage().read(&hint_uri(LOCATION)).await.unwrap()).unwrap()
}

fn uuid(table: &Table) -> String {
    table.metadata().uuid().to_string()
}

/// Whether new processes find no table `iot.r`, however they look for it.
async fn nothing_there(store: &Arc<FaultyStore>) {
    for reopen in [reopen, reopen_hint_lookup] {
        let lake = reopen(store);
        let loaded = lake.table("iot.r").await;
        assert!(matches!(loaded, Err(Error::NotFound(_))), "{loaded:?}");
        assert_eq!(lake.tables("iot").await.unwrap(), Vec::<crate::TableName>::new());
    }
}

/// Whether new processes find `table`, however they look for it.
async fn there(store: &Arc<FaultyStore>, table: &Table, case: &str) {
    for reopen in [reopen, reopen_hint_lookup] {
        let lake = reopen(store);
        let loaded = lake.table("iot.r").await.unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_eq!(loaded.id(), table.id(), "{case}");
        assert_eq!(lake.tables("iot").await.unwrap().len(), 1, "{case}");
    }
}

#[tokio::test]
async fn a_dropped_table_leaves_a_marker_and_the_next_one_goes_on_from_there() {
    let (lake, store) = faulty_lake();
    let first = table_with(&lake, opts(), 0..4).await;
    assert_eq!(first.version(), 5);
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, ["metadata/v6.metadata.json", "metadata/version-hint.text"]);
    assert_eq!(marker(&store, 6).await.unwrap().table_uuid, Some(uuid(&first)));
    assert_eq!(hint(&store).await, 6);
    nothing_there(&store).await;
    // Again: there is nothing left to do.
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await.len(), 2);

    let second = table_with(&lake, opts(), 200..203).await;
    assert_eq!(second.version(), 10);
    crate::flush().await;
    assert_eq!(versions(&store).await, (6..=10).collect::<Vec<_>>());
    there(&store, &second, "after the first drop").await;
    assert_eq!(devices(&store).await, rows(200..203));
    let created = lake.create_table("iot.r", &schema(), opts()).await;
    assert!(matches!(created, Err(Error::AlreadyExists(_))), "{created:?}");

    // Only the newest marker stays.
    reopen(&store).drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, ["metadata/v11.metadata.json", "metadata/version-hint.text"]);
    assert_eq!(marker(&store, 11).await.unwrap().table_uuid, Some(uuid(&second)));
    nothing_there(&store).await;
}

/// Dropping what isn't there does nothing, and leaves nothing.
#[tokio::test]
async fn there_may_be_nothing_to_drop() {
    let (lake, store) = faulty_lake();
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, Vec::<String>::new());
    // What a drop by Timelake 0.7.0 left that was cut short, or an append that crashed right after it.
    let left = put_files(&store, &["metadata/timelake-head", LEFT]).await;
    assert_eq!(files(&store).await, left);
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, Vec::<String>::new());
    // It isn't in the way of a table either.
    put_files(&store, &["metadata/timelake-head", LEFT]).await;
    let t = table_with(&lake, opts(), 0..2).await;
    there(&store, &t, "beside what was left").await;
}

/// The files at the table's location with what is in them, but for the two whose names every table has: the hint and the
/// head.
async fn contents(store: &Arc<FaultyStore>) -> BTreeMap<String, Bytes> {
    let lake = reopen(store);
    let mut found = BTreeMap::new();
    for name in files(store).await {
        let uri = format!("{LOCATION}/{name}");
        if uri != hint_uri(LOCATION) && uri != head_uri(LOCATION) {
            found.insert(name, lake.storage().read(&uri).await.unwrap());
        }
    }
    found
}

/// How many of `files` are lists of files that wait to be deleted.
fn lists_in(files: &BTreeMap<String, Bytes>) -> usize {
    files.keys().filter(|name| name.contains("timelake-expired-")).count()
}

/// Whether every file of `kept` is there as it was.
async fn all_there(store: &Arc<FaultyStore>, kept: &BTreeMap<String, Bytes>, case: &str) {
    let now = contents(store).await;
    for (name, file) in kept {
        assert!(now.get(name) == Some(file), "{case}: {name} is gone, or another one");
    }
}

/// What a drop with files says of those that were to be deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Says {
    Gone,
    StillThere,
    MayBeThere,
}

/// What a drop with files says that another process stood beside, which had dropped the table, too, or created `new`.
/// It has to be so of the files that were there `before`: "gone" only if none of them is left. And the new table is
/// there with its `n` rows from 200 on, unless the drop looked only when it was there already, and dropped that.
async fn says(
    store: &Arc<FaultyStore>,
    dropped: &Result<bool, Error>,
    before: &BTreeMap<String, Bytes>,
    (new, n): (&Table, i32),
    case: &str,
) -> Says {
    let now = contents(store).await;
    let left: Vec<_> = before.keys().filter(|name| now.contains_key(*name)).collect();
    let says = match dropped {
        Ok(_) => Says::Gone,
        Err(Error::Conflict(e)) if e.contains("its files are still there") => Says::StillThere,
        Err(Error::Conflict(e)) if e.contains("its files may still be there") => Says::MayBeThere,
        Err(e) => panic!("{case}: {e}"),
    };
    assert!(says != Says::Gone || left.is_empty(), "{case}: {dropped:?}, but there are {left:?}");
    assert!(says != Says::StillThere || !left.is_empty(), "{case}: {dropped:?}, but there are none");
    if marker(store, new.version() + 1).await.is_some() {
        assert_eq!((says, files(store).await.len()), (Says::Gone, 2), "{case}");
    } else {
        there(store, new, case).await;
        assert_eq!(devices(store).await, rows(200..200 + n), "{case}");
    }
    says
}

/// Creates the next table and appends two rows; `None` if the old one is there still.
async fn next_table(store: &Arc<FaultyStore>) -> Option<Table> {
    let mut new = match reopen(store).create_table("iot.r", &schema(), opts()).await {
        Ok(new) => new,
        Err(Error::AlreadyExists(_)) => return None,
        Err(e) => panic!("{e}"),
    };
    for i in 200..202 {
        new = append(&new, i).await.unwrap();
    }
    crate::flush().await;
    Some(new)
}

/// A drop that keeps the files adds its marker and changes the hint, and nothing else. Only a drop that deletes files
/// deletes them.
#[tokio::test]
async fn a_table_dropped_without_its_files() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, opts(), 0..4).await;
    crate::flush().await;
    let kept = contents(&store).await;
    lake.drop_table_keeping_files("iot.r").await.unwrap();
    all_there(&store, &kept, "after the drop").await;
    assert_eq!((contents(&store).await.len(), hint(&store).await), (kept.len() + 1, 6));
    let expected = Dropped::new(Some(uuid(&t)), marker(&store, 6).await.unwrap().at_ms).keeping_files();
    assert_eq!(marker(&store, 6).await, Some(expected));
    nothing_there(&store).await;
    // Neither a writer that has the table open brings it back, nor does another drop find one.
    assert!(matches!(append(&t, 4).await, Err(Error::NotFound(_))));
    let again = lake.drop_table_keeping_files("iot.r").await;
    assert!(matches!(again, Err(Error::NotFound(_))), "{again:?}");
    all_there(&store, &kept, "after another drop").await;
    assert_eq!(contents(&store).await.len(), kept.len() + 1);

    // Its marker says that the files are gone.
    assert!(lake.drop_table("iot.r").await.unwrap());
    assert_eq!(files(&store).await, ["metadata/v7.metadata.json", "metadata/version-hint.text"]);
    assert_eq!((marker(&store, 7).await.unwrap().files_kept, hint(&store).await), (false, 7));
    assert_eq!(marker(&store, 7).await.unwrap().table_uuid, Some(uuid(&t)));
    assert!(!lake.drop_table("iot.r").await.unwrap(), "there is nothing left");
    nothing_there(&store).await;
    let nothing = reopen(&store).drop_table_keeping_files("iot.s").await;
    assert!(matches!(nothing, Err(Error::NotFound(_))), "{nothing:?}");
}

/// The next tables under the name have nothing to do with the files kept of the ones before: they don't read them, and
/// all that maintenance does (expiry, the lists of files that wait to be deleted, compaction, retention) leaves them.
#[tokio::test]
async fn the_next_table_leaves_kept_files_alone() {
    let (_, store) = faulty_lake();
    // Its files wait to be deleted, on lists whose time has come.
    let mut o = expiring(1);
    let table = table_with(&reopen(&store), o.clone(), 0..6).await;
    let table = table.maintain(MaintainOptions::default()).await.unwrap().0;
    crate::flush().await;
    make_lists_due(&reopen(&store), LOCATION).await;
    let mut kept = contents(&store).await;
    let lists = lists_in(&kept);
    assert!(lists > 0, "{:?}", kept.keys());
    reopen(&store).drop_table_keeping_files("iot.r").await.unwrap();

    o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "0s".into());
    o.properties.insert(property::METADATA_PREVIOUS_VERSIONS_MAX.into(), "2".into());
    o.retention = Some(Duration::from_hours(24 * 36_500));
    let mut last = table;
    for (n, first) in [200, 400].into_iter().enumerate() {
        let mut next = table_with(&reopen(&store), o.clone(), first..first + 3).await;
        assert!(!next.same_table(&last));
        for i in first + 3..first + 9 {
            next = append(&next, i).await.unwrap();
            next = next.maintain(MaintainOptions::default()).await.unwrap().0;
        }
        crate::flush().await;
        all_there(&store, &kept, "after maintenance").await;
        there(&store, &next, "beside kept files").await;
        assert_eq!(devices(&store).await, rows(first..first + 9));
        // Its own old versions are deleted all the same.
        let own: Vec<u64> = versions(&store).await.into_iter().filter(|&v| v > last.version() + 1).collect();
        assert!(own.len() < 8 && own.last() == Some(&next.version()), "{own:?}");
        assert_eq!(lists_in(&contents(&store).await), lists, "round {n}: only the first table's lists wait");

        kept = contents(&store).await;
        reopen(&store).drop_table_keeping_files("iot.r").await.unwrap();
        last = next;
    }
    all_there(&store, &kept, "after the last drop").await;
    // A drop that deletes files deletes those of all of them.
    assert!(reopen(&store).drop_table("iot.r").await.unwrap());
    assert_eq!(files(&store).await.len(), 2);
}

/// What the lists cost that a dropped table left with its files: maintenance of the next table that has nothing else to
/// do reads each, to see whose it is.
#[tokio::test]
async fn requests_for_kept_lists_of_files() {
    let mut requests = vec![];
    for kept in [false, true] {
        let (_, store) = faulty_lake();
        let mut old = table_with(&reopen(&store), expiring(1), 0..6).await;
        for i in 6..9 {
            old = append(&old, i).await.unwrap().maintain(MaintainOptions::default()).await.unwrap().0;
        }
        crate::flush().await;
        make_lists_due(&reopen(&store), LOCATION).await;
        let lists = lists_in(&contents(&store).await);
        if kept {
            reopen(&store).drop_table_keeping_files("iot.r").await.unwrap();
        } else {
            reopen(&store).drop_table("iot.r").await.unwrap();
        }
        let mut o = expiring(1);
        o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "0s".into());
        let next = table_with(&reopen(&store), o, 200..201).await;
        next.maintain(MaintainOptions::default()).await.unwrap();
        crate::flush().await;
        let idle = reopen(&store).table("iot.r").await.unwrap();
        store.cut(None);
        idle.maintain(MaintainOptions::default()).await.unwrap();
        crate::flush().await;
        requests.push((lists, store.requests()));
    }
    let [(_, without), (lists, with)] = requests[..] else { unreachable!() };
    // Three more to find out what the table uses, as beside its own lists.
    assert_eq!((lists, without, with), (3, 5, 5 + 3 + 3));
}

/// A table dropped without its files can be taken back: with its last metadata as the version after the marker, it is
/// there as before, and a writer that had it open goes on. It doesn't need its head: a drop of an older table of the name
/// that was still deleting files can have deleted that.
#[tokio::test]
async fn kept_files_are_enough_to_take_the_table_back() {
    for deleted in [false, true] {
        let (lake, store) = faulty_lake();
        let t = table_with(&lake, opts(), 0..4).await;
        crate::flush().await;
        reopen(&store).drop_table_keeping_files("iot.r").await.unwrap();
        let storage = reopen(&store).storage().clone();
        let head = head_uri(LOCATION);
        assert!(storage.read_opt(&head).await.unwrap().is_some());
        if deleted {
            storage.delete(&head).await.unwrap();
        }
        let last = storage.read(&metadata_uri(LOCATION, 5)).await.unwrap();
        assert!(storage.write_if_absent(&metadata_uri(LOCATION, 7), last).await.unwrap());
        assert_eq!(devices(&store).await, rows(0..4), "{deleted}");
        assert_eq!(append(&t, 4).await.unwrap().version(), 8, "{deleted}");
        assert_eq!(devices(&store).await, rows(0..5), "{deleted}");
        crate::flush().await;
        assert!(storage.read_opt(&head).await.unwrap().is_some(), "{deleted}");
        assert_eq!(devices(&store).await, rows(0..5), "{deleted}");
    }
}

/// The tables that were dropped without their files, in the last version that each had, until a drop deletes the files. A
/// table that is there isn't one of them, nor is a place that is only reserved.
#[tokio::test]
async fn which_tables_are_kept() {
    let (lake, store) = faulty_lake();
    let kept = async || -> Vec<(String, Option<i64>)> {
        let kept = reopen(&store).kept_tables(&"iot.r".try_into().unwrap()).await.unwrap();
        kept.into_iter().map(|m| (m.uuid().to_string(), m.current_snapshot_id())).collect()
    };
    let last = |table: &Table| (uuid(table), table.metadata().current_snapshot_id());
    assert_eq!(kept().await, []);
    let first = table_with(&lake, opts(), 0..4).await;
    assert_eq!(kept().await, []);
    lake.drop_table_keeping_files("iot.r").await.unwrap();
    assert_eq!(kept().await, [last(&first)]);
    lake.reserve_table(&"iot.r".try_into().unwrap(), uuid::Uuid::new_v4()).await.unwrap();
    assert_eq!(kept().await, [last(&first)]);
    let second = table_with(&lake, opts(), 10..12).await;
    assert_eq!(kept().await, [last(&first)]);
    lake.drop_table_keeping_files("iot.r").await.unwrap();
    assert_eq!(kept().await, [last(&first), last(&second)]);
    let third = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    lake.drop_table_keeping_files("iot.r").await.unwrap();
    assert_eq!(kept().await, [last(&first), last(&second), last(&third)]);

    // Somebody has deleted what a table can't be without: it isn't passed over.
    let without = store.fork();
    let uri = metadata_uri(LOCATION, second.version());
    reopen(&without).storage().delete(&uri).await.unwrap();
    for version in (first.version() + 3)..second.version() {
        reopen(&without).storage().delete(&metadata_uri(LOCATION, version)).await.unwrap();
    }
    let found = reopen(&without).kept_tables(&"iot.r".try_into().unwrap()).await;
    assert!(matches!(found, Err(Error::Invalid(_))), "{found:?}");

    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(kept().await, []);
}

/// A drop that keeps the files is cut short at any of its requests: the table is there, or it is dropped, and every file
/// is there in either case.
#[tokio::test]
async fn a_drop_without_files_that_was_cut_short() {
    let (before, _) = table_to_drop().await;
    let kept = contents(&before).await;
    let copy = before.fork();
    copy.cut(None);
    reopen(&copy).drop_table_keeping_files("iot.r").await.unwrap();
    let (requests, mut dropped) = (copy.requests(), 0);
    for (request, takes_effect) in (1..=requests).flat_map(|request| [(request, false), (request, true)]) {
        let case = format!("request {request} of {requests}, takes effect: {takes_effect}");
        let store = before.fork();
        let old = reopen(&store).table("iot.r").await.unwrap();
        store.cut(Some(Cut { request, takes_effect, stays_down: true }));
        let first = reopen(&store).drop_table_keeping_files("iot.r").await;
        store.cut(None);
        all_there(&store, &kept, &case).await;
        let marked = marker(&store, old.version() + 1).await;
        let Some(marked) = marked else {
            assert!(first.is_err(), "{case}");
            there(&store, &old, &case).await;
            assert_eq!(append(&old, 3).await.unwrap().version(), old.version() + 1, "{case}");
            continue;
        };
        dropped += 1;
        assert!(marked.files_kept, "{case}");
        nothing_there(&store).await;
        let again = reopen(&store).drop_table_keeping_files("iot.r").await;
        assert!(matches!(again, Err(Error::NotFound(_))), "{case}: {again:?}");
        assert_eq!(hint(&store).await, old.version() + 1, "{case}");
        let new = table_with(&reopen(&store), opts(), 200..203).await;
        crate::flush().await;
        there(&store, &new, &case).await;
        assert_eq!(devices(&store).await, rows(200..203), "{case}");
        all_there(&store, &kept, &case).await;
    }
    assert!(dropped > 3, "{dropped}");
}

/// The rows of the table `iot.r` that was dropped without its files, taken back in a copy of the store.
async fn taken_back(store: &Arc<FaultyStore>, table: &Table) -> Vec<i32> {
    crate::flush().await;
    let copy = store.fork();
    let versions = versions(&copy).await;
    let mut last = None;
    for &version in &versions {
        let ours = |m: Dropped| m.files_kept && m.table_uuid == Some(uuid(table)) && m.reserved_for.is_none();
        if marker(&copy, version).await.is_some_and(ours) {
            last = Some(version - 1);
        }
    }
    let storage = reopen(&copy).storage().clone();
    let last = storage.read(&metadata_uri(LOCATION, last.expect("a marker"))).await.unwrap();
    let next = versions.last().unwrap() + 1;
    assert!(storage.write_if_absent(&metadata_uri(LOCATION, next), last).await.unwrap());
    devices(&copy).await
}

/// What another process does while a writer stands still: appends row 50 to the table, or doesn't, drops it without its
/// files, reserves the place for another engine's table, or doesn't, and creates the next one, or doesn't.
async fn drop_beside(store: &Arc<FaultyStore>, appends: bool, reserves: bool, creates: bool) {
    let other = reopen(store);
    if appends {
        append(&other.table("iot.r").await.unwrap(), 50).await.unwrap();
    }
    other.drop_table_keeping_files("iot.r").await.unwrap();
    if reserves {
        other.reserve_table(&"iot.r".parse().unwrap(), uuid::Uuid::from_u128(7)).await.unwrap();
    }
    if creates {
        table_with(&other, opts(), 200..202).await;
    }
}

/// Waits until the request is at the store. `false` if the writer updates the hint or the head by then: a drop waits
/// for the background writes of its own process, which is the writer's here. Other tests have those come after a drop.
async fn can_drop_beside(held: &mut Held) -> bool {
    held.arrived().await;
    !waits::writes_in_background()
}

/// A writer stands at any of its requests while the table is dropped without its files. If its version was the table's by
/// then, the files kept have its rows, and it says so. If not, it says that the table is gone.
#[tokio::test]
async fn a_writer_leaves_what_a_drop_keeps() {
    let (before, _) = table_to_drop().await;
    let copy = before.fork();
    let table = reopen(&copy).table("iot.r").await.unwrap();
    copy.cut(None);
    append(&table, 3).await.unwrap();
    crate::flush().await;
    let (requests, mut kept, mut lost) = (copy.requests(), [0; 8], [0; 8]);
    for (request, case) in (1..=requests).flat_map(|request| (0..8).map(move |case| (request, case))) {
        let (appends, creates, reserves) = (case & 1 == 1, case & 2 == 2, case & 4 == 4);
        let what = format!("appends: {appends}, reserves: {reserves}, creates: {creates}");
        let what = format!("request {request} of {requests}, another one {what}");
        let store = before.fork();
        let table = reopen(&store).table("iot.r").await.unwrap();
        crate::flush().await; // what the case before writes in the background
        let mut held = store.hold_request(request);
        let (appended, dropped) = tokio::join!(append(&table, 3), async {
            let drops = can_drop_beside(&mut held).await;
            if drops {
                drop_beside(&store, appends, reserves, creates).await;
            }
            held.release();
            drops
        });
        if !dropped {
            continue;
        }
        let is_there = match &appended {
            Ok(_) => true,
            Err(Error::CommitUnknown(e)) => {
                assert!(e.contains("its files were kept. This version is one of them"), "{what}: {e}");
                kept[case] += 1;
                true
            }
            Err(Error::NotFound(_)) if !creates => false,
            Err(Error::Conflict(_)) if creates => false,
            Err(e) => panic!("{what}: {e}"),
        };
        lost[case] += usize::from(!is_there);
        let expected = (0..3).chain(is_there.then_some(3)).chain(appends.then_some(50));
        assert_eq!(taken_back(&store, &table).await, rows(expected), "{what}: {appended:?}");
        if creates {
            assert_eq!(devices(&store).await, rows(200..202), "{what}");
        } else {
            nothing_there(&store).await;
        }
    }
    assert!(kept.iter().chain(&lost).all(|&n| n > 0), "{kept:?}, {lost:?}");
}

/// The same for a compaction, whose files replace others.
#[tokio::test]
async fn a_compaction_leaves_what_a_drop_keeps() {
    let (lake, before) = faulty_lake();
    let mut o = opts();
    o.properties.insert(property::COMPACT_MIN_FILES.into(), "2".into());
    table_with(&lake, o, 0..3).await;
    crate::flush().await;
    let compact = async |table: &Table| {
        let only = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
        table.maintain(only).await.map(|(_, report)| report.files_rewritten)
    };
    let copy = before.fork();
    let table = reopen(&copy).table("iot.r").await.unwrap();
    copy.cut(None);
    assert_eq!(compact(&table).await.unwrap(), 3);
    crate::flush().await;
    let (requests, mut kept, mut lost) = (copy.requests(), 0, 0);
    for (request, case) in (1..=requests).flat_map(|request| (0..4).map(move |case| (request, case))) {
        let (appends, creates) = (case & 1 == 1, case & 2 == 2);
        let store = before.fork();
        let table = reopen(&store).table("iot.r").await.unwrap();
        crate::flush().await; // what the case before writes in the background
        let mut held = store.hold_request(request);
        let (compacted, dropped) = tokio::join!(compact(&table), async {
            let drops = can_drop_beside(&mut held).await;
            if drops {
                drop_beside(&store, appends, false, creates).await;
            }
            held.release();
            drops
        });
        if !dropped {
            continue;
        }
        kept += usize::from(matches!(compacted, Err(Error::CommitUnknown(_))));
        lost += usize::from(matches!(compacted, Err(Error::NotFound(_) | Error::Conflict(_))));
        let what = format!("request {request} of {requests}, another appends: {appends}, creates: {creates}");
        let expected = rows((0..3).chain(appends.then_some(50)));
        assert_eq!(taken_back(&store, &table).await, expected, "{what}: {compacted:?}");
    }
    assert!(kept > 0 && lost > 0, "{kept}, {lost}");
}

/// The same for the first version of a table.
#[tokio::test]
async fn a_create_leaves_what_a_drop_keeps() {
    let (lake, copy) = faulty_lake();
    copy.cut(None);
    lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    crate::flush().await;
    let (requests, mut dropped) = (copy.requests(), 0);
    for (request, creates) in (1..=requests).flat_map(|request| [(request, false), (request, true)]) {
        let case = format!("request {request} of {requests}, creates: {creates}");
        let (lake, store) = faulty_lake();
        crate::flush().await; // what the case before writes in the background
        let mut held = store.hold_request(request);
        let (schema, options) = (schema(), opts());
        let (_, kept) = tokio::join!(lake.create_table("iot.r", &schema, options), async {
            let mut kept = BTreeMap::new();
            if can_drop_beside(&mut held).await && reopen(&store).table("iot.r").await.is_ok() {
                drop_beside(&store, true, false, creates).await;
                kept = contents(&store).await;
            }
            held.release();
            kept
        });
        dropped += usize::from(!kept.is_empty());
        all_there(&store, &kept, &case).await;
    }
    assert!(dropped > 0);
}

/// Another process creates the next table, or drops this one, while a drop that keeps the files stands at any of its
/// requests. Of two drops, at least one finds the table.
#[tokio::test]
async fn another_process_at_any_step_of_a_drop_without_files() {
    let (before, _) = table_to_drop().await;
    let kept = contents(&before).await;
    let copy = before.fork();
    copy.cut(None);
    reopen(&copy).drop_table_keeping_files("iot.r").await.unwrap();
    let (requests, mut dropped_new) = (copy.requests(), 0);
    for (request, creates) in (1..=requests).flat_map(|request| [(request, false), (request, true)]) {
        let case = format!("request {request} of {requests}, creates: {creates}");
        let store = before.fork();
        let dropping = reopen(&store);
        let mut held = store.hold_request(request);
        let (first, second) = tokio::join!(dropping.drop_table_keeping_files("iot.r"), async {
            held.arrived().await;
            let other = reopen(&store);
            let dropped = other.drop_table_keeping_files("iot.r").await;
            let new = if creates { Some(table_with(&other, opts(), 200..202).await) } else { None };
            crate::flush().await;
            held.release();
            (dropped, new)
        });
        let (second, new) = second;
        for dropped in [&first, &second] {
            assert!(matches!(dropped, Ok(()) | Err(Error::NotFound(_))), "{case}: {first:?}, {second:?}");
        }
        all_there(&store, &kept, &case).await;
        let Some(new) = new else {
            // Both, if they make the same marker: of one table, in the same millisecond.
            assert!(first.is_ok() || second.is_ok(), "{case}: {first:?}, {second:?}");
            nothing_there(&store).await;
            continue;
        };
        if marker(&store, new.version() + 1).await.is_some() {
            // It looked only when the new table was there already, and dropped that.
            assert!(first.is_ok() && second.is_ok(), "{case}: {first:?}, {second:?}");
            dropped_new += 1;
            nothing_there(&store).await;
        } else {
            there(&store, &new, &case).await;
            assert_eq!(devices(&store).await, rows(200..202), "{case}");
        }
    }
    assert_eq!(dropped_new, 1, "only before its first look");
}

/// A drop that deletes the files stands at any of its requests while another process drops the table without them, and
/// creates the next one or doesn't. If it says that it is done, they are gone.
#[tokio::test]
async fn files_kept_by_another_process_during_a_drop() {
    let (before, requests) = table_to_drop().await;
    let old = contents(&before).await;
    let mut refused = 0;
    for (request, creates) in (1..=requests).flat_map(|request| [(request, false), (request, true)]) {
        let case = format!("request {request} of {requests}, creates: {creates}");
        let store = before.fork();
        let dropping = reopen(&store);
        let mut held = store.hold_request(request);
        let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
            held.arrived().await;
            let other = reopen(&store);
            let kept = other.drop_table_keeping_files("iot.r").await;
            assert!(matches!(kept, Ok(()) | Err(Error::NotFound(_))), "{case}: {kept:?}");
            let new = if creates { Some(table_with(&other, opts(), 200..202).await) } else { None };
            crate::flush().await;
            held.release();
            new
        });
        match (dropped, new) {
            (Ok(dropped), None) => {
                assert!(dropped, "{case}");
                assert_eq!(files(&store).await.len(), 2, "{case}");
            }
            // It looked only when the new table was there already, and dropped that.
            (Ok(_), Some(new)) if marker(&store, new.version() + 1).await.is_some() => {
                assert_eq!(files(&store).await.len(), 2, "{case}");
            }
            (Ok(_), Some(new)) => {
                let now = contents(&store).await;
                assert!(old.keys().all(|name| !now.contains_key(name)), "{case}");
                there(&store, &new, &case).await;
            }
            (Err(e), Some(new)) => {
                assert!(e.to_string().contains("its files are still there"), "{case}: {e}");
                refused += 1;
                there(&store, &new, &case).await;
                assert_eq!(devices(&store).await, rows(200..202), "{case}");
            }
            (Err(e), None) => panic!("{case}: {e}"),
        }
    }
    assert!(refused > 0);
}

/// A drop that deletes the files stands at any of its requests while another process drops the table, creates the next
/// one, and drops that without its files. They are of a table that the first drop has never seen, and stay.
#[tokio::test]
async fn files_kept_of_the_next_table_during_a_drop() {
    let (table, requests) = table_to_drop().await;
    let mut deleted = 0;
    for request in 1..=requests {
        let case = format!("request {request} of {requests}");
        let store = table.fork();
        let dropping = reopen(&store);
        let mut held = store.hold_request(request);
        let (dropped, kept) = tokio::join!(dropping.drop_table("iot.r"), async {
            held.arrived().await;
            reopen(&store).drop_table("iot.r").await.unwrap();
            next_table(&store).await.unwrap();
            reopen(&store).drop_table_keeping_files("iot.r").await.unwrap();
            crate::flush().await;
            let kept = contents(&store).await;
            held.release();
            kept
        });
        if files(&store).await.len() == 2 {
            assert!(dropped.unwrap(), "{case}");
            deleted += 1;
            continue;
        }
        assert!(matches!(dropped, Ok(_) | Err(Error::Conflict(_))), "{case}: {dropped:?}");
        all_there(&store, &kept, &case).await;
    }
    assert_eq!(deleted, 2, "only before it has seen a table");
}

/// The files kept of a table are to be deleted while another process creates the next table under the name. If that one
/// is there first, it stays, and so do the files, with an error: "done" would be wrong.
#[tokio::test]
async fn a_table_created_while_kept_files_are_deleted() {
    let (before, _) = table_to_drop().await;
    reopen(&before).drop_table_keeping_files("iot.r").await.unwrap();
    let kept = contents(&before).await;
    let copy = before.fork();
    copy.cut(None);
    assert!(reopen(&copy).drop_table("iot.r").await.unwrap());
    let requests = copy.requests();
    let (mut refused, mut deleted) = (0, 0);
    for request in 1..=requests {
        let case = format!("request {request} of {requests}");
        let store = before.fork();
        let dropping = reopen(&store);
        let mut held = store.hold_request(request);
        let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
            held.arrived().await;
            let new = table_with(&reopen(&store), opts(), 200..202).await;
            crate::flush().await;
            held.release();
            new
        });
        match dropped {
            // It looked only when the new table was there already, and dropped that.
            Ok(_) if marker(&store, new.version() + 1).await.is_some() => {
                assert_eq!(files(&store).await.len(), 2, "{case}");
                continue;
            }
            Ok(_) => deleted += 1,
            Err(Error::Conflict(_)) => {
                refused += 1;
                all_there(&store, &kept, &case).await;
            }
            Err(e) => panic!("{case}: {e}"),
        }
        there(&store, &new, &case).await;
        assert_eq!(devices(&store).await, rows(200..202), "{case}");
    }
    assert!(refused > 0 && deleted > 0, "{refused}, {deleted}");
}

/// A data file of Timelake's.
const LEFT: &str = "data/time_day=2026-01-01/01941f29-7c00-7000-8000-0123456789ab.parquet";

/// Puts files at the table's location, with a number in each, as a version hint has; returns their names, sorted.
async fn put_files(store: &Arc<FaultyStore>, names: &[&str]) -> Vec<String> {
    let lake = reopen(store);
    for name in names {
        lake.storage().write(&format!("{LOCATION}/{name}"), Bytes::from("5")).await.unwrap();
    }
    files(store).await
}

/// The files of another program stay, also those that look like Timelake's, and no table is created beside them:
/// the next drop would delete them with it.
#[tokio::test]
async fn files_of_another_program_are_not_dropped() {
    let iceberg = [
        "metadata/00005-0b0a7f63-6d0e-4a0c-9a43-0b8f5f3d9c11.metadata.json",
        "metadata/0b0a7f63-6d0e-4a0c-9a43-0b8f5f3d9c11-m0.avro",
        "metadata/version-hint.text",
        "data/time_day=2026-01-01/00000-0-0b0a7f63-6d0e-4a0c-9a43-0b8f5f3d9c11.parquet",
    ];
    for foreign in [&iceberg[..], &["readings.parquet"], &["data/readings.parquet", LEFT], &["_delta_log/0.json"]] {
        let (lake, store) = faulty_lake();
        let before = put_files(&store, foreign).await;
        for lake in [&lake, &reopen(&store)] {
            let dropped = lake.drop_table("iot.r").await.unwrap_err().to_string();
            assert!(dropped.contains("iot.r: there is no such table, but files of another program"), "{dropped}");
            let created = lake.create_table("iot.r", &schema(), opts()).await.unwrap_err().to_string();
            assert!(created.contains("iot.r: another program's files are where the table would be"), "{created}");
        }
        assert_eq!(files(&store).await, before);
        nothing_there(&store).await;
    }
}

/// What an ingestion pipeline keeps beside a table goes with the table, and isn't in the way of the next one.
#[tokio::test]
async fn the_files_of_a_pipeline_are_dropped_with_the_table() {
    let folder = "ingest/gateways/rules/0b8f1c9e-6d1c-4c52-8f43-0d5c1f4a7e21/_all";
    let rows = "rows/5b3f0a52-6a53-4d0b-b0f4-1f3b1a0c2d9e.arrows";
    let kept = [format!("{folder}/{rows}"), format!("{folder}/v7.parquet"), format!("{folder}/v8.parquet")];
    let kept = kept.each_ref().map(String::as_str);
    let (lake, store) = faulty_lake();
    table_with(&lake, opts(), 0..2).await;
    put_files(&store, &kept).await;
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, ["metadata/v4.metadata.json", "metadata/version-hint.text"]);

    // Of a table that Timelake 0.7.0 dropped, which leaves no marker.
    let (lake, store) = faulty_lake();
    put_files(&store, &kept).await;
    table_with(&lake, opts(), 0..2).await;
    let (lake, store) = faulty_lake();
    put_files(&store, &kept).await;
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, [""; 0]);

    // What isn't a pipeline's stays, and what is stays with it.
    for foreign in ["rows/readings.arrows", "5b3f0a52-6a53-4d0b-b0f4-1f3b1a0c2d9e.arrows"] {
        let (lake, store) = faulty_lake();
        let foreign = format!("{folder}/{foreign}");
        let before = put_files(&store, &[kept[0], &foreign]).await;
        let why = lake.drop_table("iot.r").await.unwrap_err().to_string();
        assert!(why.contains("files of another program") && why.ends_with(&foreign), "{why}");
        assert_eq!(files(&store).await, before);
    }
}

/// What a writer leaves that asked for a version and was killed.
const REQUEST: &str = "metadata/version-wanted-0b8f1c9e-6d1c-4c52-8f43-0d5c1f4a7e21";

/// Without a marker, the next drop deletes such a request with the other files that Timelake 0.7.0 left.
#[tokio::test]
async fn a_request_for_a_version_goes_with_what_is_left_of_a_table() {
    for left in [&[REQUEST][..], &[REQUEST, LEFT]] {
        let (lake, store) = faulty_lake();
        put_files(&store, left).await;
        lake.drop_table("iot.r").await.unwrap();
        assert_eq!(files(&store).await, [""; 0], "{left:?}");
    }
}

/// The same, while another process creates the next table at any moment of the drop. The request isn't taken for a file
/// of the old table that is still there. That files may be there is said if those of the next table were listed, too.
#[tokio::test]
async fn a_request_for_a_version_beside_a_table_that_is_created_meanwhile() {
    for left in [&[REQUEST][..], &[REQUEST, LEFT]] {
        let (_, store) = faulty_lake();
        put_files(&store, left).await;
        let copy = store.fork();
        copy.cut(None);
        reopen(&copy).drop_table("iot.r").await.unwrap();
        // How often the drop came to an end beside the next table and its request, and how often it said that files of
        // the old table are there.
        let (mut beside, mut there_still) = (0, 0);
        for request in 1..=copy.requests() {
            let case = format!("{left:?}, held at {request}");
            let store = store.fork();
            let dropping = reopen(&store);
            let mut held = store.hold_request(request);
            let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
                held.arrived().await;
                let new = next_table(&store).await;
                held.release();
                new
            });
            let after = files(&store).await;
            let has = |name: &str| after.iter().any(|file| file == name);
            let is_done = dropped.is_ok();
            if let Err(error) = dropped {
                let error = error.to_string();
                assert!(
                    error.contains("its files are still there") || error.contains("its files may still be"),
                    "{error}"
                );
                there_still += usize::from(error.contains("its files are still there"));
            }
            let Some(new) = new else { continue };
            if marker(&store, new.version() + 1).await.is_none() {
                there(&store, &new, &case).await;
                beside += usize::from(is_done && has(REQUEST));
                assert!(!is_done || !has(LEFT), "{case}");
            }
        }
        let has_left = left.contains(&LEFT);
        assert_eq!((beside > 0, there_still > 0), (!has_left, has_left), "{left:?}: {beside}, {there_still}");
    }
}

/// Another engine is about to create the table, and writes its files first. There is no table yet, and the files aren't
/// another program's: a table can be created beside them, and a drop deletes them.
#[tokio::test]
async fn files_at_a_reserved_place_are_a_tables() {
    let (name, id) = (crate::TableName::try_from("iot.r").unwrap(), uuid::Uuid::now_v7());
    for created in [false, true] {
        let (lake, store) = faulty_lake();
        lake.reserve_table(&name, id).await.unwrap();
        // Asked again, it has nothing to do.
        lake.reserve_table(&name, id).await.unwrap();
        assert_eq!(files(&store).await, ["metadata/v1.metadata.json"]);
        nothing_there(&store).await;
        let loaded = reopen(&store).table("iot.r").await.unwrap_err().to_string();
        assert!(loaded.contains("iot.r: there is no table"), "{loaded}");
        let left = put_files(&store, &["data/readings.parquet"]).await;
        assert!(matches!(lake.drop_table_keeping_files("iot.r").await, Err(Error::NotFound(_))));
        assert!(files(&store).await.contains(&left[0]));
        if created {
            assert_eq!(table_with(&lake, opts(), 0..2).await.version(), 4);
            assert_eq!(devices(&store).await, rows(0..2));
            crate::flush().await;
        }
        assert!(lake.drop_table("iot.r").await.unwrap());
        assert_eq!(files(&store).await.len(), 2, "{created}: {:?}", files(&store).await);
        nothing_there(&store).await;
    }
}

/// Neither a table nor another program's files are in a reserved place, whoever is there first.
#[tokio::test]
async fn a_place_that_is_taken_isnt_reserved() {
    let (name, id) = (crate::TableName::try_from("iot.r").unwrap(), uuid::Uuid::now_v7());
    let (lake, store) = faulty_lake();
    let foreign = put_files(&store, &["data/readings.parquet"]).await;
    let refused = lake.reserve_table(&name, id).await.unwrap_err().to_string();
    assert!(refused.contains("another program's files are where the table would be"), "{refused}");
    assert_eq!(files(&store).await, foreign);

    let (lake, store) = faulty_lake();
    let mut put = store.hold(Op::Put, "/v1.metadata.json");
    let other = async {
        put.arrived().await;
        let table = table_with(&reopen(&store), opts(), 0..2).await;
        put.release();
        table
    };
    let (reserved, table) = tokio::join!(lake.reserve_table(&name, id), other);
    assert!(matches!(reserved, Err(Error::AlreadyExists(_))), "{reserved:?}");
    there(&store, &table, "the table came first").await;

    let (lake, store) = faulty_lake();
    let mut put = store.hold(Op::Put, "/v1.metadata.json");
    let other = async {
        put.arrived().await;
        reopen(&store).reserve_table(&name, id).await.unwrap();
        put.release();
    };
    let (table, ()) = tokio::join!(table_with(&lake, opts(), 0..2), other);
    assert_eq!(table.version(), 4);
    crate::flush().await;
    there(&store, &table, "the reservation came first").await;
}

/// The table is there. Taken for a create that failed, the files of its first snapshot would be deleted.
#[tokio::test]
async fn a_create_without_its_hint_isnt_one_that_failed() {
    let (lake, store) = faulty_lake();
    store.fail(Op::Put, "version-hint.text");
    let created = lake.create_table("iot.r", &schema(), opts()).await;
    assert!(matches!(created, Err(Error::CommitUnknown(_))), "{created:?}");
    store.heal();
    let again = reopen(&store).create_table("iot.r", &schema(), opts()).await;
    assert!(matches!(again, Err(Error::AlreadyExists(_))), "{again:?}");
    assert_eq!(hint(&store).await, 1);
}

/// The files that a file manager leaves say nothing about a directory.
#[tokio::test]
async fn hidden_files_are_in_nobodys_way() {
    let (lake, store) = faulty_lake();
    let hidden = put_files(&store, &[".DS_Store", "data/.DS_Store"]).await;
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, hidden);
    table_with(&lake, opts(), 0..2).await;
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, ["metadata/v4.metadata.json", "metadata/version-hint.text"]);
}

/// A table dropped and created again since the writer loaded it is another table: nothing is written to
/// it, however many versions either has.
#[tokio::test]
async fn a_recreated_table_gets_nothing_of_the_old_one() {
    for n in [0, 1, 4, 20] {
        // At once, and with the drop between the uploads and the put.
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
            assert_eq!(new.version(), u64::try_from(n).unwrap() + 7, "{what}");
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
        assert_eq!(files(&store).await.len(), 2, "held: {held}");
        assert!(matches!(t.refresh().await, Err(Error::NotFound(_))), "held: {held}");
        assert!(matches!(lake.table("iot.r").await, Err(Error::NotFound(_))), "held: {held}");
        assert_eq!(recreate(&store, 1).await.version(), 8);
    }
}

/// The versions right above the writer's are the last one of its table and the marker, and the drop has
/// deleted the one of its number. The put lands, and is no commit.
#[tokio::test]
async fn a_put_below_the_marker_is_no_commit() {
    for created_again in [false, true] {
        for behind in 0..4 {
            let case = format!("created again: {created_again}, {behind} versions behind");
            let (lake, store) = faulty_lake();
            let mut t = table_with(&lake, opts(), 0..3).await;
            crate::flush().await;
            // In another process: this one would go on from the newest version that it has made.
            let held = reopen(&store).table("iot.r").await.unwrap();
            for i in 3..3 + behind {
                t = append(&t, i).await.unwrap();
            }
            crate::flush().await;
            let mut put = store.hold(Op::Put, &format!("/v{}.metadata.json", held.version() + 1));
            let (appended, new) = tokio::join!(append(&held, 50), async {
                put.arrived().await;
                reopen(&store).drop_table("iot.r").await.unwrap();
                let new = if created_again { Some(table_with(&reopen(&store), opts(), 200..202).await) } else { None };
                crate::flush().await;
                put.release();
                new
            });
            let there = files(&store).await;
            assert!(marker(&store, t.version() + 1).await.is_some(), "{case}");
            if let Some(new) = new {
                assert!(matches!(appended, Err(Error::Conflict(_))), "{case}: {appended:?}");
                assert_eq!(devices(&store).await, rows(200..202), "{case}");
                append(&new, 300).await.unwrap();
            } else {
                assert!(matches!(appended, Err(Error::NotFound(_))), "{case}: {appended:?}");
                assert_eq!(there.len(), 2, "{case}: {there:?}");
                nothing_there(&store).await;
            }
        }
    }
}

/// The marker is there, and the version before it still is: a writer that has this version open finds its
/// number taken by a file of no table. It must not delete that one.
#[tokio::test]
async fn a_writer_leaves_the_marker_alone() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, opts(), 0..4).await;
    crate::flush().await;
    let opened = reopen(&store).table("iot.r").await.unwrap();
    let mut delete = store.hold(Op::Delete, "/v5.metadata.json");
    let other = reopen(&store);
    let (dropped, ()) = tokio::join!(other.drop_table("iot.r"), async {
        delete.arrived().await;
        assert_eq!(versions(&store).await, [5, 6]);
        for table in [&t, &opened] {
            let appended = append(table, 4).await;
            assert!(matches!(appended, Err(Error::NotFound(_))), "{appended:?}");
        }
        nothing_there(&store).await;
        assert!(marker(&store, 6).await.is_some());
        delete.release();
    });
    dropped.unwrap();
    assert_eq!(files(&store).await.len(), 2);
}

/// Two drops of one table. The second one's put is refused, as the first one has dropped it, and another process has
/// created the next one. Without rows, that one has no files that could be of the old table. With rows, the second drop
/// can't tell whether the first one has deleted all of them, or was killed before that: "done" could be wrong.
#[tokio::test]
async fn a_drop_that_came_second_leaves_the_next_table_alone() {
    for (n, expected) in [(0, Says::Gone), (3, Says::MayBeThere)] {
        let (lake, store) = faulty_lake();
        table_with(&lake, opts(), 0..6).await;
        crate::flush().await;
        let before = contents(&store).await;
        let (first, second) = (reopen(&store), reopen(&store));
        let mut put = store.hold(Op::Put, "/v8.metadata.json");
        let (dropped, new) = tokio::join!(second.drop_table("iot.r"), async {
            put.arrived().await;
            first.drop_table("iot.r").await.unwrap();
            let new = table_with(&first, opts(), 200..200 + n).await;
            crate::flush().await;
            put.release();
            new
        });
        let case = format!("{n} rows");
        assert_eq!(says(&store, &dropped, &before, (&new, n), &case).await, expected, "{case}: {dropped:?}");
    }
}

/// Another process drops the table, and is killed when its request `n` is at the store, or it was done before.
async fn drop_until(store: &Arc<FaultyStore>, n: usize) {
    let (other, mut held) = (reopen(store), store.hold_request(n));
    tokio::select! {
        _ = held.arrived() => {}
        _ = other.drop_table("iot.r") => {}
    }
    store.cut(None);
}

/// One of two drops of a table stands at any of its requests. The other one is killed at any of its own, or the store
/// refuses to delete, and another process creates the next table. The first drop doesn't say that it is done while files
/// of the old table are there.
#[tokio::test]
async fn a_drop_beside_one_that_was_cut_short() {
    let (table, requests) = table_to_drop().await;
    let before = contents(&table).await;
    let (mut said, mut last) = (BTreeMap::new(), BTreeMap::new());
    for (request, other) in (1..=requests).flat_map(|request| (0..=requests).map(move |other| (request, other))) {
        let case = format!("request {request} of {requests}, the other one ends at {other}, or can't delete");
        let store = table.fork();
        let dropping = reopen(&store);
        let mut held = store.hold_request(request);
        let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
            held.arrived().await;
            if other == 0 {
                store.fail(Op::Delete, ".parquet");
                let _ = reopen(&store).drop_table("iot.r").await;
                store.heal();
            } else {
                drop_until(&store, other).await;
            }
            // Many of its requests change nothing.
            let left = contents(&store).await;
            let new = if other > 1 && left == last { Err(()) } else { Ok(next_table(&store).await) };
            last = left;
            held.release();
            new
        });
        let Ok(new) = new else { continue };
        if let Some(new) = new {
            *said.entry(says(&store, &dropped, &before, (&new, 2), &case).await).or_insert(0) += 1;
        } else {
            // Neither had put its marker.
            assert!(dropped.unwrap(), "{case}");
            assert_eq!(files(&store).await.len(), 2, "{case}");
        }
    }
    assert_eq!(said.len(), 3, "{said:?}");
}

/// A drop is killed at any of its requests, and the next one, which is to finish its work, stands at any of its own
/// while another process creates the next table. It doesn't say that there was nothing to delete while files of the
/// old table are there.
#[tokio::test]
async fn a_table_created_while_a_drop_is_finished() {
    let (table, requests) = table_to_drop().await;
    let (old, before) = (reopen(&table).table("iot.r").await.unwrap(), contents(&table).await);
    let (mut said, mut last) = (BTreeMap::new(), vec![]);
    for request in 1..=requests {
        let cut_short = table.fork();
        drop_until(&cut_short, request).await;
        let left = files(&cut_short).await;
        if marker(&cut_short, old.version() + 1).await.is_none() || left == last {
            continue;
        }
        last = left;
        let copy = cut_short.fork();
        copy.cut(None);
        reopen(&copy).drop_table("iot.r").await.unwrap();
        for second in 1..=copy.requests() {
            let case = format!("cut at {request} of {requests}, the next one held at {second}");
            let store = cut_short.fork();
            let dropping = reopen(&store);
            let mut held = store.hold_request(second);
            let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
                held.arrived().await;
                let new = next_table(&store).await.expect("the old one is dropped");
                held.release();
                new
            });
            *said.entry(says(&store, &dropped, &before, (&new, 2), &case).await).or_insert(0) += 1;
        }
    }
    assert_eq!(said.len(), 3, "{said:?}");
}

/// A table of a few versions, and how many requests dropping it takes.
async fn table_to_drop() -> (Arc<FaultyStore>, usize) {
    let (lake, store) = faulty_lake();
    table_with(&lake, opts(), 0..3).await;
    crate::flush().await;
    let copy = store.fork();
    copy.cut(None);
    reopen(&copy).drop_table("iot.r").await.unwrap();
    let requests = copy.requests();
    assert!(requests > 10, "{requests}");
    (store, requests)
}

/// Another process creates the next table, or creates it and appends, while a drop stands at any of its
/// requests. Or it drops the table, too. Nothing of the next table is deleted.
#[tokio::test]
async fn a_table_created_at_any_step_of_a_drop() {
    let (before, requests) = table_to_drop().await;
    for appends in [None, Some(0), Some(2)] {
        let (mut created, mut refused) = (0, 0);
        for request in 1..=requests {
            let store = before.fork();
            let old = reopen(&store).table("iot.r").await.unwrap();
            let case = format!("request {request} of {requests}, with {appends:?} appends");
            let dropping = reopen(&store);
            let mut held = store.hold_request(request);
            let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
                held.arrived().await;
                let other = reopen(&store);
                let new = match (appends, other.create_table("iot.r", &schema(), opts()).await) {
                    (_, Err(Error::AlreadyExists(_))) => {
                        assert!(marker(&store, old.version() + 1).await.is_none(), "{case}");
                        None
                    }
                    (None, Ok(_)) => {
                        other.drop_table("iot.r").await.unwrap();
                        None
                    }
                    (Some(n), Ok(mut new)) => {
                        for i in 200..200 + n {
                            new = append(&new, i).await.unwrap();
                        }
                        Some((new, n))
                    }
                    (_, Err(e)) => panic!("{case}: {e}"),
                };
                crate::flush().await;
                held.release();
                new
            });
            let left = versions(&store).await.into_iter().any(|version| version <= old.version());
            match dropped {
                Ok(dropped) => assert!(dropped && !left, "{case}"),
                Err(e) => {
                    assert!(left && e.to_string().contains("its files are still there"), "{case}: {e}");
                    refused += 1;
                }
            }
            let Some((new, n)) = new else {
                assert!(!left, "{case}");
                nothing_there(&store).await;
                assert_eq!(files(&store).await.len(), 2, "{case}");
                continue;
            };
            created += 1;
            assert!(!new.same_table(&old), "{case}");
            there(&store, &new, &case).await;
            assert_eq!(devices(&store).await, rows(200..200 + n), "{case}");
            let new = append(&reopen(&store).table("iot.r").await.unwrap(), 300).await.unwrap();
            assert_eq!(devices(&store).await, rows((200..200 + n).chain(300..301)), "{case}");
            assert!(matches!(append(&old, 4).await, Err(Error::Conflict(_))), "{case}");
            crate::flush().await;
            there(&store, &new, &case).await;
        }
        assert!(appends.is_none() || created > 5 && refused > 0 && created > refused, "{created}, {refused}");
    }
}

/// A drop that is cut short at any of its requests. The table is there with everything it has, or it is dropped.
/// Dropping it again finishes the work, and a table can be created without that.
#[tokio::test]
async fn a_drop_that_was_cut_short() {
    let (before, requests) = table_to_drop().await;
    let mut dropped = 0;
    for request in 1..=requests {
        for takes_effect in [false, true] {
            let case = format!("request {request} of {requests}, takes effect: {takes_effect}");
            let store = before.fork();
            let old = reopen(&store).table("iot.r").await.unwrap();
            store.cut(Some(Cut { request, takes_effect, stays_down: true }));
            let _ = reopen(&store).drop_table("iot.r").await;
            store.cut(None);
            if marker(&store, old.version() + 1).await.is_none() {
                there(&store, &old, &case).await;
                assert_eq!(devices(&store).await, rows(0..3), "{case}");
                assert_eq!(append(&old, 3).await.unwrap().version(), old.version() + 1, "{case}");
                continue;
            }
            dropped += 1;
            nothing_there(&store).await;
            assert!(matches!(append(&old, 3).await, Err(Error::NotFound(_))), "{case}");
            assert!(matches!(old.refresh().await, Err(Error::NotFound(_))), "{case}");

            let again = store.fork();
            reopen(&again).drop_table("iot.r").await.unwrap();
            assert_eq!(files(&again).await.len(), 2, "{case}");
            assert_eq!(hint(&again).await, old.version() + 1, "{case}");

            let new = table_with(&reopen(&store), opts(), 200..203).await;
            crate::flush().await;
            there(&store, &new, &case).await;
            assert_eq!(devices(&store).await, rows(200..203), "{case}");
            reopen(&store).drop_table("iot.r").await.unwrap();
            assert_eq!(files(&store).await.len(), 2, "{case}");
        }
    }
    assert!(dropped > 10, "{dropped}");
}

/// A process has one of the versions open while a drop stands at any of its requests. Up to ten versions are deleted
/// side by side, so that one can be there without the next for a moment. The process takes it for the newest then,
/// and reads it. But an append on it isn't confirmed, and leaves nothing.
#[tokio::test]
async fn a_writer_with_any_version_open_at_any_step_of_a_drop() {
    let (_, requests) = table_to_drop().await;
    let mut gaps = 0;
    for (request, version) in (1..=requests).flat_map(|request| (1..=4).map(move |version| (request, version))) {
        let case = format!("request {request} of {requests}, version {version}");
        let (lake, store) = faulty_lake();
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let mut open = reopen(&store).table("iot.r").await.unwrap();
        for i in 0..3 {
            t = append(&t, i).await.unwrap();
            if t.version() == version {
                open = reopen(&store).table("iot.r").await.unwrap();
            }
        }
        crate::flush().await;
        assert_eq!((open.version(), t.version()), (version, 4), "{case}");
        let dropping = reopen(&store);
        let mut held = store.hold_request(request);
        let (dropped, ()) = tokio::join!(dropping.drop_table("iot.r"), async {
            held.arrived().await;
            let marked = marker(&store, 5).await.is_some();
            let left = versions(&store).await;
            let gap = left.contains(&version) && !left.contains(&(version + 1));
            let read = open.refresh().await.map(|t| t.version());
            let appended = append(&open, 50).await.map(|t| t.version());
            if marked {
                gaps += usize::from(gap);
                let none = matches!(read, Err(Error::NotFound(_)));
                assert!(none || gap && matches!(read, Ok(v) if v == version), "{case}: {read:?}, {left:?}");
                assert!(matches!(appended, Err(Error::NotFound(_))), "{case}: {appended:?}, {left:?}");
                nothing_there(&store).await;
            } else {
                assert_eq!((read.unwrap(), appended.unwrap()), (4, 5), "{case}");
            }
            crate::flush().await;
            held.release();
        });
        dropped.unwrap_or_else(|e| panic!("{case}: {e}"));
        nothing_there(&store).await;
        assert_eq!(files(&store).await.len(), 2, "{case}");
    }
    assert!(gaps > 2, "{gaps}");
}

/// The versions go from the oldest on. So a process that has one open doesn't take it for the newest
/// one when the drop stops halfway.
#[tokio::test]
async fn versions_are_deleted_from_the_oldest_on() {
    let (lake, store) = faulty_lake();
    table_with(&lake, opts(), 0..11).await;
    lake.drop_table("iot.r").await.unwrap();
    let deleted: Vec<_> = store.deleted().iter().filter_map(|path| metadata_version(path)).collect();
    assert_eq!(deleted, (1..=12).collect::<Vec<_>>());
}

/// Ten versions are deleted side by side, and one of them can't be. The others of its group go, and none of the next
/// group. The table is dropped all the same, and dropping it again deletes the rest.
#[tokio::test]
async fn one_of_the_versions_deleted_side_by_side_stays() {
    let (lake, store) = faulty_lake();
    let old = table_with(&lake, opts(), 0..11).await;
    let open = reopen(&store).table("iot.r").await.unwrap();
    crate::flush().await;
    store.fail(Op::Delete, "/v5.metadata.json");
    let dropped = lake.drop_table("iot.r").await;
    assert!(dropped.is_err(), "{dropped:?}");
    assert_eq!(versions(&store).await, [5, 11, 12, 13]);
    nothing_there(&store).await;
    assert!(matches!(open.refresh().await, Err(Error::NotFound(_))));
    assert!(matches!(append(&old, 50).await, Err(Error::NotFound(_))));

    // Nothing of the old table is in the next one's way, and nothing of it comes back with that.
    let between = store.fork();
    let new = table_with(&reopen(&between), opts(), 200..202).await;
    assert_eq!(new.version(), 16);
    crate::flush().await;
    there(&between, &new, "beside the version that is left").await;
    assert_eq!(devices(&between).await, rows(200..202));

    store.heal();
    reopen(&store).drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await, ["metadata/v13.metadata.json", "metadata/version-hint.text"]);
}

/// The request for one of ten versions hangs, while the other nine are deleted. The next group waits for it. A process
/// that has the version before the gap open can't commit on it, and the next table, created meanwhile, keeps all it has.
#[tokio::test]
async fn one_of_the_versions_deleted_side_by_side_hangs() {
    let (lake, store) = faulty_lake();
    let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let mut open = None;
    for i in 0..11 {
        table = append(&table, i).await.unwrap();
        if table.version() == 5 {
            open = Some(reopen(&store).table("iot.r").await.unwrap());
        }
    }
    crate::flush().await;
    let (open, dropping) = (open.unwrap(), reopen(&store));
    let mut held = store.hold(Op::Delete, "/v5.metadata.json");
    let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
        held.arrived().await;
        let others = async {
            while versions(&store).await.len() > 4 {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), others).await.expect("the others are deleted");
        assert_eq!(versions(&store).await, [5, 11, 12, 13]);
        nothing_there(&store).await;
        // Version 5 is there, and 6 isn't: it looks like the newest one from here.
        assert_eq!(open.refresh().await.unwrap().version(), 5);
        assert!(matches!(append(&open, 50).await, Err(Error::NotFound(_))));
        assert_eq!(versions(&store).await, [5, 11, 12, 13]);
        let new = table_with(&reopen(&store), opts(), 200..202).await;
        crate::flush().await;
        held.release();
        new
    });
    dropped.unwrap();
    assert_eq!(new.version(), 16);
    there(&store, &new, "created while the drop hung").await;
    assert_eq!(devices(&store).await, rows(200..202));
    assert!(matches!(append(&open, 51).await, Err(Error::Conflict(_) | Error::NotFound(_))));
}

/// A create that began before there was a table puts version 1 after it was created by another process,
/// filled, and dropped. It takes the version back and goes on above the marker. If it stops before
/// that, the name stays free all the same.
#[tokio::test]
async fn a_late_create_does_not_bring_a_dropped_table_back() {
    for stops in [false, true] {
        let (lake, store) = faulty_lake();
        let mut put = store.hold(Op::Put, "/v1.metadata.json");
        let others = async {
            put.arrived().await;
            let other = reopen(&store);
            table_with(&other, opts(), 0..6).await;
            other.drop_table("iot.r").await.unwrap();
            let listing = store.hold(Op::List, "iot/r/metadata");
            put.release();
            listing
        };
        let (arrow, options) = (schema(), opts());
        let create = lake.create_table("iot.r", &arrow, options);
        if stops {
            tokio::select! {
                created = create => panic!("{created:?}"),
                () = async { others.await.arrived().await; } => {}
            }
            assert_eq!(versions(&store).await, [1, 8]);
            nothing_there(&store).await;
        } else {
            let (created, listing) = tokio::join!(create, async { others.await.release() });
            let () = listing;
            let created = created.unwrap();
            assert_eq!((created.version(), versions(&store).await), (9, vec![8, 9]));
            append(&created, 200).await.unwrap();
            assert_eq!(devices(&store).await, rows(200..201));
            continue;
        }
        let new = table_with(&reopen(&store), opts(), 200..202).await;
        assert_eq!(new.version(), 11);
        crate::flush().await;
        there(&store, &new, "above the late one").await;
        reopen(&store).drop_table("iot.r").await.unwrap();
        assert_eq!(files(&store).await.len(), 2);
    }
}

/// While a drop stands before its put, the table goes on, and expiry frees the number. The marker is then
/// below the table's versions. It says nothing, and the drop goes on from the newest version.
#[tokio::test]
async fn a_marker_that_came_too_late_is_put_again() {
    for stops in [false, true] {
        let (lake, store) = faulty_lake();
        table_with(&lake, expiring(1), 0..6).await;
        crate::flush().await;
        let dropping = reopen(&store);
        let mut put = store.hold(Op::Put, "/v8.metadata.json");
        let others = async {
            put.arrived().await;
            let t = more(&store, 33).await;
            assert!(!versions(&store).await.contains(&8));
            let listing = store.hold(Op::List, "iot/r/metadata");
            put.release();
            (t, listing)
        };
        if !stops {
            let (dropped, t) = tokio::join!(dropping.drop_table("iot.r"), async {
                let (t, mut listing) = others.await;
                listing.arrived().await;
                assert!(hint(&store).await > 8, "not touched before the check");
                listing.release();
                t
            });
            dropped.unwrap();
            assert!(marker(&store, t.version() + 1).await.is_some());
            assert_eq!(files(&store).await.len(), 2);
            nothing_there(&store).await;
            continue;
        }
        let t = tokio::select! {
            dropped = dropping.drop_table("iot.r") => panic!("{dropped:?}"),
            t = async { let (t, mut listing) = others.await; listing.arrived().await; t } => t,
        };
        assert!(marker(&store, 8).await.is_some());
        there(&store, &t, "with a marker below").await;
        // Also for a hint that lags behind, right below the marker.
        lake.storage().write(&hint_uri(LOCATION), Bytes::from("7")).await.unwrap();
        there(&store, &t, "with a marker below, and a late hint").await;
        let t = append(&t, 300).await.unwrap();
        crate::flush().await;
        there(&store, &t, "with a marker below, after a commit").await;
        reopen(&store).drop_table("iot.r").await.unwrap();
        assert_eq!(files(&store).await.len(), 2);
    }
}

/// The marker says then only that a table was dropped.
#[tokio::test]
async fn a_table_whose_metadata_is_unreadable_can_be_dropped() {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, opts(), 0..3).await;
    crate::flush().await;
    lake.storage().write(&metadata_uri(LOCATION, t.version()), Bytes::from("not json")).await.unwrap();
    let dropping = reopen(&store);
    assert!(dropping.table("iot.r").await.is_ok(), "from its head");
    lake.storage().delete(&head_uri(LOCATION)).await.unwrap();
    assert!(dropping.create_table("iot.r", &schema(), opts()).await.is_err());
    dropping.drop_table("iot.r").await.unwrap();
    assert_eq!(marker(&store, t.version() + 1).await.unwrap().table_uuid, None);
    assert_eq!(files(&store).await.len(), 2);
    assert_eq!(recreate(&store, 1).await.version(), t.version() + 3);
}

/// Whoever created the table stopped before its hint. The next one to try writes it, so that engines and
/// clients that go by it find the table.
#[tokio::test]
async fn a_table_without_its_hint_gets_one() {
    for dropped_before in [false, true] {
        let (lake, store) = faulty_lake();
        if dropped_before {
            table_with(&lake, opts(), 0..3).await;
            lake.drop_table("iot.r").await.unwrap();
        }
        let mut write = store.hold(Op::Put, "/version-hint.text");
        let arrow = schema();
        tokio::select! {
            created = lake.create_table("iot.r", &arrow, opts()) => panic!("{created:?}"),
            _ = write.arrived() => {}
        }
        let version = if dropped_before { 6 } else { 1 };
        assert_eq!(reopen(&store).table("iot.r").await.unwrap().version(), version);
        let created = reopen(&store).create_table("iot.r", &schema(), opts()).await;
        assert!(matches!(created, Err(Error::AlreadyExists(_))), "{created:?}");
        assert_eq!(hint(&store).await, version);
        assert_eq!(reopen_hint_lookup(&store).table("iot.r").await.unwrap().version(), version);
        assert_eq!(reopen(&store).tables("iot").await.unwrap().len(), 1);
    }
}

/// The first version lands, but it reached the store twice, and the second one was refused, or the answer was
/// lost. The table is created. If the version isn't there, it may still arrive, so the outcome is unknown.
#[tokio::test]
async fn a_create_whose_answer_was_lost() {
    for (op, version) in [(Op::SendTwice, 1), (Op::LandThenFail, 1), (Op::SendTwice, 6), (Op::LandThenFail, 6)] {
        let (lake, store) = faulty_lake();
        if version > 1 {
            table_with(&lake, opts(), 0..3).await;
            lake.drop_table("iot.r").await.unwrap();
        }
        let path = format!("/v{version}.metadata.json");
        store.fail(op, &path);
        let created = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        assert_eq!(created.version(), version, "{op:?}");
        store.heal();
        append(&created, 200).await.unwrap();
        assert_eq!(devices(&store).await, rows(200..201));
        lake.drop_table("iot.r").await.unwrap();

        store.fail(Op::Put, "/v9.metadata.json");
        store.fail(Op::Put, "/v4.metadata.json");
        let created = lake.create_table("iot.r", &schema(), opts()).await;
        assert!(matches!(created, Err(Error::CommitUnknown(_))), "{op:?}: {created:?}");
    }
}

/// The same for the marker: a drop whose put failed deletes nothing.
#[tokio::test]
async fn a_drop_whose_answer_was_lost() {
    for op in [Op::SendTwice, Op::LandThenFail] {
        let (lake, store) = faulty_lake();
        table_with(&lake, opts(), 0..3).await;
        store.fail(op, "/v5.metadata.json");
        lake.drop_table("iot.r").await.unwrap();
        assert_eq!(files(&store).await.len(), 2);
    }
    let (lake, store) = faulty_lake();
    table_with(&lake, opts(), 0..3).await;
    store.fail(Op::Put, "/v5.metadata.json");
    let dropped = lake.drop_table("iot.r").await;
    assert!(matches!(&dropped, Err(Error::CommitUnknown(e)) if e.contains("drop it again")), "{dropped:?}");
    store.heal();
    assert_eq!(devices(&store).await, rows(0..3));
    assert_eq!(hint(&store).await, 4);
    lake.drop_table("iot.r").await.unwrap();
    nothing_there(&store).await;
}

/// The hint and the head of a commit are written in the background. Those of a dropped table can arrive after
/// the next one is there, whatever it has by then (#277).
#[tokio::test]
async fn a_late_hint_or_head_does_not_hide_the_table() {
    for (late_hint, late_head) in [(true, false), (false, true), (true, true)] {
        for n in [None, Some(0), Some(3), Some(30)] {
            let case = format!("hint: {late_hint}, head: {late_head}, {n:?} rows in the new table");
            let (lake, store) = faulty_lake();
            table_with(&lake, opts(), 0..5).await;
            crate::flush().await;
            let storage = lake.storage();
            let (hint, head) = (hint_uri(LOCATION), head_uri(LOCATION));
            let (old_hint, old_head) = (storage.read(&hint).await.unwrap(), storage.read(&head).await.unwrap());
            reopen(&store).drop_table("iot.r").await.unwrap();
            let new = match n {
                Some(n) => {
                    let new = table_with(&reopen(&store), expiring(1), 200..200 + n).await;
                    Some(if n > 20 { expire(&new).await } else { new })
                }
                None => None,
            };
            crate::flush().await;
            if late_hint {
                storage.write(&hint, old_hint).await.unwrap();
            }
            if late_head {
                storage.write(&head, old_head).await.unwrap();
            }
            let (Some(new), Some(n)) = (new, n) else {
                nothing_there(&store).await;
                continue;
            };
            there(&store, &new, &case).await;
            assert_eq!(devices(&store).await, rows(200..200 + n), "{case}");
            // The next commit puts them right.
            let new = append(&reopen(&store).table("iot.r").await.unwrap(), 300).await.unwrap();
            crate::flush().await;
            assert_eq!(super::super::parse_hint(&storage.read(&hint).await.unwrap()), Some(new.version()), "{case}");
            assert_eq!(crate::head::stored_version(&new).await.unwrap(), Some(new.version()), "{case}");
        }
    }
}

/// A table was dropped without a marker, and the next one gets to the number of its last version. The head of
/// that version, written after the files were deleted, is another table's, so the commit replaces it.
#[tokio::test]
async fn a_late_head_of_the_same_version() {
    let (lake, store) = faulty_lake();
    table_with(&lake, opts(), 0..5).await;
    crate::flush().await;
    let (storage, head) = (lake.storage(), head_uri(LOCATION));
    let old_head = storage.read(&head).await.unwrap();
    drop_without_a_marker(&reopen(&store)).await;
    let new = table_with(&reopen(&store), opts(), 200..204).await;
    crate::flush().await;
    storage.write(&head, old_head.clone()).await.unwrap();
    assert_eq!(devices(&store).await, rows(200..204), "the old version's file isn't there");

    let new = append(&new, 300).await.unwrap();
    assert_eq!(new.version(), 6);
    crate::flush().await;
    let stored = crate::head::read(&reopen(&store), new.name(), LOCATION).await.unwrap().unwrap();
    assert_eq!((stored.version(), stored.metadata().uuid()), (6, new.metadata().uuid()));
    assert_eq!(devices(&store).await, rows((200..204).chain(300..301)));

    // A process that opens the table by such a head writes nothing, and then gets to the newest version.
    storage.write(&head, old_head).await.unwrap();
    let lake = reopen(&store);
    let opened = lake.table("iot.r").await.unwrap();
    assert_ne!(opened.metadata().uuid(), new.metadata().uuid());
    let first = append(&opened, 400).await.map(|t| t.version());
    assert!(matches!(&first, Err(Error::Conflict(e)) if e.contains("load it again")), "{first:?}");
    let stored = crate::head::read(&reopen(&store), new.name(), LOCATION).await.unwrap().unwrap();
    assert_eq!((stored.version(), stored.metadata().uuid()), (6, new.metadata().uuid()), "it has the right head now");
    assert_eq!(append(&lake.table("iot.r").await.unwrap(), 401).await.unwrap().version(), 7);
    crate::flush().await;
    assert_eq!(devices(&store).await, rows((200..204).chain(300..301).chain(401..402)));
}

/// The head of a dropped table can have a higher version than the next one, if the drop left no marker. Its metadata
/// file is gone, or still there and passed over. Either way the next commit replaces the head: readers that don't list
/// the files would go on reading the old table.
#[tokio::test]
async fn a_late_head_of_a_higher_version() {
    for file_left in [false, true] {
        let (lake, store) = faulty_lake();
        table_with(&lake, opts(), 0..5).await;
        crate::flush().await;
        let (storage, head, file) = (lake.storage(), head_uri(LOCATION), metadata_uri(LOCATION, 6));
        let (old_head, old_file) = (storage.read(&head).await.unwrap(), storage.read(&file).await.unwrap());
        drop_without_a_marker(&reopen(&store)).await;
        let new = table_with(&reopen(&store), opts(), 200..202).await;
        crate::flush().await;
        storage.write(&head, old_head).await.unwrap();
        if file_left {
            storage.write(&file, old_file).await.unwrap();
        }

        let new = append(&new, 300).await.unwrap();
        assert_eq!(new.version(), 4);
        crate::flush().await;
        let stored = crate::head::read(&reopen(&store), new.name(), LOCATION).await.unwrap().unwrap();
        assert_eq!((stored.version(), stored.metadata().uuid()), (4, new.metadata().uuid()), "{file_left}");
        assert_eq!(devices(&store).await, rows((200..202).chain(300..301)), "{file_left}");
    }
}

/// The other way round: a process that wrote the last version of a dropped table comes to its head only when the next
/// table is there, with a higher version. That one's head stays.
#[tokio::test]
async fn a_dropped_table_does_not_replace_the_head_of_the_next_one() {
    for marker in [true, false] {
        let (lake, store) = faulty_lake();
        let old = table_with(&lake, opts(), 0..5).await;
        crate::flush().await;
        if marker {
            reopen(&store).drop_table("iot.r").await.unwrap();
        } else {
            drop_without_a_marker(&reopen(&store)).await;
        }
        let new = table_with(&reopen(&store), opts(), 200..208).await;
        crate::flush().await;
        assert!(new.version() > old.version());

        crate::head::write(&old).await.unwrap();
        let stored = crate::head::read(&reopen(&store), new.name(), LOCATION).await.unwrap().unwrap();
        assert_eq!((stored.version(), stored.metadata().uuid()), (new.version(), new.metadata().uuid()), "{marker}");
    }
}

/// Expiry deletes many versions with one request, in no order that is known. So the version of a head can be gone while
/// an older one is still there. No table was dropped then, and the slow writer of the older one leaves the head.
#[tokio::test]
async fn a_slow_writer_keeps_a_head_whose_version_has_expired() {
    let (lake, store) = faulty_lake();
    let slow = table_with(&lake, opts(), 0..4).await;
    crate::flush().await;
    let mut newest = reopen(&store).table("iot.r").await.unwrap();
    let mut heads = vec![];
    for i in 4..11 {
        newest = append(&newest, i).await.unwrap();
        crate::flush().await;
        heads.push((newest.version(), lake.storage().read(&head_uri(LOCATION)).await.unwrap()));
    }
    let (version, head) = heads.swap_remove(3);
    assert_eq!((slow.version(), version, newest.version()), (5, 9, 12));
    lake.storage().write(&head_uri(LOCATION), head).await.unwrap();
    lake.storage().delete(&metadata_uri(LOCATION, version)).await.unwrap();

    crate::head::write(&slow).await.unwrap();
    assert_eq!(crate::head::stored_version(&slow).await.unwrap(), Some(version));
}

/// A table with version 6 (rows 0 to 4) and a writer that has it open is dropped without a marker, and created
/// again with rows 200 to 200 + `n`. The writer puts its next version, and stops before the check.
async fn below_a_leftover(o: TableOptions, n: i32) -> (Arc<FaultyStore>, Table) {
    let (lake, store) = faulty_lake();
    let old = table_with(&lake, o.clone(), 0..5).await;
    crate::flush().await;
    let (mut put, mut new) = (store.hold(Op::Put, "/v7.metadata.json"), None);
    stopped_append(&old, 5, async {
        put.arrived().await;
        drop_without_a_marker(&reopen(&store)).await;
        new = Some(table_with(&reopen(&store), o, 200..200 + n).await);
        crate::flush().await;
        let mut listing = store.hold(Op::List, "iot/r/metadata");
        put.release();
        listing.arrived().await;
    })
    .await;
    (store, new.unwrap())
}

/// Timelake 0.7.0, other engines, and deleting the files leave no marker. What a writer of the old table puts
/// above the new one's versions is passed over, as long as no other version is right before it.
#[tokio::test]
async fn a_file_above_a_table_that_was_dropped_without_a_marker() {
    for n in [0, 3] {
        let (store, mut new) = below_a_leftover(opts(), n).await;
        assert!(versions(&store).await.contains(&7));
        there(&store, &new, "below the file").await;
        // The hint of a Timelake that doesn't check its commits.
        new.lake().storage().write(&hint_uri(LOCATION), Bytes::from("7")).await.unwrap();
        there(&store, &new, "below the file, with its hint").await;
        for i in 300..304 - n {
            new = append(&new, i).await.unwrap();
        }
        assert_eq!(new.version(), 5);
        // The version right before it is there, but for others the file is the newest version now. Nothing is
        // deleted, and the error says what to do.
        let error = append(&new, 400).await.unwrap_err();
        assert!(matches!(error, Error::CommitUnknown(_)), "{error}");
        let error = error.to_string();
        assert!(error.contains("/metadata/v7.metadata.json is of another table"), "{error}");
        assert!(error.contains("delete this file and the other metadata files with its table-uuid by hand"), "{error}");
        assert_eq!(versions(&store).await, (1..=7).collect::<Vec<_>>());
        new.lake().storage().delete(&metadata_uri(LOCATION, 7)).await.unwrap();
        append(&new.refresh().await.unwrap(), 401).await.unwrap();
        assert_eq!(devices(&store).await, rows((200..200 + n).chain(300..304 - n).chain(400..402)));
    }
}

/// The same file right above the new table's newest version hides it. A writer that has the new table open says so, and
/// one whose commit is on its way at that moment deletes neither the file nor its own version.
#[tokio::test]
async fn a_file_right_above_such_a_table_hides_it() {
    let (store, new) = below_a_leftover(opts(), 5).await;
    assert_eq!(new.version(), 6);
    let opened = crate::head::read(&reopen(&store), new.name(), LOCATION).await.unwrap().unwrap();
    let paths = store.paths().await;
    for table in [&new, &opened] {
        let error = append(table, 300).await.unwrap_err();
        assert!(matches!(&error, Error::Conflict(e) if e.contains("v7.metadata.json is of another table")), "{error}");
        assert_eq!(store.paths().await, paths);
    }
    // Dropping what is there makes the name free again.
    reopen(&store).drop_table("iot.r").await.unwrap();
    assert_eq!(files(&store).await.len(), 2);
    assert_eq!(recreate_with(&store, opts(), 1).await.version(), 10);

    let (lake, store) = faulty_lake();
    let old = table_with(&lake, opts(), 0..5).await;
    let old_file = lake.storage().read(&metadata_uri(LOCATION, 6)).await.unwrap();
    drop_without_a_marker(&reopen(&store)).await;
    let new = table_with(&reopen(&store), opts(), 200..203).await;
    let mut listing = store.hold(Op::List, "iot/r/metadata");
    let (appended, ()) = tokio::join!(append(&new, 300), async {
        listing.arrived().await;
        lake.storage().write(&metadata_uri(LOCATION, 6), old_file).await.unwrap();
        listing.release();
    });
    assert!(matches!(&appended, Err(Error::CommitUnknown(e)) if e.contains("/v6.metadata.json is of another table")));
    assert_eq!(versions(&store).await, (1..=6).collect::<Vec<_>>());
    lake.storage().delete(&metadata_uri(LOCATION, 6)).await.unwrap();
    assert_eq!(devices(&store).await, rows((200..203).chain(300..301)), "the append is there");
    assert!(matches!(append(&old, 6).await, Err(Error::Conflict(_) | Error::CommitUnknown(_))));
}

/// Beside its versions, a table can be listed by the size of its newest metadata file: only one as small
/// as a marker is read.
#[tokio::test]
async fn listing_tables_reads_only_markers() {
    let (lake, store) = faulty_lake();
    for name in ["iot.a", "iot.b", "iot.c"] {
        lake.create_table(name, &schema(), opts()).await.unwrap();
    }
    lake.drop_table("iot.b").await.unwrap();
    crate::flush().await;
    let read = store.gets();
    let tables = reopen(&store).tables("iot").await.unwrap();
    assert_eq!(tables.iter().map(|t| t.name().to_string()).collect::<Vec<_>>(), ["a", "c"]);
    assert_eq!(store.read()[read..], ["wh/iot/b/metadata/v2.metadata.json"]);
}
