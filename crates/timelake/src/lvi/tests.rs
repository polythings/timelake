//! A table whose index was deleted by another program: Iceberg's metadata doesn't name it, so one that removes orphan
//! files takes it, and the head (#555).

use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Float64Type;
use timelake_format::commit::MAX_ATTEMPTS;

use crate::query::QueryResult;
use crate::testing::commits::{append, devices, rows, table_with};
use crate::testing::{FaultyStore, Op, T0, append_without_index, batch, faulty_lake, no_maintenance, opts, reopen};
use crate::{MaintainOptions, MaintainReport, Session, Table, UpgradeOptions, property};

/// A table with a row of each of five devices.
async fn table() -> (Arc<FaultyStore>, Table) {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, opts(), 0..5).await;
    crate::flush().await;
    (store, t)
}

/// Deletes the index of `t`, and the head if `head`. Returns the table as another process finds it.
async fn delete_index(store: &Arc<FaultyStore>, t: &Table, head: bool) -> Table {
    let lake = reopen(store);
    lake.storage().delete(&t.last_value_index().unwrap()).await.unwrap();
    if head {
        lake.storage().delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
    }
    reopen(store).table("iot.r").await.unwrap()
}

async fn without_index() -> (Arc<FaultyStore>, Table) {
    let (store, t) = table().await;
    let t = delete_index(&store, &t, true).await;
    (store, t)
}

/// The newest value of each device from 0 on, as a new process reads it in each way that takes the index if there is one.
/// `indexed` says whether it does.
async fn latest(store: &Arc<FaultyStore>, indexed: bool) -> Vec<f64> {
    let session = || Session::new(reopen(store));
    let read = |found: QueryResult| {
        assert_eq!(found.stats.scan.files == 0, indexed, "{:?}", found.stats.scan);
        let mut rows: Vec<_> = found.batches.iter().flat_map(by_device).collect();
        rows.sort_by_key(|(device, _)| *device);
        rows
    };
    let all = read(session().latest_with_stats("iot.r").await.unwrap());
    let numbered = "SELECT *, row_number() OVER (PARTITION BY device ORDER BY time DESC) AS n FROM iot.r";
    let numbered = format!("SELECT time, device, value FROM ({numbered}) WHERE n = 1");
    assert_eq!(read(session().sql_with_stats(&numbered).await.unwrap()), all);
    for (i, (device, value)) in all.iter().enumerate() {
        assert_eq!(usize::try_from(*device).unwrap(), i);
        let one = format!("SELECT * FROM iot.r WHERE device = {device} ORDER BY time DESC LIMIT 1");
        assert_eq!(read(session().sql_with_stats(&one).await.unwrap()), [(*device, *value)]);
    }
    all.into_iter().map(|(_, value)| value).collect()
}

fn by_device(rows: &RecordBatch) -> Vec<(i32, f64)> {
    let devices = rows.column_by_name("device").unwrap().as_primitive::<arrow::datatypes::Int32Type>().values();
    let values = rows.column_by_name("value").unwrap().as_primitive::<Float64Type>().values();
    devices.iter().copied().zip(values.iter().copied()).collect()
}

async fn maintain(t: &Table) -> (Table, MaintainReport) {
    let done = t.maintain(MaintainOptions::default()).await.unwrap();
    crate::flush().await;
    done
}

/// What is left of the head when a program deletes the index.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Head {
    /// It has the index inline.
    WithIndex,
    /// The index didn't fit, so it is only named.
    WithoutIndex,
    Gone,
}

/// Until the next append, a new process finds the index in the head, or reads the data files. An append goes on from the
/// index in the head, and otherwise says that it is gone.
#[tokio::test]
async fn appends_go_on_without_a_deleted_index() {
    for head in [Head::WithIndex, Head::WithoutIndex, Head::Gone] {
        let (lake, store) = faulty_lake();
        let mut options = opts();
        if head == Head::WithoutIndex {
            options.properties.insert(property::HEAD_INLINE_BYTES.into(), "0".into());
        }
        let t = table_with(&lake, options, 0..5).await;
        crate::flush().await;
        let before = latest(&store, true).await;
        let t = delete_index(&store, &t, head == Head::Gone).await;
        let gone = head != Head::WithIndex;
        assert_eq!(latest(&store, !gone).await, before, "{head:?}");
        let (t, first) = t.append(&[batch(&[(T0 + 9, 5, 9.0)])], no_maintenance()).await.unwrap();
        assert_eq!(devices(&store).await, rows(0..6), "{head:?}");
        // One with the new row alone would leave out the others.
        assert_eq!((t.last_value_index().is_none(), first.commit.index_deleted), (gone, gone), "{head:?}");
        let (_, second) = t.append(&[batch(&[(T0 + 9, 0, 8.0)])], no_maintenance()).await.unwrap();
        assert!(!second.commit.index_deleted, "it is said once");
        crate::flush().await;
        let expected = [&[8.0], &before[1..], &[9.0]].concat();
        assert_eq!(latest(&store, !gone).await, expected, "{head:?}");
    }
}

/// If the table has gone on, the index is gone since it expired. Then the append extends that of the newest version.
#[tokio::test]
async fn an_append_extends_the_newest_index_if_its_own_has_expired() {
    let (lake, store) = faulty_lake();
    let mut options = crate::testing::commits::expiring(1);
    options.properties.insert(property::EXPIRED_FILE_RETENTION.into(), "0s".into());
    let first = table_with(&lake, options, 0..5).await;
    crate::flush().await;
    let storage = lake.storage();
    storage.delete(&timelake_format::layout::head_uri(first.location())).await.unwrap();
    let held = reopen(&store).table("iot.r").await.unwrap();
    let newest = append(&reopen(&store).table("iot.r").await.unwrap(), 5).await.unwrap();
    crate::testing::commits::expire(&newest).await;
    crate::flush().await;
    assert!(!storage.exists(&held.last_value_index().unwrap()).await.unwrap());
    let (t, report) = held.append(&[batch(&[(T0 + 9, 6, 9.0)])], no_maintenance()).await.unwrap();
    crate::flush().await;
    assert!(t.last_value_index().is_some() && !report.commit.index_deleted);
    assert_eq!(latest(&store, true).await.len(), 7);
}

#[tokio::test]
async fn maintenance_and_upgrades_build_an_index_that_is_missing() {
    for (upgrade, appended) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("upgrade: {upgrade}, after an append: {appended}");
        let (store, mut t) = without_index().await;
        if appended {
            t = append(&t, 5).await.unwrap();
        }
        let info = t.info().await.unwrap();
        assert!(
            info.last_value_index.is_none() && info.warnings[0].contains("`timelake maintain`"),
            "{case}: {info:?}"
        );
        let without = latest(&store, false).await;
        let t = if upgrade {
            t.upgrade(&UpgradeOptions::default()).await.unwrap().0
        } else {
            let (t, report) = maintain(&t).await;
            assert!(report.index_built && report.index_bytes_read > 0 && !report.is_noop(), "{case}: {report:?}");
            t
        };
        crate::flush().await;
        assert_eq!(latest(&store, true).await, without, "{case}");
        assert_eq!(t.info().await.unwrap().warnings, Vec::<String>::new(), "{case}");
        let (again, report) = maintain(&t).await;
        assert!(!report.index_built && report.index_bytes_read == 0 && again.version() == t.version(), "{case}");
        // It goes on from there.
        append(&t, i32::try_from(without.len()).unwrap()).await.unwrap();
        crate::flush().await;
        assert_eq!(latest(&store, true).await.len(), without.len() + 1, "{case}");
    }
}

/// While the index is built, others append: a newer row of a device, one of a new device, and one that arrives late. The
/// index has them all, or it wouldn't be the table's.
#[tokio::test]
async fn an_index_that_is_outdated_when_it_is_built_is_brought_up_to_date() {
    for others in 1..=3 {
        let (store, t) = without_index().await;
        let mut held = store.hold(Op::Put, &format!("/v{}.metadata.json", t.version() + 1));
        let only = MaintainOptions { compact: false, retention: false, expire: false, ..MaintainOptions::default() };
        let building = tokio::spawn(async move { t.maintain(only).await.unwrap().1 });
        held.arrived().await;
        let mut other = reopen(&store).table("iot.r").await.unwrap();
        for row in [(T0 + 90, 1, 90.0), (T0 + 91, 5, 91.0), (T0 - 1, 2, -1.0)].iter().take(others) {
            other = append_without_index(&other, &[batch(&[*row])]).await;
        }
        crate::flush().await;
        held.release();
        assert!(building.await.unwrap().index_built);
        crate::flush().await;
        let indexed = latest(&store, true).await;
        // As the data files have it.
        let newest = reopen(&store).table("iot.r").await.unwrap();
        delete_index(&store, &newest, true).await;
        assert_eq!(latest(&store, false).await, indexed, "{others} others");
        assert_eq!((indexed[1], indexed.len()), (90.0, if others == 1 { 5 } else { 6 }));
    }
}

/// The data files expire before their rows are read, since others have merged them: the index is built from the newest
/// version. If that happens with each of 10 attempts, `maintain` fails, and the table stays without an index.
#[tokio::test]
async fn an_index_is_built_from_the_newest_version_once_files_have_expired() {
    for times in [1, MAX_ATTEMPTS] {
        let (store, t) = table().await;
        let at_once = [
            (property::MIN_SNAPSHOTS, Some("1")),
            (property::MAX_SNAPSHOTS, Some("1")),
            (property::EXPIRED_FILE_RETENTION, Some("off")),
        ];
        let t = t.set_properties(&at_once).await.unwrap();
        crate::flush().await;
        let t = delete_index(&store, &t, true).await;
        let mut held = store.hold(Op::Get, "iot/r/data/");
        let only = MaintainOptions { compact: false, retention: false, expire: false, ..MaintainOptions::default() };
        let building = tokio::spawn(async move { t.maintain(only).await.map(|(_, report)| report.index_built) });
        for i in 0..times {
            held.arrived().await;
            let other = reopen(&store).table("iot.r").await.unwrap();
            let device = i32::try_from(5 + i).unwrap();
            let other = append_without_index(&other, &[batch(&[(T0 + 9, device, 9.0)])]).await;
            let options = MaintainOptions { index: false, ..MaintainOptions::default() };
            let report = other.maintain(options).await.unwrap().1;
            assert!(report.files_rewritten >= 2 && report.objects_deleted >= 2, "{i}: {report:?}");
            crate::flush().await;
            let next = store.hold(Op::Get, "iot/r/data/");
            std::mem::replace(&mut held, next).release();
        }
        held.release();
        let (built, gave_up) = (building.await.unwrap(), times == MAX_ATTEMPTS);
        match &built {
            Ok(built) => assert!(*built && !gave_up),
            Err(e) => assert!(gave_up && e.to_string().contains("gave up after 10 attempts"), "{e}"),
        }
        crate::flush().await;
        assert_eq!(latest(&store, !gave_up).await.len(), 5 + times);
    }
}

/// `index: false` leaves the table without one, and so does the maintenance in an append, which would read all of it.
#[tokio::test]
async fn an_index_is_only_built_if_asked_for() {
    let (store, t) = without_index().await;
    let options = MaintainOptions { index: false, ..MaintainOptions::default() };
    let (t, report) = t.maintain(options).await.unwrap();
    assert!(!report.index_built);
    let t = t.append(&[batch(&[(T0 + 9, 5, 9.0)])], crate::AppendOptions::default()).await.unwrap().0;
    crate::flush().await;
    assert_eq!(t.last_value_index(), None);
    assert_eq!(latest(&store, false).await.len(), 6);
}
