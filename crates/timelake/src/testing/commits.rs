//! Tables with some commits, and what other processes do to them meanwhile: for the tests of commits,
//! and of creating and dropping tables.

use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iceberg::spec::{SnapshotReference, SnapshotRetention};
use timelake_format::layout::{expired_files_due, expired_files_uri};
use timelake_format::property;

use super::{FaultyStore, T0, batch, no_maintenance, opts, reopen, schema};
use crate::commit::publish_retrying;
use crate::error::Result;
use crate::{Lake, MaintainOptions, Session, Table, TableOptions};

/// A table that expires all but its newest `min_snapshots` snapshots at every maintenance.
pub(crate) fn expiring(min_snapshots: usize) -> TableOptions {
    let mut o = opts();
    o.properties.insert(property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(property::MIN_SNAPSHOTS.into(), min_snapshots.to_string());
    o
}

/// Appends row `i`, by itself.
pub(crate) async fn append(table: &Table, i: i32) -> Result<Table> {
    let rows = [batch(&[(T0 + i64::from(i), i, f64::from(i))])];
    Ok(table.append(&rows, no_maintenance()).await?.0)
}

/// Creates `iot.r` with one append per row of `rows`.
pub(crate) async fn table_with(lake: &Lake, o: TableOptions, rows: Range<i32>) -> Table {
    let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
    for i in rows {
        t = append(&t, i).await.unwrap();
    }
    t
}

/// Tags the current snapshot, as another engine would.
pub(crate) async fn tag(table: &Table, name: &str) -> Table {
    let name = name.to_string();
    let tagged = publish_retrying(table, move |base| {
        let name = name.clone();
        async move {
            let snapshot = base.metadata().current_snapshot_id().unwrap();
            let reference = SnapshotReference::new(snapshot, SnapshotRetention::Tag { max_ref_age_ms: None });
            Ok(Some((base.next_metadata().set_ref(&name, reference)?.build()?.metadata, None, ())))
        }
        .boxed()
    });
    tagged.await.unwrap().0
}

pub(crate) async fn expire(table: &Table) -> Table {
    let only = MaintainOptions { compact: false, retention: false, index: false, ..MaintainOptions::default() };
    table.maintain(only).await.unwrap().0
}

/// What another process does while the test's writer stands still: appends rows 100 to 129 and
/// expires, so that versions the writer knows are deleted.
pub(crate) async fn thirty_more(store: &Arc<FaultyStore>) -> Table {
    more(store, 30).await
}

/// The same, with `n` rows from 100 on.
pub(crate) async fn more(store: &Arc<FaultyStore>, n: i32) -> Table {
    let mut t = reopen(store).table("iot.r").await.unwrap();
    for i in 100..100 + n {
        t = append(&t, i).await.unwrap();
    }
    let t = expire(&t).await;
    crate::flush().await;
    t
}

/// Drops `iot.r` in another process and creates it again, with rows 200 to 200 + `n`.
pub(crate) async fn recreate(store: &Arc<FaultyStore>, n: i32) -> Table {
    recreate_with(store, opts(), n).await
}

pub(crate) async fn recreate_with(store: &Arc<FaultyStore>, o: TableOptions, n: i32) -> Table {
    let lake = reopen(store);
    lake.drop_table("iot.r").await.unwrap();
    let t = table_with(&lake, o, 200..200 + n).await;
    crate::flush().await;
    t
}

/// Deletes every file of `iot.r`, as Timelake 0.7.0 drops a table, or somebody does by hand.
pub(crate) async fn drop_without_a_marker(lake: &Lake) {
    crate::flush().await;
    let files = lake.storage().list(&format!("{}/iot/r", lake.location())).await.unwrap();
    lake.storage().delete_many(files.into_iter().map(|file| file.uri).collect()).await.unwrap();
}

/// Lets the time of every list of expired files come.
pub(crate) async fn make_lists_due(lake: &Lake, location: &str) {
    let storage = lake.storage();
    for (i, o) in storage.list(location).await.unwrap().iter().enumerate() {
        if expired_files_due(&o.uri).is_some_and(|due| due > 1000) {
            let list = storage.read(&o.uri).await.unwrap();
            storage.write(&expired_files_uri(location, 1, format!("due-{i}")), list).await.unwrap();
            storage.delete(&o.uri).await.unwrap();
        }
    }
}

/// The `device` of every row, as a new process reads them. The files have no row twice.
pub(crate) async fn devices(store: &Arc<FaultyStore>) -> Vec<i32> {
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

pub(crate) fn rows(values: impl Iterator<Item = i32>) -> Vec<i32> {
    values.collect()
}

/// The versions whose metadata files are there.
pub(crate) async fn versions(store: &Arc<FaultyStore>) -> Vec<u64> {
    reopen(store).listed_versions("memory://test/wh/iot/r").await.unwrap().into_keys().collect()
}

/// Stops an append of row `i` (a crash, or a caller that gave up) once `until` is done.
pub(crate) fn stopped_append<'a>(
    table: &'a Table,
    i: i32,
    until: impl Future<Output = ()> + 'a,
) -> LocalBoxFuture<'a, ()> {
    let stopped = async move {
        tokio::select! {
            appended = append(table, i) => panic!("{appended:?}"),
            () = until => {}
        }
    };
    stopped.boxed_local()
}
