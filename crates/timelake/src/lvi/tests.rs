//! A table whose index was deleted by another program: Iceberg's metadata doesn't name it, so one that removes orphan
//! files takes it, and the head.

use std::sync::Arc;

use crate::testing::commits::{append, devices, rows, table_with};
use crate::testing::{FaultyStore, answer, faulty_lake, opts, reopen};
use crate::{MaintainOptions, Session, Table, UpgradeOptions};

/// A table with five devices, whose index is gone, and its head too if `head`.
async fn without_index(head: bool) -> (Arc<FaultyStore>, Table) {
    let (lake, store) = faulty_lake();
    let t = table_with(&lake, opts(), 0..5).await;
    crate::flush().await;
    let storage = lake.storage();
    storage.delete(&t.last_value_index().unwrap()).await.unwrap();
    if head {
        storage.delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
    }
    let t = reopen(&store).table("iot.r").await.unwrap();
    (store, t)
}

/// How many devices a query for the newest row of each finds.
async fn latest(store: &Arc<FaultyStore>) -> String {
    let query = "SELECT count(*) FROM (SELECT device, last_value(value ORDER BY time) FROM iot.r GROUP BY device)";
    answer(&Session::new(reopen(store)), query).await.unwrap()
}

#[tokio::test]
async fn appends_go_on_without_a_deleted_index() {
    for head in [true, false] {
        let (store, t) = without_index(head).await;
        let t = append(&t, 5).await.unwrap();
        assert_eq!(devices(&store).await, rows(0..6), "head gone: {head}");
        // One with the new row alone would leave out the others.
        assert_eq!(t.last_value_index().is_some(), !head, "head gone: {head}");
        assert!(latest(&store).await.contains('6'), "head gone: {head}");
        append(&t, 6).await.unwrap();
        assert_eq!(devices(&store).await, rows(0..7), "head gone: {head}");
    }
}

#[tokio::test]
async fn maintenance_and_upgrades_build_a_deleted_index() {
    for (upgrade, appended) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("upgrade: {upgrade}, after an append: {appended}");
        let (store, mut t) = without_index(true).await;
        if appended {
            t = append(&t, 5).await.unwrap();
        }
        let t = if upgrade {
            t.upgrade(&UpgradeOptions::default()).await.unwrap().0
        } else {
            t.maintain(MaintainOptions::default()).await.unwrap().0
        };
        crate::flush().await;
        let index = super::read(&reopen(&store).table("iot.r").await.unwrap(), &t.last_value_index().unwrap()).await;
        assert_eq!(index.unwrap().num_rows(), if appended { 6 } else { 5 }, "{case}");
        append(&t, 7).await.unwrap();
        assert!(latest(&store).await.contains(if appended { '7' } else { '6' }), "{case}");
    }
}
