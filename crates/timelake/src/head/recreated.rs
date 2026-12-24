//! What a process writes for its last commit after another one dropped the table: the version hint and
//! the head. They land beside the table created in its place, and must not hide it.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::RecordBatch;
use bytes::Bytes;
use timelake_format::head::{ArrowCodec, METADATA_ETAG_KEY, TABLE_UUID_KEY, encode};
use timelake_format::property;

use super::*;
use crate::testing::{
    FaultyStore, Op, T0, answer, batch, faulty_lake, no_maintenance, opts, reopen, reopen_hint_lookup, reopen_unlisted,
    schema,
};
use crate::{MaintainOptions, Session, TableOptions};

/// Appends of the dropped table: its last version is one more.
const OLD: i32 = 8;

/// Appends one row per device in `devices`.
async fn append(mut table: Table, devices: std::ops::Range<i32>) -> Table {
    for d in devices {
        table = table.append(&[batch(&[(T0 + i64::from(d), d, f64::from(d))])], no_maintenance()).await.unwrap().0;
    }
    table
}

async fn create(lake: &Lake) -> Table {
    let mut o = opts();
    o.properties.insert(property::SNAPSHOT_RETENTION.into(), "0s".into());
    o.properties.insert(property::MIN_SNAPSHOTS.into(), "1".into());
    lake.create_table("iot.r", &schema(), o).await.unwrap()
}

/// What the last writer of a dropped table has still to write.
struct Late {
    hint: Bytes,
    head: Bytes,
}

/// `head` as Timelake 0.7.0 writes it: without the table's id and the `ETag`.
fn plain(head: &[u8]) -> Bytes {
    let header = Header::parse(head).unwrap();
    let mut doc = ArrowCodec.decode(header.body).unwrap();
    doc.properties.retain(|key, _| key != TABLE_UUID_KEY && key != METADATA_ETAG_KEY);
    Bytes::from(encode(header.version, &ArrowCodec, &doc).unwrap())
}

/// Replaces the head of `iot.r` with one of Timelake 0.7.0.
pub(super) async fn without_identity(store: &Arc<FaultyStore>) {
    let lake = reopen(store);
    let uri = head_uri(&lake.table_location(&"iot.r".try_into().unwrap()));
    let head = lake.storage().read(&uri).await.unwrap();
    lake.storage().write(&uri, plain(&head)).await.unwrap();
}

/// `iot.r` with [`OLD`] rows, dropped, and created again with `new` rows, from 100 on.
async fn recreated(new: i32) -> (Arc<FaultyStore>, Table, Late) {
    let (lake, store) = faulty_lake();
    let old = append(create(&lake).await, 0..OLD).await;
    crate::flush().await;
    let read = async |uri: String| lake.storage().read(&uri).await.unwrap();
    let (hint, head) = (read(hint_uri(old.location())).await, read(head_uri(old.location())).await);
    let late = Late { hint, head };
    let other = reopen(&store);
    other.drop_table("iot.r").await.unwrap();
    let mut table = append(create(&other).await, 100..100 + new).await;
    if new > 30 {
        let only = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
        table = table.maintain(only).await.unwrap().0;
    }
    crate::flush().await;
    (store, table, late)
}

async fn write(table: &Table, uri: String, bytes: Bytes) {
    table.lake().storage().write(&uri, bytes).await.unwrap();
}

type Open = fn(&Arc<FaultyStore>) -> Lake;

/// How a process finds the newest version.
const LOOKUPS: [(&str, Open); 3] = [("list", reopen), ("hint", reopen_hint_lookup), ("no listing", reopen_unlisted)];

/// Every new process, however it finds the newest version, reads `table`'s newest version, the
/// first time and after that.
async fn assert_found(store: &Arc<FaultyStore>, table: &Table, rows: i32, case: &str) {
    for (lookup, open) in LOOKUPS {
        let case = format!("{case}, lookup: {lookup}");
        let found = open(store).table("iot.r").await.unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_eq!((found.id(), found.version()), (table.id(), table.version()), "{case}");
        let s = Session::new(open(store));
        s.sql("SET timelake.version_check_interval = '0s'").await.unwrap();
        for _ in 0..2 {
            let all = answer(&s, "SELECT count(*) AS n, min(device) AS first FROM iot.r").await.unwrap();
            let first = if rows == 0 { String::new() } else { "100".into() };
            assert_eq!(cells(&all), [rows.to_string(), first.clone()], "{case}");
            let latest = s.latest("iot.r").await.unwrap().collect().await.unwrap();
            assert_eq!(
                latest.iter().map(RecordBatch::num_rows).sum::<usize>(),
                usize::try_from(rows).unwrap(),
                "{case}"
            );
        }
    }
}

/// The cells of a text table's only row.
fn cells(table: &str) -> Vec<String> {
    let row = table.lines().nth(3).unwrap();
    row.trim_matches('|').split('|').map(|cell| cell.trim().to_string()).collect()
}

/// The new table is found with fewer versions than the old one had, as many, and more, and after its
/// own version of that number has expired. The next commit writes its own hint and head.
#[tokio::test]
async fn a_late_hint_or_head_does_not_hide_the_table() {
    for new in [0, 5, OLD - 1, OLD, OLD + 1, 20, 40] {
        for (hint, head, of_0_7) in
            [(true, false, false), (false, true, false), (false, true, true), (true, true, false), (true, true, true)]
        {
            let case = format!("{new} rows, late hint: {hint}, head: {head}, of 0.7.0: {of_0_7}");
            let (store, table, late) = recreated(new).await;
            if hint {
                write(&table, hint_uri(table.location()), late.hint.clone()).await;
            }
            if head {
                let bytes = if of_0_7 { plain(&late.head) } else { late.head.clone() };
                write(&table, head_uri(table.location()), bytes).await;
            }
            let expired = table.version() > 30;
            if !(expired && hint && head) {
                assert_found(&store, &table, new, &case).await;
            }
            let known = if expired { table } else { reopen(&store).table("iot.r").await.unwrap() };
            let table = append(known, 100 + new..101 + new).await;
            crate::flush().await;
            let storage = table.lake().storage();
            let stored = storage.read(&head_uri(table.location())).await.unwrap();
            assert_eq!(Header::parse(&stored).unwrap().version, table.version(), "{case}");
            assert_eq!(table.owns(&metadata(&stored)), Some(true), "{case}");
            let hint = storage.read(&hint_uri(table.location())).await.unwrap();
            assert_eq!(hint, table.version().to_string().as_bytes(), "{case}");
            assert_found(&store, &table, new + 1, &format!("{case}, one commit later")).await;
        }
    }
}

/// The metadata in a stored head.
fn metadata(head: &[u8]) -> Vec<u8> {
    Contents::decode(head, timelake_format::head::built_in).unwrap().metadata_json.into_bytes()
}

/// Neither the hint nor the head is written once the table is gone. If the drop comes between the
/// look and the write, the hint lands late, and the head doesn't, as the stored one has changed.
#[tokio::test]
async fn a_writer_of_a_dropped_table_writes_neither() {
    for (op, what) in [(Op::Get, "timelake-head"), (Op::Put, "version-hint"), (Op::Put, "timelake-head")] {
        for new in [0, 5, OLD, 20] {
            let case = format!("{what}, {new} rows");
            let (lake, store) = faulty_lake();
            let old = append(create(&lake).await, 0..OLD - 1).await;
            crate::flush().await;
            let mut held = store.hold(op, what);
            append(old, OLD - 1..OLD).await;
            held.arrived().await;
            // The drop waits for this process's own background writes, so they are counted from here.
            let other = reopen(&store);
            let uris = other.storage().list("memory://test/wh/iot/r").await.unwrap().into_iter().map(|o| o.uri);
            other.storage().delete_many(uris.collect()).await.unwrap();
            let table = other.create_table("iot.r", &schema(), TableOptions { ..opts() }).await.unwrap();
            let table = append(table, 100..100 + new).await;
            held.release();
            crate::flush().await;
            let stored = other.storage().read(&head_uri(table.location())).await.unwrap();
            assert_eq!(table.owns(&metadata(&stored)), Some(true), "{case}");
            assert_found(&store, &table, new, &case).await;
        }
    }
}

/// A hint written after the drop doesn't keep a table from being created.
#[tokio::test]
async fn a_table_is_created_beside_a_late_hint() {
    let (store, table, late) = recreated(0).await;
    let other = reopen(&store);
    other.drop_table("iot.r").await.unwrap();
    write(&table, hint_uri(table.location()), late.hint).await;
    write(&table, head_uri(table.location()), late.head).await;
    assert!(matches!(other.table("iot.r").await, Err(crate::Error::NotFound(_))));
    let table = append(create(&other).await, 100..103).await;
    crate::flush().await;
    assert_found(&store, &table, 3, "created after the hint").await;
}

/// A process that knows the old table finds the columns of the new one at its second query.
#[tokio::test]
async fn a_known_table_with_another_schema_is_found() {
    use arrow::datatypes::{DataType, Field, Schema};

    let (lake, store) = faulty_lake();
    append(create(&lake).await, 0..OLD).await;
    crate::flush().await;
    let s = Session::new(reopen(&store));
    s.sql("SET timelake.version_check_interval = '0s'").await.unwrap();
    answer(&s, "SELECT count(*) FROM iot.r").await.unwrap();
    let other = reopen(&store);
    other.drop_table("iot.r").await.unwrap();
    let mut fields: Vec<_> = schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("volts", DataType::Float64, true)));
    other.create_table("iot.r", &Schema::new(fields), opts()).await.unwrap();
    crate::flush().await;
    let first = answer(&s, "SELECT volts FROM iot.r").await;
    assert!(first.is_err(), "planned with the old schema: {first:?}");
    // The first query's check loads the new table.
    for _ in 0..100 {
        if answer(&s, "SELECT volts FROM iot.r").await.is_ok() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the new table's column is never found");
}

/// A head's `ETag` tells whether it is the current version's, without reading the metadata file.
#[tokio::test]
async fn a_head_names_its_metadata_file() {
    let (lake, store) = faulty_lake();
    let t = append(create(&lake).await, 0..2).await;
    crate::flush().await;
    for open in [reopen, reopen_hint_lookup] {
        let found = open(&store).table("iot.r").await.unwrap();
        assert!(found.e_tag().is_known());
        assert_eq!(found.e_tag(), t.e_tag());
    }
    let numbers: BTreeSet<u64> = lake.listed_versions(t.location()).await.unwrap().into_keys().collect();
    assert_eq!(numbers, BTreeSet::from([1, 2, 3]));
}
