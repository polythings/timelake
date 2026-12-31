//! Writers whose clocks disagree. Iceberg for Java and iceberg-rust refuse a table whose times go back by more than a
//! minute, so no writer may make such a version, and Timelake reads and repairs one that is there.

use std::sync::Arc;

use iceberg::spec::{SnapshotLog, TableMetadata};
use serde_json::Value;
use timelake_format::head::content::HeadBuilder;
use timelake_format::layout::{head_uri, metadata_uri};
use timelake_format::property;
use timelake_format::table::TableState;
use timelake_format::times::is_in_order;

use crate::rollup::meanwhile::{SharedHost, run_with};
use crate::testing::commits::{append, table_with};
use crate::testing::{FaultyStore, Op, answer, change_metadata, faulty_lake, opts, reopen};
use crate::{MaintainOptions, Result, RollupRefresh, Session, Table, TableOptions};

const MINUTE_MS: i64 = 60_000;

/// What the machine whose clock is behind does to the table.
#[derive(Clone, Copy, Debug)]
enum Then {
    Appends,
    SetsAProperty,
    RollsBack,
    /// By the engine, or by the shared writer that the TypeScript client has.
    Expires {
        shared: bool,
    },
    Compacts {
        shared: bool,
    },
}

const ALL: [Then; 7] = [
    Then::Appends,
    Then::SetsAProperty,
    Then::RollsBack,
    Then::Expires { shared: false },
    Then::Expires { shared: true },
    Then::Compacts { shared: false },
    Then::Compacts { shared: true },
];

impl Then {
    async fn happens(self, store: &Arc<FaultyStore>) -> Result<()> {
        let table = reopen(store).table("iot.r").await?;
        let done = match self {
            Self::Appends => append(&table, 9).await.map(|_| ()),
            Self::SetsAProperty => table.set_properties(&[("read_dedup", Some("false"))]).await.map(|_| ()),
            Self::RollsBack => {
                let before = table.metadata().current_snapshot().unwrap().parent_snapshot_id().unwrap();
                table.rollback(before).await.map(|_| ())
            }
            Self::Expires { shared } => {
                run_with(store.clone(), shared, MaintainOptions { expire: true, ..nothing() }).await.map(|_| ())
            }
            Self::Compacts { shared } => {
                run_with(store.clone(), shared, MaintainOptions { compact: true, ..nothing() }).await.map(|_| ())
            }
        };
        crate::flush().await;
        done
    }

    /// The rows of the table afterwards, which had `before`.
    fn rows(self, before: usize) -> usize {
        match self {
            Self::Appends => before + 1,
            Self::RollsBack => before - 1,
            _ => before,
        }
    }
}

/// Maintenance with each step turned off.
fn nothing() -> MaintainOptions {
    MaintainOptions {
        compact: false,
        retention: false,
        expire: false,
        rollups: RollupRefresh::Never,
        index: false,
        ..MaintainOptions::default()
    }
}

/// A table with four rows, of as many appends, that keeps two snapshots.
fn options() -> TableOptions {
    let mut o = opts();
    o.properties.insert(property::MIN_SNAPSHOTS.into(), "1".into());
    o.properties.insert(property::MAX_SNAPSHOTS.into(), "2".into());
    o
}

async fn newest(store: &Arc<FaultyStore>) -> Table {
    crate::flush().await;
    reopen(store).table("iot.r").await.unwrap()
}

/// A process whose clock is `ahead_ms` ahead of this machine's changes the table: a setting or, with `rows`, its newest
/// snapshot is of then.
async fn change_at(store: &Arc<FaultyStore>, ahead_ms: i64, rows: bool) {
    let at: Value = (chrono::Utc::now().timestamp_millis() + ahead_ms).into();
    change_metadata(&newest(store).await, |metadata| {
        metadata["last-updated-ms"] = at.clone();
        let current = metadata["current-snapshot-id"].clone();
        for list in ["snapshots", "snapshot-log"].into_iter().filter(|_| rows) {
            let entries = metadata[list].as_array_mut().unwrap().iter_mut();
            entries.filter(|e| e["snapshot-id"] == current).for_each(|e| e["timestamp-ms"] = at.clone());
        }
    })
    .await;
}

/// The snapshot that Iceberg for Java 1.12 finds for a query as of `at_ms`: of several with one time, the first.
fn found_by_time(metadata: &TableMetadata, at_ms: i64) -> Option<i64> {
    let mut found: Option<&SnapshotLog> = None;
    for entry in metadata.history().iter().filter(|entry| entry.timestamp_ms <= at_ms) {
        if found.is_none_or(|found| found.timestamp_ms < entry.timestamp_ms) {
            found = Some(entry);
        }
    }
    found.map(|entry| entry.snapshot_id)
}

/// What is wrong with the newest version for a reader that isn't Timelake, or with its rows.
async fn wrong(store: &Arc<FaultyStore>, rows: usize) -> Option<String> {
    let table = newest(store).await;
    let file = table.lake().storage().read(&metadata_uri(table.location(), table.version())).await.unwrap();
    if let Err(e) = serde_json::from_slice::<TableMetadata>(&file) {
        return Some(format!("iceberg-rust can't read it: {e}"));
    }
    if !is_in_order(&serde_json::from_slice(&file).unwrap()) {
        return Some("its times go back".into());
    }
    let current = table.metadata().current_snapshot_id();
    let found = found_by_time(table.metadata(), table.metadata().last_updated_ms());
    if found != current {
        return Some(format!("a query as of the last change finds the snapshot {found:?}, not {current:?}"));
    }
    let session = Session::new(table.lake().clone());
    let found = answer(&session, "SELECT count(*) AS rows FROM iot.r").await.unwrap();
    (!found.contains(&format!("| {rows} "))).then_some(found)
}

#[tokio::test]
async fn a_writer_whose_clock_is_behind_makes_a_version_that_others_can_read() {
    let mut failed = vec![];
    for then in ALL {
        for rows in [false, true] {
            let (lake, store) = faulty_lake();
            table_with(&lake, options(), 0..4).await;
            change_at(&store, 2 * MINUTE_MS, rows).await;
            let before = newest(&store).await.version();
            let problem = match then.happens(&store).await {
                Err(e) => Some(e.to_string()),
                Ok(()) => wrong(&store, then.rows(4)).await,
            };
            assert!(problem.is_some() || newest(&store).await.version() > before, "{then:?} did nothing");
            let after = if rows { "an append" } else { "a setting" };
            failed.extend(problem.map(|problem| format!("{then:?} after {after}: {problem}")));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// A table whose newest version Timelake 0.7.0 made on a machine whose clock was behind. It wrote a head with the same
/// times. Other programs don't.
async fn refused_by_others(head: bool) -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    table_with(&lake, options(), 0..4).await;
    change_at(&store, 2 * MINUTE_MS, true).await;
    change_at(&store, 0, false).await;
    let table = newest(&store).await;
    let (storage, codec) = (table.lake().storage(), table.lake().head_codecs().get("arrow").unwrap());
    if head {
        let metadata = storage.read(&metadata_uri(table.location(), table.version())).await.unwrap();
        let metadata = String::from_utf8(metadata.to_vec()).unwrap();
        let files = table.files().await.unwrap();
        let files = files.iter().map(|e| e.to_shared(table.contract().chunk)).collect::<Result<Vec<_>>>().unwrap();
        let head = HeadBuilder::new(table.version(), codec.as_ref(), metadata, &files, 1 << 20).unwrap();
        storage.write(&head_uri(table.location()), head.finish().unwrap().into()).await.unwrap();
        assert!(newest(&store).await.known_files().is_some(), "it isn't loaded from the head");
    }
    let found = wrong(&store, 4).await;
    assert!(found.is_some_and(|found| found.contains("Invalid update timestamp")));
    store
}

#[tokio::test]
async fn a_table_whose_times_go_back_is_read_and_the_next_change_repairs_it() {
    for then in ALL {
        for (head, tags) in [(false, true), (true, true), (true, false)] {
            let store = refused_by_others(head).await;
            if !tags {
                store.forget_e_tags();
            }
            then.happens(&store).await.unwrap_or_else(|e| panic!("{then:?}: {e}"));
            assert_eq!(wrong(&store, then.rows(4)).await, None, "{then:?}");
        }
    }
}

/// The metadata of `table` without the times and the log of versions.
fn all_but_times(table: &Table) -> Value {
    let mut metadata = serde_json::to_value(table.metadata()).unwrap();
    for changed in ["last-updated-ms", "metadata-log"] {
        metadata.as_object_mut().unwrap().remove(changed).unwrap();
    }
    for entry in metadata["snapshot-log"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("timestamp-ms").unwrap();
    }
    // They have no order in iceberg-rust.
    metadata["snapshots"].as_array_mut().unwrap().sort_by_key(|snapshot| snapshot["snapshot-id"].as_i64());
    metadata
}

/// Nobody has to find a change to make: `maintain` writes a version for it, also with nothing else to do, and only then.
#[tokio::test]
async fn maintenance_repairs_a_table_that_others_refuse() {
    for shared in [false, true] {
        for head in [false, true] {
            let store = refused_by_others(head).await;
            let table = newest(&store).await;
            let warnings = table.info().await.unwrap().warnings;
            assert!(warnings.iter().any(|w| w.contains("its times go back")), "{warnings:?}");

            let report = run_with(store.clone(), shared, nothing()).await.unwrap();
            assert!(report.times_put_in_order && !report.is_noop());
            assert_eq!(wrong(&store, 4).await, None);
            let repaired = newest(&store).await;
            assert_eq!(repaired.version(), table.version() + 1);
            assert_eq!(all_but_times(&repaired), all_but_times(&table));
            let versions = |table: &Table| -> Vec<String> {
                table.metadata().metadata_log().iter().map(|entry| entry.metadata_file.clone()).collect()
            };
            let previous = metadata_uri(table.location(), table.version());
            assert_eq!(versions(&repaired), [versions(&table), vec![previous]].concat());
            let warnings = repaired.info().await.unwrap().warnings;
            assert!(!warnings.iter().any(|w| w.contains("its times go back")), "{warnings:?}");

            let report = run_with(store.clone(), shared, nothing()).await.unwrap();
            assert!(!report.times_put_in_order && report.is_noop());
            assert_eq!(newest(&store).await.version(), repaired.version());
            Then::RollsBack.happens(&store).await.unwrap();
            assert_eq!(wrong(&store, 3).await, None);
        }
    }
}

/// Later changes get times just after one that came from a clock that was ahead, so somebody has to notice it.
#[tokio::test]
async fn info_says_that_a_clock_was_ahead() {
    let (lake, store) = faulty_lake();
    let table = table_with(&lake, options(), 0..2).await;
    let ahead = async |table: &Table| {
        let warnings = table.info().await.unwrap().warnings;
        warnings.into_iter().find(|w| w.contains("ahead of this machine's clock"))
    };
    assert_eq!(ahead(&table).await, None);
    change_at(&store, MINUTE_MS / 2, false).await;
    assert_eq!(ahead(&newest(&store).await).await, None, "clocks always differ a little");
    change_at(&store, 121 * MINUTE_MS + MINUTE_MS / 2, false).await;
    for _ in 0..2 {
        let warning = ahead(&newest(&store).await).await.unwrap();
        assert!(warning.contains("121m ahead"), "{warning}");
        append(&newest(&store).await, 9).await.unwrap();
    }
}

/// Its head would have the times in order. A `maintain` that loads it wouldn't find that the metadata file hasn't.
#[tokio::test]
async fn the_shared_writer_makes_no_head_of_a_version_that_others_refuse() {
    let store = refused_by_others(false).await;
    let table = newest(&store).await;
    let host = SharedHost(table.lake().storage().clone());
    let mut state = TableState::load(&host, table.location()).await.unwrap();
    assert!(state.others_refuse);
    state.write_head(&host).await.unwrap();
    assert!(TableState::load(&host, table.location()).await.unwrap().others_refuse);
}

/// Another writer can repair it in the meantime.
#[tokio::test]
async fn a_repair_goes_on_top_of_what_others_commit() {
    for shared in [false, true] {
        let store = refused_by_others(true).await;
        let before = newest(&store).await.version();
        let mut put = store.hold(Op::Put, &format!("/v{}.metadata.json", before + 1));
        let (report, ()) = tokio::join!(run_with(store.clone(), shared, nothing()), async {
            put.arrived().await;
            append(&newest(&store).await, 9).await.unwrap();
            put.release();
        });
        assert!(!report.unwrap().times_put_in_order, "the append did");
        assert_eq!(wrong(&store, 5).await, None);
        assert_eq!(newest(&store).await.version(), before + 1);
    }
}
