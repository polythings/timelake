//! Writers whose clocks disagree. Iceberg for Java and iceberg-rust refuse a table whose times go back by more than a
//! minute, so no writer may make such a version, and Timelake reads and repairs one that is there.

use std::sync::Arc;

use iceberg::spec::TableMetadata;
use serde_json::Value;
use timelake_format::head::content::HeadBuilder;
use timelake_format::layout::{head_uri, metadata_uri};
use timelake_format::property;
use timelake_format::times::is_in_order;

use crate::rollup::meanwhile::run_with;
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
        let files = table.files().await.unwrap().iter().map(|e| e.to_shared(table.contract().chunk));
        let files = files.collect::<Result<Vec<_>>>().unwrap();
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
            assert_eq!(repaired.metadata().current_snapshot_id(), table.metadata().current_snapshot_id());
            assert_eq!(repaired.metadata().snapshots().len(), table.metadata().snapshots().len());
            let warnings = repaired.info().await.unwrap().warnings;
            assert!(!warnings.iter().any(|w| w.contains("its times go back")), "{warnings:?}");

            let report = run_with(store.clone(), shared, nothing()).await.unwrap();
            assert!(!report.times_put_in_order && report.is_noop());
            assert_eq!(newest(&store).await.version(), repaired.version());
        }
    }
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
