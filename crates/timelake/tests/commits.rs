//! Concurrent commits: writers that lose the race rebase or report a conflict, and leave no
//! files behind.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::HashMap;
use std::path::Path;

use common::{T0, batch, files_under, no_maintenance, opts, scalar_i64, schema, session, temp_lake};
use tempfile::TempDir;
use timelake::{AppendOptions, Lake, MaintainOptions, Table, property};

/// How many files under `dir` have a name containing `pattern`.
fn count(dir: &Path, pattern: &str) -> usize {
    files_under(dir).iter().filter(|p| p.file_name().unwrap().to_str().unwrap().contains(pattern)).count()
}

/// `maintain` on a handle that others have left behind works on the newest version, and moves the handle there: also once
/// the files that the handle knows are deleted (#337).
#[tokio::test]
async fn maintenance_on_an_old_handle_goes_on_from_the_newest_version() {
    for replaced_files_stay in ["1h", "off"] {
        let (_dir, lake) = temp_lake();
        let mut o = opts();
        for (key, value) in [
            (property::MIN_SNAPSHOTS, "1"),
            (property::MAX_SNAPSHOTS, "1"),
            (property::EXPIRED_FILE_RETENTION, replaced_files_stay),
        ] {
            o.properties.insert(key.into(), value.into());
        }
        let mut old = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for i in 0..8 {
            old = old.append(&[batch(T0 + i, 1, 1, 2, |_, _| 1.0)], no_maintenance()).await.unwrap().0;
        }
        let (newest, report) = old.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!((report.files_rewritten, report.objects_deleted > 0), (8, replaced_files_stay == "off"));
        timelake::flush().await;

        let (again, report) = old.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!((report.files_rewritten, again.version()), (0, newest.version()), "{replaced_files_stay}");
        assert_eq!(scalar_i64(&session(lake), "SELECT count(*) FROM iot.r").await, 16);
    }
}

/// The table in another process. A commit goes on from the last one of its own process, and loses no race to it.
async fn in_another_process(dir: &TempDir) -> Table {
    timelake::flush().await;
    let lake = Lake::open(dir.path().to_str().unwrap(), HashMap::new()).unwrap();
    lake.table("iot.r").await.unwrap()
}

/// A writer that loses the race to a commit with the same batch id finds it on retry and
/// writes nothing.
#[tokio::test]
async fn batch_id_is_checked_again_after_a_lost_race() {
    let (dir, lake) = temp_lake();
    let base = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let rows = batch(T0, 1, 1, 3, |_, _| 1.0);
    let id = AppendOptions { batch_id: Some("b1".into()), ..no_maintenance() };

    let other = in_another_process(&dir).await;
    let (winner, _) = other.append(std::slice::from_ref(&rows), id.clone()).await.unwrap();
    let (loser, r) = base.append(&[rows], id).await.unwrap();
    assert!(r.commit.duplicate);
    assert_eq!((r.commit.attempts, r.rows), (2, 0));
    assert_eq!(loser.version(), winner.version());

    assert_eq!(count(&dir.path().join("iot/r/data"), ".parquet"), 1);
    assert_eq!(count(&dir.path().join("iot/r/metadata"), "lvi-"), 1);
    assert_eq!(scalar_i64(&session(lake), "SELECT count(*) FROM iot.r").await, 3);
}

/// The losing attempt's manifests, manifest list and last-value index are deleted before it
/// rebases; only the files of the two committed snapshots remain.
#[tokio::test]
async fn lost_race_leaves_no_files() {
    let (dir, lake) = temp_lake();
    let base = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    let other = in_another_process(&dir).await;
    let (_, first) = other.append(&[batch(T0, 1, 1, 3, |_, _| 1.0)], no_maintenance()).await.unwrap();
    let (t, second) = base.append(&[batch(T0 + 1, 1, 1, 3, |_, _| 2.0)], no_maintenance()).await.unwrap();
    assert_eq!((first.commit.attempts, second.commit.attempts), (1, 2));
    assert_eq!(t.metadata().snapshots().len(), 2);

    let metadata = dir.path().join("iot/r/metadata");
    assert_eq!(count(&metadata, "-m.avro"), 2);
    assert_eq!(count(&metadata, "snap-"), 2);
    assert_eq!(count(&metadata, "lvi-"), 2);
    assert_eq!(count(&dir.path().join("iot/r/data"), ".parquet"), 2);
    assert_eq!(scalar_i64(&session(lake), "SELECT count(*) FROM iot.r").await, 6);
}
