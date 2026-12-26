//! A process that is killed at each request of a change in turn. A new process then finds every row that was
//! reported as written, once, the rows of the change that was cut short either all or not at all, and every file
//! that a snapshot refers to. Only files that nothing refers to can be left over.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::AsArray;
use arrow::datatypes::Int32Type;
use iceberg::spec::{FormatVersion, Manifest, ManifestList};
use object_store::local::LocalFileSystem;
use tempfile::TempDir;
use timelake_format::property;

use crate::storage::Storage;
use crate::testing::commits::expiring;
use crate::testing::{FaultyStore, T0, batch, no_maintenance, schema};
use crate::{AppendOptions, Lake, MaintainOptions, Session, Table, summary};

const DAY: i64 = 86_400_000_000;

/// The store of a test: in memory, or a directory.
struct Stage {
    store: Arc<FaultyStore>,
    dir: Option<TempDir>,
}

impl Stage {
    fn in_memory() -> Self {
        Self { store: Arc::default(), dir: None }
    }

    fn on_disk() -> Self {
        let dir = TempDir::new().unwrap();
        let files = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        Self { store: Arc::new(FaultyStore::on(Arc::new(files))), dir: Some(dir) }
    }

    /// Another one with the same objects.
    fn copy(&self) -> Self {
        let Some(dir) = &self.dir else { return Self { store: self.store.fork(), dir: None } };
        let copy = Self::on_disk();
        copy_files(dir.path(), copy.dir.as_ref().unwrap().path());
        copy
    }

    /// The lake as a new process opens it.
    fn lake(&self) -> Lake {
        let base = if self.dir.is_some() { "file://test" } else { "memory://test" };
        Lake::with_storage(Storage::from_store(self.store.clone(), base), &format!("{base}/wh"))
    }

    async fn table(&self) -> Table {
        self.lake().table("iot.r").await.unwrap()
    }

    /// Does `change` in a process of its own, which is killed when its request `n` is at the store. Whether it was
    /// done before that.
    fn killed_at(&self, n: usize, change: Change) -> bool {
        let (store, lake) = (Arc::clone(&self.store), self.lake());
        let process = move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            // Whatever the process does in the background ends with its runtime, too.
            runtime.block_on(async {
                let mut held = store.hold_request(n);
                tokio::select! {
                    () = change.make(lake) => true,
                    _ = held.arrived() => false,
                }
            })
        };
        let done = std::thread::spawn(process).join().unwrap();
        self.store.cut(None);
        done
    }
}

fn copy_files(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let (path, to) = (entry.as_ref().unwrap().path(), to.join(entry.as_ref().unwrap().file_name()));
        if path.is_dir() {
            copy_files(&path, &to);
        } else {
            std::fs::copy(&path, &to).unwrap();
        }
    }
}

/// What the process is doing when it is killed.
#[derive(Clone, Copy, Debug)]
enum Change {
    Append,
    Compaction,
    Retention,
    Expiry,
}

/// The rows of the append that is cut short: two of an old day, and two of today.
const NEW: [i32; 4] = [100, 101, 102, 103];

/// Row `i`: odd ones are of today, even ones of a day that retention drops.
fn row(i: i32) -> (i64, i32, f64) {
    let day = if i % 2 == 0 { T0 } else { chrono::Utc::now().timestamp_micros() / DAY * DAY };
    (day + i64::from(i), i, f64::from(i))
}

/// Appends the rows as a batch named by the first one. Whether the table had it.
async fn append(table: &Table, rows: &[i32]) -> (Table, bool) {
    let options = AppendOptions { batch_id: Some(rows[0].to_string()), ..no_maintenance() };
    let rows: Vec<_> = rows.iter().map(|i| row(*i)).collect();
    let (table, report) = table.append(&[batch(&rows)], options).await.unwrap();
    (table, report.commit.duplicate)
}

impl Change {
    /// Makes the change, with what the process does for it in the background.
    async fn make(self, lake: Lake) {
        let table = lake.table("iot.r").await.unwrap();
        let steps = MaintainOptions { compact: false, retention: false, expire: false, ..MaintainOptions::default() };
        let steps = match self {
            Self::Append => {
                append(&table, &NEW).await;
                crate::flush().await;
                return;
            }
            Self::Compaction => MaintainOptions { compact: true, ..steps },
            Self::Retention => MaintainOptions { retention: true, ..steps },
            Self::Expiry => MaintainOptions { expire: true, ..steps },
        };
        table.maintain(steps).await.unwrap();
        crate::flush().await;
    }

    /// The rows of the table once the change is made, given those `before`.
    fn result(self, before: &[i32]) -> Vec<i32> {
        match self {
            Self::Append => before.iter().chain(&NEW).copied().collect(),
            Self::Compaction | Self::Expiry => before.to_vec(),
            Self::Retention => before.iter().copied().filter(|i| i % 2 == 1).collect(),
        }
    }
}

/// The rows of the table as a new process reads them.
async fn rows(stage: &Stage) -> Vec<i32> {
    let rows = Session::new(stage.lake()).sql("SELECT device FROM iot.r ORDER BY device").await.unwrap();
    let rows = rows.collect().await.unwrap();
    rows.iter().flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec()).collect()
}

/// Every file is there that a snapshot of `table` refers to. This reads the manifests from the store, and not
/// with the code that decides what to delete.
async fn every_file_is_there(table: &Table, case: &str) {
    let storage = table.lake().storage();
    for snapshot in table.metadata().snapshots() {
        let there = async |file: &str| {
            assert!(storage.exists(file).await.unwrap(), "{case}: snapshot {} needs {file}", snapshot.snapshot_id());
        };
        there(snapshot.manifest_list()).await;
        if let Some(index) = snapshot.summary().additional_properties.get(summary::LAST_VALUE_INDEX) {
            there(index).await;
        }
        let list = storage.read(snapshot.manifest_list()).await.unwrap();
        for manifest in ManifestList::parse_with_version(&list, FormatVersion::V2).unwrap().entries() {
            there(&manifest.manifest_path).await;
            let manifest = Manifest::parse_avro(&storage.read(&manifest.manifest_path).await.unwrap()).unwrap();
            for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
                there(entry.file_path()).await;
            }
        }
    }
}

/// A table with rows in many small files, a snapshot for each, and `expired_file_retention`.
async fn prepare(stage: &Stage, expired_file_retention: &str) -> Vec<i32> {
    let mut o = expiring(1);
    o.retention = Some(Duration::from_hours(30 * 24));
    o.properties.insert(property::EXPIRED_FILE_RETENTION.into(), expired_file_retention.into());
    let mut table = stage.lake().create_table("iot.r", &schema(), o).await.unwrap();
    let before: Vec<i32> = (0..6).collect();
    for rows in before.chunks(2) {
        table = append(&table, rows).await.0;
    }
    // Some that an earlier expiry left to delete, and some that this one does.
    let expire = MaintainOptions { compact: false, retention: false, ..MaintainOptions::default() };
    table = append(&table.maintain(expire).await.unwrap().0, &[6, 7]).await.0;
    append(&table, &[8, 9]).await;
    crate::flush().await;
    (0..10).collect()
}

/// Kills a process that makes `change` at every request, and looks at the table each time.
async fn kill_at_every_request(stage: Stage, change: Change, expired_file_retention: &str) {
    let before = prepare(&stage, expired_file_retention).await;
    let after = change.result(&before);
    let (mut done, mut undone) = (0, 0);
    for request in 1.. {
        let stage = stage.copy();
        let case = format!("{change:?}, killed at request {request}, files wait {expired_file_retention}");
        let finished = stage.killed_at(request, change);
        let table = stage.table().await;
        every_file_is_there(&table, &case).await;
        let found = rows(&stage).await;
        assert!(found == after || (!finished && found == before), "{case}: {found:?}");
        if found == after {
            done += 1;
        } else {
            undone += 1;
        }

        // The next process does it again, and goes on.
        let table = if matches!(change, Change::Append) {
            let (table, duplicate) = append(&table, &NEW).await;
            assert_eq!(duplicate, found == after, "{case}");
            table
        } else {
            change.make(stage.lake()).await;
            stage.table().await
        };
        assert_eq!(rows(&stage).await, after, "{case}");
        let table = append(&table, &[201]).await.0;
        let expire = MaintainOptions { retention: false, ..MaintainOptions::default() };
        let table = table.maintain(expire).await.unwrap().0;
        crate::flush().await;
        every_file_is_there(&table, &case).await;
        assert_eq!(rows(&stage).await, [&after[..], &[201]].concat(), "{case}");
        if finished {
            break;
        }
    }
    let changes_rows = matches!(change, Change::Append | Change::Retention);
    assert!(done > 1 && (undone > 3) == changes_rows, "{change:?}: {done} with the change, {undone} without");
}

const CHANGES: [Change; 4] = [Change::Append, Change::Compaction, Change::Retention, Change::Expiry];

#[tokio::test]
async fn a_process_killed_at_any_request() {
    for change in CHANGES {
        for expired_file_retention in ["off", "1h"] {
            Box::pin(kill_at_every_request(Stage::in_memory(), change, expired_file_retention)).await;
        }
    }
}

#[tokio::test]
async fn a_process_killed_at_any_request_on_disk() {
    for change in CHANGES {
        Box::pin(kill_at_every_request(Stage::on_disk(), change, "off")).await;
    }
}
