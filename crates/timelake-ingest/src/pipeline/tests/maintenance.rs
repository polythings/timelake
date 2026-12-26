//! Maintenance after the commits, which nobody waits for unless it is too far behind.

use super::*;

const SHORT: Duration = Duration::from_millis(300);

/// A pipeline whose table is due for a merge after every second append.
fn small(dir: &TempDir) -> Config {
    let mut config = config(dir, "limits: {max_commits_behind: 2}\n");
    let properties = &mut config.outputs.table.create.as_mut().unwrap().properties;
    properties.insert("timelake.compact-min-files".into(), "2".into());
    config
}

/// The files of the output table.
async fn files(dir: &TempDir) -> usize {
    lake(dir).table("iot.r").await.unwrap().info().await.unwrap().files
}

/// A pipeline whose maintenance only runs if the test runs it, and what its output table counts.
async fn held(dir: &TempDir) -> (Pipeline, Arc<Counters>) {
    let (lake, config) = (lake(dir), small(dir));
    let table = open_table(&lake, &config.outputs.table).await.unwrap();
    let counters = || Arc::new(Counters::new(&config.name, config.limits.max_commits_behind));
    let (of_the_table, counters) = (counters(), counters());
    let when_replaced = config.outputs.table.when_replaced;
    let destination = Arc::new(LakeTable::new(table.clone(), when_replaced, of_the_table.clone()));
    (Pipeline::start(&lake, config, &table, destination, counters).await.unwrap(), of_the_table)
}

/// The rows are in the table, so their senders are told, whatever comes after that. Only when the table has got too
/// many commits meanwhile does the next one wait.
#[tokio::test]
async fn a_sender_does_not_wait_for_maintenance() {
    let dir = TempDir::new().unwrap();
    let (pipeline, counters) = held(&dir).await;
    let maintenance = counters.maintenance.clone();
    for s in 0..2 {
        assert_eq!(commit(&pipeline, ndjson(&[record("a", s)])).await.rows, 1);
    }
    assert_eq!((maintenance.commits_behind(), files(&dir).await), (2, 2));
    let third = pipeline.push(ndjson(&[record("a", 2)])).unwrap();
    assert!(tokio::time::timeout(SHORT, pipeline.flush()).await.is_err());
    assert_eq!(third.committed_within(SHORT).await, Err(WaitError::TimedOut(SHORT)));

    let runs = maintenance.clone();
    let runs = tokio::spawn(async move { runs.run().await });
    assert_eq!(third.committed_within(SOON).await.unwrap().rows, 1);
    tokio::time::timeout(SOON, maintenance.is_done()).await.unwrap();
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 3);
    // The first two were merged, and the third with them, or not yet.
    assert!(maintenance.commits_behind() == 0 && files(&dir).await <= 2);
    runs.abort();
    let Stats { attempts, spent, .. } = counters.snapshot();
    assert_eq!(attempts, 3);
    assert!((SHORT..SOON).contains(&spent.waiting), "{spent:?}");
    assert!(spent.writing.min(spent.committing).min(spent.maintaining) > Duration::ZERO, "{spent:?}");
    assert!(pipeline.stats().spent.decoding > Duration::ZERO);
}

/// A process ends after its senders were told, and before the merge that its appends were to be followed by. Nothing is
/// lost, and the next process merges what it left.
#[test]
fn a_crash_before_the_maintenance_loses_nothing() {
    let dir = TempDir::new().unwrap();
    let process = Runtime::new().unwrap();
    process.block_on(async {
        let (pipeline, _) = held(&dir).await;
        for s in 0..2 {
            assert_eq!(commit(&pipeline, ndjson(&[record("a", s)])).await.rows, 1);
        }
        std::mem::forget(pipeline);
    });
    process.shutdown_background();
    Runtime::new().unwrap().block_on(async {
        assert_eq!((files(&dir).await, count(&dir, "SELECT count(*) FROM iot.r").await), (2, 2));
        let pipeline = Pipeline::open(small(&dir)).await.unwrap();
        // So many appends later, another one takes over what is due.
        for s in 2..40 {
            commit(&pipeline, ndjson(&[record("a", s)])).await;
        }
        pipeline.close(LONG).await.unwrap();
        assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 40);
        assert!(files(&dir).await <= 4, "{} files are left", files(&dir).await);
    });
}

/// Processes that take one batch and end: each has the time for maintenance that its stop leaves.
#[tokio::test]
async fn a_pipeline_that_is_closed_maintains_its_table_first() {
    let dir = TempDir::new().unwrap();
    for s in 0..12 {
        let pipeline = Pipeline::open(small(&dir)).await.unwrap();
        let receipt = pipeline.push(ndjson(&[record("a", s)])).unwrap();
        pipeline.close(LONG).await.unwrap();
        assert_eq!(receipt.committed().await.unwrap().rows, 1);
        assert_eq!(pipeline.stats().commits_behind, 0);
    }
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 12);
    assert!(files(&dir).await <= 4, "{} files are left", files(&dir).await);
}

/// A merge that takes longer than a stop may is no error, since the rows are committed.
#[tokio::test]
async fn a_stop_does_not_wait_for_maintenance_longer_than_it_may() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(small(&dir)).await.unwrap();
    commit(&pipeline, ndjson(&[record("a", 1)])).await;
    let table = lake(&dir).table("iot.r").await.unwrap();
    pipeline.shared.counters.maintenance.hangs(table);
    let receipt = pipeline.push(ndjson(&[record("a", 2)])).unwrap();
    let began = Instant::now();
    pipeline.close(2 * SHORT).await.unwrap();
    assert!((2 * SHORT..SOON).contains(&began.elapsed()));
    assert_eq!(receipt.committed().await.unwrap().rows, 1);
}
