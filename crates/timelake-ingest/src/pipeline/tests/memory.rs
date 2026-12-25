//! Batches that take far more memory once they are read, and how many of them are read at the same time.

use std::time::Instant;

use super::messages::push_input;
use super::*;

/// Of a limit of 1 MiB, each of four batches has 256 KiB. Nothing is due by itself.
const LIMITS: &str = "buffer: {max_age: 1h, max_bytes: 1MiB}\nlimits: {max_held_bytes: 1MiB}\n";
const KIB: usize = 1 << 10;

fn records(more: &str) -> String {
    push_input("      records: readings\n      time_unit: ms\n") + more
}

/// A message of some 10 KiB, whose rows take `kib` KiB. No two with another `n` have a row in common.
fn message(n: usize, kib: usize) -> String {
    let device = "d".repeat(10 * KIB);
    let readings: Vec<_> = (0..kib / 10).map(|i| format!(r#"{{"time": {}, "value": 1}}"#, n * 1_000 + i)).collect();
    format!(r#"{{"device": "{device}", "readings": [{}]}}"#, readings.join(","))
}

fn batch(n: usize, kib: usize) -> Batch {
    Payload::Ndjson(message(n, kib).into()).into()
}

async fn is_committed(receipt: &Receipt) -> Committed {
    let committed = receipt.committed_within(SOON).await;
    committed.unwrap_or_else(|why| panic!("the pipeline stands still: {why}"))
}

/// What is buffered isn't due for an hour, so the batch that waits for it has to cause the commit.
#[tokio::test]
async fn a_batch_that_needs_the_whole_limit_makes_the_pipeline_commit() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, &records(LIMITS))).await.unwrap();
    let small = pipeline.push(batch(0, 200)).unwrap();
    let early = small.committed_within(Duration::from_millis(300)).await;
    assert!(matches!(early, Err(WaitError::TimedOut(_))), "{early:?}");
    let first = pipeline.push(batch(1, 900)).unwrap();
    assert_eq!(is_committed(&small).await.rows, 20);
    // Two of them after each other: the first one is in the buffer then.
    let second = pipeline.push(batch(2, 900)).unwrap();
    assert_eq!(is_committed(&first).await.rows, 90);
    // Batches behind it are read, and stay in order.
    let behind = [3, 4, 5, 6, 7].map(|n| pipeline.push(batch(n, 100)).unwrap());
    pipeline.close(LONG).await.unwrap();
    assert_eq!(second.committed().await.unwrap().rows, 90);
    for receipt in behind {
        assert_eq!(receipt.committed().await.unwrap().rows, 10);
    }
    assert_eq!(stored(&dir).await, 250);
}

#[tokio::test]
async fn one_batch_at_a_time_has_the_whole_limit() {
    let dir = TempDir::new().unwrap();
    let limits = format!("{}, max_decoding_batches: 1}}\n", LIMITS.trim_end().trim_end_matches('}'));
    let pipeline = Pipeline::open(config(&dir, &records(&limits))).await.unwrap();
    let receipts = [pipeline.push(batch(0, 100)).unwrap(), pipeline.push(batch(1, 900)).unwrap()];
    let read = async {
        while pipeline.stats().held_bytes < 1_000 * KIB {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(SOON, read).await.expect("the second one waits");
    assert_eq!(pipeline.stats().commits, 0);
    pipeline.close(LONG).await.unwrap();
    assert_eq!(receipts[1].committed().await.unwrap().rows, 90);
}

/// It is read once, although it waits in the middle: what was found before counts once.
#[tokio::test]
async fn a_batch_that_waited_counts_once() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, &records(LIMITS))).await.unwrap();
    let small = pipeline.push(batch(0, 100)).unwrap();
    let lines = ["bad".to_string(), message(1, 800), "worse".into()];
    let large = pipeline.push(ndjson(&lines)).unwrap();
    assert_eq!(is_committed(&small).await.rows, 10);
    pipeline.close(LONG).await.unwrap();
    let done = large.committed().await.unwrap();
    assert_eq!((done.rows, done.rejected), (80, 2));
    let stats = pipeline.stats();
    assert_eq!((stats.batches, stats.rows, stats.rejected, stats.duplicates), (2, 90, 2, 0));
    assert_eq!((stats.held_batches, stats.held_bytes), (0, 0));
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_dead_letter").await, 2);
    assert_eq!(stored(&dir).await, 90);
}

/// More than the limit is refused as before, whether it had its turn or not.
#[tokio::test]
async fn a_batch_over_the_limit_is_a_dead_letter_and_the_next_one_is_not() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, &records(LIMITS))).await.unwrap();
    let receipts = [0, 1, 2].map(|n| pipeline.push(batch(n, if n == 1 { 1_500 } else { 700 })).unwrap());
    pipeline.close(LONG).await.unwrap();
    let [before, over, after] = receipts.map(|r| async move { r.committed().await.unwrap() });
    let (before, over, after) = tokio::join!(before, over, after);
    assert_eq!((before.rows, over.rows, after.rows), (70, 0, 70));
    assert!(over.rejections[0].reason.contains("limits.max_held_bytes"), "{over:?}");
}

#[tokio::test]
async fn a_stop_while_a_batch_waits_commits_it() {
    let dir = TempDir::new().unwrap();
    let (pipeline, _) = open_faulty(&dir, &records(LIMITS), Fault::FailFirst(3)).await;
    let receipts = [(0, 200), (1, 900), (2, 900)].map(|(n, kib)| pipeline.push(batch(n, kib)).unwrap());
    begins_to_fail(&pipeline).await;
    pipeline.close(LONG).await.unwrap();
    for (receipt, rows) in receipts.into_iter().zip([20, 90, 90]) {
        assert_eq!(receipt.committed().await.unwrap().rows, rows);
    }
}

/// A thread that waited for ever would keep the process from ending.
#[test]
fn a_process_ends_although_a_batch_waits() {
    let dir = TempDir::new().unwrap();
    let process = Runtime::new().unwrap();
    let receipt = process.block_on(async {
        let (pipeline, table) = open_faulty(&dir, &records(LIMITS), Fault::HangBefore).await;
        let sizes = [batch(0, 200), batch(1, 900)].map(|batch| pipeline.push(batch).unwrap());
        // The commit that it waits for.
        drop(table.reached.acquire().await.unwrap());
        assert!(pipeline.stats().held_bytes < 300 * KIB, "it doesn't wait: {:?}", pipeline.stats());
        sizes[1].clone()
    });
    let end = Instant::now();
    process.shutdown_timeout(LONG);
    assert!(end.elapsed() < SOON, "it took {:?}", end.elapsed());
    let told = Runtime::new().unwrap().block_on(receipt.committed_within(LONG));
    assert!(matches!(told, Err(WaitError::Stopped)), "{told:?}");
}

/// Small batches with many rows: they are only read while there is room for them.
#[tokio::test]
async fn batches_that_grow_are_not_read_beyond_the_limit() {
    let dir = TempDir::new().unwrap();
    let (pipeline, table) = open_faulty(&dir, &records(LIMITS), Fault::HangBefore).await;
    for n in 0..40 {
        // Refused, once those before take too much.
        if pipeline.push(batch(n, 200)).is_err() {
            break;
        }
    }
    drop(table.reached.acquire().await.unwrap());
    let read = async {
        while pipeline.stats().held_bytes < 1_000 * KIB {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(SOON, read).await.expect("they are read until the limit is reached");
    // What would be read beyond the limit would be read soon.
    for _ in 0..50 {
        let held = pipeline.stats().held_bytes;
        // The limit, and what four batches have made of their shares since.
        assert!(held <= 2_048 * KIB, "{} KiB", held / KIB);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
