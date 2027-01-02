//! Many writers on one table, in one process or in several (each its own lake and caches), on a store
//! where each request takes a fixed time of Tokio's paused clock: how long appends wait for each
//! other, without the noise of a real machine.

use std::time::Duration;

use tokio::time::Instant;

use crate::storage::CommitQueue;
use crate::testing::{T0, batch, faulty_lake, opts, reopen, reopen_with_queue, schema};
use crate::{AppendOptions, Error, Lake};

const RTT: Duration = Duration::from_millis(30);

/// What a run of writers saw.
#[derive(Debug)]
struct Outcome {
    /// Seconds each append took, sorted.
    latencies: Vec<Duration>,
    /// The most attempts one append took.
    attempts: usize,
    /// Appends that gave up (and were sent again).
    gave_up: usize,
    /// Appends per writer.
    per_writer: Vec<usize>,
    /// Versions that the table got, those of maintenance included. Appends that wait can share one.
    versions: u64,
    requests: usize,
}

impl Outcome {
    fn percentile(&self, p: usize) -> Duration {
        self.latencies[(self.latencies.len() - 1) * p / 100]
    }

    fn line(&self) -> String {
        let n = self.latencies.len();
        format!(
            "appends {n:4} versions {:4} p50 {:6} p95 {:6} p99 {:6} max {:6} ms attempts {:3} gave up {} least/most per writer {}/{} requests/append {:.1}",
            self.versions,
            self.percentile(50).as_millis(),
            self.percentile(95).as_millis(),
            self.percentile(99).as_millis(),
            self.percentile(100).as_millis(),
            self.attempts,
            self.gave_up,
            self.per_writer.iter().min().unwrap(),
            self.per_writer.iter().max().unwrap(),
            self.requests as f64 / n as f64,
        )
    }
}

/// `processes` with `each` writers, of which each makes an append every `period` (0: one after another).
#[derive(Clone, Copy, Debug)]
struct Writers {
    processes: i32,
    each: i32,
    period: Duration,
    /// `timelake_commit_queue`.
    queue: CommitQueue,
    maintain: bool,
}

/// The `writers` append for `run`.
async fn contend(writers: &Writers, run: Duration) -> Outcome {
    let Writers { processes, each, queue, .. } = *writers;
    let (lake, store) = faulty_lake();
    lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    crate::flush().await;
    store.set_uneven_latency(RTT);
    let before = store.round_trips();
    let lakes: Vec<_> = (0..processes).map(|_| reopen_with_queue(&store, queue)).collect();
    let tasks: Vec<_> = (0..processes * each)
        .map(|w| {
            let lake = lakes[usize::try_from(w % processes).unwrap()].clone();
            tokio::spawn(writer(lake, w, *writers, run))
        })
        .collect();
    let mut out = Outcome { latencies: vec![], attempts: 0, gave_up: 0, per_writer: vec![], versions: 0, requests: 0 };
    for t in tasks {
        let (latencies, attempts, gave_up) = t.await.unwrap();
        out.per_writer.push(latencies.len());
        out.latencies.extend(latencies);
        out.attempts = out.attempts.max(attempts);
        out.gave_up += gave_up;
    }
    crate::flush().await;
    out.requests = store.round_trips() - before;
    out.latencies.sort();
    store.set_latency(Duration::ZERO);
    let table = reopen(&store).table("iot.r").await.unwrap();
    out.versions = table.version() - 1;
    let rows: u64 = table.files().await.unwrap().iter().map(|f| f.data_file.record_count()).sum();
    assert_eq!(rows, out.latencies.len() as u64, "every batch once");
    out
}

async fn writer(lake: Lake, w: i32, writers: Writers, run: Duration) -> (Vec<Duration>, usize, usize) {
    let Writers { period, maintain, .. } = writers;
    let started = Instant::now();
    let mut table = lake.table("iot.r").await.unwrap();
    let (mut latencies, mut attempts, mut gave_up) = (vec![], 0, 0);
    tokio::time::sleep(period.mul_f64(rand::random())).await;
    while started.elapsed() < run {
        let n = i64::try_from(latencies.len()).unwrap();
        let rows = batch(&[(T0 + n, w, 1.0)]);
        let sent = Instant::now();
        loop {
            let o =
                AppendOptions { batch_id: Some(format!("{w}-{n}")), maintain: Some(maintain), ..Default::default() };
            match table.append(std::slice::from_ref(&rows), o).await {
                Ok((next, r)) => {
                    (table, attempts) = (next, attempts.max(r.commit.attempts));
                    break;
                }
                Err(Error::Conflict(_)) => gave_up += 1,
                Err(e) => panic!("{e}"),
            }
        }
        latencies.push(sent.elapsed());
        tokio::time::sleep(period.mul_f64(0.7 + 0.6 * rand::random::<f64>()).saturating_sub(sent.elapsed())).await;
    }
    (latencies, attempts, gave_up)
}

#[tokio::test(start_paused = true)]
#[ignore = "prints a table"]
async fn measure() {
    let set = |name: &str| std::env::var(name).ok().and_then(|value| value.parse().ok());
    let (run, rounds) = (Duration::from_secs(set("TL_SECONDS").unwrap_or(20)), set("TL_ROUNDS").unwrap_or(3));
    let cases =
        [(1, 1, 0), (1, 4, 0), (1, 8, 0), (1, 32, 0), (1, 8, 1000), (1, 32, 1000), (2, 4, 0), (4, 8, 0), (8, 1, 0)];
    for maintain in [false, true] {
        for (processes, each, period) in cases {
            for queue in [CommitQueue::OneByOne, CommitQueue::On] {
                let writers = Writers { processes, each, period: Duration::from_millis(period), queue, maintain };
                for round in 1..=rounds {
                    let line = contend(&writers, run).await.line();
                    println!(
                        "SIM queue {queue:?} maintenance {maintain:5} {processes} x {each} every {period:4} round {round}: {line}"
                    );
                }
            }
        }
    }
}
