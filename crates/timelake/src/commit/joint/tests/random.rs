//! Appends in random orders, with requests that fail: some go together, others don't, and those of an input are sent
//! before the answer to the one before.

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;

const DAY: i64 = 86_400_000_000;

/// The device of the row that every append of a day writes, with its own number as the value.
const SHARED: i32 = 1_000;

/// What the appends of all seeds became.
#[derive(Debug, Default)]
struct Seen {
    /// Appends that went into the commit of the one before them.
    together: usize,
    failed: usize,
    /// Appends that lost a race.
    lost: usize,
    /// Appends that are committed after one of their input failed.
    after_a_failure: usize,
}

/// Makes requests fail, one after another, at random times.
async fn break_requests(store: Arc<FaultyStore>, mut random: StdRng) {
    for _ in 0..random.random_range(1..5) {
        let request = random.random_range(1..40);
        store.cut(Some(Cut { request, takes_effect: random.random_ratio(1, 3), stays_down: false }));
        while store.requests() < request {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// The value of the shared row of each day, as a scan has it.
async fn shared(store: &Arc<FaultyStore>) -> HashMap<i64, f64> {
    let sql = format!("SELECT CAST(time AS BIGINT), value FROM iot.r WHERE device = {SHARED}");
    let mut values = HashMap::new();
    for rows in Session::new(reopen(store)).sql(&sql).await.unwrap().collect().await.unwrap() {
        let times = rows.column(0).as_primitive::<arrow::datatypes::Int64Type>();
        let value = rows.column(1).as_primitive::<Float64Type>();
        for (time, value) in times.values().iter().zip(value.values()) {
            assert!(values.insert((time - T0) / DAY, *value).is_none(), "one row for each key");
        }
    }
    values
}

/// Which of the appends' own rows are there, and how many rows all files have.
async fn own_rows(store: &Arc<FaultyStore>) -> (HashSet<i32>, u64) {
    let sql = format!("SELECT device FROM iot.r WHERE device < {SHARED}");
    let rows = Session::new(reopen(store)).sql(&sql).await.unwrap().collect().await.unwrap();
    let own = rows.iter().flat_map(|b| b.column(0).as_primitive::<arrow::datatypes::Int32Type>().values().to_vec());
    let files = newest(store).await.files().await.unwrap();
    (own.collect(), files.iter().map(|file| file.data_file.record_count()).sum())
}

async fn run(seed: u64, seen: &mut Seen) {
    let mut random = StdRng::seed_from_u64(seed);
    let mut line = Line::new(TableOptions { ingest_time: Some(false), ..opts() }).await;
    let mut numbers = [0; 2];
    let mut appends = vec![];
    for i in 0..random.random_range(3..9) {
        let (day, input) = (random.random_range(0..3), random.random_range(0..3));
        let options = numbers.get_mut(input).map_or_else(no_maintenance, |number| {
            *number += 1;
            numbered(["a", "b"][input], *number)
        });
        let time = T0 + day * DAY;
        line.append(&[(time, i, 0.0), (time, SHARED, f64::from(i))], options).await;
        appends.push((day, input));
    }
    let store = line.store.clone();
    store.set_random_latency(Duration::from_millis(20), seed);
    let other = random.random_ratio(1, 2).then(|| {
        let lake = reopen(&store);
        tokio::spawn(async move {
            let table = lake.table("iot.r").await?;
            table.append(&[batch(&[(T0 + 9 * DAY, SHARED - 1, 0.0)])], no_maintenance()).await
        })
    });
    let breaks = tokio::spawn(break_requests(store.clone(), StdRng::seed_from_u64(seed + 1)));
    let (store, done) = line.go().await;
    let other_is_there = if let Some(other) = other { other.await.unwrap().is_ok() } else { false };
    breaks.abort();
    let _ = breaks.await;
    store.cut(None);
    store.set_latency(Duration::ZERO);

    let (own, rows) = own_rows(&store).await;
    for (i, done) in (0..).zip(&done) {
        match done {
            Ok(_) => assert!(own.contains(&i), "seed {seed}: {i} is lost: {done:?}"),
            Err(Error::CommitUnknown(_)) => {}
            Err(e) => assert!(!own.contains(&i), "seed {seed}: {i} failed, and is there: {e}"),
        }
    }
    let others = usize::from(own.contains(&(SHARED - 1)));
    assert!(others == 1 || !other_is_there, "seed {seed}: the other process's row is lost");
    let expected = 2 * (own.len() - others) + others;
    assert_eq!(rows, u64::try_from(expected).unwrap(), "seed {seed}: rows are there twice");

    let committed: Vec<_> = done.iter().flatten().map(|(_, result)| &result.commit).collect();
    assert!(committed.is_sorted_by_key(|commit| commit.version), "seed {seed}: not in their order: {committed:?}");
    let values = shared(&store).await;
    for day in 0..3 {
        let there = (0..).zip(&appends).filter(|(i, (of, _))| *of == day && own.contains(i)).map(|(i, _)| f64::from(i));
        assert_eq!(values.get(&day).copied(), there.last(), "seed {seed}, day {day}: {done:?}");
    }

    seen.together += committed.windows(2).filter(|two| two[0].version == two[1].version).count();
    seen.lost += committed.iter().filter(|commit| commit.attempts > 1).count();
    let mut failed = [false; 3];
    for ((_, input), done) in appends.iter().zip(&done) {
        let fails = matches!(done, Err(e) if !matches!(e, Error::CommitUnknown(_)));
        seen.failed += usize::from(fails);
        seen.after_a_failure += usize::from(*input < 2 && failed[*input] && done.is_ok());
        failed[*input] |= fails;
    }
}

/// Whatever fails: who hears that its rows are committed finds them in the table once, who gets an error doesn't, and the
/// appends are in the table in the order in which they came.
#[tokio::test(start_paused = true)]
async fn appends_keep_their_order_whatever_fails() {
    let mut seen = Seen::default();
    for seed in 0..150 {
        run(seed, &mut seen).await;
    }
    assert!(seen.together > 100 && seen.failed > 10 && seen.lost > 10 && seen.after_a_failure > 3, "{seen:?}");
}
