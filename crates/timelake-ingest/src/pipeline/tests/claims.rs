//! Batches of an input that can lose them to another process, or that can send their messages in parts.

use super::*;
use crate::commit::Claim;

/// Holds as often as it says.
#[derive(Debug)]
struct Holds(AtomicUsize);

#[async_trait]
impl Claim for Holds {
    async fn holds(&self) -> object_store::Result<bool> {
        let left = self.0.try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1));
        Ok(left.is_ok())
    }
}

fn claimed(id: &str, holds: usize, messages: impl IntoIterator<Item = Message>) -> Batch {
    Batch { claim: Some(Arc::new(Holds(holds.into()))), ..Batch::from_iter(messages).with_id(id) }
}

async fn dead_letters(dir: &TempDir) -> i64 {
    if lake(dir).table("iot.r_dead_letter").await.is_err() {
        return 0;
    }
    count(dir, "SELECT count(*) FROM iot.r_dead_letter").await
}

/// The input is asked before anything of a batch is written, and once more right before the rows are.
#[tokio::test]
async fn nothing_is_written_of_a_batch_that_another_process_has() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    let input = pipeline.input("push").unwrap();
    let messages = || [record("a", 1), "?".into()].map(|text| Message::new(Payload::Json(text.into())));
    for (holds, letters) in [(0, 0), (1, 1)] {
        let left = input.commit(claimed("b", holds, messages()), false).await.unwrap();
        assert!(matches!(left, Err(LeftAlone::NotOurs)), "{left:?}");
        assert_eq!((stored(&dir).await, dead_letters(&dir).await), (0, letters));
    }
    let done = input.commit(claimed("b", 2, messages()), false).await.unwrap().unwrap();
    assert_eq!((done.rows, done.rejected, stored(&dir).await), (1, 1, 1));
}

/// The messages of an input that can send them in parts are no dead letters if each fits. The input learns that they
/// don't fit together, and nothing of them is written. A batch that the table has, from a time with a higher limit, is
/// known however large it is, and the rules get to see its rows.
#[tokio::test]
async fn a_batch_that_can_come_in_parts_is_left_alone_if_it_is_too_large() {
    let dir = TempDir::new().unwrap();
    let columns: Vec<_> = (0..300).map(|n| format!("c{n}:double")).collect();
    let schema = format!("time:timestamptz, device:string, value:double, {}", columns.join(", "));
    let schema = timelake::parse_schema(&schema).unwrap();
    let options =
        TableOptions { time_column: Some("time".into()), series_key: vec!["device".into()], ..TableOptions::default() };
    lake(&dir).create_table("iot.r", &schema, options).await.unwrap();
    let claimed = |id, messages: Vec<Message>| claimed(id, usize::MAX, messages);
    let long = || (0..10).map(|s| Message::new(Payload::Json(record(&"x".repeat(300 << 10), s).into()))).collect();
    // Few bytes for many rows, each of which has all the columns.
    let wide = || {
        let lines: Vec<_> = (0..200).map(|s| record("a", s)).collect();
        (0..10).map(|_| Message::new(Payload::Ndjson(lines.join("\n").into()))).collect()
    };
    let rules = "rules:\n  - {name: hot, range: {column: value, max: 5}}\n";
    let limits =
        |rules, limit| format!("{rules}buffer: {{max_age: 1h, max_bytes: 1MiB}}\nlimits: {{max_held_bytes: {limit}}}");
    let before = Pipeline::open(config(&dir, &limits("", "16MiB"))).await.unwrap();
    let input = before.input("push").unwrap();
    assert_eq!(input.commit(claimed("known", long()), true).await.unwrap().unwrap().rows, 10);
    before.close(LONG).await.unwrap();

    let pipeline = Pipeline::open(config(&dir, &limits(rules, "2MiB"))).await.unwrap();
    let input = pipeline.input("push").unwrap();
    for messages in [long(), wide()] {
        let left = input.commit(claimed("new", messages), true).await.unwrap();
        assert!(matches!(left, Err(LeftAlone::TooLarge)), "{left:?}");
    }
    assert_eq!((stored(&dir).await, dead_letters(&dir).await), (10, 0));
    let known = input.commit(claimed("known", long()), true).await.unwrap().unwrap();
    assert!(known.duplicate && stored(&dir).await == 10, "{known:?}");
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events WHERE rule = 'hot'").await, 1);
    // One that has no parts is taken as it is, also if it is larger as it was sent than a batch may be.
    let done = input.commit(claimed("new", long()), false).await.unwrap().unwrap();
    assert!(done.rows > 0 && done.rejected > 0 && done.rows + done.rejected == 10, "{done:?}");
}
