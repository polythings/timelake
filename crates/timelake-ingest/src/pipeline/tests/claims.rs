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

/// A batch was committed before there were rules: alone, or together with another one. It comes again, and is too large
/// to be read by now, or the processors leave nothing of it. The rules look at the rows that the table has, or count
/// the batch if nobody can tell which these are, since it wasn't alone, or since its snapshot has expired.
#[tokio::test]
async fn a_batch_that_the_rules_can_not_look_at_is_counted() {
    const RULES: &str = "rules:\n  - {name: hot, range: {column: value, max: 0}}\n";
    const NOTHING: &str = "processors:\n  - sql: SELECT * FROM batch WHERE device = 'none'\n";
    let long = || (0..10).map(|s| Message::new(Payload::Json(record(&"x".repeat(300 << 10), s).into())));
    let limits = |more: &str, limit| {
        let keeps = "buffer: {max_age: 1h, max_bytes: 1MiB}";
        format!("{more}{keeps}\nlimits: {{max_held_bytes: {limit}}}")
    };
    let nothing = format!("{RULES}{NOTHING}");
    let again = [limits(RULES, "16MiB"), limits(RULES, "2MiB"), limits(&nothing, "16MiB")];
    for (shares, expires) in [(false, false), (true, false), (false, true)] {
        for (n, again) in again.iter().enumerate() {
            let dir = TempDir::new().unwrap();
            let mut without = config(&dir, &limits("", "16MiB"));
            for name in ["timelake.min-snapshots", "timelake.max-snapshots"] {
                without.outputs.table.create.as_mut().unwrap().properties.insert(name.into(), "1".into());
            }
            let before = Pipeline::open(without).await.unwrap();
            let input = before.input("push").unwrap();
            let other = |s| Batch::from_iter([Message::new(Payload::Json(record("b", s).into()))]);
            let receipt = shares.then(|| input.push(other(1)).unwrap());
            assert_eq!(input.commit(claimed("known", usize::MAX, long()), true).await.unwrap().unwrap().rows, 10);
            if let Some(receipt) = receipt {
                receipt.committed().await.unwrap();
            }
            if expires {
                input.commit(other(2), false).await.unwrap().unwrap();
                lake(&dir).table("iot.r").await.unwrap().maintain(timelake::MaintainOptions::default()).await.unwrap();
            }
            before.close(LONG).await.unwrap();

            let pipeline = Pipeline::open(config(&dir, again)).await.unwrap();
            let input = pipeline.input("push").unwrap();
            for _ in 0..2 {
                let done = input.commit(claimed("known", usize::MAX, long()), true).await.unwrap().unwrap();
                assert!(done.duplicate, "{done:?}");
            }
            let sql = "SELECT count(*) FROM iot.r_events WHERE rule = 'hot'";
            let events = if lake(&dir).table("iot.r_events").await.is_ok() { count(&dir, sql).await } else { 0 };
            let stats = pipeline.stats();
            let (is_told, is_left) = (!shares && !expires, n == 0);
            let seen = (events, stats.rule_unknown_batches, stats.rule_unknown_times);
            let what = format!("shares: {shares}, expires: {expires}, {again}: {stats:?}");
            assert_eq!(seen, (i64::from(is_told || is_left), u64::from(!is_told && !is_left), 0), "{what}");
        }
    }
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

/// A batch goes to another process between two attempts to write a flush, of which the first one landed without anybody
/// knowing. The batches besides it are ours, and no duplicates.
#[tokio::test]
async fn a_batch_that_is_lost_between_two_attempts_makes_no_duplicates() {
    let dir = TempDir::new().unwrap();
    let (pipeline, table) = open_faulty(&dir, "buffer: {max_age: 1h}", Fault::UnknownOnce).await;
    let input = pipeline.input("push").unwrap();
    let message = |s| [Message::new(Payload::Json(record("a", s).into()))];
    let others = [input.push(Batch::from_iter(message(1)).with_id("1")), input.push(Batch::from_iter(message(2)))];
    let left = input.commit(claimed("3", 2, message(3)), false).await.unwrap();
    assert!(matches!(left, Err(LeftAlone::NotOurs)), "{left:?}");
    for receipt in others {
        let done = receipt.unwrap().committed().await.unwrap();
        assert_eq!((done.rows, done.duplicate), (1, false));
    }
    let stats = pipeline.stats();
    assert_eq!((stats.rows, stats.duplicates, stats.commits), (2, 0, 1));
    assert_eq!((stored(&dir).await, table.attempts.load(Ordering::Relaxed)), (3, 2));
}

/// The table can have forgotten the id of a batch that is sent again, or it can have had another one. An input's last
/// number is of that input of that pipeline.
#[tokio::test]
async fn a_batch_is_known_by_its_number() {
    let dir = TempDir::new().unwrap();
    let two = "inputs:\n  - {type: push, name: push}\n  - {type: push, name: other}\n";
    let pipeline = Pipeline::open(config(&dir, two)).await.unwrap();
    let [push, other] = ["push", "other"].map(|name| pipeline.input(name).unwrap());
    let numbered = |id, number, messages| Batch { number: Some(number), ..claimed(id, usize::MAX, messages) };
    let message = |s| vec![Message::new(Payload::Json(record("a", s).into()))];
    let commit = async |input: &Input, batch| {
        let done = input.commit(batch, true).await.unwrap().unwrap();
        (done.rows, done.duplicate)
    };
    assert_eq!(push.last_number().await, 0);
    assert_eq!(commit(&push, numbered("a", 2, message(1))).await, (1, false));
    assert_eq!(commit(&push, numbered("b", 2, message(1))).await, (0, true));
    assert_eq!(commit(&push, numbered("c", 1, message(2))).await, (0, true), "{:?}", pipeline.stats());
    // Nobody has read this one, since it is too large.
    assert_eq!(commit(&push, numbered("d", 2, vec![])).await, (0, true));
    let left = push.commit(numbered("e", 3, vec![]), true).await.unwrap();
    assert!(matches!(left, Err(LeftAlone::TooLarge)), "{left:?}");
    assert_eq!(commit(&push, numbered("f", 3, message(2))).await, (1, false));
    assert_eq!(commit(&other, numbered("g", 1, message(3))).await, (1, false));
    assert_eq!((push.last_number().await, other.last_number().await, stored(&dir).await), (3, 1, 3));
}

/// Somebody deletes a file that says which ids the table has. A batch with an id waits until maintenance has put
/// another in its place, and the pipeline says so. An input that numbers its batches goes on meanwhile.
#[tokio::test]
async fn a_batch_with_an_id_waits_for_maintenance_if_the_ids_are_lost() {
    let dir = TempDir::new().unwrap();
    let two = "inputs:\n  - {type: push, name: push}\n  - {type: push, name: other}\n";
    let message = |s| vec![Message::new(Payload::Json(record("a", s).into()))];
    let numbered =
        |number: u64, messages| Batch { number: Some(number), ..claimed(&number.to_string(), usize::MAX, messages) };
    let pipeline = Pipeline::open(config(&dir, two)).await.unwrap();
    pipeline.input("other").unwrap().commit(numbered(1, message(1)), true).await.unwrap().unwrap();
    // The ids of several batches are in a file.
    let receipts = [2, 3].map(|s| pipeline.push(Batch::from_iter(message(s)).with_id(s.to_string())).unwrap());
    pipeline.flush().await.unwrap();
    for receipt in receipts {
        receipt.committed().await.unwrap();
    }
    pipeline.close(LONG).await.unwrap();
    let files = std::fs::read_dir(dir.path().join("iot/r/metadata")).unwrap().map(|file| file.unwrap().path());
    let ids: Vec<_> = files.filter(|path| path.display().to_string().contains("/batch-ids-")).collect();
    let [file] = &ids[..] else { panic!("{ids:?}") };
    std::fs::remove_file(file).unwrap();

    let pipeline = Pipeline::open(config(&dir, two)).await.unwrap();
    let other = pipeline.input("other").unwrap();
    let left = other.commit(numbered(2, vec![]), true).await.unwrap();
    assert!(matches!(left, Err(LeftAlone::TooLarge)), "{left:?}");
    let done = other.commit(numbered(2, message(4)), true).await.unwrap().unwrap();
    assert_eq!((done.rows, done.duplicate), (1, false));

    let waiting = pipeline.push(Batch::from_iter(message(5)).with_id("5")).unwrap();
    let flush = tokio::spawn({
        let pipeline = pipeline.clone();
        async move { pipeline.flush().await }
    });
    begins_to_fail(&pipeline).await;
    let stats = pipeline.stats();
    let failing = stats.failing.unwrap();
    assert!(stats.batch_ids_lost && failing.contains("timelake maintain"), "{failing}");
    lake(&dir).table("iot.r").await.unwrap().maintain(timelake::MaintainOptions::default()).await.unwrap();
    flush.await.unwrap().unwrap();
    assert_eq!(waiting.committed().await.unwrap().rows, 1);
    let stats = pipeline.stats();
    assert_eq!((stats.batch_ids_lost, stats.failing, stored(&dir).await), (false, None, 5));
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
