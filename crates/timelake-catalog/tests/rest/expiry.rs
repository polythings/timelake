//! Another engine expires snapshots, or rolls the table back, and Timelake's writers go on: they know which batches the
//! table has, as after an expiry or a rollback of their own.

use std::collections::HashSet;
use std::sync::Arc;

use futures::FutureExt;
use serde_json::{Value, json};
use timelake::{AppendOptions, BatchId, BatchNumber, MaintainOptions, RollupRefresh, Table, property};

use crate::contract::oldest_file;
use crate::store::FaultyStore;
use crate::{Client, T0, TABLE, append, batch, foreign, options, query, requirement_main, rows, schema};

/// A table with these settings, whose last-value index and files of batch ids go with their snapshots.
async fn table_with(settings: &[(&str, &str)]) -> (Table, Arc<FaultyStore>, Client) {
    let store = Arc::new(FaultyStore::default());
    let mut options = options();
    options.properties.extend(settings.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())));
    let table = store.lake().create_table("iot.r", &schema(), options).await.unwrap();
    let client = Client::new(store.lake());
    (table, store, client)
}

/// Appends the batches `ids` in one commit, as the row of device `device`. An id such as `n3` has the number 3 of the
/// input `n`. Whether it was a duplicate.
async fn send(table: &Table, ids: &[&str], device: i32) -> (Table, bool) {
    let numbered = |id: &str| {
        let number = id.strip_prefix('n').map(|n| BatchNumber { of: "n".into(), number: n.parse().unwrap() });
        BatchId { id: id.to_string(), number }
    };
    let batch_ids = ids.iter().map(|id| numbered(id)).collect();
    let rows = [batch(&[(i64::from(device), device, 1.0)])];
    let options = AppendOptions { batch_ids, maintain: Some(false), ..AppendOptions::default() };
    let (table, report) = table.append(&rows, options).await.unwrap();
    (table, report.commit.duplicate)
}

/// The commit of an engine that expires `snapshots`.
pub(crate) fn removal(snapshots: &[i64]) -> Value {
    json!({"requirements": [], "updates": [{"action": "remove-snapshots", "snapshot-ids": snapshots}]})
}

/// The snapshots of the newest version, oldest first, without the current one.
async fn older_snapshots(store: &Arc<FaultyStore>) -> Vec<i64> {
    let table = store.lake().table("iot.r").await.unwrap();
    let mut snapshots: Vec<_> = table.metadata().snapshots().map(|s| (s.sequence_number(), s.snapshot_id())).collect();
    snapshots.sort_unstable();
    snapshots.pop();
    snapshots.into_iter().map(|(_, id)| id).collect()
}

/// An engine's expiry of all snapshots but the current one.
pub(crate) async fn expire_all(store: &Arc<FaultyStore>, client: &Client) {
    let (status, answer) = client.post(TABLE, &removal(&older_snapshots(store).await)).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["metadata"]["snapshots"].as_array().unwrap().len(), 1);
}

/// Which of the batches `ids` are written if they are sent again, by a process that has `table` open and by a new one.
async fn written_again(store: &Arc<FaultyStore>, table: &Table, ids: &[&'static str]) -> Vec<&'static str> {
    let mut written = vec![];
    for id in ids {
        for table in [table, &store.lake().table("iot.r").await.unwrap()] {
            if !send(table, &[id], 90).await.1 {
                written.push(*id);
            }
        }
    }
    written
}

#[tokio::test]
async fn batches_stay_known_when_another_engine_expires_their_snapshots() {
    let (table, store, client) = table_with(&[]).await;
    let (table, _) = send(&table, &["a"], 1).await;
    let (table, _) = send(&table, &["b", "c"], 2).await;
    let (table, _) = send(&table, &["n1", "n2"], 3).await;
    expire_all(&store, &client).await;
    let (table, _) = send(&table, &[], 4).await;
    // Twice, so that the record of the first time is read and replaced.
    expire_all(&store, &client).await;
    assert_eq!(written_again(&store, &table, &["a", "b", "c", "n1", "n2"]).await, [""; 0]);
    let (_, duplicate) = send(&table, &["d", "n3"], 5).await;
    assert!(!duplicate);
    assert_eq!(rows(&store).await.lines().count(), 5, "one row of each append");

    // An engine that repeats a commit whose answer it never got finds it done.
    let gone = older_snapshots(&store).await;
    expire_all(&store, &client).await;
    let version = store.lake().table("iot.r").await.unwrap().version();
    assert_eq!(client.post(TABLE, &removal(&gone)).await.0, 200);
    assert_eq!(store.lake().table("iot.r").await.unwrap().version(), version);
}

/// The settings that limit what Timelake's own expiry keeps.
#[tokio::test]
async fn ids_are_kept_as_long_as_the_settings_say() {
    for (setting, value, forgotten) in
        [(property::MAX_BATCH_IDS, "1", vec!["a"]), (property::BATCH_ID_RETENTION, "off", vec!["a", "b"])]
    {
        let (table, store, client) = table_with(&[(setting, value)]).await;
        let (table, _) = send(&table, &["a"], 1).await;
        let (table, _) = send(&table, &["b"], 2).await;
        let (table, _) = send(&table, &[], 3).await;
        expire_all(&store, &client).await;
        assert_eq!(written_again(&store, &table, &["a", "b"]).await, forgotten, "{setting}={value}");
    }
}

/// The batches whose rows a rollback took out can be sent again, and those before it stay known: also if the engine that
/// rolled the table back expires all snapshots that would show it, later or in the same commit.
#[tokio::test]
async fn a_rollback_by_another_engine_takes_batches_out() {
    for at_once in [false, true] {
        let (table, store, client) = table_with(&[]).await;
        let (table, _) = send(&table, &["a", "n1"], 1).await;
        let back_to = table.metadata().current_snapshot_id().unwrap();
        let (table, _) = send(&table, &["b", "n2"], 2).await;
        let (table, _) = send(&table, &["c", "n3"], 3).await;
        let current = table.metadata().current_snapshot_id();
        let to = json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": back_to});
        let mut updates = vec![to];
        if at_once {
            let later = table.metadata().snapshots().map(|s| s.snapshot_id()).filter(|id| *id != back_to);
            updates.push(json!({"action": "remove-snapshots", "snapshot-ids": later.collect::<Vec<_>>()}));
        }
        let rollback = json!({"requirements": [requirement_main(current)], "updates": updates});
        let (status, answer) = client.post(TABLE, &rollback).await;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(rows(&store).await, "|1|1|1.0|");
        let rolled_back = store.lake().table("iot.r").await.unwrap();
        assert_eq!(rolled_back.batch_number("n"), Some(1), "at once: {at_once}");

        // The engine goes on, and then nothing is left of the snapshots before.
        let commit = foreign::append(&client, &store.lake(), &[(4, 4, 1.0)]).await;
        assert_eq!(client.post(TABLE, &commit).await.0, 200);
        expire_all(&store, &client).await;
        let newest = store.lake().table("iot.r").await.unwrap();
        assert_eq!(newest.batch_number("n"), Some(1), "at once: {at_once}");
        assert!(send(&table, &["a"], 90).await.1 && send(&table, &["n1"], 90).await.1, "at once: {at_once}");
        for (id, device) in [("b", 2), ("c", 3), ("n2", 5), ("n3", 6)] {
            assert!(!send(&table, &[id], device).await.1, "at once: {at_once}, {id}");
        }
        assert_eq!(rows(&store).await.lines().count(), 6);
    }
}

/// A program that writes to the bucket itself deletes rows of the oldest day, and before the rollup is refreshed, an
/// engine expires all snapshots that say so. The files that are left are older than the rollup's last refresh, so only
/// the record that the catalog adds to the expiry tells which buckets are wrong: those of that day.
#[tokio::test]
async fn a_rollup_is_computed_again_where_rows_were_deleted() {
    const DAY: i64 = 86_400;
    const NEXT_DAYS: &str = "|1|1|1|\n|2|1|1|\n|3|1|1|";
    for (left, went_back) in [(vec![(0, 1, 1.0)], false), (vec![], false), (vec![(0, 1, 1.0)], true)] {
        let case = format!("left: {left:?}, went back in the same commit: {went_back}");
        let (table, store, client) = table_with(&[]).await;
        let table = append(&table, &[(0, 1, 1.0), (60, 2, 2.0)]).await.unwrap();
        let oldest = oldest_file(&table).await;
        let table = append(&table, &[(DAY, 1, 1.0)]).await.unwrap();
        append(&table, &[(2 * DAY, 1, 1.0)]).await.unwrap();
        let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS \
                      bucket, count(*) AS n FROM iot.r GROUP BY device, bucket";
        query(&store, rollup).await;
        let stored = "SELECT date_part('day', bucket) - 1 AS day, device, n FROM iot.r_1h ORDER BY 1, 2";
        assert_eq!(query(&store, stored).await, "|0|1|1|\n|0|2|1|\n|1|1|1|\n|2|1|1|", "{case}");

        let delete = foreign::rewrite(&client, &store.lake(), &oldest, &left).await;
        // The catalog refuses that for a table with rollups.
        foreign::commit_past_the_catalog(&store.lake(), &delete).await;
        let table = append(&store.lake().table("iot.r").await.unwrap(), &[(3 * DAY, 1, 1.0)]).await.unwrap();
        if went_back {
            let back_to = table.metadata().current_snapshot_id();
            let current = append(&table, &[(4 * DAY, 1, 1.0)]).await.unwrap().metadata().current_snapshot_id();
            let mut gone = older_snapshots(&store).await;
            gone.retain(|id| Some(*id) != back_to);
            gone.extend(current);
            let commit = json!({"requirements": [requirement_main(current)], "updates": [
                {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": back_to},
                {"action": "remove-snapshots", "snapshot-ids": gone},
            ]});
            let (status, answer) = client.post(TABLE, &commit).await;
            assert_eq!(status, 200, "{case}: {answer}");
        } else {
            expire_all(&store, &client).await;
        }

        let table = store.lake().table("iot.r").await.unwrap();
        assert_eq!(table.metadata().snapshots().count(), 1, "{case}");
        table.maintain(MaintainOptions::default()).await.unwrap();
        let first = if left.is_empty() { "" } else { "|0|1|1|\n" };
        assert_eq!(query(&store, stored).await, format!("{first}{NEXT_DAYS}"), "{case}");
        let record: Value = serde_json::from_str(&table.metadata().properties()[property::CHANGED_ROWS]).unwrap();
        let changes = record["changes"].as_array().unwrap_or_else(|| panic!("{case}: {record}"));
        let times: Vec<_> =
            changes.iter().map(|c| [&c["time"]["start"], &c["time"]["end"]].map(Value::as_i64)).collect();
        let first_day =
            |time: &Option<i64>| time.is_some_and(|ms| (0..=DAY).contains(&(ms - T0 / 1000).div_euclid(1000)));
        assert!(!times.is_empty() && times.iter().flatten().all(first_day), "{case}: {record}");
    }
}

/// An engine replaces all rows. As after a rollback, the batches of the old rows aren't in the table any more, by their
/// ids and by their numbers, whenever the snapshots before expire.
#[tokio::test]
async fn batches_whose_rows_were_replaced_can_be_sent_again() {
    for expires in ["never", "before", "at once", "after"] {
        let (table, store, client) = table_with(&[]).await;
        let (table, _) = send(&table, &["a", "n1"], 1).await;
        let (table, _) = send(&table, &["b", "n2"], 2).await;
        if expires == "before" {
            expire_all(&store, &client).await;
        }
        let mut replace = foreign::replace(&client, &store.lake(), &[(7, 7, 1.0)]).await;
        if expires == "at once" {
            let snapshots: Vec<i64> = table.metadata().snapshots().map(|s| s.snapshot_id()).collect();
            let removal = json!({"action": "remove-snapshots", "snapshot-ids": snapshots});
            replace["updates"].as_array_mut().unwrap().push(removal);
        }
        let (status, answer) = client.post(TABLE, &replace).await;
        assert_eq!(status, 200, "{expires}: {answer}");
        assert_eq!(rows(&store).await, "|7|7|1.0|", "{expires}");
        if expires == "after" {
            // The snapshot that replaced them goes, too.
            let commit = foreign::append(&client, &store.lake(), &[(8, 8, 1.0)]).await;
            assert_eq!(client.post(TABLE, &commit).await.0, 200);
            expire_all(&store, &client).await;
        }
        assert_eq!(store.lake().table("iot.r").await.unwrap().batch_number("n"), None, "{expires}");
        for (id, device) in [("a", 1), ("b", 2), ("n1", 3), ("n2", 4)] {
            assert!(!send(&table, &[id], device).await.1, "{expires}: {id}");
        }
        assert_eq!(written_again(&store, &table, &["a", "b", "n1", "n2"]).await, [""; 0], "{expires}");
        let there = if expires == "after" { 6 } else { 5 };
        assert_eq!(rows(&store).await.lines().count(), there, "{expires}");
    }
}

/// Who expires the snapshots from before all rows were replaced.
#[derive(Clone, Copy, Debug)]
enum Expires {
    /// Timelake's own maintenance.
    Timelake,
    /// A program that writes to the bucket itself, as PyIceberg does with a catalog of its own. It writes no records.
    Program,
}

/// A program that writes to the bucket itself replaces all rows, and the snapshots from before expire before a rollup is
/// refreshed, or a batch is sent again. Queries on the table never count the old rows, and the batches that brought
/// them are written again.
///
/// If Timelake expires them, it writes down that they are out of the history. If the program does, nothing tells any more
/// why the rows are gone. If the day has fewer rows than the rollup counted, a retention can have dropped it before the
/// others came, so its buckets stay, and the refresh says so. With as many rows, all buckets are computed again.
///
/// A limitation, not the wanted answer: once the snapshot that replaced the rows is gone too, the batches that were in the
/// record of ids before count as sent, though their rows are gone. The table looks as after any expiry then.
#[tokio::test]
async fn rows_that_were_replaced_and_expired_are_gone() {
    let as_many = [(120, 3, 7.0), (240, 1, 7.0)];
    let cases = [Expires::Timelake, Expires::Program].into_iter().flat_map(|e| [(e, false), (e, true)]);
    for ((expires, twice), new) in cases.flat_map(|case| [(case, &as_many[..1]), (case, &as_many[..])]) {
        let case = format!("{expires:?}, twice: {twice}, new rows: {}", new.len());
        let settings = [(property::SNAPSHOT_RETENTION, "0s"), (property::MIN_SNAPSHOTS, "1")];
        let (table, store, client) = table_with(&settings).await;
        let (table, _) = send(&table, &["a", "n1"], 1).await;
        send(&table, &["b", "n2"], 2).await;
        // The table has a record of batch ids then.
        expire_all(&store, &client).await;
        let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1m AS SELECT device, time_bucket(INTERVAL '1 minute', time) AS \
                      bucket, count(*) AS n FROM iot.r GROUP BY device, bucket";
        query(&store, rollup).await;
        timelake::flush().await;
        let replace = foreign::replace(&client, &store.lake(), new).await;
        foreign::commit_past_the_catalog(&store.lake(), &replace).await;

        let expire = async || match expires {
            Expires::Timelake => {
                let table = store.lake().table("iot.r").await.unwrap();
                let options = MaintainOptions { rollups: RollupRefresh::Never, ..MaintainOptions::default() };
                assert!(table.maintain(options).await.unwrap().1.snapshots_expired > 0, "{case}");
            }
            Expires::Program => {
                let removal = removal(&older_snapshots(&store).await);
                foreign::commit_past_the_catalog(&store.lake(), &removal).await;
            }
        };
        expire().await;
        let mut want = if new.len() == 1 { "|3|2|1|" } else { "|1|4|1|\n|3|2|1|" }.to_string();
        if twice {
            send(&store.lake().table("iot.r").await.unwrap(), &["c"], 180).await;
            expire().await;
            want += "\n|180|3|1|";
        }
        assert_eq!(store.lake().table("iot.r").await.unwrap().metadata().snapshots().count(), 1, "{case}");

        let minutes = "SELECT device, date_part('minute', bucket) AS minute, n";
        let counts = format!(
            "{minutes} FROM (SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket, count(*) AS n FROM iot.r \
             GROUP BY device, bucket) ORDER BY 1, 2"
        );
        assert_eq!(query(&store, &counts).await, want, "{case}, before the refresh");
        let newest = store.lake().table("iot.r").await.unwrap();
        let (_, report) = newest.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(query(&store, &counts).await, want, "{case}, after the refresh");
        let by_program = matches!(expires, Expires::Program);
        let kept = by_program && !twice && new.len() == 1;
        assert_eq!(report.partitions_taken_for_dropped.len(), usize::from(kept), "{case}: {report:?}");
        let stored = query(&store, &format!("{minutes} FROM iot.r_1m ORDER BY 1, 2")).await;
        assert_eq!(stored, if kept { "|1|0|1|\n|2|0|1|" } else { &want }, "{case}, in the rollup");

        let table = store.lake().table("iot.r").await.unwrap();
        assert_eq!(table.batch_number("n"), None, "{case}");
        // The snapshot of "a" and "n1" had expired before the rows were replaced. That they count as sent is the
        // limitation.
        for (id, device, in_record) in [("a", 1, true), ("b", 2, false), ("n1", 4, true), ("n2", 5, false)] {
            assert_eq!(send(&table, &[id], device).await.1, by_program && twice && in_record, "{case}: {id}");
        }
    }
}

/// Timelake expires the same snapshots at the same time, and either of the two is first.
#[tokio::test]
async fn two_expiries_at_once_keep_what_each_has() {
    for catalog_first in [false, true] {
        let settings = [(property::SNAPSHOT_RETENTION, "0s"), (property::MIN_SNAPSHOTS, "1")];
        let (table, store, client) = table_with(&settings).await;
        let (table, _) = send(&table, &["a"], 1).await;
        let (table, _) = send(&table, &["b", "c"], 2).await;
        let (table, _) = send(&table, &[], 3).await;
        let body = removal(&older_snapshots(&store).await);
        let own = {
            let table = table.clone();
            let options = MaintainOptions { compact: false, ..MaintainOptions::default() };
            async move { table.maintain(options).await.unwrap().0 }.boxed()
        };
        let catalogs = {
            let client = client.clone();
            async move { client.post(TABLE, &body).await }.boxed()
        };
        let mut held = store.hold();
        let (status, answer) = if catalog_first {
            let own = tokio::spawn(own);
            held.arrived().await;
            let answer = catalogs.await;
            held.release();
            own.await.unwrap();
            answer
        } else {
            let catalogs = tokio::spawn(catalogs);
            held.arrived().await;
            own.await;
            held.release();
            catalogs.await.unwrap()
        };
        assert_eq!(status, 200, "{answer}");
        assert_eq!(written_again(&store, &table, &["a", "b", "c"]).await, [""; 0], "catalog first: {catalog_first}");
    }
}

/// What only Timelake knows of is on the list of a later expiry of its own: the engine can't delete it. The files of rows
/// and manifests are the engine's to delete, which some engines leave to another command.
#[tokio::test]
async fn files_that_the_engine_doesnt_know_are_listed() {
    let (table, store, client) = table_with(&[]).await;
    let (table, _) = send(&table, &["a", "b"], 1).await;
    let (table, _) = send(&table, &["c", "d"], 2).await;
    let own = |table: &Table| -> HashSet<String> {
        let of = |s: &Value| {
            ["timelake.batch-ids", "timelake.last-value-index"].map(|key| s["summary"][key].as_str().map(String::from))
        };
        let metadata = serde_json::to_value(table.metadata()).unwrap();
        metadata["snapshots"].as_array().unwrap().iter().flat_map(of).flatten().collect()
    };
    let before = own(&table);
    expire_all(&store, &client).await;
    let newest = store.lake().table("iot.r").await.unwrap();
    let mut expected: HashSet<String> = before.difference(&own(&newest)).cloned().collect();
    assert!(expected.len() >= 2, "{before:?}");
    let record = newest.metadata().properties()[property::BATCH_ID_RECORD].clone();
    // In case that the catalog stopped before the commit. An expiry that finds it in use takes it off the list.
    expected.insert(record.clone());
    let mut listed = HashSet::new();
    for path in store.paths().await.iter().filter(|path| path.contains("/timelake-expired-")) {
        let list: Value = serde_json::from_slice(&store.read(path).await).unwrap();
        listed.extend(list["files"].as_array().unwrap().iter().map(|f| f.as_str().unwrap().to_string()));
    }
    assert_eq!(listed, expected);
}
