//! Appends that others came before: they go on top of those, all that wait in one version, if the client says that they can
//! (`Catalog::with_rebased_appends`). Everything else is refused. What happens if one is sent twice is in `twice.rs`.

use std::sync::Arc;

use serde_json::{Value, json};
use timelake::{MaintainOptions, Table};
use timelake_catalog::{Catalog, RebasedAppends};
use tokio::task::JoinHandle;

use crate::contract::oldest_file;
use crate::expiry::{expire_all, removal};
use crate::foreign::Writes;
use crate::store::{Fault, FaultyStore};
use crate::{Client, TABLE, append, error, foreign, options, query, requirement_main, rows, schema};

/// A table, its store, and a client that says that its appends can go on top of others.
async fn setup() -> (Table, Arc<FaultyStore>, Client) {
    let (table, store, _) = crate::setup().await;
    let client = Client::rebasing(store.lake());
    (table, store, client)
}

fn commit(client: &Client, body: &Value) -> JoinHandle<(u16, Value)> {
    let (client, body) = (client.clone(), body.clone());
    tokio::spawn(async move { client.post(TABLE, &body).await })
}

/// Commits of one row each, `seconds`, all made of the table as it is now.
async fn made_now(store: &Arc<FaultyStore>, client: &Client, seconds: impl IntoIterator<Item = i64>) -> Vec<Value> {
    let mut commits = vec![];
    for at in seconds {
        commits.push(foreign::append(client, &store.lake(), &[(at, 1, 0.0)]).await);
    }
    commits
}

/// Waits until nobody asks the store for anything: whoever can't go on stands there, or waits for others.
async fn all_wait(store: &FaultyStore) {
    loop {
        let before = store.requests();
        for _ in 0..1000 {
            tokio::task::yield_now().await;
        }
        if store.requests() == before {
            return;
        }
    }
}

/// The seconds of the rows of `iot.r`, as Timelake reads them in a new process.
async fn seconds(store: &Arc<FaultyStore>) -> Vec<i64> {
    let rows = rows(store).await;
    rows.lines().map(|row| row.split('|').nth(1).unwrap().parse().unwrap()).collect()
}

/// Whether the table's snapshots go on from each other, number their files, and count their rows as they should: one row
/// more in each.
async fn is_in_order(store: &Arc<FaultyStore>) {
    let table = store.lake().table("iot.r").await.unwrap();
    let mut snapshots: Vec<_> = table.metadata().snapshots().cloned().collect();
    snapshots.sort_by_key(|s| s.sequence_number());
    let (mut parent, mut below) = (None, vec![]);
    for (i, snapshot) in (1..).zip(&snapshots) {
        assert_eq!((snapshot.sequence_number(), snapshot.parent_snapshot_id()), (i, parent));
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary["total-records"], i.to_string(), "{summary:?}");
        let list = table.lake().storage().read(snapshot.manifest_list()).await.unwrap();
        let list = iceberg::spec::ManifestList::parse_with_version(&list, table.metadata().format_version()).unwrap();
        let mut manifests: Vec<_> =
            list.entries().iter().map(|m| (m.sequence_number, m.manifest_path.clone())).collect();
        manifests.sort();
        assert_eq!(manifests.split_last().unwrap().1, below, "all of the snapshot below, and one more");
        assert_eq!(manifests.last().unwrap().0, i);
        (parent, below) = (Some(snapshot.snapshot_id()), manifests);
    }
    assert_eq!(table.metadata().current_snapshot_id(), parent);
    let mut numbers: Vec<_> = table.files().await.unwrap().iter().map(|file| file.sequence_number).collect();
    numbers.sort_unstable();
    assert_eq!(numbers, (1..).take(snapshots.len()).collect::<Vec<_>>());
}

/// Whether every manifest list in the bucket is one of the table's, or was written by a client, `commits` of which there
/// were with one snapshot each.
async fn leaves_no_lists(store: &Arc<FaultyStore>, clients: usize) {
    let table = store.lake().table("iot.r").await.unwrap();
    let used: Vec<_> = table.metadata().snapshots().map(|s| s.manifest_list().rsplit('/').next().unwrap()).collect();
    let paths = store.paths().await;
    let unused: Vec<_> = paths
        .iter()
        .filter(|path| path.contains("/metadata/snap-"))
        .filter(|path| !used.contains(&path.rsplit('/').next().unwrap()))
        .collect();
    assert!(unused.len() <= clients, "{unused:?}");
}

#[tokio::test]
async fn an_append_goes_on_top_of_what_came_before_it() {
    let (table, store, client) = setup().await;
    let bodies = made_now(&store, &client, [1, 2]).await;
    // A transaction with two inserts.
    let empty = client.get(TABLE).await.1["metadata"].clone();
    let mut two = foreign::append(&client, &store.lake(), &[(3, 1, 0.0)]).await;
    let first = two["updates"][0]["snapshot"].clone();
    let second = foreign::second_snapshot(&store.lake(), &empty, &first, &[(4, 1, 0.0)]).await;
    two["updates"] = json!([
        two["updates"][0],
        two["updates"][1],
        {"action": "add-snapshot", "snapshot": second},
        {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": second["snapshot-id"]},
    ]);

    let mut table = append(&table, &[(0, 1, 0.0)]).await.unwrap();
    for body in bodies.iter().chain([&two]) {
        let (status, answer) = client.post(TABLE, body).await;
        assert_eq!(status, 200, "{answer}");
        let snapshot = answer["metadata"]["current-snapshot-id"].clone();
        assert_eq!(Some(&snapshot), body["updates"].as_array().unwrap().last().unwrap().get("snapshot-id"), "its own");
    }
    assert_eq!(seconds(&store).await, [0, 1, 2, 3, 4]);
    is_in_order(&store).await;
    table = append(&table, &[(5, 1, 0.0)]).await.unwrap();
    assert_eq!(table.version(), 6, "five commits");

    // A client that never got the answer asks again: its rows are there.
    for body in bodies.iter().chain([&two]) {
        let (status, answer) = client.post(TABLE, body).await;
        assert_eq!((status, &answer["metadata"]["last-sequence-number"]), (200, &json!(6)), "{answer}");
        // Also if it asks a catalog that puts nothing on top of others.
        assert_eq!(Client::new(store.lake()).post(TABLE, body).await.0, 200);
    }
    assert_eq!(store.lake().table("iot.r").await.unwrap().version(), 6);
    table.maintain(MaintainOptions::default()).await.unwrap();
    assert_eq!(seconds(&store).await, [0, 1, 2, 3, 4, 5]);
}

/// While one is written, others come. They are committed together, with one conditional write. If one of them can't be,
/// that is told to its client only.
#[tokio::test]
async fn appends_that_wait_are_committed_together() {
    let (table, store, client) = setup().await;
    let bodies = made_now(&store, &client, 0..8).await;
    // Another attempt of a commit, which has written its files once more.
    let mut wrong = bodies[1].clone();
    let snapshot = &mut wrong["updates"][0]["snapshot"];
    let (lake, metadata, id) = (table.lake(), table.metadata(), snapshot["snapshot-id"].as_i64().unwrap());
    let file = foreign::data_file(lake, metadata, &[(100, 1, 1.0)], Writes::Data).await;
    let manifest = foreign::manifest(lake, metadata, id, file, Writes::Data).await;
    foreign::list(lake, metadata, snapshot, vec![manifest]).await;
    let before = store.commits();
    let mut held = store.hold();
    let first = commit(&client, &bodies[0]);
    held.arrived().await;
    let others: Vec<_> = bodies[1..].iter().map(|body| commit(&client, body)).collect();
    // One has lost its connection, and sends its commit a second time.
    let again = commit(&client, &bodies[3]);
    let wrong = commit(&client, &wrong);
    all_wait(&store).await;
    held.release();
    let (status, answer) = first.await.unwrap();
    assert_eq!((status, &answer["metadata"]["last-sequence-number"]), (200, &json!(1)), "{answer}");
    for other in others.into_iter().chain([again]) {
        let (status, answer) = other.await.unwrap();
        assert_eq!((status, &answer["metadata"]["last-sequence-number"]), (200, &json!(8)), "{answer}");
    }
    let (status, answer) = wrong.await.unwrap();
    assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{answer}");
    assert_eq!(store.commits() - before, 2);
    assert_eq!(seconds(&store).await, (0..8).collect::<Vec<_>>());
    is_in_order(&store).await;
}

/// A rollup follows the snapshots of appends that were committed together. A program deleted rows before them, and an
/// engine expires all that tells of it. Or the table goes back to a snapshot in the middle of that version, before or
/// after the rollup has the rows of all.
#[tokio::test]
async fn a_rollup_follows_snapshots_that_came_together() {
    const DAY: i64 = 86_400;
    for (back, refreshed, expired) in
        [(false, false, true), (true, false, false), (true, false, true), (true, true, false), (true, true, true)]
    {
        let case = format!("goes back: {back}, refreshed before: {refreshed}, expired: {expired}");
        let (table, store, client) = setup().await;
        let table = append(&table, &[(0, 1, 1.0), (60, 2, 2.0)]).await.unwrap();
        let oldest = oldest_file(&table).await;
        append(&table, &[(DAY, 1, 1.0)]).await.unwrap();
        let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS \
                      bucket, count(*) AS n FROM iot.r GROUP BY device, bucket";
        query(&store, rollup).await;
        timelake::flush().await;
        let delete = foreign::rewrite(&client, &store.lake(), &oldest, &[(0, 1, 1.0)]).await;
        foreign::commit_past_the_catalog(&store.lake(), &delete).await;

        let bodies = made_now(&store, &client, (2..=5).map(|day| day * DAY)).await;
        let before = store.commits();
        let mut held = store.hold();
        let first = commit(&client, &bodies[0]);
        held.arrived().await;
        let others: Vec<_> = bodies[1..].iter().map(|body| commit(&client, body)).collect();
        all_wait(&store).await;
        held.release();
        for commit in [first].into_iter().chain(others) {
            assert_eq!(commit.await.unwrap().0, 200, "{case}");
        }
        assert_eq!(store.commits() - before, 2, "{case}: three appends in one version");
        let maintain = async || store.lake().table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await;
        if refreshed {
            maintain().await.unwrap();
        }
        if back {
            let table = store.lake().table("iot.r").await.unwrap();
            let current = table.metadata().current_snapshot_id();
            let middle = bodies[2]["updates"][0]["snapshot"]["snapshot-id"].clone();
            let commit = json!({"requirements": [requirement_main(current)], "updates": [
                {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": middle},
            ]});
            let (status, answer) = client.post(TABLE, &commit).await;
            assert_eq!(status, 200, "{case}: {answer}");
        }
        if expired {
            let table = store.lake().table("iot.r").await.unwrap();
            let current = table.metadata().current_snapshot_id();
            let others = table.metadata().snapshots().map(|s| s.snapshot_id()).filter(|id| Some(*id) != current);
            let (status, answer) = client.post(TABLE, &removal(&others.collect::<Vec<_>>())).await;
            assert_eq!(status, 200, "{case}: {answer}");
        }
        let days = if back { 0..=4 } else { 0..=5 };
        assert_eq!(seconds(&store).await, days.clone().map(|day| day * DAY).collect::<Vec<_>>(), "{case}");
        let (_, report) = maintain().await.unwrap();
        assert_eq!(report.partitions_taken_for_dropped, [""; 0], "{case}");
        let stored = "SELECT date_part('day', bucket) - 1 AS day, device, n FROM iot.r_1h ORDER BY 1, 2";
        let want: Vec<_> = days.map(|day| format!("|{day}|1|1|")).collect();
        assert_eq!(query(&store, stored).await, want.join("\n"), "{case}");
    }
}

/// A Timelake writer that knows nothing of the catalog commits while several appends are about to be written, and once
/// more while they are about to be written again.
#[tokio::test]
async fn appends_that_lose_a_race_are_put_on_top() {
    let (mut table, store, client) = setup().await;
    let bodies = made_now(&store, &client, 1..5).await;
    let mut held = store.hold();
    let first = commit(&client, &bodies[0]);
    held.arrived().await;
    let others: Vec<_> = bodies[1..].iter().map(|body| commit(&client, body)).collect();
    all_wait(&store).await;
    for at in [10, 11] {
        let next = store.hold();
        held.release();
        held = next;
        held.arrived().await;
        table = append(&table, &[(at, 1, 0.0)]).await.unwrap();
    }
    held.release();
    assert_eq!(first.await.unwrap().0, 200);
    for other in others {
        assert_eq!(other.await.unwrap().0, 200);
    }
    assert_eq!(seconds(&store).await, [1, 2, 3, 4, 10, 11]);
    is_in_order(&store).await;
    leaves_no_lists(&store, bodies.len()).await;
}

/// Another process that has lost a race asks for the next version with a file, which the end of each commit lists.
#[tokio::test]
async fn others_that_ask_go_first() {
    let (table, store, client) = setup().await;
    let bodies = made_now(&store, &client, 1..4).await;
    let storage = table.lake().storage();
    let request = format!("{}/metadata/version-wanted-{}", table.location(), uuid::Uuid::new_v4());
    storage.write(&request, "1".into()).await.unwrap();

    // Nobody knows of it before the first commit has ended.
    let first = client.post(TABLE, &bodies[0]).await;
    assert_eq!(first.0, 200, "{first:?}");
    let others: Vec<_> = bodies[1..].iter().map(|body| commit(&client, body)).collect();
    let table = append(&table, &[(10, 1, 0.0)]).await.unwrap();
    assert_eq!(table.version(), 3, "right after the first one");
    storage.delete_many(vec![request]).await.unwrap();
    for other in others {
        let (status, answer) = other.await.unwrap();
        assert_eq!((status, &answer["metadata"]["last-sequence-number"]), (200, &json!(4)), "{answer}");
    }
    assert_eq!(store.lake().table("iot.r").await.unwrap().version(), 4);
    assert_eq!(seconds(&store).await, [1, 2, 3, 10]);
    is_in_order(&store).await;
}

/// If the store's answer is lost, all of a version share its outcome, and those that ask again find it, or commit.
#[tokio::test]
async fn an_unknown_outcome_is_everybodys() {
    for (fault, landed) in [(Fault::LandThenBreak, true), (Fault::Break, false)] {
        let (_, store, client) = setup().await;
        let bodies = made_now(&store, &client, 0..4).await;
        let mut held = store.hold();
        let first = commit(&client, &bodies[0]);
        held.arrived().await;
        let others: Vec<_> = bodies[1..].iter().map(|body| commit(&client, body)).collect();
        all_wait(&store).await;
        let next = store.hold();
        held.release();
        let mut held = next;
        assert_eq!(first.await.unwrap().0, 200);
        held.arrived().await;
        store.set(fault);
        held.release();
        for other in others {
            let (status, answer) = other.await.unwrap();
            assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{fault:?}: {answer}");
        }
        store.set(Fault::None);
        assert_eq!(seconds(&store).await.len(), if landed { 4 } else { 1 }, "{fault:?}");
        for body in &bodies {
            assert_eq!(client.post(TABLE, body).await.0, 200, "{fault:?}");
        }
        assert_eq!(seconds(&store).await, [0, 1, 2, 3], "{fault:?}");
        is_in_order(&store).await;
    }
}

/// The table is dropped while appends to it wait, and there is another one with its name by then.
#[tokio::test]
async fn appends_never_go_to_another_table_with_the_name() {
    let (_, store, client) = setup().await;
    let bodies = made_now(&store, &client, 0..4).await;
    let mut held = store.hold();
    let first = commit(&client, &bodies[0]);
    held.arrived().await;
    let others: Vec<_> = bodies[1..].iter().map(|body| commit(&client, body)).collect();
    all_wait(&store).await;
    store.lake().drop_table("iot.r").await.unwrap();
    let next = store.lake().create_table("iot.r", &schema(), options()).await.unwrap();
    // This one was made of the new table.
    let body = made_now(&store, &client, [7]).await.remove(0);
    let new = commit(&client, &body);
    all_wait(&store).await;
    held.release();
    for old in [first].into_iter().chain(others) {
        let (status, answer) = old.await.unwrap();
        assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    }
    assert_eq!(new.await.unwrap().0, 200);
    let table = store.lake().table("iot.r").await.unwrap();
    assert_eq!((table.metadata().uuid(), seconds(&store).await), (next.metadata().uuid(), vec![7]));
}

/// A client that hangs up while its append waits: it is committed, or it isn't there, and nobody else waits for ever.
#[tokio::test]
async fn a_client_that_hangs_up_stops_nobody() {
    let (_, store, client) = setup().await;
    let bodies = made_now(&store, &client, 0..3).await;
    let mut held = store.hold();
    let first = commit(&client, &bodies[0]);
    held.arrived().await;
    let (second, third) = (commit(&client, &bodies[1]), commit(&client, &bodies[2]));
    all_wait(&store).await;
    first.abort();
    second.abort();
    held.release();
    assert_eq!(third.await.unwrap().0, 200);
    assert_eq!(seconds(&store).await, [0, 1, 2]);
}

/// Who says that its appends can go on top, and what the catalog is told to do about it.
#[tokio::test]
async fn an_append_goes_on_top_if_its_client_asks() {
    use RebasedAppends::{All, Asked, None as Never};
    assert_eq!(RebasedAppends::default(), Asked);
    let no_bool = [Some("yes"), Some(""), Some("true, true")].map(|said| (Asked, said, 400));
    let cases = [
        (Asked, None, 409),
        (Asked, Some("false"), 409),
        (Asked, Some("true"), 200),
        (Asked, Some("True"), 200),
        (Never, None, 409),
        (Never, Some("true"), 409),
        (All, None, 200),
        (All, Some("true"), 200),
        (All, Some("false"), 409),
    ];
    for (setting, said, expected) in cases.into_iter().chain(no_bool) {
        for path in [TABLE, "/v1/transactions/commit"] {
            let case = format!("{setting:?}, the client says {said:?}, {path}");
            let (table, store, _) = setup().await;
            let mut client = Client::of(Catalog::new(store.lake()).with_rebased_appends(setting));
            if let Some(said) = said {
                client = client.with_header("timelake-rebase-appends", said);
            }
            let mut body = made_now(&store, &client, [1]).await.remove(0);
            append(&table, &[(0, 1, 0.0)]).await.unwrap();
            if path != TABLE {
                body["identifier"] = json!({"namespace": ["iot"], "name": "r"});
                body = json!({"table-changes": [body]});
            }
            let (status, answer) = client.post(path, &body).await;
            let expected = if path != TABLE && expected == 200 { 204 } else { expected };
            assert_eq!(status, expected, "{case}: {answer}");
            let there = if status < 300 { vec![0, 1] } else { vec![0] };
            assert_eq!(seconds(&store).await, there, "{case}");
        }
    }
}

/// Whatever isn't only an append is refused, also if its client says that its appends can go on top.
#[tokio::test]
async fn nothing_else_is_put_on_top() {
    type Change = fn(&mut Value);
    let changes: [(&str, Change); 11] = [
        ("not saying for which table it is", |c| c["requirements"] = json!([requirement_main(None)])),
        ("not saying what it was made of", |c| {
            c["requirements"].as_array_mut().unwrap().pop();
        }),
        ("asking for more", |c| {
            let more = json!({"type": "assert-default-spec-id", "default-spec-id": 0});
            c["requirements"].as_array_mut().unwrap().push(more);
        }),
        ("made of other columns than the table has", |c| {
            let more = json!({"type": "assert-current-schema-id", "current-schema-id": 7});
            c["requirements"].as_array_mut().unwrap().push(more);
        }),
        ("another operation", |c| c["updates"][0]["snapshot"]["summary"]["operation"] = json!("overwrite")),
        ("another change with it", |c| {
            let more = json!({"action": "set-properties", "updates": {"owner": "ada"}});
            c["updates"].as_array_mut().unwrap().push(more);
        }),
        ("a branch beside main", |c| c["updates"][1]["ref-name"] = json!("audit")),
        ("a snapshot that main isn't put at", |c| {
            c["updates"].as_array_mut().unwrap().pop();
        }),
        ("made of other columns", |c| c["updates"][0]["snapshot"]["schema-id"] = json!(7)),
        ("not saying which columns it was made of", |c| {
            c["updates"][0]["snapshot"].as_object_mut().unwrap().remove("schema-id");
        }),
        ("made of a snapshot that isn't the one it asserts", |c| {
            c["updates"][0]["snapshot"]["parent-snapshot-id"] = json!(7);
        }),
    ];
    for ((what, change), is_empty) in changes.into_iter().flat_map(|change| [(change, true), (change, false)]) {
        let case = format!("{what}, the table was empty when it was made: {is_empty}");
        let (mut table, store, client) = setup().await;
        if !is_empty {
            table = append(&table, &[(0, 1, 0.0)]).await.unwrap();
        }
        let before = seconds(&store).await;
        let mut body = made_now(&store, &client, [2]).await.remove(0);
        change(&mut body);
        append(&table, &[(1, 1, 0.0)]).await.unwrap();
        let (status, answer) = client.post(TABLE, &body).await;
        assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{case}: {answer}");
        assert_eq!(seconds(&store).await, [before, vec![1]].concat(), "{case}");
    }

    // One that rewrites files.
    let (table, store, client) = setup().await;
    let table = append(&table, &[(0, 1, 0.0)]).await.unwrap();
    let old = table.files().await.unwrap()[0].data_file.file_path().to_string();
    let mut body = foreign::rewrite(&client, &store.lake(), &old, &[(1, 1, 0.0)]).await;
    append(&table, &[(2, 1, 0.0)]).await.unwrap();
    assert_eq!(client.post(TABLE, &body).await.0, 409);
    body["updates"][0]["snapshot"]["summary"]["operation"] = json!("append");
    assert_eq!(client.post(TABLE, &body).await.0, 400, "it says that it appends, and removes a file");
    assert_eq!(seconds(&store).await, [0, 2]);
}

/// Rows are added to whatever is there, also if that isn't what the client saw. An engine that tries again after a 409
/// does the same.
#[tokio::test]
async fn an_append_goes_on_top_of_what_was_rolled_back() {
    let (table, store, client) = setup().await;
    let first = append(&table, &[(0, 1, 0.0)]).await.unwrap();
    append(&first, &[(1, 1, 0.0)]).await.unwrap();
    let body = made_now(&store, &client, [2]).await.remove(0);
    let table = store.lake().table("iot.r").await.unwrap();
    table.rollback(first.metadata().current_snapshot_id().unwrap()).await.unwrap();
    let (status, answer) = client.post(TABLE, &body).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(seconds(&store).await, [0, 2]);
}

/// The files have the columns that the client saw. A column has another name since, one is new, and one is gone.
#[tokio::test]
async fn an_append_goes_on_top_of_other_columns() {
    let (_, store, client) = setup().await;
    let bodies = made_now(&store, &client, [1, 2]).await;
    assert_eq!(client.post(TABLE, &bodies[0]).await.0, 200);
    let mut fields = client.get(TABLE).await.1["metadata"]["schemas"][0]["fields"].clone();
    fields[1]["name"] = json!("machine");
    fields[2] = json!({"id": 5, "name": "value", "type": "string", "required": false});
    let change = json!({"requirements": [], "updates": [
        {"action": "add-schema", "schema": {"type": "struct", "schema-id": 1, "fields": fields}},
        {"action": "set-current-schema", "schema-id": -1},
    ]});
    let (status, answer) = client.post(TABLE, &change).await;
    assert_eq!(status, 200, "{answer}");
    let (status, answer) = client.post(TABLE, &bodies[1]).await;
    assert_eq!(status, 200, "{answer}");
    let snapshots = answer["metadata"]["snapshots"].as_array().unwrap();
    assert_eq!(snapshots.iter().map(|s| s["schema-id"].as_i64().unwrap()).collect::<Vec<_>>(), [0, 1]);
    let read = query(&store, "SELECT date_part('second', time)::INT, machine, value FROM iot.r ORDER BY 1").await;
    assert_eq!(read, "|1|1||\n|2|1||", "another column with the name of one that is gone has no values");
}

/// DuckDB says which columns it saw. Of a client that doesn't ask for it, such an append isn't put on top, whatever the
/// catalog's setting is: a `MERGE` that finds nothing to replace sends the same. If the columns change, also while the
/// append waits, it is refused, and the client sees them when it tries again.
#[tokio::test]
async fn an_append_can_say_which_columns_it_saw() {
    let (table, store, client) = setup().await;
    let mut bodies = made_now(&store, &client, 1..4).await;
    for body in &mut bodies {
        let columns = json!({"type": "assert-current-schema-id", "current-schema-id": 0});
        body["requirements"].as_array_mut().unwrap().push(columns);
    }
    append(&table, &[(0, 1, 0.0)]).await.unwrap();
    let silent = Client::of(Catalog::new(store.lake()).with_rebased_appends(RebasedAppends::All));
    let (status, answer) = silent.post(TABLE, &bodies[0]).await;
    assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    let (status, answer) = client.post(TABLE, &bodies[0]).await;
    assert_eq!(status, 200, "{answer}");

    let mut held = store.hold();
    let waits = commit(&client, &bodies[1]);
    held.arrived().await;
    let metadata = client.get(TABLE).await.1["metadata"].clone();
    let mut fields = metadata["schemas"][0]["fields"].clone();
    let id = metadata["last-column-id"].as_i64().unwrap() + 1;
    fields.as_array_mut().unwrap().push(json!({"id": id, "name": "unit", "type": "string", "required": false}));
    let change = json!({"requirements": [], "updates": [
        {"action": "add-schema", "schema": {"type": "struct", "schema-id": 1, "fields": fields}},
        {"action": "set-current-schema", "schema-id": -1},
    ]});
    let (status, answer) = Client::new(store.lake()).post(TABLE, &change).await;
    assert_eq!(status, 200, "{answer}");
    held.release();
    for (status, answer) in [waits.await.unwrap(), client.post(TABLE, &bodies[2]).await] {
        assert_eq!((status, error(&answer)), (409, "CommitFailedException"), "{answer}");
    }
    assert_eq!(seconds(&store).await, [0, 1]);
}

/// A client has had the table open for longer than its snapshots are kept, and writes its files then. The snapshot with
/// its number has expired, and was there before the files. So it can't be the client's.
#[tokio::test]
async fn a_late_append_goes_on_top() {
    let (mut table, store, client) = setup().await;
    let loaded = client.get(TABLE).await.1["metadata"].clone();
    for at in 0..3 {
        table = append(&table, &[(at, 1, 0.0)]).await.unwrap();
    }
    expire_all(&store, &client).await;
    let metadata = serde_json::from_value(loaded).unwrap();
    let mut body = made_now(&store, &client, [9]).await.remove(0);
    let snapshot = foreign::snapshot(&store.lake(), &metadata, &[(9, 1, 0.0)], "append", Writes::Data).await;
    body["requirements"][1] = requirement_main(None);
    body["updates"][1]["snapshot-id"] = snapshot["snapshot-id"].clone();
    body["updates"][0]["snapshot"] = snapshot;
    let (status, answer) = client.post(TABLE, &body).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(seconds(&store).await, [0, 1, 2, 9]);
    // Once its own has expired as well, nothing tells that this one is the same.
    append(&store.lake().table("iot.r").await.unwrap(), &[(10, 1, 0.0)]).await.unwrap();
    expire_all(&store, &client).await;
    for client in [client, Client::new(store.lake())] {
        let (status, answer) = client.post(TABLE, &body).await;
        assert_eq!((status, error(&answer)), (500, "CommitStateUnknownException"), "{answer}");
    }
    assert_eq!(seconds(&store).await, [0, 1, 2, 9, 10]);
}
