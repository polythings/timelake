//! A commit that is sent twice at once, as when a proxy repeats a request. After an error that says that the commit
//! failed, a client deletes the files that it wrote. So such an answer is right only if no version of any table needs
//! them, whatever the other request, and everybody else, have done in the meantime.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use iceberg::spec::{FormatVersion, Manifest, ManifestList, TableMetadata};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::Value;
use timelake_format::commit::Dropped;
use timelake_format::layout::metadata_version;
use tokio::task::JoinHandle;

use crate::creates::{TABLES, body, by_device, empty};
use crate::foreign::Writes;
use crate::staged::{create, snapshot, stage};
use crate::store::{FaultyStore, Held};
use crate::{Client, TABLE, error};

/// What becomes of a table whose commit was sent twice, before the second one is answered.
#[derive(Clone, Copy, Debug)]
enum Then {
    Nothing,
    /// It is dropped without its files.
    Dropped,
    /// And another client creates a table under the name.
    Another,
    /// Or the namespace is dropped, too.
    NamespaceDropped,
    /// It is dropped with its files.
    Purged,
}

impl Then {
    async fn happens(self, client: &Client, case: &str) {
        let drop = match self {
            Self::Nothing => return,
            Self::Purged => "?purgeRequested=true",
            Self::Dropped | Self::Another | Self::NamespaceDropped => "",
        };
        assert_eq!(client.delete(&format!("{TABLE}{drop}")).await.0, 204, "{case}");
        match self {
            Self::Another => assert_eq!(client.post(TABLES, &body("r", &by_device())).await.0, 200, "{case}"),
            Self::NamespaceDropped => assert_eq!(client.delete("/v1/namespaces/iot").await.0, 204, "{case}"),
            _ => {}
        }
    }
}

/// A client that is about to commit.
struct Ready {
    /// What is there: its files, and what was there before.
    store: Arc<FaultyStore>,
    commit: Value,
    /// The files that it wrote. After an error that says that the commit failed, it deletes them.
    files: HashSet<String>,
}

/// It has staged the table, and written the files of the first snapshot.
async fn about_to_create() -> Ready {
    let (store, client) = empty().await;
    let staged = stage(&client, &by_device()).await;
    let first = snapshot(&store, &staged, &[(0, 1, 1.0)], Writes::Data).await;
    timelake::flush().await;
    let files = files_of(&store, first["manifest-list"].as_str().unwrap()).await;
    assert_eq!(files.len(), 3, "a manifest list, a manifest, and a data file: {files:?}");
    Ready { store, commit: create(&staged, Some(&first)), files }
}

/// The files that a snapshot with this manifest list needs, as far as they are there.
async fn files_of(store: &Arc<FaultyStore>, manifest_list: &str) -> HashSet<String> {
    let read = async |uri: &str| store.read_opt(uri.strip_prefix("memory://test/").unwrap()).await;
    let mut files = HashSet::from([manifest_list.to_string()]);
    let Some(list) = read(manifest_list).await else { return files };
    let list = ManifestList::parse_with_version(&list, FormatVersion::V2).unwrap();
    for manifest in list.entries() {
        files.insert(manifest.manifest_path.clone());
        if let Some(manifest) = read(&manifest.manifest_path).await {
            let manifest = Manifest::parse_avro(&manifest).unwrap();
            files.extend(manifest.entries().iter().filter(|e| e.is_alive()).map(|e| e.file_path().to_string()));
        }
    }
    files
}

/// The versions at the table's place that need one of `files`, but for those whose files a drop deletes.
async fn versions_with(store: &Arc<FaultyStore>, files: &HashSet<String>) -> Vec<u64> {
    let mut versions = BTreeMap::new();
    for path in store.paths().await.into_iter().filter(|path| path.starts_with("wh/iot/r/")) {
        if let Some(version) = metadata_version(&path) {
            versions.insert(version, store.read(&path).await);
        }
    }
    let mut found = vec![];
    for (version, file) in versions {
        if let Some(marker) = Dropped::read(&file) {
            if !marker.files_kept {
                found.clear();
            }
            continue;
        }
        let metadata: TableMetadata = serde_json::from_slice(&file).unwrap();
        for snapshot in metadata.snapshots() {
            if !files_of(store, snapshot.manifest_list()).await.is_disjoint(files) {
                found.push(version);
                break;
            }
        }
    }
    found
}

/// Whether a client keeps the files that it wrote after this answer to its commit. It deletes them after an error that
/// says that the commit failed.
fn keeps_files(answer: &(u16, Value)) -> bool {
    answer.0 == 200 || error(&answer.1) == "CommitStateUnknownException"
}

/// Sends `commit` from another process, and lets it go on until the request after the next `requests` of it is held. An
/// error if it ends before that, or without waiting for it, which says whether one was held.
async fn sent_and_held(
    store: &Arc<FaultyStore>,
    commit: &Value,
    requests: usize,
) -> Result<(Held, JoinHandle<(u16, Value)>), bool> {
    let held = store.hold_after(requests);
    let (client, commit) = (Client::new(store.lake()), commit.clone());
    let sent = tokio::spawn(async move { client.post(TABLE, &commit).await });
    until_held(held, sent).await.map_err(|(was_held, _)| was_held)
}

/// Waits until a request of `sent` is held. An error with its answer, and whether one was held, if it doesn't wait for
/// that: some writes are in the background.
async fn until_held(
    mut held: Held,
    mut sent: JoinHandle<(u16, Value)>,
) -> Result<(Held, JoinHandle<(u16, Value)>), (bool, (u16, Value))> {
    tokio::select! {
        biased;
        () = held.arrived() => {}
        answer = &mut sent => return Err((false, answer.unwrap())),
    }
    // The clock only goes on when nothing else does.
    match tokio::time::timeout(Duration::from_secs(1), &mut sent).await {
        Ok(answer) => {
            held.release();
            Err((true, answer.unwrap()))
        }
        Err(_) => Ok((held, sent)),
    }
}

/// One of the two is held at each of its requests while the other creates the table, and again at each one after that
/// until `then`. Checks its answer, and returns how many orders there were.
async fn sent_twice(then: Then) -> usize {
    let Ready { store: ready, commit, files } = about_to_create().await;
    let mut orders = 0;
    for before in 0.. {
        // At the same request, and then at each one after it.
        for after in std::iter::once(None).chain((0..).map(Some)) {
            let case = format!("created before request {before}, then {then:?} {after:?} after it");
            let store = ready.fork();
            let client = Client::new(store.lake());
            let (mut held, mut sent) = match sent_and_held(&store, &commit, before).await {
                Ok(held) => held,
                Err(true) => break,
                Err(false) => return orders,
            };
            assert_eq!(client.post(TABLE, &commit).await.0, 200, "{case}");
            timelake::flush().await;
            if let Some(requests) = after {
                let next = store.hold_after(requests);
                held.release();
                (held, sent) = match until_held(next, sent).await {
                    Ok(held) => held,
                    Err((was_held, answer)) => {
                        assert_eq!(answer.0, 200, "{case}: {}", answer.1);
                        if was_held {
                            continue;
                        }
                        break;
                    }
                };
            }
            then.happens(&client, &case).await;
            held.release();
            let answer = sent.await.unwrap();
            let needed = versions_with(&store, &files).await;
            assert!(keeps_files(&answer) || needed.is_empty(), "{case}: {needed:?} have its files: {answer:?}");
            assert_eq!(needed.is_empty(), matches!(then, Then::Purged), "{case}");
            orders += 1;
            if matches!(then, Then::Nothing) {
                assert_eq!(answer.0, 200, "{case}: {}", answer.1);
                break;
            }
        }
    }
    unreachable!()
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_is_sent_twice() {
    let orders = sent_twice(Then::Nothing).await;
    assert!(orders > 10, "{orders}");
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_is_sent_twice_and_a_drop() {
    let orders = sent_twice(Then::Dropped).await;
    assert!(orders > 80, "{orders}");
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_is_sent_twice_and_another_table() {
    let orders = sent_twice(Then::Another).await;
    assert!(orders > 80, "{orders}");
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_is_sent_twice_and_a_dropped_namespace() {
    let orders = sent_twice(Then::NamespaceDropped).await;
    assert!(orders > 80, "{orders}");
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_is_sent_twice_and_a_purge() {
    let orders = sent_twice(Then::Purged).await;
    assert!(orders > 80, "{orders}");
}

/// The same with requests that take a random time, beside others who create and drop tables under the name.
#[tokio::test(start_paused = true)]
async fn a_commit_that_is_sent_twice_beside_others() {
    let Ready { store: ready, commit, files } = about_to_create().await;
    let mut told: BTreeMap<String, usize> = BTreeMap::new();
    for seed in 0..200 {
        let store = ready.fork();
        let mut random = StdRng::seed_from_u64(seed);
        let mut at = |ms: u64| Duration::from_millis(random.random_range(0..ms));
        store.delay_each(seed);
        let sent = [at(50), at(200)].map(|at| {
            let (client, store) = (Client::new(store.lake()), &store);
            let (commit, files) = (&commit, &files);
            async move {
                tokio::time::sleep(at).await;
                let answer = client.post(TABLE, commit).await;
                let needed = versions_with(store, files).await;
                assert!(
                    keeps_files(&answer) || needed.is_empty(),
                    "seed {seed}: {needed:?} have its files: {answer:?}"
                );
                let are_needed = if needed.is_empty() { "no table has them" } else { "a table has them" };
                format!("{} {}, {are_needed}", answer.0, error(&answer.1))
            }
        });
        let others = async {
            let client = Client::new(store.lake());
            let mut random = StdRng::seed_from_u64(!seed);
            for _ in 0..5 {
                tokio::time::sleep(Duration::from_millis(random.random_range(0..80))).await;
                // There may be a table already, or none to drop.
                match random.random_range(0..10) {
                    0..3 => client.post(TABLES, &body("r", &by_device())).await,
                    3..9 => client.delete(TABLE).await,
                    _ => client.delete(&format!("{TABLE}?purgeRequested=true")).await,
                };
            }
        };
        let (answers, ()) = tokio::join!(futures::future::join_all(sent), others);
        for answer in answers {
            *told.entry(answer).or_default() += 1;
        }
    }
    for (answer, least) in [
        ("200 , a table has them", 100),
        ("404 NoSuchTableException, no table has them", 15),
        ("409 CommitFailedException, no table has them", 30),
        ("500 CommitStateUnknownException, a table has them", 20),
    ] {
        assert!(told.get(answer) > Some(&least), "{answer}: {told:?}");
    }
    assert_eq!(told.keys().find(|answer| answer.starts_with("400")), None, "{told:?}");
}
