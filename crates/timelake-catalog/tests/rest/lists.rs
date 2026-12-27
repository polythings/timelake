//! What a commit says of the files that the table had before: its manifest list against that of the snapshot it is on top
//! of. A client that leaves out a manifest by mistake would take rows out of the table, and nobody would be told.

use std::sync::Arc;

use iceberg::spec::{ManifestFile, ManifestStatus, TableMetadata};
use serde_json::{Value, json};
use timelake::{Lake, LiveEntry};

use crate::foreign::{self, Writes};
use crate::store::FaultyStore;
use crate::{Client, TABLE, error, message, rows, setup};

/// A table with two appends of another engine, each in a manifest of its own.
struct Two {
    store: Arc<FaultyStore>,
    client: Client,
    lake: Lake,
    metadata: TableMetadata,
    /// The older one first.
    files: Vec<LiveEntry>,
}

impl Two {
    async fn new() -> Self {
        let (_, store, client) = setup().await;
        let lake = store.lake();
        for second in 0..2 {
            let commit = foreign::append(&client, &lake, &[(second, 1, 1.0)]).await;
            assert_eq!(client.post(TABLE, &commit).await.0, 200);
        }
        let table = lake.table("iot.r").await.unwrap();
        let mut files = table.files().await.unwrap().to_vec();
        files.sort_by_key(|file| file.sequence_number);
        assert_eq!(files.len(), 2);
        Self { store, client, lake, metadata: table.metadata().clone(), files }
    }

    fn path(&self, file: usize) -> &str {
        self.files[file].data_file.file_path()
    }

    /// An append of a third row, the manifest of it, and those of the first two, the older one first.
    async fn third(&self) -> (Value, ManifestFile, [ManifestFile; 2]) {
        let commit = foreign::append(&self.client, &self.lake, &[(2, 1, 1.0)]).await;
        let mut listed = foreign::listed(&self.lake, &commit["updates"][0]["snapshot"]).await;
        listed.sort_by_key(|manifest| manifest.sequence_number);
        let [first, second, third] = listed.try_into().unwrap();
        (commit, third, [first, second])
    }

    /// `commit` with `manifests` in its list.
    async fn listing(&self, commit: &Value, manifests: &[&ManifestFile]) -> Value {
        let mut commit = commit.clone();
        let manifests = manifests.iter().map(|m| (*m).clone()).collect();
        foreign::list(&self.lake, &self.metadata, &mut commit["updates"][0]["snapshot"], manifests).await;
        commit
    }

    /// A manifest of `commit` with some of the two files, each with a sequence number.
    async fn older(&self, commit: &Value, files: &[(usize, i64, ManifestStatus)]) -> ManifestFile {
        let files = files.iter().map(|(at, sequence_number, status)| {
            (LiveEntry { sequence_number: *sequence_number, ..self.files[*at].clone() }, *status)
        });
        foreign::older(&self.lake, &self.metadata, id(commit), files).await
    }

    async fn assert_refused(&self, commit: &Value, says: &[&str]) {
        let (status, answer) = self.client.post(TABLE, commit).await;
        assert_eq!((status, error(&answer)), (400, "BadRequestException"), "{says:?}: {answer}");
        assert!(says.iter().all(|says| message(&answer).contains(says)), "{says:?}: {answer}");
        assert_eq!(rows(&self.store).await, "|0|1|1.0|\n|1|1|1.0|", "{says:?}");
    }
}

fn id(commit: &Value) -> i64 {
    commit["updates"][0]["snapshot"]["snapshot-id"].as_i64().unwrap()
}

#[tokio::test]
async fn older_files_arent_left_out() {
    let two = Two::new().await;
    let (commit, third, [first, _]) = two.third().await;
    let (one, another) = (two.files[0].sequence_number, two.files[1].sequence_number);

    // The list was made of the snapshot before, and the commit says that it is on top of the newest.
    let left_out = two.listing(&commit, &[&third, &first]).await;
    two.assert_refused(&left_out, &["leaves out", two.path(1)]).await;

    // Two manifests merged into one, and one of the files is forgotten.
    let merged = two.older(&commit, &[(1, another, ManifestStatus::Existing)]).await;
    two.assert_refused(&two.listing(&commit, &[&third, &merged]).await, &["leaves out", two.path(0)]).await;

    let merged =
        two.older(&commit, &[(0, one, ManifestStatus::Existing), (1, another, ManifestStatus::Existing)]).await;
    let (status, answer) = two.client.post(TABLE, &two.listing(&commit, &[&third, &merged]).await).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows(&two.store).await, "|0|1|1.0|\n|1|1|1.0|\n|2|1|1.0|");
}

#[tokio::test]
async fn older_files_stay_as_they_are() {
    let two = Two::new().await;
    let (commit, third, [first, second]) = two.third().await;
    let one = two.files[0].sequence_number;

    // With a higher number, an old version of a row wins over newer ones.
    let newer = two.older(&commit, &[(0, one + 1, ManifestStatus::Existing)]).await;
    two.assert_refused(&two.listing(&commit, &[&third, &newer, &second]).await, &["keeps", two.path(0)]).await;
    let renumbered = ManifestFile { sequence_number: one + 1, ..first.clone() };
    two.assert_refused(&two.listing(&commit, &[&third, &renumbered, &second]).await, &[&first.manifest_path]).await;

    // Rows would be there twice, or stay though the commit says that they are gone.
    for (status, says) in [(ManifestStatus::Existing, "keeps"), (ManifestStatus::Deleted, "removes")] {
        let twice = two.older(&commit, &[(0, one, status)]).await;
        let mut twice = two.listing(&commit, &[&third, &twice, &first, &second]).await;
        twice["updates"][0]["snapshot"]["summary"]["operation"] = json!("overwrite");
        two.assert_refused(&twice, &[says, two.path(0)]).await;
    }

    // Files that the table never had. Their rows come with no word that they are new.
    let stranger = foreign::data_file(&two.lake, &two.metadata, &[(9, 1, 9.0)], Writes::Data).await;
    let path = stranger.file_path().to_string();
    let kept = LiveEntry { data_file: Arc::new(stranger.clone()), ..two.files[0].clone() };
    let kept = [(kept, ManifestStatus::Existing)];
    let kept = foreign::older(&two.lake, &two.metadata, id(&commit), kept).await;
    two.assert_refused(&two.listing(&commit, &[&third, &kept, &first, &second]).await, &["keeps", &path]).await;
    let of_another = foreign::manifest(&two.lake, &two.metadata, 77, stranger, Writes::Data).await;
    let of_another = ManifestFile { sequence_number: one, min_sequence_number: one, ..of_another };
    let listed = two.listing(&commit, &[&third, &of_another, &first, &second]).await;
    two.assert_refused(&listed, &[&of_another.manifest_path]).await;
}

/// The client says that its rows go on top of whatever is there. So the catalog makes a list of that, and only takes the
/// client's own manifests from its list.
#[tokio::test]
async fn an_append_on_top_loses_nothing() {
    let two = Two::new().await;
    let (commit, third, [first, _]) = two.third().await;
    let left_out = two.listing(&commit, &[&third, &first]).await;
    let (status, answer) = Client::rebasing(two.lake.clone()).post(TABLE, &left_out).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows(&two.store).await, "|0|1|1.0|\n|1|1|1.0|\n|2|1|1.0|");
}

/// The second snapshot of a transaction is on top of the first, which the table doesn't have yet.
#[tokio::test]
async fn a_transaction_keeps_what_it_added() {
    let two = Two::new().await;
    let before = two.client.get(TABLE).await.1["metadata"].clone();
    let (mut commit, third, _) = two.third().await;
    let first = commit["updates"][0]["snapshot"].clone();
    let second = foreign::second_snapshot(&two.lake, &before, &first, &[(3, 1, 1.0)]).await;
    commit["updates"][1]["snapshot-id"] = second["snapshot-id"].clone();
    commit["updates"].as_array_mut().unwrap().insert(1, json!({"action": "add-snapshot", "snapshot": second}));

    let mut without = commit.clone();
    let mut listed = foreign::listed(&two.lake, &second).await;
    listed.retain(|manifest| manifest.manifest_path != third.manifest_path);
    foreign::list(&two.lake, &two.metadata, &mut without["updates"][1]["snapshot"], listed).await;
    two.assert_refused(&without, &["leaves out"]).await;
    let (status, answer) = two.client.post(TABLE, &commit).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows(&two.store).await, "|0|1|1.0|\n|1|1|1.0|\n|2|1|1.0|\n|3|1|1.0|");
}

/// A snapshot of another branch is on top of an older one.
#[tokio::test]
async fn a_branch_starts_at_an_older_snapshot() {
    let two = Two::new().await;
    let (mut commit, third, [first, second]) = two.third().await;
    let parent = two.files[0].snapshot_id;
    commit["updates"][0]["snapshot"]["parent-snapshot-id"] = parent.into();
    commit["updates"][1]["ref-name"] = json!("trial");
    commit["requirements"][1] = json!({"type": "assert-ref-snapshot-id", "ref": "trial", "snapshot-id": null});
    // That one doesn't have the second file.
    let listed = two.listing(&commit, &[&third, &first, &second]).await;
    two.assert_refused(&listed, &[&second.manifest_path]).await;
    let mut listed = two.listing(&commit, &[&third, &first]).await;
    listed["updates"][0]["snapshot"]["parent-snapshot-id"] = 77.into();
    two.assert_refused(&listed, &["77"]).await;
    listed["updates"][0]["snapshot"]["parent-snapshot-id"] = parent.into();
    let (status, answer) = two.client.post(TABLE, &listed).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows(&two.store).await, "|0|1|1.0|\n|1|1|1.0|");
}
