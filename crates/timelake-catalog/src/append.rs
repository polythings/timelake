//! Appends that others came before ([`Catalog::with_rebased_appends`]).
//!
//! An engine makes its snapshot on top of the one it has seen. If another commit comes first, the catalog has to refuse
//! it (409), and the engine makes the same snapshot again on top of the newer one, as it doesn't matter to rows that are
//! only added what was added before them. With many writers most of their tries are lost. Here the catalog does that for
//! them: it writes a manifest list with what the table has by then and the client's own manifests, and changes the
//! snapshot to say so. Its id, its data files, and its manifests stay.
//!
//! It does so for a client that says that this is what it would do itself ([`Commit::rebase`]). A commit doesn't tell: an
//! engine that replaces rows, and finds none to replace, sends an append as well. After a 409 it looks again whether there
//! are some by now.
//!
//! Such a commit is never told that it failed (409), as long as the table is there. Another request with the same commit,
//! which a proxy repeated, could still be put on top of whatever is there by then, and the client would have deleted the
//! files.
//!
//! Appends to a table that come while one is committed wait for it. All that wait go into the next version, each with its
//! snapshot, so they need one conditional write and not one each.
//!
//! So the next version is ready as soon as the last one is there, and others that write to the table without this catalog,
//! such as its maintenance, would come too late each time. They ask it to wait ([`Table::let_others_commit`]).

use std::collections::HashMap;
use std::mem;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use iceberg::spec::{
    FormatVersion, MAIN_BRANCH, ManifestFile, ManifestListWriter, ManifestStatus, Operation, Snapshot, Summary,
    TableMetadata, UNASSIGNED_SEQUENCE_NUMBER,
};
use iceberg::{TableRequirement, TableUpdate};
use timelake::{REBASED_MANIFEST_LIST, Table, TableName};
use timelake_format::layout::manifest_list_uri;
use timelake_format::times::after;
use tokio::sync::oneshot;

use crate::catalog::Catalog;
use crate::commit::{self, Commit, Failed, Nothing, Trace, may_be_there};
use crate::error::{Error, Result};
use crate::guard::{self, NewFiles};

/// Commits that go into one version at most. Each adds a snapshot to the table's metadata.
const MAX_TOGETHER: usize = 64;

/// A commit that adds rows to a Timelake table, and does nothing else ([`is_one`]).
#[derive(Debug)]
struct Append {
    commit: Arc<Commit>,
    files: Arc<NewFiles>,
}

/// An append that waits for others to the same table.
#[derive(Debug)]
struct Waiting {
    append: Append,
    /// The table as it was found for this commit.
    table: Table,
    answer: oneshot::Sender<Result<Table, Failed>>,
}

/// The appends that wait, by table. As long as a table is in here, a task commits to it.
#[derive(Debug, Default)]
pub(crate) struct Queue(Mutex<HashMap<TableName, Vec<Waiting>>>);

/// The task that commits what waits for a table.
struct Turn<'a> {
    queue: &'a Queue,
    name: &'a TableName,
    /// Whether nothing waited any more. If the task ends before that, whoever waits has to be told.
    is_over: bool,
}

/// What a try to commit appends came to.
#[derive(Debug, Default)]
struct Try {
    /// Why an append isn't part of it.
    refused: HashMap<usize, Error>,
    /// The manifest lists that it wrote.
    written: Vec<String>,
}

/// Whether all that `commit` does is to add rows to a Timelake table. Then it doesn't matter what came before it. Whether
/// its manifests have only its own files is for [`is_new`].
pub(crate) fn is_one(table: &Table, commit: &Commit) -> bool {
    let metadata = table.metadata();
    // Version 1 has no sequence numbers, and in 3 a snapshot says which row ids it has.
    if !guard::is_timelake(metadata.properties()) || metadata.format_version() != FormatVersion::V2 {
        return false;
    }
    let Some(on) = commit.snapshots().next().map(Snapshot::parent_snapshot_id) else { return false };
    let is_known = |s: &Snapshot| s.schema_id().is_some_and(|id| metadata.schema_by_id(id).is_some());
    let (mut last, mut main) = (on, None);
    for update in &commit.updates {
        match update {
            TableUpdate::AddSnapshot { snapshot }
                if snapshot.summary().operation == Operation::Append
                    && snapshot.parent_snapshot_id() == last
                    && is_known(snapshot) =>
            {
                last = Some(snapshot.snapshot_id());
            }
            TableUpdate::SetSnapshotRef { ref_name, reference }
                if ref_name == MAIN_BRANCH && reference.is_branch() && Some(reference.snapshot_id) == last =>
            {
                main = last;
            }
            _ => return false,
        }
    }
    // It has to say both what it is for, since another table could have had the name before, and what `main` was at. Without
    // that, a snapshot that has no parent could be meant to replace all rows.
    let says_enough = commit.asserted_uuid().is_some() && commit.asserts_main();
    let is_met = |r: &TableRequirement| match r {
        TableRequirement::UuidMatch { .. } => true,
        TableRequirement::RefSnapshotIdMatch { r#ref, snapshot_id } => r#ref == MAIN_BRANCH && *snapshot_id == on,
        // DuckDB says it with every commit to a table that has rows, also with one that replaces rows and found none.
        // So only the client itself can say that it doesn't matter what came before.
        TableRequirement::CurrentSchemaIdMatch { .. } => commit.rebase == Some(true) && r.check(Some(metadata)).is_ok(),
        _ => false,
    };
    main == last && says_enough && commit.requirements.iter().all(is_met)
}

/// Whether all `files` are new. A manifest that also has files of older snapshots, as after merging some, has them twice
/// on top of newer ones. And an entry with a sequence number of its own keeps that.
pub(crate) fn is_new(files: &NewFiles) -> bool {
    files.entries.iter().all(|e| {
        e.status() == ManifestStatus::Added && e.sequence_number().is_none_or(|n| n == UNASSIGNED_SEQUENCE_NUMBER)
    })
}

/// Whether `found`, a snapshot of the table, is `snapshot` of a client's commit, put on top of a newer one or not.
pub(crate) fn is_same(found: &Snapshot, snapshot: &Snapshot) -> bool {
    let list = snapshot.manifest_list();
    found.manifest_list() == list
        || found.summary().additional_properties.get(REBASED_MANIFEST_LIST).is_some_and(|clients| clients == list)
}

impl Queue {
    fn lock(&self) -> MutexGuard<'_, HashMap<TableName, Vec<Waiting>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds an append. Returns whether nobody commits to the table now, and the caller has to.
    fn push(&self, name: &TableName, waiting: Waiting) -> bool {
        let mut tables = self.lock();
        let is_first = !tables.contains_key(name);
        tables.entry(name.clone()).or_default().push(waiting);
        is_first
    }

    /// The appends that can be committed together next, all to the same table and not to one that had the name before.
    /// Without any, the table is left to whoever comes next.
    fn next(&self, name: &TableName) -> Vec<Waiting> {
        let mut tables = self.lock();
        let Some(all) = tables.get_mut(name) else { return vec![] };
        let Some(uuid) = all.first().map(|waiting| waiting.table.metadata().uuid()) else {
            tables.remove(name);
            return vec![];
        };
        let mut together = vec![];
        for waiting in mem::take(all) {
            let fits = waiting.table.metadata().uuid() == uuid && together.len() < MAX_TOGETHER;
            if fits { together.push(waiting) } else { all.push(waiting) }
        }
        together
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if !self.is_over {
            self.queue.lock().remove(self.name);
        }
    }
}

impl Catalog {
    /// Commits an append to `table` when it is its turn, on top of whatever is there by then.
    pub(crate) async fn append(
        &self,
        table: Table,
        commit: Arc<Commit>,
        files: Arc<NewFiles>,
    ) -> Result<Table, Failed> {
        let name = table.name().clone();
        let (answer, answered) = oneshot::channel();
        if self.queue().push(&name, Waiting { append: Append { commit, files }, table, answer }) {
            let (catalog, name) = (self.clone(), name.clone());
            tokio::spawn(async move {
                let mut turn = Turn { queue: catalog.queue(), name: &name, is_over: false };
                loop {
                    let together = turn.queue.next(turn.name);
                    turn.is_over = together.is_empty();
                    if turn.is_over {
                        break;
                    }
                    let table = commit_all(together).await;
                    if let Some(table) = table {
                        // The next try starts from the newest version in any case.
                        let _ = table.let_others_commit().await;
                    }
                }
            });
        }
        let broke_off = |_| Err(Error::CommitStateUnknown(format!("{name}: the commit broke off")).into());
        answered.await.unwrap_or_else(broke_off)
    }
}

/// Commits appends to one table as its next version, and answers them. Returns that version, or another one if they
/// aren't in it.
async fn commit_all(together: Vec<Waiting>) -> Option<Table> {
    let mut table = together.first()?.table.clone();
    // The newest version that this process knows, which is mostly that of the commit just before this one.
    if let Ok(newest) = table.lake().table_within(table.name().clone(), Duration::MAX).await
        && newest.metadata().uuid() == table.metadata().uuid()
    {
        table = newest;
    }
    let (appends, answers): (Vec<_>, Vec<_>) = together.into_iter().map(|w| (w.append, w.answer)).unzip();
    let (appends, last) = (Arc::new(appends), Arc::new(Mutex::new(Try::default())));
    let committed = table
        .commit_metadata(|base| {
            let (appends, last) = (appends.clone(), last.clone());
            Box::pin(async move {
                // Another writer came first, so nothing refers to the lists of the try before.
                let before = mem::take(&mut *lock(&last));
                discard(base, before).await;
                next(base, &appends, &last).await
            })
        })
        .await;
    let mut last = mem::take(&mut *lock(&last));
    let mut refused = mem::take(&mut last.refused);
    let outcome = committed.map(|(table, _)| table).map_err(|e| match Error::of_commit(e) {
        // It lost all its races, and another request of the client can still win one.
        Error::CommitFailed(why) => Error::Unavailable(why),
        e => e,
    });
    if outcome.as_ref().is_err_and(|e| !matches!(e, Error::CommitStateUnknown(_))) {
        discard(&table, last).await;
    }
    for (i, answer) in answers.into_iter().enumerate() {
        let told = match (&outcome, refused.remove(&i)) {
            (Ok(table), Some(why)) => Err(Failed::on(table, why)),
            (Ok(table), None) => Ok(table.clone()),
            (Err(e), _) => Err(e.clone().into()),
        };
        // A client that has hung up doesn't get it.
        let _ = answer.send(told);
    }
    Some(outcome.unwrap_or(table))
}

fn lock(last: &Mutex<Try>) -> MutexGuard<'_, Try> {
    last.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Deletes the manifest lists of a try that isn't in the table. What stays is in nobody's way.
async fn discard(table: &Table, last: Try) {
    if !last.written.is_empty() {
        let _ = table.lake().storage().delete_many(last.written).await;
    }
}

/// The metadata of `base` with all `appends` that fit, one on top of the other. Writes their manifest lists.
async fn next(base: &Table, appends: &[Append], last: &Mutex<Try>) -> timelake::Result<ControlFlow<(), TableMetadata>> {
    if let [only] = appends
        && only.commit.check(base.name(), base.metadata()).is_ok()
        && only.files.wrong.is_none()
    {
        // Nobody came before it, and its own list has all that the table has.
        return Ok(match commit::next(base, &only.commit, &only.files).await? {
            ControlFlow::Continue(next) => ControlFlow::Continue(next),
            ControlFlow::Break(why) => {
                if let Nothing::Refused(why) = why {
                    lock(last).refused.insert(0, why);
                }
                ControlFlow::Break(())
            }
        });
    }
    let now = after(base.metadata().last_updated_ms(), now_ms());
    let mut top = Top {
        id: base.metadata().current_snapshot_id(),
        sequence_number: base.metadata().last_sequence_number(),
        summary: base.metadata().current_snapshot().map(|s| s.summary().additional_properties.clone()),
        manifests: base.manifests().await?.to_vec(),
    };
    let mut builder = base.metadata_builder();
    let (mut added, mut lists): (HashMap<i64, &Snapshot>, Vec<List>) = (HashMap::new(), vec![]);
    for (i, append) in appends.iter().enumerate() {
        // A client that has got no answer can ask again while its first request waits here.
        let is_there = |s: &Snapshot| added.get(&s.snapshot_id()).is_some_and(|found| is_same(found, s));
        if append.commit.snapshots().all(is_there) {
            continue;
        }
        let checked = match append.commit.trace(base).await? {
            Trace::There => continue,
            Trace::Never => append.commit.check_columns(base).and_then(|()| guard::check_request(base, &append.commit)),
            Trace::Attempted | Trace::Expired => Err(may_be_there(base.name())),
        };
        let put = checked.and_then(|()| {
            let (mut then, mut own) = (top.clone(), vec![]);
            let updates = append.on_top_of(&mut then, &mut own, base, now);
            let changed = commit::apply(&updates, base.name(), builder.clone())?;
            Ok((then, own, changed))
        });
        match put {
            Ok((then, own, changed)) => {
                (top, builder) = (then, changed);
                lists.extend(own);
                added.extend(append.commit.snapshots().map(|s| (s.snapshot_id(), s)));
            }
            Err(why) => {
                lock(last).refused.insert(i, why);
            }
        }
    }
    if added.is_empty() {
        return Ok(ControlFlow::Break(()));
    }
    lock(last).written = lists.iter().map(|list| list.uri.clone()).collect();
    futures::future::try_join_all(lists.into_iter().map(|list| list.write(base))).await?;
    Ok(ControlFlow::Continue(builder.build()?.metadata))
}

/// The time of this machine's clock.
pub(crate) fn now_ms() -> i64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

/// What the next snapshot goes on top of.
#[derive(Clone)]
struct Top {
    id: Option<i64>,
    sequence_number: i64,
    summary: Option<HashMap<String, String>>,
    manifests: Vec<ManifestFile>,
}

/// The manifest list of a snapshot.
struct List {
    uri: String,
    snapshot: Snapshot,
    manifests: Vec<ManifestFile>,
}

impl Append {
    /// The commit's changes with its snapshots on top of `top`, which is the last of them afterwards. Their manifest
    /// lists are to be written.
    fn on_top_of(&self, top: &mut Top, lists: &mut Vec<List>, base: &Table, now: i64) -> Vec<TableUpdate> {
        let mut manifests = self.files.manifests.iter();
        let updates = self.commit.updates.iter().map(|update| match update {
            TableUpdate::AddSnapshot { snapshot } => {
                let own = manifests.next().map_or_default(Vec::as_slice);
                let list = List::new(snapshot, own, top, base, now);
                *top = Top {
                    id: Some(snapshot.snapshot_id()),
                    sequence_number: list.snapshot.sequence_number(),
                    summary: Some(list.snapshot.summary().additional_properties.clone()),
                    manifests: list.manifests.clone(),
                };
                let snapshot = list.snapshot.clone();
                lists.push(list);
                TableUpdate::AddSnapshot { snapshot }
            }
            other => other.clone(),
        });
        updates.collect()
    }
}

impl List {
    /// The list of a client's `snapshot`, which wrote the manifests `own`, on top of `top`.
    fn new(snapshot: &Snapshot, own: &[ManifestFile], top: &Top, base: &Table, now: i64) -> Self {
        let sequence_number = top.sequence_number + 1;
        let own =
            own.iter().map(|m| ManifestFile { sequence_number, min_sequence_number: sequence_number, ..m.clone() });
        let manifests: Vec<_> = own.chain(top.manifests.iter().cloned()).collect();
        let uri = manifest_list_uri(base.location(), snapshot.snapshot_id(), uuid::Uuid::new_v4());
        let mut summary = totals(&snapshot.summary().additional_properties, top.summary.as_ref());
        // A client that asks again is told by it that this is its commit.
        summary.insert(REBASED_MANIFEST_LIST.into(), snapshot.manifest_list().into());
        let changed = Snapshot::builder()
            .with_snapshot_id(snapshot.snapshot_id())
            .with_parent_snapshot_id(top.id)
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(now)
            .with_manifest_list(uri.clone())
            .with_summary(Summary { operation: Operation::Append, additional_properties: summary })
            // The table's columns can have changed since the client saw them. Its files are read by the ids of theirs.
            .with_schema_id(base.metadata().current_schema_id())
            .build();
        Self { uri, snapshot: changed, manifests }
    }

    async fn write(self, table: &Table) -> timelake::Result<()> {
        let (id, parent, sequence_number) =
            (self.snapshot.snapshot_id(), self.snapshot.parent_snapshot_id(), self.snapshot.sequence_number());
        let output = table.lake().storage().output_file(&self.uri).writer().await?;
        let mut writer = ManifestListWriter::v2(output, id, parent, sequence_number);
        writer.add_manifests(self.manifests.into_iter())?;
        Ok(writer.close().await?)
    }
}

/// The summary of a snapshot with its totals (`total-records` and others) on top of `below`: what that one has, and what
/// this one adds. One that can't be told is left out.
fn totals(summary: &HashMap<String, String>, below: Option<&HashMap<String, String>>) -> HashMap<String, String> {
    let number = |of: &HashMap<String, String>, key: &str| of.get(key).and_then(|n| n.parse::<u64>().ok());
    let mut out = summary.clone();
    for (total, what) in summary.keys().filter_map(|key| Some((key, key.strip_prefix("total-")?))) {
        // Without a snapshot below, a table has nothing.
        let before = below.map_or(Some(0), |below| number(below, total));
        let added = number(summary, &format!("added-{what}")).unwrap_or(0);
        match before.and_then(|before| before.checked_add(added)) {
            Some(sum) => out.insert(total.clone(), sum.to_string()),
            None => out.remove(total),
        };
    }
    out
}
