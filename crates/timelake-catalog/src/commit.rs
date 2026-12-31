//! Commits: another engine's requirements and updates, made into the table's next version. The engine publishes it with
//! the same conditional write as its own commits (spec 2). Timelake writers that don't know about the catalog compete
//! for the same version numbers, so whoever creates `v<N+1>` first wins, and the other looks at the table again.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use iceberg::spec::{MAIN_BRANCH, Operation, Schema, Snapshot, TableMetadata, TableMetadataBuilder};
use iceberg::{TableRequirement, TableUpdate};
use timelake::{Lake, Table, TableName};
use timelake_format::times::after;
use uuid::Uuid;

use crate::append;
use crate::catalog::{Catalog, RebasedAppends};
use crate::error::{Error, Result};
use crate::guard::{self, NewFiles};

/// What a client is told that has to find out by itself whether its rows are in the table.
const LOOK: &str = "Load the table again and look for the rows. Write them again if they aren't there";

/// A change to a table as the REST API describes one: what must hold, and what to do.
#[derive(Clone, Debug, Default)]
pub struct Commit {
    /// What the client saw, which must still be so.
    pub requirements: Vec<TableRequirement>,
    /// The changes to the table's metadata, in order.
    pub updates: Vec<TableUpdate>,
    /// Whether it can go on top of commits that came before it, if it only appends: what it adds would be the same with
    /// their rows in the table. `None` if the client doesn't say. See [`Catalog::with_rebased_appends`].
    pub rebase: Option<bool>,
}

impl Catalog {
    /// Commits a change to a table, and returns the table's new version.
    ///
    /// With the requirement that there is no table (`assert-create`), it creates the table, which the client staged before
    /// ([`stage_table`](Self::stage_table)).
    ///
    /// A client that repeats a commit whose answer it never got finds it done: snapshots that are in the table already
    /// aren't added again. [`Error::CommitFailed`] means that the change isn't in the table, and
    /// [`Error::CommitStateUnknown`] that it may be.
    pub async fn commit(&self, name: &TableName, commit: Commit) -> Result<Table> {
        let (catalog, table) = (self.clone(), name.clone());
        let committing = async move {
            let has_files = commit.snapshots().next().is_some();
            let committed = if commit.creates() {
                catalog.create_with(&table, commit).await
            } else {
                catalog.change(&table, commit).await
            };
            committed.map_err(|e| match e {
                // The client would delete the files. But if it has sent the commit before, that request can still be on
                // its way, more likely than ever now, and be committed later.
                Error::Unavailable(why) if has_files => Error::CommitStateUnknown(why),
                e => e,
            })
        };
        // In its own task: a client that hangs up doesn't stop a commit halfway.
        tokio::spawn(committing).await.unwrap_or_else(|e| Err(Error::CommitStateUnknown(format!("{name}: {e}"))))
    }
}

/// Why nothing was committed.
pub(crate) enum Nothing {
    /// The table has the change already.
    ToDo,
    /// The commit is refused.
    Refused(Error),
}

/// A commit that failed.
#[derive(Debug)]
pub(crate) struct Failed {
    error: Error,
    /// The version of the table that it failed on, if it came to that.
    on: Option<Box<Table>>,
}

impl Failed {
    pub(crate) fn on(table: &Table, error: Error) -> Self {
        Self { error, on: Some(Box::new(table.clone())) }
    }
}

impl From<Error> for Failed {
    fn from(error: Error) -> Self {
        Self { error, on: None }
    }
}

/// What a table says of the snapshots of a commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Trace {
    /// They are in the table.
    There,
    /// They never were.
    Never,
    /// An earlier attempt of the same commit is, with other files.
    Attempted,
    /// Snapshots have expired that may have been these.
    Expired,
}

impl Catalog {
    /// Commits to a table that is there. The client may ask again, without having got the first answer, or twice at once.
    async fn change(&self, name: &TableName, commit: Commit) -> Result<Table> {
        let commit = Arc::new(commit);
        match self.commit_to(name, &commit).await {
            Err(failed) if commit.snapshots().next().is_some() => self.committed_before(name, &commit, failed).await,
            done => done.map_err(|failed| failed.error),
        }
    }

    /// The answer to a commit with snapshots that has failed: an error that says so, if the table never had them. The
    /// client deletes the files that it wrote then. So whatever the error is, this looks for the snapshots first, in the
    /// table, and in those that were dropped under the name without their files.
    async fn committed_before(&self, name: &TableName, commit: &Commit, failed: Failed) -> Result<Table> {
        let Failed { error, on } = failed;
        if matches!(error, Error::CommitStateUnknown(_)) {
            return Err(error);
        }
        let unknown = |why: &str| Err(Error::CommitStateUnknown(format!("{name}: {why}")));
        let (table, error) = match on {
            Some(table) => (Some(*table), error),
            // It failed before it came to a version. The table may be gone or another one by now, and that may be why: a
            // drop deletes the client's files, too.
            None => match self.lake().table(name.clone()).await {
                Ok(table) => {
                    let error = self.check(&table, commit).err().unwrap_or(error);
                    (Some(table), error)
                }
                Err(gone @ timelake::Error::NotFound(_)) => (None, gone.into()),
                Err(e) => return unknown(&Error::from(e).to_string()),
            },
        };
        let uuid = commit.asserted_uuid();
        if let Some(table) = table.filter(|table| uuid.is_none_or(|uuid| uuid == table.metadata().uuid())) {
            match commit.trace(&table).await {
                Ok(Trace::There) => return Ok(table),
                Ok(Trace::Never) => {}
                Ok(Trace::Attempted | Trace::Expired) => return Err(may_be_there(name)),
                Err(e) => return unknown(&Error::from(e).to_string()),
            }
            if uuid.is_some() {
                return Err(error);
            }
        }
        check_dropped(self.lake(), name, commit).await?;
        Err(error)
    }

    async fn commit_to(&self, name: &TableName, commit: &Arc<Commit>) -> Result<Table, Failed> {
        let base = self.lake().table(name.clone()).await.map_err(Error::from)?;
        if commit.is_done(base.metadata()) {
            return Ok(base);
        }
        // It could be of a table before this one, whose files no other table may have.
        if commit.snapshots().next().is_some() && commit.asserted_uuid().is_none() {
            check_dropped(self.lake(), name, commit).await?;
        }
        // Before its files are read, and again on the version that it is committed on.
        let checked = self.check(&base, commit).and_then(|()| guard::check_request(&base, commit));
        checked.map_err(|e| Failed::on(&base, e))?;
        let files = Arc::new(guard::new_files(&base, commit).await?);
        if self.goes_on_top(&base, commit) && append::is_new(&files) {
            return self.append(base, commit.clone(), files).await;
        }
        let committed = base.commit_metadata(|base| {
            let (commit, files) = (commit.clone(), files.clone());
            Box::pin(async move { next(base, &commit, &files).await })
        });
        match committed.await {
            Ok((table, None | Some(Nothing::ToDo))) => Ok(table),
            Ok((table, Some(Nothing::Refused(e)))) => Err(Failed::on(&table, e)),
            Err(e) => Err(Error::of_commit(e).into()),
        }
    }

    /// Whether `commit` is put on top of what came before it in `table`, unless its manifests have older files, too.
    fn goes_on_top(&self, table: &Table, commit: &Commit) -> bool {
        let may = match self.rebased_appends() {
            RebasedAppends::None => false,
            RebasedAppends::Asked => commit.rebase == Some(true),
            RebasedAppends::All => commit.rebase != Some(false),
        };
        may && append::is_one(table, commit)
    }

    /// Errors unless the table is as the client saw it, as far as that matters for its commit.
    fn check(&self, table: &Table, commit: &Commit) -> Result<()> {
        if self.goes_on_top(table, commit) {
            return commit.check_uuid(table.name(), table.metadata());
        }
        commit.check(table.name(), table.metadata())
    }
}

/// The answer if the table can't tell any more whether it had a commit.
pub(crate) fn may_be_there(name: &TableName) -> Error {
    Error::CommitStateUnknown(format!("{name}: it may be in the table, whose snapshots no longer say. {LOOK}"))
}

/// An error if the files of `commit` may be needed by a table that was dropped under the name without its files.
async fn check_dropped(lake: &Lake, name: &TableName, commit: &Commit) -> Result<()> {
    let kept = lake.kept_tables(name).await.map_err(|e| Error::CommitStateUnknown(Error::from(e).to_string()))?;
    let uuid = commit.asserted_uuid();
    let mut its = kept.iter().filter(|metadata| uuid.is_none_or(|uuid| uuid == metadata.uuid()));
    if its.any(|metadata| commit.trace_in(metadata, 0) != Trace::Never) {
        return Err(Error::CommitStateUnknown(format!(
            "{name}: the table was dropped since, and its files were kept, which may be those of this commit"
        )));
    }
    Ok(())
}

/// What `commit` makes of the version `base`.
pub(crate) async fn next(
    base: &Table,
    commit: &Commit,
    files: &NewFiles,
) -> timelake::Result<ControlFlow<Nothing, TableMetadata>> {
    if commit.is_done(base.metadata()) {
        return Ok(ControlFlow::Break(Nothing::ToDo));
    }
    let checked = commit.check(base.name(), base.metadata()).and_then(|()| guard::check_request(base, commit));
    let next = match checked.and_then(|()| commit.apply(base.name(), base.metadata(), base.metadata_builder())) {
        Ok(Some(next)) => next,
        Ok(None) => return Ok(ControlFlow::Break(Nothing::ToDo)),
        Err(e) => return Ok(ControlFlow::Break(Nothing::Refused(e))),
    };
    Ok(match guard::check(base, &next, files).await? {
        Ok(()) => ControlFlow::Continue(next),
        Err(why) => ControlFlow::Break(Nothing::Refused(Error::BadRequest(format!("{}: {why}", base.name())))),
    })
}

impl Commit {
    /// The snapshots it adds.
    pub(crate) fn snapshots(&self) -> impl Iterator<Item = &Snapshot> {
        self.updates.iter().filter_map(|u| match u {
            TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
            _ => None,
        })
    }

    /// The schemas it adds.
    pub(crate) fn schemas(&self) -> impl Iterator<Item = &Schema> {
        self.updates.iter().filter_map(|u| match u {
            TableUpdate::AddSchema { schema, .. } => Some(schema),
            _ => None,
        })
    }

    /// The ids of the snapshots it removes.
    pub(crate) fn removed(&self) -> impl Iterator<Item = i64> {
        self.updates
            .iter()
            .flat_map(|u| match u {
                TableUpdate::RemoveSnapshots { snapshot_ids } => snapshot_ids.as_slice(),
                _ => &[],
            })
            .copied()
    }

    /// Whether the table has every snapshot that it adds, with the same files.
    pub(crate) fn is_done(&self, metadata: &TableMetadata) -> bool {
        let is_there =
            |s: &Snapshot| metadata.snapshot_by_id(s.snapshot_id()).is_some_and(|found| append::is_same(found, s));
        self.snapshots().next().is_some() && self.snapshots().all(is_there)
    }

    /// Whether `table` ever had the snapshots that this adds.
    pub(crate) async fn trace(&self, table: &Table) -> timelake::Result<Trace> {
        match (self.trace_in(table.metadata(), 0), self.snapshots().next()) {
            (Trace::Expired, Some(first)) => {
                let before = table.last_number_before(first).await?;
                Ok(self.trace_in(table.metadata(), before.unwrap_or(0)))
            }
            (trace, _) => Ok(trace),
        }
    }

    /// Whether a table that has `metadata` now ever had the snapshots that this adds. It had given its sequence numbers up
    /// to `before` when these snapshots weren't written yet.
    fn trace_in(&self, metadata: &TableMetadata, before: i64) -> Trace {
        if self.is_done(metadata) {
            return Trace::There;
        }
        // With other files, it is of an earlier attempt of the same commit.
        if self.snapshots().any(|s| metadata.snapshot_by_id(s.snapshot_id()).is_some()) {
            return Trace::Attempted;
        }
        // A table gives each number to one snapshot only, and all snapshots of a commit come at once. An append can have
        // got a higher number than its own, since a catalog can put it on top of others (append.rs).
        let own = self.snapshots().map(Snapshot::sequence_number).max().unwrap_or(0);
        let given = metadata.last_sequence_number();
        let highest = if self.only_appends() { given } else { given.min(own) };
        let taken: HashSet<i64> = metadata.snapshots().map(|s| s.sequence_number()).collect();
        let is_others = |number: i64| taken.contains(&number);
        if (own.max(before + 1)..=highest).all(is_others) { Trace::Never } else { Trace::Expired }
    }

    fn only_appends(&self) -> bool {
        self.snapshots().all(|s| s.summary().operation == Operation::Append)
    }

    /// The `table-uuid` of the table that it is for, if it says so.
    pub(crate) fn asserted_uuid(&self) -> Option<Uuid> {
        self.requirements.iter().find_map(|r| match r {
            TableRequirement::UuidMatch { uuid } => Some(*uuid),
            _ => None,
        })
    }

    /// Whether it says which snapshot `main` was at when its client looked.
    pub(crate) fn asserts_main(&self) -> bool {
        let is_main = |r: &TableRequirement| matches!(r, TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == MAIN_BRANCH);
        self.requirements.iter().any(is_main)
    }

    /// Errors if it is for another table than the one that has `metadata`.
    fn check_uuid(&self, name: &TableName, metadata: &TableMetadata) -> Result<()> {
        let is_other = self.asserted_uuid().is_some_and(|uuid| uuid != metadata.uuid());
        if is_other { Err(Error::CommitFailed(format!("{name}: it is another table now"))) } else { Ok(()) }
    }

    /// Errors if it says which columns its client saw, and `table` has others by now.
    pub(crate) fn check_columns(&self, table: &Table) -> Result<()> {
        let of_columns = |r: &&TableRequirement| matches!(r, TableRequirement::CurrentSchemaIdMatch { .. });
        self.requirements.iter().filter(of_columns).try_for_each(|r| {
            r.check(Some(table.metadata()))
                .map_err(|e| Error::CommitFailed(format!("{}: {}", table.name(), e.message())))
        })
    }

    /// Errors unless the table is as the client saw it.
    pub(crate) fn check(&self, name: &TableName, metadata: &TableMetadata) -> Result<()> {
        for requirement in &self.requirements {
            requirement.check(Some(metadata)).map_err(|e| Error::CommitFailed(format!("{name}: {}", e.message())))?;
        }
        for snapshot in self.snapshots() {
            // Another commit came between, one that didn't move the branch that this client looked at.
            if snapshot.sequence_number() <= metadata.last_sequence_number() {
                return Err(Error::CommitFailed(format!(
                    "{name}: snapshot {} has sequence number {}, and the table is at {} already",
                    snapshot.snapshot_id(),
                    snapshot.sequence_number(),
                    metadata.last_sequence_number()
                )));
            }
        }
        self.check_main(name, metadata)
    }

    /// Errors if the commit would drop what another writer committed: moving `main` takes either
    /// `assert-ref-snapshot-id`, checked before, or new snapshots on top of the current one. That goes for each time it
    /// moves it. Nor can it remove the snapshot that `main` stays at.
    fn check_main(&self, name: &TableName, metadata: &TableMetadata) -> Result<()> {
        let moves = self.updates.iter().filter_map(|u| match u {
            TableUpdate::SetSnapshotRef { ref_name, reference } if ref_name == MAIN_BRANCH => {
                Some(reference.snapshot_id)
            }
            _ => None,
        });
        let targets: Vec<i64> = moves.collect();
        let current = metadata.current_snapshot_id();
        if targets.is_empty() && self.removed().any(|id| Some(id) == current) {
            return Err(Error::BadRequest(format!("{name}: the commit removes the current snapshot")));
        }
        if self.asserts_main() {
            return Ok(());
        }
        let parents: HashMap<i64, Option<i64>> =
            self.snapshots().map(|s| (s.snapshot_id(), s.parent_snapshot_id())).collect();
        for target in targets {
            if !parents.contains_key(&target) && current != Some(target) {
                return Err(Error::BadRequest(format!(
                    "{name}: a commit that moves {MAIN_BRANCH} to another snapshot must say which one it replaces \
                     (assert-ref-snapshot-id)"
                )));
            }
            // A transaction with several inserts has a snapshot of each, one on top of the other. Where parents go round
            // in a circle, this ends in it.
            let mut from = Some(target);
            for _ in 0..parents.len() {
                match from.and_then(|id| parents.get(&id)) {
                    Some(parent) => from = *parent,
                    None => break,
                }
            }
            if from != current {
                // It knows the table's last sequence number, and still begins the history anew: it means to.
                if from.is_none() {
                    return Err(Error::BadRequest(format!(
                        "{name}: a commit that replaces all rows must say which snapshot it replaces \
                         (assert-ref-snapshot-id)"
                    )));
                }
                let why = "the table has a newer snapshot than the commit's parent";
                return Err(Error::CommitFailed(format!("{name}: {why}")));
            }
        }
        Ok(())
    }

    /// The metadata after `before`, which `builder` begins with, or `None` if the commit changes nothing.
    pub(crate) fn apply(
        &self,
        name: &TableName,
        before: &TableMetadata,
        builder: TableMetadataBuilder,
    ) -> Result<Option<TableMetadata>> {
        let invalid = |e: iceberg::Error| Error::BadRequest(format!("{name}: {}", e.message()));
        let updates = self.updates_after(before.last_updated_ms())?;
        let built = apply(&updates, name, builder)?.build().map_err(invalid)?;
        Ok((!Table::callers_changes(&built.changes).is_empty()).then_some(built.metadata))
    }

    /// Its updates for a table whose last change was at `last_ms`. A snapshot that isn't later gets the time of now, which
    /// is also what it gets on top of others: the clock of its client is behind, or that of whoever changed the table last
    /// is ahead. Iceberg's readers refuse a table whose times go back by more than a minute, and the client's rows would
    /// be lost if the commit was refused.
    fn updates_after(&self, mut last_ms: i64) -> Result<Vec<TableUpdate>> {
        let internal = |e: serde_json::Error| Error::Internal(e.to_string());
        let mut updates = self.updates.clone();
        for update in &mut updates {
            let TableUpdate::AddSnapshot { snapshot } = update else { continue };
            if snapshot.timestamp_ms() <= last_ms {
                last_ms = after(last_ms, append::now_ms());
                let mut json = serde_json::to_value(&*update).map_err(internal)?;
                json["snapshot"]["timestamp-ms"] = last_ms.into();
                *update = serde_json::from_value(json).map_err(internal)?;
            } else {
                last_ms = snapshot.timestamp_ms();
            }
        }
        Ok(updates)
    }
}

/// Makes `updates`, in order, in the table's next metadata.
pub(crate) fn apply(
    updates: &[TableUpdate],
    name: &TableName,
    builder: TableMetadataBuilder,
) -> Result<TableMetadataBuilder> {
    let made = updates.iter().try_fold(builder, |builder, update| update.clone().apply(builder));
    made.map_err(|e| Error::BadRequest(format!("{name}: {}", e.message())))
}
