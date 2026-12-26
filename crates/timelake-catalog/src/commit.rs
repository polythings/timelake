//! Commits: another engine's requirements and updates, made into the table's next version. The engine publishes it with
//! the same conditional write as its own commits (spec 2). Timelake writers that don't know about the catalog compete
//! for the same version numbers, so whoever creates `v<N+1>` first wins, and the other looks at the table again.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use iceberg::spec::{MAIN_BRANCH, Schema, Snapshot, TableMetadata, TableMetadataBuilder};
use iceberg::{TableRequirement, TableUpdate};
use timelake::{Lake, Table, TableName};
use uuid::Uuid;

use crate::catalog::Catalog;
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
enum Nothing {
    /// The table has the change already.
    ToDo,
    /// The commit is refused.
    Refused(Error),
}

/// A commit that failed.
struct Failed {
    error: Error,
    /// The version of the table that it failed on, if it came to that.
    on: Option<Box<Table>>,
}

impl Failed {
    fn on(table: &Table, error: Error) -> Self {
        Self { error, on: Some(Box::new(table.clone())) }
    }
}

impl From<Error> for Failed {
    fn from(error: Error) -> Self {
        Self { error, on: None }
    }
}

/// What a table's metadata says of the snapshots of a commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trace {
    /// They are in the table.
    There,
    /// They never were.
    Never,
    /// An earlier attempt of the same commit is, with other files.
    Attempted,
    /// The snapshots with their sequence numbers have expired. They may have been these.
    Expired,
}

impl Catalog {
    /// Commits to a table that is there. The client may ask again, without having got the first answer, or twice at once.
    async fn change(&self, name: &TableName, commit: Commit) -> Result<Table> {
        let commit = Arc::new(commit);
        match commit_to(self.lake(), name, &commit).await {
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
                    let error = commit.check(name, table.metadata()).err().unwrap_or(error);
                    (Some(table), error)
                }
                Err(gone @ timelake::Error::NotFound(_)) => (None, gone.into()),
                Err(e) => return unknown(&Error::from(e).to_string()),
            },
        };
        let uuid = commit.asserted_uuid();
        if let Some(table) = table.filter(|table| uuid.is_none_or(|uuid| uuid == table.metadata().uuid())) {
            let was_never = match commit.trace_in(table.metadata()) {
                Trace::There => return Ok(table),
                Trace::Never => true,
                Trace::Attempted => false,
                Trace::Expired => match commit.is_late_in(&table).await {
                    Ok(is_late) => is_late,
                    Err(e) => return unknown(&Error::from(e).to_string()),
                },
            };
            if !was_never {
                return unknown(&format!("it may be in the table, whose snapshots no longer say. {LOOK}"));
            }
            if uuid.is_some() {
                return Err(error);
            }
        }
        check_dropped(self.lake(), name, commit).await?;
        Err(error)
    }
}

/// An error if the files of `commit` may be needed by a table that was dropped under the name without its files.
async fn check_dropped(lake: &Lake, name: &TableName, commit: &Commit) -> Result<()> {
    let kept = lake.kept_tables(name).await.map_err(|e| Error::CommitStateUnknown(Error::from(e).to_string()))?;
    let uuid = commit.asserted_uuid();
    let mut its = kept.iter().filter(|metadata| uuid.is_none_or(|uuid| uuid == metadata.uuid()));
    if its.any(|metadata| commit.trace_in(metadata) != Trace::Never) {
        return Err(Error::CommitStateUnknown(format!(
            "{name}: the table was dropped since, and its files were kept, which may be those of this commit"
        )));
    }
    Ok(())
}

async fn commit_to(lake: &Lake, name: &TableName, commit: &Arc<Commit>) -> Result<Table, Failed> {
    let base = lake.table(name.clone()).await.map_err(Error::from)?;
    if commit.is_done(base.metadata()) {
        return Ok(base);
    }
    // It could be of a table before this one, whose files no other table may have.
    if commit.snapshots().next().is_some() && commit.asserted_uuid().is_none() {
        check_dropped(lake, name, commit).await?;
    }
    // Before its files are read, and again on the version that it is committed on.
    let checked = commit.check(name, base.metadata()).and_then(|()| guard::check_request(&base, commit));
    checked.map_err(|e| Failed::on(&base, e))?;
    let files = Arc::new(guard::new_files(&base, commit).await?);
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

/// What `commit` makes of the version `base`.
async fn next(
    base: &Table,
    commit: &Commit,
    files: &NewFiles,
) -> timelake::Result<ControlFlow<Nothing, TableMetadata>> {
    if commit.is_done(base.metadata()) {
        return Ok(ControlFlow::Break(Nothing::ToDo));
    }
    let checked = commit.check(base.name(), base.metadata()).and_then(|()| guard::check_request(base, commit));
    let next = match checked.and_then(|()| commit.apply(base.name(), base.metadata_builder())) {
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
        let is_there = |s: &Snapshot| {
            metadata.snapshot_by_id(s.snapshot_id()).is_some_and(|found| found.manifest_list() == s.manifest_list())
        };
        self.snapshots().next().is_some() && self.snapshots().all(is_there)
    }

    /// Whether a table that has `metadata` now ever had the snapshots that this adds.
    fn trace_in(&self, metadata: &TableMetadata) -> Trace {
        if self.is_done(metadata) {
            return Trace::There;
        }
        // With other files, it is of an earlier attempt of the same commit.
        if self.snapshots().any(|s| metadata.snapshot_by_id(s.snapshot_id()).is_some()) {
            return Trace::Attempted;
        }
        // A table gives each number to one snapshot only, and all snapshots of a commit come at once.
        let is_free = |number: i64| number > metadata.last_sequence_number();
        let is_taken = |number: i64| metadata.snapshots().any(|s| s.sequence_number() == number);
        let numbers = self.snapshots().map(Snapshot::sequence_number);
        if numbers.into_iter().any(|n| is_free(n) || is_taken(n)) { Trace::Never } else { Trace::Expired }
    }

    /// Whether the table had given this commit's sequence numbers away before the client wrote its files.
    async fn is_late_in(&self, table: &Table) -> timelake::Result<bool> {
        match self.snapshots().next() {
            Some(first) => table.gave_number_before(first).await,
            None => Ok(false),
        }
    }

    /// The `table-uuid` of the table that it is for, if it says so.
    fn asserted_uuid(&self) -> Option<Uuid> {
        self.requirements.iter().find_map(|r| match r {
            TableRequirement::UuidMatch { uuid } => Some(*uuid),
            _ => None,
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
        let asserted = self
            .requirements
            .iter()
            .any(|r| matches!(r, TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == MAIN_BRANCH));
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
        if asserted {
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

    /// The table's next metadata, or `None` if the commit changes nothing of what the builder has.
    pub(crate) fn apply(&self, name: &TableName, mut builder: TableMetadataBuilder) -> Result<Option<TableMetadata>> {
        let invalid = |e: iceberg::Error| Error::BadRequest(format!("{name}: {}", e.message()));
        for update in &self.updates {
            builder = update.clone().apply(builder).map_err(invalid)?;
        }
        let built = builder.build().map_err(invalid)?;
        Ok((!built.changes.is_empty()).then_some(built.metadata))
    }
}
