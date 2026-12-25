//! Commits: another engine's requirements and updates, made into the table's next version. The engine publishes it with
//! the same conditional write as its own commits (spec 2). Timelake writers that don't know about the catalog compete
//! for the same version numbers, so whoever creates `v<N+1>` first wins, and the other looks at the table again.

use std::ops::ControlFlow;
use std::sync::Arc;

use iceberg::spec::{MAIN_BRANCH, Schema, Snapshot, TableMetadata};
use iceberg::{TableRequirement, TableUpdate};
use timelake::{Lake, Table, TableName};

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::guard::{self, NewFiles};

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
    /// A client that repeats a commit whose answer it never got finds it done: snapshots that are in the table already
    /// aren't added again. [`Error::CommitFailed`] means that the change isn't in the table, and
    /// [`Error::CommitStateUnknown`] that it may be.
    pub async fn commit(&self, name: &TableName, commit: Commit) -> Result<Table> {
        let (lake, table) = (self.lake().clone(), name.clone());
        // In its own task: a client that hangs up doesn't stop a commit halfway.
        tokio::spawn(async move { commit_to(&lake, &table, commit).await })
            .await
            .unwrap_or_else(|e| Err(Error::CommitStateUnknown(format!("{name}: {e}"))))
    }
}

/// Why nothing was committed.
enum Nothing {
    /// The table has the change already.
    ToDo,
    /// The commit is refused.
    Refused(Error),
}

async fn commit_to(lake: &Lake, name: &TableName, commit: Commit) -> Result<Table> {
    let base = lake.table(name.clone()).await?;
    if commit.is_done(base.metadata()) {
        return Ok(base);
    }
    // Before its files are read, and again on the version that it is committed on.
    commit.check(name, base.metadata())?;
    guard::check_request(&base, &commit)?;
    let files = guard::new_files(&base, &commit).await?;
    let change = Arc::new((commit, files));
    let committed = base.commit_metadata(|base| {
        let change = change.clone();
        Box::pin(async move { next(base, &change.0, &change.1).await })
    });
    match committed.await {
        Ok((table, None | Some(Nothing::ToDo))) => Ok(table),
        Ok((_, Some(Nothing::Refused(e)))) => Err(e),
        Err(e) => Err(Error::of_commit(e)),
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
    let next = match checked.and_then(|()| commit.apply(base)) {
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
    fn is_done(&self, metadata: &TableMetadata) -> bool {
        let is_there = |s: &Snapshot| {
            metadata.snapshot_by_id(s.snapshot_id()).is_some_and(|found| found.manifest_list() == s.manifest_list())
        };
        self.snapshots().next().is_some() && self.snapshots().all(is_there)
    }

    /// Errors unless the table is as the client saw it.
    fn check(&self, name: &TableName, metadata: &TableMetadata) -> Result<()> {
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
    /// `assert-ref-snapshot-id`, checked before, or a new snapshot on top of the current one. That goes for each time it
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
        for target in targets {
            match self.snapshots().find(|s| s.snapshot_id() == target) {
                Some(new) if new.parent_snapshot_id() == current => {}
                Some(_) => {
                    let why = "the table has a newer snapshot than the commit's parent";
                    return Err(Error::CommitFailed(format!("{name}: {why}")));
                }
                None if current == Some(target) => {}
                None => {
                    return Err(Error::BadRequest(format!(
                        "{name}: a commit that moves {MAIN_BRANCH} to another snapshot must say which one it replaces \
                         (assert-ref-snapshot-id)"
                    )));
                }
            }
        }
        Ok(())
    }

    /// The table's next metadata, or `None` if the commit changes nothing.
    fn apply(&self, base: &Table) -> Result<Option<TableMetadata>> {
        let invalid = |e: iceberg::Error| Error::BadRequest(format!("{}: {}", base.name(), e.message()));
        let mut builder = base.metadata_builder();
        for update in &self.updates {
            builder = update.clone().apply(builder).map_err(invalid)?;
        }
        let built = builder.build().map_err(invalid)?;
        Ok((!built.changes.is_empty()).then_some(built.metadata))
    }
}
