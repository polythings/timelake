//! [`Catalog`]: the operations of the REST API on the tables of a [`Lake`].

use std::sync::Arc;
use std::time::Duration;

use timelake::{Lake, Table, TableName};

use crate::append::Queue;
use crate::error::{Error, Result};
use crate::namespace::can_have_tables;

/// Which appends to Timelake tables go on top of commits that came before them ([`Catalog::with_rebased_appends`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "service", derive(clap::ValueEnum))]
pub enum RebasedAppends {
    /// None. An append that another commit came before is refused, as any other commit.
    None,
    /// Those of clients that say that they can ([`Commit::rebase`](crate::Commit::rebase)).
    #[default]
    Asked,
    /// All but those of clients that say that they can't.
    All,
}

/// An Iceberg catalog over a warehouse in object storage.
///
/// It keeps nothing of its own but copies in memory, so any number of them can serve one warehouse, next to Timelake
/// writers that don't know about them: a table's current version is the newest
/// `v<N>.metadata.json` in its directory.
#[derive(Clone, Debug)]
pub struct Catalog {
    lake: Lake,
    max_age: Duration,
    rebased_appends: RebasedAppends,
    queue: Arc<Queue>,
}

impl Catalog {
    /// The catalog of `lake`'s tables. It looks for a newer version each time that a table is loaded.
    pub fn new(lake: Lake) -> Self {
        Self { lake, max_age: Duration::ZERO, rebased_appends: RebasedAppends::default(), queue: Arc::default() }
    }

    /// Loads tables without a look at the storage if there was one less than `max_age` ago. What others commit or drop
    /// is seen that much later. Commits always start from the newest version.
    #[must_use]
    pub fn with_max_age(self, max_age: Duration) -> Self {
        Self { max_age, ..self }
    }

    /// Which appends to Timelake tables are committed also if the table has got newer snapshots than the one that the
    /// client asserts (`assert-ref-snapshot-id`): the catalog puts them on top of those, and commits those that wait for
    /// the same table together.
    ///
    /// It isn't what the requirement says, and nothing in a commit tells whether that matters: an engine that replaces
    /// rows, and finds none to replace, sends an append, too. After a 409 it looks again. All catalogs that serve a
    /// warehouse should do the same: a client that one of them refuses may delete files that another one, which got the
    /// same request, still commits.
    #[must_use]
    pub fn with_rebased_appends(self, rebased_appends: RebasedAppends) -> Self {
        Self { rebased_appends, ..self }
    }

    pub(crate) fn rebased_appends(&self) -> RebasedAppends {
        self.rebased_appends
    }

    pub(crate) fn queue(&self) -> &Queue {
        &self.queue
    }

    /// The warehouse it serves.
    pub fn lake(&self) -> &Lake {
        &self.lake
    }

    /// The tables of a namespace, sorted.
    pub async fn tables(&self, namespace: &str) -> Result<Vec<TableName>> {
        if !can_have_tables(namespace) {
            return Err(Error::NoSuchNamespace(namespace.to_string()));
        }
        let tables = self.lake.tables(namespace).await?;
        if tables.is_empty() {
            self.namespace(namespace).await?;
        }
        Ok(tables)
    }

    /// The newest version of a table, or one that was the newest less than [`max_age`](Self::with_max_age) ago.
    pub async fn table(&self, name: &TableName) -> Result<Table> {
        Ok(self.lake.table_within(name.clone(), self.max_age).await?)
    }

    /// Drops a table, as a commit of the engine ([`Lake::drop_table`]).
    ///
    /// Without `purge`, its files stay in its directory, and only they do: the name is free for another table. With
    /// `purge`, everything in the directory is deleted, also what was left there by tables that had the name before. So
    /// a table that was dropped without it can still be purged. [`Error::NoSuchTable`] if there is nothing to drop.
    pub async fn drop_table(&self, name: &TableName, purge: bool) -> Result<()> {
        let (lake, table) = (self.lake.clone(), name.clone());
        // In its own task: a client that hangs up doesn't stop a drop halfway.
        let dropping = tokio::spawn(async move {
            if purge { lake.drop_table(table).await } else { lake.drop_table_keeping_files(table).await.map(|()| true) }
        });
        match dropping.await {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) => Err(Error::NoSuchTable(name.to_string())),
            Ok(Err(e)) => Err(Error::of_commit(e)),
            Err(e) => Err(Error::CommitStateUnknown(format!("{name}: {e}"))),
        }
    }
}
