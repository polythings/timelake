//! [`Catalog`]: the operations of the REST API on the tables of a [`Lake`].

use timelake::{Lake, Table, TableName};

use crate::error::{Error, Result};

/// An Iceberg catalog over a warehouse in object storage.
///
/// It keeps nothing of its own, so any number of them can serve one warehouse, next to Timelake
/// writers that don't know about them: a table's current version is the newest
/// `v<N>.metadata.json` in its directory.
#[derive(Clone, Debug)]
pub struct Catalog {
    lake: Lake,
}

impl Catalog {
    /// The catalog of `lake`'s tables.
    pub fn new(lake: Lake) -> Self {
        Self { lake }
    }

    /// The warehouse it serves.
    pub fn lake(&self) -> &Lake {
        &self.lake
    }

    /// The warehouse's namespaces, sorted: its directories, also those whose tables were all dropped.
    pub async fn namespaces(&self) -> Result<Vec<String>> {
        let mut found = self.lake.namespaces().await?;
        found.retain(|directory| can_have_tables(directory));
        Ok(found)
    }

    /// Errors with [`Error::NoSuchNamespace`] unless the namespace exists.
    pub async fn check_namespace(&self, namespace: &str) -> Result<()> {
        if self.namespaces().await?.iter().any(|found| found == namespace) {
            return Ok(());
        }
        Err(Error::NoSuchNamespace(namespace.to_string()))
    }

    /// The tables of a namespace, sorted.
    pub async fn tables(&self, namespace: &str) -> Result<Vec<TableName>> {
        // Not a path in the warehouse, whatever a client sends.
        if !can_have_tables(namespace) {
            return Err(Error::NoSuchNamespace(namespace.to_string()));
        }
        let tables = self.lake.tables(namespace).await?;
        if tables.is_empty() {
            self.check_namespace(namespace).await?;
        }
        Ok(tables)
    }

    /// The newest version of a table.
    pub async fn table(&self, name: &TableName) -> Result<Table> {
        Ok(self.lake.table(name.clone()).await?)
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

/// Whether a table's name can have this namespace.
fn can_have_tables(namespace: &str) -> bool {
    TableName::new(namespace, "t").is_ok()
}
