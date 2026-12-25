//! Namespaces: the directories of the warehouse.
//!
//! One without tables is there as long as something is in its directory, such as the marker of a table that was dropped
//! ([`Lake::drop_table`](timelake::Lake::drop_table)), which has to stay. So a namespace that is created or dropped here
//! gets a small file that says so. Nothing else reads it: Timelake makes a table in any directory, and with a table the
//! namespace is there, whatever the file says.

use std::collections::BTreeMap;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use timelake::TableName;

use crate::catalog::Catalog;
use crate::error::{Error, Result};

/// The file's name, in the namespace's directory.
const FILE: &str = "timelake-namespace.json";
/// How many namespaces a listing looks at side by side.
const CONCURRENCY: usize = 16;

/// The properties of a namespace. Nothing here reads them.
pub type Properties = BTreeMap<String, String>;

/// What the file says.
#[derive(Debug, Default, Deserialize, Serialize)]
struct Saved {
    /// Whether the namespace was dropped.
    #[serde(default)]
    dropped: bool,
    #[serde(default)]
    properties: Properties,
}

/// Whether a table's name can have this namespace. Others are never a path in the warehouse, whatever a client sends.
pub(crate) fn can_have_tables(namespace: &str) -> bool {
    TableName::new(namespace, "t").is_ok()
}

impl Catalog {
    /// The warehouse's namespaces, sorted: its directories, also those whose tables were all dropped, but not those that
    /// were dropped themselves ([`drop_namespace`](Self::drop_namespace)).
    pub async fn namespaces(&self) -> Result<Vec<String>> {
        let directories = self.lake().namespaces().await?;
        let checks: Vec<_> = directories
            .into_iter()
            .filter(|directory| can_have_tables(directory))
            .map(|directory| async move { Ok::<_, Error>(self.in_directory(&directory).await?.map(|_| directory)) })
            .collect();
        let found: Vec<Option<String>> = futures::stream::iter(checks).buffered(CONCURRENCY).try_collect().await?;
        Ok(found.into_iter().flatten().collect())
    }

    /// The properties of a namespace. [`Error::NoSuchNamespace`] if it isn't there.
    pub async fn namespace(&self, namespace: &str) -> Result<Properties> {
        let is_there = can_have_tables(namespace) && self.lake().namespaces().await?.iter().any(|d| d == namespace);
        let found = if is_there { self.in_directory(namespace).await? } else { None };
        found.ok_or_else(|| Error::NoSuchNamespace(namespace.to_string()))
    }

    /// Creates a namespace. If two clients create one at once that was dropped before, both succeed, and the properties
    /// are those of one of them.
    pub async fn create_namespace(&self, namespace: &str, properties: Properties) -> Result<()> {
        if !can_have_tables(namespace) {
            return Err(Error::BadRequest(format!(
                "{namespace:?} can't be a namespace: it has one level here, named with [A-Za-z0-9_-]"
            )));
        }
        let taken = || Error::AlreadyExists(format!("Namespace already exists: {namespace}"));
        match self.namespace(namespace).await {
            Err(Error::NoSuchNamespace(_)) => {}
            found => return found.and_then(|_| Err(taken())),
        }
        let (storage, uri) = (self.lake().storage(), self.file_of(namespace));
        let file = to_json(&Saved { dropped: false, properties })?;
        if self.saved(namespace).await?.is_some() {
            return Ok(storage.write(&uri, file).await?);
        }
        if storage.write_if_absent(&uri, file).await? { Ok(()) } else { Err(taken()) }
    }

    /// Drops a namespace, which must have no tables. Files that dropped tables left there stay. It is there again as soon
    /// as it has a table: Timelake creates one without asking for the namespace.
    pub async fn drop_namespace(&self, namespace: &str) -> Result<()> {
        self.namespace(namespace).await?;
        if !self.lake().tables(namespace).await?.is_empty() {
            return Err(Error::NamespaceNotEmpty(namespace.to_string()));
        }
        let file = to_json(&Saved { dropped: true, properties: Properties::new() })?;
        Ok(self.lake().storage().write(&self.file_of(namespace), file).await?)
    }

    /// The properties of the namespace in a directory of the warehouse. `None` if it was dropped, and has no table.
    async fn in_directory(&self, namespace: &str) -> Result<Option<Properties>> {
        match self.saved(namespace).await? {
            Some(Saved { dropped: false, properties }) => Ok(Some(properties)),
            Some(_) if self.lake().tables(namespace).await?.is_empty() => Ok(None),
            _ => Ok(Some(Properties::new())),
        }
    }

    async fn saved(&self, namespace: &str) -> Result<Option<Saved>> {
        let uri = self.file_of(namespace);
        let Some(file) = self.lake().storage().read_opt(&uri).await? else { return Ok(None) };
        serde_json::from_slice(&file).map(Some).map_err(|e| Error::Internal(format!("{uri}: {e}")))
    }

    fn file_of(&self, namespace: &str) -> String {
        format!("{}/{namespace}/{FILE}", self.lake().location())
    }
}

fn to_json(saved: &Saved) -> Result<Bytes> {
    serde_json::to_vec(saved).map(Bytes::from).map_err(|e| Error::Internal(e.to_string()))
}
