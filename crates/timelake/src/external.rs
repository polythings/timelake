//! Versions of a table that another program made: what a catalog that takes other engines' commits needs
//! (`timelake-catalog`, spec 32). They are published as the engine's own commits are, after a check that Timelake can go
//! on with the table.

use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use object_store::ObjectStore;
use timelake_format::settings::{self, Level};
use timelake_format::{Contract, FormatError};

use crate::commit::publish_retrying;
use crate::error::{Error, Result};
use crate::lake::Lake;
use crate::storage::{Storage, warehouse_url};
use crate::table::{Table, column_history};
use crate::{property, rollup};

impl Lake {
    /// Opens (or initializes) a warehouse at `location`, a URL such as `memory://name/warehouse`, on a store that the
    /// caller made: one that it shares with the rest of its program, or a test's.
    pub fn on_store(store: Arc<dyn ObjectStore>, location: &str) -> Result<Self> {
        let url = warehouse_url(location)?;
        let base = format!("{}://{}", url.scheme(), url.host_str().unwrap_or_default());
        Ok(Self::with_storage(Storage::new(store, base, true)?, url.as_str().trim_end_matches('/')))
    }
}

impl Table {
    /// A builder of the next version's metadata, for [`Table::commit_metadata`]: this version, with its file in the
    /// metadata log.
    pub fn metadata_builder(&self) -> TableMetadataBuilder {
        self.next_metadata()
    }

    /// Commits the metadata that `next` makes of the table's newest version, for example with a snapshot whose files
    /// another engine wrote. `next` is asked again, about a newer version, each time another writer commits first.
    /// [`ControlFlow::Break`] commits nothing, and its reason is returned with the version that `next` looked at.
    ///
    /// Settings are held to the rules of [`Table::set_properties`], and the key columns must still be there. If they
    /// aren't, this is an error, and nothing is written. Whether the snapshots have files that Timelake can read is for
    /// the caller to check.
    ///
    /// [`Error::CommitUnknown`] means that the metadata may be in the table, so nothing it references may be deleted.
    /// After any other error it isn't there.
    pub async fn commit_metadata<R: Send + 'static>(
        &self,
        mut next: impl for<'a> FnMut(&'a Table) -> BoxFuture<'a, Result<ControlFlow<R, TableMetadata>>>,
    ) -> Result<(Table, Option<R>)> {
        let reason = Arc::new(Mutex::new(None));
        let published = publish_retrying(self, |base| {
            let (next, reason) = (next(base), reason.clone());
            Box::pin(async move {
                match next.await? {
                    ControlFlow::Break(why) => {
                        *reason.lock().unwrap_or_else(PoisonError::into_inner) = Some(why);
                        Ok(None)
                    }
                    ControlFlow::Continue(metadata) => {
                        check(base, &metadata).await?;
                        let same_rows = metadata.current_snapshot_id() == base.metadata().current_snapshot_id();
                        let files = base.known_files().filter(|_| same_rows).cloned();
                        Ok(Some((metadata, files, ())))
                    }
                }
            })
        });
        let (table, _) = published.await?;
        let reason = reason.lock().unwrap_or_else(PoisonError::into_inner).take();
        Ok((table, reason))
    }
}

/// Errors unless Timelake can go on with `table` once it has the metadata `next`.
async fn check(table: &Table, next: &TableMetadata) -> Result<()> {
    check_settings(table, next).await.map_err(|e| match e {
        Error::Format(e) => Error::invalid(format!("{}: {e}", table.name())),
        e => e,
    })
}

async fn check_settings(table: &Table, next: &TableMetadata) -> Result<()> {
    let (now, next_properties) = (table.metadata().properties(), next.properties());
    let changed = next_properties.iter().filter(|(k, v)| now.get(*k) != Some(v));
    for (key, _) in settings::check_properties(changed, Level::Table)? {
        // In another spelling it would be stored under a name that nothing reads.
        if !next_properties.contains_key(&key) {
            return Err(Error::invalid(format!("{}: the setting is spelled {key}", table.name())));
        }
    }
    for key in now.keys().filter(|k| k.starts_with(settings::PREFIX) && !next_properties.contains_key(*k)) {
        if let Some(fixed) = settings::find(key).filter(|s| !s.allows(Level::Table)) {
            return Err(settings::not_settable(fixed, Level::Table).into());
        }
    }
    let contract = Contract::of_table(next_properties, &column_history(next))?;
    contract.check_keys()?;
    let unknown = |e: Error| Error::invalid(format!("{}: {e}", table.name()));
    table.lake().check_head_format(contract.head_format.as_deref()).map_err(unknown)?;
    rollup::check_contract(table, &contract).await?;
    let compression = [property::COMPRESSION_CODEC, property::COMPRESSION_LEVEL];
    if compression.iter().any(|key| now.get(*key) != next_properties.get(*key)) {
        contract.compression.map_err(FormatError::from)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use timelake_format::layout::metadata_uri;

    use super::*;
    use crate::testing::{Op, T0, batch, faulty_lake, no_maintenance, opts, reopen, schema};

    /// The next version of `base` with one more property.
    fn with(base: &Table, key: &str, value: &str) -> TableMetadata {
        let set = HashMap::from([(key.to_string(), value.to_string())]);
        base.metadata_builder().set_properties(set).unwrap().build().unwrap().metadata
    }

    /// The version that goes in is made of the one right before it, with the rows that another writer committed first.
    #[tokio::test]
    async fn a_version_that_lost_the_race_is_made_again() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let first = t.version();
        let mut held = store.hold(Op::Put, &metadata_uri("", first + 1));
        let asked = Arc::new(Mutex::new(vec![]));
        let commit = tokio::spawn({
            let asked = asked.clone();
            async move {
                t.commit_metadata::<()>(|base| {
                    asked.lock().unwrap().push(base.version());
                    let next = with(base, "owner", "ada");
                    Box::pin(async move { Ok(ControlFlow::Continue(next)) })
                })
                .await
            }
        });
        held.arrived().await;
        let other = reopen(&store).table("iot.r").await.unwrap();
        other.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        held.release();

        let (committed, reason) = commit.await.unwrap().unwrap();
        assert_eq!((committed.version(), reason), (first + 2, None));
        assert_eq!(*asked.lock().unwrap(), [first, first + 1]);
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!((t.version(), t.files().await.unwrap().len()), (first + 2, 1));
        assert_eq!(t.metadata().properties()["owner"], "ada");
    }

    #[tokio::test]
    async fn a_version_that_is_called_off_writes_nothing() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let before = store.paths().await;
        let (same, reason) =
            t.commit_metadata(|_| Box::pin(async { Ok(ControlFlow::Break("not now")) })).await.unwrap();
        crate::flush().await;
        assert_eq!((same.version(), reason), (t.version(), Some("not now")));
        assert_eq!(store.paths().await, before);
    }

    /// Timelake couldn't go on with the table.
    #[tokio::test]
    async fn a_version_that_breaks_the_contract_is_refused() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        // The builder refuses to drop a column of the sort order, but metadata can be made without it.
        let without = |column: &str| -> TableMetadata {
            let mut metadata = serde_json::to_value(t.metadata()).unwrap();
            let mut schema = metadata["schemas"][0].clone();
            schema["schema-id"] = 1.into();
            schema["fields"].as_array_mut().unwrap().retain(|field| field["name"] != column);
            metadata["schemas"].as_array_mut().unwrap().push(schema);
            metadata["current-schema-id"] = 1.into();
            serde_json::from_value(metadata).unwrap()
        };
        let unset = t.metadata_builder().remove_properties(&["timelake.time-column".into()]).unwrap();
        for (next, why) in [
            (with(&t, "timelake.series-key", "value"), "fixed when the table is created"),
            (unset.build().unwrap().metadata, "fixed when the table is created"),
            (without("device"), "device"),
        ] {
            let commit = t.commit_metadata::<()>(|_| {
                let next = next.clone();
                Box::pin(async move { Ok(ControlFlow::Continue(next)) })
            });
            match commit.await {
                Err(Error::Invalid(e)) => assert!(e.contains(why) && e.contains("iot.r"), "{e}"),
                other => panic!("{why}: {other:?}"),
            }
        }
        assert_eq!(reopen(&store).table("iot.r").await.unwrap().version(), t.version());

        // A column that isn't in the key can go.
        let next = without("value");
        let (table, _) = t
            .commit_metadata::<()>(|_| {
                let next = next.clone();
                Box::pin(async move { Ok(ControlFlow::Continue(next)) })
            })
            .await
            .unwrap();
        assert!(table.schema().field_with_name("value").is_err());
    }
}
