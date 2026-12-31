//! The times in a table's metadata, which may not go back ([`timelake_format::times`]), for iceberg-rust's types.

use futures::FutureExt;
use iceberg::TableUpdate;
use iceberg::spec::{Operation, Snapshot, Summary, TableMetadata, TableMetadataBuilder};
use serde_json::Value;
use timelake_format::layout::metadata_uri;
use timelake_format::times::{after, put_in_order, put_next_in_order};

use crate::Table;
use crate::commit::publish_retrying;
use crate::error::Result;

/// The metadata in `file`, a metadata file or a head's copy of one, and whether other engines refuse it because its times
/// go back. Here they are put in order.
pub(crate) fn read(file: &[u8]) -> serde_json::Result<(TableMetadata, bool)> {
    serde_json::from_slice(file).map(|metadata| (metadata, false)).or_else(|e| {
        let mut json: Value = serde_json::from_slice(file)?;
        put_in_order(&mut json);
        // If that wasn't it, the first error says what is.
        serde_json::from_value(json).map(|metadata| (metadata, true)).map_err(|_| e)
    })
}

/// The id of the snapshot by which [`built_at`] sets a time.
const CLOCK: i64 = i64::MAX;

/// `metadata` with its times in order, which it nearly always has.
pub(crate) fn in_order(metadata: TableMetadata) -> serde_json::Result<TableMetadata> {
    let snapshots = metadata.history().iter().map(|entry| entry.timestamp_ms);
    let versions = metadata.metadata_log().iter().map(|entry| entry.timestamp_ms);
    let updated = [metadata.last_updated_ms()];
    if snapshots.chain(updated).is_sorted() && versions.chain(updated).is_sorted() {
        return Ok(metadata);
    }
    let mut json = serde_json::to_value(&metadata)?;
    put_in_order(&mut json);
    serde_json::from_value(json)
}

/// A builder of the version after `metadata`, whose file is `previous`. The version gets the time of this machine's
/// clock, or one just [after] that of the version before it if the clock is behind.
pub(crate) fn next(metadata: &TableMetadata, previous: String) -> TableMetadataBuilder {
    let now = chrono::Utc::now().timestamp_millis();
    built_at(metadata, Some(previous), after(metadata.last_updated_ms(), now), now)
}

/// A builder that adds to `metadata`, which isn't written yet. It stays the same version, and gets the time of this
/// machine's clock, or keeps its own if the clock is behind that. It is no later than it has to be: a reader that looks
/// for the version of a moment, as DuckDB does for the start of its transaction, wouldn't find that of a new table.
pub(crate) fn unwritten(metadata: &TableMetadata) -> TableMetadataBuilder {
    let now = chrono::Utc::now().timestamp_millis();
    built_at(metadata, None, now.max(metadata.last_updated_ms()), now)
}

/// A builder of `metadata` that gives it the time `at`, if that isn't `now`, which a builder takes by itself.
///
/// iceberg-rust's builder refuses to build a version that is more than a minute before the last snapshot, and builds one
/// that is before the last version, though nobody can read it. It takes a time only with a snapshot, so the builder adds
/// one of the right time and removes it again.
fn built_at(metadata: &TableMetadata, previous: Option<String>, at: i64, now: i64) -> TableMetadataBuilder {
    let builder = TableMetadataBuilder::new_from_metadata(metadata.clone(), previous);
    // Once a snapshot is removed, the builder drops the log before an entry whose snapshot is gone, and wants the last
    // one to be the current snapshot's. Other programs may have left it otherwise.
    let log = metadata.history();
    let is_whole = log.iter().all(|entry| metadata.snapshot_by_id(entry.snapshot_id).is_some())
        && log.last().map(|entry| entry.snapshot_id) == metadata.current_snapshot_id();
    if at == now || !is_whole {
        return builder;
    }
    let clock = Snapshot::builder()
        .with_snapshot_id(CLOCK)
        .with_sequence_number(metadata.last_sequence_number())
        .with_timestamp_ms(at)
        .with_manifest_list("")
        .with_summary(Summary { operation: Operation::Append, additional_properties: [].into() })
        .build();
    match builder.clone().add_snapshot(clock) {
        Ok(with_time) => with_time.remove_snapshots(&[CLOCK]),
        Err(_) => builder,
    }
}

/// `changes`, those of a build that began with [`next`] or [`unwritten`], without the two that only set the time.
pub(crate) fn without_clock(changes: &[TableUpdate]) -> &[TableUpdate] {
    match changes {
        [TableUpdate::AddSnapshot { snapshot }, TableUpdate::RemoveSnapshots { snapshot_ids }, rest @ ..]
            if snapshot.snapshot_id() == CLOCK && snapshot_ids[..] == [CLOCK] =>
        {
            rest
        }
        all => all,
    }
}

/// Writes a version of `table` with the same rows and its times in order, if other engines refuse the newest one.
/// Returns the newest version, and whether this wrote it.
pub(crate) async fn repair(table: &Table) -> Result<(Table, bool)> {
    let next = |base: &Table| {
        if !base.others_refuse() {
            return Ok(None);
        }
        let mut json = serde_json::to_value(base.metadata())?;
        let previous = metadata_uri(base.location(), base.version());
        put_next_in_order(&mut json, &previous, chrono::Utc::now().timestamp_millis());
        Ok(Some((serde_json::from_value(json)?, base.known_files().cloned(), ())))
    };
    let (table, repaired) = publish_retrying(table, |base| std::future::ready(next(base)).boxed()).await?;
    Ok((table, repaired.is_some()))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde_json::json;

    use super::*;
    use crate::lake::with_key_ids;
    use crate::maintain::with_own_records;
    use crate::testing::commits::table_with;
    use crate::testing::{faulty_lake, opts, reopen};
    use crate::{Lake, TableName, property};

    /// `metadata` as a clock that is two minutes ahead dates it.
    fn ahead(metadata: &TableMetadata) -> TableMetadata {
        let mut json = serde_json::to_value(metadata).unwrap();
        json["last-updated-ms"] = json!(chrono::Utc::now().timestamp_millis() + 120_000);
        serde_json::from_value(json).unwrap()
    }

    /// A new table with a series key, before it has the ids of its columns among its properties.
    fn new_table(lake: &Lake, name: &TableName) -> TableMetadata {
        let schema = json!({"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "time", "required": true, "type": "timestamptz"},
            {"id": 2, "name": "device", "required": false, "type": "long"},
        ]});
        let settings = [(property::TIME_COLUMN, "time"), (property::SERIES_KEY, "device")];
        let settings = settings.map(|(key, value)| (key.to_string(), value.to_string()));
        let schema = serde_json::from_value(schema).unwrap();
        let metadata = lake.time_series_metadata(name, schema, HashMap::from(settings)).unwrap();
        let gone = [property::KEY_FIELD_IDS.to_string()];
        TableMetadataBuilder::new_from_metadata(metadata, None)
            .remove_properties(&gone)
            .unwrap()
            .build()
            .unwrap()
            .metadata
    }

    #[tokio::test]
    async fn what_is_added_before_a_version_is_written_makes_it_no_later() {
        let (lake, store) = faulty_lake();
        let name: TableName = "iot.new".parse().unwrap();
        let new = ahead(&new_table(&lake, &name));
        let with_ids = with_key_ids(new.clone()).unwrap();
        assert!(with_ids.properties().contains_key(property::KEY_FIELD_IDS));
        assert_eq!(with_ids.last_updated_ms(), new.last_updated_ms());
        let completed = lake.table_to_be(&name, new.clone()).unwrap();
        assert!(completed.metadata().properties().contains_key(property::KEY_FIELD_IDS));
        assert_eq!(completed.metadata().last_updated_ms(), new.last_updated_ms());

        // Another program goes back to an earlier snapshot, and the version gets Timelake's records of that.
        table_with(&lake, opts(), 0..3).await;
        crate::flush().await;
        let base = reopen(&store).table("iot.r").await.unwrap();
        let mut json = serde_json::to_value(base.next_metadata().build().unwrap().metadata).unwrap();
        let before = base.metadata().current_snapshot().unwrap().parent_snapshot_id().unwrap();
        json["current-snapshot-id"] = json!(before);
        json["refs"]["main"]["snapshot-id"] = json!(before);
        json["snapshot-log"].as_array_mut().unwrap().pop();
        let next = ahead(&serde_json::from_value(json).unwrap());
        let recorded = with_own_records(&base, next.clone()).await.unwrap();
        assert_ne!(recorded.properties(), next.properties());
        assert_eq!(recorded.last_updated_ms(), next.last_updated_ms());
    }

    /// DuckDB doesn't find a table that is later than the start of its transaction.
    #[tokio::test]
    async fn a_new_table_is_not_ahead_of_the_clock() {
        let (lake, _) = faulty_lake();
        let name: TableName = "iot.new".parse().unwrap();
        let ahead = (0..200).filter(|_| {
            let table = lake.table_to_be(&name, new_table(&lake, &name)).unwrap();
            table.metadata().last_updated_ms() > chrono::Utc::now().timestamp_millis()
        });
        assert_eq!(ahead.count(), 0, "of 200 tables");
    }
}
