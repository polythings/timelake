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

/// The id of the snapshot by which [`next`] sets a time.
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
///
/// iceberg-rust's builder refuses to build a version that is more than a minute before the last snapshot, and builds one
/// that is before the last version, though nobody can read it. It takes a time only with a snapshot, so the builder adds
/// one of the right time and removes it again.
pub(crate) fn next(metadata: &TableMetadata, previous: Option<String>) -> TableMetadataBuilder {
    let builder = TableMetadataBuilder::new_from_metadata(metadata.clone(), previous);
    let now = chrono::Utc::now().timestamp_millis();
    let at = after(metadata.last_updated_ms(), now);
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

/// `changes`, those of a build that began with [`next`], without the two that only set the time.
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
