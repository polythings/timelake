//! Which batches a table has ([`timelake_format::batch_ids`], spec 2), with the files that say so in the cache
//! of metadata files, and the state of an ingestion ([`timelake_format::ingest_state`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::StreamExt;
use iceberg::spec::{SnapshotRef, TableMetadataBuilder};
use timelake_format::batch_ids::{
    BatchId, BatchIdRecord, Committed, Known, Leaving, Limits, NextRecord, READS_AT_ONCE, Sources, decode,
};
use timelake_format::history::Commit;
use timelake_format::ingest_state::IngestState;
use timelake_format::maintain::{Replaced, RunLists};

use super::{history, history_of};
use crate::cache::MetadataFile;
use crate::error::Result;
use crate::maintain::is_not_found;
use crate::table::Table;
use crate::{property, summary};

#[cfg(test)]
mod tests;

/// What a commit on top of `table` takes over of the summaries before it. `None` before the first snapshot.
pub(super) async fn base_summary(table: &Table) -> Result<Option<HashMap<String, String>>> {
    let mut summary = table.summary().await?;
    if let Some(summary) = &mut summary {
        ingest_state(table).add_to(summary);
    }
    Ok(summary)
}

/// The state that ingestions have in the table.
pub(crate) fn ingest_state(table: &Table) -> IngestState {
    state_of(table, table.metadata().current_snapshot())
}

/// The state that they had in the table's `snapshot`.
fn state_of(table: &Table, snapshot: Option<&SnapshotRef>) -> IngestState {
    let commit =
        |s: &SnapshotRef| Commit { id: s.snapshot_id(), parent: s.parent_snapshot_id(), sequence: s.sequence_number() };
    let history = history_of(table, snapshot).map(|s| (commit(s), &s.summary().additional_properties));
    IngestState::of(history, table.metadata().properties(), &table.contract().rolled_back)
}

/// Makes the metadata that `builder` builds from that of `table` have the `state` of its new snapshot, which has the
/// number `sequence_number`.
pub(super) fn store_ingest_state(
    table: &Table,
    builder: TableMetadataBuilder,
    state: IngestState,
    sequence_number: i64,
) -> Result<TableMetadataBuilder> {
    let key = property::INGEST_STATE.to_string();
    Ok(match state.property(sequence_number)? {
        Some(state) => builder.set_properties([(key, state)].into())?,
        None if table.metadata().properties().contains_key(&key) => builder.remove_properties(&[key])?,
        None => builder,
    })
}

/// The same for a rollback to `snapshot`. If nothing says what that one had, the property stays: it is of a snapshot
/// that isn't in the history any more, and counts again if that one becomes the current one again.
pub(crate) fn roll_back_state(
    table: &Table,
    builder: TableMetadataBuilder,
    snapshot: &SnapshotRef,
) -> Result<TableMetadataBuilder> {
    let state = state_of(table, Some(snapshot));
    if state == IngestState::default() {
        return Ok(builder);
    }
    store_ingest_state(table, builder, state, snapshot.sequence_number())
}

/// Where the record of the batch ids of expired snapshots is.
pub(crate) fn record_uri(table: &Table) -> Option<&String> {
    table.metadata().properties().get(property::BATCH_ID_RECORD)
}

/// Which of `batches` the table has. An error if a file that says it is missing, as `table` can be an outdated
/// version.
pub(super) async fn known(table: &Table, batches: &[BatchId]) -> Result<Known> {
    let (known, ids) = Known::by_number(batches, || ingest_state(table));
    if ids.is_empty() { Ok(known) } else { Ok(known.and(known_ids(table, &ids).await?)) }
}

/// Which of the `ids` the table has.
async fn known_ids(table: &Table, ids: &[String]) -> Result<Known> {
    let summaries = history(table).map(|s| &s.summary().additional_properties);
    let sources = Sources::of(summaries, table.metadata().properties());
    if sources.suffice(ids) {
        return Ok(sources.known(ids, &[], None));
    }
    // Created up front, not in a stream's closure, so that the commit's future stays `Send`.
    let files: Vec<_> = sources.files.iter().map(|uri| ids_in(table, uri)).collect();
    let files = futures::stream::iter(files).buffered(READS_AT_ONCE);
    let record = async {
        match sources.record {
            Some(uri) => read_record(table, uri).await.map(Some),
            None => Ok(None),
        }
    };
    let (files, record) = futures::join!(files.collect::<Vec<_>>(), record);
    let files = files.into_iter().collect::<Result<Vec<_>>>()?;
    Ok(sources.known(ids, &files, record?.as_deref()))
}

/// Which of the batches `ids` the table has, each with the snapshot of its append. `None` if that has expired, and only
/// the record still knows the batch.
pub(crate) async fn find(table: &Table, ids: &[String]) -> Result<HashMap<String, Option<i64>>> {
    let ids: HashSet<&str> = ids.iter().map(String::as_str).collect();
    let mut found = HashMap::new();
    let mut with_files = vec![];
    for snapshot in history(table) {
        let summary = &snapshot.summary().additional_properties;
        if let Some(id) = summary.get(summary::BATCH_ID).filter(|id| ids.contains(id.as_str())) {
            found.insert(id.clone(), Some(snapshot.snapshot_id()));
        }
        with_files.extend(summary.get(summary::BATCH_IDS).map(|uri| (snapshot.snapshot_id(), uri)));
    }
    if found.len() < ids.len() {
        let files: Vec<_> = with_files
            .into_iter()
            .map(|(snapshot, uri)| async move { Ok((snapshot, ids_in(table, uri).await?)) })
            .collect();
        let files: Vec<Result<_>> = futures::stream::iter(files).buffered(READS_AT_ONCE).collect().await;
        for file in files {
            let (snapshot, file) = file?;
            found.extend(ids.iter().filter(|id| file.contains(**id)).map(|id| ((*id).to_string(), Some(snapshot))));
        }
    }
    if let Some(uri) = record_uri(table).filter(|_| found.len() < ids.len()) {
        let record = read_record(table, uri).await?;
        for id in ids.iter().filter(|id| record.contains(id)) {
            found.entry((*id).to_string()).or_insert(None);
        }
    }
    Ok(found)
}

/// Keeps what this process writes to `uri`, a name that nobody has used: the next append doesn't read it.
pub(crate) fn remember(table: &Table, uri: &str, batches: &[BatchId]) {
    let ids = MetadataFile::BatchIds(Arc::new(batches.iter().map(|batch| batch.id.clone()).collect()));
    table.lake().caches().metadata.insert(uri.to_string(), ids);
}

async fn ids_in(table: &Table, uri: &str) -> Result<Arc<HashSet<String>>> {
    let cache = &table.lake().caches().metadata;
    if let Some(MetadataFile::BatchIds(ids)) = cache.get(uri) {
        return Ok(ids);
    }
    let ids = Arc::new(decode(table.lake().storage().read(uri).await?)?);
    cache.insert(uri.to_string(), MetadataFile::BatchIds(Arc::clone(&ids)));
    Ok(ids)
}

async fn read_record(table: &Table, uri: &str) -> Result<Arc<BatchIdRecord>> {
    let cache = &table.lake().caches().metadata;
    if let Some(MetadataFile::BatchIdRecord(record)) = cache.get(uri) {
        return Ok(record);
    }
    let record = Arc::new(BatchIdRecord::decode(table.lake().storage().read(uri).await?)?);
    cache.insert(uri.to_string(), MetadataFile::BatchIdRecord(Arc::clone(&record)));
    Ok(record)
}

/// `read`, or nothing if the file isn't there: somebody deleted it, or the table went on without it, and what is
/// built on this version is never published.
fn or_nothing<T: Default>(read: Result<Arc<T>>) -> Result<Arc<T>> {
    match read {
        Err(e) if is_not_found(&e) => Ok(Arc::default()),
        read => read,
    }
}

/// The table's record once the snapshots `expired` are gone.
pub(crate) async fn after_expiry(table: &Table, expired: &[i64], now_ms: i64) -> Result<NextRecord> {
    let of = |s: &SnapshotRef| Committed { sequence_number: s.sequence_number(), timestamp_ms: s.timestamp_ms() };
    let history = history(table).map(|s| (s.snapshot_id(), of(s), &s.summary().additional_properties));
    let leaving = Leaving::of(history, |id| expired.contains(&id));
    let current = record_uri(table);
    let Some(limits) = Limits::of(table.contract(), now_ms) else {
        return Ok(if current.is_some() { NextRecord::Gone } else { NextRecord::Same });
    };
    if leaving.is_empty() {
        return Ok(NextRecord::Same);
    }
    let mut record = match current {
        Some(uri) => BatchIdRecord::clone(&*or_nothing(read_record(table, uri).await)?),
        None => BatchIdRecord::default(),
    };
    let files: Vec<_> = leaving.files.iter().map(|(uri, _)| ids_in(table, uri)).collect();
    let files: Vec<_> = futures::stream::iter(files).buffered(READS_AT_ONCE).collect().await;
    record.add(&leaving, &files.into_iter().map(or_nothing).collect::<Result<Vec<_>>>()?);
    Ok(NextRecord::new(record, limits, table.location(), uuid::Uuid::new_v4()))
}

/// The table's record once `snapshot` is the current one again: without the batches committed after it, whose
/// rows leave the table. (Should somebody go back to a snapshot after that one, those it had whose own snapshots
/// have expired stay forgotten.)
pub(crate) async fn after_rollback(table: &Table, snapshot: &SnapshotRef) -> Result<NextRecord> {
    let Some(uri) = record_uri(table) else { return Ok(NextRecord::Same) };
    let mut record = BatchIdRecord::clone(&*or_nothing(read_record(table, uri).await)?);
    if !record.roll_back(snapshot.sequence_number()) {
        return Ok(NextRecord::Same);
    }
    Ok(NextRecord::new(record, Limits::NONE, table.location(), uuid::Uuid::new_v4()))
}

/// Makes the metadata that `builder` builds name the `next` record.
pub(crate) fn point_to(next: &NextRecord, builder: TableMetadataBuilder) -> Result<TableMetadataBuilder> {
    Ok(match next {
        NextRecord::Same => builder,
        NextRecord::Gone => builder.remove_properties(&[property::BATCH_ID_RECORD.to_string()])?,
        NextRecord::New { uri, .. } => {
            builder.set_properties([(property::BATCH_ID_RECORD.to_string(), uri.clone())].into())?
        }
    })
}

/// Writes a new record. Its file has to be on a list before ([`timelake_format::maintain::RunLists`]).
pub(crate) async fn write(table: &Table, next: &NextRecord) -> Result<()> {
    let NextRecord::New { uri, record } = next else { return Ok(()) };
    let lake = table.lake();
    lake.storage().write(uri, record.encode()?.into()).await?;
    lake.caches().metadata.insert(uri.clone(), MetadataFile::BatchIdRecord(Arc::new(record.clone())));
    Ok(())
}

/// Writes a new record in place of the table's, for a change that isn't an expiry. Both files are put on a list
/// before: a later expiry deletes the one that the table doesn't use.
pub(crate) async fn replace(table: &Table, next: &NextRecord) -> Result<()> {
    if !next.replaces() {
        return Ok(());
    }
    let due = record_uri(table).cloned().into_iter().collect();
    let replaced = Replaced { due, written: next.uri().map(str::to_string), ..Replaced::default() };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut lists = RunLists::new(table.location(), &table.id().table_uuid);
    for (uri, bytes) in lists.add(replaced, now_ms, || uuid::Uuid::new_v4().to_string())? {
        table.lake().storage().write(&uri, bytes.into()).await?;
    }
    write(table, next).await
}
