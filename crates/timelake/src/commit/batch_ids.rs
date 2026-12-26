//! Which batches a table has ([`timelake_format::batch_ids`], spec 2), with the files that say so in the cache
//! of metadata files, and the state of an ingestion ([`timelake_format::ingest_state`]).

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use futures::StreamExt;
use iceberg::spec::{SnapshotRef, TableMetadataBuilder};
use timelake_format::batch_ids::{
    BatchId, BatchIdRecord, Committed, Known, Leaving, Limits, Lost, NextRecord, READS_AT_ONCE, Sources, Wanted, decode,
};
use timelake_format::history::Commit;
use timelake_format::ingest_state::IngestState;
use timelake_format::layout::batch_ids_prefix;

use super::{history, history_of, rebase};
use crate::cache::MetadataFile;
use crate::error::{Error, Result};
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
    let commits = history_of(table, snapshot).map(commit);
    IngestState::of(commits, table.metadata().properties(), &table.contract().rolled_back)
}

/// A snapshot of the table's history, with its summary.
fn commit(s: &SnapshotRef) -> (Commit, &HashMap<String, String>) {
    let commit = Commit { id: s.snapshot_id(), parent: s.parent_snapshot_id(), sequence: s.sequence_number() };
    (commit, &s.summary().additional_properties)
}

/// Where the ids of the table's batches are.
fn sources(table: &Table) -> Sources<'_> {
    Sources::of(history(table).map(commit), table.metadata().properties(), &table.contract().rolled_back)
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
    let (known, others) = Known::by_number(batches, || ingest_state(table));
    if others.is_empty() { Ok(known) } else { Ok(known.and(known_ids(table, &others).await?)) }
}

/// Which of `batches` the table has, by their ids.
async fn known_ids(table: &Table, batches: &[Wanted]) -> Result<Known> {
    let sources = sources(table);
    if sources.suffice(batches) {
        return Ok(sources.known(batches, &[], None)?);
    }
    // Created up front, not in a stream's closure, so that the commit's future stays `Send`.
    let files: Vec<_> = sources.files.iter().map(|uri| ids_in(table, uri)).collect();
    let files = futures::stream::iter(files).buffered(READS_AT_ONCE);
    let record = async {
        match sources.record {
            Some(uri) => if_there(read_record(table, uri).await),
            None => Ok(None),
        }
    };
    let (files, record) = futures::join!(files.collect::<Vec<_>>(), record);
    let files = files.into_iter().map(if_there).collect::<Result<Vec<_>>>()?;
    Ok(sources.known(batches, &files, record?.as_deref())?)
}

/// Which of the batches `ids` the table has, each with the snapshot of its append. `None` if that has expired, and only
/// the record still knows the batch. An error if a file is missing that could have one of the others.
pub(crate) async fn find(table: &Table, ids: &[String]) -> Result<HashMap<String, Option<i64>>> {
    let ids: HashSet<&str> = ids.iter().map(String::as_str).collect();
    let (mut found, mut with_files, mut missing) = (HashMap::new(), vec![], None);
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
            .map(|(snapshot, uri)| async move { Ok((snapshot, uri, if_there(ids_in(table, uri).await)?)) })
            .collect();
        let files: Vec<Result<_>> = futures::stream::iter(files).buffered(READS_AT_ONCE).collect().await;
        for file in files {
            let (snapshot, uri, file) = file?;
            let Some(file) = file else {
                missing = Some(uri);
                continue;
            };
            found.extend(ids.iter().filter(|id| file.contains(**id)).map(|id| ((*id).to_string(), Some(snapshot))));
        }
    }
    if let Some(uri) = record_uri(table).filter(|_| found.len() < ids.len()) {
        let sources = sources(table);
        match if_there(read_record(table, uri).await)? {
            Some(record) => {
                for id in ids.iter().filter(|id| record.has(id, &sources)) {
                    found.entry((*id).to_string()).or_insert(None);
                }
            }
            None => missing = Some(uri),
        }
    }
    match missing.filter(|_| found.len() < ids.len()) {
        Some(uri) => Err(Error::BatchIdsLost(uri.clone())),
        None => Ok(found),
    }
}

/// Keeps what this process writes to `uri`, a name that nobody has used: the next append doesn't read it.
pub(crate) fn remember(table: &Table, uri: &str, batches: &[BatchId]) {
    let ids = MetadataFile::BatchIds(Arc::new(batches.iter().map(|batch| batch.id.clone()).collect()));
    table.lake().caches().metadata.insert(uri.to_string(), ids);
}

/// The places of the data files of the batch `id` among those that its commit added, whose ids are in the file `uri`.
/// `None` if nobody can tell.
pub(crate) async fn files_of(table: &Table, uri: &str, id: &str) -> Result<Option<Range<usize>>> {
    Ok(timelake_format::batch_ids::files_of(table.lake().storage().read(uri).await?, id)?)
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

/// What was `read`, or `None` if the file isn't there: another program deleted it, or the table went on without it.
fn if_there<T>(read: Result<Arc<T>>) -> Result<Option<Arc<T>>> {
    match read {
        Err(e) if is_not_found(&e) => Ok(None),
        read => read.map(Some),
    }
}

/// The table's record once the snapshots `expired` are gone. A file that isn't there counts as empty.
pub(crate) async fn after_expiry(table: &Table, expired: &[i64], now_ms: i64) -> Result<NextRecord> {
    let of = |s: &SnapshotRef| Committed { sequence_number: s.sequence_number(), timestamp_ms: s.timestamp_ms() };
    let history = history(table).map(|s| (s.snapshot_id(), of(s), &s.summary().additional_properties));
    let leaving = Leaving::of(history, |id| expired.contains(&id));
    let current = record_uri(table);
    let Some(limits) = Limits::of(table.contract(), now_ms) else {
        return Ok(if current.is_some() { NextRecord::Gone } else { NextRecord::Same });
    };
    let record = match current {
        Some(uri) => if_there(read_record(table, uri).await)?,
        None => None,
    };
    let mut record = record.map_or_else(BatchIdRecord::default, |record| BatchIdRecord::clone(&record));
    if !record.drop_rolled_back(&sources(table)) && leaving.is_empty() {
        return Ok(NextRecord::Same);
    }
    let files: Vec<_> = leaving.files.iter().map(|(uri, _)| ids_in(table, uri)).collect();
    let files: Vec<_> = futures::stream::iter(files).buffered(READS_AT_ONCE).collect().await;
    let files = files.into_iter().map(|file| if_there(file).map(Option::unwrap_or_default));
    record.add(&leaving, &files.collect::<Result<Vec<_>>>()?);
    Ok(NextRecord::new(record, limits, table.location(), uuid::Uuid::new_v4()))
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

/// Writes an empty file in place of each file of batch ids that `table` names and somebody deleted. No append with a
/// batch id goes through before, since nobody can tell which batches those had. Returns how many there were.
///
/// Expiry deletes such files too, once it has published a version without them. So this looks at the newest version
/// after it has written, and deletes what that doesn't name. An expiry that publishes later deletes the others.
pub(crate) async fn replace_lost(table: &Table) -> Result<usize> {
    let storage = table.lake().storage();
    if lost(table, &[]).is_empty() {
        return Ok(0);
    }
    let listed = storage.list_prefix_all(&batch_ids_prefix(table.location())).await?;
    let lost = lost(table, &listed.into_iter().map(|file| file.uri).collect::<Vec<_>>());
    if lost.is_empty() {
        return Ok(0);
    }
    for uri in lost.files() {
        storage.write(uri, Lost::replacement()?.into()).await?;
    }
    let newest = rebase(table, None).await?;
    let (lost, unused) = lost.split(summaries(&newest), newest.metadata().properties());
    storage.delete_many(unused).await?;
    Ok(lost.len())
}

/// The files of batch ids that `table` names and that aren't `listed`.
fn lost(table: &Table, listed: &[String]) -> Lost {
    Lost::of(summaries(table), table.metadata().properties(), listed.iter().map(String::as_str))
}

/// Those of all snapshots that the table has.
fn summaries(table: &Table) -> impl Iterator<Item = &HashMap<String, String>> {
    table.metadata().snapshots().map(|s| &s.summary().additional_properties)
}
