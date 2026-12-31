//! Merges the files that a load has written, against the rows of the table where those count.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, new_null_array};
use arrow::compute::{cast, filter_record_batch, not};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use futures::StreamExt;
use iceberg::spec::DataFile;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter};
use timelake_format::maintain::MAX_MERGE_INPUTS;
use timelake_format::merge::{Merge, MergeOptions, Step};
use timelake_format::rows::align_batch;
use tokio::sync::{Semaphore, mpsc};

use super::conflict::{Known, numbers};
use crate::error::{Error, Result};
use crate::maintain::{CONCURRENT_REWRITES, MERGED_BATCH_ROWS, open, read_ahead};
use crate::storage::Uploads;
use crate::table::{LiveEntry, Table};
use crate::write::{PartitionWriter, writer_properties};

/// The column that says of a row in the merge that it is the table's. No table can have one of that name.
const IN_TABLE: &str = "\0in the table";

/// What becomes the new files of a time partition.
#[derive(Debug)]
pub(super) struct Job {
    pub(super) partition: Option<i32>,
    /// The loaded files, those added first in front.
    pub(super) files: Vec<DataFile>,
    /// Live files: loaded rows with the same series and time as one of theirs are left out.
    pub(super) existing: Vec<LiveEntry>,
    /// The series, by [`Known::keys`], of which they can have such rows.
    pub(super) series: Arc<HashSet<Box<[u8]>>>,
    /// Rows that were inserted before this time get it as their insertion time, in the unit of its column.
    pub(super) inserted: Option<i64>,
}

/// Merges the files of each job into one, up to the target size, and returns the new ones. Their uploads are queued in
/// `uploads`. If a job fails, so do all, and nothing that they wrote is left.
pub(super) async fn run(
    table: &Table,
    known: &Arc<Known>,
    jobs: Vec<Job>,
    uploads: &Uploads,
) -> Result<Vec<Vec<DataFile>>> {
    let inputs = Semaphore::new(MAX_MERGE_INPUTS);
    // The futures are created up front so the returned future stays `Send`.
    let runs: Vec<_> = jobs.into_iter().map(|job| run_job(table, known, job, uploads, &inputs)).collect();
    // Every one runs to its end, so that none is dropped halfway with its uploads open.
    let results: Vec<_> = futures::stream::iter(runs).buffered(CONCURRENT_REWRITES).collect().await;
    let (files, errors): (Vec<_>, Vec<_>) = results.into_iter().partition(Result::is_ok);
    let files: Vec<Vec<DataFile>> = files.into_iter().flatten().collect();
    match errors.into_iter().find_map(Result::err) {
        None => Ok(files),
        Some(e) => {
            uploads.abort().await;
            delete(table, files.iter().flatten()).await;
            Err(e)
        }
    }
}

/// Deletes files that nothing refers to: if that fails, it only wastes space.
pub(super) async fn delete(table: &Table, files: impl Iterator<Item = &DataFile>) {
    let paths = files.map(|file| file.file_path().to_owned()).collect();
    let _ = table.lake().storage().delete_many(paths).await;
}

/// Merges the files of `job`, in rounds if they are more than one merge should read at once.
async fn run_job(
    table: &Table,
    known: &Arc<Known>,
    job: Job,
    uploads: &Uploads,
    inputs: &Semaphore,
) -> Result<Vec<DataFile>> {
    let Job { partition, mut files, existing, series, inserted } = job;
    let round = |files: Vec<DataFile>, existing: Vec<LiveEntry>, inserted| Job {
        partition,
        files,
        existing,
        series: Arc::clone(&series),
        inserted,
    };
    // What earlier rounds wrote.
    let mut between: Vec<DataFile> = vec![];
    let merged = async {
        while files.len() > MAX_MERGE_INPUTS {
            let mut fewer = vec![];
            for files in files.chunks(MAX_MERGE_INPUTS) {
                fewer.extend(run_round(table, known, round(files.to_vec(), vec![], None), inputs).await?);
            }
            between.extend(fewer.iter().cloned());
            // Files of the target size don't become fewer: then one merge reads them all.
            if fewer.len() >= std::mem::replace(&mut files, fewer).len() {
                break;
            }
        }
        let mut existing: Vec<Vec<LiveEntry>> = existing.chunks(MAX_MERGE_INPUTS).map(<[_]>::to_vec).collect();
        let last = existing.pop().unwrap_or_default();
        for existing in existing {
            files = run_round(table, known, round(std::mem::take(&mut files), existing, None), inputs).await?;
            between.extend(files.iter().cloned());
        }
        run_one(table, known, &round(std::mem::take(&mut files), last, inserted), uploads, inputs).await
    }
    .await;
    delete(table, between.iter()).await;
    merged
}

/// A merge whose files the next one reads.
async fn run_round(table: &Table, known: &Arc<Known>, job: Job, inputs: &Semaphore) -> Result<Vec<DataFile>> {
    let uploads = Uploads::default();
    let files = run_one(table, known, &job, &uploads, inputs).await;
    let sent = if files.is_ok() { uploads.send().await } else { Ok(()) };
    if files.is_err() || sent.is_err() {
        uploads.abort().await;
        delete(table, files.iter().flatten()).await;
    }
    sent.and(files)
}

async fn run_one(
    table: &Table,
    known: &Arc<Known>,
    job: &Job,
    uploads: &Uploads,
    permits: &Semaphore,
) -> Result<Vec<DataFile>> {
    let n = u32::try_from((job.files.len() + job.existing.len()).min(MAX_MERGE_INPUTS)).unwrap_or(u32::MAX);
    let _permits = permits.acquire_many(n).await.expect("the semaphore is never closed");
    let (contract, schema) = (table.contract(), table.schema());
    let mut fields: Vec<_> =
        schema.fields().iter().map(|field| Arc::new(field.as_ref().clone().with_nullable(true))).collect();
    fields.push(Arc::new(Field::new(IN_TABLE, DataType::Boolean, false)));
    let marked: SchemaRef = Arc::new(Schema::new(fields));

    let mut inputs = loaded(table, &job.files).await?;
    inputs.extend(existing(table, known, job).await?);
    let mut order = contract.sort_columns();
    let unique = if contract.dedup { order.len() } else { 0 };
    // Behind the key: of rows with the same one, the table's comes last, and so it is the one that is kept.
    order.push(IN_TABLE.to_owned());
    order.extend(contract.ingest_time_column.clone());
    let keys: Vec<&str> = order.iter().map(String::as_str).collect();
    let options = MergeOptions { inputs: inputs.len(), unique, batch_rows: MERGED_BATCH_ROWS };
    let mut merge = Merge::new(marked.clone(), &keys, options)?;
    let props = writer_properties(table)?;
    let mut writer = PartitionWriter::new(table, job.partition, &props, uploads);
    let merged = async {
        loop {
            match merge.step()? {
                Step::Need(i) => {
                    let batch = inputs[i].recv().await.transpose()?;
                    let batch = batch.map(|batch| mark(&batch, &marked, i >= job.files.len())).transpose()?;
                    merge.push(i, batch)?;
                }
                Step::Output(batch) => {
                    let batch = unmark(&batch, &schema)?;
                    let batch = match (job.inserted, &contract.ingest_time_column) {
                        (Some(at), Some(column)) => inserted_at(&batch, column, at)?,
                        _ => batch,
                    };
                    writer.write(&batch).await?;
                }
                Step::Done => return Ok::<_, Error>(()),
            }
        }
    }
    .await;
    if let Err(e) = merged {
        writer.abort().await;
        return Err(e);
    }
    writer.finish().await
}

type Rows = mpsc::Receiver<Result<RecordBatch>>;

/// The rows of loaded files.
async fn loaded(table: &Table, files: &[DataFile]) -> Result<Vec<Rows>> {
    let (contract, columns, order) = (table.contract(), table.columns(), table.contract().write_order());
    // The futures are created up front so the returned future stays `Send`.
    let opened: Vec<_> = files.iter().map(|file| open(table, &columns, file)).collect();
    let opened = futures::future::try_join_all(opened).await?;
    let read = files.iter().zip(opened).map(|(file, opened)| {
        let opened = opened.ok_or_else(|| unmatched(table, file))?;
        let sorted = contract.in_key_order(file.sort_order_id(), opened.metadata()) || order.is_empty();
        Ok(read_ahead(table.schema(), opened, (!sorted).then(|| order.clone())))
    });
    read.collect()
}

/// The keys of the rows in the job's live files, of its series only. Of the other series, no more is read than the pages of
/// their key.
async fn existing(table: &Table, known: &Arc<Known>, job: &Job) -> Result<Vec<Rows>> {
    let (contract, columns, order) = (table.contract(), table.columns(), table.contract().sort_columns());
    let key = |names: &[String]| -> Result<SchemaRef> {
        let schema = table.schema();
        let fields = names.iter().map(|name| Ok(schema.field_with_name(name)?.clone()));
        Ok(Arc::new(Schema::new(fields.collect::<Result<Vec<_>>>()?)))
    };
    let (key_schema, series_schema) = (key(&order)?, key(&contract.series_key)?);
    let opened: Vec<_> = job.existing.iter().map(|file| open(table, &columns, &file.data_file)).collect();
    let opened = futures::future::try_join_all(opened).await?;
    let read = job.existing.iter().zip(opened).map(|(file, opened)| {
        let opened = opened.ok_or_else(|| unmatched(table, &file.data_file))?;
        let sorted = contract.in_key_order(file.data_file.sort_order_id(), opened.metadata());
        let positions = |names: &[String]| {
            let positions = names.iter().map(|name| Ok(opened.schema().index_of(name)?));
            Ok::<_, Error>(ProjectionMask::roots(opened.parquet_schema(), positions.collect::<Result<Vec<_>>>()?))
        };
        let (projection, by_series) = (positions(&order)?, positions(&contract.series_key)?);
        let mut opened = opened.with_projection(projection);
        if !contract.series_key.is_empty() {
            let (known, series, schema) = (Arc::clone(known), Arc::clone(&job.series), series_schema.clone());
            let wanted = move |rows: RecordBatch| {
                let keys = align_batch(&rows, &schema).map_err(Error::from).and_then(|rows| known.keys.of(&rows));
                let keys = keys.map_err(|e| arrow::error::ArrowError::ExternalError(Box::new(e)))?;
                Ok(keys.iter().map(|key| Some(series.contains(key))).collect::<BooleanArray>())
            };
            opened = opened.with_row_filter(RowFilter::new(vec![Box::new(ArrowPredicateFn::new(by_series, wanted))]));
        }
        Ok(read_ahead(key_schema.clone(), opened, (!sorted).then(|| order.clone())))
    });
    read.collect()
}

fn unmatched(table: &Table, file: &DataFile) -> Error {
    Error::Conflict(format!("{}: its columns no longer match those of {}", table.name(), file.file_path()))
}

/// `rows` with the columns of `marked`: null where they have none.
fn mark(rows: &RecordBatch, marked: &SchemaRef, in_table: bool) -> Result<RecordBatch> {
    let column = |field: &Arc<Field>| -> ArrayRef {
        if field.name() == IN_TABLE {
            return Arc::new(BooleanArray::from(vec![in_table; rows.num_rows()]));
        }
        let column = rows.column_by_name(field.name()).cloned();
        column.unwrap_or_else(|| new_null_array(field.data_type(), rows.num_rows()))
    };
    Ok(RecordBatch::try_new(marked.clone(), marked.fields().iter().map(column).collect())?)
}

/// The loaded ones among `rows`, with the columns of the table.
fn unmark(rows: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let in_table = rows.column(rows.num_columns() - 1).as_any().downcast_ref::<BooleanArray>();
    let in_table = in_table.expect("the mark is the last column");
    let rows = if in_table.true_count() == 0 { rows.clone() } else { filter_record_batch(rows, &not(in_table)?)? };
    Ok(RecordBatch::try_new(schema.clone(), rows.columns()[..schema.fields().len()].to_vec())?)
}

/// `rows`, of which those inserted before `at` have it as their insertion time.
fn inserted_at(rows: &RecordBatch, column: &str, at: i64) -> Result<RecordBatch> {
    let i = rows.schema().index_of(column)?;
    let times = numbers(rows.column(i))?;
    let times = Int64Array::from_iter_values(times.iter().map(|time| time.map_or(at, |time| time.max(at))));
    let mut columns = rows.columns().to_vec();
    columns[i] = cast(&(Arc::new(times) as ArrayRef), columns[i].data_type())?;
    Ok(RecordBatch::try_new(rows.schema(), columns)?)
}

/// `rows`, newest rows of series, with the insertion time that their files got: `stamps` has the times of each partition
/// that was given one.
pub(super) fn restamp(
    rows: &RecordBatch,
    times: &Int64Array,
    column: &str,
    stamps: &[((i64, i64), i64)],
) -> Result<RecordBatch> {
    let i = rows.schema().index_of(column)?;
    let inserted = numbers(rows.column(i))?;
    let stamped = times.iter().zip(inserted.iter()).map(|(time, inserted)| {
        let within =
            |((first, last), _): &&((i64, i64), i64)| time.is_some_and(|time| (*first..=*last).contains(&time));
        let stamp = stamps.iter().find(within).map(|(_, stamp)| *stamp);
        inserted.max(stamp)
    });
    let mut columns = rows.columns().to_vec();
    let stamped: ArrayRef = Arc::new(stamped.collect::<arrow::array::PrimitiveArray<Int64Type>>());
    columns[i] = cast(&stamped, columns[i].data_type())?;
    Ok(RecordBatch::try_new(rows.schema(), columns)?)
}
