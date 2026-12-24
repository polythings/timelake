//! From an accepted batch to rows of the output table: decoding, the processors, and the fit to
//! the table.
//!
//! What can't be stored has to be traced to the record the client sent. A step judges rows
//! together, so when one fails, the decoded records are halved and every step runs again on each
//! half, until the records at fault are alone. That is right only if the processors make rows of
//! each record by itself: a total over half a batch is another total. With a query that looks at
//! several records, one that fails, or can't be decoded, rejects the whole batch.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use timelake::arrow::array::RecordBatch;
use tokio::time::Instant;

use crate::commit::Ready;
use crate::decode::{Decoded, Decoder, Rejected, joined};
use crate::gauge::Share;
use crate::halves::Halves;
use crate::payload::{Payload, memory_size};
use crate::receipt::Reply;
use crate::target::Target;
use crate::transform::{Failure, Transform};

/// The wait before a processor that couldn't read a lake table runs again.
const PROCESSOR_RETRY: Duration = Duration::from_secs(1);

/// An accepted batch, not decoded yet.
#[derive(Debug)]
pub(crate) struct Accepted {
    pub input: usize,
    pub id: Option<String>,
    pub payload: Payload,
    /// When it arrived (µs since the epoch).
    pub received_at: i64,
    pub arrived: Instant,
    pub share: Share,
    pub reply: Reply,
}

/// One input: its name and how its records are read.
#[derive(Debug)]
pub(crate) struct Source {
    pub name: Arc<str>,
    pub decoder: Decoder,
    /// Whether the processors make rows of each of its records by itself.
    pub by_record: bool,
}

/// Turns accepted batches into rows of the output table.
#[derive(Debug)]
pub(crate) struct Preparer {
    pub sources: Vec<Source>,
    pub transform: Option<Transform>,
    pub target: Target,
}

impl Preparer {
    pub(crate) async fn prepare(&self, batch: Accepted) -> Ready {
        let source = &self.sources[batch.input];
        let Accepted { id, payload, received_at, mut share, reply, .. } = batch;
        let Decoded { rows, records, mut rejected } = source.decoder.decode(&payload);
        // Not when every record failed to decode: a batch that is needed whole is rejected as one.
        let nothing_to_do = records.is_empty() && (source.by_record || rejected.iter().all(|r| r.record.is_none()));
        let rows = if nothing_to_do {
            vec![]
        } else if source.by_record {
            let (rows, failed) = self.each(source, &rows, records.len(), received_at).await;
            let failed = failed.into_iter().map(|(row, reason)| (records[row], reason));
            let (positions, reasons): (Vec<_>, Vec<_>) = failed.unzip();
            let sent = payload.records_at(&positions);
            for ((record, reason), payload) in positions.into_iter().zip(reasons).zip(sent) {
                rejected.push(Rejected { record: Some(record), records: 1, reason, payload });
            }
            rows
        } else {
            match self.together(source, rows, &rejected, received_at).await {
                Ok(rows) => rows,
                Err(reason) => {
                    let records = records.len() + rejected.iter().map(|r| r.records).sum::<usize>();
                    rejected = vec![Rejected { record: None, records, reason, payload: payload.whole() }];
                    vec![]
                }
            }
        };
        let letters: usize = rejected.iter().map(|r| r.payload.len()).sum();
        share.resize(memory_size(&rows) + letters);
        Ready { id, input: source.name.clone(), received_at, rows, rejected, share, reply }
    }

    /// The table's rows made of the `count` decoded `rows`, and the rows that failed with the
    /// reason, in order.
    async fn each(
        &self,
        source: &Source,
        rows: &[RecordBatch],
        count: usize,
        received_at: i64,
    ) -> (Vec<RecordBatch>, Vec<(usize, String)>) {
        let ends: Vec<usize> = rows
            .iter()
            .scan(0, |end, batch| {
                *end += batch.num_rows();
                Some(*end)
            })
            .collect();
        let (mut done, mut failed) = (vec![], vec![]);
        let mut halves = Halves::of(count);
        while let Some(range) = halves.pop() {
            match self.steps(source, slice(rows, &ends, &range), received_at).await {
                Ok(rows) => done.extend(rows),
                Err(reason) => {
                    if !halves.split(&range) {
                        failed.push((range.start, reason));
                    }
                }
            }
        }
        (if failed.is_empty() { done } else { joined(done) }, failed)
    }

    /// The table's rows made of all of a batch's records, or why there are none: one of them is
    /// missing from `rows`, or failed.
    async fn together(
        &self,
        source: &Source,
        rows: Vec<RecordBatch>,
        rejected: &[Rejected],
        received_at: i64,
    ) -> Result<Vec<RecordBatch>, String> {
        match rejected {
            [] => self.steps(source, rows, received_at).await,
            [Rejected { record, reason, .. }, ..] => {
                let position = record.map_or_default(|r| format!("record {r}: "));
                Err(format!("{position}{reason}; the processors need every record of a batch"))
            }
        }
    }

    /// Runs the processors over `rows` and fits the result to the table. An error is about the
    /// rows: a lake table that can't be read is tried again.
    async fn steps(
        &self,
        source: &Source,
        mut rows: Vec<RecordBatch>,
        received_at: i64,
    ) -> Result<Vec<RecordBatch>, String> {
        if let Some(transform) = &self.transform {
            rows = loop {
                match transform.apply(rows.clone()).await {
                    Ok(rows) => break rows,
                    Err(Failure::Rows(reason)) => return Err(reason),
                    Err(Failure::Table(error)) => {
                        tracing::error!(input = %source.name, %error, "a processor can't read a table; trying again");
                        tokio::time::sleep(PROCESSOR_RETRY).await;
                    }
                }
            };
        }
        rows.iter().filter(|b| b.num_rows() > 0).map(|b| self.target.fit(b, received_at)).collect()
    }
}

/// The rows `range` of `batches` counted through; `ends` says where each batch ends.
fn slice(batches: &[RecordBatch], ends: &[usize], range: &Range<usize>) -> Vec<RecordBatch> {
    let first = ends.partition_point(|end| *end <= range.start);
    let mut out = vec![];
    for (batch, end) in batches.iter().zip(ends).skip(first) {
        let start = end - batch.num_rows();
        if start >= range.end {
            break;
        }
        let (from, to) = (range.start.max(start), range.end.min(*end));
        if from < to {
            out.push(batch.slice(from - start, to - from));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{AsArray, Int64Array};
    use timelake::arrow::datatypes::Int64Type;

    use super::*;

    #[test]
    fn slices_rows_across_batches() {
        let schema = timelake::parse_schema("n:long").unwrap();
        let batch =
            |values: Vec<i64>| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap();
        let batches = [batch(vec![0]), batch(vec![1, 2, 3]), batch(vec![]), batch(vec![4, 5])];
        let ends = [1, 4, 4, 6];
        for start in 0..=6 {
            for end in start..=6 {
                let rows = slice(&batches, &ends, &(start..end));
                assert!(rows.iter().all(|b| b.num_rows() > 0), "{start}..{end}: {rows:?}");
                let found = rows.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec());
                assert!(found.map(|n| usize::try_from(n).unwrap()).eq(start..end), "{start}..{end}: {rows:?}");
            }
        }
    }
}
