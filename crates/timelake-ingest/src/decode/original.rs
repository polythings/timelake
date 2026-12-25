//! The records of a payload as they arrived: to decode them, and again for the dead letters of
//! those that turn out not to fit.

use std::fmt;

use bytes::Bytes;
use serde::de::{Deserializer as _, SeqAccess, Visitor};
use serde_json::value::RawValue;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::error::ArrowError;
use timelake::arrow::ipc::writer::StreamWriter;
use timelake::arrow::json::LineDelimitedWriter;

use super::{ipc, line_protocol};
use crate::memory::{Budget, Limited, written_out};
use crate::payload::Payload;
use crate::slices::Slices;

impl Payload {
    /// How many records there are, or 1 for a body whose records can't be told apart.
    pub(crate) fn count(&self) -> usize {
        let mut count = 0;
        match self {
            Self::Json(body) => {
                if items(body, |_, _| count += 1).is_err() {
                    return 1;
                }
            }
            Self::Ndjson(body) => count = lines(body).count(),
            Self::LineProtocol { lines, .. } => count = line_protocol::lines(lines).count(),
            Self::ArrowIpc(_) => return 1,
            Self::Arrow(batches) => count = batches.iter().map(RecordBatch::num_rows).sum(),
        }
        count
    }

    /// The records of each group of positions as one text: a line for each as it was sent, or as
    /// JSON if it came as Arrow. Positions ascend in each group.
    pub(crate) fn records_at(&self, groups: &[Vec<usize>], limit: usize) -> Result<Vec<Bytes>, String> {
        if groups.is_empty() {
            return Ok(vec![]);
        }
        let wanted = groups.iter().enumerate().flat_map(|(g, records)| records.iter().map(move |r| (*r, g)));
        // The lines of two points can be mixed.
        let mut wanted: Vec<_> = wanted.collect();
        wanted.sort_unstable();
        let mut wanted = wanted.into_iter();
        let mut next = wanted.next();
        // Copies, or one bad record would keep the whole body in memory until its commit.
        let mut texts = vec![vec![]; groups.len()];
        let mut copy = |position, record: &[u8]| {
            if let Some((_, group)) = next.filter(|(wanted, _)| *wanted == position) {
                let text: &mut Vec<u8> = &mut texts[group];
                if !text.is_empty() {
                    text.push(b'\n');
                }
                text.extend_from_slice(record);
                next = wanted.next();
            }
        };
        match self {
            Self::Json(body) => items(body, copy)?,
            Self::Ndjson(body) => lines(body).for_each(|(position, line)| copy(position, line)),
            Self::LineProtocol { lines, .. } => line_protocol::lines(lines).for_each(|(n, line)| copy(n, line)),
            Self::ArrowIpc(body) => return rows_at(&ipc::read(body, &mut Budget::new(limit))?, groups, limit),
            Self::Arrow(batches) => return rows_at(batches, groups, limit),
        }
        Ok(texts.into_iter().map(Bytes::from).collect())
    }

    /// All of it: the body, or the text of Arrow batches that came without one. Repeated values
    /// can make a text far larger than the batches; those are kept as Arrow.
    pub(crate) fn whole(&self, limit: usize) -> Bytes {
        match self {
            Self::Json(body) | Self::Ndjson(body) | Self::ArrowIpc(body) | Self::LineProtocol { lines: body, .. } => {
                body.clone()
            }
            Self::Arrow(batches) => text(batches, &mut Budget::new(limit)).unwrap_or_else(|_| {
                write_ipc(batches, vec![]).map_or_else(|e| format!("can't be written: {e}").into(), Bytes::from)
            }),
        }
    }
}

/// `rows` as JSON objects, one per line, without the columns that are null. Errs if JSON has no form
/// for a type.
pub(crate) fn json_lines(rows: &RecordBatch) -> Result<String, ArrowError> {
    let mut writer = LineDelimitedWriter::new(vec![]);
    writer.write(rows)?;
    writer.finish()?;
    String::from_utf8(writer.into_inner()).map_err(|e| ArrowError::JsonError(e.to_string()))
}

fn rows_at(batches: &[RecordBatch], groups: &[Vec<usize>], limit: usize) -> Result<Vec<Bytes>, String> {
    let (slices, mut budget) = (Slices::new(batches), Budget::new(limit));
    let rows = |group: &Vec<usize>| {
        let runs = group.chunk_by(|a, b| a + 1 == *b);
        let rows: Vec<_> = runs.flat_map(|run| slices.get(run[0]..run[0] + run.len())).collect();
        text(&rows, &mut budget)
    };
    groups.iter().map(rows).collect()
}

/// Calls `each` with the records of a JSON body and their positions: one value, or the items of
/// an array. Errs at a body that isn't JSON, which may be after some of its records.
pub(super) fn items<'b>(body: &'b [u8], mut each: impl FnMut(usize, &'b [u8])) -> Result<(), String> {
    struct Items<F>(F);

    impl<'de, F: FnMut(usize, &'de [u8])> Visitor<'de> for Items<F> {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an array")
        }

        fn visit_seq<A: SeqAccess<'de>>(mut self, mut items: A) -> Result<(), A::Error> {
            let mut position = 0;
            while let Some(item) = items.next_element::<&'de RawValue>()? {
                (self.0)(position, item.get().as_bytes());
                position += 1;
            }
            Ok(())
        }
    }

    let text = std::str::from_utf8(body).map_err(|_| "not UTF-8 text")?.trim();
    if !text.starts_with('[') {
        each(0, text.as_bytes());
        return Ok(());
    }
    let mut json = serde_json::Deserializer::from_str(text);
    json.deserialize_seq(Items(each)).and_then(|()| json.end()).map_err(|e| format!("not a JSON array: {e}"))
}

/// The lines of a body that aren't empty, with their numbers.
pub(super) fn lines(body: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    body.split(|b| *b == b'\n').map(<[u8]>::trim_ascii).enumerate().filter(|(_, line)| !line.is_empty())
}

/// `batches` as JSON lines, or as Arrow IPC streams if JSON has no form for one of their types.
/// Errs if that takes more than `budget`.
pub(super) fn text(batches: &[RecordBatch], budget: &mut Budget) -> Result<Bytes, String> {
    if let Some(bytes) = written_out(batches) {
        // The writer keeps a whole row before it writes, and one can have millions of values.
        budget.check(bytes)?;
        let mut writer = LineDelimitedWriter::new(Limited::new(budget));
        let written = batches.iter().try_for_each(|b| writer.write(b)).and_then(|()| writer.finish());
        let Limited { text, over, .. } = writer.into_inner();
        match (written, over) {
            (Ok(()), _) => return Ok(text.into()),
            (Err(_), Some(why)) => return Err(why),
            // No form in JSON.
            (Err(_), None) => {}
        }
    }
    let mut limited = Limited::new(budget);
    match (write_ipc(batches, &mut limited).map(drop), limited.over) {
        (Ok(()), _) => Ok(limited.text.into()),
        (Err(_), Some(why)) => Err(why),
        (Err(e), None) => Ok(format!("can't be written: {e}").into()),
    }
}

/// A stream has one schema, so where the next batch has another one, another stream follows.
fn write_ipc<W: std::io::Write>(batches: &[RecordBatch], mut out: W) -> Result<W, ArrowError> {
    for alike in batches.chunk_by(|a, b| a.schema() == b.schema()) {
        let mut writer = StreamWriter::try_new(out, &alike[0].schema())?;
        alike.iter().try_for_each(|b| writer.write(b))?;
        out = writer.into_inner()?;
    }
    Ok(out)
}
