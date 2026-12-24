//! The records of a payload as they arrived: to decode them, and again for the dead letters of
//! those that turn out not to fit.

use bytes::Bytes;
use serde_json::value::RawValue;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::error::ArrowError;
use timelake::arrow::ipc::reader::StreamReader;
use timelake::arrow::ipc::writer::StreamWriter;
use timelake::arrow::json::LineDelimitedWriter;

use crate::payload::Payload;

impl Payload {
    /// The records at `positions`, which ascend: their text, or JSON lines if they came as Arrow.
    pub(crate) fn records_at(&self, positions: &[usize]) -> Vec<Bytes> {
        if positions.is_empty() {
            return vec![];
        }
        match self {
            Self::Json(body) => pick(items(body).unwrap_or_default().into_iter().enumerate(), positions),
            Self::Ndjson(body) => pick(lines(body), positions),
            Self::ArrowIpc(body) => pick_rows(&read_ipc(body).unwrap_or_default(), positions),
            Self::Arrow(batches) => pick_rows(batches, positions),
        }
    }

    /// All of it: the body, or JSON lines of Arrow batches that came without one.
    pub(crate) fn whole(&self) -> Bytes {
        match self {
            Self::Json(body) | Self::Ndjson(body) | Self::ArrowIpc(body) => body.clone(),
            Self::Arrow(batches) => json_lines(batches),
        }
    }
}

fn pick<'b>(records: impl Iterator<Item = (usize, &'b [u8])>, positions: &[usize]) -> Vec<Bytes> {
    let mut wanted = positions.iter().peekable();
    // Copies, or one bad record would keep the whole body in memory until its commit.
    records.filter(|(i, _)| wanted.next_if_eq(&i).is_some()).map(|(_, record)| Bytes::copy_from_slice(record)).collect()
}

fn pick_rows(batches: &[RecordBatch], positions: &[usize]) -> Vec<Bytes> {
    let mut wanted = positions.iter().peekable();
    let (mut first, mut out) = (0, vec![]);
    for batch in batches {
        while let Some(row) = wanted.next_if(|row| **row < first + batch.num_rows()) {
            out.push(json_lines(&[batch.slice(row - first, 1)]));
        }
        first += batch.num_rows();
    }
    out
}

/// The records of a JSON body: one value, or the items of an array.
pub(super) fn items(body: &[u8]) -> Result<Vec<&[u8]>, String> {
    let text = std::str::from_utf8(body).map_err(|_| "not UTF-8 text")?.trim();
    if !text.starts_with('[') {
        return Ok(vec![text.as_bytes()]);
    }
    let items: Vec<&RawValue> = serde_json::from_str(text).map_err(|e| format!("not a JSON array: {e}"))?;
    Ok(items.into_iter().map(|item| item.get().as_bytes()).collect())
}

/// The lines of a body that aren't empty, with their numbers.
pub(super) fn lines(body: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    body.split(|b| *b == b'\n').map(<[u8]>::trim_ascii).enumerate().filter(|(_, line)| !line.is_empty())
}

pub(super) fn read_ipc(body: &[u8]) -> Result<Vec<RecordBatch>, ArrowError> {
    StreamReader::try_new(body, None)?.collect()
}

/// `batches` as JSON lines, or as Arrow IPC streams if JSON has no form for one of their types.
pub(super) fn json_lines(batches: &[RecordBatch]) -> Bytes {
    let mut writer = LineDelimitedWriter::new(vec![]);
    if batches.iter().try_for_each(|b| writer.write(b)).and_then(|()| writer.finish()).is_ok() {
        return writer.into_inner().into();
    }
    write_ipc(batches).unwrap_or_else(|e| format!("can't be written: {e}").into())
}

/// A stream has one schema, so where the next batch has another one, another stream follows.
fn write_ipc(batches: &[RecordBatch]) -> Result<Bytes, ArrowError> {
    let mut out = vec![];
    for alike in batches.chunk_by(|a, b| a.schema() == b.schema()) {
        let mut writer = StreamWriter::try_new(out, &alike[0].schema())?;
        alike.iter().try_for_each(|b| writer.write(b))?;
        out = writer.into_inner()?;
    }
    Ok(out.into())
}
