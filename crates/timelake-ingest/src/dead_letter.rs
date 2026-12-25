//! The dead-letter table: every record that didn't become a row, with the reason.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use timelake::arrow::array::{Int64Array, RecordBatch, StringArray, StringBuilder, TimestampMicrosecondArray};
use timelake::arrow::error::ArrowError;
use timelake::{Lake, TableName, TableOptions};

use crate::commit::Origin;
use crate::decode::Rejected;
use crate::destination::AppendError;
use crate::error::Result;
use crate::side_table::{Needs, SideTable};

/// The table's columns. `encoding` says how `payload` holds the record: `text`, or `base64` for
/// bytes that aren't UTF-8.
pub(crate) const SCHEMA: &str = "received_at:timestamptz, pipeline:string, input:string, source:string, \
                      batch_id:string, record:long, records:long, reason:string, payload:string, encoding:string";

/// Rejected records and where they came from.
#[derive(Clone, Debug)]
pub(crate) struct Letter {
    pub origin: Arc<Origin>,
    /// What the input knows of the message, such as its topic.
    pub source: Option<Arc<str>>,
    pub rejected: Rejected,
}

impl Letter {
    /// Bytes it takes in memory.
    pub(crate) fn size(&self) -> usize {
        size_of::<Self>() - size_of::<Rejected>() + self.source.as_ref().map_or(0, |s| s.len()) + self.rejected.size()
    }
}

/// Writes dead letters to their table, created with the first one.
#[derive(Debug)]
pub(crate) struct DeadLetters {
    pipeline: String,
    table: SideTable,
}

impl DeadLetters {
    pub(crate) fn new(lake: Lake, name: TableName, pipeline: String) -> Result<Self> {
        let needs = Needs {
            key: "outputs.dead_letter.table",
            schema: timelake::parse_schema(SCHEMA)?,
            optional: vec!["source".into(), "batch_id".into(), "record".into()],
            options: TableOptions {
                time_column: Some("received_at".into()),
                series_key: vec!["pipeline".into(), "input".into()],
                // Several records of one batch share a time, and each is kept.
                dedup: Some(false),
                ingest_time: Some(false),
                ..TableOptions::default()
            },
            follows: false,
            dedup: "it would keep one of the records rejected together",
        };
        Ok(Self { pipeline, table: SideTable::new(lake, name, needs) })
    }

    /// Errs if the table exists and wouldn't keep every record with its reason.
    pub(crate) async fn check(&self) -> Result<()> {
        self.table.check().await
    }

    /// Appends `letters` as one commit; the same `id` again writes nothing.
    pub(crate) async fn write(&self, id: &str, letters: &[Letter]) -> Result<(), AppendError> {
        let rows = self.rows(letters).map_err(timelake::Error::from)?;
        self.table.append(id, &[rows]).await?;
        Ok(())
    }

    /// The table's rows, without the insertion time that the engine adds where it has one.
    fn rows(&self, letters: &[Letter]) -> Result<RecordBatch, ArrowError> {
        let long = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        let text = |f: fn(&Letter) -> Option<&str>| StringArray::from_iter(letters.iter().map(f));
        let bytes = letters.iter().map(|l| l.rejected.payload.len()).sum();
        let (mut payloads, mut encodings) = (StringBuilder::with_capacity(letters.len(), bytes), vec![]);
        for letter in letters {
            if let Ok(text) = std::str::from_utf8(&letter.rejected.payload) {
                payloads.append_value(text);
                encodings.push("text");
            } else {
                payloads.append_value(BASE64.encode(&letter.rejected.payload));
                encodings.push("base64");
            }
        }
        let times = TimestampMicrosecondArray::from_iter_values(letters.iter().map(|l| l.origin.received_at));
        // The columns of `SCHEMA`, in its order.
        RecordBatch::try_from_iter_with_nullable([
            ("received_at", Arc::new(times.with_timezone("UTC")) as _, false),
            ("pipeline", Arc::new(StringArray::from_iter_values(letters.iter().map(|_| &self.pipeline))) as _, true),
            ("input", Arc::new(text(|l| Some(&l.origin.input))) as _, true),
            ("source", Arc::new(text(|l| l.source.as_deref())) as _, true),
            ("batch_id", Arc::new(text(|l| l.origin.id.as_deref())) as _, true),
            ("record", Arc::new(Int64Array::from_iter(letters.iter().map(|l| l.rejected.record.map(long)))) as _, true),
            (
                "records",
                Arc::new(Int64Array::from_iter_values(letters.iter().map(|l| long(l.rejected.records)))) as _,
                true,
            ),
            ("reason", Arc::new(text(|l| Some(&l.rejected.reason))) as _, true),
            ("payload", Arc::new(payloads.finish()) as _, true),
            ("encoding", Arc::new(StringArray::from(encodings)) as _, true),
        ])
    }
}

/// `letters` in parts of about `most` bytes of text, none of them split: a column of text holds 2 GiB.
pub(crate) fn parts(letters: Vec<Letter>, most: usize) -> Vec<Vec<Letter>> {
    let (mut parts, mut bytes): (Vec<Vec<Letter>>, _) = (vec![], 0);
    for letter in letters {
        // Base64 makes four bytes of three. The source of a message is written with each of its letters.
        let more = letter.rejected.payload.len() / 3 * 4 + letter.source.as_ref().map_or(0, |source| source.len());
        match parts.last_mut() {
            Some(part) if bytes + more <= most => part.push(letter),
            _ => {
                parts.push(vec![letter]);
                bytes = 0;
            }
        }
        bytes += more;
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No part has more text than a column holds, and none is lost.
    #[test]
    fn letters_are_written_in_parts() {
        let origin = Arc::new(Origin {
            input: "a".into(),
            id: None,
            partition: None,
            number: None,
            received_at: 0,
            claim: None,
        });
        let letter = |bytes: usize, source: Option<&str>| Letter {
            origin: origin.clone(),
            source: source.map(Into::into),
            rejected: Rejected::whole(0, 1, "", vec![b'x'; bytes].into()),
        };
        let sizes = |letters: &[usize], source: Option<&str>| {
            let parts = parts(letters.iter().map(|n| letter(*n, source)).collect(), 100);
            parts.iter().map(|p| p.iter().map(|l| l.rejected.payload.len()).collect()).collect::<Vec<Vec<_>>>()
        };
        assert_eq!(sizes(&[30, 30, 30, 3], None), [vec![30, 30], vec![30, 3]]);
        assert_eq!(sizes(&[3, 300, 3], None), [vec![3], vec![300], vec![3]]);
        assert_eq!(sizes(&[], None), Vec::<Vec<usize>>::new());
        assert_eq!(sizes(&[3, 3, 3], Some(&"a/".repeat(20))), [vec![3, 3], vec![3]]);
    }
}
