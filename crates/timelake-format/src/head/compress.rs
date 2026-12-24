//! Compressed record batches for WebAssembly writers, until Arrow 60 (#193).
//!
//! The Arrow IPC format puts a buffer's uncompressed length in front of it, as an `int64`, or -1 if the buffer isn't
//! compressed. On 32-bit targets, arrow-ipc 59 writes that length with 4 bytes, and nothing can read the batch
//! (<https://github.com/apache/arrow-rs/issues/10986>, fixed in 60). So arrow-ipc leaves the buffers plain there, and
//! they are compressed here. With Arrow 60, this file and its dependencies go.

use arrow_ipc::writer::{
    DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, write_message,
};
use arrow_ipc::{
    BodyCompressionArgs, BodyCompressionMethod, Buffer, CompressionType, FieldNode, MessageArgs, MessageHeader,
    RecordBatchArgs, root_as_message,
};
use flatbuffers::FlatBufferBuilder;

use super::{RecordBatch, Result};
use crate::FormatError;

/// The format wants buffers to start at multiples of 8 bytes, and recommends 64.
const ALIGNMENT: usize = 64;
/// In place of the length: the buffer isn't compressed.
const PLAIN: i64 = -1;

/// Writes `batch` as the next message of an IPC stream, with zstd-compressed buffers. A head has no dictionaries.
pub(super) fn write(out: &mut Vec<u8>, batch: &RecordBatch) -> Result<()> {
    write_message(out, compressed(&plain(batch)?)?, &IpcWriteOptions::default())?;
    Ok(())
}

/// The message of a record batch as arrow-ipc writes it, not compressed.
fn plain(batch: &RecordBatch) -> Result<EncodedData> {
    let (mut dictionaries, options) = (DictionaryTracker::new(true), IpcWriteOptions::default());
    let generator = IpcDataGenerator::default();
    Ok(generator.encode(batch, &mut dictionaries, &options, &mut IpcWriteContext::default())?.1)
}

/// The message of a record batch with its buffers compressed.
fn compressed(plain: &EncodedData) -> Result<EncodedData> {
    let invalid = || FormatError::new("not the message of a record batch");
    let message = root_as_message(&plain.ipc_message).map_err(|_| invalid())?;
    let batch = message.header_as_record_batch().ok_or_else(invalid)?;
    let mut body = vec![];
    let mut buffers = vec![];
    for buffer in batch.buffers().into_iter().flatten() {
        let offset = usize::try_from(buffer.offset()).map_err(|_| invalid())?;
        let length = usize::try_from(buffer.length()).map_err(|_| invalid())?;
        let start = body.len();
        append_buffer(&mut body, plain.arrow_data.get(offset..offset + length).ok_or_else(invalid)?)?;
        buffers.push(Buffer::new(int64(start), int64(body.len() - start)));
        body.resize(body.len().next_multiple_of(ALIGNMENT), 0);
    }
    let nodes: Vec<FieldNode> = batch.nodes().into_iter().flatten().copied().collect();

    let mut fbb = FlatBufferBuilder::new();
    let compression = BodyCompressionArgs { codec: CompressionType::ZSTD, method: BodyCompressionMethod::BUFFER };
    let header = RecordBatchArgs {
        length: batch.length(),
        nodes: Some(fbb.create_vector(&nodes)),
        buffers: Some(fbb.create_vector(&buffers)),
        compression: Some(arrow_ipc::BodyCompression::create(&mut fbb, &compression)),
        variadicBufferCounts: None,
    };
    let message = MessageArgs {
        version: message.version(),
        header_type: MessageHeader::RecordBatch,
        header: Some(arrow_ipc::RecordBatch::create(&mut fbb, &header).as_union_value()),
        bodyLength: int64(body.len()),
        custom_metadata: None,
    };
    let message = arrow_ipc::Message::create(&mut fbb, &message);
    fbb.finish(message, None);
    Ok(EncodedData { ipc_message: fbb.finished_data().to_vec(), arrow_data: body })
}

/// Appends a buffer: its length and the zstd frame, or itself if the frame isn't shorter. An empty one has no bytes.
fn append_buffer(body: &mut Vec<u8>, buffer: &[u8]) -> Result<()> {
    if buffer.is_empty() {
        return Ok(());
    }
    let frame = zstd::bulk::compress(buffer, zstd::DEFAULT_COMPRESSION_LEVEL)
        .map_err(|e| FormatError::new(format!("compressing a head: {e}")))?;
    let (length, bytes) = if frame.len() < buffer.len() { (int64(buffer.len()), &*frame) } else { (PLAIN, buffer) };
    body.extend_from_slice(&length.to_le_bytes());
    body.extend_from_slice(bytes);
    Ok(())
}

fn int64(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, BinaryArray, Int64Array, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_ipc::writer::StreamWriter;

    use super::*;

    fn stream(batch: &RecordBatch) -> Vec<u8> {
        let mut w = StreamWriter::try_new(vec![], &batch.schema()).unwrap();
        write(w.get_mut(), batch).unwrap();
        w.into_inner().unwrap()
    }

    /// The buffers of the stream's batch: whether each is empty, plain, or compressed.
    fn buffers(batch: &RecordBatch) -> Vec<&'static str> {
        let encoded = compressed(&plain(batch).unwrap()).unwrap();
        let message = root_as_message(&encoded.ipc_message).unwrap();
        let buffers = message.header_as_record_batch().unwrap().buffers().unwrap();
        let kind = |b: &Buffer| {
            let start = usize::try_from(b.offset()).unwrap();
            match encoded.arrow_data[start..].first_chunk::<8>().map(|n| i64::from_le_bytes(*n)) {
                _ if b.length() == 0 => "empty",
                Some(PLAIN) => "plain",
                _ => "compressed",
            }
        };
        buffers.iter().map(kind).collect()
    }

    /// arrow-ipc reads what a WebAssembly writer writes, whichever way a buffer is stored.
    #[test]
    fn arrow_ipc_reads_the_batch() {
        let numbers: Int64Array = (0..1000).map(|n| (n % 7 != 0).then_some(n % 10)).collect();
        let batch = RecordBatch::try_from_iter([
            ("numbers", Arc::new(numbers) as ArrayRef),
            ("short", Arc::new(StringArray::from_iter_values((0..1000).map(|n| if n == 0 { "a" } else { "" })))),
            ("none", Arc::new(BinaryArray::from_iter_values(vec![b""; 1000]))),
        ])
        .unwrap();
        // Validity and values, then validity, offsets, and bytes of the others.
        let kinds = ["compressed", "compressed", "empty", "compressed", "plain", "empty", "compressed", "empty"];
        assert_eq!(buffers(&batch), kinds);
        let bytes = stream(&batch);
        assert!(bytes.len() < batch.get_array_memory_size() / 4, "{} bytes", bytes.len());
        for batch in [batch.slice(0, 0), batch.slice(3, 1), batch] {
            let read = StreamReader::try_new(Cursor::new(stream(&batch)), None).unwrap();
            assert_eq!(read.map(|b| b.unwrap()).collect::<Vec<_>>(), [batch]);
        }
    }
}
