//! Arrow streams that are short, and take long or much memory to read. No writer makes them, so
//! their messages are put together here.

use std::sync::Arc;

use flatbuffers::FlatBufferBuilder;
use timelake::arrow::array::{ArrayRef, DictionaryArray, Int32Array, RecordBatch, StringArray};
use timelake::arrow::datatypes::{DataType, Field, Int32Type, Schema};
use timelake::arrow::ipc::writer::{DictionaryHandling, IpcWriteOptions, StreamWriter};
use timelake::arrow::ipc::{
    self, BodyCompression, BodyCompressionArgs, CompressionType, FieldNode, Message, MessageArgs, MessageHeader,
    MetadataVersion, RecordBatchArgs,
};

/// A stream with one row of `columns` without values. Their two buffers each are at `buffers` in
/// `body`, by offset and length.
fn stream(codec: CompressionType, columns: usize, buffers: &[(usize, usize)], mut body: Vec<u8>) -> Vec<u8> {
    let number = |n: usize| i64::try_from(n).unwrap();
    let mut b = FlatBufferBuilder::new();
    let nodes = b.create_vector(&vec![FieldNode::new(1, 0); columns]);
    let buffers: Vec<_> = buffers.iter().map(|(start, n)| ipc::Buffer::new(number(*start), number(*n))).collect();
    let buffers = b.create_vector(&buffers);
    let compression = BodyCompressionArgs { codec, ..BodyCompressionArgs::default() };
    let compression = BodyCompression::create(&mut b, &compression);
    let batch = RecordBatchArgs {
        length: 1,
        nodes: Some(nodes),
        buffers: Some(buffers),
        compression: Some(compression),
        variadicBufferCounts: None,
    };
    let batch = ipc::RecordBatch::create(&mut b, &batch);
    body.resize(body.len().next_multiple_of(8), 0);
    let message = MessageArgs {
        version: MetadataVersion::V5,
        header_type: MessageHeader::RecordBatch,
        header: Some(batch.as_union_value()),
        bodyLength: number(body.len()),
        custom_metadata: None,
    };
    let message = Message::create(&mut b, &message);
    b.finish(message, None);
    let mut metadata = b.finished_data().to_vec();
    metadata.resize(metadata.len().next_multiple_of(8), 0);

    let fields: Vec<_> = (0..columns).map(|c| Field::new(format!("c{c}"), DataType::Boolean, true)).collect();
    let schema = StreamWriter::try_new(vec![], &Schema::new(fields)).unwrap().get_ref().clone();
    let length = i32::try_from(metadata.len()).unwrap().to_le_bytes();
    [&schema, &[0xff; 4][..], &length, &metadata, &body].concat()
}

/// One byte in an LZ4 frame whose blocks may have 4 MiB, which the decoder clears for it.
fn lz4() -> Vec<u8> {
    use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};
    let info = FrameInfo::new().block_size(BlockSize::Max4MB).block_mode(BlockMode::Independent);
    let mut header = FrameEncoder::with_frame_info(info, vec![]);
    std::io::Write::write_all(&mut header, b"x").unwrap();
    let header = header.finish().unwrap()[..7].to_vec();
    // The length once decompressed, the header, a block of two bytes, and the end.
    [&1_i64.to_le_bytes()[..], &header, &[2, 0, 0, 0, 0x10, b'x'], &[0; 4]].concat()
}

/// Many short LZ4 buffers.
pub(crate) fn short_frames() -> Vec<u8> {
    let (one, columns) = (lz4(), 1_500);
    let buffers: Vec<_> = (0..2 * columns).map(|i| (i * one.len(), one.len())).collect();
    stream(CompressionType::LZ4_FRAME, columns, &buffers, one.repeat(2 * columns))
}

/// One zstd frame of a million empty blocks, which every buffer refers to.
pub(crate) fn one_frame_for_all() -> Vec<u8> {
    let mut frame = [&1_i64.to_le_bytes()[..], &[0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x58]].concat();
    frame.extend([0; 3].repeat(1_000_000));
    // The last block, with one byte.
    frame.extend([(1 << 3) | 1, 0, 0, b'x']);
    let columns = 1_000;
    stream(CompressionType::ZSTD, columns, &vec![(0, frame.len()); 2 * columns], frame)
}

/// A dictionary of 1 MB that gets another short value for each of the batches, which all keep it
/// as it was for them.
pub(crate) fn growing_dictionary() -> Vec<u8> {
    let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
    let mut values = vec!["x".repeat(1_000_000)];
    let mut writer = None;
    for i in 0..400 {
        values.push(format!("{i}"));
        let device = DictionaryArray::new(Int32Array::from(vec![i]), Arc::new(StringArray::from(values.clone())));
        let batch = RecordBatch::try_from_iter([("device", Arc::new(device) as ArrayRef)]).unwrap();
        let new = || StreamWriter::try_new_with_options(vec![], &batch.schema(), options.clone()).unwrap();
        writer.get_or_insert_with(new).write(&batch).unwrap();
    }
    writer.unwrap().into_inner().unwrap()
}

/// A dictionary sent again and again, which the reader looks for in all columns each time.
pub(crate) fn many_dictionaries() -> Vec<u8> {
    let device: DictionaryArray<Int32Type> = ["a"].into_iter().collect();
    let batch = RecordBatch::try_from_iter([("device", Arc::new(device) as ArrayRef)]).unwrap();
    let (mut only_schema, mut whole) = (vec![], vec![]);
    drop(StreamWriter::try_new(&mut only_schema, &batch.schema()).unwrap());
    StreamWriter::try_new(&mut whole, &batch.schema()).unwrap().write(&batch).unwrap();
    let dictionary = &whole[only_schema.len()..][..message_length(&whole[only_schema.len()..])];

    let mut fields = vec![batch.schema().field(0).clone()];
    fields.extend((0..40_000).map(|c| Field::new(format!("{c}"), DataType::Null, true)));
    let mut stream = StreamWriter::try_new(vec![], &Schema::new(fields)).unwrap().get_ref().clone();
    stream.extend(dictionary.repeat(3_000));
    stream
}

/// Bytes of the first message in `stream`, with its body.
fn message_length(stream: &[u8]) -> usize {
    let metadata = usize::try_from(i32::from_le_bytes(stream[4..8].try_into().unwrap())).unwrap();
    let message = ipc::root_as_message(&stream[8..8 + metadata]).unwrap();
    8 + metadata + usize::try_from(message.bodyLength()).unwrap()
}
