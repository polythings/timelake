//! Reading an Arrow IPC stream from outside. Its lengths are the sender's claims, and Arrow's
//! reader allocates what they say before it finds that the data isn't there: four bytes can ask
//! for 2 GiB. So the stream is walked first, and is read only if every length fits.

use std::fmt;
use std::io::{self, Read};
use std::panic::catch_unwind;

use flatbuffers::VerifierOptions;
use lz4_flex::frame::FrameDecoder;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::ipc::reader::StreamReader;
use timelake::arrow::ipc::{self, CompressionType, root_as_message_with_opts};

use crate::error::panic_message;
use crate::memory::Budget;

/// What comes before a message's length since Arrow 0.15.
const CONTINUATION: [u8; 4] = [0xff; 4];
/// The length of a buffer in a compressed message that isn't compressed itself.
const NOT_COMPRESSED: i64 = -1;

/// The batches of the stream `body`. Errs if it isn't one, or takes more than `budget` in memory.
pub(super) fn read(body: &[u8], budget: &mut Budget) -> Result<Vec<RecordBatch>, String> {
    check(body, budget)?;
    // The reader panics on much that isn't a length: a field without a type, or a list without
    // items. That is the sender's mistake, and leaves nothing behind.
    let read = catch_unwind(|| StreamReader::try_new(body, None).and_then(Iterator::collect));
    read.map_err(|panic| broken(panic_message(&*panic)))?.map_err(broken)
}

fn broken(why: impl fmt::Display) -> String {
    format!("not an Arrow IPC stream: {why}")
}

/// Walks the messages of `stream`, and errs on a length that isn't in it.
fn check(mut stream: &[u8], budget: &mut Budget) -> Result<(), String> {
    while let Some((metadata, rest)) = next_message(stream)? {
        // A copy is aligned, as the verifier asks for.
        let metadata = &metadata.to_vec()[..];
        // Tables and texts may be used several times, so a small schema can have a million columns.
        let most = metadata.len().saturating_mul(4).saturating_add(1024);
        let options = VerifierOptions { max_apparent_size: most, ..VerifierOptions::default() };
        let message = root_as_message_with_opts(&options, metadata).map_err(broken)?;
        let body = usize::try_from(message.bodyLength()).ok().and_then(|n| rest.split_at_checked(n));
        let (body, rest) = body.ok_or_else(cut_short)?;
        let dictionary = message.header_as_dictionary_batch().and_then(|d| d.data());
        if let Some(batch) = message.header_as_record_batch().or(dictionary) {
            check_buffers(&batch, body, budget)?;
        }
        stream = rest;
    }
    Ok(())
}

fn cut_short() -> String {
    broken("a message goes on after the end")
}

/// A message's metadata, and what follows it in the stream.
type Message<'s> = (&'s [u8], &'s [u8]);

/// The next message, or `None` at the end of the stream.
fn next_message(stream: &[u8]) -> Result<Option<Message<'_>>, String> {
    let Some((mut length, mut rest)) = stream.split_first_chunk() else { return Ok(None) };
    if *length == CONTINUATION {
        (length, rest) = rest.split_first_chunk().ok_or_else(cut_short)?;
    }
    match usize::try_from(i32::from_le_bytes(*length)) {
        Ok(0) => Ok(None),
        length => {
            let message = length.ok().and_then(|n| rest.split_at_checked(n));
            message.map(Some).ok_or_else(cut_short)
        }
    }
}

/// Counts the buffers of `batch`, which are in `body`, as they are once decompressed.
fn check_buffers(batch: &ipc::RecordBatch<'_>, body: &[u8], budget: &mut Budget) -> Result<(), String> {
    let codec = batch.compression().map(|c| c.codec());
    for buffer in batch.buffers().into_iter().flatten() {
        let (start, length) = (usize::try_from(buffer.offset()), usize::try_from(buffer.length()));
        let bytes = start.ok().zip(length.ok()).and_then(|(start, n)| body.get(start..)?.get(..n));
        let bytes = bytes.ok_or_else(|| broken("a buffer is outside its message"))?;
        match codec {
            Some(codec) if !bytes.is_empty() => check_compressed(bytes, codec, budget)?,
            // Buffers may overlap, and each is copied if it isn't aligned.
            _ => budget.take(bytes.len())?,
        }
    }
    Ok(())
}

/// Counts a compressed buffer: its length, then the data.
fn check_compressed(buffer: &[u8], codec: CompressionType, budget: &mut Budget) -> Result<(), String> {
    let (length, data) = buffer.split_first_chunk().ok_or_else(|| broken("a compressed buffer has no length"))?;
    let length = match i64::from_le_bytes(*length) {
        NOT_COMPRESSED => return budget.take(data.len()),
        length => u64::try_from(length).map_err(|_| broken("a compressed buffer has a negative length"))?,
    };
    budget.take(usize::try_from(length).unwrap_or(usize::MAX))?;
    // The reader stops zstd at this length, but goes on to the end of an LZ4 frame.
    if codec == CompressionType::LZ4_FRAME && length > 0 {
        let mut frame = FrameDecoder::new(data).take(length + 1);
        let found = io::copy(&mut frame, &mut io::sink()).map_err(broken)?;
        if found != length {
            return Err(broken("a compressed buffer doesn't have the length it gives"));
        }
    }
    Ok(())
}
