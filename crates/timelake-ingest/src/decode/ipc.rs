//! Reading an Arrow IPC stream from outside. Its lengths are the sender's claims, and Arrow's
//! reader allocates what they say before it finds that the data isn't there: four bytes can ask
//! for 2 GiB. So the stream is walked first, and is read only if every length fits.

use std::collections::{HashMap, HashSet};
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
/// Memory that may be cleared for the LZ4 buffers of a stream: 2,048 with blocks of up to 4 MiB, as
/// some senders have them.
const MOST_CLEARED: usize = 8 << 30;
/// Fields that may be looked at to find those of the dictionaries: 10,000 columns can have as many
/// dictionaries.
const MOST_LOOKED_AT: usize = 100_000_000;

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
    let mut found = Found::default();
    while let Some((metadata, rest)) = next_message(stream)? {
        // A copy is aligned, as the verifier asks for.
        let metadata = &metadata.to_vec()[..];
        // Tables and texts may be used several times, so a small schema can have a million columns.
        let most = metadata.len().saturating_mul(4).saturating_add(1024);
        let options = VerifierOptions { max_apparent_size: most, ..VerifierOptions::default() };
        let message = root_as_message_with_opts(&options, metadata).map_err(broken)?;
        let body = usize::try_from(message.bodyLength()).ok().and_then(|n| rest.split_at_checked(n));
        let (body, rest) = body.ok_or_else(cut_short)?;
        if let Some(schema) = message.header_as_schema() {
            found.fields += schema.fields().into_iter().flatten().map(|f| found.nested.field(f, 1)).sum::<usize>();
        } else if let Some(batch) = message.header_as_record_batch() {
            budget.take(found.buffers(&batch, body)?)?;
        } else if let Some(dictionary) = message.header_as_dictionary_batch() {
            budget.take(found.dictionary(&dictionary, body)?)?;
        }
        stream = rest;
    }
    // Last, since this takes the longest.
    found.frames.into_iter().try_for_each(|(frame, length)| check_frame(frame, length))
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

/// What the messages of a stream had so far.
#[derive(Debug, Default)]
struct Found<'s> {
    /// How many fields the reader goes through to find those of a dictionary.
    fields: usize,
    looked_at: usize,
    /// Dictionaries whose values have values in them.
    nested: Nested,
    /// Bytes that each dictionary takes.
    dictionaries: HashMap<i64, usize>,
    /// LZ4 frames, and how long their data has to be.
    frames: Vec<(&'s [u8], u64)>,
    /// Memory that the reader clears for them.
    cleared: usize,
}

impl<'s> Found<'s> {
    /// Bytes that the buffers of `batch`, which are in `body`, take once they are decompressed.
    fn buffers(&mut self, batch: &ipc::RecordBatch<'_>, body: &'s [u8]) -> Result<usize, String> {
        let codec = batch.compression().map(|c| c.codec());
        let (mut size, mut compressed) = (0_usize, 0);
        for buffer in batch.buffers().into_iter().flatten() {
            let (start, length) = (usize::try_from(buffer.offset()), usize::try_from(buffer.length()));
            let bytes = start.ok().zip(length.ok()).and_then(|(start, n)| body.get(start..)?.get(..n));
            let bytes = bytes.ok_or_else(|| broken("a buffer is outside its message"))?;
            size = size.saturating_add(match codec {
                Some(codec) if !bytes.is_empty() => {
                    compressed += bytes.len();
                    // The time this takes would have nothing to do with the length of the stream.
                    if compressed > body.len() {
                        return Err(broken("compressed buffers overlap"));
                    }
                    self.compressed(bytes, codec)?
                }
                // These may overlap, and each is copied if it isn't aligned.
                _ => bytes.len(),
            });
        }
        Ok(size)
    }

    /// Bytes that a compressed buffer takes: it is a length, then the data.
    fn compressed(&mut self, buffer: &'s [u8], codec: CompressionType) -> Result<usize, String> {
        let (length, data) = buffer.split_first_chunk().ok_or_else(|| broken("a compressed buffer has no length"))?;
        let length = match i64::from_le_bytes(*length) {
            NOT_COMPRESSED => return Ok(data.len()),
            length => u64::try_from(length).map_err(|_| broken("a compressed buffer has a negative length"))?,
        };
        // The reader stops zstd at this length, but goes on to the end of an LZ4 frame.
        if codec == CompressionType::LZ4_FRAME && length > 0 {
            self.cleared += largest_block(data);
            if self.cleared > MOST_CLEARED {
                return Err("it has too many LZ4 buffers for their block size; send smaller batches".into());
            }
            self.frames.push((data, length));
        }
        Ok(usize::try_from(length).unwrap_or(usize::MAX))
    }

    /// Bytes that a dictionary, or a part added to one, takes from here on.
    fn dictionary(&mut self, message: &ipc::DictionaryBatch<'_>, body: &'s [u8]) -> Result<usize, String> {
        self.looked_at = self.looked_at.saturating_add(self.fields);
        if self.looked_at > MOST_LOOKED_AT {
            return Err("it has too many dictionaries for its number of columns; send smaller batches".into());
        }
        let (id, values) = (message.id(), message.data().ok_or_else(|| broken("a dictionary has no values"))?);
        let rows = values.nodes().into_iter().flatten().map(|n| usize::try_from(n.length()).unwrap_or(usize::MAX));
        // A part without nulls gets a bitmap if another one has some.
        let bitmap = rows.fold(0, usize::saturating_add).div_ceil(8);
        let mut size = self.buffers(&values, body)?.saturating_add(bitmap);
        if message.isDelta() {
            if self.nested.0.contains(&id) {
                return Err("it adds to a dictionary of structs or lists; send the whole dictionary again".into());
            }
            // The reader copies both parts into a new dictionary. Batches before this one keep theirs.
            size = size.saturating_add(self.dictionaries.get(&id).copied().unwrap_or(0));
        }
        self.dictionaries.insert(id, size);
        Ok(size)
    }
}

/// The dictionaries of a schema whose values have values in them.
#[derive(Debug, Default)]
struct Nested(HashSet<i64>);

impl Nested {
    /// How many fields the reader copies to look at `field`, which is at this `depth`, and at those in it.
    fn field(&mut self, field: ipc::Field<'_>, depth: usize) -> usize {
        let children = field.children().into_iter().flatten();
        let inside: usize = children.map(|child| self.field(child, depth + 1)).sum();
        if let Some(dictionary) = field.dictionary()
            && inside > 0
        {
            self.0.insert(dictionary.id());
        }
        depth + inside
    }
}

/// The most that a block of an LZ4 frame may have. The decoder clears this much memory for each
/// frame, however short it is.
fn largest_block(frame: &[u8]) -> usize {
    match frame {
        [0x04, 0x22, 0x4d, 0x18, _, sizes, ..] if sizes & 0x40 != 0 => 1 << (8 + 2 * (sizes >> 4 & 7)),
        // Frames of the older format have the largest blocks.
        _ => 8 << 20,
    }
}

/// Errs unless `frame` has `length` bytes.
fn check_frame(frame: &[u8], length: u64) -> Result<(), String> {
    let mut data = FrameDecoder::new(frame).take(length + 1);
    match io::copy(&mut data, &mut io::sink()).map_err(broken)? {
        found if found == length => Ok(()),
        _ => Err(broken("a compressed buffer doesn't have the length it gives")),
    }
}
