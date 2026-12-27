//! Reading what was compressed: the body of a request, a message, or the one in its envelope.

use std::io::{self, Read};

use crate::config::Compression;
use crate::memory::{Budget, Limited};

/// The largest zstd window, 8 MiB: what RFC 9659 allows in HTTP. It is memory outside the limits.
const ZSTD_WINDOW_LOG: u32 = 23;

/// How compressed data begins. Neither JSON nor line protocol does, since this isn't UTF-8, nor an Arrow stream, whose
/// first four bytes are -1 or a multiple of 8.
const BEGINNINGS: [(Compression, &[u8]); 2] =
    [(Compression::Gzip, &[0x1f, 0x8b]), (Compression::Zstd, &[0x28, 0xb5, 0x2f, 0xfd])];

/// How `bytes` are compressed, by how they begin.
pub(crate) fn of(bytes: &[u8]) -> Compression {
    let begins = |(_, beginning): &&(Compression, &[u8])| bytes.starts_with(beginning);
    BEGINNINGS.iter().find(begins).map_or(Compression::None, |(compression, _)| *compression)
}

/// `bytes` as they were before, which count in `budget`. `None` if they aren't compressed.
pub(crate) fn unpacked(compression: Compression, bytes: &[u8], budget: &mut Budget) -> Result<Option<Vec<u8>>, String> {
    let compression = if compression == Compression::Auto { of(bytes) } else { compression };
    if compression == Compression::None {
        return Ok(None);
    }
    let mut out = Limited::new(budget);
    let read = reader(compression, bytes).and_then(|mut reader| io::copy(&mut reader, &mut out));
    match (read, out.over) {
        (Ok(_), _) => Ok(Some(out.text)),
        (Err(_), Some(why)) => Err(format!("can't be decompressed: {why}")),
        (Err(e), None) => Err(format!("can't be decompressed: {e}")),
    }
}

/// Reads `bytes` as they were before. How many that are is up to the reader to limit.
pub(crate) fn reader(compression: Compression, bytes: &[u8]) -> io::Result<Box<dyn Read + '_>> {
    Ok(match compression {
        Compression::Auto => return reader(of(bytes), bytes),
        Compression::None => Box::new(bytes),
        Compression::Gzip => Box::new(flate2::read::MultiGzDecoder::new(bytes)),
        Compression::Zstd => {
            let mut decoder = zstd::Decoder::new(bytes)?;
            decoder.window_log_max(ZSTD_WINDOW_LOG)?;
            Box::new(decoder)
        }
    })
}
