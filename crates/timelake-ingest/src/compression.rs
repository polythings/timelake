//! Reading what was compressed: the body of a request, or the message in an envelope.

use std::io::{self, Read};

use crate::config::Compression;

/// The largest zstd window, 8 MiB: what RFC 9659 allows in HTTP. It is memory outside the limits.
const ZSTD_WINDOW_LOG: u32 = 23;

/// Reads `bytes` as they were before. How many that are is up to the reader to limit.
pub(crate) fn reader(compression: Compression, bytes: &[u8]) -> io::Result<Box<dyn Read + '_>> {
    Ok(match compression {
        Compression::None => Box::new(bytes),
        Compression::Gzip => Box::new(flate2::read::MultiGzDecoder::new(bytes)),
        Compression::Zstd => {
            let mut decoder = zstd::Decoder::new(bytes)?;
            decoder.window_log_max(ZSTD_WINDOW_LOG)?;
            Box::new(decoder)
        }
    })
}
