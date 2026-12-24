//! Reading the Parquet footers the head carries (spec 7, P2) from the store, through the lake's
//! cache. The encoding is `timelake_format::footer`'s.

use bytes::Bytes;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use timelake_format::footer::{self, PREFETCH};

use crate::error::Result;
use crate::lake::Lake;

/// A footer with its page index takes up to about this share of a data file: 1/250 of the industrial benchmark's
/// compacted files, whose million-row row groups have a hundred pages a column.
const FOOTER_SHARE: u64 = 128;
/// The most read from the end of a file before its footer's length is known.
const MAX_PREFETCH: u64 = 512 << 10;

/// The footer of the data file at `uri`, of `size` bytes, from the lake's cache or the store: first the file's last
/// `prefetch` bytes, then the rest of a larger footer. Unless given, `prefetch` grows with the file, so that one request
/// is usually enough.
pub(crate) async fn read(lake: &Lake, uri: &str, size: u64, prefetch: Option<usize>) -> Result<Bytes> {
    if let Some(bytes) = lake.caches().footers.get(uri) {
        return Ok(bytes);
    }
    let storage = lake.storage();
    let mut reader = storage.parquet_footer(uri, size)?;
    let expected = (size / FOOTER_SHARE).clamp(PREFETCH, MAX_PREFETCH);
    let prefetch = prefetch.unwrap_or(usize::try_from(expected).expect("512 KiB fits a usize"));
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_prefetch_hint(Some(prefetch))
        .load_and_finish(&mut reader, size)
        .await?;
    let bytes = Bytes::from(footer::encode(&metadata)?);
    lake.caches().footers.insert(uri.to_string(), bytes.clone());
    Ok(bytes)
}
