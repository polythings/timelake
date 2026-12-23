//! Parquet footers (with their page indexes) of data files, through the lake's cache: decoded for scans, encoded for
//! the head that carries them (spec 7, P2). The encoding is `timelake_format::footer`'s.

use bytes::Bytes;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use timelake_format::footer::{self, PREFETCH};

use crate::error::Result;
use crate::lake::Lake;

/// The footer of the data file at `uri`, of `size` bytes, from the lake's cache or the store: first the file's last
/// `prefetch` bytes ([`PREFETCH`] unless given), then the rest of a larger footer.
pub(crate) async fn read(lake: &Lake, uri: &str, size: u64, prefetch: Option<usize>) -> Result<ParquetMetaData> {
    let cache = &lake.caches().footers;
    if let Some(bytes) = cache.get(uri) {
        match footer::decode(&bytes, PageIndexPolicy::Optional) {
            Ok(metadata) => return Ok(metadata),
            // The file itself still has it.
            Err(_) => cache.remove(uri),
        }
    }
    let metadata = fetch(lake, uri, size, prefetch).await?;
    // Only the next scan needs the encoded footer: this one reads the file without it.
    if let Ok(bytes) = footer::encode(&metadata) {
        cache.insert(uri.to_string(), bytes.into());
    }
    Ok(metadata)
}

/// Like [`read`], as a head carries it.
pub(crate) async fn encoded(lake: &Lake, uri: &str, size: u64) -> Result<Bytes> {
    let cache = &lake.caches().footers;
    if let Some(bytes) = cache.get(uri) {
        return Ok(bytes);
    }
    let bytes = Bytes::from(footer::encode(&fetch(lake, uri, size, None).await?)?);
    cache.insert(uri.to_string(), bytes.clone());
    Ok(bytes)
}

async fn fetch(lake: &Lake, uri: &str, size: u64, prefetch: Option<usize>) -> Result<ParquetMetaData> {
    let mut reader = lake.storage().parquet_file(uri, size)?;
    let prefetch = prefetch.unwrap_or(usize::try_from(PREFETCH).expect("64 KiB fits a usize"));
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_prefetch_hint(Some(prefetch))
        .load_and_finish(&mut reader, size)
        .await?;
    Ok(metadata)
}
