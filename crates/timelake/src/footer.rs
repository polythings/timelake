//! Parquet footers (with their page indexes) of data files, through the lake's cache: decoded for scans, encoded for
//! the head that carries them (spec 7, P2). The encoding is `timelake_format::footer`'s.
//!
//! A footer is in the cache once. It comes encoded from a head, and stays so until a scan needs it: a decoded footer
//! takes several times the memory, and most of a head's footers aren't read by a query.

use std::sync::Arc;

use bytes::Bytes;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use timelake_format::footer::{self, PREFETCH};

use crate::cache::MetadataFile;
use crate::error::Result;
use crate::lake::Lake;

/// The footer of the data file at `uri`, of `size` bytes, from the lake's cache or the store: first the file's last
/// `prefetch` bytes ([`PREFETCH`] unless given), then the rest of a larger footer.
pub(crate) async fn read(lake: &Lake, uri: &str, size: u64, prefetch: Option<usize>) -> Result<Arc<ParquetMetaData>> {
    let decoded = match lake.caches().metadata.get(uri) {
        Some(MetadataFile::Footer(metadata)) => return Ok(metadata),
        // One that can't be decoded is still in the file.
        Some(MetadataFile::EncodedFooter(bytes)) => footer::decode(&bytes, PageIndexPolicy::Optional).ok(),
        _ => None,
    };
    let metadata = Arc::new(match decoded {
        Some(metadata) => metadata,
        None => fetch(lake, uri, size, prefetch).await?,
    });
    lake.caches().metadata.insert(uri.to_string(), MetadataFile::Footer(metadata.clone()));
    Ok(metadata)
}

/// The footer of the data file at `uri`, of `size` bytes, as a head carries it.
pub(crate) async fn encoded(lake: &Lake, uri: &str, size: u64) -> Result<Bytes> {
    match lake.caches().metadata.get(uri) {
        Some(MetadataFile::EncodedFooter(bytes)) => Ok(bytes),
        Some(MetadataFile::Footer(metadata)) => encode(&metadata),
        _ => {
            let bytes = encode(&fetch(lake, uri, size, None).await?)?;
            keep_encoded(lake, uri.to_string(), bytes.clone());
            Ok(bytes)
        }
    }
}

/// Puts a footer a head carried, or one read for a head, in the cache, unless it is there already.
pub(crate) fn keep_encoded(lake: &Lake, uri: String, bytes: Bytes) {
    let cache = &lake.caches().metadata;
    if cache.peek(&uri).is_none() {
        cache.insert(uri, MetadataFile::EncodedFooter(bytes));
    }
}

/// `metadata` as a head carries it, in a buffer of just its size: the one it is written to has spare capacity, which the
/// cache would hold without counting it.
fn encode(metadata: &ParquetMetaData) -> Result<Bytes> {
    Ok(footer::encode(metadata)?.into_boxed_slice().into())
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
