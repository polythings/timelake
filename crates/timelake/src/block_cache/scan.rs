//! What one scan may put into the block cache (spec 22, #636).
//!
//! A scan that reads more than the cache holds would push out its own blocks before it needs them again, and those of
//! every other query. So each scan has a share of the budget. Once it is used up, the scan still reads the blocks that the
//! cache has, and fetches the others past it: only the bytes that it asked for, and without keeping them.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, OBJECT_STORE_COALESCE_DEFAULT,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    coalesce_ranges,
};

use super::{Cached, CachedStore, cacheable, is_immutable, slice};

/// The cached store for one scan.
#[derive(Debug)]
pub(crate) struct CachedForScan {
    store: Cached,
    /// How many bytes of blocks the scan may still use through the cache.
    left: AtomicU64,
}

impl CachedForScan {
    pub(crate) fn new(cache: Arc<CachedStore>) -> Self {
        let left = AtomicU64::new(cache.config.scan);
        Self { store: Cached(cache), left }
    }

    /// Takes `bytes` of the scan's share, if that much is left.
    fn take(&self, bytes: u64) -> bool {
        self.left.try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(bytes)).is_ok()
    }
}

impl CachedStore {
    /// The blocks that `ranges` lie in, each once, in order.
    pub(super) fn blocks_of(&self, ranges: &[Range<u64>]) -> Vec<u64> {
        let block = self.config.block;
        let mut blocks: Vec<u64> =
            ranges.iter().filter(|r| r.end > r.start).flat_map(|r| r.start / block..=(r.end - 1) / block).collect();
        blocks.sort_unstable();
        blocks.dedup();
        blocks
    }

    /// Whether all blocks that `range` lies in are in memory.
    fn has_in_memory(&self, location: &Path, range: &Range<u64>) -> bool {
        let memory = self.memory();
        self.blocks_of(std::slice::from_ref(range)).iter().all(|&block| memory.contains(location, block))
    }

    /// The bytes of `ranges`, from the blocks that are cached, and otherwise straight from the store.
    async fn read_past(&self, location: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        let info = self.info(location).await;
        let mut blocks = BTreeMap::new();
        let missing = self.read_memory(location, &self.blocks_of(ranges), &mut blocks);
        self.read_disk(location, info.as_ref(), missing, &mut blocks).await;
        let is_cached =
            |range: &Range<u64>| self.blocks_of(std::slice::from_ref(range)).iter().all(|b| blocks.contains_key(b));
        let wanted: Vec<Range<u64>> = ranges.iter().filter(|range| !is_cached(range)).cloned().collect();
        let fetch = |range: Range<u64>| self.fetch_past(location, range);
        let fetched = if wanted.is_empty() {
            vec![]
        } else {
            coalesce_ranges(&wanted, fetch, OBJECT_STORE_COALESCE_DEFAULT).await?
        };
        let mut fetched = fetched.into_iter();
        let bytes = |range: &Range<u64>| {
            if is_cached(range) {
                slice(&blocks, self.config.block, range.clone())
            } else {
                fetched.next().unwrap_or_default()
            }
        };
        Ok(ranges.iter().map(bytes).collect())
    }

    /// The bytes of `range` from the store, in requests of the configured size at most, sent at once.
    async fn fetch_past(&self, location: &Path, range: Range<u64>) -> object_store::Result<Bytes> {
        self.counters.bytes_fetched.fetch_add(range.end - range.start, Ordering::Relaxed);
        let most = if self.config.request == 0 { u64::MAX } else { self.config.request.max(self.config.block) };
        if range.end - range.start <= most {
            return self.inner.get_range(location, range).await;
        }
        let starts = (range.start..range.end).step_by(usize::try_from(most).unwrap_or(usize::MAX));
        let parts = starts.map(|start| self.inner.get_range(location, start..range.end.min(start + most)));
        Ok(futures::future::try_join_all(parts).await?.concat().into())
    }
}

impl fmt::Display for CachedForScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} for a scan", self.store)
    }
}

/// Reads of ranges, as scans send them, keep to the share. Everything else is as in [`Cached`].
#[async_trait]
impl ObjectStore for CachedForScan {
    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        let cache = &self.store.0;
        // The last block of a file is mostly shorter, but its size may not be known yet.
        let bytes = cache.blocks_of(ranges).len() as u64 * cache.config.block;
        if !is_immutable(location) || self.take(bytes) {
            return self.store.get_ranges(location, ranges).await;
        }
        cache.read_past(location, ranges).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let cache = &self.store.0;
        let range = match &options.range {
            Some(GetRange::Bounded(range)) if cacheable(location, &options) => range.clone(),
            _ => return self.store.get_opts(location, options).await,
        };
        let bytes = cache.blocks_of(std::slice::from_ref(&range)).len() as u64 * cache.config.block;
        if self.take(bytes) || cache.has_in_memory(location, &range) {
            return self.store.get_opts(location, options).await;
        }
        let result = cache.inner.get_opts(location, options).await?;
        cache.learn(location, &result.meta);
        cache.counters.bytes_fetched.fetch_add(result.range.end - result.range.start, Ordering::Relaxed);
        Ok(result)
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.store.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.store.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> object_store::Result<()> {
        self.store.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::CacheConfig;
    use super::*;
    use crate::testing::FaultyStore;

    const BLOCK: u64 = 16;

    /// A store with the files 0 to 9 of 40 bytes, two and a half blocks, each byte its place; and the cache, which has
    /// room for all of them.
    async fn ten_files(scan: u64) -> (Arc<FaultyStore>, Arc<CachedStore>) {
        let store = Arc::new(FaultyStore::default());
        for file in 0..10 {
            let bytes: Vec<u8> = (0..40).collect();
            store.put(&path(file), bytes.into()).await.unwrap();
        }
        let config = CacheConfig { block: BLOCK, request: 2 * BLOCK, memory: 1 << 20, scan, disk: None };
        let cache = Arc::new(CachedStore::new(store.clone(), "memory://".into(), config));
        (store, cache)
    }

    fn path(file: usize) -> Path {
        Path::from(format!("data/{file}.parquet"))
    }

    /// Reads the end of each file and then two ranges of it, as a scan does, and returns the requests that took.
    async fn scan_all(store: &FaultyStore, scan: &CachedForScan) -> usize {
        let before = store.gets();
        for file in 0..10 {
            assert_eq!(scan.get_range(&path(file), 36..40).await.unwrap(), &[36, 37, 38, 39][..]);
        }
        for file in 0..10 {
            let ranges = scan.get_ranges(&path(file), &[2..4, 30..34]).await.unwrap();
            assert_eq!(ranges, [&[2, 3][..], &[30, 31, 32, 33]], "file {file}");
        }
        store.gets() - before
    }

    #[tokio::test]
    async fn a_scan_keeps_no_more_than_its_share() {
        let (store, cache) = ten_files(7 * BLOCK).await;
        let first = scan_all(&store, &CachedForScan::new(cache.clone())).await;
        assert_eq!(first, 20, "the end of each file, and the rest of it in one request");
        assert_eq!(cache.memory().used, 7 * 8, "the ends of seven files");

        // What is cached is used, by a scan that has no share left as well.
        let again = scan_all(&store, &CachedForScan::new(cache.clone())).await;
        assert_eq!(again, 13);
        assert_eq!(cache.memory().used, 7 * 8);
        let (_, untouched) = ten_files(0).await;
        scan_all(&store, &CachedForScan::new(untouched.clone())).await;
        assert_eq!(untouched.memory().used, 0);
    }

    /// A response has a limited rate, so a long range past the cache is read by several requests at once.
    #[tokio::test]
    async fn a_long_range_past_the_cache_is_split() {
        let (store, cache) = ten_files(0).await;
        let before = store.gets();
        let ranges = CachedForScan::new(cache).get_ranges(&path(1), &[1..38, 39..40]).await.unwrap();
        assert_eq!(ranges, [(1..38).collect::<Vec<u8>>(), vec![39]]);
        assert_eq!(store.gets() - before, 2, "39 bytes in requests of at most 32");
    }

    #[tokio::test]
    async fn a_scan_that_fits_is_cached_whole() {
        let (store, cache) = ten_files(1 << 20).await;
        scan_all(&store, &CachedForScan::new(cache.clone())).await;
        assert_eq!(cache.memory().used, 10 * 40);
        assert_eq!(scan_all(&store, &CachedForScan::new(cache)).await, 0);
    }
}
