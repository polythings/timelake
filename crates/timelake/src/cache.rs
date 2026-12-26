//! In-process caches: immutable metadata files (manifest lists, manifests, last-value indexes,
//! Parquet footers) by path, and recently loaded table versions by name.

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use arrow::array::{Array, RecordBatch};
use bytes::Bytes;
use iceberg::spec::{DataFile, ManifestFile};
use object_store::UpdateVersion;
use parquet::file::metadata::ParquetMetaData;
use serde::Serialize;
use timelake_format::batch_ids::BatchIdRecord;

use crate::TableName;
use crate::flights::Flights;
use crate::footer::DecodedFooter;
use crate::table::{LiveEntry, Table, TableVersion};

/// The caches of one [`Lake`](crate::Lake).
#[derive(Debug)]
pub(crate) struct Caches {
    pub(crate) metadata: MetadataCache,
    /// Table versions this process loaded or committed (see `Lake::known`). Nothing in a lake's caches may hold the lake.
    pub(crate) tables: LruCache<TableName, Seen>,
    /// Heads (by URI) this process deleted and hasn't written since: not deleted again.
    pub(crate) deleted_heads: LruCache<String, ()>,
    /// Version hints (by URI) as this process last wrote them: the table's version, and that of the object.
    pub(crate) hints: LruCache<String, (u64, UpdateVersion)>,
    pub(crate) loading: Loading,
}

/// A table version that this process loaded or committed.
#[derive(Clone, Debug)]
pub(crate) struct Seen {
    /// When it was there.
    pub(crate) at: Instant,
    /// When the load or the commit began. A version that was committed later can be missing.
    pub(crate) asked: Instant,
    pub(crate) version: TableVersion,
}

/// What is being loaded into the [`Caches`]: tables that aren't there by name, and metadata files by path.
/// It holds a load, and with it the lake, only as long as somebody waits for it.
#[derive(Debug, Default)]
pub(crate) struct Loading {
    pub(crate) tables: Flights<TableName, Table>,
    pub(crate) manifest_lists: Flights<String, Arc<Vec<ManifestFile>>>,
    pub(crate) manifests: Flights<String, Arc<Vec<LiveEntry>>>,
    pub(crate) last_values: Flights<String, RecordBatch>,
    pub(crate) footers: Flights<String, Arc<ParquetMetaData>>,
}

/// How many tables' newest versions are kept.
const TABLES: u64 = 1024;

impl Caches {
    /// Caches that keep at most `metadata_bytes` of metadata files.
    pub(crate) fn new(metadata_bytes: u64) -> Self {
        Self {
            metadata: MetadataCache::new(metadata_bytes),
            tables: LruCache::new(TABLES),
            deleted_heads: LruCache::new(TABLES),
            hints: LruCache::new(TABLES),
            loading: Loading::default(),
        }
    }
}

/// How often table metadata (manifest lists, manifests, last-value indexes, Parquet footers) was in memory when it
/// was needed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct MetadataCacheStats {
    /// Lookups that found it.
    pub hits: u64,
    /// Lookups that didn't, so it was read from the store.
    pub misses: u64,
}

impl MetadataCacheStats {
    /// What was counted since `earlier`.
    #[must_use]
    pub fn since(&self, earlier: &Self) -> Self {
        Self { hits: self.hits.saturating_sub(earlier.hits), misses: self.misses.saturating_sub(earlier.misses) }
    }
}

/// A metadata file as the cache keeps it: cheap to clone.
#[derive(Clone, Debug)]
pub(crate) enum MetadataFile {
    ManifestList(Arc<Vec<ManifestFile>>),
    Manifest(Arc<Vec<LiveEntry>>),
    /// A last-value index with the columns that its file has.
    LastValues(RecordBatch),
    /// A last-value index as a head carries it: with the columns of the head's version of the table.
    HeadLastValues(RecordBatch),
    /// The batch ids of one append.
    BatchIds(Arc<HashSet<String>>),
    /// Those of expired snapshots.
    BatchIdRecord(Arc<BatchIdRecord>),
    /// A data file's footer as heads carry it (see `footer.rs`), which takes a fraction of a decoded one's memory.
    EncodedFooter(Bytes),
    /// A data file's footer as scans read it. Kept in place of the encoded one, not beside it.
    Footer(DecodedFooter),
}

/// What a manifest list's entry takes besides its path and partition bounds, in bytes.
const MANIFEST_FILE_BYTES: usize = 256;
/// What a manifest's entry takes besides its path and column statistics.
const DATA_FILE_BYTES: usize = 512;
/// What a column takes in one of a file's statistics: a count, and a bound.
const COUNT_BYTES: usize = 24;
const BOUND_BYTES: usize = 128;

/// What a batch id takes besides its text, in a set or in the record.
const BATCH_ID_BYTES: usize = 48;

impl MetadataFile {
    /// About how much memory it takes, in bytes.
    pub(crate) fn weight(&self) -> u64 {
        let bytes = match self {
            Self::ManifestList(files) => files.iter().map(manifest_file_bytes).sum(),
            Self::Manifest(entries) => entries.iter().map(|e| data_file_bytes(&e.data_file)).sum(),
            Self::LastValues(rows) | Self::HeadLastValues(rows) => rows.columns().iter().map(|c| column_bytes(c)).sum(),
            Self::BatchIds(ids) => ids.iter().map(|id| BATCH_ID_BYTES + id.len()).sum(),
            Self::BatchIdRecord(record) => record.len() * BATCH_ID_BYTES + record.id_bytes(),
            Self::EncodedFooter(bytes) => bytes.len(),
            Self::Footer(footer) => footer.weight(),
        };
        bytes as u64
    }
}

fn manifest_file_bytes(m: &ManifestFile) -> usize {
    let partitions = m.partitions.as_ref().map_or(0, Vec::len);
    MANIFEST_FILE_BYTES + m.manifest_path.len() + partitions * BOUND_BYTES
}

fn data_file_bytes(f: &DataFile) -> usize {
    let counts =
        f.column_sizes().len() + f.value_counts().len() + f.null_value_counts().len() + f.nan_value_counts().len();
    let bounds = f.lower_bounds().len() + f.upper_bounds().len();
    DATA_FILE_BYTES + f.file_path().len() + counts * COUNT_BYTES + bounds * BOUND_BYTES
}

/// The column's own part of its buffers: columns read from one message share an allocation.
fn column_bytes(column: &dyn Array) -> usize {
    column.to_data().get_slice_memory_size().unwrap_or_else(|_| column.get_array_memory_size())
}

/// Metadata files by path, in at most a budget of memory.
#[derive(Debug)]
pub(crate) struct MetadataCache {
    files: LruCache<String, MetadataFile>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl MetadataCache {
    fn new(bytes: u64) -> Self {
        Self { files: LruCache::new(bytes), hits: AtomicU64::new(0), misses: AtomicU64::new(0) }
    }

    pub(crate) fn stats(&self) -> MetadataCacheStats {
        MetadataCacheStats { hits: self.hits.load(Ordering::Relaxed), misses: self.misses.load(Ordering::Relaxed) }
    }

    /// The file at `path`, if it is in memory, counted as a hit or a miss.
    pub(crate) fn get(&self, path: &str) -> Option<MetadataFile> {
        let found = self.peek(path);
        if found.is_some() { &self.hits } else { &self.misses }.fetch_add(1, Ordering::Relaxed);
        found
    }

    /// Like [`Self::get`], but not counted.
    pub(crate) fn peek(&self, path: &str) -> Option<MetadataFile> {
        self.files.get(path)
    }

    /// The memory of the files kept, each weighed again.
    #[cfg(test)]
    pub(crate) fn weigh(&self) -> u64 {
        let state = self.files.lock();
        state.entries.iter().map(|(path, e)| path.len() as u64 + e.value.weight()).sum()
    }

    pub(crate) fn insert(&self, path: String, file: MetadataFile) {
        let weight = file.weight() + path.len() as u64;
        self.files.insert_weighing(path, file, weight);
    }
}

/// A map whose entries weigh at most `capacity` together: inserting past it evicts the least recently used ones.
#[derive(Debug)]
pub(crate) struct LruCache<K, V> {
    capacity: u64,
    state: Mutex<State<K, V>>,
}

#[derive(Debug)]
struct State<K, V> {
    entries: HashMap<K, Entry<V>>,
    /// Keys by when they were last used, the oldest first.
    order: BTreeMap<u64, K>,
    tick: u64,
    weight: u64,
}

#[derive(Debug)]
struct Entry<V> {
    value: V,
    weight: u64,
    used: u64,
}

impl<K: Eq + Hash + Clone, V: Clone> LruCache<K, V> {
    pub(crate) fn new(capacity: u64) -> Self {
        let state = State { entries: HashMap::new(), order: BTreeMap::new(), tick: 0, weight: 0 };
        Self { capacity, state: Mutex::new(state) }
    }

    pub(crate) fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let mut state = self.lock();
        let State { entries, order, tick, .. } = &mut *state;
        let entry = entries.get_mut(key)?;
        *tick += 1;
        if let Some(key) = order.remove(&entry.used) {
            order.insert(*tick, key);
        }
        entry.used = *tick;
        Some(entry.value.clone())
    }

    /// Inserts an entry of weight 1, so that the capacity is a number of entries.
    pub(crate) fn insert(&self, key: K, value: V) {
        self.insert_weighing(key, value, 1);
    }

    /// Inserts like [`Self::insert`], unless the cached value for `key` satisfies `keep`.
    pub(crate) fn insert_unless(&self, key: K, value: V, keep: impl FnOnce(&V) -> bool) {
        let mut state = self.lock();
        if state.entries.get(&key).is_none_or(|e| !keep(&e.value)) {
            state.insert(key, value, 1, self.capacity);
        }
    }

    /// Inserts an entry of weight `weight`. One heavier than the whole capacity isn't kept.
    fn insert_weighing(&self, key: K, value: V, weight: u64) {
        self.lock().insert(key, value, weight, self.capacity);
    }

    pub(crate) fn remove<Q>(&self, key: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.lock().remove(key);
    }

    fn lock(&self) -> MutexGuard<'_, State<K, V>> {
        // The state is consistent between statements, so a panic elsewhere doesn't poison it.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<K: Eq + Hash + Clone, V> State<K, V> {
    fn insert(&mut self, key: K, value: V, weight: u64, capacity: u64) {
        self.remove(&key);
        if weight > capacity {
            return;
        }
        while self.weight + weight > capacity
            && let Some((_, oldest)) = self.order.pop_first()
        {
            self.weight -= self.entries.remove(&oldest).map_or(0, |e| e.weight);
        }
        self.tick += 1;
        self.order.insert(self.tick, key.clone());
        self.entries.insert(key, Entry { value, weight, used: self.tick });
        self.weight += weight;
    }

    fn remove<Q>(&mut self, key: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&entry.used);
            self.weight -= entry.weight;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_the_least_recently_used_entry() {
        let c = LruCache::new(2);
        c.insert("a", 1);
        c.insert("b", 2);
        assert_eq!(c.get("a"), Some(1));
        c.insert("c", 3);
        assert_eq!((c.get("a"), c.get("b"), c.get("c")), (Some(1), None, Some(3)));
        c.insert("a", 10);
        c.insert("d", 4);
        assert_eq!((c.get("a"), c.get("c"), c.get("d")), (Some(10), None, Some(4)));
    }

    #[test]
    fn insert_unless_keeps_matching_values() {
        let c = LruCache::new(4);
        c.insert("t", 5);
        c.insert_unless("t", 3, |old| *old > 3);
        assert_eq!(c.get("t"), Some(5));
        c.insert_unless("t", 7, |old| *old > 7);
        assert_eq!(c.get("t"), Some(7));
    }

    #[test]
    fn remove_frees_a_slot() {
        let c = LruCache::new(2);
        c.insert("a", 1);
        c.insert("b", 2);
        c.remove("a");
        c.insert("c", 3);
        assert_eq!((c.get("a"), c.get("b"), c.get("c")), (None, Some(2), Some(3)));
    }

    fn footer(bytes: usize) -> MetadataFile {
        MetadataFile::EncodedFooter(vec![0; bytes].into())
    }

    /// Files are bounded by their size, not their number: one large footer takes the place of several small ones, the
    /// least recently used first.
    #[test]
    fn a_large_file_evicts_by_size() {
        let c = MetadataCache::new(10_000);
        let kept = |c: &MetadataCache| (0..9).filter(|i| c.peek(&format!("small-{i}")).is_some()).collect::<Vec<_>>();
        for i in 0..9 {
            c.insert(format!("small-{i}"), footer(1000));
        }
        assert_eq!(kept(&c).len(), 9);
        assert!(c.get("small-0").is_some() && c.get("elsewhere").is_none());
        for i in 1..9 {
            c.peek(&format!("small-{i}"));
        }
        c.insert("large".into(), footer(6000));
        assert_eq!(kept(&c), [6, 7, 8]);
        // Too large for the whole budget: not kept, and nothing is evicted for it.
        c.insert("huge".into(), footer(20_000));
        assert!(c.peek("huge").is_none() && c.peek("large").is_some());
        assert_eq!(c.stats(), MetadataCacheStats { hits: 1, misses: 1 });
    }

    /// A file that replaces itself in another form is weighed once.
    #[test]
    fn a_replaced_file_gives_its_memory_back() {
        let c = MetadataCache::new(10_000);
        for bytes in [6000, 9000, 100, 9000] {
            c.insert("a".into(), footer(bytes));
        }
        c.insert("b".into(), footer(900));
        assert!(c.peek("a").is_some() && c.peek("b").is_some());
        c.insert("a".into(), footer(20_000));
        assert!(c.peek("a").is_none(), "no longer what the file is");
        c.insert("c".into(), footer(9000));
        assert!(c.peek("b").is_some() && c.peek("c").is_some());
    }

    #[test]
    fn no_budget_keeps_nothing() {
        let c = MetadataCache::new(0);
        c.insert("a".into(), footer(1));
        assert!(c.get("a").is_none());
    }

    /// Columns that are slices of one allocation weigh their own part each, not all of it each.
    #[test]
    fn columns_that_share_an_allocation_are_weighed_once() {
        use arrow::array::Int64Array;
        let all = Int64Array::from_iter_values(0..10_000);
        let columns = (0..10).map(|i| (format!("c{i}"), Arc::new(all.slice(i * 1000, 1000)) as _));
        let rows = RecordBatch::try_from_iter(columns).unwrap();
        let weight = MetadataFile::LastValues(rows).weight();
        assert!((80_000..90_000).contains(&weight), "{weight}");
    }
}
