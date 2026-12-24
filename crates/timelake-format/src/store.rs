//! What the shared write path needs from where it runs: a [`Store`] for objects, a [`Clock`] for the
//! time, and a [`Random`] for random numbers (loko's services, through lakekit), and the limits of
//! the place it runs ([`WriteLimits`]). Something that is all four is a [`Host`]. The WASM writer
//! has a store over JavaScript (an R2 binding, `fetch`) and loko's clock and random numbers for
//! JavaScript hosts; tests use [`MemoryHost`].

use std::time::Duration;

pub use lakekit_core::{
    Clock, Listed, MemoryStore, MemoryUpload, Random, Rng, SeededRandom, Store, TestClock, Upload, uuid_v4, uuid_v7,
};
use loko_clock::HasClock;
use loko_random::HasRandom;
use loko_store::HasStore;

/// The limits of where the write path runs.
pub trait WriteLimits {
    /// The most bytes a row group being written may hold in memory before it is written out, where
    /// memory is scarce (`None`: row groups end at the table's `row-group-rows`).
    fn max_row_group_bytes(&self) -> Option<usize> {
        None
    }

    /// Rows per Parquet data page in files written here, when the table doesn't set
    /// `data-page-rows`.
    fn data_page_rows(&self) -> usize {
        crate::file::DATA_PAGE_ROWS
    }
}

/// Where the shared write path runs: a store, a clock, random numbers, and its limits.
///
/// Two of the store's requests must be sent once, and their errors returned. A failed or timed-out
/// one may have been carried out:
///
/// - `put_if_absent` is the commit. A second request is refused by what the first one wrote, and
///   `false` says that another writer's file was there. The write path looks, and sends it again.
/// - `delete` of a metadata file: another writer may have put a new one there since.
pub trait Host: Store + Clock + Random + WriteLimits {
    /// A random number.
    fn random_u64(&self) -> u64 {
        self.rng().next_u64()
    }

    /// Waits `ms` milliseconds.
    fn sleep_ms(&self, ms: u64) -> impl Future<Output = ()> {
        self.sleep(Duration::from_millis(ms))
    }
}

impl<T: Store + Clock + Random + WriteLimits> Host for T {}

/// A host in memory, for tests: a [`MemoryStore`], a clock that only moves when told to (or when
/// a writer waits), and seeded random numbers.
#[derive(Debug, Default)]
pub struct MemoryHost {
    store: MemoryStore,
    clock: TestClock,
    random: SeededRandom,
}

impl MemoryHost {
    /// An empty store whose clock reads `now_ms`.
    pub fn new(now_ms: i64) -> Self {
        Self { store: MemoryStore::new(), clock: TestClock::at_ms(now_ms), random: SeededRandom::new(1) }
    }

    /// Moves the clock `ms` milliseconds on.
    pub fn advance(&self, ms: i64) {
        self.clock.advance(Duration::from_millis(u64::try_from(ms).unwrap_or(0)));
    }

    /// Every object's URI.
    pub fn uris(&self) -> Vec<String> {
        self.store.uris()
    }
}

impl HasStore for MemoryHost {
    type Store = MemoryStore;

    fn store(&self) -> &MemoryStore {
        &self.store
    }
}

impl HasClock for MemoryHost {
    type Clock = TestClock;

    fn clock(&self) -> &TestClock {
        &self.clock
    }
}

impl HasRandom for MemoryHost {
    type Random = SeededRandom;

    fn random(&self) -> &SeededRandom {
        &self.random
    }
}

impl WriteLimits for MemoryHost {}
