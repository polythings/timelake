//! How much the pipeline holds. A batch is counted from the moment it is accepted until it is
//! committed, so when commits are slow or fail, new batches are refused instead of filling memory.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;

use crate::config::LimitsConfig;
use crate::error::PushError;

#[derive(Debug)]
pub(crate) struct Gauge {
    limits: LimitsConfig,
    held: Mutex<Held>,
    freed: Notify,
}

/// Batches accepted and not committed yet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Held {
    pub batches: usize,
    pub bytes: usize,
}

impl Gauge {
    pub(crate) fn new(limits: LimitsConfig) -> Arc<Self> {
        Arc::new(Self { limits, held: Mutex::default(), freed: Notify::new() })
    }

    pub(crate) fn held(&self) -> Held {
        *self.lock()
    }

    /// Whether the batches take more than they may, since they did not when they were accepted.
    pub(crate) fn is_over(&self) -> bool {
        self.held().bytes > self.limits.max_held_bytes
    }

    /// Room for one more batch of `bytes`, or why there is none.
    pub(crate) fn admit(self: &Arc<Self>, bytes: usize) -> Result<Share, PushError> {
        self.place(bytes, bytes)
    }

    /// A place for a batch of `bytes` that still have to arrive, if there is room for them now. It takes
    /// none of it yet ([`Share::grow_to`] does).
    pub(crate) fn expect_batch(self: &Arc<Self>, bytes: usize) -> Result<Share, PushError> {
        self.place(bytes, 0)
    }

    /// Takes `taken` bytes if there is room for `bytes`.
    fn place(self: &Arc<Self>, bytes: usize, taken: usize) -> Result<Share, PushError> {
        let limit = self.limits.max_batch_bytes();
        if bytes > limit {
            return Err(PushError::TooLarge { bytes, limit });
        }
        let mut held = self.lock();
        let full = held.bytes.saturating_add(bytes) > self.limits.max_held_bytes;
        if held.batches >= self.limits.max_held_batches || full {
            return Err(PushError::Full { held_bytes: held.bytes, held_batches: held.batches });
        }
        held.batches += 1;
        held.bytes += taken;
        Ok(Share { gauge: self.clone(), bytes: taken })
    }

    /// The most bytes that one batch may have.
    pub(crate) fn max_batch_bytes(&self) -> usize {
        self.limits.max_batch_bytes()
    }

    /// Waits until something was released since `waiter` was made.
    pub(crate) fn released(&self) -> tokio::sync::futures::Notified<'_> {
        self.freed.notified()
    }

    /// Lets whoever waits for a release look again.
    pub(crate) fn wake(&self) {
        self.freed.notify_waiters();
    }

    fn lock(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One batch's part of the gauge, given back when dropped.
#[derive(Debug)]
pub(crate) struct Share {
    gauge: Arc<Gauge>,
    bytes: usize,
}

impl Share {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Counts `bytes` from now on if there is room for them, or says why not: for a batch that is
    /// still arriving.
    pub(crate) fn grow_to(&mut self, bytes: usize) -> Result<(), PushError> {
        let limit = self.gauge.limits.max_batch_bytes();
        if bytes > limit {
            return Err(PushError::TooLarge { bytes, limit });
        }
        let mut held = self.gauge.lock();
        let more = bytes.saturating_sub(self.bytes);
        if held.bytes.saturating_add(more) > self.gauge.limits.max_held_bytes {
            return Err(PushError::Full { held_bytes: held.bytes, held_batches: held.batches });
        }
        held.bytes += more;
        self.bytes += more;
        Ok(())
    }

    /// Counts `bytes` from now on: what a batch takes once it is decoded instead of its size as
    /// received. The batch is already in, so this may go over the limit, which keeps later ones out.
    pub(crate) fn resize(&mut self, bytes: usize) {
        let mut held = self.gauge.lock();
        held.bytes = held.bytes - self.bytes + bytes;
        self.bytes = bytes;
        drop(held);
        self.gauge.freed.notify_waiters();
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        let mut held = self.gauge.lock();
        held.batches -= 1;
        held.bytes -= self.bytes;
        drop(held);
        self.gauge.freed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_what_is_held() {
        let gauge = Gauge::new(LimitsConfig { max_held_bytes: 100, max_held_batches: 2, ..LimitsConfig::default() });
        assert_eq!(gauge.admit(101).unwrap_err(), PushError::TooLarge { bytes: 101, limit: 100 });
        let mut a = gauge.admit(60).unwrap();
        assert_eq!(gauge.admit(41).unwrap_err(), PushError::Full { held_bytes: 60, held_batches: 1 });
        let b = gauge.admit(40).unwrap();
        // Decoded rows may take more than the bytes they came from.
        a.resize(200);
        assert_eq!(gauge.held(), Held { batches: 2, bytes: 240 });
        drop(b);
        assert!(gauge.admit(1).is_err());
        drop(a);
        assert_eq!(gauge.held(), Held::default());
        let _two = (gauge.admit(0).unwrap(), gauge.admit(0).unwrap());
        assert_eq!(gauge.admit(0).unwrap_err(), PushError::Full { held_bytes: 0, held_batches: 2 });
    }

    #[test]
    fn a_batch_that_is_expected_takes_no_room_until_it_comes() {
        let gauge = Gauge::new(LimitsConfig { max_held_bytes: 100, ..LimitsConfig::default() });
        let (mut first, mut second) = (gauge.expect_batch(100).unwrap(), gauge.expect_batch(100).unwrap());
        assert_eq!(gauge.held(), Held { batches: 2, bytes: 0 });
        first.grow_to(60).unwrap();
        assert_eq!(second.grow_to(41).unwrap_err(), PushError::Full { held_bytes: 60, held_batches: 2 });
        assert_eq!(gauge.expect_batch(41).unwrap_err(), PushError::Full { held_bytes: 60, held_batches: 2 });
        drop(first);
        second.grow_to(100).unwrap();
    }
}
