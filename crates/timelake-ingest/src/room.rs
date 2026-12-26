//! Memory for the batches that are read at the same time.
//!
//! Each has an equal share of what a batch may take, so that together they take no more than one could.
//! A batch that needs more waits in the middle of its records, and goes on with the whole limit once
//! everything that arrived before it is committed. So it is read once, and only one at a time is so large.
//! Those behind it keep their shares meanwhile.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError, mpsc};

use tokio::sync::oneshot;

/// Why a batch that waits for its turn is not read to its end. Nobody gets to see it: its rows are dropped too.
const ENDED: &str = "the pipeline has ended";

/// The memory that one batch may take while it is read.
#[derive(Debug)]
pub(crate) struct Room {
    /// What it may take at most.
    pub limit: usize,
    /// What it may take before its turn.
    share: usize,
    state: Mutex<State>,
    exceeded: AtomicBool,
}

#[derive(Debug)]
enum State {
    Shared(oneshot::Sender<mpsc::Sender<()>>),
    Whole,
    Ended,
}

impl Room {
    /// Room for one of `batches` that are read at the same time, and who gives it its turn.
    pub(crate) fn one_of(batches: usize, limit: usize) -> (Self, Turn) {
        let (ask, asks) = oneshot::channel();
        let state = Mutex::new(State::Shared(ask));
        let room = Self { limit, share: limit / batches.max(1), state, exceeded: AtomicBool::new(false) };
        (room, Turn { asks: Some(asks), waits: None })
    }

    /// Whether the batch may take `bytes`, whenever it has its turn.
    pub(crate) fn allows(&self, bytes: usize) -> bool {
        let allows = bytes <= self.limit;
        self.exceeded.fetch_or(!allows, Ordering::Relaxed);
        allows
    }

    /// Whether the batch wanted more than it may take.
    pub(crate) fn exceeded(&self) -> bool {
        self.exceeded.load(Ordering::Relaxed)
    }

    /// Returns once the batch may take `bytes`, which are no more than the limit. This can hold up the
    /// thread until others are committed.
    pub(crate) fn wait_for(&self, bytes: usize) -> Result<(), String> {
        if bytes <= self.share {
            return Ok(());
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*state, State::Whole) {
            return Ok(());
        }
        let State::Shared(ask) = std::mem::replace(&mut *state, State::Ended) else { return Err(ENDED.into()) };
        let (turn, given) = mpsc::channel();
        if ask.send(turn).is_err() || given.recv().is_err() {
            return Err(ENDED.into());
        }
        *state = State::Whole;
        Ok(())
    }
}

/// Gives a batch its turn to take more than its share. The batch stops waiting if this is dropped.
#[derive(Debug)]
pub(crate) struct Turn {
    asks: Option<oneshot::Receiver<mpsc::Sender<()>>>,
    waits: Option<mpsc::Sender<()>>,
}

impl Turn {
    /// Returns when the batch begins to wait for its turn, which most never do.
    pub(crate) async fn asked_for(&mut self) {
        let Some(asks) = &mut self.asks else { return std::future::pending().await };
        let asked = asks.await;
        self.asks = None;
        match asked {
            Ok(waits) => self.waits = Some(waits),
            // It was read without.
            Err(_) => std::future::pending().await,
        }
    }

    /// Whether the batch waits.
    pub(crate) fn is_wanted(&self) -> bool {
        self.waits.is_some()
    }

    pub(crate) fn give(&mut self) {
        // The batch may have been given up.
        let _ = self.waits.take().map(|waits| waits.send(()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_turn_is_for_all_that_the_batch_takes_later() {
        let (room, mut turn) = Room::one_of(4, 100);
        room.wait_for(25).unwrap();
        let reader = std::thread::spawn(move || (room.wait_for(26), room.wait_for(100), room.wait_for(3)));
        turn.asked_for().await;
        assert!(turn.is_wanted());
        turn.give();
        assert!(!turn.is_wanted());
        assert_eq!(reader.join().unwrap(), (Ok(()), Ok(()), Ok(())));
    }

    /// Nobody gives it a turn any more, so it ends at once.
    #[test]
    fn a_batch_stops_waiting_when_the_pipeline_has_ended() {
        let (room, turn) = Room::one_of(4, 100);
        drop(turn);
        assert_eq!([26, 26, 25].map(|bytes| room.wait_for(bytes).is_ok()), [false, false, true]);
    }
}
