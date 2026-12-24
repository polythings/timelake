//! Lowering a store's request rate when it asks for fewer requests (spec 22). `object_store` retries each throttled
//! request on its own, which leaves the rate of all of them as it was. This limit is shared by every request to the
//! store: additive increase, multiplicative decrease, as in TCP congestion control (Chiu and Jain, 1989).

use std::str::FromStr;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::error::{Error, Result};
use crate::storage::REQUEST_RATE_OPTION;

/// How a store's request rate is limited (see [`REQUEST_RATE_OPTION`]).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) enum RequestRate {
    /// No limit until the store throttles.
    #[default]
    Adaptive,
    /// At most this many requests a second, and fewer when the store throttles.
    Capped(f64),
    /// Never limited.
    Off,
}

impl FromStr for RequestRate {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "adaptive" => Ok(Self::Adaptive),
            "off" => Ok(Self::Off),
            n => match n.parse::<u32>() {
                Ok(n) if n > 0 => Ok(Self::Capped(f64::from(n))),
                _ => Err(Error::config(format!(
                    "{REQUEST_RATE_OPTION} must be adaptive, off or a number of requests per second, got {s:?}"
                ))),
            },
        }
    }
}

/// The lowest rate throttling leads to, in requests a second.
const MIN_RATE: f64 = 5.0;
/// What throttling multiplies the rate by.
const DECREASE: f64 = 0.5;
/// How long throttling doesn't lower the rate again: a store that counts requests by the second goes on throttling
/// until the second is over.
const SETTLE: Duration = Duration::from_secs(1);
/// How much the rate grows in a second without throttling, as a share of the rate that was throttled.
const INCREASE: f64 = 0.05;
/// Without a cap, the limit is lifted at this many times the rate that was throttled.
const LIFT_AT: f64 = 2.0;
/// Requests that may go out at once after a pause, in seconds of the rate.
const BURST_SECONDS: f64 = 0.1;

/// Which of the requests that wait for the limit goes first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    /// Those for the metadata of tables wait only for each other. A commit is a few of them, one after another, and
    /// loses to another writer if they take long: behind the reads of a large scan, each would wait for seconds.
    Metadata,
    /// All others wait for every request before them.
    Data,
}

/// The limit on one store's requests, shared by all of them.
#[derive(Debug)]
pub(crate) struct RateLimit {
    mode: RequestRate,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    /// Requests a second; `None`: no limit.
    rate: Option<f64>,
    /// When the next request may go, and the next one for metadata.
    next: Instant,
    next_metadata: Instant,
    /// The rate the store last throttled (0: none since the rate recovered), and when that last lowered `rate`.
    throttled_at: f64,
    lowered: Option<Instant>,
    /// When `rate` last changed.
    changed: Instant,
    /// Requests sent in the current second and in the one before, for the rate they go at now.
    second: Instant,
    sent: f64,
    sent_before: f64,
}

impl Default for RateLimit {
    fn default() -> Self {
        Self::new(RequestRate::default())
    }
}

impl RateLimit {
    pub(crate) fn new(mode: RequestRate) -> Self {
        let now = Instant::now();
        let rate = match mode {
            RequestRate::Capped(cap) => Some(cap),
            RequestRate::Adaptive | RequestRate::Off => None,
        };
        let state = State {
            rate,
            next: now,
            next_metadata: now,
            throttled_at: 0.0,
            lowered: None,
            changed: now,
            second: now,
            sent: 0.0,
            sent_before: 0.0,
        };
        Self { mode, state: Mutex::new(state) }
    }

    /// Waits until a request may go. Returns when it went, for [`Self::throttled`].
    pub(crate) async fn acquire(&self, lane: Lane) -> Instant {
        if self.mode == RequestRate::Off {
            return Instant::now();
        }
        let slot = self.lock().take_slot(Instant::now(), self.mode, lane);
        if let Some(slot) = slot {
            tokio::time::sleep_until(slot).await;
        }
        Instant::now()
    }

    /// Lowers the rate: the store throttled a request sent at `sent`. Requests sent before the rate was last lowered,
    /// or just after, say nothing about the new rate.
    pub(crate) fn throttled(&self, sent: Instant) {
        if self.mode == RequestRate::Off {
            return;
        }
        let now = Instant::now();
        let mut state = self.lock();
        if state.lowered.is_some_and(|at| sent < at + SETTLE) {
            return;
        }
        let going = state.going_at(now);
        let rate = state.rate.map_or(going, |r| r.min(going));
        state.throttled_at = rate.max(MIN_RATE);
        state.rate = Some((rate * DECREASE).max(MIN_RATE));
        (state.lowered, state.changed) = (Some(now), now);
        (state.next, state.next_metadata) = (state.next.max(now), state.next_metadata.max(now));
    }

    /// Whether throttling has lowered the rate and it hasn't recovered.
    #[cfg(test)]
    pub(crate) fn is_lowered(&self) -> bool {
        self.lock().throttled_at > 0.0
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    /// Counts a request, and returns when it may go; `None`: now.
    fn take_slot(&mut self, now: Instant, mode: RequestRate, lane: Lane) -> Option<Instant> {
        self.roll(now);
        self.sent += 1.0;
        self.recover(now, mode);
        let rate = self.rate?;
        let earliest = now.checked_sub(Duration::from_secs_f64(BURST_SECONDS)).unwrap_or(now);
        let every = Duration::from_secs_f64(1.0 / rate);
        let next = self.next.max(earliest);
        // One that goes first counts all the same: those that come later wait for it, too.
        self.next = next + every;
        let slot = match lane {
            Lane::Data => next,
            Lane::Metadata => {
                let slot = self.next_metadata.max(earliest);
                self.next_metadata = slot + every;
                slot
            }
        };
        (slot > now).then_some(slot)
    }

    /// Raises the rate for the time since it last changed, up to the cap, or until the limit is lifted.
    fn recover(&mut self, now: Instant, mode: RequestRate) {
        let (Some(rate), true) = (self.rate, self.throttled_at > 0.0) else { return };
        let since = now.saturating_duration_since(self.changed);
        if since < Duration::from_secs(1) {
            return;
        }
        let raised = rate + since.as_secs_f64() * INCREASE * self.throttled_at;
        let (done, limit) = match mode {
            RequestRate::Capped(cap) => (raised >= cap, Some(raised.min(cap))),
            _ => (raised >= LIFT_AT * self.throttled_at, Some(raised)),
        };
        self.changed = now;
        self.rate = limit;
        if done {
            self.throttled_at = 0.0;
            if mode == RequestRate::Adaptive {
                self.rate = None;
            }
        }
    }

    fn roll(&mut self, now: Instant) {
        let seconds = now.saturating_duration_since(self.second).as_secs();
        if seconds > 0 {
            self.sent_before = if seconds == 1 { self.sent } else { 0.0 };
            self.sent = 0.0;
            self.second += Duration::from_secs(seconds);
        }
    }

    /// The requests sent in about the last second.
    fn going_at(&mut self, now: Instant) -> f64 {
        self.roll(now);
        let into = now.saturating_duration_since(self.second).as_secs_f64();
        self.sent + self.sent_before * (1.0 - into)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// A store that takes `allowed` requests in each second and throttles the rest.
    struct Store {
        allowed: u64,
        second: Mutex<(Instant, u64)>,
        ok: AtomicU64,
        throttled: AtomicU64,
    }

    impl Store {
        fn new(allowed: u64) -> Self {
            let second = Mutex::new((Instant::now(), 0));
            Self { allowed, second, ok: AtomicU64::new(0), throttled: AtomicU64::new(0) }
        }

        fn request(&self) -> bool {
            let mut second = self.second.lock().unwrap();
            if second.0.elapsed() >= Duration::from_secs(1) {
                *second = (Instant::now(), 0);
            }
            second.1 += 1;
            let ok = second.1 <= self.allowed;
            if ok { &self.ok } else { &self.throttled }.fetch_add(1, Ordering::Relaxed);
            ok
        }

        /// Requests answered and throttled since the last call.
        fn take(&self) -> (u64, u64) {
            (self.ok.swap(0, Ordering::Relaxed), self.throttled.swap(0, Ordering::Relaxed))
        }
    }

    /// 64 clients send requests one after another, each taking 20 ms, for the whole test.
    fn clients(limit: &Arc<RateLimit>, store: &Arc<Store>) -> Vec<tokio::task::JoinHandle<()>> {
        let client = |limit: Arc<RateLimit>, store: Arc<Store>| async move {
            loop {
                let sent = limit.acquire(Lane::Data).await;
                let ok = store.request();
                tokio::time::sleep(Duration::from_millis(20)).await;
                if !ok {
                    limit.throttled(sent);
                }
            }
        };
        (0..64).map(|_| tokio::spawn(client(limit.clone(), store.clone()))).collect()
    }

    async fn run(mode: RequestRate) -> (u64, u64, Arc<RateLimit>) {
        let (limit, store) = (Arc::new(RateLimit::new(mode)), Arc::new(Store::new(500)));
        let clients = clients(&limit, &store);
        tokio::time::sleep(Duration::from_secs(10)).await;
        store.take();
        tokio::time::sleep(Duration::from_secs(60)).await;
        for c in clients {
            c.abort();
        }
        let (ok, throttled) = store.take();
        (ok / 60, throttled / 60, limit)
    }

    /// 64 clients ask for 3,200 requests a second of a store that takes 500.
    #[tokio::test(start_paused = true)]
    async fn the_rate_settles_below_what_the_store_takes() {
        let (ok, throttled, _) = run(RequestRate::Off).await;
        assert!(ok <= 510 && throttled > 2500, "without a limit: {ok} answered, {throttled} throttled a second");
        let (ok, throttled, limit) = run(RequestRate::Adaptive).await;
        assert!(ok > 300, "{ok} answered a second");
        assert!(throttled < 25, "{throttled} throttled a second");
        assert!(limit.is_lowered());
    }

    #[tokio::test(start_paused = true)]
    async fn the_limit_is_lifted_after_throttling_stops() {
        let limit = RateLimit::new(RequestRate::Adaptive);
        let start = Instant::now();
        let mut sent = start;
        for _ in 0..1000 {
            sent = limit.acquire(Lane::Data).await;
        }
        assert_eq!(start.elapsed(), Duration::ZERO, "no limit before the store throttles");
        limit.throttled(sent);
        assert!(limit.is_lowered());
        for _ in 0..1000 {
            limit.acquire(Lane::Data).await;
        }
        assert!(start.elapsed() > Duration::from_millis(1500), "about 500 a second: {:?}", start.elapsed());
        for _ in 0..60 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            limit.acquire(Lane::Data).await;
        }
        assert!(!limit.is_lowered());
    }

    #[tokio::test(start_paused = true)]
    async fn a_cap_holds_without_throttling() {
        let limit = RateLimit::new(RequestRate::Capped(100.0));
        for lanes in [[Lane::Data; 2], [Lane::Metadata; 2], [Lane::Data, Lane::Metadata]] {
            let start = Instant::now();
            for _ in 0..500 {
                for lane in lanes {
                    limit.acquire(lane).await;
                }
            }
            let took = start.elapsed().as_secs_f64();
            assert!((9.5..10.5).contains(&took), "{lanes:?}: {took}");
        }
    }

    #[test]
    fn parses_the_option() {
        assert_eq!("adaptive".parse::<RequestRate>().unwrap(), RequestRate::Adaptive);
        assert_eq!(" OFF ".parse::<RequestRate>().unwrap(), RequestRate::Off);
        assert_eq!("3000".parse::<RequestRate>().unwrap(), RequestRate::Capped(3000.0));
        for bad in ["0", "-1", "fast", ""] {
            assert!(bad.parse::<RequestRate>().is_err(), "{bad:?}");
        }
    }
}
