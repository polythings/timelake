//! Lowering a store's request rate when it asks for fewer requests (spec 22). `object_store` retries each throttled
//! request on its own, which leaves the rate of all of them as it was. This limit is shared by every request to the
//! store: additive increase, multiplicative decrease, as in TCP congestion control (Chiu and Jain, 1989).

use std::collections::VecDeque;
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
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

/// The lowest rate throttling leads to, in requests a second, unless the cap is lower.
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
/// How many requests for metadata may overtake those for data in a row: one for data goes next.
const OVERTAKE: u32 = 4;

/// Which of the requests that wait for the limit goes first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    /// Those for the metadata of tables, of which [`OVERTAKE`] in 5 go here while others wait. A commit is a few of
    /// them, one after another, and loses to another writer if they take long: behind the reads of a large scan, each
    /// would wait for seconds.
    Metadata,
    /// All others.
    Data,
}

/// The limit on one store's requests, shared by all of them.
#[derive(Debug)]
pub(crate) struct RateLimit {
    mode: RequestRate,
    state: Arc<Mutex<State>>,
}

#[derive(Debug)]
struct State {
    /// Requests a second; `None`: no limit.
    rate: Option<f64>,
    /// When the next request may go.
    next: Instant,
    waiting: Waiting,
    /// Whether a task gives out the turns to them.
    giving: bool,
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
            waiting: Waiting::default(),
            giving: false,
            throttled_at: 0.0,
            lowered: None,
            changed: now,
            second: now,
            sent: 0.0,
            sent_before: 0.0,
        };
        Self { mode, state: Arc::new(Mutex::new(state)) }
    }

    /// Waits until a request may go. Returns when it went, for [`Self::throttled`].
    pub(crate) async fn acquire(&self, lane: Lane) -> Instant {
        if self.mode == RequestRate::Off {
            return Instant::now();
        }
        if let Some(turn) = self.queue(lane) {
            // An error means that the runtime with the task that gives out the turns is ending. Its requests end with
            // it, and one of another runtime goes now.
            let _ = turn.await;
        }
        Instant::now()
    }

    /// Lets a request go now (`None`), or has it wait for its turn.
    fn queue(&self, lane: Lane) -> Option<oneshot::Receiver<()>> {
        let mut state = lock(&self.state);
        if state.waiting.next_lane().is_none() && state.take_slot(Instant::now(), self.mode).is_none() {
            return None;
        }
        let (turn, waits) = oneshot::channel();
        state.waiting.lane(lane).push_back(turn);
        let giving = std::mem::replace(&mut state.giving, true);
        drop(state);
        if !giving {
            tokio::spawn(Turns { state: self.state.clone(), mode: self.mode, over: false }.give());
        }
        Some(waits)
    }

    /// Lowers the rate: the store throttled a request sent at `sent`. Requests sent before the rate was last lowered,
    /// or just after, say nothing about the new rate.
    pub(crate) fn throttled(&self, sent: Instant) {
        if self.mode == RequestRate::Off {
            return;
        }
        let now = Instant::now();
        let mut state = lock(&self.state);
        if state.lowered.is_some_and(|at| sent < at + SETTLE) {
            return;
        }
        let going = state.going_at(now);
        let rate = state.rate.map_or(going, |r| r.min(going));
        let lowest = if let RequestRate::Capped(cap) = self.mode { cap.min(MIN_RATE) } else { MIN_RATE };
        state.throttled_at = rate.max(lowest);
        state.rate = Some((rate * DECREASE).max(lowest));
        (state.lowered, state.changed) = (Some(now), now);
        state.next = state.next.max(now);
    }

    /// Whether throttling has lowered the rate and it hasn't recovered.
    #[cfg(test)]
    pub(crate) fn is_lowered(&self) -> bool {
        lock(&self.state).throttled_at > 0.0
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The requests that wait, those that came first in front. One that was given up has closed its channel.
#[derive(Debug, Default)]
struct Waiting {
    metadata: VecDeque<oneshot::Sender<()>>,
    data: VecDeque<oneshot::Sender<()>>,
    /// How many for metadata went in a row while others waited.
    overtook: u32,
}

impl Waiting {
    fn lane(&mut self, lane: Lane) -> &mut VecDeque<oneshot::Sender<()>> {
        match lane {
            Lane::Metadata => &mut self.metadata,
            Lane::Data => &mut self.data,
        }
    }

    /// Whose turn it is. `None`: nobody waits.
    fn next_lane(&self) -> Option<Lane> {
        match (self.metadata.is_empty(), self.data.is_empty()) {
            (true, true) => None,
            (false, false) if self.overtook >= OVERTAKE => Some(Lane::Data),
            (false, _) => Some(Lane::Metadata),
            (true, false) => Some(Lane::Data),
        }
    }

    /// Lets the first one in this lane go.
    fn let_go(&mut self, lane: Lane) {
        let overtakes = lane == Lane::Metadata && !self.data.is_empty();
        self.overtook = if overtakes { self.overtook + 1 } else { 0 };
        if let Some(turn) = self.lane(lane).pop_front() {
            // An error: it was given up just now.
            let _ = turn.send(());
        }
    }
}

/// Gives the requests that wait their turns, each when it's due: only then is it known who goes first, and at what
/// rate. This is a task of its own, since none of those that wait could do it for the others: a request can be part of a
/// stream that isn't polled for a while, and all would wait with it.
struct Turns {
    state: Arc<Mutex<State>>,
    mode: RequestRate,
    /// Whether nobody waited any more.
    over: bool,
}

impl Turns {
    async fn give(mut self) {
        while let Some(next) = self.give_due() {
            tokio::time::sleep_until(next).await;
        }
    }

    /// Lets those go whose turn it is. Returns when the next one may; `None`: nobody waits.
    fn give_due(&mut self) -> Option<Instant> {
        let mut state = lock(&self.state);
        while let Some(lane) = state.waiting.next_lane() {
            let given_up = state.waiting.lane(lane).front().is_some_and(oneshot::Sender::is_closed);
            if given_up {
                state.waiting.lane(lane).pop_front();
            } else if let Some(next) = state.take_slot(Instant::now(), self.mode) {
                return Some(next);
            } else {
                state.waiting.let_go(lane);
            }
        }
        state.giving = false;
        self.over = true;
        None
    }
}

impl Drop for Turns {
    /// If the runtime ends while requests of others wait, the next request starts another task.
    fn drop(&mut self) {
        if !self.over {
            let mut state = lock(&self.state);
            state.giving = false;
            state.waiting = Waiting::default();
        }
    }
}

impl State {
    /// Counts a request that goes now (`None`), or returns when the next one may.
    fn take_slot(&mut self, now: Instant, mode: RequestRate) -> Option<Instant> {
        self.recover(now, mode);
        if let Some(rate) = self.rate {
            let burst = Duration::from_secs_f64(BURST_SECONDS);
            let slot = self.next.max(now.checked_sub(burst).unwrap_or(now));
            if slot > now {
                return Some(slot);
            }
            self.next = slot + Duration::from_secs_f64(1.0 / rate);
        }
        self.roll(now);
        self.sent += 1.0;
        None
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
    use std::sync::atomic::{AtomicU64, Ordering};

    use futures::future::join_all;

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

    /// Sends this many requests for metadata and for data at once. Returns how many of each went in every second.
    async fn all_at_once(limit: &RateLimit, metadata: usize, data: usize) -> Vec<[usize; 2]> {
        let start = Instant::now();
        let lanes = [(Lane::Data, data), (Lane::Metadata, metadata)];
        let requests = lanes.into_iter().flat_map(|(lane, n)| std::iter::repeat_n(lane, n));
        let went = join_all(requests.map(|lane| async move { (lane, limit.acquire(lane).await - start) })).await;
        let mut seconds = vec![[0; 2]; 1];
        for (lane, at) in went {
            let second = usize::try_from(at.as_secs()).unwrap();
            seconds.resize(seconds.len().max(second + 1), [0; 2]);
            seconds[second][usize::from(lane == Lane::Data)] += 1;
        }
        seconds
    }

    /// A cap below the lowest rate holds too while the store throttles.
    #[tokio::test(start_paused = true)]
    async fn throttling_never_raises_a_low_cap() {
        let limit = RateLimit::new(RequestRate::Capped(2.0));
        let start = Instant::now();
        for _ in 0..20 {
            let sent = limit.acquire(Lane::Data).await;
            limit.throttled(sent);
        }
        let took = start.elapsed().as_secs_f64();
        assert!((9.0..10.0).contains(&took), "{took}");
    }

    /// The lanes share one rate: what goes first in one takes the turn of the other. In every second, also in the first.
    #[tokio::test(start_paused = true)]
    async fn both_lanes_together_keep_to_the_cap() {
        for (cap, requests) in [(10, 200), (100, 1000), (3000, 12_000)] {
            let limit = RateLimit::new(RequestRate::Capped(f64::from(cap)));
            let seconds = all_at_once(&limit, requests, requests).await;
            let cap = usize::try_from(cap).unwrap();
            let (last, full) = seconds.split_last().unwrap();
            for (i, second) in full.iter().enumerate() {
                let went = second[0] + second[1];
                assert!((cap * 9 / 10..=cap * 11 / 10 + 1).contains(&went), "{cap} a second, second {i}: {second:?}");
            }
            assert!(last[0] + last[1] <= cap * 11 / 10 + 1, "{cap} a second, the last one: {last:?}");
            // Those for metadata first, but the others move, too.
            let both = requests * 5 / 4 / cap;
            for (i, second) in full[..both].iter().enumerate() {
                assert!(second[0] >= cap * 7 / 10 && second[1] >= cap / 10, "{cap} a second, second {i}: {second:?}");
            }
        }
    }

    /// A scan ends even if there is no end to the requests for metadata.
    #[tokio::test(start_paused = true)]
    async fn data_moves_while_metadata_keeps_coming() {
        let limit = RateLimit::new(RequestRate::Capped(10.0));
        let metadata = join_all((0..20).map(|_| async {
            loop {
                limit.acquire(Lane::Metadata).await;
            }
        }));
        let seconds = tokio::select! {
            _ = metadata => unreachable!("they never end"),
            seconds = all_at_once(&limit, 0, 50) => seconds,
        };
        assert!((24..=26).contains(&seconds.len()), "2 of 10 a second are left for data: {seconds:?}");
    }

    /// A request in a stream that isn't polled takes its turn, and no more: the others go on. One that was given up takes
    /// none.
    #[tokio::test(start_paused = true)]
    async fn requests_that_stand_still_hold_up_nobody() {
        for given_up in [false, true] {
            let limit = RateLimit::new(RequestRate::Capped(10.0));
            limit.acquire(Lane::Data).await;
            let mut still: Vec<_> = (0..100).map(|_| Box::pin(limit.acquire(Lane::Data))).collect();
            for request in &mut still {
                assert!(futures::poll!(request).is_pending());
            }
            if given_up {
                still.clear();
            }
            let start = Instant::now();
            for _ in 0..10 {
                limit.acquire(Lane::Data).await;
            }
            let (seconds, took) = (if given_up { 1.0 } else { 11.0 }, start.elapsed().as_secs_f64());
            assert!((seconds - 0.2..=seconds + 0.2).contains(&took), "given up: {given_up}, {took}");
        }
    }

    /// Two runtimes can share a lake. The one whose task gave out the turns ends.
    #[test]
    fn another_runtime_takes_over() {
        let runtime =
            || tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
        let limit = Arc::new(RateLimit::new(RequestRate::Capped(1.0)));
        let first = runtime();
        let mut waits = Box::pin({
            let limit = limit.clone();
            async move { limit.acquire(Lane::Data).await }
        });
        first.block_on(async {
            limit.acquire(Lane::Data).await;
            assert!(futures::poll!(&mut waits).is_pending());
        });
        drop(first);
        runtime().block_on(async {
            waits.await;
            let start = Instant::now();
            for _ in 0..3 {
                limit.acquire(Lane::Data).await;
            }
            assert!(start.elapsed() > Duration::from_millis(1500), "{:?}", start.elapsed());
        });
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
