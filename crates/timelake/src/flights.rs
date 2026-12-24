//! Reads that several callers need at the same time, done once. A dashboard sends 10 to 20 queries when it opens, all on
//! the same tables, which nothing has loaded yet (#56).

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared, WeakShared};

use crate::error::{Error, Result};

/// Loads that are running, by what they load.
pub(crate) struct Flights<K, V>(Mutex<Running<K, V>>);

/// The running loads, and when each started.
type Running<K, V> = HashMap<K, (Instant, WeakShared<Load<V>>)>;

type Load<V> = BoxFuture<'static, Result<V, Arc<Error>>>;

/// A load that a caller waits for.
struct Flight<V> {
    started: Instant,
    /// Whether another caller started it.
    joined: bool,
    load: Shared<Load<V>>,
}

impl<K, V> Default for Flights<K, V> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<K, V> fmt::Debug for Flights<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Flights")
    }
}

impl<K: Eq + Hash + Clone, V: Clone> Flights<K, V> {
    /// What the running load of `key` returns, or `load` if there is none, which later callers join. With when it
    /// started.
    ///
    /// A load goes on while anyone waits for it, whoever started it. If it fails, those who joined it try once more,
    /// together. The caller who started it gets its error.
    pub(crate) async fn load<F>(&self, key: &K, load: impl Fn() -> F + Send + Sync) -> Result<(Instant, V)>
    where
        F: Future<Output = Result<V>> + Send + 'static,
    {
        let mut flight = self.join(key, &load);
        let mut loaded = flight.load.await;
        if loaded.is_err() && flight.joined {
            self.forget_failed(key, flight.started);
            flight = self.join(key, &load);
            loaded = flight.load.await;
        }
        if loaded.is_err() {
            self.forget_failed(key, flight.started);
        }
        Ok((flight.started, loaded.map_err(Error::shared)?))
    }

    fn join<F>(&self, key: &K, load: impl Fn() -> F) -> Flight<V>
    where
        F: Future<Output = Result<V>> + Send + 'static,
    {
        let mut flights = self.lock();
        if let Some((started, running)) = flights.get(key)
            && let Some(load) = running.upgrade()
        {
            return Flight { started: *started, joined: true, load };
        }
        flights.retain(|_, (_, load)| load.upgrade().is_some());
        let (started, load) = (Instant::now(), load().map(|r| r.map_err(Arc::new)).boxed().shared());
        if let Some(weak) = load.downgrade() {
            flights.insert(key.clone(), (started, weak));
        }
        Flight { started, joined: false, load }
    }

    /// Keeps later callers from joining the load of `key`.
    pub(crate) fn forget(&self, key: &K) {
        self.lock().remove(key);
    }

    /// Like [`Self::forget`], for the load that started at `started` and failed. Another may be running by now.
    fn forget_failed(&self, key: &K, started: Instant) {
        let mut flights = self.lock();
        if flights.get(key).is_some_and(|(s, _)| *s == started) {
            flights.remove(key);
        }
    }

    fn lock(&self) -> MutexGuard<'_, Running<K, V>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::future::join_all;

    use super::*;

    /// Counts loads, the first `failing` of which fail, each taking 60 ms.
    struct Loads {
        started: AtomicUsize,
        failing: usize,
    }

    impl Loads {
        fn new(failing: usize) -> Arc<Self> {
            Arc::new(Self { started: AtomicUsize::new(0), failing })
        }

        fn load(self: &Arc<Self>) -> impl Fn() -> BoxFuture<'static, Result<usize>> + Send + Sync + use<> {
            let loads = Arc::clone(self);
            move || {
                let loads = Arc::clone(&loads);
                async move {
                    let n = loads.started.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    if n < loads.failing { Err(Error::Conflict(format!("load {n}"))) } else { Ok(n) }
                }
                .boxed()
            }
        }

        fn started(&self) -> usize {
            self.started.load(Ordering::Relaxed)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_running_load_is_joined() {
        let (flights, loads) = (Flights::default(), Loads::new(0));
        let all = join_all((0..8).map(|_| flights.load(&"k", loads.load()))).await;
        assert!(all.into_iter().all(|r| r.unwrap().1 == 0));
        // It has ended, or what it loads is known to be gone: not joined.
        let later = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            flights.forget(&"k");
            flights.load(&"k", loads.load()).await
        };
        let (old, new) = tokio::join!(flights.load(&"k", loads.load()), later);
        assert_eq!((old.unwrap().1, new.unwrap().1, loads.started()), (1, 2, 3));
    }

    /// The caller that started a load can go away: the others still get its result, from the same load.
    #[tokio::test(start_paused = true)]
    async fn a_load_outlives_the_caller_that_started_it() {
        let (flights, loads) = (Flights::default(), Loads::new(0));
        let first = tokio::time::timeout(Duration::from_millis(20), flights.load(&"k", loads.load()));
        let others = (0..3).map(|_| flights.load(&"k", loads.load()));
        let (first, others) = tokio::join!(first, join_all(others));
        assert!(first.is_err(), "timed out");
        assert!(others.into_iter().all(|r| r.unwrap().1 == 0));
        assert_eq!(loads.started(), 1);
        // With nobody waiting it ends, and the next caller starts another.
        let gone = tokio::time::timeout(Duration::from_millis(20), flights.load(&"k", loads.load())).await;
        assert!(gone.is_err());
        assert_eq!(flights.load(&"k", loads.load()).await.unwrap().1, 2);
    }

    /// A failed load is an error for the caller that started it. Those who joined it load once more, together, and only
    /// then fail.
    #[tokio::test(start_paused = true)]
    async fn callers_that_joined_a_failed_load_try_again_together() {
        let (flights, loads) = (Flights::default(), Loads::new(1));
        let results = join_all((0..8).map(|_| flights.load(&"k", loads.load()))).await;
        assert!(matches!(results[0], Err(Error::Conflict(_) | Error::Shared(_))), "{:?}", results[0]);
        assert!(results[1..].iter().all(|r| matches!(r, Ok((_, 1)))), "{results:?}");
        assert_eq!(loads.started(), 2);

        let broken = Loads::new(usize::MAX);
        let results = join_all((0..8).map(|_| flights.load(&"k", broken.load()))).await;
        assert!(results.iter().all(Result::is_err));
        assert_eq!(broken.started(), 2);
    }
}
