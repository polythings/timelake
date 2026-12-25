//! Reads that several callers need at the same time, done once. A dashboard sends 10 to 20 queries when it opens, all on
//! the same tables, which nothing has loaded yet (#56).

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};

use crate::error::{Error, Result};

/// Loads that are running, by what they load.
pub(crate) struct Flights<K, V>(Mutex<HashMap<K, Running<V>>>);

/// A load that callers wait for.
struct Running<V> {
    started: Instant,
    load: Shared<Load<V>>,
    /// How many wait. The last one to go takes the load out.
    waiting: usize,
}

/// The result has to be there for everyone, and an error can't be copied: only the caller who started the load takes it.
type Load<V> = BoxFuture<'static, Result<V, Arc<Mutex<Option<Error>>>>>;

/// A caller's part in a load.
struct Flight<'a, K: Eq + Hash, V> {
    flights: &'a Flights<K, V>,
    key: &'a K,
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
    /// A load goes on while anyone waits for it, whoever started it. If it fails, the caller who started it gets the
    /// error, and each of the others loads on its own: so every error is that of a load of the caller's own, and
    /// nobody waits for more than two loads.
    pub(crate) async fn load<F>(&self, key: &K, load: impl Fn() -> F + Send + Sync) -> Result<(Instant, V)>
    where
        F: Future<Output = Result<V>> + Send + 'static,
    {
        let flight = self.join(key, &load);
        let error = match flight.load.clone().await {
            Ok(loaded) => return Ok((flight.started, loaded)),
            Err(_) if flight.joined => None,
            Err(error) => lock(&error).take(),
        };
        drop(flight);
        let started = Instant::now();
        match error {
            Some(error) => Err(error),
            None => Ok((started, load().await?)),
        }
    }

    fn join<'a, F>(&'a self, key: &'a K, load: impl Fn() -> F) -> Flight<'a, K, V>
    where
        F: Future<Output = Result<V>> + Send + 'static,
    {
        let mut flights = lock(&self.0);
        let joined = flights.contains_key(key);
        let running = flights.entry(key.clone()).or_insert_with(|| {
            let load = load().map(|loaded| loaded.map_err(|e| Arc::new(Mutex::new(Some(e)))));
            Running { started: Instant::now(), load: load.boxed().shared(), waiting: 0 }
        });
        running.waiting += 1;
        Flight { flights: self, key, started: running.started, joined, load: running.load.clone() }
    }
}

impl<K: Eq + Hash, V> Flights<K, V> {
    /// Keeps later callers from joining the load of `key`.
    pub(crate) fn forget(&self, key: &K) {
        let forgotten = lock(&self.0).remove(key);
        // Outside the lock: a load that ends here can be waiting for another one.
        drop(forgotten);
    }
}

#[cfg(test)]
impl<K: Eq + Hash, V> Flights<K, V> {
    /// How many callers wait for the load of `key`.
    pub(crate) fn waiting(&self, key: &K) -> usize {
        lock(&self.0).get(key).map_or(0, |running| running.waiting)
    }
}

impl<K: Eq + Hash, V> Drop for Flight<'_, K, V> {
    fn drop(&mut self) {
        let ended = {
            let mut flights = lock(&self.flights.0);
            match flights.get_mut(self.key) {
                Some(running) if running.load.ptr_eq(&self.load) => {
                    running.waiting -= 1;
                    if running.waiting == 0 { flights.remove(self.key) } else { None }
                }
                // Forgotten, and perhaps another one is running.
                _ => None,
            }
        };
        drop(ended);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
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

    /// A failed load is an error for the caller that started it. Those who joined it load on their own, once, and so each
    /// has an error of its own, of the kind that its load had.
    #[tokio::test(start_paused = true)]
    async fn callers_that_joined_a_failed_load_try_again() {
        let (flights, loads) = (Flights::default(), Loads::new(1));
        let results = join_all((0..8).map(|_| flights.load(&"k", loads.load()))).await;
        assert!(matches!(results[0], Err(Error::Conflict(_))), "{:?}", results[0]);
        assert!(results[1..].iter().all(Result::is_ok), "{results:?}");
        assert_eq!(loads.started(), 8);

        let broken = Loads::new(usize::MAX);
        let began = tokio::time::Instant::now();
        let results = join_all((0..8).map(|_| flights.load(&"k", broken.load()))).await;
        assert!(results.iter().all(|r| matches!(r, Err(Error::Conflict(_)))), "{results:?}");
        assert_eq!((broken.started(), began.elapsed()), (8, Duration::from_millis(120)));
    }

    /// Nothing is kept of a load once nobody waits for it, whether it ended, failed, or was given up.
    #[tokio::test(start_paused = true)]
    async fn a_load_is_forgotten_when_it_ends() {
        let (flights, loads) = (Flights::default(), Loads::new(1));
        let kept = || lock(&flights.0).len();
        assert!(flights.load(&"k", loads.load()).await.is_err());
        assert_eq!(kept(), 0);
        flights.load(&"k", loads.load()).await.unwrap();
        assert_eq!(kept(), 0);
        let gone = tokio::time::timeout(Duration::from_millis(20), flights.load(&"k", loads.load())).await;
        assert!(gone.is_err());
        assert_eq!(kept(), 0);
        // The one that was forgotten leaves the next one alone.
        let next = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            flights.forget(&"k");
            flights.load(&"k", loads.load()).await.unwrap();
        };
        let last = async {
            tokio::time::sleep(Duration::from_millis(70)).await;
            (kept(), flights.load(&"k", loads.load()).await.unwrap().1)
        };
        let (_, (), last) = tokio::join!(flights.load(&"k", loads.load()), next, last);
        assert_eq!((last, loads.started(), kept()), ((1, 4), 5, 0));
    }
}
