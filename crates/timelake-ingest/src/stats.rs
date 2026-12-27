//! What a pipeline has done since it was opened, and what it can't do now.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::functions::{FunctionStats, Status};
use crate::maintenance::Maintenance;

/// The wait before the first retry; it doubles up to the longest.
pub(crate) const FIRST_RETRY: Duration = Duration::from_millis(200);
pub(crate) const LONGEST_RETRY: Duration = Duration::from_secs(30);

/// Counts since the pipeline was opened, and what it holds now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Batches accepted.
    pub batches: u64,
    /// The messages in them.
    pub messages: u64,
    /// Batches refused because the pipeline was full.
    pub refused: u64,
    /// Rows written to the output table.
    pub rows: u64,
    /// Records written to the dead-letter table.
    pub rejected: u64,
    /// Lines of line protocol left out, since `unknown_fields: ignore` leaves out all of their fields.
    pub ignored: u64,
    /// Batches that were in the table already. One that comes again while the first is still in the pipeline waits for
    /// the same commit, and isn't counted.
    pub duplicates: u64,
    /// Batches that weren't stored since the table's schema had changed, and that have to be read again
    /// ([`WaitError::SchemaChanged`](crate::WaitError::SchemaChanged)). A stream's reader does that by itself.
    pub returned: u64,
    /// Commits of rows to the output table.
    pub commits: u64,
    /// Attempts to make them: more than there are commits if other writers committed first. Those of an append that
    /// failed aren't counted, also if it turns out later that its commit was made.
    pub attempts: u64,
    /// Where the time went.
    pub spent: Spent,
    /// Attempts to write to a table, or to read one for a processor or a rule, that failed.
    pub failures: u64,
    /// Events written: each says that an incident began or ended.
    pub events: u64,
    /// Rows that the rules left out, because they were no newer than an earlier row of their series,
    /// had no time, or had one that is more than an hour ahead of the clock. Also those that a rule failed on and never
    /// looks at again, for each rule.
    pub rule_skips: u64,
    /// Rows that the rules left out, because nobody can tell which time they have in the table: they have none of
    /// their own, and came again after their batch was committed together with others, or after the table's history had
    /// lost its commit. If the rules hadn't seen them the first time, an event is missing.
    pub rule_unknown_times: u64,
    /// Batches that the rules left out, because nobody can tell which rows of the table are theirs, and nothing of them
    /// is left to look at instead: they came again like the rows above, and by now they are too large, or no rows are
    /// made of them any more. If the rules hadn't seen them the first time, events are missing.
    pub rule_unknown_batches: u64,
    /// Rows on which a rule's condition failed, such as a division by zero. They don't count for it.
    pub rule_errors: u64,
    /// Series and groups that the rules have forgotten, since there are more than `limits.max_rule_series`.
    pub rule_series_forgotten: u64,
    /// Rows that rules with `late_rows: count` no longer remember, since there are more than `limits.max_occurrences` of
    /// a series or group, or more than ten times `limits.max_rule_series` of all. A row that is older than those that
    /// are left doesn't count any more, and is one of [`Self::rule_skips`].
    pub rule_rows_forgotten: u64,
    /// Commits that a rule failed on, and has to look at again. Counted for each rule, in the parts of the source
    /// that this process has looked at. Not since the pipeline was opened, but now.
    pub rule_skipped_commits: usize,
    /// Batches whose records made the pipeline panic. They are dead letters, and each is a bug to
    /// report.
    pub panics: u64,
    /// The rules that don't do all of their work now, each with the reason, and also rule sets, such as
    /// `rule set "north"`. A rule can't be used, or a setting of it: its column isn't there, say. Or it goes on without a
    /// commit that it failed on. Or somebody has removed the files of a rule set.
    pub failing_rules: BTreeMap<String, String>,
    /// The failure being retried now, or what stopped the pipeline, if there is one. A call to a stream counts once it
    /// has failed for a minute.
    pub failing: Option<String>,
    /// Batches with an id wait until `timelake maintain` has run: somebody deleted a file that says which ids a table
    /// has. `failing` names it.
    pub batch_ids_lost: bool,
    /// The most commits that a table has got since its maintenance began last, while there is some to do.
    pub commits_behind: usize,
    /// Batches accepted and not committed yet.
    pub held_batches: usize,
    /// Bytes of them.
    pub held_bytes: usize,
    /// The inputs that read from another service, by name, and whether it answered last.
    pub connected: BTreeMap<String, bool>,
    /// Those of them that read a stream.
    pub streams: BTreeMap<String, StreamStats>,
    /// The functions, by name.
    pub functions: BTreeMap<String, FunctionStats>,
}

/// The time that the batches took in each step since the pipeline was opened. Steps of several batches can run at the
/// same time, so all of it together can be more than the time since then.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Spent {
    /// Making rows of the records, which includes a decoder of your own.
    pub decoding: Duration,
    /// Writing the rows to files of the output table. An append that found some of its batches in the table is here as a
    /// whole, with its wait for a turn to commit.
    pub writing: Duration,
    /// Committing them, with all attempts.
    pub committing: Duration,
    /// Waiting before a commit for maintenance that is too far behind.
    pub waiting: Duration,
    /// What the rules do with a batch before it is acknowledged: reading its rows again if the table has them already,
    /// looking at them, storing their state, and writing events. What they do by the clock isn't here.
    pub judging: Duration,
    /// Maintenance of all tables after their commits, beside the other steps.
    pub maintaining: Duration,
    /// Attempts that count as [`Stats::failures`], and the waits after them. An append that failed is here, and not in
    /// `writing` or `committing`. A processor's reads of a table are in `decoding` as well.
    pub failing: Duration,
}

/// How far an input is with its stream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamStats {
    /// This process reads the stream. If not, it waits to take over from the one that does.
    pub reads: bool,
    /// For each shard, how far the table is behind it. Empty while another process reads.
    pub behind: BTreeMap<String, Duration>,
    /// How often records were lost, since the stream had deleted them before they were read.
    pub gaps: u64,
    /// The shards of which nothing has come into the table for more than ten minutes, although this process reads
    /// them. One without new records isn't among them.
    pub stalled: usize,
}

/// What an input that reads a stream reports.
#[cfg(feature = "kinesis")]
#[derive(Debug, Default)]
pub(crate) struct StreamStatus(Mutex<StreamNow>);

#[cfg(feature = "kinesis")]
#[derive(Clone, Debug, Default)]
pub(crate) struct StreamNow {
    pub reads: bool,
    /// The last call of each kind to the stream, and to each of its shards, had an answer.
    pub connected: bool,
    /// What doesn't work, if that has lasted.
    pub failing: Option<String>,
    /// For each shard, until when (ms) the table has what arrived.
    pub complete_until: BTreeMap<String, i64>,
    pub gaps: u64,
    pub stalled: usize,
}

#[cfg(feature = "kinesis")]
impl StreamStatus {
    pub(crate) fn lock(&self) -> MutexGuard<'_, StreamNow> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stats(&self) -> StreamStats {
        let StreamNow { reads, complete_until, gaps, stalled, .. } = self.lock().clone();
        let now = chrono::Utc::now().timestamp_millis();
        let behind = |until: i64| Duration::from_millis(u64::try_from(now.saturating_sub(until)).unwrap_or(0));
        let behind = complete_until.into_iter().map(|(shard, until)| (shard, behind(until))).collect();
        StreamStats { reads, behind, gaps, stalled }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Counters {
    /// The pipeline's name, for its logs.
    pub pipeline: String,
    /// What follows its commits.
    pub maintenance: Arc<Maintenance>,
    pub batches: AtomicU64,
    pub messages: AtomicU64,
    pub refused: AtomicU64,
    pub rows: AtomicU64,
    pub rejected: AtomicU64,
    pub ignored: AtomicU64,
    pub duplicates: AtomicU64,
    pub returned: AtomicU64,
    pub commits: AtomicU64,
    pub attempts: AtomicU64,
    pub decoding: Timer,
    pub writing: Timer,
    pub committing: Timer,
    pub waiting: Timer,
    pub judging: Timer,
    pub failing_for: Timer,
    pub panics: AtomicU64,
    pub events: AtomicU64,
    pub rule_skips: AtomicU64,
    pub rule_unknown_times: AtomicU64,
    pub rule_unknown_batches: AtomicU64,
    pub rule_errors: AtomicU64,
    pub rule_series_forgotten: AtomicU64,
    pub rule_rows_forgotten: AtomicU64,
    /// By part of the source.
    skipped_commits: Mutex<BTreeMap<String, SkippedCommits>>,
    failures: AtomicU64,
    failing_rules: Mutex<BTreeMap<String, String>>,
    /// What is being tried again, in the order it was started.
    failing: Mutex<BTreeMap<u64, Failure>>,
    retries: AtomicU64,
    stopped: OnceLock<String>,
    /// When the last batch arrived that is committed (µs), as all before it are.
    pub committed_until: AtomicI64,
    /// By name.
    functions: Mutex<BTreeMap<String, Arc<Status>>>,
    #[cfg(feature = "kinesis")]
    streams: Mutex<BTreeMap<String, Arc<StreamStatus>>>,
}

/// The commits that rules failed on, in one part of the source.
#[derive(Debug, Default)]
pub(crate) struct SkippedCommits {
    pub count: usize,
    /// The rules that go on without one, and why.
    pub failing: BTreeMap<String, String>,
}

/// Time spent on something, in µs.
#[derive(Debug, Default)]
pub(crate) struct Timer(AtomicU64);

impl Timer {
    pub(crate) fn add(&self, time: Duration) {
        self.0.fetch_add(u64::try_from(time.as_micros()).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    pub(crate) fn total(&self) -> Duration {
        Duration::from_micros(self.0.load(Ordering::Relaxed))
    }
}

/// Adds `n` to a counter.
pub(crate) fn add(counter: &AtomicU64, n: usize) {
    counter.fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
}

impl Counters {
    /// Those of the pipeline of that name. A table of it may get so many commits before its maintenance is waited for.
    pub(crate) fn new(pipeline: &str, max_commits_behind: usize) -> Self {
        let maintenance = Arc::new(Maintenance::new(max_commits_behind));
        Self { pipeline: pipeline.into(), maintenance, ..Self::default() }
    }

    /// Something to be tried until it works; `what` completes "can't …".
    pub(crate) fn retry<'c>(&'c self, what: &'c str) -> Retry<'c> {
        let id = self.retries.fetch_add(1, Ordering::Relaxed);
        Retry { counters: self, what, id, backoff: Backoff::default(), began: Instant::now() }
    }

    /// An attempt failed.
    pub(crate) fn failed(&self) {
        add(&self.failures, 1);
    }

    /// The pipeline can't go on, and this is why.
    pub(crate) fn stop(&self, why: &str) {
        tracing::error!(pipeline = %self.pipeline, "stopped: {why}");
        // The first reason is the one the pipeline stopped for.
        let _ = self.stopped.set(why.into());
    }

    /// The rules and rule sets that can't be used now, or not all of them, and why.
    pub(crate) fn failing_rules(&self, now: BTreeMap<String, String>) {
        let mut before = self.failing_rules.lock().unwrap_or_else(PoisonError::into_inner);
        for (rule, why) in now.iter().filter(|(rule, why)| before.get(*rule) != Some(why)) {
            tracing::error!(pipeline = %self.pipeline, %rule, "a rule doesn't do all of its work: {why}");
        }
        for rule in before.keys().filter(|rule| !now.contains_key(*rule)) {
            tracing::info!(pipeline = %self.pipeline, %rule, "the rule does all of its work again");
        }
        *before = now;
    }

    pub(crate) fn snapshot(&self) -> Stats {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        // By themselves: a lock that is taken in the expression below is held until its end.
        let rule_skipped_commits = self.skipped().values().map(|skipped| skipped.count).sum();
        let functions = self.functions.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let functions = functions.into_iter().map(|(name, status)| (name, status.get())).collect();
        let batch_ids_lost = self.failing().values().any(|failure| failure.ids_lost);
        Stats {
            batches: get(&self.batches),
            messages: get(&self.messages),
            refused: get(&self.refused),
            rows: get(&self.rows),
            rejected: get(&self.rejected),
            ignored: get(&self.ignored),
            duplicates: get(&self.duplicates),
            returned: get(&self.returned),
            commits: get(&self.commits),
            attempts: get(&self.attempts),
            spent: Spent {
                decoding: self.decoding.total(),
                writing: self.writing.total(),
                committing: self.committing.total(),
                waiting: self.waiting.total(),
                judging: self.judging.total(),
                maintaining: self.maintenance.spent.total(),
                failing: self.failing_for.total(),
            },
            failures: get(&self.failures),
            panics: get(&self.panics),
            events: get(&self.events),
            rule_skips: get(&self.rule_skips),
            rule_unknown_times: get(&self.rule_unknown_times),
            rule_unknown_batches: get(&self.rule_unknown_batches),
            rule_errors: get(&self.rule_errors),
            rule_series_forgotten: get(&self.rule_series_forgotten),
            rule_rows_forgotten: get(&self.rule_rows_forgotten),
            rule_skipped_commits,
            failing_rules: self.all_failing_rules(),
            failing: self
                .stopped
                .get()
                .cloned()
                .or_else(|| self.failing().values().next().map(|failure| failure.why.clone()))
                .or_else(|| self.failing_stream()),
            batch_ids_lost,
            commits_behind: self.maintenance.commits_behind(),
            connected: self.connected(),
            streams: self.streams(),
            functions,
            ..Stats::default()
        }
    }

    /// Where the function `name` reports what it does.
    pub(crate) fn function(&self, name: &str) -> Arc<Status> {
        self.functions.lock().unwrap_or_else(PoisonError::into_inner).entry(name.into()).or_default().clone()
    }

    /// Until when (µs) the table has all that the streams of the inputs `names` got: `i64::MIN` if nobody knows, since
    /// one can't be read. `None` while another process reads one.
    #[cfg(feature = "kinesis")]
    pub(crate) fn streams_until(&self, names: &[String]) -> Option<i64> {
        let streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
        let mut all = i64::MAX;
        for name in names {
            let StreamNow { reads, failing, complete_until, .. } = &*streams.get(name)?.lock();
            if !reads && failing.is_none() {
                return None;
            }
            let until = complete_until.values().min().map_or(i64::MIN, |until| until.saturating_mul(1_000));
            all = all.min(until);
        }
        Some(all)
    }

    #[cfg(not(feature = "kinesis"))]
    #[expect(clippy::unused_self, clippy::unnecessary_wraps, reason = "as with an input that reads a stream")]
    pub(crate) fn streams_until(&self, _names: &[String]) -> Option<i64> {
        Some(i64::MAX)
    }

    /// Where the input `name` reports how far it is with its stream.
    #[cfg(feature = "kinesis")]
    pub(crate) fn stream(&self, name: &str) -> Arc<StreamStatus> {
        self.streams.lock().unwrap_or_else(PoisonError::into_inner).entry(name.into()).or_default().clone()
    }

    #[cfg(feature = "kinesis")]
    fn connected(&self) -> BTreeMap<String, bool> {
        let streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
        streams.iter().map(|(name, status)| (name.clone(), status.lock().connected)).collect()
    }

    #[cfg(not(feature = "kinesis"))]
    #[expect(clippy::unused_self, reason = "as with an input that reads a stream")]
    fn connected(&self) -> BTreeMap<String, bool> {
        BTreeMap::new()
    }

    /// What doesn't work with the stream of an input.
    #[cfg(feature = "kinesis")]
    fn failing_stream(&self) -> Option<String> {
        let streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
        streams.iter().find_map(|(name, status)| Some(format!("input {name:?}: {}", status.lock().failing.as_ref()?)))
    }

    #[cfg(not(feature = "kinesis"))]
    #[expect(clippy::unused_self, reason = "as with an input that reads a stream")]
    fn failing_stream(&self) -> Option<String> {
        None
    }

    #[cfg(feature = "kinesis")]
    fn streams(&self) -> BTreeMap<String, StreamStats> {
        let streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
        streams.iter().map(|(name, status)| (name.clone(), status.stats())).collect()
    }

    #[cfg(not(feature = "kinesis"))]
    #[expect(clippy::unused_self, reason = "as with an input that reads a stream")]
    fn streams(&self) -> BTreeMap<String, StreamStats> {
        BTreeMap::new()
    }

    fn all_failing_rules(&self) -> BTreeMap<String, String> {
        let mut failing = self.failing_rules.lock().unwrap_or_else(PoisonError::into_inner).clone();
        for (rule, why) in self.skipped().values().flat_map(|skipped| &skipped.failing) {
            failing.entry(rule.clone()).or_insert_with(|| why.clone());
        }
        failing
    }

    /// These commits have to be looked at again in `part` of the source.
    pub(crate) fn skipped_commits(&self, part: &str, skipped: SkippedCommits) {
        self.skipped().insert(part.into(), skipped);
    }

    /// The parts of the source with commits that a rule failed on.
    pub(crate) fn parts_with_skipped(&self) -> Vec<String> {
        self.skipped().iter().filter(|(_, skipped)| skipped.count > 0).map(|(part, _)| part.clone()).collect()
    }

    fn skipped(&self) -> MutexGuard<'_, BTreeMap<String, SkippedCommits>> {
        self.skipped_commits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn failing(&self) -> MutexGuard<'_, BTreeMap<u64, Failure>> {
        self.failing.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Waits between attempts: twice as long each time, up to the longest.
#[derive(Debug)]
pub(crate) struct Backoff(Duration);

impl Default for Backoff {
    fn default() -> Self {
        Self(FIRST_RETRY)
    }
}

impl Backoff {
    /// How long to wait now: up to half of it less, so that many who failed together don't try again
    /// together.
    pub(crate) fn next(&mut self) -> Duration {
        let wait = self.0;
        self.0 = (wait * 2).min(LONGEST_RETRY);
        wait.mul_f64(rand::random_range(0.5..1.0))
    }
}

/// Why an attempt failed.
#[derive(Debug)]
pub(crate) struct Failure {
    why: String,
    /// Only maintenance of the table helps.
    ids_lost: bool,
}

impl From<timelake::Error> for Failure {
    fn from(e: timelake::Error) -> Self {
        Self { why: e.to_string(), ids_lost: matches!(e, timelake::Error::BatchIdsLost(_)) }
    }
}

impl From<String> for Failure {
    fn from(why: String) -> Self {
        Self { why, ids_lost: false }
    }
}

impl From<&str> for Failure {
    fn from(why: &str) -> Self {
        why.to_owned().into()
    }
}

/// Something that is tried until it works. While it doesn't, [`Stats::failing`] says so.
#[derive(Debug)]
pub(crate) struct Retry<'c> {
    counters: &'c Counters,
    what: &'c str,
    id: u64,
    backoff: Backoff,
    /// When the present attempt began.
    began: Instant,
}

impl Retry<'_> {
    /// How long the present attempt has taken so far.
    pub(crate) fn took(&self) -> Duration {
        self.began.elapsed()
    }

    /// Reports that an attempt failed with `error`, and waits until it is time for the next one.
    pub(crate) async fn after(&mut self, error: impl Into<Failure>) {
        let (error, wait) = (error.into(), self.backoff.next());
        let failure = Failure { why: format!("can't {}: {}", self.what, error.why), ..error };
        tracing::error!(pipeline = %self.counters.pipeline, "{}; trying again in {wait:?}", failure.why);
        self.counters.failed();
        self.counters.failing().insert(self.id, failure);
        tokio::time::sleep(wait).await;
        self.counters.failing_for.add(self.began.elapsed());
        self.began = Instant::now();
    }
}

impl Drop for Retry<'_> {
    fn drop(&mut self) {
        self.counters.failing().remove(&self.id);
    }
}
