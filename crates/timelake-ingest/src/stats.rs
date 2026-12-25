//! What a pipeline has done since it was opened, and what it can't do now.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

/// The wait before the first retry; it doubles up to the longest.
const FIRST_RETRY: Duration = Duration::from_millis(200);
const LONGEST_RETRY: Duration = Duration::from_secs(30);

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
    /// Batches that were in the table already.
    pub duplicates: u64,
    /// Commits of rows to the output table.
    pub commits: u64,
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
    /// The failure being retried now, or what stopped the pipeline, if there is one.
    pub failing: Option<String>,
    /// Batches accepted and not committed yet.
    pub held_batches: usize,
    /// Bytes of them.
    pub held_bytes: usize,
}

#[derive(Debug, Default)]
pub(crate) struct Counters {
    /// The pipeline's name, for its logs.
    pub pipeline: String,
    pub batches: AtomicU64,
    pub messages: AtomicU64,
    pub refused: AtomicU64,
    pub rows: AtomicU64,
    pub rejected: AtomicU64,
    pub ignored: AtomicU64,
    pub duplicates: AtomicU64,
    pub commits: AtomicU64,
    pub panics: AtomicU64,
    pub events: AtomicU64,
    pub rule_skips: AtomicU64,
    pub rule_unknown_times: AtomicU64,
    pub rule_errors: AtomicU64,
    pub rule_series_forgotten: AtomicU64,
    pub rule_rows_forgotten: AtomicU64,
    /// By part of the source.
    skipped_commits: Mutex<BTreeMap<String, SkippedCommits>>,
    failures: AtomicU64,
    failing_rules: Mutex<BTreeMap<String, String>>,
    /// What is being tried again, in the order it was started.
    failing: Mutex<BTreeMap<u64, String>>,
    retries: AtomicU64,
    stopped: OnceLock<String>,
}

/// The commits that rules failed on, in one part of the source.
#[derive(Debug, Default)]
pub(crate) struct SkippedCommits {
    pub count: usize,
    /// The rules that go on without one, and why.
    pub failing: BTreeMap<String, String>,
}

/// Adds `n` to a counter.
pub(crate) fn add(counter: &AtomicU64, n: usize) {
    counter.fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
}

impl Counters {
    pub(crate) fn new(pipeline: String) -> Self {
        Self { pipeline, ..Self::default() }
    }

    /// Something to be tried until it works; `what` completes "can't …".
    pub(crate) fn retry<'c>(&'c self, what: &'c str) -> Retry<'c> {
        Retry { counters: self, what, id: self.retries.fetch_add(1, Ordering::Relaxed), wait: FIRST_RETRY }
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
        // By itself: a lock that is taken in the expression below is held until its end.
        let rule_skipped_commits = self.skipped().values().map(|skipped| skipped.count).sum();
        Stats {
            batches: get(&self.batches),
            messages: get(&self.messages),
            refused: get(&self.refused),
            rows: get(&self.rows),
            rejected: get(&self.rejected),
            ignored: get(&self.ignored),
            duplicates: get(&self.duplicates),
            commits: get(&self.commits),
            failures: get(&self.failures),
            panics: get(&self.panics),
            events: get(&self.events),
            rule_skips: get(&self.rule_skips),
            rule_unknown_times: get(&self.rule_unknown_times),
            rule_errors: get(&self.rule_errors),
            rule_series_forgotten: get(&self.rule_series_forgotten),
            rule_rows_forgotten: get(&self.rule_rows_forgotten),
            rule_skipped_commits,
            failing_rules: self.all_failing_rules(),
            failing: self.stopped.get().cloned().or_else(|| self.failing().values().next().cloned()),
            ..Stats::default()
        }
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

    fn failing(&self) -> MutexGuard<'_, BTreeMap<u64, String>> {
        self.failing.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Something that is tried until it works. While it doesn't, [`Stats::failing`] says so.
#[derive(Debug)]
pub(crate) struct Retry<'c> {
    counters: &'c Counters,
    what: &'c str,
    id: u64,
    wait: Duration,
}

impl Retry<'_> {
    /// Reports that an attempt failed with `error`, and waits until it is time for the next one.
    pub(crate) async fn after(&mut self, error: impl fmt::Display) {
        let failure = format!("can't {}: {error}", self.what);
        tracing::error!(pipeline = %self.counters.pipeline, "{failure}; trying again within {:?}", self.wait);
        self.counters.failed();
        self.counters.failing().insert(self.id, failure);
        tokio::time::sleep(self.wait.mul_f64(rand::random_range(0.5..1.0))).await;
        self.wait = (self.wait * 2).min(LONGEST_RETRY);
    }
}

impl Drop for Retry<'_> {
    fn drop(&mut self) {
        self.counters.failing().remove(&self.id);
    }
}
