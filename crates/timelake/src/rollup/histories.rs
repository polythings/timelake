//! A model of one old day of a table that 0.7.0 wrote, with a rollup, while another program deletes readings, and late
//! ones come in, also during a drop. It has
//! the rule of [`super::taken`] in a few lines. So many random histories tell how often the rule is wrong, and some of
//! each kind tell whether the engine decides as the model does.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use arrow::record_batch::RecordBatch;
use futures::StreamExt;

use super::taken::tests::{
    OLD, compact, drop_files, expire_to, is_taken_for_dropped, refresh, refreshed_table, replace,
};
use super::tests::{days, days_ago, without_record};
use crate::testing::{batch, no_maintenance, reopen};

/// A linear congruential generator: the same histories in each run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        usize::try_from(self.0 >> 33).unwrap() % n
    }

    /// Between one and `most` of `all`.
    fn some_of(&mut self, all: &BTreeSet<i64>, most: usize) -> BTreeSet<i64> {
        let mut left: Vec<_> = all.iter().copied().collect();
        let n = 1 + self.below(most.min(left.len()));
        (0..n).map(|_| left.swap_remove(self.below(left.len()))).collect()
    }
}

/// A data file of the day: its readings, by their minute.
#[derive(Clone, Debug)]
struct File {
    /// The commit that added it.
    commit: usize,
    /// The one that it counts as.
    sequence: usize,
    readings: BTreeSet<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Operation {
    Append,
    Delete,
    Overwrite,
    Replace,
}

#[derive(Clone, Debug)]
struct Snapshot {
    sequence: usize,
    operation: Operation,
    files: Vec<File>,
    has_index: bool,
}

#[derive(Debug)]
enum Step {
    /// Late readings, or copies of some that are there.
    Append(BTreeSet<i64>),
    /// Another program deletes a file.
    TakeFile(usize),
    /// Another program writes some files anew, as one with these readings.
    Rewrite(Vec<usize>, BTreeSet<i64>),
    Refresh,
    /// 0.7.0 merges some files, which have these readings, or those of another day. Its engine keeps the last-value
    /// index, its shared writer doesn't.
    Compact(Range<usize>, BTreeSet<i64>, bool),
    /// The retention of 0.7.0 drops this many files, the oldest. What came in since it began stays.
    Drop(usize),
    /// All snapshots expire but the newest ones.
    ExpireTo(usize),
}

/// A part of the rule. The model can leave one out, to see what it is good for.
#[derive(Clone, Copy, PartialEq)]
enum Part {
    CopiesCountOnce,
    OnlyFilesTheRollupReflects,
    NoDrop,
    DropsLeaveLaterFiles,
}

struct Day {
    snapshots: Vec<Snapshot>,
    sequence: usize,
    /// The readings that the rollup counts, and the commit that it reflects.
    bucket: BTreeSet<i64>,
    reflects: usize,
    /// What the retention took.
    dropped: BTreeSet<i64>,
    left_by_a_drop: bool,
    readings: i64,
    steps: Vec<Step>,
}

fn union<'a>(files: impl IntoIterator<Item = &'a File>) -> BTreeSet<i64> {
    files.into_iter().flat_map(|f| f.readings.iter().copied()).collect()
}

fn rows<'a>(files: impl IntoIterator<Item = &'a File>) -> usize {
    files.into_iter().map(|f| f.readings.len()).sum()
}

impl Day {
    /// The history with this number: up to ten readings that the rollup has, up to seven steps, and late readings.
    fn new(seed: u64) -> Self {
        let mut random = Random(seed);
        let first = Snapshot { sequence: 0, operation: Operation::Append, files: vec![], has_index: true };
        let mut day = Self {
            snapshots: vec![first],
            sequence: 0,
            bucket: BTreeSet::new(),
            reflects: 0,
            dropped: BTreeSet::new(),
            left_by_a_drop: false,
            readings: 0,
            steps: vec![],
        };
        day.append_new(1 + random.below(8));
        day.apply(Step::Refresh);
        for _ in 0..=random.below(7) {
            if let Some(step) = day.random_step(&mut random) {
                day.apply(step);
            }
        }
        day.append_new(1 + random.below(3));
        day
    }

    fn append_new(&mut self, n: usize) {
        let first = self.readings;
        self.readings += i64::try_from(n).unwrap();
        self.apply(Step::Append((first..self.readings).collect()));
    }

    fn files(&self) -> &[File] {
        &self.snapshots.last().unwrap().files
    }

    /// `None` if there is nothing to do it with.
    fn random_step(&mut self, random: &mut Random) -> Option<Step> {
        let there = union(self.files());
        let files = self.files().len();
        match random.below(10) {
            0 => {
                self.append_new(1 + random.below(5));
                None
            }
            1 | 2 => Some(Step::Refresh),
            3 => Some(Step::ExpireTo(1 + random.below(self.snapshots.len()))),
            _ if files == 0 => None,
            4 => Some(Step::Append(random.some_of(&there, 5))),
            5 => Some(Step::TakeFile(random.below(files))),
            6 => {
                let gone = random.some_of(&there, there.len());
                let touched: Vec<_> = (0..files).filter(|i| !self.files()[*i].readings.is_disjoint(&gone)).collect();
                let rest = &union(touched.iter().map(|i| &self.files()[*i])) - &gone;
                Some(Step::Rewrite(touched, rest))
            }
            // Without the copies.
            7 => Some(Step::Rewrite((0..files).collect(), there)),
            8 => {
                let first = random.below(files);
                let n = 1 + random.below(files - first);
                let merged = first..if n > 1 { first + n } else { first };
                let readings = union(&self.files()[merged.clone()]);
                Some(Step::Compact(merged, readings, random.below(2) == 0))
            }
            _ => {
                for _ in 0..random.below(3) {
                    self.append_new(1 + random.below(5));
                }
                Some(Step::Drop(files))
            }
        }
    }

    fn apply(&mut self, step: Step) {
        let files = self.files().to_vec();
        let commit = self.sequence + 1;
        let file = |readings: &BTreeSet<i64>, sequence| File { commit, sequence, readings: readings.clone() };
        let without = |gone: &[usize]| -> Vec<_> {
            files.iter().enumerate().filter(|(i, _)| !gone.contains(i)).map(|(_, f)| f.clone()).collect()
        };
        let done = match &step {
            Step::Append(readings) => Some((Operation::Append, [&files[..], &[file(readings, commit)]].concat(), true)),
            Step::TakeFile(i) => Some((Operation::Delete, without(&[*i]), false)),
            Step::Rewrite(gone, rest) => {
                let rest = (!rest.is_empty()).then(|| file(rest, commit));
                Some((Operation::Overwrite, without(gone).into_iter().chain(rest).collect(), false))
            }
            Step::Compact(merged, readings, keeps_index) => {
                let (before, after) = (&files[..merged.start], &files[merged.end..]);
                let newest = files[merged.clone()].last().map(|f| file(readings, f.sequence));
                let files = before.iter().cloned().chain(newest).chain(after.iter().cloned());
                Some((Operation::Replace, files.collect(), *keeps_index))
            }
            Step::Drop(n) => {
                self.dropped.extend(union(&files[..*n]));
                self.left_by_a_drop |= files.len() > *n;
                Some((Operation::Delete, files[*n..].to_vec(), true))
            }
            Step::Refresh => {
                // 0.7.0 computes a bucket again if there are new files, and doesn't notice that some are gone.
                if files.iter().any(|f| f.sequence > self.reflects) {
                    self.bucket = union(&files);
                }
                self.reflects = self.sequence;
                None
            }
            Step::ExpireTo(n) => {
                self.snapshots.drain(..self.snapshots.len() - n);
                None
            }
        };
        if let Some((operation, files, keeps_index)) = done {
            self.sequence = commit;
            // Once it is lost, no append makes a new one.
            let has_index = keeps_index && self.snapshots.last().unwrap().has_index;
            self.snapshots.push(Snapshot { sequence: commit, operation, files, has_index });
        }
        self.steps.push(step);
    }

    /// Whether the table has fewer readings than the rollup counts.
    fn is_short(&self) -> bool {
        union(self.files()).len() < self.bucket.len()
    }

    /// Whether a refresh would take readings out of the rollup that nothing else has any more.
    fn has_more_to_lose(&self) -> bool {
        !(&(&self.bucket & &self.dropped) - &union(self.files())).is_empty()
    }

    fn is_taken_for_dropped(&self, without: Option<Part>) -> bool {
        let reflected = |f: &&File| f.sequence <= self.reflects;
        let seen = rows(self.files().iter().filter(reflected)) == self.bucket.len();
        self.is_short() && !seen && !self.was_whole(without)
    }

    /// Whether the table had as many readings as the rollup counts before a commit, and none can be a drop.
    fn was_whole(&self, without: Option<Part>) -> bool {
        let has = |part| without != Some(part);
        let mut was_whole = false;
        for pair in self.snapshots.windows(2) {
            let (before, after) = (&pair[0], &pair[1]);
            let left: BTreeSet<_> = after.files.iter().map(|f| f.commit).collect();
            let newest = before.files.iter().filter(|f| !left.contains(&f.commit)).map(|f| f.sequence).max();
            // The entry for the index is the only one that 0.7.0 writes.
            if newest.is_none() || after.operation == Operation::Replace && after.has_index {
                continue;
            }
            let was_there = |f: &File| !has(Part::DropsLeaveLaterFiles) || Some(f.sequence) <= newest;
            let by_another = !after.has_index && (before.has_index || after.files.iter().any(was_there));
            if has(Part::NoDrop) && after.operation == Operation::Delete && !by_another {
                return false;
            }
            let counts = |f: &&File| !has(Part::OnlyFilesTheRollupReflects) || f.sequence <= self.reflects;
            let files = before.files.iter().filter(counts);
            let had = if has(Part::CopiesCountOnce) { union(files).len() } else { rows(files) };
            was_whole |= had >= self.bucket.len();
        }
        was_whole
    }

    /// Histories that differ in one of these can take different ways through the engine.
    fn kind(&self) -> Vec<bool> {
        let did = |operation| self.snapshots.iter().any(|s| s.operation == operation);
        let expired = self.snapshots[0].sequence > 0;
        let kind = [self.has_more_to_lose(), self.is_short(), expired, self.left_by_a_drop];
        let parts = [Part::CopiesCountOnce, Part::OnlyFilesTheRollupReflects, Part::NoDrop, Part::DropsLeaveLaterFiles];
        let verdicts = std::iter::once(None).chain(parts.map(Some)).map(|without| self.is_taken_for_dropped(without));
        kind.into_iter().chain([Operation::Overwrite, Operation::Replace].map(did)).chain(verdicts).collect()
    }
}

/// Among the first `n` histories: those with dropped readings that only the rollup has, and how many of them the rule
/// takes for a day with deletes. Then those without, but with deleted readings that the rollup has, and how many of
/// them it takes for dropped.
fn judge(n: u64) -> [usize; 4] {
    let mut counts = [0; 4];
    for day in (0..n).map(Day::new) {
        let taken = day.is_taken_for_dropped(None);
        if day.has_more_to_lose() {
            counts[0] += 1;
            counts[1] += usize::from(day.is_short() && !taken);
        } else if day.dropped.is_empty() && !day.bucket.is_subset(&union(day.files())) {
            counts[2] += 1;
            counts[3] += usize::from(taken);
        }
    }
    counts
}

fn at(readings: &BTreeSet<i64>) -> RecordBatch {
    let row = |minute: &i64| (days_ago(OLD) + minute * 60_000_000, 1, 1.5_f64.powi(i32::try_from(*minute).unwrap()));
    batch(&readings.iter().map(row).collect::<Vec<_>>())
}

/// What the engine says after the history `seed`: whether the day was dropped.
async fn engine(seed: u64) -> bool {
    let day = Day::new(seed);
    let [Step::Append(first), Step::Refresh, steps @ ..] = &day.steps[..] else { panic!("{:?}", day.steps) };
    let store = refreshed_table(&[days(&[0], 0, &[1]), at(first)]).await;
    for step in steps {
        match step {
            Step::Append(readings) => {
                let t = reopen(&store).table("iot.r").await.unwrap();
                t.append(&[at(readings)], no_maintenance()).await.unwrap();
                crate::flush().await;
            }
            Step::TakeFile(gone) => replace(&store, "delete", |i| i == *gone, &[]).await,
            Step::Rewrite(gone, rest) => {
                let rest = if rest.is_empty() { vec![] } else { vec![at(rest)] };
                replace(&store, "overwrite", |i| gone.contains(&i), &rest).await;
            }
            Step::Refresh => refresh(&store).await,
            Step::Compact(merged, readings, keeps_index) => {
                let merges = |i| merged.contains(&i);
                let readings = if readings.is_empty() { vec![] } else { vec![at(readings)] };
                compact(&store, *keeps_index, merges, &readings).await;
            }
            Step::Drop(n) => drop_files(&store, |i| i < *n).await,
            Step::ExpireTo(n) => expire_to(&store, *n).await,
        }
    }
    let t = reopen(&store).table("iot.r").await.unwrap();
    assert_eq!(t.last_value_index().is_some(), day.snapshots.last().unwrap().has_index, "{seed}: {:?}", day.steps);
    without_record(&store).await;
    is_taken_for_dropped(&store).await
}

/// Runs `of_each_kind` of the first `n` histories through the engine.
async fn compare(n: u64, of_each_kind: usize) {
    let mut kinds = BTreeMap::<_, Vec<u64>>::new();
    for seed in 0..n {
        let kind = kinds.entry(Day::new(seed).kind()).or_default();
        if kind.len() < of_each_kind {
            kind.push(seed);
        }
    }
    let seeds: Vec<_> = kinds.into_values().flatten().collect();
    assert!(seeds.len() > 60 * of_each_kind, "{}", seeds.len());
    let runs = seeds.into_iter().map(|seed| async move { (seed, tokio::spawn(engine(seed)).await.unwrap()) });
    let mut runs = futures::stream::iter(runs).buffer_unordered(16);
    let mut wrong = vec![];
    while let Some((seed, taken)) = runs.next().await {
        let day = Day::new(seed);
        if taken != day.is_taken_for_dropped(None) {
            wrong.push(format!("{seed}: {taken}, {:?}", day.steps));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn few_histories_hide_a_drop() {
    let [at_stake, lost, deleted, taken] = judge(20_000);
    assert!(at_stake > 4_000 && lost * 1_000 < at_stake, "{lost} of {at_stake}");
    assert!(deleted > 4_000 && taken * 4 < deleted, "{taken} of {deleted}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_decides_as_the_model() {
    compare(20_000, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes minutes: for changes of the rule, in the model or in the engine"]
async fn the_engine_decides_as_the_model_in_many_histories() {
    compare(300_000, 20).await;
    // These numbers are in spec 27.
    assert_eq!(judge(300_000), [64_390, 13, 107_220, 19_298]);
}
