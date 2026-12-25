//! A model of one old day of a table that 0.7.0 wrote, with a rollup, while another program deletes readings. It has
//! the rule of [`super::taken`] in a few lines. So many random histories tell how often the rule is wrong, and some of
//! each kind tell whether the engine decides as the model does.

use std::collections::{BTreeMap, BTreeSet};

use arrow::record_batch::RecordBatch;
use futures::StreamExt;

use super::taken::tests::{OLD, drop_day, expire_to, is_taken_for_dropped, refresh, refreshed_table, replace};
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
    readings: BTreeSet<i64>,
    sequence: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Operation {
    Append,
    Delete,
    Overwrite,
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
    /// The retention of 0.7.0.
    Drop,
    /// All snapshots expire but the newest ones.
    ExpireTo(usize),
}

/// What the rule looks at. The model can leave out each, to see what it is good for.
#[derive(Clone, Copy)]
struct Rule {
    counts_copies_once: bool,
    only_files_the_rollup_reflects: bool,
    no_drop: bool,
}

const RULE: Rule = Rule { counts_copies_once: true, only_files_the_rollup_reflects: true, no_drop: true };

struct Day {
    snapshots: Vec<Snapshot>,
    sequence: usize,
    /// The readings that the rollup counts, and the commit that it reflects.
    bucket: BTreeSet<i64>,
    reflects: usize,
    /// What the retention took.
    dropped: BTreeSet<i64>,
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
        let kind = random.below(9);
        if kind == 0 {
            self.append_new(1 + random.below(5));
            return None;
        }
        if kind <= 2 {
            return Some(Step::Refresh);
        }
        if kind == 3 {
            return Some(Step::ExpireTo(1 + random.below(self.snapshots.len())));
        }
        let files = self.files().len();
        (files > 0).then(|| match kind {
            4 => Step::Append(random.some_of(&there, 5)),
            5 => Step::TakeFile(random.below(files)),
            6 => {
                let gone = random.some_of(&there, there.len());
                let touched: Vec<_> = (0..files).filter(|i| !self.files()[*i].readings.is_disjoint(&gone)).collect();
                let rest = &union(touched.iter().map(|i| &self.files()[*i])) - &gone;
                Step::Rewrite(touched, rest)
            }
            // Without the copies.
            7 => Step::Rewrite((0..files).collect(), there),
            _ => Step::Drop,
        })
    }

    fn apply(&mut self, step: Step) {
        let files = self.files().to_vec();
        let file = |readings: &BTreeSet<i64>| File { readings: readings.clone(), sequence: self.sequence + 1 };
        let without = |gone: &[usize]| -> Vec<_> {
            files.iter().enumerate().filter(|(i, _)| !gone.contains(i)).map(|(_, f)| f.clone()).collect()
        };
        let commit = match &step {
            Step::Append(readings) => Some((Operation::Append, [&files[..], &[file(readings)]].concat(), true)),
            Step::TakeFile(i) => Some((Operation::Delete, without(&[*i]), false)),
            Step::Rewrite(gone, rest) => {
                let rest = (!rest.is_empty()).then(|| file(rest));
                Some((Operation::Overwrite, without(gone).into_iter().chain(rest).collect(), false))
            }
            Step::Drop => {
                self.dropped.extend(union(&files));
                Some((Operation::Delete, vec![], true))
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
        if let Some((operation, files, by_timelake)) = commit {
            self.sequence += 1;
            // After another program's commit there is no last-value index, and Timelake writes none.
            let has_index = by_timelake && self.snapshots.last().unwrap().has_index;
            self.snapshots.push(Snapshot { sequence: self.sequence, operation, files, has_index });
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

    fn is_taken_for_dropped(&self, rule: Rule) -> bool {
        let reflected = |f: &&File| f.sequence <= self.reflects;
        let seen = rows(self.files().iter().filter(reflected)) == self.bucket.len();
        self.is_short() && !seen && !self.was_whole(rule)
    }

    /// Whether the table had as many readings as the rollup counts before a commit, and none can be a drop.
    fn was_whole(&self, rule: Rule) -> bool {
        let mut was_whole = false;
        for pair in self.snapshots.windows(2) {
            let (before, after) = (&pair[0], &pair[1]);
            let left: BTreeSet<_> = after.files.iter().map(|f| f.sequence).collect();
            if before.files.iter().all(|f| left.contains(&f.sequence)) {
                continue;
            }
            let lost_index = before.has_index && !after.has_index;
            if rule.no_drop && after.operation == Operation::Delete && after.files.is_empty() && !lost_index {
                return false;
            }
            let counts = |f: &&File| !rule.only_files_the_rollup_reflects || f.sequence <= self.reflects;
            let files = before.files.iter().filter(counts);
            let had = if rule.counts_copies_once { union(files).len() } else { rows(files) };
            was_whole |= had >= self.bucket.len();
        }
        was_whole
    }

    /// Histories that differ in one of these can take different ways through the engine.
    fn kind(&self) -> [bool; 8] {
        let without = |rule| self.is_taken_for_dropped(rule);
        [
            self.has_more_to_lose(),
            self.is_short(),
            self.snapshots[0].sequence > 0,
            self.snapshots.iter().any(|s| s.operation == Operation::Overwrite),
            without(RULE),
            without(Rule { counts_copies_once: false, ..RULE }),
            without(Rule { only_files_the_rollup_reflects: false, ..RULE }),
            without(Rule { no_drop: false, ..RULE }),
        ]
    }
}

/// Among the first `n` histories: those with dropped readings that only the rollup has, and how many of them the rule
/// takes for a day with deletes. Then those without, but with deleted readings that the rollup has, and how many of
/// them it takes for dropped.
fn judge(n: u64) -> [usize; 4] {
    let mut counts = [0; 4];
    for day in (0..n).map(Day::new) {
        let taken = day.is_taken_for_dropped(RULE);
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
            Step::Drop => drop_day(&store).await,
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
    assert!(seeds.len() > 25 * of_each_kind, "{}", seeds.len());
    let runs = seeds.into_iter().map(|seed| async move { (seed, tokio::spawn(engine(seed)).await.unwrap()) });
    let mut runs = futures::stream::iter(runs).buffer_unordered(16);
    let mut wrong = vec![];
    while let Some((seed, taken)) = runs.next().await {
        let day = Day::new(seed);
        if taken != day.is_taken_for_dropped(RULE) {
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
    compare(20_000, 2).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes minutes: for changes of the rule, in the model or in the engine"]
async fn the_engine_decides_as_the_model_in_many_histories() {
    compare(300_000, 40).await;
    // These numbers are in spec 27.
    assert_eq!(judge(300_000), [81_707, 4, 110_752, 18_837]);
}
