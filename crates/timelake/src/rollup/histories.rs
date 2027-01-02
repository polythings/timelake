//! A model of a table that 0.7.0 wrote, with a rollup: one or two old days in one bucket, and two devices. Another
//! program deletes readings, and late ones come in, also during a drop. It has the rule of [`super::taken`] in a few
//! lines. So many random histories tell how often the rule is wrong, and some of each kind tell whether the engine
//! decides as the model does.

use std::collections::{BTreeMap, BTreeSet};

use arrow::record_batch::RecordBatch;
use futures::StreamExt;

use super::taken::tests::{OLD, expire_to, is_taken, refresh, refreshed_rollups, replace_as};
use super::tests::{DAY, days, days_ago, without_record};
use crate::testing::{batch, half_of_the_cores, no_maintenance, reopen};

/// A linear congruential generator: the same histories in each run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        usize::try_from(self.0 >> 33).unwrap() % n
    }

    /// Between one and `most` of `all`.
    fn some_of(&mut self, all: &Readings, most: usize) -> Readings {
        let mut left: Vec<_> = all.iter().copied().collect();
        let n = 1 + self.below(most.min(left.len()));
        (0..n).map(|_| left.swap_remove(self.below(left.len()))).collect()
    }
}

/// A reading: the first day or the second one, the device (1 or 2), and a minute that no other reading has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Reading {
    day: usize,
    device: i32,
    minute: i64,
}

type Readings = BTreeSet<Reading>;

fn of_device(readings: &Readings, device: i32) -> Readings {
    readings.iter().copied().filter(|r| r.device == device).collect()
}

/// A data file, with readings of one day.
#[derive(Clone, Debug)]
struct File {
    /// The one that it counts as. Then the day: a commit has a file for each.
    sequence: usize,
    day: usize,
    /// The commit that added it.
    commit: usize,
    readings: Readings,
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
    /// Those that the commit took out.
    gone: Vec<File>,
    has_index: bool,
    /// The snapshot before had one, or that is known to have been so.
    had_index: bool,
}

impl Snapshot {
    /// Whether it took out files of a day that a drop would have left none as old of, and nothing says that it was no
    /// drop. If there is an index still, it was one.
    fn counts_as_a_drop(&self) -> bool {
        let newest = self.gone.iter().map(|f| f.sequence).max();
        let first_left = self.files.iter().filter(|f| Some(f.sequence) <= newest).map(|f| f.day).min();
        let of_dropped = |f: &File| self.has_index || first_left.is_none_or(|first| f.day < first);
        let is_known = self.has_index || !self.had_index;
        self.operation == Operation::Delete && is_known && self.gone.iter().any(of_dropped)
    }
}

#[derive(Debug)]
enum Step {
    /// Late readings, or copies of some that are there.
    Append(Readings),
    /// Another program deletes some files.
    Take(Vec<usize>),
    /// Another program writes some files anew, with these readings.
    Rewrite(Vec<usize>, Readings),
    Refresh,
    /// 0.7.0 merges some files of a day, which have these readings, or those of another time. Its engine keeps the
    /// last-value index, its shared writer doesn't.
    Compact(Vec<usize>, Readings, bool),
    /// The retention of 0.7.0 drops these files, all that the first day had when it began, or both. What came in since
    /// then stays.
    Drop(Vec<usize>),
    /// All snapshots expire but the newest ones.
    ExpireTo(usize),
}

/// A part of the rule. The model can leave one out, to see what it is good for.
#[derive(Clone, Copy, PartialEq)]
enum Part {
    CopiesCountOnce,
    OnlyFilesTheRollupReflects,
    TogetherWithNow,
    NoDrop,
    DropsLeaveLaterFiles,
}

const PARTS: [Part; 5] = [
    Part::CopiesCountOnce,
    Part::OnlyFilesTheRollupReflects,
    Part::TogetherWithNow,
    Part::NoDrop,
    Part::DropsLeaveLaterFiles,
];

struct History {
    /// One day, or two.
    days: usize,
    snapshots: Vec<Snapshot>,
    sequence: usize,
    /// The readings that the rollup counts, and the commit that it reflects.
    bucket: Readings,
    reflects: usize,
    /// What the retention took.
    dropped: Readings,
    left_by_a_drop: bool,
    readings: i64,
    steps: Vec<Step>,
}

fn union<'a>(files: impl IntoIterator<Item = &'a File>) -> Readings {
    files.into_iter().flat_map(|f| f.readings.iter().copied()).collect()
}

impl History {
    /// The history with this number: up to ten readings that the rollup has, up to seven steps, and late readings.
    fn new(seed: u64) -> Self {
        let mut random = Random(seed);
        let first = Snapshot {
            sequence: 0,
            operation: Operation::Append,
            files: vec![],
            gone: vec![],
            has_index: true,
            had_index: true,
        };
        let mut history = Self {
            days: 1 + random.below(2),
            snapshots: vec![first],
            sequence: 0,
            bucket: Readings::new(),
            reflects: 0,
            dropped: Readings::new(),
            left_by_a_drop: false,
            readings: 0,
            steps: vec![],
        };
        history.append_new(8, &mut random);
        history.apply(Step::Refresh);
        for _ in 0..=random.below(7) {
            if let Some(step) = history.random_step(&mut random) {
                history.apply(step);
            }
        }
        history.append_new(3, &mut random);
        history
    }

    /// The history with this number, and then a retention that other commits come before: late readings, and whatever
    /// 0.7.0 and other programs do with files that the retention doesn't take.
    fn with_a_slow_drop(seed: u64) -> Self {
        let mut history = Self::new(seed);
        let mut random = Random(seed ^ 0x5EED);
        let days = 1 + random.below(history.days);
        let planned: BTreeSet<_> = history.files().iter().filter(|f| f.day < days).map(|f| (f.commit, f.day)).collect();
        let indices = |history: &Self| history.files_with(|f| planned.contains(&(f.commit, f.day)));
        for _ in 0..=random.below(5) {
            let step = history.random_step(&mut random);
            let taken = indices(&history);
            let is_apart = |step: &Step| match step {
                Step::Take(gone) | Step::Rewrite(gone, _) | Step::Compact(gone, ..) => {
                    gone.iter().all(|i| !taken.contains(i))
                }
                Step::Drop(_) => false,
                Step::Append(_) | Step::Refresh | Step::ExpireTo(_) => true,
            };
            if let Some(step) = step.filter(is_apart) {
                history.apply(step);
            }
        }
        let taken = indices(&history);
        if !taken.is_empty() {
            history.apply(Step::Drop(taken));
        }
        history.append_new(3, &mut random);
        history
    }

    /// Up to `most` new readings, of one device or both, and of one day or both.
    fn append_new(&mut self, most: usize, random: &mut Random) {
        let (n, days, devices) = (1 + random.below(most), random.below(3), random.below(3));
        let mut new = Readings::new();
        for i in 0..n {
            let one_of = |which: usize, i: usize| if which < 2 { which } else { i % 2 };
            let day = one_of(days, i / 2).min(self.days - 1);
            let device = if one_of(devices, i) == 0 { 1 } else { 2 };
            new.insert(Reading { day, device, minute: self.readings });
            self.readings += 1;
        }
        self.apply(Step::Append(new));
    }

    /// Those that are there, sorted by their sequence number and day.
    fn files(&self) -> &[File] {
        &self.snapshots.last().unwrap().files
    }

    fn files_with(&self, has: impl Fn(&File) -> bool) -> Vec<usize> {
        (0..self.files().len()).filter(|i| has(&self.files()[*i])).collect()
    }

    /// `None` if there is nothing to do it with.
    fn random_step(&mut self, random: &mut Random) -> Option<Step> {
        let there = union(self.files());
        let files = self.files().len();
        let device = if random.below(2) == 0 { 1 } else { 2 };
        match random.below(10) {
            0 => {
                self.append_new(5, random);
                None
            }
            1 | 2 => Some(Step::Refresh),
            3 => Some(Step::ExpireTo(1 + random.below(self.snapshots.len()))),
            _ if files == 0 => None,
            4 => Some(Step::Append(random.some_of(&there, 5))),
            5 => {
                let of_device = self.files_with(|f| f.readings.iter().all(|r| r.device == device));
                let taken = if random.below(2) == 0 { vec![random.below(files)] } else { of_device };
                (!taken.is_empty()).then_some(Step::Take(taken))
            }
            6 => {
                let some = random.below(2) == 0;
                let gone = if some { random.some_of(&there, there.len()) } else { of_device(&there, device) };
                let touched = self.files_with(|f| !f.readings.is_disjoint(&gone));
                let rest = &union(touched.iter().map(|i| &self.files()[*i])) - &gone;
                (!touched.is_empty()).then_some(Step::Rewrite(touched, rest))
            }
            // Without the copies.
            7 => Some(Step::Rewrite((0..files).collect(), there)),
            8 => {
                let day = random.below(self.days);
                let of_day = self.files_with(|f| f.day == day);
                let first = random.below(of_day.len().max(1));
                let n = 1 + random.below(of_day.len().saturating_sub(first).max(1));
                let merged = if n > 1 { of_day[first..first + n].to_vec() } else { vec![] };
                let readings = union(merged.iter().map(|i| &self.files()[*i]));
                Some(Step::Compact(merged, readings, random.below(2) == 0))
            }
            _ => {
                let days = 1 + random.below(self.days);
                let planned = self.files_with(|f| f.day < days);
                for _ in 0..random.below(3) {
                    self.append_new(5, random);
                }
                (!planned.is_empty()).then_some(Step::Drop(planned))
            }
        }
    }

    fn apply(&mut self, step: Step) {
        let files = self.files().to_vec();
        let commit = self.sequence + 1;
        // One for each day.
        let written = |readings: &Readings, sequence| -> Vec<File> {
            let of = |day| readings.iter().copied().filter(|r| r.day == day).collect::<Readings>();
            let files = (0..self.days).map(|day| File { sequence, day, commit, readings: of(day) });
            files.filter(|f| !f.readings.is_empty()).collect()
        };
        let with = |gone: &[usize], new: Vec<File>| -> Vec<File> {
            let left = files.iter().enumerate().filter(|(i, _)| !gone.contains(i)).map(|(_, f)| f.clone());
            let mut files: Vec<_> = left.chain(new).collect();
            files.sort_by_key(|f| (f.sequence, f.day));
            files
        };
        let done = match &step {
            Step::Append(readings) => Some((Operation::Append, with(&[], written(readings, commit)), true)),
            Step::Take(gone) => Some((Operation::Delete, with(gone, vec![]), false)),
            Step::Rewrite(gone, rest) => Some((Operation::Overwrite, with(gone, written(rest, commit)), false)),
            Step::Compact(merged, readings, keeps_index) => {
                let newest = merged.last().map_or(commit, |i| files[*i].sequence);
                Some((Operation::Replace, with(merged, written(readings, newest)), *keeps_index))
            }
            Step::Drop(gone) => {
                let gone_files = gone.iter().map(|i| &files[*i]);
                let last = gone_files.clone().map(|f| f.day).max();
                self.dropped.extend(union(gone_files));
                let left = with(gone, vec![]);
                self.left_by_a_drop |= left.iter().any(|f| Some(f.day) <= last);
                Some((Operation::Delete, left, true))
            }
            Step::Refresh => {
                // 0.7.0 computes a bucket again if there are new files, and doesn't notice that some are gone. Without
                // new ones, it does nothing. A device without a reading keeps its bucket.
                if files.iter().any(|f| f.sequence > self.reflects) {
                    for device in [1, 2] {
                        let now = of_device(&union(&files), device);
                        if !now.is_empty() {
                            self.bucket.retain(|r| r.device != device);
                            self.bucket.extend(now);
                        }
                    }
                    self.reflects = self.sequence;
                }
                None
            }
            Step::ExpireTo(n) => {
                self.snapshots.drain(..self.snapshots.len() - n);
                // Of the oldest that is left, only its own summary tells.
                self.snapshots[0].had_index = false;
                None
            }
        };
        if let Some((operation, left, keeps_index)) = done {
            self.sequence = commit;
            // Once it is lost, no append makes a new one.
            let had_index = self.snapshots.last().unwrap().has_index;
            let has_index = keeps_index && had_index;
            let is_left = |f: &File| left.iter().any(|l| (l.commit, l.day) == (f.commit, f.day));
            let gone = files.into_iter().filter(|f| !is_left(f)).collect();
            self.snapshots.push(Snapshot { sequence: commit, operation, files: left, gone, has_index, had_index });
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

    /// Whether a retention can have made snapshot `i`, by what it took out. A retention plans with one version of the
    /// table: it takes all files of the days that are past the limit. Its commit takes just those, or none if one of them
    /// has gone. So a version must have existed in which those days had just these files. It can be one that has expired.
    fn can_be_a_drop(&self, i: usize) -> bool {
        let gone = &self.snapshots[i].gone;
        let last = gone.iter().map(|f| f.day).max();
        let of_those_days = |version: &Snapshot| -> BTreeMap<(usize, usize), usize> {
            let files = version.files.iter().filter(|f| Some(f.day) <= last);
            files.map(|f| ((f.commit, f.day), f.sequence)).collect()
        };
        let taken: BTreeMap<_, _> = gone.iter().map(|f| ((f.commit, f.day), f.sequence)).collect();
        if self.snapshots[..i].iter().any(|version| of_those_days(version) == taken) {
            return true;
        }
        // Or one that has expired. The oldest version that is known then has all of the files, since a file never comes
        // back. It has others beside them, which must have come after the newest: one that is as old, or what it was
        // merged from, was in each version that had all of them.
        let oldest = match i {
            // The version before the commit is known by what it took and what it left.
            0 => of_those_days(&self.snapshots[0]).into_iter().chain(taken.clone()).collect(),
            _ => of_those_days(&self.snapshots[0]),
        };
        let newest = taken.values().max();
        let came_later =
            |(file, sequence): (&(usize, usize), &usize)| taken.contains_key(file) || Some(sequence) > newest;
        let has_expired = i == 0 || self.snapshots[0].sequence > 0;
        has_expired && taken.keys().all(|file| oldest.contains_key(file)) && oldest.iter().all(came_later)
    }

    fn is_taken_for_dropped(&self, without: Option<Part>) -> bool {
        // The snapshots since the last refresh tell without any count.
        let is_drop = |(i, s): (usize, &Snapshot)| {
            s.sequence > self.reflects && s.counts_as_a_drop() && (s.has_index || self.can_be_a_drop(i))
        };
        self.snapshots.iter().enumerate().any(is_drop) || self.is_short() && !self.was_whole(without)
    }

    /// Whether the table had as many readings as the rollup counts before a commit, together with those that it has
    /// now, and no commit can be a drop.
    fn was_whole(&self, without: Option<Part>) -> bool {
        let has = |part| without != Some(part);
        let mut was_whole = false;
        for pair in self.snapshots.windows(2) {
            let (before, after) = (&pair[0], &pair[1]);
            let left: BTreeSet<_> = after.files.iter().map(|f| (f.commit, f.day)).collect();
            let gone: Vec<_> = before.files.iter().filter(|f| !left.contains(&(f.commit, f.day))).collect();
            // The entry for the index is the only one that 0.7.0 writes.
            if gone.is_empty() || after.operation == Operation::Replace && after.has_index {
                continue;
            }
            let (newest, last) = (gone.iter().map(|f| f.sequence).max(), gone.iter().map(|f| f.day).max());
            let was_there = |f: &File| !has(Part::DropsLeaveLaterFiles) || Some(f.sequence) <= newest;
            let is_rest = |f: &File| was_there(f) && Some(f.day) <= last;
            let by_another = !after.has_index && (before.has_index || after.files.iter().any(is_rest));
            if has(Part::NoDrop) && after.operation == Operation::Delete && !by_another {
                return false;
            }
            let counts = |f: &&File| !has(Part::OnlyFilesTheRollupReflects) || f.sequence <= self.reflects;
            let now = if has(Part::TogetherWithNow) { self.files() } else { &[] };
            let files: BTreeMap<_, _> =
                before.files.iter().chain(now).filter(counts).map(|f| ((f.commit, f.day), f)).collect();
            let rows = files.values().map(|f| f.readings.len()).sum();
            let had = if has(Part::CopiesCountOnce) { union(files.into_values()).len() } else { rows };
            was_whole |= had >= self.bucket.len();
        }
        was_whole
    }

    /// Histories that differ in one of these can take different ways through the engine.
    fn kind(&self) -> Vec<bool> {
        let did = |operation| self.snapshots.iter().any(|s| s.operation == operation);
        let expired = self.snapshots[0].sequence > 0;
        let kind = [self.days > 1, self.has_more_to_lose(), self.is_short(), expired, self.left_by_a_drop];
        let verdicts = std::iter::once(None).chain(PARTS.map(Some)).map(|without| self.is_taken_for_dropped(without));
        kind.into_iter().chain([Operation::Overwrite, Operation::Replace].map(did)).chain(verdicts).collect()
    }
}

/// Among the first `n` histories, by the rule or `without` a part of it: those with dropped readings that only the
/// rollup has, and how many of them it takes for ones with deletes. Then those without, but with deleted readings that
/// the rollup has, and how many of them it takes for ones with drops.
fn judge(n: u64, without: Option<Part>) -> [usize; 4] {
    let mut counts = [0; 4];
    for history in (0..n).map(History::new) {
        let taken = history.is_taken_for_dropped(without);
        if history.has_more_to_lose() {
            counts[0] += 1;
            counts[1] += usize::from(history.is_short() && !taken);
        } else if history.dropped.is_empty() && !history.bucket.is_subset(&union(history.files())) {
            counts[2] += 1;
            counts[3] += usize::from(taken);
        }
    }
    counts
}

/// How many days ago the first day was: the second one is in the same week, as rollups count them.
fn first_day() -> i64 {
    if (days_ago(OLD) / DAY).rem_euclid(7) == 6 { OLD + 1 } else { OLD }
}

fn at(readings: &Readings) -> RecordBatch {
    let first = days_ago(first_day());
    let row = |r: &Reading| {
        let time = first + i64::try_from(r.day).unwrap() * DAY + r.minute * 60_000_000;
        (time, r.device, 1.5_f64.powi(i32::try_from(r.minute).unwrap()))
    };
    batch(&readings.iter().map(row).collect::<Vec<_>>())
}

/// What the engine says after `history`, which has the number `seed`: whether the days were dropped.
async fn engine(seed: u64, history: History) -> bool {
    let [Step::Append(first), Step::Refresh, steps @ ..] = &history.steps[..] else { panic!("{:?}", history.steps) };
    // A day's bucket has one of the days, and the model has both in one.
    let rollups = [("r_week", "7 days"), ("r_day", "1 day")];
    let rollups = &rollups[..3 - history.days];
    let store = refreshed_rollups(rollups, &[days(&[0], 0, &[1]), at(first)]).await;
    let ages = [first_day(), first_day() - 1];
    let replace = async |kind: (&str, bool), gone: &[usize], new: &Readings| {
        let new = if new.is_empty() { vec![] } else { vec![at(new)] };
        replace_as(&store, &ages[..history.days], kind, |i| gone.contains(&i), &new).await;
    };
    for step in steps {
        match step {
            Step::Append(readings) => {
                let t = reopen(&store).table("iot.r").await.unwrap();
                t.append(&[at(readings)], no_maintenance()).await.unwrap();
                crate::flush().await;
            }
            Step::Take(gone) => replace(("delete", false), gone, &Readings::new()).await,
            Step::Rewrite(gone, rest) => replace(("overwrite", false), gone, rest).await,
            Step::Refresh => refresh(&store).await,
            Step::Compact(merged, readings, keeps_index) => replace(("replace", *keeps_index), merged, readings).await,
            Step::Drop(gone) => replace(("delete", true), gone, &Readings::new()).await,
            Step::ExpireTo(n) => expire_to(&store, *n).await,
        }
    }
    let t = reopen(&store).table("iot.r").await.unwrap();
    let has_index = history.snapshots.last().unwrap().has_index;
    assert_eq!(t.last_value_index().is_some(), has_index, "{seed}: {:?}", history.steps);
    without_record(&store).await;
    is_taken(&store, &rollups.iter().map(|(name, _)| *name).collect::<Vec<_>>()).await
}

/// Runs `of_each_kind` of the first `n` histories that `of` makes through the engine.
async fn compare(of: fn(u64) -> History, n: u64, of_each_kind: usize) {
    let mut kinds = BTreeMap::<_, Vec<u64>>::new();
    for seed in 0..n {
        let kind = kinds.entry(of(seed).kind()).or_default();
        if kind.len() < of_each_kind {
            kind.push(seed);
        }
    }
    let seeds: Vec<_> = kinds.into_values().flatten().collect();
    assert!(seeds.len() > 60 * of_each_kind, "{}", seeds.len());
    let runs = seeds.into_iter().map(|seed| async move { (seed, tokio::spawn(engine(seed, of(seed))).await.unwrap()) });
    let mut runs = futures::stream::iter(runs).buffer_unordered(half_of_the_cores());
    let mut wrong = vec![];
    while let Some((seed, taken)) = runs.next().await {
        let history = of(seed);
        if taken != history.is_taken_for_dropped(None) {
            wrong.push(format!("{seed}: {taken}, {:?}", history.steps));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn few_histories_hide_a_drop() {
    let [at_stake, lost, deleted, taken] = judge(20_000, None);
    assert!(at_stake > 4_000 && lost * 1_000 < at_stake, "{lost} of {at_stake}");
    assert!(deleted > 4_000 && taken * 4 < deleted, "{taken} of {deleted}");
}

/// A retention is never taken for a delete by another program because of which files it left: that would take the buckets
/// of the dropped days out of the rollups, and nothing else has these readings any more.
#[test]
fn every_drop_counts_as_one_that_a_retention_can_make() {
    let mut drops = 0;
    for history in (0..50_000).flat_map(|seed| [History::new(seed), History::with_a_slow_drop(seed)]) {
        // A commit for each step but refreshes and expiries, and the first snapshot is empty.
        let commits = history.steps.iter().filter(|step| !matches!(step, Step::Refresh | Step::ExpireTo(_)));
        let first = history.snapshots[0].sequence;
        for (sequence, _) in (1..).zip(commits).filter(|(_, step)| matches!(step, Step::Drop(_))) {
            if sequence > first {
                assert!(history.can_be_a_drop(sequence - first), "{sequence}: {:?}", history.steps);
                drops += 1;
            }
        }
    }
    assert!(drops > 50_000, "{drops}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_decides_as_the_model() {
    compare(History::new, 20_000, 1).await;
    compare(History::with_a_slow_drop, 20_000, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes minutes: the weekly checks run it, and so does who changes the rule, here or in the engine"]
async fn the_engine_decides_as_the_model_in_many_histories() {
    compare(History::new, 300_000, 20).await;
    compare(History::with_a_slow_drop, 300_000, 20).await;
    // These numbers are in spec 27.
    assert_eq!(judge(300_000, None), [66_658, 3, 94_360, 19_601]);
    assert_eq!(judge(300_000, Some(Part::DropsLeaveLaterFiles))[1], 493);
}
