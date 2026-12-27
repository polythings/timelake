//! Which append does the maintenance (spec 20, #443), on a model of a table that several writers append to. Merges take
//! a while, in which the others go on, and a writer can die at any point. Whatever happens, some append merges the small
//! files, and there is a limit to how many of them gather. The numbers in the spec are from here.

#![expect(clippy::unwrap_used, clippy::print_stdout, reason = "test code")]

use std::collections::{HashMap, HashSet};

use timelake_format::maintain::{
    Appended, MAX_PLANS, MaintainOptions, Maintains, PastCommit, PlanFile, compaction_plan,
};
use timelake_format::{Contract, property, summary};

const HISTORIES: u64 = 10;
const APPENDS: usize = 400;
/// How many snapshots the table lists, with the default settings.
const SNAPSHOTS: usize = 100;
const DAY_MICROS: i64 = 86_400_000_000;
const DAY_MS: i64 = DAY_MICROS / 1000;

/// A linear congruential generator: the same histories in each run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (self.0 >> 32) % n
    }

    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).unwrap()
    }
}

#[derive(Clone, Debug, PartialEq)]
struct File {
    path: String,
    day: i32,
    size: u64,
    sequence_number: i64,
    added_by: i64,
    newest_time: i64,
}

/// What a writer does about maintenance.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// One append does it for all.
    New,
    /// It has maintenance off.
    Off,
    /// Timelake 0.7.0, or `every-append`: each append does all that is due, and its commits don't say so.
    Old,
}

/// A merge that a writer is at.
#[derive(Clone, Debug)]
struct Merge {
    opts: MaintainOptions,
    groups: Vec<Vec<File>>,
    /// How many turns of the writer it takes until it is committed.
    left: usize,
    plan: usize,
}

struct Writer {
    kind: Kind,
    merge: Option<Merge>,
}

struct Table {
    random: Random,
    contract: Contract,
    every: Contract,
    files: Vec<File>,
    commits: Vec<PastCommit>,
    names: usize,
    now_ms: i64,
    /// Whether the rows are of now. Otherwise, all days are long over by the clock.
    live: bool,
    /// How many turns of a writer a merge takes besides its commit. An append takes one.
    takes: usize,
    /// How many small files there were in the partition of each append.
    small: Vec<usize>,
    merges: usize,
    lost: usize,
    read: usize,
}

fn contract(by: &str) -> Contract {
    let props = [
        (property::TIME_COLUMN, "time"),
        (property::SERIES_KEY, "device"),
        (property::CHUNK, "day"),
        // No expiry: the model has no use for it.
        (property::MAX_SNAPSHOTS, "1000000"),
        (property::MIN_SNAPSHOTS, "1000000"),
        (property::AUTO_MAINTAIN_BY, by),
    ];
    let props: HashMap<_, _> = props.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect();
    Contract::from_properties(&props).unwrap()
}

impl Table {
    fn new(seed: u64, takes: usize) -> Self {
        Self {
            random: Random(seed),
            contract: contract("one-append"),
            every: contract("every-append"),
            files: vec![],
            commits: vec![],
            names: 0,
            now_ms: 20_000 * DAY_MS,
            live: false,
            takes,
            small: vec![],
            merges: 0,
            lost: 0,
            read: 0,
        }
    }

    fn add(&mut self, file: &File) {
        self.names += 1;
        self.files.push(File { path: format!("{:06}", self.names), ..file.clone() });
    }

    fn commit(&mut self, summary: impl IntoIterator<Item = (String, String)>) -> i64 {
        self.now_ms += 100;
        let sequence_number = 1 + self.commits.last().map_or(0, |c| c.sequence_number);
        let summary = summary.into_iter().collect::<HashMap<_, _>>();
        self.commits.push(PastCommit::new(sequence_number, self.now_ms, &summary));
        self.commits.drain(..self.commits.len().saturating_sub(SNAPSHOTS));
        sequence_number
    }

    /// An append of a few rows to `day`, and the maintenance that the writer finds to do.
    fn append(&mut self, kind: Kind, day: i32) -> Option<MaintainOptions> {
        let newest_time = (i64::from(day) + 1) * DAY_MICROS - 1;
        if self.live {
            self.now_ms = self.now_ms.max(i64::from(day) * DAY_MS + DAY_MS / 12);
        }
        let summary = (kind == Kind::New).then(|| Maintains::Files.summary(Some(newest_time)));
        let sequence_number = self.commit(summary.into_iter().flatten());
        let size = 1_000 + self.random.below(8_000);
        let path = String::new();
        self.add(&File { path, day, size, sequence_number, added_by: sequence_number, newest_time });
        self.small.push(self.files.iter().filter(|f| f.day == day).count());
        let contract = match kind {
            Kind::New => &self.contract,
            Kind::Old => &self.every,
            Kind::Off => return None,
        };
        let appended = Appended::new(sequence_number, [Some(day)].into());
        Some(MaintainOptions::inline(contract, self.commits.iter().copied(), appended, self.now_ms))
    }

    fn plan(&self, opts: &MaintainOptions) -> (Vec<Vec<File>>, bool) {
        let files = self.files.iter().map(|f| PlanFile {
            path: &f.path,
            partition: Some(f.day),
            size: f.size,
            sequence_number: f.sequence_number,
            added_by: f.added_by,
            sorted: true,
            oldest_time: None,
            newest_time: Some(f.newest_time),
            matches: true,
        });
        let plan = compaction_plan(&self.contract, &files.collect::<Vec<_>>(), opts, self.now_ms * 1000);
        let files = |g: &[usize]| g.iter().map(|&i| self.files[i].clone()).collect();
        (plan.groups.iter().map(|g| files(&g.files)).collect(), plan.more_to_compact)
    }

    /// Plans a merge that `opts` asks for: `None` if there is nothing to do.
    fn begin(&mut self, opts: MaintainOptions, plan: usize) -> Option<Merge> {
        let (groups, _) = self.plan(&opts);
        if groups.is_empty() {
            return None;
        }
        let files: usize = groups.iter().map(Vec::len).sum();
        self.merges += 1;
        self.read += files;
        Some(Merge { opts, groups, left: self.takes, plan })
    }

    /// Commits a merge, unless another one was faster with one of its files.
    fn end(&mut self, merge: &Merge) -> bool {
        let inputs: HashSet<&str> = merge.groups.iter().flatten().map(|f| f.path.as_str()).collect();
        if self.files.iter().filter(|f| inputs.contains(f.path.as_str())).count() < inputs.len() {
            self.lost += 1;
            return false;
        }
        let more = self.plan(&merge.opts).1;
        let added_by = self.commit(more.then(|| (summary::MORE_TO_COMPACT.into(), "true".into())));
        self.files.retain(|f| !inputs.contains(f.path.as_str()));
        for group in &merge.groups {
            let size = group.iter().map(|f| f.size).sum();
            let sequence_number = group.iter().map(|f| f.sequence_number).max().unwrap();
            let newest_time = group.iter().map(|f| f.newest_time).max().unwrap();
            self.add(&File { size, sequence_number, added_by, newest_time, ..group[0].clone() });
        }
        true
    }
}

/// A writer's next turn. In one of its own it appends, unless a merge is still running. That dies with a chance of `dies`
/// in 100 in each turn, during the work or between that and the commit: it's the same to the table.
fn step(table: &mut Table, writer: &mut Writer, dies: u64, day: i32) -> bool {
    let next = match writer.merge.take() {
        Some(_) if table.random.below(100) < dies => None,
        Some(merge) if merge.left > 0 => Some(Merge { left: merge.left - 1, ..merge }),
        Some(merge) if table.end(&merge) || merge.plan == MAX_PLANS => None,
        Some(merge) => table.begin(merge.opts, merge.plan + 1),
        None => {
            writer.merge = table.append(writer.kind, day).and_then(|opts| table.begin(opts, 1));
            return true;
        }
    };
    writer.merge = next;
    false
}

/// Runs writers of these `kinds`, with a new day after each 150 appends, and returns the table.
fn run(seed: u64, kinds: &[Kind], dies: u64, takes: usize) -> Table {
    run_on(Table::new(seed, takes), kinds, dies)
}

fn run_on(mut table: Table, kinds: &[Kind], dies: u64) -> Table {
    let mut writers: Vec<_> = kinds.iter().map(|&kind| Writer { kind, merge: None }).collect();
    let mut appends = 0;
    while appends < APPENDS {
        let writer = table.random.index(writers.len());
        let day = i32::try_from(appends / 150).unwrap();
        appends += usize::from(step(&mut table, &mut writers[writer], dies, day));
    }
    table
}

/// What it comes to in all `tables`: small files at p50, p95, and at most, and files read by merges and lost merges for
/// each append.
fn sums(tables: &[Table]) -> (usize, String) {
    let mut small: Vec<_> = tables.iter().flat_map(|t| t.small.iter().copied()).collect();
    small.sort_unstable();
    let sum = |of: fn(&Table) -> usize| tables.iter().map(of).sum::<usize>() as f64 / small.len() as f64;
    let (p50, p95, most) = (small[small.len() / 2], small[small.len() * 95 / 100], small[small.len() - 1]);
    let (read, lost) = (sum(|t| t.read), sum(|t| t.lost));
    (most, format!("small files p50 {p50}, p95 {p95}, max {most}; {read:.1} files read, {lost:.2} lost merges"))
}

/// With one writer, the same files are merged by the same appends as if each did what is due.
#[test]
fn one_writer_merges_what_it_did_before() {
    for seed in 0..HISTORIES {
        let (new, old) = (run(seed, &[Kind::New], 0, 1), run(seed, &[Kind::Old], 0, 1));
        assert_eq!(new.files, old.files, "{seed}");
        assert_eq!((new.merges, new.read, new.lost, new.small), (old.merges, old.read, 0, old.small), "{seed}");
    }
}

/// Whatever the others left, one writer that goes on alone merges it. How many small files there can be until then
/// depends on how many writers there are, how long a merge takes, and how many of them fail.
#[test]
fn small_files_are_merged_whoever_dies() {
    use Kind::{New, Off, Old};
    let of = |n: usize, kinds: &[Kind]| kinds.iter().copied().cycle().take(n).collect::<Vec<_>>();
    for (what, kinds, dies, limit) in [
        ("1 writer", of(1, &[New]), 0, 12),
        ("2 writers", of(2, &[New]), 0, 24),
        ("8 writers", of(8, &[New]), 0, 60),
        ("8 writers with every-append", of(8, &[Old]), 0, 24),
        ("16 writers", of(16, &[New]), 0, 90),
        ("8 writers, half of them without maintenance", of(8, &[New, Off]), 0, 80),
        ("8 writers, half of them with 0.7.0", of(8, &[New, Old]), 0, 40),
        ("1 writer, 1 of 10 steps fails", of(1, &[New]), 10, 60),
        ("8 writers, 1 of 10 steps fails", of(8, &[New]), 10, 90),
        ("8 writers of all kinds, 1 of 10 steps fails", of(8, &[New, Off, New, Old]), 10, 90),
        ("8 writers, 1 of 2 steps fails", of(8, &[New]), 50, 200),
    ] {
        for takes in [1, 3] {
            let mut tables: Vec<_> = (0..HISTORIES).map(|seed| run(seed, &kinds, dies, takes)).collect();
            let (most, sums) = sums(&tables);
            println!("{what}, merges of {} turns: {sums}", takes + 1);
            assert!(most <= limit, "{what}: {most}");
            for table in &mut tables {
                finish(table);
            }
        }
    }
}

/// The writer whose turn it was to merge a day that is over ends before it does. The others go on with the next day, and
/// merge that one's files again and again. Another one still takes over in time.
#[test]
fn a_day_that_is_over_is_merged_while_others_append_to_the_next() {
    for (writers, seed) in [1, 2, 8].into_iter().flat_map(|writers| (0..HISTORIES).map(move |seed| (writers, seed))) {
        let mut table = Table::new(seed, 1);
        let mut all: Vec<_> = (0..writers).map(|_| Writer { kind: Kind::New, merge: None }).collect();
        let of_first = |t: &Table| t.files.iter().filter(|f| f.day == 0).count();
        // Too few for a merge as long as the day isn't over.
        while of_first(&table) < 4 {
            let writer = table.random.index(writers);
            step(&mut table, &mut all[writer], 0, 0);
        }
        let (mut appends, mut ended) = (0, false);
        while of_first(&table) > 1 {
            let writer = &mut all[table.random.index(writers)];
            appends += usize::from(step(&mut table, writer, 0, 1));
            assert!(appends <= 40, "{writers} writers, {seed}");
            let first = |merge: &Merge| merge.groups.iter().flatten().any(|f| f.day == 0);
            if !ended && writer.merge.as_ref().is_some_and(first) {
                (writer.merge, ended) = (None, true);
            }
        }
        assert!(ended && appends > 16, "{writers} writers, {seed}: {appends}");
    }
}

/// A device with a wrong clock sent a row from 100 years ahead. The merges are the same as without it.
#[test]
fn a_row_from_the_future_makes_no_more_merges() {
    for (writers, dies, seed) in [1, 8]
        .into_iter()
        .flat_map(|n| [(n, 0), (n, 10)])
        .flat_map(|(n, dies)| (0..HISTORIES).map(move |s| (n, dies, s)))
    {
        // In both, the first row is in a partition of its own.
        let with_first = |newest_time| {
            let mut table = Table { live: true, now_ms: 0, ..Table::new(seed, 1) };
            let sequence_number = table.commit(Maintains::Files.summary(Some(newest_time)));
            let path = String::new();
            table.add(&File {
                path,
                day: 36_500,
                size: 1_000,
                sequence_number,
                added_by: sequence_number,
                newest_time,
            });
            let table = run_on(table, &vec![Kind::New; writers], dies);
            (table.files[1..].to_vec(), table.merges, table.lost, table.read, table.small)
        };
        let without = with_first(0);
        assert!(without.1 > 0);
        assert_eq!(with_first(36_500 * DAY_MICROS), without, "{writers} writers, {dies}, {seed}");
    }
}

/// One writer goes on alone. Soon there are as few files as if it had always been alone.
fn finish(table: &mut Table) {
    let last = table.files.iter().map(|f| f.day).max().unwrap();
    let mut writer = Writer { kind: Kind::New, merge: None };
    let mut appends = 0;
    while appends < 60 || writer.merge.is_some() {
        appends += usize::from(step(table, &mut writer, 0, last));
    }
    for day in 0..last {
        let files = table.files.iter().filter(|f| f.day == day).count();
        assert_eq!(files, 1, "day {day}");
    }
    let files = table.files.iter().filter(|f| f.day == last).count();
    assert!(files <= 12, "{files} files of the last day");
}
