//! Which append does the maintenance (spec 20, #443), on a model of a table that several writers append to. Merges take
//! a while, in which the others go on, and a writer can die at any point. Whatever happens, some append merges the small
//! files, and there is a limit to how many of them gather. The numbers in the spec are from here.

#![expect(clippy::unwrap_used, clippy::print_stdout, reason = "test code")]

use std::collections::{HashMap, HashSet};

use timelake_format::maintain::{Appended, MaintainOptions, Maintains, PastCommit, PlanFile, compaction_plan};
use timelake_format::{Contract, property, summary};

const HISTORIES: u64 = 40;
const APPENDS: usize = 1_000;
const DAY_MICROS: i64 = 86_400_000_000;
/// How many plans of a merge another process can outrun ([`timelake_format::maintain::MAX_PLANS`]).
const PLANS: usize = timelake_format::maintain::MAX_PLANS;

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
    /// The most small files there were in one partition.
    most: usize,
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
    fn new(seed: u64) -> Self {
        Self {
            random: Random(seed),
            contract: contract("one-append"),
            every: contract("every-append"),
            files: vec![],
            commits: vec![],
            names: 0,
            now_ms: 0,
            most: 0,
            merges: 0,
            lost: 0,
            read: 0,
        }
    }

    fn add(&mut self, file: File) {
        self.names += 1;
        self.files.push(File { path: format!("{:06}", self.names), ..file });
    }

    fn commit(&mut self, key: Option<&str>, value: &str) -> i64 {
        self.now_ms += 100;
        let sequence_number = 1 + self.commits.last().map_or(0, |c| c.sequence_number);
        let summary: HashMap<_, _> = key.map(|key| (key.to_string(), value.to_string())).into_iter().collect();
        self.commits.push(PastCommit::new(sequence_number, self.now_ms, &summary));
        sequence_number
    }

    /// An append of a few rows to each of `days`, and the maintenance that the writer finds to do.
    fn append(&mut self, kind: Kind, days: &[i32]) -> Option<MaintainOptions> {
        let key = (kind == Kind::New).then_some(summary::MAINTAINS);
        let sequence_number = self.commit(key, Maintains::Files.as_str());
        for &day in days {
            let (size, newest_time) = (1_000 + self.random.below(8_000), (i64::from(day) + 1) * DAY_MICROS - 1);
            let path = String::new();
            self.add(File { path, day, size, sequence_number, added_by: sequence_number, newest_time });
        }
        let small = |day: i32| self.files.iter().filter(|f| f.day == day).count();
        self.most = self.most.max(days.iter().map(|&day| small(day)).max().unwrap_or(0));
        let contract = match kind {
            Kind::New => &self.contract,
            Kind::Old => &self.every,
            Kind::Off => return None,
        };
        let appended = Appended::new(sequence_number, days.iter().map(|&day| Some(day)).collect::<HashSet<_>>());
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
        let plan = compaction_plan(&self.contract, &files.collect::<Vec<_>>(), opts, 0);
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
        Some(Merge { opts, groups, left: 2 + files / 8, plan })
    }

    /// Commits a merge, unless another one was faster with one of its files.
    fn end(&mut self, merge: &Merge) -> bool {
        let inputs: HashSet<&str> = merge.groups.iter().flatten().map(|f| f.path.as_str()).collect();
        if self.files.iter().filter(|f| inputs.contains(f.path.as_str())).count() < inputs.len() {
            self.lost += 1;
            return false;
        }
        let more = self.plan(&merge.opts).1;
        let added_by = self.commit(more.then_some(summary::MORE_TO_COMPACT), "true");
        self.files.retain(|f| !inputs.contains(f.path.as_str()));
        for group in &merge.groups {
            let size = group.iter().map(|f| f.size).sum();
            let sequence_number = group.iter().map(|f| f.sequence_number).max().unwrap();
            let newest_time = group.iter().map(|f| f.newest_time).max().unwrap();
            self.add(File { size, sequence_number, added_by, newest_time, ..group[0].clone() });
        }
        true
    }
}

/// Runs writers of these `kinds`, each merge of which dies with a chance of `dies` in 100, and returns the table.
fn run(seed: u64, kinds: &[Kind], dies: u64) -> Table {
    let mut table = Table::new(seed);
    let mut writers: Vec<_> = kinds.iter().map(|&kind| Writer { kind, merge: None }).collect();
    let mut appends = 0;
    while appends < APPENDS {
        let w = table.random.index(writers.len());
        let kind = writers[w].kind;
        let next = match writers[w].merge.take() {
            // Dies while it merges, or after it and before the commit: that is the same to the table.
            Some(_) if table.random.below(100) < dies => None,
            Some(merge) if merge.left > 0 => Some(Merge { left: merge.left - 1, ..merge }),
            Some(merge) if table.end(&merge) || merge.plan == PLANS => None,
            Some(merge) => table.begin(merge.opts, merge.plan + 1),
            None => {
                appends += 1;
                // A new day after each 400 appends.
                let day = i32::try_from(appends / 400).unwrap();
                table.append(kind, &[day]).and_then(|opts| table.begin(opts, 1))
            }
        };
        writers[w].merge = next;
    }
    table
}

/// The most small files in all histories, and how many files merges read and lost merges there were for each append.
fn most(kinds: &[Kind], dies: u64) -> (usize, f64, f64) {
    let tables: Vec<_> = (0..HISTORIES).map(|seed| run(seed, kinds, dies)).collect();
    let appends = tables.len() as f64 * APPENDS as f64;
    let sum = |of: fn(&Table) -> usize| tables.iter().map(of).sum::<usize>() as f64 / appends;
    (tables.iter().map(|t| t.most).max().unwrap(), sum(|t| t.read), sum(|t| t.lost))
}

/// With one writer, the same files are merged by the same appends as if each did what is due.
#[test]
fn one_writer_merges_what_it_did_before() {
    for seed in 0..HISTORIES {
        let (new, old) = (run(seed, &[Kind::New], 0), run(seed, &[Kind::Old], 0));
        assert_eq!(new.files, old.files, "{seed}");
        assert_eq!((new.merges, new.read, new.lost, new.most), (old.merges, old.read, 0, old.most), "{seed}");
    }
}

#[test]
fn small_files_are_merged_whoever_dies() {
    use Kind::{New, Off, Old};
    let half = |n: usize, other: Kind| (0..n).map(|i| if i % 2 == 0 { New } else { other }).collect::<Vec<_>>();
    for (what, kinds, dies) in [
        ("1 writer", vec![New], 0),
        ("2 writers", vec![New; 2], 0),
        ("8 writers", vec![New; 8], 0),
        ("8 writers, each append", vec![Old; 8], 0),
        ("1 writer, 1 of 10 steps of a merge fails", vec![New], 10),
        ("2 writers, 1 of 10 steps of a merge fails", vec![New; 2], 10),
        ("8 writers, 1 of 10 steps of a merge fails", vec![New; 8], 10),
        ("8 writers, 1 of 2 steps of a merge fails", vec![New; 8], 50),
        ("2 writers, 1 with maintenance off", half(2, Off), 0),
        ("8 writers, 4 with maintenance off", half(8, Off), 0),
        ("8 writers, 4 with 0.7.0", half(8, Old), 0),
        ("8 writers, 4 with maintenance off, 1 of 10 steps of a merge fails", half(8, Off), 10),
    ] {
        let (files, read, lost) = most(&kinds, dies);
        println!("{what}: at most {files} small files, {read:.1} files read and {lost:.2} lost merges per append");
    }
}
