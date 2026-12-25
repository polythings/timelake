//! Compaction plans on a model of a table (spec 20). Whatever is appended, and however the runs of two processes mix,
//! reads get the last write of each key, and maintenance comes to an end. The model's rows have no insertion time, so
//! only the order of the files tells which write is the last one.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::{BTreeMap, HashMap};

use timelake_format::maintain::{Appended, MaintainOptions, Maintains, PastCommit, PlanFile, Turns, compaction_plan};
use timelake_format::{Contract, property, summary};

const HISTORIES: u64 = 500;
const STEPS: u64 = 40;
const KEYS: u64 = 40;
const TARGET: u64 = 100 << 20;
const SMALL: u64 = TARGET / 4 * 3;

/// A linear congruential generator: the same histories in each run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (self.0 >> 32) % n
    }

    fn index(&mut self, n: u64) -> usize {
        usize::try_from(self.below(n)).unwrap()
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

/// A live file, with the number of the write of each key in it.
#[derive(Clone, Debug, PartialEq)]
struct File {
    path: String,
    size: u64,
    sequence_number: i64,
    added_by: i64,
    sorted: bool,
    matches: bool,
    rows: BTreeMap<u64, u64>,
}

/// The files of a table with one partition, and what reads have to give.
struct Table {
    random: Random,
    contract: Contract,
    files: Vec<File>,
    commits: i64,
    writes: u64,
    last: BTreeMap<u64, u64>,
}

impl Table {
    fn new(seed: u64) -> Self {
        let props = [
            (property::TIME_COLUMN, "time"),
            (property::SERIES_KEY, "device"),
            (property::CHUNK, "day"),
            (property::TARGET_FILE_SIZE, &TARGET.to_string()),
        ];
        let props: HashMap<_, _> = props.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect();
        let mut random = Random(seed);
        let mut contract = Contract::from_properties(&props).unwrap();
        // Without a sort order by the key, no file can be told to be sorted.
        contract.key_sort_orders = if random.one_in(4) { vec![] } else { vec![1] };
        Self { random, contract, files: vec![], commits: 0, writes: 0, last: BTreeMap::new() }
    }

    /// Adds a file. Its name is random, as real ones are: it says nothing about which of two files is newer.
    fn add(&mut self, size: u64, sequence_number: i64, rows: BTreeMap<u64, u64>) -> &mut File {
        let path = format!("{:08x}-{}", self.random.below(1 << 32), self.files.len());
        let added_by = self.commits;
        self.files.push(File { path, size, sequence_number, added_by, sorted: true, matches: true, rows });
        self.files.last_mut().unwrap()
    }

    /// One commit of 1 to 39 files, no two of them with the same key. Timelake's files have the target size, but for the
    /// last one. Those of other engines have any, and can be unsorted or have columns that don't match the table's.
    fn append(&mut self, other_engine: bool) {
        let files = if self.random.one_in(4) { 1 + self.random.index(39) } else { 1 };
        let mut rows = vec![BTreeMap::new(); files];
        for key in 0..KEYS {
            if self.random.one_in(2) {
                self.writes += 1;
                rows[self.random.index(files as u64)].insert(key, self.writes);
                self.last.insert(key, self.writes);
            }
        }
        self.commits += 1;
        for (rows, n) in rows.into_iter().zip(1..) {
            let up_to = [1 << 16, 1 << 20, TARGET / 8, TARGET][self.random.index(4)];
            let size = if other_engine || n == files { 1 + self.random.below(up_to) } else { TARGET };
            let (unsorted, unmatched) = (self.random.one_in(20), self.random.one_in(20));
            let file = self.add(size, self.commits, rows);
            (file.sorted, file.matches) = (!(other_engine && unsorted), !(other_engine && unmatched));
        }
    }

    /// The options of an inline run or a full one, with or without a limit. Most of the inline ones do only what is an
    /// append's turn, and groups of few files have more parts for that.
    fn options(&mut self, tiered: bool) -> MaintainOptions {
        let max_bytes = self.random.one_in(3).then(|| self.random.below(3 * TARGET));
        let turns = (tiered && self.commits > 0 && !self.random.one_in(4)).then(|| self.turns());
        let most = if turns.is_some() { 3 } else { 9 };
        let min_small_files = if tiered { 2 + self.random.index(most) } else { 2 };
        MaintainOptions { tiered, min_small_files, max_bytes, turns, ..MaintainOptions::default() }
    }

    /// The turns of one of the commits that the table lists, or of two. Some commits are appends without maintenance, or
    /// merges, of which some left more to do.
    fn turns(&mut self) -> Turns {
        let last = u64::try_from(self.commits).unwrap();
        let first = 1 + self.random.below(last);
        let mut commits = vec![];
        for n in first..=last {
            let of = match self.random.below(8) {
                0 => HashMap::new(),
                1 => HashMap::from([(summary::MORE_TO_COMPACT.to_string(), "true".to_string())]),
                _ => Maintains::All.summary(None).collect(),
            };
            let n = i64::try_from(n).unwrap();
            commits.push(PastCommit::new(n, n * 1000, &of));
        }
        let mut appended = Appended::default();
        for _ in 0..if self.random.one_in(4) { 2 } else { 1 } {
            let own = first + self.random.below(last - first + 1);
            appended.join(Appended::new(i64::try_from(own).unwrap(), [Some(0)].into()));
        }
        Turns::new(commits, appended)
    }

    /// The groups of files that a run would merge now.
    fn plan(&self, opts: &MaintainOptions) -> Vec<Vec<File>> {
        let files = self.files.iter().map(|f| PlanFile {
            path: &f.path,
            partition: Some(0),
            size: f.size,
            sequence_number: f.sequence_number,
            added_by: f.added_by,
            sorted: f.sorted && !self.contract.key_sort_orders.is_empty(),
            oldest_time: None,
            newest_time: None,
            matches: f.matches,
        });
        let plan = compaction_plan(&self.contract, &files.collect::<Vec<_>>(), opts, 0);
        assert!(!plan.groups.is_empty() || !plan.more_to_compact);
        plan.groups.iter().map(|g| g.files.iter().map(|&i| self.files[i].clone()).collect()).collect()
    }

    /// Merges `groups` as both writers do, unless another run was faster: then one of the files is gone.
    fn merge(&mut self, groups: &[Vec<File>]) -> bool {
        let inputs: Vec<&str> = groups.iter().flatten().map(|f| f.path.as_str()).collect();
        if !inputs.iter().all(|path| self.files.iter().any(|f| f.path == *path)) {
            return false;
        }
        self.files.retain(|f| !inputs.contains(&f.path.as_str()));
        self.commits += i64::from(!groups.is_empty());
        for group in groups {
            let sequence_number = group.iter().map(|f| f.sequence_number).max().unwrap();
            let size: u64 = group.iter().map(|f| f.size).sum();
            let rows: BTreeMap<_, _> = group.iter().flat_map(|f| f.rows.clone()).collect();
            let rows: Vec<_> = rows.into_iter().collect();
            let files = size.div_ceil(TARGET);
            let mut rows = rows.chunks((rows.len() + 1).div_ceil(usize::try_from(files).unwrap()));
            for n in 0..files {
                let rows = rows.next().unwrap_or_default().iter().copied().collect();
                self.add(TARGET.min(size - n * TARGET), sequence_number, rows);
            }
        }
        true
    }

    /// Reads give the last write of each key, and no two files of one commit have the same key: nothing would tell
    /// which of the two is newer.
    fn check(&self) {
        let mut files: Vec<_> = self.files.iter().collect();
        files.sort_by_key(|f| (f.sequence_number, &f.path));
        let mut read = BTreeMap::new();
        for f in files {
            for (key, write) in &f.rows {
                let older = read.insert(*key, (f.sequence_number, *write));
                assert!(older.is_none_or(|(commit, _)| commit < f.sequence_number), "key {key} twice in one commit");
            }
        }
        let read: BTreeMap<_, _> = read.into_iter().map(|(key, (_, write))| (key, write)).collect();
        assert_eq!(read, self.last);
    }

    /// Full maintenance until nothing is left to do. Then no two small files next to each other are left, unless the
    /// later one is of a commit that has other files too and can't be merged with older ones.
    fn finish(&mut self) {
        for run in 0.. {
            let opts = self.options(false);
            let groups = self.plan(&opts);
            if groups.is_empty() {
                break;
            }
            assert!(run < 200, "still merging: {groups:?}");
            assert!(self.merge(&groups));
            self.check();
        }
        self.files.sort_by(|a, b| (a.sequence_number, &a.path).cmp(&(b.sequence_number, &b.path)));
        let small = |f: &File| f.matches && f.size < SMALL;
        for pair in self.files.windows(2) {
            let mut commit = self.files.iter().filter(|f| f.sequence_number == pair[1].sequence_number);
            let cut = pair[0].sequence_number < pair[1].sequence_number && !commit.all(small);
            assert!(!small(&pair[0]) || !small(&pair[1]) || cut, "{pair:?}");
        }
    }
}

#[test]
fn reads_get_the_last_write_after_any_runs() {
    let (mut won, mut lost, mut parts) = (0, 0, 0);
    for seed in 0..HISTORIES {
        let mut table = Table::new(seed);
        let other_engine = table.random.one_in(2);
        // What another process has planned, on the version of that time.
        let mut others = vec![];
        for _ in 0..STEPS {
            match table.random.below(4) {
                0 | 1 => table.append(other_engine),
                step => {
                    let tiered = !table.random.one_in(4);
                    let opts = table.options(tiered);
                    let groups = table.plan(&opts);
                    if opts.turns.is_some() && !groups.is_empty() {
                        parts += u32::from(table.plan(&MaintainOptions { turns: None, ..opts }) != groups);
                    }
                    if step == 2 {
                        others = groups;
                    } else {
                        assert!(table.merge(&groups));
                    }
                }
            }
            if table.random.one_in(3) && !others.is_empty() {
                let merged = table.merge(&std::mem::take(&mut others));
                (won, lost) = (won + u32::from(merged), lost + u32::from(!merged));
            }
            table.check();
        }
        table.finish();
    }
    assert!(won > 50 && lost > 50, "{won} runs of the other process were in time, {lost} weren't");
    assert!(parts > 50, "{parts} runs took a part of what was due");
}
