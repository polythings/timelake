//! Compaction plans on a model of a table (spec 20). Whatever is appended, and however the runs of two processes mix,
//! reads get the last write of each key, and maintenance comes to an end. The model's rows have no insertion time, so
//! only the order of the files tells which write is the last one.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::{BTreeMap, HashMap};

use timelake_format::maintain::{MaintainOptions, MergeGroup, PieceFile, PieceStep, Pieces, PlanFile, compaction_plan};
use timelake_format::{Contract, property};

const HISTORIES: u64 = 700;
const STEPS: u64 = 40;
const KEYS: u64 = 40;
const TARGET: u64 = 100 << 20;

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
#[derive(Clone, Debug)]
struct File {
    path: String,
    size: u64,
    sequence_number: i64,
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
    /// The writes of each key in the last commit that has it: several if another engine wrote it to several files.
    last: BTreeMap<u64, Vec<u64>>,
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
        self.files.push(File { path, size, sequence_number, sorted: true, matches: true, rows });
        self.files.last_mut().unwrap()
    }

    fn target(&self) -> u64 {
        self.contract.target_file_size
    }

    /// Sets another target size. After a larger one, a commit can have many whole files that are small now.
    fn change_target(&mut self) {
        self.contract.target_file_size = if self.target() == TARGET { TARGET / 8 } else { TARGET };
    }

    /// One commit of 1 to 39 files. Timelake's have the target size, but for the last one, and no two of them have the same
    /// key. Those of other engines have any size, can share keys, and can be unsorted or have columns that don't match the
    /// table's.
    fn append(&mut self, other_engine: bool) {
        let files = if self.random.one_in(4) { 1 + self.random.index(39) } else { 1 };
        let mut rows = vec![BTreeMap::new(); files];
        for key in 0..KEYS {
            if self.random.one_in(2) {
                let copies = if other_engine { 1 + self.random.below(2) } else { 1 };
                self.last.remove(&key);
                for _ in 0..copies {
                    self.writes += 1;
                    if let Some(same_file) = rows[self.random.index(files as u64)].insert(key, self.writes) {
                        self.last.get_mut(&key).unwrap().retain(|write| *write != same_file);
                    }
                    self.last.entry(key).or_default().push(self.writes);
                }
            }
        }
        self.commits += 1;
        for (rows, n) in rows.into_iter().zip(1..) {
            let up_to = [1 << 16, 1 << 20, TARGET / 8, TARGET, 3 * TARGET][self.random.index(5)];
            let size = if other_engine || n == files { 1 + self.random.below(up_to) } else { self.target() };
            let (unsorted, unmatched) = (self.random.one_in(5), self.random.one_in(20));
            let file = self.add(size, self.commits, rows);
            (file.sorted, file.matches) = (!(other_engine && unsorted), !(other_engine && unmatched));
        }
    }

    /// The options of an inline run or a full one, with or without limits.
    fn options(&mut self, tiered: bool) -> MaintainOptions {
        let max_bytes = self.random.one_in(3).then(|| self.random.below(3 * TARGET));
        let memory = self.random.one_in(3).then(|| self.random.below(3 * TARGET));
        let min_small_files = if tiered { 2 + self.random.index(9) } else { 2 };
        MaintainOptions { tiered, min_small_files, max_bytes, memory, ..MaintainOptions::default() }
    }

    /// The files that a run would merge now, those of each merge.
    fn plan(&mut self, opts: &MaintainOptions) -> Vec<Vec<File>> {
        let files = self.files.iter().map(|f| PlanFile {
            path: &f.path,
            partition: Some(0),
            size: f.size,
            sequence_number: f.sequence_number,
            sorted: f.sorted && !self.contract.key_sort_orders.is_empty(),
            oldest_time: None,
            newest_time: None,
            matches: f.matches,
        });
        let plan = compaction_plan(&self.contract, &files.collect::<Vec<_>>(), opts, 0);
        assert!(!plan.groups.is_empty() || !plan.more_to_compact);
        let group = |g: &MergeGroup| g.files.iter().map(|&i| self.files[i].clone()).collect();
        let groups: Vec<Vec<File>> = plan.groups.iter().map(group).collect();
        groups.iter().flat_map(|group| self.pieces(group, opts)).collect()
    }

    /// The pieces that `group` is merged in. A merge holds one to three times the size of a file.
    fn pieces(&mut self, group: &[File], opts: &MaintainOptions) -> Vec<Vec<File>> {
        let files = group.iter().map(|f| PieceFile {
            sequence_number: f.sequence_number,
            memory: usize::try_from(f.size * (1 + self.random.below(3))).unwrap(),
            // Of one in four, the footer doesn't tell.
            rows: self.random.below(4).checked_sub(1).map(|n| usize::try_from(f.size * (1 + 2 * n)).unwrap()),
            size: f.size,
            // Without a sort order by the key, no footer counts, but most files are in order.
            to_sort: !f.sorted,
            known_sorted: f.sorted && !self.contract.key_sort_orders.is_empty(),
        });
        let files: Vec<PieceFile> = files.collect();
        let memory = opts.memory_limit(&self.contract);
        let mut held: Vec<usize> = files.iter().map(|f| if f.to_sort { 0 } else { f.memory }).collect();
        let mut pieces = Pieces::new(&self.contract, files, memory);
        let mut merged = vec![];
        loop {
            match pieces.next_step() {
                PieceStep::Sort { file, room, .. } => {
                    let bytes = usize::try_from(group[file].size * (4 + self.random.below(9)) / 4).unwrap();
                    held[file] = bytes;
                    assert!(held[pieces.done()..file].iter().sum::<usize>() + room <= memory);
                    pieces.sorted((bytes <= room).then_some(bytes));
                }
                PieceStep::Merge(piece) => {
                    assert!(held[piece.clone()].iter().sum::<usize>() <= memory);
                    merged.push(group[piece].to_vec());
                }
                PieceStep::Done => break,
            }
        }
        for &i in pieces.too_large() {
            assert!(
                merged.iter().flatten().all(|f: &File| f.path != group[i].path),
                "file {i} of {group:?} was merged"
            );
        }
        assert!(!merged.is_empty() || !pieces.more_to_compact());
        merged
    }

    /// Does these `merges` as both writers do, unless another run was faster: then one of the files is gone.
    fn merge(&mut self, merges: &[Vec<File>]) -> bool {
        let inputs: Vec<&str> = merges.iter().flatten().map(|f| f.path.as_str()).collect();
        if !inputs.iter().all(|path| self.files.iter().any(|f| f.path == *path)) {
            return false;
        }
        self.files.retain(|f| !inputs.contains(&f.path.as_str()));
        for group in merges {
            let sequence_number = group.iter().map(|f| f.sequence_number).max().unwrap();
            let size: u64 = group.iter().map(|f| f.size).sum();
            let rows: BTreeMap<_, _> = group.iter().flat_map(|f| f.rows.clone()).collect();
            let rows: Vec<_> = rows.into_iter().collect();
            let target = self.target();
            let files = size.div_ceil(target);
            let mut rows = rows.chunks((rows.len() + 1).div_ceil(usize::try_from(files).unwrap()));
            for n in 0..files {
                let rows = rows.next().unwrap_or_default().iter().copied().collect();
                self.add(target.min(size - n * target), sequence_number, rows);
            }
        }
        true
    }

    /// Reads give a write of the last commit that has the key: the files with its highest sequence number have no other.
    /// If there are several of them, their names decide. Which one that is isn't defined, and can change
    /// with each merge (spec 12).
    fn check(&self) {
        let mut newest = BTreeMap::<u64, (i64, Vec<u64>)>::new();
        for f in &self.files {
            for (key, write) in &f.rows {
                let (commit, writes) = newest.entry(*key).or_default();
                if f.sequence_number > *commit {
                    (*commit, *writes) = (f.sequence_number, vec![]);
                }
                if f.sequence_number == *commit {
                    writes.push(*write);
                }
            }
        }
        assert!(newest.keys().eq(self.last.keys()));
        for (key, (_, writes)) in newest {
            assert!(writes.iter().all(|w| self.last[&key].contains(w)), "key {key}: {writes:?}, {:?}", self.last[&key]);
        }
    }

    /// Runs with `opts` until one merges nothing.
    fn run_until_done(&mut self, opts: &MaintainOptions) {
        for run in 0.. {
            let merges = self.plan(opts);
            if merges.is_empty() {
                break;
            }
            assert!(run < 200, "still merging: {merges:?}");
            assert!(self.merge(&merges));
            self.check();
        }
    }

    /// Full maintenance until nothing is left to do. Then no two small files next to each other are left, unless the
    /// later one is of a commit that has other files too and can't be merged with older ones.
    fn finish(&mut self) {
        let opts = self.options(false);
        self.run_until_done(&opts);
        self.run_until_done(&MaintainOptions { memory: Some(u64::MAX), ..MaintainOptions::default() });
        if !self.contract.key_sort_orders.is_empty() {
            assert!(self.files.iter().all(|f| f.sorted || !f.matches));
        }
        self.files.sort_by(|a, b| (a.sequence_number, &a.path).cmp(&(b.sequence_number, &b.path)));
        let small = |f: &File| f.matches && f.size < self.target() / 4 * 3;
        for pair in self.files.windows(2) {
            let mut commit = self.files.iter().filter(|f| f.sequence_number == pair[1].sequence_number);
            let cut = pair[0].sequence_number < pair[1].sequence_number && !commit.all(small);
            assert!(!small(&pair[0]) || !small(&pair[1]) || cut, "{pair:?}");
        }
    }
}

#[test]
fn reads_get_the_last_write_after_any_runs() {
    let (mut won, mut lost) = (0, 0);
    for seed in 0..HISTORIES {
        let mut table = Table::new(seed);
        let (other_engine, new_targets) = (table.random.one_in(2), table.random.one_in(2));
        // What another process has planned, on the version of that time.
        let mut others = vec![];
        for _ in 0..STEPS {
            if new_targets && table.random.one_in(10) {
                table.change_target();
            }
            match table.random.below(4) {
                0 | 1 => table.append(other_engine),
                step => {
                    let tiered = !table.random.one_in(4);
                    let opts = table.options(tiered);
                    let merges = table.plan(&opts);
                    if step == 2 {
                        others = merges;
                    } else {
                        assert!(table.merge(&merges));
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
}
