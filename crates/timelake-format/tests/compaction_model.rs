//! Compaction plans on a model of a table (spec 20). Whatever is appended, and however the runs of two processes mix,
//! reads get the last write of each key, or every write if the table doesn't deduplicate, and maintenance comes to an
//! end. The model's rows have no insertion time, so only the order of the files tells which write is the last one.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::{BTreeMap, HashMap};

use timelake_format::maintain::{Appended, MaintainOptions, Maintains, PastCommit, PlanFile, Turns, compaction_plan};
use timelake_format::{Contract, property, summary};

const HISTORIES: u64 = 500;
const STEPS: u64 = 40;
const KEYS: u64 = 40;
const TARGET: u64 = 100 << 20;
const SMALL: u64 = TARGET / 4 * 3;
/// Microseconds. Partition 0 is the first day of 1970.
const DAY: i64 = 86_400_000_000;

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

/// A live file, with the number of each write in it, and the write's key.
#[derive(Clone, Debug, PartialEq)]
struct File {
    path: String,
    partition: i32,
    size: u64,
    sequence_number: i64,
    added_by: i64,
    sorted: bool,
    matches: bool,
    rows: BTreeMap<u64, u64>,
}

/// The files of a table with one to three partitions, and what reads have to give. A key is always in the same partition.
struct Table {
    random: Random,
    contract: Contract,
    partitions: u64,
    files: Vec<File>,
    commits: i64,
    /// The key of each write, by its number.
    writes: BTreeMap<u64, u64>,
    /// The last write of each key.
    last: BTreeMap<u64, u64>,
}

impl Table {
    fn new(seed: u64) -> Self {
        let mut random = Random(seed);
        let dedup = random.one_in(2);
        let props = [
            (property::TIME_COLUMN, "time"),
            (property::SERIES_KEY, "device"),
            (property::CHUNK, "day"),
            (property::TARGET_FILE_SIZE, &TARGET.to_string()),
            (property::DEDUP, &dedup.to_string()),
        ];
        let props: HashMap<_, _> = props.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect();
        let mut contract = Contract::from_properties(&props).unwrap();
        // Without a sort order by the key, no file can be told to be sorted.
        contract.key_sort_orders = if random.one_in(4) { vec![] } else { vec![1] };
        let partitions = 1 + random.below(3);
        let (writes, last) = (BTreeMap::new(), BTreeMap::new());
        Self { random, contract, partitions, files: vec![], commits: 0, writes, last }
    }

    /// Adds a file. Its name is random, as real ones are: it says nothing about which of two files is newer.
    fn add(&mut self, partition: i32, size: u64, sequence_number: i64, rows: BTreeMap<u64, u64>) -> &mut File {
        let path = format!("{:08x}-{}", self.random.below(1 << 32), self.files.len());
        let added_by = self.commits;
        self.files.push(File { path, partition, size, sequence_number, added_by, sorted: true, matches: true, rows });
        self.files.last_mut().unwrap()
    }

    /// One commit to one or more partitions, with 1 to 39 files in each. No two of them have the same key, unless the
    /// table keeps every write. Timelake's files have the target size, but for the last one of a partition. Those of
    /// other engines have any, and can be unsorted or have columns that don't match the table's.
    fn append(&mut self, other_engine: bool) {
        self.commits += 1;
        let one_for_sure = self.random.below(self.partitions);
        for partition in 0..self.partitions {
            if partition != one_for_sure && self.random.one_in(2) {
                continue;
            }
            let files = if self.random.one_in(4) { 1 + self.random.index(39) } else { 1 };
            let mut rows = vec![BTreeMap::new(); files];
            for key in (0..KEYS).filter(|key| key % self.partitions == partition) {
                let twice = !self.contract.dedup && self.random.one_in(8);
                for _ in 0..if twice { 2 } else { self.random.below(2) } {
                    let write = self.writes.len() as u64;
                    self.writes.insert(write, key);
                    self.last.insert(key, write);
                    rows[self.random.index(files as u64)].insert(write, key);
                }
            }
            for (rows, n) in rows.into_iter().zip(1..) {
                let up_to = [1 << 16, 1 << 20, TARGET / 8, TARGET][self.random.index(4)];
                let size = if other_engine || n == files { 1 + self.random.below(up_to) } else { TARGET };
                let (unsorted, unmatched) = (self.random.one_in(20), self.random.one_in(20));
                let file = self.add(i32::try_from(partition).unwrap(), size, self.commits, rows);
                (file.sorted, file.matches) = (!(other_engine && unsorted), !(other_engine && unmatched));
            }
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

    /// The turns of one of the commits that the table lists, or of two, which wrote to any partition. Some commits are
    /// appends without maintenance, or merges, of which some left more to do.
    fn turns(&mut self) -> Turns {
        let last = u64::try_from(self.commits).unwrap();
        let first = 1 + self.random.below(last);
        let mut commits = vec![];
        for n in first..=last {
            let of = match self.random.below(8) {
                0 => HashMap::new(),
                1 => HashMap::from([(summary::MORE_TO_COMPACT.to_string(), "true".to_string())]),
                2 => Maintains::All.summary(None).collect(),
                _ => Maintains::All.summary(Some(self.random_partition() * DAY)).collect(),
            };
            let n = i64::try_from(n).unwrap();
            commits.push(PastCommit::new(n, n * 1000, &of));
        }
        let mut appended = Appended::default();
        for _ in 0..if self.random.one_in(4) { 2 } else { 1 } {
            let own = first + self.random.below(last - first + 1);
            let partition = i32::try_from(self.random_partition()).unwrap();
            appended.join(Appended::new(i64::try_from(own).unwrap(), [Some(partition)].into()));
        }
        Turns::new(commits, appended)
    }

    fn random_partition(&mut self) -> i64 {
        i64::try_from(self.random.below(self.partitions)).unwrap()
    }

    /// The groups of files that a run would merge now.
    fn plan(&self, opts: &MaintainOptions) -> Vec<Vec<File>> {
        let files = self.files.iter().map(|f| PlanFile {
            path: &f.path,
            partition: Some(f.partition),
            size: f.size,
            sequence_number: f.sequence_number,
            added_by: f.added_by,
            sorted: f.sorted && !self.contract.key_sort_orders.is_empty(),
            oldest_time: Some(i64::from(f.partition) * DAY),
            newest_time: Some(i64::from(f.partition) * DAY),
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
            let partition = group[0].partition;
            assert!(group.iter().all(|f| f.partition == partition), "{group:?}");
            let sequence_number = group.iter().map(|f| f.sequence_number).max().unwrap();
            let size: u64 = group.iter().map(|f| f.size).sum();
            let mut rows: Vec<(u64, u64)> = group.iter().flat_map(|f| f.rows.clone()).collect();
            if self.contract.dedup {
                // Of the files in this order, the last one with a key has the newest write.
                let last: BTreeMap<u64, u64> = rows.iter().map(|(write, key)| (*key, *write)).collect();
                rows = last.into_iter().map(|(key, write)| (write, key)).collect();
            }
            let files = size.div_ceil(TARGET);
            let mut rows = rows.chunks((rows.len() + 1).div_ceil(usize::try_from(files).unwrap()));
            for n in 0..files {
                let rows = rows.next().unwrap_or_default().iter().copied().collect();
                self.add(partition, TARGET.min(size - n * TARGET), sequence_number, rows);
            }
        }
        true
    }

    /// Reads give the last write of each key, and no two files of one commit have the same key: nothing would tell
    /// which of the two is newer. Without deduplication, they give every write once.
    fn check(&self) {
        if !self.contract.dedup {
            let read: BTreeMap<u64, u64> = self.files.iter().flat_map(|f| f.rows.clone()).collect();
            assert_eq!(read, self.writes);
            assert_eq!(self.files.iter().map(|f| f.rows.len()).sum::<usize>(), self.writes.len(), "a write twice");
            return;
        }
        let mut files: Vec<_> = self.files.iter().collect();
        files.sort_by_key(|f| (f.sequence_number, &f.path));
        let mut read = BTreeMap::new();
        for f in files {
            for (write, key) in &f.rows {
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
        let place = |f: &File| (f.partition, f.sequence_number);
        self.files.sort_by(|a, b| (place(a), &a.path).cmp(&(place(b), &b.path)));
        let small = |f: &File| f.matches && f.size < SMALL;
        for pair in self.files.windows(2).filter(|pair| pair[0].partition == pair[1].partition) {
            let mut commit = self.files.iter().filter(|f| place(f) == place(&pair[1]));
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
