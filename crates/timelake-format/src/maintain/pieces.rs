//! How both writers merge a group of files in pieces if all of it would take more memory than a merge may use (spec 19).
//! The footer of a file says how much reading it takes. Nobody knows how much sorted rows take before they are sorted, so
//! this decides as they go.

use std::collections::VecDeque;
use std::ops::Range;

use super::plan::{MaintainOptions, is_small};
use crate::Contract;
use crate::error::{WriteError, WriteResult};
use crate::sort::Hold;

/// The most memory that a merge uses for its files, in target file sizes, unless `compact-memory` says otherwise.
/// Sorted, a file mostly takes up to twice its size, so one of the target size fits.
const MEMORY_TARGETS: u64 = 3;

impl MaintainOptions {
    /// How many bytes a merge may hold of its files.
    pub fn memory_limit(&self, contract: &Contract) -> usize {
        let default = || contract.target_file_size.saturating_mul(MEMORY_TARGETS);
        let bytes = self.memory.or(contract.compact_memory).unwrap_or_else(default);
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }
}

/// A file of a group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PieceFile {
    /// Its data sequence number.
    pub sequence_number: i64,
    /// Its size in bytes.
    pub size: u64,
    /// The bytes that a merge holds of it if it's read as it is.
    pub memory: usize,
    /// About how many bytes all its rows take in Arrow's format, if its footer tells.
    pub rows: Option<usize>,
    /// Whether its rows have to be sorted before they are merged.
    pub to_sort: bool,
    /// Whether its footer says that the rows are in the order of the key. Then it isn't worth rewriting on its own.
    pub known_sorted: bool,
}

/// What to do next with a group ([`Pieces::next_step`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PieceStep {
    /// Sort the rows of this file. They may take `room` bytes. [`Pieces::sorted`] takes the result.
    Sort {
        /// The file's place in the group.
        file: usize,
        /// The bytes that are left for it.
        room: usize,
        /// How to hold the rows.
        hold: Hold,
    },
    /// Merge these files.
    Merge(Range<usize>),
    /// All files are merged, or stay as they are.
    Done,
}

/// The pieces of a group of files, which are in commit order. Pieces are merged one after the other in that order: then
/// the names of the new files are in it too.
#[derive(Debug)]
pub struct Pieces<'a> {
    contract: &'a Contract,
    files: Vec<PieceFile>,
    /// How many bytes a merge may hold of its files.
    memory: usize,
    /// How sorted rows are held: compressing them takes longer than sorting them, so only if it's needed.
    hold: Hold,
    /// The first file that is neither merged nor stays.
    start: usize,
    /// How many bytes each of the files from `start` on holds that are ready to be merged: 0 if it's read as it is.
    ready: VecDeque<usize>,
    /// The room that the last [`PieceStep::Sort`] had.
    room: usize,
    /// The file after those that are ready needs more room than this.
    needs_more_than: Option<usize>,
    /// Files that aren't merged, because one alone takes more than `memory`, or no two next to each other fit.
    too_large: Vec<usize>,
    /// Small files of the last piece, if it wasn't merged. They are too large if another piece goes on after it.
    left_alone: Vec<usize>,
    /// Where the last piece ended.
    last_end: Option<usize>,
    /// Whether a piece was merged, and whether one goes on where another ended.
    merged: bool,
    cut: bool,
}

impl<'a> Pieces<'a> {
    /// For `files` in commit order, in a table with `contract`. A merge may hold `memory` bytes of them.
    pub fn new(contract: &'a Contract, files: Vec<PieceFile>, memory: usize) -> Self {
        let as_rows = |file: &PieceFile| if file.to_sort { file.rows.unwrap_or(usize::MAX) } else { file.memory };
        let as_rows = files.iter().map(as_rows).fold(0, usize::saturating_add);
        let hold = if as_rows <= memory { Hold::Rows } else { Hold::Compressed };
        Self {
            contract,
            files,
            memory,
            hold,
            start: 0,
            ready: VecDeque::new(),
            room: 0,
            needs_more_than: None,
            too_large: vec![],
            left_alone: vec![],
            last_end: None,
            merged: false,
            cut: false,
        }
    }

    /// The next step. After [`PieceStep::Sort`], [`Self::sorted`] has to be called first.
    pub fn next_step(&mut self) -> PieceStep {
        loop {
            let next = self.start + self.ready.len();
            let room = self.memory.saturating_sub(self.ready.iter().sum());
            match self.files.get(next) {
                Some(file) if !file.to_sort && file.memory <= room => {
                    self.ready.push_back(file.memory);
                    continue;
                }
                Some(file) if self.is_worth_a_try(file, room) => {
                    self.room = room;
                    return PieceStep::Sort { file: next, room, hold: self.hold };
                }
                Some(_) if self.ready.is_empty() => {
                    self.too_large.push(next);
                    (self.start, self.needs_more_than) = (next + 1, None);
                    continue;
                }
                None if self.ready.is_empty() => return PieceStep::Done,
                _ => {}
            }
            let piece = self.start..self.start + self.complete_commits();
            self.start = piece.end;
            self.ready.drain(..piece.len());
            // After a file that is too large, the next piece doesn't go on where the last one ended.
            let goes_on = self.last_end == Some(piece.start);
            self.cut |= goes_on;
            self.last_end = Some(piece.end);
            let left_alone = std::mem::take(&mut self.left_alone);
            if goes_on {
                self.too_large.extend(left_alone);
            }
            if self.is_worth_it(&piece) {
                self.merged = true;
                return PieceStep::Merge(piece);
            }
            // With the files of the piece before, these would have been merged.
            let small = piece.filter(|&i| is_small(self.contract, self.files[i].size));
            if goes_on { self.too_large.extend(small) } else { self.left_alone = small.collect() }
        }
    }

    /// The file of the last [`PieceStep::Sort`] is sorted and holds that many bytes, or it would take more than it had
    /// room for (`None`).
    pub fn sorted(&mut self, held: Option<usize>) {
        self.ready.extend(held);
        self.needs_more_than = match (held, self.hold) {
            (None, Hold::Compressed) => Some(self.room),
            (None, Hold::Rows) => {
                self.compress();
                None
            }
            (Some(_), _) => None,
        };
    }

    /// An error if a file of a [`PieceStep::Merge`] had to be sorted and isn't. A merge doesn't notice that its input has
    /// no order: read as it is, the file would leave old copies of readings behind, in a new file that says otherwise.
    pub fn check_input(&self, file: usize, sorted: bool) -> WriteResult<()> {
        if sorted || !self.files[file].to_sort {
            return Ok(());
        }
        Err(WriteError::invalid(format!(
            "a merge has lost the sorted rows of its file {file}: this is a bug in Timelake"
        )))
    }

    /// Whether there is room for all files, as far as their footers tell. Then their rows can be sorted at once, before
    /// they are asked for.
    pub fn have_room(&self) -> bool {
        self.hold == Hold::Rows
    }

    /// The rows take more than the footers said. Compressed, they may fit.
    pub fn compress(&mut self) {
        self.hold = Hold::Compressed;
    }

    /// The files that stay as they are because merging them would take too much memory.
    pub fn too_large(&self) -> &[usize] {
        &self.too_large
    }

    /// The files before this one are merged, or stay as they are: their rows aren't needed any more.
    pub fn done(&self) -> usize {
        self.start
    }

    /// Whether a later run can go on: the new files of pieces next to each other are sorted, and can be merged without
    /// the memory that their inputs took.
    pub fn more_to_compact(&self) -> bool {
        self.merged && self.cut
    }

    /// Sorted rows take at least as much as the file, mostly more. With twice its size there is a fair chance.
    fn is_worth_a_try(&self, file: &PieceFile, room: usize) -> bool {
        let half = u64::try_from(room / 2).unwrap_or(u64::MAX);
        file.to_sort && file.size <= half && self.needs_more_than.is_none_or(|tried| room > tried)
    }

    /// How many of the files that are ready make the next piece. The new file takes the place of the last commit in it.
    /// If a file of that commit is left beside it, nothing tells which of the two has the later write of a key, and the
    /// piece may have an older one. So a piece ends with a commit, or it has files of a single one: only another engine
    /// writes a key to several files of a commit, and there is no order between them.
    fn complete_commits(&self) -> usize {
        let ready = &self.files[self.start..self.start + self.ready.len()];
        let Some(left) = self.files.get(self.start + ready.len()) else { return ready.len() };
        let older = ready.iter().rposition(|file| file.sequence_number != left.sequence_number);
        older.map_or(ready.len(), |last| last + 1)
    }

    /// Whether a piece is worth merging, as the planner sees it: a whole group is. A part that would come out as it is
    /// isn't.
    fn is_worth_it(&self, piece: &Range<usize>) -> bool {
        let files = &self.files[piece.clone()];
        let to_mark = !self.contract.key_sort_orders.is_empty() && files.iter().any(|file| !file.known_sorted);
        let small = files.iter().filter(|file| is_small(self.contract, file.size)).count();
        *piece == (0..self.files.len()) || to_mark || small >= 2
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const LARGE: u64 = 300 << 20;

    fn contract() -> Contract {
        Contract { key_sort_orders: vec![1], ..Contract::from_properties(&HashMap::new()).unwrap() }
    }

    /// A file to sort.
    fn unsorted(sequence_number: i64, size: u64) -> PieceFile {
        PieceFile { sequence_number, size, memory: 0, rows: None, to_sort: true, known_sorted: false }
    }

    /// A file in the order of the key that takes next to nothing to read.
    fn sorted(sequence_number: i64, size: u64) -> PieceFile {
        PieceFile { sequence_number, size, memory: 0, rows: None, to_sort: false, known_sorted: true }
    }

    /// One that takes `memory`.
    fn read(sequence_number: i64, memory: usize) -> PieceFile {
        PieceFile { memory, ..sorted(sequence_number, 10) }
    }

    /// What became of a group.
    #[derive(Debug, PartialEq, Eq)]
    struct Done {
        /// The first file of each piece, and the one after its last.
        merged: Vec<(usize, usize)>,
        /// How often a file was sorted.
        sorts: usize,
        too_large: Vec<usize>,
        more: bool,
    }

    /// Merges `files`, if a sorted file takes `times` its size.
    fn pieces(contract: &Contract, files: &[PieceFile], memory: usize, times: usize) -> Done {
        let mut pieces = Pieces::new(contract, files.to_vec(), memory);
        let (mut merged, mut sorts) = (vec![], 0);
        loop {
            match pieces.next_step() {
                PieceStep::Sort { file, room, hold } => {
                    assert_eq!(hold, Hold::Compressed);
                    let held = usize::try_from(files[file].size).unwrap() * times;
                    sorts += 1;
                    pieces.sorted((held <= room).then_some(held));
                }
                PieceStep::Merge(piece) => {
                    // Without its sorted rows, a file that needs them is an error.
                    let unsorted = piece.clone().filter(|&file| pieces.check_input(file, false).is_err());
                    assert!(unsorted.eq(piece.clone().filter(|&file| files[file].to_sort)));
                    assert!(piece.clone().all(|file| pieces.check_input(file, true).is_ok()));
                    merged.push((piece.start, piece.end));
                }
                PieceStep::Done => break,
            }
        }
        Done { merged, sorts, too_large: pieces.too_large().to_vec(), more: pieces.more_to_compact() }
    }

    fn done(merged: Vec<(usize, usize)>, sorts: usize, too_large: Vec<usize>, more: bool) -> Done {
        Done { merged, sorts, too_large, more }
    }

    #[test]
    fn a_group_is_merged_at_once_if_there_is_room() {
        let c = contract();
        let files = [unsorted(1, 10), sorted(2, LARGE), unsorted(3, 10)];
        assert_eq!(pieces(&c, &files, 40, 2), done(vec![(0, 3)], 2, vec![], false));
        assert_eq!(
            pieces(&c, &[sorted(1, 5)], 0, 2),
            done(vec![(0, 1)], 0, vec![], false),
            "the planner has its reasons"
        );
        assert_eq!(pieces(&c, &[], 10, 1), done(vec![], 0, vec![], false));
    }

    /// Rows that were sorted for one piece are kept for the next. Each piece gets as many commits as there is room for.
    #[test]
    fn a_piece_has_as_many_commits_as_there_is_room_for() {
        let c = contract();
        let files: Vec<_> = (0..7).map(|n| unsorted(n, 10)).collect();
        assert_eq!(pieces(&c, &files, 60, 2), done(vec![(0, 3), (3, 6), (6, 7)], 7, vec![], true));
        assert_eq!(pieces(&c, &files, 30, 2), done((0..7).map(|n| (n, n + 1)).collect(), 7, vec![], true));
    }

    /// A file that didn't fit beside others is tried once more, with all the room.
    #[test]
    fn a_file_that_did_not_fit_beside_others_is_tried_alone() {
        let files = [unsorted(1, 10), unsorted(2, 10)];
        assert_eq!(pieces(&contract(), &files, 55, 3), done(vec![(0, 1), (1, 2)], 3, vec![], true));
    }

    #[test]
    fn a_piece_ends_with_a_commit() {
        let c = contract();
        // The second file would fit beside the first, but the third is of its commit.
        let files = [unsorted(1, 10), unsorted(2, 10), unsorted(2, 10), unsorted(3, 10)];
        assert_eq!(pieces(&c, &files, 50, 2).merged, [(0, 1), (1, 3), (3, 4)]);
        // A commit that is too much for one is cut, and its rest can go with later ones.
        let files = [unsorted(1, 10), unsorted(1, 10), unsorted(1, 10), unsorted(2, 10)];
        assert_eq!(pieces(&c, &files, 50, 2).merged, [(0, 2), (2, 4)]);
        // Nothing older is merged with files of a commit of which one stays.
        let files =
            [sorted(1, 5), sorted(1, 5), sorted(2, 5), sorted(2, 5), unsorted(2, 40), sorted(2, 5), sorted(3, 5)];
        assert_eq!(pieces(&c, &files, 50, 1), done(vec![(0, 2), (2, 4), (5, 7)], 0, vec![4], true));
    }

    /// A file that takes too much memory on its own stays. If its size already says so, it isn't tried. The others are
    /// merged once, and then left alone.
    #[test]
    fn a_file_that_does_not_fit_stays() {
        let c = contract();
        let files = [sorted(1, 5), sorted(2, 5), unsorted(3, 20), sorted(4, LARGE), sorted(5, 5)];
        assert_eq!(pieces(&c, &files, 50, 3), done(vec![(0, 2)], 1, vec![2], false));
        assert_eq!(pieces(&c, &files, 30, 3), done(vec![(0, 2)], 0, vec![2], false));
        assert_eq!(pieces(&c, &files, 60, 3), done(vec![(0, 5)], 1, vec![], false));
        let after = [sorted(2, 10), unsorted(3, 20), sorted(4, LARGE), sorted(5, 5)];
        assert_eq!(pieces(&c, &after, 50, 3), done(vec![], 1, vec![1], false));
        // With no memory at all, nothing is sorted.
        assert_eq!(
            pieces(&c, &[unsorted(1, 1), unsorted(2, 1), unsorted(3, 1)], 0, 1),
            done(vec![], 0, vec![0, 1, 2], false)
        );
    }

    /// What a merge holds of files that are in order counts as well, together with rows that were sorted.
    #[test]
    fn files_in_order_count_too() {
        let c = contract();
        let files: Vec<_> = (0..8).map(|n| read(n, 10)).collect();
        assert_eq!(pieces(&c, &files, 80, 1), done(vec![(0, 8)], 0, vec![], false));
        assert_eq!(pieces(&c, &files, 35, 1), done(vec![(0, 3), (3, 6), (6, 8)], 0, vec![], true));
        let files = [read(1, 10), unsorted(2, 10), read(3, 10), read(4, 25), read(5, 1)];
        assert_eq!(pieces(&c, &files, 40, 2), done(vec![(0, 3), (3, 5)], 1, vec![], true));
    }

    /// If all files fit as they are, none is compressed. Their footers can be wrong about that.
    #[test]
    fn rows_are_compressed_if_there_is_no_room_for_them() {
        let c = contract();
        let rows = |sequence_number, bytes| PieceFile { rows: Some(bytes), ..unsorted(sequence_number, 10) };
        let files = [rows(1, 50), read(2, 20), rows(3, 30)];
        let sort = |file, room, hold| PieceStep::Sort { file, room, hold };
        let mut fit = Pieces::new(&c, files.to_vec(), 100);
        assert!(fit.have_room());
        assert_eq!(fit.next_step(), sort(0, 100, Hold::Rows));
        fit.sorted(Some(60));
        // There are 20 left of the 100, and that isn't enough.
        assert_eq!(fit.next_step(), sort(2, 20, Hold::Rows));
        fit.sorted(None);
        assert_eq!(fit.next_step(), sort(2, 20, Hold::Compressed));
        fit.sorted(Some(15));
        assert_eq!((fit.next_step(), fit.next_step()), (PieceStep::Merge(0..3), PieceStep::Done));
        let mut too_many = Pieces::new(&c, files.to_vec(), 99);
        assert!(!too_many.have_room());
        assert_eq!(too_many.next_step(), sort(0, 99, Hold::Compressed));
    }

    /// If no two files fit, nothing is written, and no later run is asked for: it would find the same.
    #[test]
    fn files_of_which_no_two_fit_stay() {
        let c = contract();
        let files: Vec<_> = (0..4).map(|n| read(n, 10)).collect();
        assert_eq!(pieces(&c, &files, 19, 1), done(vec![], 0, vec![0, 1, 2, 3], false));
        assert_eq!(pieces(&c, &files, 5, 1), done(vec![], 0, vec![0, 1, 2, 3], false));
        // The large one stays, and the others are merged beside it.
        let files = [read(1, 10), read(2, 10), read(3, 50), read(4, 10), read(5, 10)];
        assert_eq!(pieces(&c, &files, 20, 1), done(vec![(0, 2), (3, 5)], 0, vec![2], false));
    }

    /// If the metadata has no sort order by the key, a rewritten file couldn't say that it is sorted, and the next run
    /// would sort it again.
    #[test]
    fn without_an_order_to_name_a_file_alone_is_not_rewritten() {
        let c = Contract { key_sort_orders: vec![], ..contract() };
        let files = [unsorted(1, 10), unsorted(2, 10), unsorted(3, 10)];
        assert_eq!(pieces(&c, &files, 50, 2).merged, [(0, 2)]);
        assert_eq!(pieces(&contract(), &files, 50, 2).merged, [(0, 2), (2, 3)]);
    }

    #[test]
    fn the_memory_goes_by_the_call_then_the_table_then_the_target_size() {
        let mut contract = contract();
        contract.target_file_size = 100;
        let call = |memory| MaintainOptions { memory, ..MaintainOptions::default() };
        assert_eq!(call(None).memory_limit(&contract), 300);
        contract.compact_memory = Some(7);
        assert_eq!((call(None).memory_limit(&contract), call(Some(0)).memory_limit(&contract)), (7, 0));
    }
}
