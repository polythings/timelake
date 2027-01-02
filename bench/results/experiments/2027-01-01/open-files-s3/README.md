# Open files where many data files overlap, with the lake in S3

The question, the options, and the decision are in
[decision 82](../../../../../spec/decisions/0082-open-files-of-the-process.md).

**Data:** made up. 200 files, each with one reading of every fan, all on the same day, one commit each. So all files overlap in
fans and time.

- `fds.py.txt` runs one command after the other with 6 processors and at most 1,024 open files, and looks up the open files of the
  process about every 3 ms, by kind. `line` has the most in each 5 seconds, `disk MB` the most that was on the temporary disk, and
  `left behind` what was still there afterwards.
- `compare.py.txt` takes the same table on a local disk, and runs four queries with each build in turns.

**Files**

- `s3.jsonl`: 1 million fans, a lake in S3 in the same region, a memory limit of 5 GB, three rollups (1 hour, 12 hours, and 1 day) in
  one call. `disk` is the size of the temporary disk, a tmpfs. `before` is commit f37ffc3df.
- `queries.jsonl`: 200,000 fans, a local disk, 7 rounds on a machine where nothing else ran. `closed` is what was chosen, `kept` the
  same with the last 64 files kept open.
- `refresh.jsonl`: the refreshes of [`open-files/files.py.txt`](../open-files/files.py.txt) with `SERIES=4000000 MEMORY="" RUNS=3`.
- `blocks.jsonl`: the same with other sizes of a block, 4 rounds on a machine with other jobs, so only large differences count. The
  numbers are per case: median, fastest, and slowest, in seconds, the most memory, and the most open files.

**To repeat it:** on Linux, with `LAKE` set to a folder or an `s3://` path, and `TMPDIR` to a small disk:

```bash
SERIES=1000000 LEVELS="1h 12h 1d" python fds.py.txt FOLDER BUILD overlap:200 rollups query:5000000000 refresh-only check
SERIES=200000 python fds.py.txt FOLDER BUILD overlap:200
ROUNDS=7 python compare.py.txt FOLDER before=BEFORE closed=AFTER
```

`kept` and the sizes of a block were a build with two variables in `query/spill.rs` for them, which isn't in the repository.
