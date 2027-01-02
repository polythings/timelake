# How many files queries under a memory limit have open

The question, the options, and the decision are in
[decision 80](../../../../../spec/decisions/0080-temporary-files-are-closed.md).

**Method:** `files.py.txt` runs two queries and a refresh with several memory limits, each in a process of its own that may
have 1,024 open files. About every 2 ms it counts the files that the process has open, and those of them that are temporary.

| `what` | |
|---|---|
| `groups` | 200 million rows in 150 million groups |
| `sort` | `row_number()` over 200 million rows |
| `refresh` | `timelake maintain` of a rollup by fan and day, of a table sorted by site and fan: 24 readings of each of 8 million fans |

**What the columns are:** `memory` is the limit in MB, `merged` the setting `max-open-spill-files` if it isn't the default,
and `partitions` the same for `datafusion.execution.target_partitions`. `open` and `temporary` are the most at once. `failed` is
the end of the output if the command failed.

**Files**

- `runs.jsonl`: three builds in turns, the first lines have their SHA-256. `before` is commit 7cfe73961. `capped` has
  DataFusion's files and the limit on how many are merged at once. `after` has files of our own, too. Three runs of each. The job
  ended at its time limit in the third round, so the runs with other `partitions` are two.
- `many-series.jsonl`: a refresh with 6 readings of each of 32 million fans, one run. `after` is an earlier build with the same
  files. The time and the peak of memory are those up to the result. The process was then stopped: what follows is for the
  last-value index, and took more than 10 minutes.
- The machine has 32 Graviton cores and a local NVMe disk, and nothing else ran during `runs.jsonl`.

**To repeat it:** on Linux, `RUNS=3 python files.py.txt FOLDER before=BEFORE capped=CAPPED after=AFTER`, and
`SERIES=32000000 EVERY=4 REFRESH="1000 2000" MEMORY="" python files.py.txt FOLDER before=BEFORE after=AFTER`. For `capped`, give
the disk manager in `query/limits.rs` the mode `OsTmpDirectory` instead of the factory.
