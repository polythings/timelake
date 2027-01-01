# What refreshing rollups reads

The question, the options, and the decision are in
[decision 79](../../../../../spec/decisions/0079-refreshes-read-files-once.md).

**Method:** `reads.py.txt` makes readings of fans with two random values each, loads some days, and creates rollups of 1
minute, 5 minutes, 1 hour, and 1 day `WITH NO DATA`. Each run is `timelake maintain` with everything off but the refresh,
in a process of its own, so that it begins without a cache. All builds refresh the same table in turns. Between two runs,
the rollups are created again, or rolled back. `proxy.go.txt` stands between the program and the store. It adds 15 ms to each
request, and counts for each table the bytes that were read, and how many different ones those are. With the first run of
each build, every bucket of every rollup is compared with the raw rows.

| Case | Series | A reading every | Days at first | Rows | Partitions |
|---|--:|--:|--:|--:|---|
| `day` | 2,000 | 10 s | 4 | 69 million | days |
| `hour` | 2,000 | 10 s | 4 | 69 million | hours |
| `wide` | 50,000 | 60 s | 2 | 144 million | days |
| `avg` | 2,000 | 10 s | 4 | 69 million | days; the rollups lack `count(load)` |

| Scenario | What the rollups lack |
|---|---|
| first | everything |
| a day of appends | one day, which came in 24 appends that aren't merged yet |
| a day of appends, merged | the same after compaction |
| late rows | one more reading in 100 of the last two days, of any series |

| Variant | |
|---|---|
| plain | no limit |
| memory | `timelake_refresh_memory_bytes` of 1 GB |
| little | the same with 256 MB |
| time | `--max-refresh-time 5s` (or 20 s), again and again until nothing is left |

**What the columns are:** `read MB` and `GET` count all data files of the table and its rollups, and `Distinct` how many
different bytes those were. The seconds are those of the whole commands, added up if there were several, and the peak of
memory is the highest of them. `open files` is the most that the process had open at once, sampled every 10 ms, and
`spilled` the same for temporary files of queries. In all files but `temporary-files.jsonl`, `spilled` is always 0 and says
nothing: the script looked for a name that the files don't have.

**Files**

- `runs.jsonl`: before (commit 7cfe73961) and after, one line per run. The first lines have the SHA-256 of the builds.
  `wide` has one run of each, the others three, in turns.
- `others.jsonl`: one run each of other builds on the way there. Queries of `k25`, `k50`, `k100`, and `k200` give 0.5, 1, 2,
  and 4 million buckets. `inorder` starts with the narrowest rollup also with a limit of time, and `turns` is the same build with the
  rollup that waited longest, as it stayed.
- `low-memory.jsonl`: a limit of 256 MB. "Before" had not finished the first refresh of `wide` after 18 minutes, and was
  stopped.
- `temporary-files.jsonl`: runs of their own that count temporary files, without `hour` and without limits of time. Only the
  late rows of `wide` with 256 MB had some, 30 at most. With that case, and with 1 GB, only "after" was measured.
- The machine has 32 Graviton cores. The store was RustFS on its local disk, and nothing else ran during `runs.jsonl`. Other jobs ran
  during the others, so their times are only rough.

**To repeat it:** with two release builds of `timelake`, Go, and RustFS on port 9000 (see `reads.py.txt` for its keys),
`WORK=FOLDER bash run.sh.txt before=BEFORE after=AFTER --cases day,hour,avg --variants plain,memory,time --runs 3`.
`wide` needs about 20 GB of disk. For the temporary files: `--check 0 --cases day,avg --variants plain,memory,little` with
both builds, `--check 0 --cases wide --variants plain --scenarios first,merged,late` with both, and with `after=AFTER` alone
`--check 0 --cases wide --variants memory,little --scenarios first,merged,late`, whose last line has the 30 files.
