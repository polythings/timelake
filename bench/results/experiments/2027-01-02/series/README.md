# Raw rows of many series over some hours

The question, the options, and the decision are in
[decision 88](../../../../../spec/decisions/0088-large-files-merged-in-parts.md).

**Method:** the tables `c` and `l` are those of [`recent`](../recent/README.md). `series.py.txt` asks for 100 or 1,000 random tags, or all,
over a merged day, the last 6 hours, or the last 24. Each run is a process of its own. Its first query is cold, and the next 3
are warm. Builds take turns. The number of rows and the sum of each column are compared for every run.

| `query` | |
|---|---|
| `rows` | the rows, sorted by tag and time |
| `five` | average and maximum in buckets of 5 minutes |
| `each` | average, minimum, and number of rows of each tag |
| `p95` | `quantile(value, 0.95)` of each tag |
| `hours` | average of all tags in each hour |

The columns are those of `recent`.

**Files**

- `final.jsonl`: table `l`, 3 rounds with 2 and 8 cores, on an 8-core Graviton with 16 GB (c8gd.2xlarge) on which nothing else ran.
  `before` is commit 27873eeef (SHA-256 9eba1f65da8853e1…), `parts` the change (29c3c0f636bd2f43…, which also has that of
  decision 87), and `whole` the change with `read-dedup-in-parts = false`. The averages of `hours` differ in the last of 16 digits between
  runs of the same build, too, as the order in which rows are added isn't fixed. The script now compares 9 digits.
- `tries.jsonl`: `before`, by `run`, on the build machine, where tests and builds ran as well. `baseline` has all queries of
  both tables, one round. `settings` has 3 rounds with other settings: `nodedup` is `read-dedup = false`, whose answer differs, `kf` is
  `read-dedup-strategy = keys-first`, and `nolook` is `series-row-lookup = false`. `open reads` has 5 rounds with other values of the
  storage option `timelake_open_reads`.
- `memory.txt`: the peak of the process's memory for two of the queries, from `memory.sh.txt`, by the number of cores. Same machine and build.
- `memory-limits.txt`: the least `memory-limit` with which a query ran twice, whole and in parts, found by halving between 16 and
  1,536 MiB to within 16, by the number of cores. 1,536 means that it needs about that or more. From `memory_limits.py.txt`, on
  the build machine, where other jobs ran. It was ended after 30 minutes, so 12 queries with 8 cores are missing.
- `auto-limits.jsonl`: the default (`auto`) without a `memory-limit` and with one of 4 GiB, for the queries over the last 6 and 24 hours
  of table `l`, from `auto_limits.py.txt`, by the number of cores. 3 processes each, with a first and 3 repeated queries. The machine of
  `final.jsonl`, and commit 25a3f4141 (SHA-256 9b6721090566d46e…).

**To repeat it:** `python series.py.txt load LAKE BUILD --tables l`, then
`python series.py.txt run LAKE before=BEFORE whole=AFTER+read_dedup_in_parts=false parts=AFTER --tables l --cores 2 --rounds 3 --warm 3`.
