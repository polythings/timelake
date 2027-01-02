# Charts of many series over a day from a 1-minute rollup

The question, the options, and the decision are in
[decision 81](../../../../../spec/decisions/0081-rows-of-series-first.md).

**Method:** `charts.py.txt` makes two tables of 20,000 made-up tags with a reading every 30 seconds, and a 1-minute rollup of
each. It then asks the rollup for a day of some tags. Each run is a process of its own. Its first query is cold, and the
next ones are warm. `taskset` limits the cores. Builds take turns. The number of rows and the sum of each numeric column are
compared for every run in `final.jsonl`, and in `tries.jsonl` for the first round on the last number of cores only.

| `table` | Rollup |
|---|---|
| `r` | 3 days, merged by maintenance: 86.4 million rows in 6 files, 630 MB. The day asked for is in 2 files. |
| `s` | 1 day, refreshed after each of 288 appends and never merged: 34.5 million rows in 288 files, 331 MB |

| `query` | |
|---|---|
| `minutes` | one value for each tag and minute |
| `five` | the same in buckets of 5 minutes |

**What the columns are:** `cold` and `warm` are medians in milliseconds, `colds` each first query, `misses` the blocks of 1 MiB
that the first query reads from the store, and `set` the settings and storage options. With `near`, the tags are beside each
other instead of from everywhere.

**Files**

- `final.jsonl`: `before` is commit 4530d66ae (SHA-256 7c0d662ad63ce321…), `after` the change (e7aea0a33ef5c67d…), and `off` the
  change with `series-row-lookup = false`. 5 rounds, and 15 of `minutes` on 32 cores. Nothing else ran on the machine.
- `tries.jsonl`: what was tried on the way, by `run`. 2 to 7 rounds. Tests and builds ran on the same machine during `rows4`,
  `few series`, and `partitions`.
- The builds of `tries.jsonl` other than `before` aren't in the repository. To repeat them, one would change
  `query/series_rows.rs`: `lookup, each dictionary checked` doesn't keep what the last dictionary said, and looks up in every
  file, as `last dictionary remembered` does. `text filter` compares the dictionary's texts with a hash set that has a bitmap of
  65,536 hashes of the last 8 bytes and the length in front of it. `read-ahead` also asks the store for the pages of the other
  columns (`get_ranges`) while the lookup runs. The runs `blocks`, `partitions`, `settings`, and `baseline` only need
  `--option` and `--set` with the values in `set`.
- The store is Amazon S3, in the region of the machine, which has 32 Graviton cores.

**To repeat it:** `python charts.py.txt load LAKE BUILD`, then
`python charts.py.txt run LAKE before=BEFORE after=AFTER --series 1,10,30,100,1000 --queries minutes --cores 2,4,32 --rounds 5 --warm 3`.
