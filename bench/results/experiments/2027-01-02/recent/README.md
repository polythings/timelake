# Whether anything has arrived lately

The question, the options, and the decision are in
[decision 87](../../../../../spec/decisions/0087-what-needs-no-older-rows.md).

**Method:** `recent.py.txt` makes two tables of 10,000 made-up tags with a reading every 30 seconds: two days and 9 hours
merged, then a file for each minute of 2 hours, never merged. The last 100 tags stop an hour before the end. In `c`, every
row came once and in time. In `l`, each small file also has 200 readings that are up to 90 minutes older, some of which
were there already, and every tenth small file was appended twice. Each run is a process of its own. Its first query is cold, and the
next 5 are warm. Builds take turns, and the number of rows and the sum of each column are compared for every run.

| `table` | Rows | Files | Size |
|---|---:|---:|---:|
| `c` | 70,788,000 | 123 | 133 MB |
| `l` | 71,050,800 | 135 | 135 MB |

**What the columns are:** `cold` and `warm` are medians in milliseconds, `colds` each first query, `misses` the blocks of 1 MiB
that the first query reads from the store, and `cores` how many the process could use (0: all 8). The queries are in
`recent.py.txt`, under the name in `query`.

**Files**

- `all-cores.jsonl`: 3 rounds with 8 cores. `before` is commit 27873eeef (SHA-256 9eba1f65da8853e1…), `after` the change
  (fe36ebd697786ae8…).
- `two-cores.jsonl`: 5 rounds with 2 cores, the same builds, and `off`: the change with `last-value-index-queries = false`.
- `random_questions.py.txt`: compares random questions with DuckDB. `random_questions.txt` has the counts of this change, and of main
  before it, commit baac97231.
- The store is Amazon S3, in the region of the machine, an 8-core Graviton with 16 GB (c8gd.2xlarge) on which nothing else ran.

**To repeat it:** `python recent.py.txt load LAKE BUILD`, then
`python recent.py.txt run LAKE before=BEFORE after=AFTER off=AFTER+last_value_index_queries=false --cores 2`.
