# What it costs to forget keys and constants that aren't true

The question, the options, and the decision are in
[decision 83](../../../../../spec/decisions/0083-only-true-keys.md).

**Method:** `times.py.txt` writes 5 million readings of 1,000 machines at 100 sites into a folder, and runs 17 queries. For each,
it plans 200 times (`EXPLAIN`), runs 15 times, and prints the median and the least, in ms.

**Files**

- `times.txt`: three builds in turns, four rounds, with their SHA-256. `main` is commit 27873eeef, `keys` 396d8e956 with the
  corrected keys, and `both` 0de5b2547, which also forgets constants. AWS c8gd.2xlarge (8 Graviton cores, 16 GB), local disk, nothing else running.
- `plans-main.txt`, `plans-keys.txt`, and `plans-both.txt`: their plans, without the names of files.
- `random_queries.py.txt`: compares random queries with DuckDB. The counts are in the decision.
- `combinations.py.txt`: does so for every query above an outer join or grouping sets with a constant, for
  [decision 92](../../../../../spec/decisions/0092-constants-below-outer-joins.md). It writes a line for each to the file that it is given.

**To repeat it:** in the repository's folder, with a build's `timelake`. The first needs NumPy, and the second DuckDB and
pytest, because it takes the queries from `crates/timelake-py/tests/test_joins.py`. `uv sync --all-packages` installs all of them.

```bash
python bench/results/experiments/2027-01-02/true-keys/times.py.txt NAME PLANS.txt
python bench/results/experiments/2027-01-02/true-keys/random_queries.py.txt Grouped 0 20000 8
```
