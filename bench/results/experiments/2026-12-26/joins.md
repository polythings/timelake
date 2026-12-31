# Experiments of 2026-12-26: random joins against nested loops and DuckDB (#716, #731)

**The question:** which joins does DataFusion 55 answer wrong, do Timelake's own rules around it make them right, and what do they cost?

**The answer:** 119 of 4,000 random joins were wrong without the rules, and none with them. Against DuckDB, 58 of 5,993
queries were wrong without them, and none with their first version. With the rules as they are, one of 19,972 other
queries was, from another fault (#747). Comparing medians of three rounds, planning takes at most 2% longer (single
rounds: up to 3.7%). Of seven queries over 5 million rows, one got slower, from 26.1 to 31.7 ms: a filter on a name that
several columns have is no longer given to its scan
([decision 70](../../../../spec/decisions/0070-rules-around-join-faults.md)).

**Method:** main at e81aa0588 with DataFusion 55.3.0, and the rules in versions, on an Arm EC2 machine. Tables of 6 to 24 rows with few
distinct values and NULLs, in files of up to 5 rows, on local disk, 4 partitions. Made-up numbers.

## Plain joins against nested loops

`crates/timelake/tests/joins.rs` with 4,000 seeds: two to five tables, all kinds of joins, `USING`, `NATURAL`, `WHERE`, times in three zones. This is
the first version of the rules. With the rules as they are, the 600 seeds of the suite are right.

| | Wrong | Too few rows | Too many rows |
|---|--:|--:|--:|
| Without the rules | 119 | 44 | 69 |
| Without the rules, joins give scans no filters | 87 | 10 | 76 |
| Only the rules for keys | 48 | 39 | 5 |
| Only the rules for keys, joins give scans no filters | 7 | 3 | 4 |
| All rules | 0 | 0 | 0 |

In the other wrong ones, the number of rows is right, and the rows aren't.

## Queries with joins against DuckDB 2.0.1

Derived tables, common table expressions, the same table several times, columns with other names, `IN`, `NOT IN`, `EXISTS`,
`DISTINCT`, and `GROUP BY`. Some queries of each set weren't compared: their plans were too deep for the setting of a debug build, one
failed with an internal error (#748), and some return over 20,000 rows. About 43% return rows.

| | Seeds | Compared | Wrong |
|---|---|--:|--:|
| First set, without the rules | 0 to 5,999 | 5,993 | 58 |
| First set, first version of the rules | 0 to 5,999 | 5,993 | 0 |
| Second set, first version of the rules | 0 to 9,999 | 9,984 | 3 |
| Second set, the rules as they are | 0 to 19,999 | 19,972 | 1 |

- Two of the three (217 and 2899) were #731 in another form: a semi join gives a filter on its key to the other side by a
  name that another column has there. The rules cover that since.
- The third (2219) is another fault, #747.
- The second set is `crates/timelake-py/tests/test_joins.py`, whose first 300 queries run in CI. The first set comes from
  [`first-set.py.txt`](runs/joins/first-set.py.txt).
- **To repeat the second set:** [`second-set.py.txt`](runs/joins/second-set.py.txt) runs the queries of that test. In the root of the repository, in an
  environment with the `timelake` package, `duckdb`, `pyarrow`, and `pytest` (`uv sync` makes one in `.venv`):

  ```bash
  python bench/results/experiments/2026-12-26/runs/joins/second-set.py.txt rules 0 20000
  ```

  The arguments are a name for the output, the first seed, the number of seeds, and settings as `option=value`. It counts queries that
  fail or return over 20,000 rows, and goes on.

## Timelake 0.7.0

4,500 random joins of the released Python package against nested loops, on macOS and local disk:

| | Wrong | Too few rows |
|---|--:|--:|
| As released | 148 | 113 |
| Joins give scans no filters | 55 | 12 |
| `filter-pushdown = false` | 49 | 13 |
| Both | 44 | 6 |

288 joins that look up `id` in tables of several files: 16 lost rows as released, none with `filter-pushdown = false`.

## What the rules cost

Timelake at 2a280a055 with and without the rules, release builds, on an Arm EC2 machine with 8 cores and nothing else running, 2026-12-30. In
ms: the median of three rounds that take turns, each the median of 400 plans or 30 queries.

| Planning (`EXPLAIN`) | Without the rules | With them |
|---|--:|--:|
| No join | 0.823 | 0.824 |
| Join of 2 tables | 1.265 | 1.265 |
| Join of 4 tables | 2.040 | 2.024 |
| Join of 12 tables | 5.609 | 5.674 |
| `GROUP BY` three columns | 1.491 | 1.503 |
| `UNION ALL` of 4 | 2.142 | 2.144 |
| Two groupings, joined | 2.346 | 2.353 |
| A key over 3 tables | 2.231 | 2.271 |

| Queries, 5 million rows on local disk | Without the rules | With them |
|---|--:|--:|
| Two lookups, one site | 6.5 | 6.6 |
| Two lookups, all rows | 26.8 | 26.8 |
| `IN`, the key's name on both sides | 4.1 | 4.4 |
| Grouping, joined | 5.2 | 5.3 |
| `UNION ALL`, joined | 6.8 | 6.9 |
| Several `id` columns, one site | 7.8 | 7.8 |
| Several `id` columns, 50 rows picked | 26.1 | 31.7 |

- The last query is slower in every round, by 20 to 24%. Its join keeps 50 rows of 5 million, and the filter that it no longer gives to the scan is on
  a name that three columns have.
- Planning the join of 12 tables is slower in every round too, by 0.1 to 3.5%. All differences but the last query's are smaller than
  those between rounds of the same build.
- Not measured: object storage, where reading more of a table costs more than here.
- [`times.txt`](runs/joins/times.txt) has all rounds and the checksums of both builds, [`times.py.txt`](runs/joins/times.py.txt) the queries.

## Plain DataFusion

The shortened queries, and the first 2,500 of the second set, over the same rows without Timelake. Wrong ones of the 2,500:

| | 55.3.0 | 56.0.0 | Its main (57.0.0-dev, 37e95074) |
|---|--:|--:|--:|
| Parquet, filters pushed down to the pages (Timelake's default on local disk) | 49 | 25 | 0 |
| Parquet, filters not pushed down to the pages | 28 | 25 | 0 |
| Parquet, joins give scans no filters | 26 | 25 | 0 |
| In memory | 25 | 25 | 0 |

- 56 ends #731, and has the other faults still. The 25 are the same with and without files.
- #747 (2219) is wrong in 55.3.0 and 56.0.0, and right on main. #748 (3934) fails in all three.

Raw results: [`runs/joins/`](runs/joins).
