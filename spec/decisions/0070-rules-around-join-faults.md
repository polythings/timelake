---
number: 70
title: Rules of our own around DataFusion's wrong answers to joins
status: accepted
decided: 2026-12-26
confidence: high
raw-data: some
specs: [23]
issues: [716, 731, 193, 747, 748]
---

# 70. Rules of our own around DataFusion's wrong answers to joins

**Accepted** · decided 2026-12-26 · confidence: high · raw data: partly · specs: [23](../0023-filter-pushdown.md)

## Question

DataFusion 55 gives wrong rows for some joins, without an error: it loses rows below joins of tables that have a column of
the same name (#731), loses conditions on three tables, and lets `=` find NULL next to `IS NOT DISTINCT FROM` (#716). How
does Timelake give the right rows until a version of DataFusion does?

## Options

- **Rules of our own around DataFusion's:** two before the rules that make the keys of joins, and one around the rule that
  gives the filters to the scans.
- **Turning off the filters that joins give to scans** (`datafusion.optimizer.enable_join_dynamic_filter_pushdown`).
- **Waiting for DataFusion 56 or 57:** 56 has the fix of #731, 57 those of the lost condition and of `=`. 57 isn't released, and 56
  changes other things that Timelake uses (#193).
- **A copy of DataFusion with the fixes:** not measured. Everybody who builds Timelake from crates.io would get the one without.

## Measurements

**Setup:** main at e81aa0588 with DataFusion 55.3.0, 2026-12-26. 4,000 random joins of two to five small tables on local disk, with
all kinds of joins, `USING`, `NATURAL`, `WHERE`, NULLs, and times in three zones, compared with nested loops over the same rows.

| | Wrong | Too few rows |
|---|---:|---:|
| Without our rules | 119 | 44 |
| Without our rules, joins give no filters | 87 | 10 |
| Only the rules for keys | 48 | 39 |
| Only the rules for keys, joins give no filters | 7 | 3 |
| All our rules | 0 | 0 |

This was the first version of the rules. With the rules as they are, the 600 seeds of the suite are right.

Random queries with derived tables, common table expressions, `IN`, `EXISTS`, `DISTINCT`, and `GROUP BY`, compared with DuckDB 2.0.1:

| | Compared | Wrong |
|---|---:|---:|
| First set, without our rules | 5,993 | 58 |
| First set, first version of our rules | 5,993 | 0 |
| Second set, first version of our rules | 9,984 | 3 |
| Second set, our rules as they are | 19,972 | 1 |

Two of the three were #731 in another form, below a semi join. The rules cover it since. The third is another fault, #747, that no rule
here is for.

What the rules cost, in ms (2a280a055, release builds, Arm EC2 machine with 8 cores, local disk, 2026-12-30, medians of three rounds):

| | Without the rules | With them |
|---|---:|---:|
| Plan: no join | 0.823 | 0.824 |
| Plan: join of 12 tables | 5.609 | 5.674 |
| Plan: `GROUP BY` three columns | 1.491 | 1.503 |
| Plan: `UNION ALL` of 4 | 2.142 | 2.144 |
| Plan: a key over 3 tables | 2.231 | 2.271 |
| Query: two lookups, one site | 6.5 | 6.6 |
| Query: grouping, joined | 5.2 | 5.3 |
| Query: several `id` columns, one site | 7.8 | 7.8 |
| Query: several `id` columns, 50 rows picked | 26.1 | 31.7 |

The last one is slower in every round, by 20 to 24%, and the plan for 12 tables by 0.1 to 3.5%. All differences but the last are smaller than
those between rounds of the same build, also for the six that `joins.md` has besides.

Plain DataFusion, without Timelake, over the same rows as Parquet:

| | 55.3.0 | 56.0.0 | Its main (57.0.0-dev, 37e95074) |
|---|---|---|---|
| Rows lost by equal names | wrong | right | right |
| `=` finds NULL next to `IS NOT DISTINCT FROM` | wrong | wrong | right |
| Wrong of the first 2,500 queries of the second set | 49 | 25 | 0 |

**Raw results:** [`joins.md`](../../bench/results/experiments/2026-12-26/joins.md).

**To repeat it:** `cargo test -p timelake --test joins` with a higher `SEEDS`, and
[`second-set.py.txt`](../../bench/results/experiments/2026-12-26/runs/joins/second-set.py.txt), in the root of the repository and with `timelake`,
`duckdb`, `pyarrow`, and `pytest` installed (`uv sync`):

```bash
python bench/results/experiments/2026-12-26/runs/joins/second-set.py.txt rules 0 20000
```

A debug build refuses a few of the queries as too deep, 3934 fails with an internal error (#748), and 2219 is right since [record 83](0083-only-true-keys.md).
With a higher `QUERIES`, `test_joins.py` stops at the first query that fails.

## Decision

Rules of our own, in two files that can each be deleted. Without the filters that joins give to scans, 7 of the 4,000 joins stay wrong,
since other filters are passed on by name as well, and joins that select few rows would read whole tables. The rule for #731 stops
only the filters on a name that several columns have.

- `query/same_names.rs` goes with DataFusion 56 ([apache/datafusion#25259](https://github.com/apache/datafusion/pull/25259)).
- `query/join_keys.rs` stays with 56, and can go with 57
  ([#26058](https://github.com/apache/datafusion/issues/26058), [#27215](https://github.com/apache/datafusion/issues/27215)).
- Each has a test, `datafusion_needs_this`, that runs plain DataFusion and fails once it gives the right rows. For `join_keys.rs` it has
  a case for each fault. The comparisons with nested loops and with DuckDB stay in any case.

## How sure we are

High that the rules end these faults: two references, nested loops and DuckDB, agree. The cause is known for each fault, and each rule
brings down the number that it is for. It isn't said that all queries are right:
#747 was another fault ([record 83](0083-only-true-keys.md)).

## What the measurements can't show

- Shapes that the random queries don't have: window functions, `LATERAL`, `ASOF`, and columns other than integers and times.
- What a stopped filter costs with other data, and on object storage. It is the more, the fewer rows the join keeps.
- Whether DataFusion 57 has all cases of chains with `IS NOT DISTINCT FROM` right: only the queries above were run on it.

## What would change our mind

- DataFusion 56, and then 57: delete the file whose test fails.
- Another random query that is wrong, with DataFusion 56 in particular: run the second set again with it (#193).
- A query that got slower because a filter on a name with several columns is stopped. The filter could be passed on by the place of its
  column, as 56 does.
