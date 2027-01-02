---
number: 91
title: A join is sorted by one side only
status: accepted
decided: 2027-01-02
confidence: high
raw-data: some
specs: [23]
issues: [809]
---

# 91. A join is sorted by one side only

**Accepted** · decided 2027-01-02 · confidence: high · raw data: partly · specs: [23](../0023-filter-pushdown.md)

## Question

DataFusion 55 says that the rows of a hash join or a sort-merge join are sorted by the side whose order the join keeps, and then by the
other side. That is only true if no two rows of the first side are equal in its order. Otherwise each of them gets its matches from the
start of the other side, and `ORDER BY p.a, b.x` sorts nothing. Rows then come in the wrong order, `LIMIT` takes wrong ones, and window
functions are wrong, without an error (#809). How does Timelake give the right ones until a version of DataFusion does?

## Options

- **The step of [record 92](0092-constants-below-outer-joins.md) below the other side:** it hands the rows on and doesn't say how they are
  sorted, so the join has one order to keep.
- **Look whether rows can be equal in the first order:** keeps the sort away where the claim is true. It needs to know which
  columns are unique, and DataFusion knows that only after a grouping or from declared keys. Not tried.
- **Wait for DataFusion:** its main branch, for 57, has it right (apache/datafusion#25053). 56 doesn't.

## Measurements

**Setup:** DataFusion 55.3.0, 2027-01-02, AWS, Arm. The queries and the method are those of record 92: compared with DuckDB, with main
(10387792f) and with the change, and errors counted apart from wrong rows.

| | Runs | Right with both | Wrong with main, right now | Error with main, right now | Wrong with both | Error or not comparable with both |
|---|---:|---:|---:|---:|---:|---:|
| Random queries with sorts by both sides | 40,000 | 39,408 | 581 | 0 | 0 | 11 |
| Random queries without them | 20,000 | 19,995 | 0 | 0 | 0 | 5 |
| Every combination (2,040 queries, 4 settings) | 8,160 | 7,816 | 17 | 21 | 0 | 306 |

No query that was right with main is wrong or fails with the change. The 306 are the window functions above a join with a literal for a
column (#813).

**A step below is not enough for a sort-merge join.** DataFusion moves a sort by columns of both sides below such a join, to
each side its part, after our step is in the plan. The join then says again that it is sorted by both. The test found it, with
`datafusion.optimizer.prefer_hash_join` off. So these joins have a step above them as well, which says nothing about their order, and
the sort stays there.

Times on a c8gd.2xlarge (8 Arm cores), 5 million readings of 1,000 machines on local disk, medians. One round of each build, so small
differences mean nothing:

| | main | with the change |
|---|---:|---:|
| 500,000 rows sorted by both sides | 139.9 ms | 153.0 ms |
| The same with `LIMIT 10` | 124.7 ms | 126.4 ms |
| The same rows sorted by one side | 134.2 ms | 134.0 ms |

The first is the sort that was left out. The other 18 queries have the same times within 0.5 ms, except for one that takes 40 s with both,
and planning takes at most 0.09 ms longer. This build didn't have the step above sort-merge joins yet. They are off by
default, and no query here has one.

**Raw results, except for the queries against DuckDB:**
[bench/results/experiments/2027-01-02/join-order](../../bench/results/experiments/2027-01-02/join-order/README.md).

**To repeat it:** `random_queries.py.txt` and `combinations.py.txt` of
[bench/results/experiments/2027-01-02/true-keys](../../bench/results/experiments/2027-01-02/true-keys/README.md), or `test_joins.py` with
a higher `GROUPED`.

## Decision

`query/null_padding.rs` puts its step below the side whose order a hash join or sort-merge join doesn't keep, and above
sort-merge joins. This part of the file stays with DataFusion 56, and goes with 57.

## How sure we are

High: the cause is known, a second engine agrees, and no query fails that didn't before.

## What the measurements can't show

- What the sort above a sort-merge join costs: where the claim was true, the join's inputs could have been sorted instead.
- Joins by a range with `datafusion.optimizer.enable_piecewise_merge_join`, which is off by default and loses rows of outer joins
  (#814).
- Columns other than integers, and real tables.

## What would change our mind

- DataFusion 57: delete this part.
- A query that is much slower for a sort that it didn't need.
