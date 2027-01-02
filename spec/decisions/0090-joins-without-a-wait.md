---
number: 90
title: Joins whose partitions can be skipped give no filter to scans
status: accepted
decided: 2027-01-02
confidence: high
raw-data: some
specs: [23]
issues: [796]
---

# 90. Joins whose partitions can be skipped give no filter to scans

**Accepted** · decided 2027-01-02 · confidence: high · raw data: partly · specs: [23](../0023-filter-pushdown.md)

## Question

Some queries never end (#796). A hash join gives the scans of its other side a filter with its keys, and each of its partitions waits
until all have reported theirs. A join above it can leave a partition out, if its own side is empty there. With one build side for all
partitions, DataFusion 55 and 56 then wait for a report that never comes. How do these queries end, until a version of DataFusion has it right?

## Options

- **No filter for a join of which single partitions can be left out:** nothing waits then. Its scans read what the filter would have
  left out.
- **No filters from joins at all** (`enable_join_dynamic_filter_pushdown = false`): not measured here. Every join that selects few rows
  of a large table would read all of it.
- **Read a partition that is left out until it has reported:** not measured. It would keep the filter, but work goes on for a partition after
  nobody wants its rows, also if the query was cancelled.
- **Turn `query-timeout` on by default:** it ends these queries, but with an error.
- **Wait for DataFusion:** the cause is known there ([apache/datafusion#28034](https://github.com/apache/datafusion/issues/28034)), and
  a fix is open ([#28744](https://github.com/apache/datafusion/pull/28744)), but not merged.

## Measurements

**Setup:** DataFusion 55.3.0, 2027-01-02. Random queries over four tables of 6 to 24 rows on local disk, 4 partitions, compared with DuckDB,
with a debug build.

| | Compared | Wrong | Never ended |
|---|---:|---:|---:|
| Grouped subqueries (40,000), without the change | 39,994 | 0 | 6 |
| The same, with it | 40,000 | 0 | 0 |
| Queries of record 70 (second set, 20,000), with it | 19,972 | 0 | 0 |

The other 28 of the last row have too many rows or levels for the test, or fail with the error of #748.

A small query of this shape over two tables with 3 and 40 rows never ended, in each of 3 runs. It is a test now, and ends in well
under a second. Plain DataFusion 55.3.0 and 56.1.0 don't end it either, with the default options (stopped after 10 s).

Times on a c8gd.2xlarge (8 Arm cores), 5 million readings with 500,000 ids on local disk, medians of three rounds, in ms:

| | Without the change | With it |
|---|---:|---:|
| A join of 20 ids below a partitioned join, readings sorted by id | 15.5 | 34.9 |
| The same, readings not sorted by it | 28.9 | 67.3 |
| That join alone: it keeps its filter | 8.6 | 8.4 |

Five more queries whose joins keep their filters took the same time with and without it, within 2%.

None of the joins in our benchmarks loses its filter. With a build that writes down each join that does, `timebench run` planned 485
queries of `tsbs-iot` (`small` and `standard`) and `iiot` (`tiny` and `small`), some of them several times. 208 of the plans have one to three joins
that give a filter, and all kept them. The small query above is written down as one that loses it.

**Raw results, except for the random queries:**
[bench/results/experiments/2027-01-02/join-waits](../../bench/results/experiments/2027-01-02/join-waits/README.md).

**To repeat it:** `times.py.txt` there, and
[`random_queries.py.txt`](../../bench/results/experiments/2027-01-02/true-keys/random_queries.py.txt) for the queries.

## Decision

Joins with one build side for all partitions give no filter to scans if a step above can leave out single partitions of them
(`query/join_waits.rs`). These queries read more, here 2.3 times as long, but they end. All other joins keep their filters.

The file goes once we use a DataFusion release with the fix. Its test `datafusion_needs_this` fails then, and the one in
`tests/joins.rs` has to pass without the file.

## How sure we are

High. The small query shows the cause, DataFusion's issue describes the same one, and no random query waits any more.

## What the measurements can't show

- How often such joins are in real queries, and what they cost on object storage.
- Whether a step that we don't know can leave partitions out. Steps with several inputs count as such, except for unions and joins
  that read every partition.

## What would change our mind

- A release of DataFusion with the fix: delete the file.
- A query that still never ends.
