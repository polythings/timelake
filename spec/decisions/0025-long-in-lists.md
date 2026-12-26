---
number: 25
title: Long lists of series skip pages, and those from joins do so only on object storage
status: accepted
decided: 2026-10-18
confidence: high
raw-data: some
specs: [24]
issues: [103, 121]
---

# 25. Long lists of series skip pages, and those from joins do so only on object storage

**Accepted** · decided 2026-10-18 · confidence: high · raw data: partly · specs: [24](../0024-in-list-pruning.md)

## Question

DataFusion skips pages for lists of up to 20 values. A query for 100 devices reads far too much. Can longer lists skip pages, too?

## Options

- **Look up which pages can hold a value of the list,** and hand the scan only those. For lists in the query.
- **Split the list of a join** into lists of 20, which DataFusion can use. That list is known only once the query runs.
- **The split for all scans,** or only where filters aren't applied while decoding.
- **A hidden column with a series id:** [decision 4](0004-no-hidden-series-id.md).

## Measurements

**Setup:** 2026-10-18, M1 Pro laptop, release build, IIoT small (30 days, 1,000 tags).

Lists in the query, local disk, best of 7:

| | Off | On |
|---|---:|---:|
| Compacted, 21 tags | 52.6 ms | 26.4 ms |
| Compacted, 100 tags | 54.2 ms | 30.9 ms |
| Not compacted, 21 tags | 73.5 ms | 35.5 ms |
| Not compacted, 100 tags | 93.3 ms | 88.2 ms |

Joins, all queries of the benchmark, geometric mean of the best repeats:

| | Off | On |
|---|---:|---:|
| Local disk, split for all scans | 47.6 ms | 50.5 ms |
| of that, `energy` | 64.5 ms | 32.7 ms |
| of that, `daily-stats` | 469 ms | 712 ms |
| Object storage (RustFS, 20 ms, 50 MiB/s) | 38.4 ms | 36.7 ms |
| of that, `energy` | 54.0 ms | 26.4 ms |

**Raw results:** experiments 12 and 13 in [`experiments/2026-10-18`](../../bench/results/experiments/2026-10-18/README.md) for the joins. None
in the repository for the first table.

**To repeat it:** `uv run timebench run iiot --scale small --systems timelake --readers timelake`, with
`TIMEBENCH_TIMELAKE_SETTINGS=timelake.in_list_pruning=true` and `=false`.

## Decision

Lists in the query skip pages everywhere (`in-list-pruning`). Lists from joins do so only on object storage. On a local disk, the filters are also
applied to each row while decoding, and then the added lists cost more than they save.

## How sure we are

High. The first version was worse on local disk, and the runs show which queries and why.

## What the measurements can't show

- Joins with more than 150 series: DataFusion makes no list then
  ([#121](https://github.com/polythings/timelake/issues/121)).
- More than 1,000 series in the table.

## What would change our mind

- DataFusion skips pages for long lists itself.
- Dashboards over thousands of devices. Then #121 is due.
