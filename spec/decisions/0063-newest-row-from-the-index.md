---
number: 63
title: The newest row of some series comes from the last-value index
status: accepted
decided: 2026-12-26
confidence: high
raw-data: all
specs: [6]
issues: [618]
---

# 63. The newest row of some series comes from the last-value index

**Accepted** · decided 2026-12-26 · confidence: high · raw data: in the repository · specs: [6](../0006-last-value-index.md)

## Question

A query for the newest row of each series, filtered to some of them, scanned the data files, although the last-value index holds
exactly these rows. When may the index answer it?

## Options

- **If every condition keeps a series' newest row or drops the whole series:** conditions on the series key, and a lower bound for the
  time. Such a query reads the index, and all others scan.
- **Only without conditions,** as before.
- **With conditions on other columns too:** the index's row is checked first, and a scan looks for the series whose row fails. Put off
  until the promise that an index is complete is in ([#290](https://github.com/polythings/timelake/pull/290)).

## Measurements

**Setup:** main at `4518afadc` against the branch at `2b6c30fae`, on a c8gd.2xlarge with local files: 17.28 million rows, 1,000 devices, two
days. Medians in ms of new processes, four rounds of 10 runs, the two builds in turns.

| Series | Repeated, before | Repeated, from the index |
|--:|--:|--:|
| 1 | 9.2 | 1.0 |
| 10 | 21.2 | 1.2 |
| 100 | 99.9 | 1.8 |
| 750 | 622.7 | 6.0 |

First queries, and those with a lower bound, are in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#the-newest-row-of-some-series-from-the-index-2026-12-26-618).

**Raw results:**
[`newest-of-some-series.txt`](../../bench/results/experiments/2026-12-26/runs/newest-of-some-series.txt).

**To repeat it:** `timelake sql --bench-runs 10` with the query in PERFORMANCE.md, on a build of each commit.

## Decision

The index answers it if every condition keeps a series' newest row or drops the whole series. The time then depends on the number of
series asked for, and hardly on the history.

## How sure we are

High. The difference is far above the noise, and tests compare the rows with those of a scan.

## What the measurements can't show

- S3, where a scan also waits for requests.
- An index that an older version left incomplete. A filtered query then misses the series that the index lacks, where a scan had
  found them.

## What would change our mind

- A query that gets another row from the index than from a scan.
