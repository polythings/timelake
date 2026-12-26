---
number: 30
title: Files are split among cores only from 10 MiB on
status: accepted
decided: 2026-10-21
confidence: medium
raw-data: some
specs: [21]
issues: [184, 675]
---

# 30. Files are split among cores only from 10 MiB on

**Accepted** · decided 2026-10-21 · confidence: medium · raw data: partly · specs: [21](../0021-reader.md)

## Question

DataFusion 55 splits files from 1 MiB on into ranges, one for each core. Before, it did so from 10 MiB on. Which is better for Timelake?

## Options

- **10 MiB,** as with DataFusion 54.
- **1 MiB,** the new default.
- **Split where groups of rows begin.** The table's head has the footers that this needs. Not built.

## Measurements

**Setup:** 2026-10-21, M1 Pro laptop under other load, release builds, local disk, TSBS IoT small, with all answers checked.

| | DataFusion 54 | DataFusion 55, 1 MiB | DataFusion 55, 10 MiB |
|---|---:|---:|---:|
| `breakdown-frequency` after maintenance | 10.8 ms | 15.7 ms | |
| The same, best of 10 in turns with DataFusion 54 | 10.1 ms | 15.5 ms | 10.0 ms |
| All queries after maintenance, geometric mean | 4.21 ms | | 4.03 ms |

The table of that query has 2 MB in three files. They became 10 ranges, most of them without a group of rows, so fewer cores had something to do.

**Raw results:** [`experiments/2026-10-21`](../../bench/results/experiments/2026-10-21/README.md) has the runs of the benchmark. None in the
repository for the numbers on S3 below: they are from [#675](https://github.com/polythings/timelake/issues/675).

**To repeat it:** `SET datafusion.optimizer.repartition_file_min_size` to 1048576 and to 10485760 before the query.

## Decision

Timelake sets 10 MiB, unless the caller sets something else. Small files have one group of rows or a few, and a range without one reads
nothing.

## How sure we are

High on a local disk: the cause is known, and the old time came back. Open on object storage, where the choice wasn't measured. That is why
the confidence is medium.

## What the measurements can't show

- Object storage: all runs were on a local disk. The groups of rows of a file under 10 MiB are read one after another, and on S3 each
  costs a round trip. There, `avg` of one column took 197 ms for a file of 10.4 MB with 5 groups, and 104 ms for one of 55.4 MB with 21
  (medians of 24, #675). No other limit was tried in that run.
- Files between 1 and 10 MiB with many groups of rows, as other programs write them. More splits could help there.

## What would change our mind

- A smaller limit for object storage only, or a split by groups of rows, that is faster there and doesn't slow down small files with one group or
  several queries at once ([#675](https://github.com/polythings/timelake/issues/675)).
- Splitting where groups of rows begin. Then no threshold is needed.
