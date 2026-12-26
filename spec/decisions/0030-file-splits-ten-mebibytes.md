---
number: 30
title: Files are split among cores only from 10 MiB on
status: accepted
decided: 2026-10-21
confidence: high
raw-data: all
specs: [21]
issues: [184]
---

# 30. Files are split among cores only from 10 MiB on

**Accepted** · decided 2026-10-21 · confidence: high · raw data: in the repository · specs: [21](../0021-reader.md)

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

**Raw results:** [`experiments/2026-10-21`](../../bench/results/experiments/2026-10-21/README.md) has the runs of the benchmark.

**To repeat it:** `SET datafusion.optimizer.repartition_file_min_size` to 1048576 and to 10485760 before the query.

## Decision

Timelake sets 10 MiB, unless the caller sets something else. Small files have one group of rows or a few, and a range without one reads
nothing.

## How sure we are

High for small files: the cause is known, and the old time came back.

## What the measurements can't show

- Files between 1 and 10 MiB with many groups of rows, as other programs write them. More splits could help there.

## What would change our mind

- Splitting where groups of rows begin. Then no threshold is needed.
