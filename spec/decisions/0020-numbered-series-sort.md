---
number: 20
title: Appends sort rows by numbered series
status: accepted
decided: 2026-12-25
confidence: high
raw-data: all
specs: [11]
issues: [515]
---

# 20. Appends sort rows by numbered series

**Accepted** · decided 2026-12-25 · confidence: high · raw data: in the repository · specs: [11](../0011-appends.md)

## Question

Most of the time of a large append went into sorting its rows by series and time, on one core. Can that be faster with the same result?

## Options

- **Number the series, put the rows into buckets,** and sort the times in a bucket only if they aren't in order.
- **Compare rows column by column,** as before.
- **Fewer than 128 rows** are still compared, since numbering doesn't pay there.

## Measurements

**Setup:** 2026-12-25, c8gd.2xlarge (8 cores), release builds, local disk. Loads: medians of six runs. An idle database container was on the
machine by mistake during the loads.

| | Before | After | |
|---|---:|---:|---:|
| 5 million rows of CSV | 3.64 s | 1.34 s | −63% |
| 10 million rows of Parquet | 7.64 s | 1.84 s | −76% |
| The sort alone, 1 million rows of 1,000 series in turns | 357 ms | 57.5 ms | |
| The sort alone, 1 million rows in random order | 607 ms | 124 ms | |
| The sort alone, 1 million rows in order already | 66.7 ms | 38.4 ms | |
| An append of 200 rows, random series | 5.35 ms | 5.30 ms | −1% |

Appends of 10 to 127 rows that aren't in order take up to 0.4 µs longer in this step.

**Raw results:** `sort-loads.jsonl`, `sort-steps.jsonl`, `sort-small.jsonl`, and `sort-appends.jsonl` in
[`experiments/2026-12-25`](../../bench/results/experiments/2026-12-25/README.md).

**To repeat it:** the commands and the kinds of rows are in the README of that folder.

## Decision

Rows are sorted by numbered series. Loads take a quarter to two fifths of the time, and small appends the same as before. Both orders were
compared for each kind of rows, and are the same.

## How sure we are

High. The gain is far above the noise for all kinds of rows, and small appends were measured on purpose.

## What the measurements can't show

- Machines with fewer cores: a part of the gain is from using several.
- WebAssembly, which has one thread.

## What would change our mind

- A kind of rows for which it is slower. The limit of 128 rows is from this machine.
