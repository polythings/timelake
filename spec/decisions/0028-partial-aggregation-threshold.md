---
number: 28
title: The threshold for giving up partial aggregation stays
status: rejected
decided: 2026-12-23
confidence: medium
raw-data: none
specs: [21]
issues: [34]
---

# 28. The threshold for giving up partial aggregation stays

**Rejected** · decided 2026-12-23 · confidence: medium · raw data: none · specs: [21](../0021-reader.md)

## Question

DataFusion groups rows in each partition first, and gives that up after 100,000 rows if it doesn't help. With many partitions, none may
ever see so many. Is a lower threshold faster?

## Options

- **100,000 rows,** DataFusion's default.
- **8,192 rows.**

## Measurements

**Setup:** 2026-12-23, plain DataFusion 54.1 on local files of the IIoT benchmark, 32 partitions, the average for each tag and second, 9 runs of
each in turns, on a busy laptop. Best / median:

| Range | Groups | 100,000 rows | 8,192 rows |
|---|---:|---:|---:|
| 1 hour | 0.5 million | 157 / 168 ms | 153 / 181 ms |
| 4 hours | 2.1 million | 373 / 435 ms | 356 / 440 ms |
| 12 hours | 6.2 million | 922 / 1,197 ms | 914 / 1,253 ms |

**Raw results:** none in the repository. The numbers are in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#skipping-partial-aggregation-earlier-no-gain-2026-12-23-34).

**To repeat it:** set `datafusion.execution.skip_partial_aggregation_probe_rows_threshold` for such a query.

## Decision

The default stays. The difference is within the noise, and in the medians the lower threshold is even a little slower.

## How sure we are

Medium. The laptop was busy, so a gain of a few percent wouldn't have been seen.

## What the measurements can't show

- Timelake's own reader, and object storage.
- Groups by several long texts, for which the first step costs more.

## What would change our mind

- A profile in which the first step takes much of the time without making the rows fewer.
