---
number: 27
title: Queries don't read ahead
status: rejected
decided: 2026-12-23
confidence: medium
raw-data: none
specs: [22]
issues: [84]
---

# 27. Queries don't read ahead

**Rejected** · decided 2026-12-23 · confidence: medium · raw data: none · specs: [22](../0022-block-cache.md)

## Question

People who look at a chart move to the hour before, or to the next device. Should a query also load what they may ask for next?

## Options

- **No.** The cache loads blocks of 1 MiB anyway.
- **Widen each read** past the block. Not built.

## Measurements

**Setup:** 2026-12-23, IIoT small after maintenance, a local S3 server, one process. Requests for each query, one after another:

| Query | Requests |
|---|---:|
| One tag, the newest hour | 7 |
| The hour before, and the one before that | 0 |
| Another tag of the same machine | 0 |
| A tag of the next machine | 1 |
| The same tag, the day before | 4, at once |

**Raw results:** none in the repository. The numbers are in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#read-ahead-nothing-to-add-2026-12-23-84).

**To repeat it:** run such queries in one process, and look at `Lake.cache_stats()` after each.

## Decision

Nothing is read ahead. Files are sorted by series and time, so a block already has the times and the series beside those that were asked
for. Wider reads would only add bytes.

## How sure we are

Medium. The requests were counted for one path through one data set.

## What the measurements can't show

- Series with so many readings that an hour fills a block.
- Times: only requests were counted.

## What would change our mind

- Tables with much more data for each series and hour.
- Files in another order ([#635](https://github.com/polythings/timelake/issues/635) looks at some).
