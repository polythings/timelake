---
number: 31
title: Queries for the newest rows read the newest partitions first, more of them at a time
status: accepted
decided: 2026-12-24
confidence: high
raw-data: none
specs: [25]
issues: [72, 419, 421]
---

# 31. Queries for the newest rows read the newest partitions first, more of them at a time

**Accepted** · decided 2026-12-24 · confidence: high · raw data: none · specs: [25](../0025-newest-first.md)

## Question

`ORDER BY time DESC LIMIT 10` read the whole table. Partitions are stretches of time, so the newest one mostly has the answer. In which order,
and how many at a time, are they read?

## Options

- **Newest first, then 1, 2, 4, 8 more at a time,** until none that is left can have a row of the answer.
- **Newest first, one after the other,** the first version. If few rows meet a condition, that is a round trip for each partition.
- **All at once,** as without the setting `newest-first`.
- **Rows in one stream or in several.** Queries for the newest buckets use several, those for rows one.

## Measurements

**Setup:** 2026-10-18 and 2026-10-19, M1 Pro laptop, release build, best of 7:

| | Off | On |
|---|---:|---:|
| IIoT, 30 days: the 100 newest before a past time | 298 ms | 38 ms |
| IIoT: the 10 newest | 68 ms | 68 ms |
| TSBS IoT, RustFS (20 ms, 50 MiB/s): the 10 newest | 392 ms | 320 ms |
| TSBS DevOps: the newest five minutes, one stream | 254 ms | 705 ms |
| the same, several streams | 254 ms | 115 ms |

One partition at a time against more and more, 2026-12-24, debug builds, a local S3 server. Round trips one after another:

| | One | More and more | Megabytes |
|---|---:|---:|---:|
| 10 alarms, all in the oldest of 128 days | 132 | 8 | 6.11 → 6.11 |
| 10 alarms, one every 8 days | 42 | 8 | 1.95 → 3.37 |
| 10 readings of a tag that was silent for 10 days | 12 | 5 | 0.58 → 0.77 |

**Raw results:** none in the repository. The write-ups are in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#newest-rows-by-several-columns-and-of-conditions-that-few-rows-meet-2026-12-24-419-421).

**To repeat it:** such queries with `--set newest_first=true` and `=false`.

## Decision

Newest first is on by default, and the number of partitions doubles while the answer isn't found. A query for rows that are far back waits for a
few round trips instead of one for each day. It reads at most about twice the partitions that it needed.

## How sure we are

High. Few queries lose anything, and the number of round trips follows from the rule.

## What the measurements can't show

- Times on S3 for the second table: only requests were counted there.
- The newest day itself is read whole, since files are sorted by series.

## What would change our mind

- An index of the newest rows that answers more of these queries.
