---
number: 26
title: Connections aren't opened early
status: rejected
decided: 2026-10-14
confidence: medium
raw-data: none
specs: [7]
issues: []
---

# 26. Connections aren't opened early

**Rejected** · decided 2026-10-14 · confidence: medium · raw data: none · specs: [7](../0007-table-head.md)

## Question

The first query of a process opens connections to the store, which takes time. Does it help to open some while the table is still being
loaded?

## Options

- **No,** as before. The option `timelake_warm_connections` turns it on.
- **Four small HEAD requests** beside the first read, so that the reads of the data find open connections.

## Measurements

**Setup:** 2026-10-14, first queries only, median of 15 for each. In ms.

| First query | S3 | S3, 4 connections early | Tigris | Tigris, 4 connections early |
|---|---:|---:|---:|---:|
| `one-truck-latest` | 240 | 245 | 210 | 213 |
| `last-loc` | 313 | 329 | 269 | 273 |
| `one-truck-history` | 560 | 543 | 522 | 497 |
| `fleet-avg-velocity` | 567 | 543 | 511 | 492 |

**Raw results:** none in the repository. The write-up is in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#p2--p3-footers-in-the-head-connections-opened-early-2026-10-14).

**To repeat it:** `bench/v0/small.py --queries-only --cold-runs 5`, with and without `timelake_warm_connections=4`.

## Decision

Off by default. It saves scans 17 to 25 ms at most, brings nothing for queries of one device, and costs four requests each time a process
loads a table.

## How sure we are

Medium. The gain is within the noise on S3, with 15 runs of each.

## What the measurements can't show

- Machines in the same region as the store, for which a new connection is a larger part of the time.
- Queries with many parallel reads.

## What would change our mind

- A measurement in the region, where first queries are much faster than these.
