---
number: 25
title: Newest-first scans
area: Reading
status: done
updated: 2026-12-24
versions: [0.7.0, unreleased]
related: [21, 27]
issues: [72, 279, 419, 421]
---

# 25. Newest-first scans

**Done** · updated 2026-12-24 · versions 0.7.0, unreleased · milestone: [Fast first queries on object storage](milestones/fast-first-queries.md)
· related: [spec 21](0021-reader.md), [spec 27](0027-rollups.md)
· decision records: [Queries for the newest rows read the newest partitions first, more of them at a time](decisions/0031-newest-first.md)

## Summary

`ORDER BY time DESC LIMIT k`, and the k newest buckets of a `GROUP BY time_bucket(…)`, read time partitions newest
first and stop once older partitions can't hold a row of the answer. "The latest readings before a time" and "the last
few buckets" stop scanning the whole table.

## Design

- **Setting `newest-first`** (on by default; table and session).
- **Rows** (0.7.0, #72): `ORDER BY time DESC LIMIT k` reads time partitions newest first, in one output partition,
  and stops once it holds k rows newer than everything left. IIoT, 30 days: the 100 newest readings before a past time
  298 → 38 ms; TSBS IoT on local S3: the 10 newest readings 392 → 320 ms.
- **Buckets** (2026-10-19): the k newest buckets of `GROUP BY time_bucket(…) ORDER BY bucket DESC LIMIT k` (one
  aggregate, no `HAVING`): older time partitions are skipped once they can't hold a row of those buckets. The scan's
  partitions run in parallel under the aggregate and share what they've seen; rows not newer than the k-th bucket seen
  are skipped. TSBS DevOps `groupby-orderby-limit` 254 → 115 ms. A first version with one output partition was slower
  (705 ms).
- **Further sort columns** (2026-12-24, #419): the time, or the bucket, only has to come first. The scan stops when the
  k-th newest time is newer than everything in the partitions left, not when it is equal, so every row of that time is
  read, and the sort above puts them in order. A file that another program wrote can have rows without a time. They
  come first in a descending sort, unless it says `NULLS LAST`, so a partition with such a file is read first. Before, a
  query could leave them out if the file had other rows too, since its bounds don't tell.
- **More partitions at once** (2026-12-24, #421): if a condition holds for few rows, each partition was read only after
  the one before, a round trip or more each. Now one more partition is read at a time than have been read to the end: 1,
  2, 4, 8, and so on. All of them together are at most as many streams as a full scan has, and at most about twice as
  many partitions as needed. If the ones read so far had a part of the k rows, no more are read than are needed if the next
  ones hold as much. A partition that turns out not to be needed is given up while it is read. Partitions that the
  filters rule out by their files' bounds don't count. What counts are the streams that read files. DataFusion spreads
  the batches of a small scan over as many streams as the query has, for a filter for example, and those would make one
  partition take up all of them. For rows that only the oldest of 128 days
  has: 132 round trips before, 8 now, and 4 to 5 for a scan of the whole table.

## Open questions and issues

- [#72](https://github.com/polythings/timelake/issues/72) Query: newest-first pruning for latest-before-T and ORDER BY time DESC LIMIT
- [#279](https://github.com/polythings/timelake/issues/279) Newest-first queries: read footers partition by partition
- [#419](https://github.com/polythings/timelake/issues/419) Query: ORDER BY time DESC with a second sort column reads all partitions, not the newest first
- [#421](https://github.com/polythings/timelake/issues/421) Query: newest rows that few rows qualify for read one partition after another, a round trip each

## History

- 2026-10-18: rows built and measured (P8, #72)
- 2026-10-19: buckets; moved from SPEC.md into spec 20, then into this spec when the specs were regrouped one per
  feature.
- 2026-12-24: sorts by further columns (#419), rows without a time, and more partitions at once while the k rows aren't
  found (#421).
