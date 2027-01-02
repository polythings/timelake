---
number: 23
title: Filter pushdown
area: Reading
status: done
updated: 2027-01-02
versions: [0.7.0, unreleased]
related: [21, 22]
issues: [75]
---

# 23. Filter pushdown

**Done** · updated 2027-01-02 · versions 0.7.0, unreleased · milestone: [Fast first queries on object storage](milestones/fast-first-queries.md)
· related: [spec 21](0021-reader.md), [spec 22](0022-block-cache.md)
· decision records: [Filters are applied while decoding on local disk, and not on object storage](decisions/0023-filter-pushdown-by-store.md), [Rules of our own around DataFusion's wrong answers to joins](decisions/0070-rules-around-join-faults.md), [Only keys that are true reach the rules that rely on them](decisions/0083-only-true-keys.md), [Joins whose partitions can be skipped give no filter to scans](decisions/0090-joins-without-a-wait.md), [A join is sorted by one side only](decisions/0091-one-order-after-a-join.md), [Columns that NULL is put into don't count as constants](decisions/0092-constants-below-outer-joins.md)

## Summary

Late materialization: the reader applies filters while decoding Parquet and decodes the other columns only for rows
that pass. It helps on local disk and costs a round trip per row group on object storage, so the default turns it on
for local files only.

## Design

- **Setting `filter-pushdown`** (`auto`, `true`, `false`; table and session). `auto`, the default, turns it on for local
  files and off on object storage. Timelake's scans don't follow DataFusion's
  `datafusion.execution.parquet.pushdown_filters` (0.7.0, breaking).
- **Entries of a map inside a struct** (#377): DataFusion makes one access of `s['m']['k']`, with the path `m`, `k`, and
  the scan accepts a condition on it as one on a field of a struct. But no column of the file has that path. The query
  failed, or, if the file's struct had to be cast, left the condition out. So `query/map_entries.rs` makes two accesses
  of it before the physical plan, and a filter above the scan applies the condition. Fields of structs keep the
  pushdown.
- **Filters that joins give to scans** (#731) went by a column's name in DataFusion 55, which can be another column's further
  down. DataFusion 56 goes by the column, so Timelake's rule for it is gone ([decision 70](decisions/0070-rules-around-join-faults.md)).
- **Keys of a grouping or a join** (#747, #793): after some groupings, DataFusion 55 and 56 take a column for a key that is in
  several rows, and rules that rely on it drop rows or steps. `query/true_keys.rs` corrects the keys in `FROM`, at the
  end of the analyzer, and before each of the four optimizer rules that rely on them
  ([decision 83](decisions/0083-only-true-keys.md)).
- **Filters by local time** (#193): since DataFusion 56, `time AT TIME ZONE 'Europe/Berlin'` is a function that gives the local
  time, and no longer a cast that a filter can be freed from. `query/time_zones.rs` says which range of `time` a local time
  stands for, so files are skipped and rollups used as before. A local time that comes twice has no such range, and the
  filter stays as it is. The same file says that a time without a zone is UTC where it is compared with a time of another
  zone. DataFusion takes it for the local time of that zone, which gave other rows than before.
- **Joins that wait for a partition that nobody reads** (#796): a join of two partitioned inputs leaves a partition out if its build side is
  empty there. A join below it with one build side for all partitions then waits for ever, for the sake of the filter that
  it gives to scans. `query/join_waits.rs` takes that filter from joins of which single partitions can be left out
  ([decision 90](decisions/0090-joins-without-a-wait.md)).
- **Columns with one value only** (#764, #795): DataFusion 55 still took them for constants after an outer join or grouping sets have
  put NULL beside that value, and left out sorts by them. DataFusion 56 has it right ([decision 92](decisions/0092-constants-below-outer-joins.md)).
- **The order after a join** (#809): DataFusion 55 and 56 say that the rows of a hash join or sort-merge join are sorted by one side, and
  then by the other. Rows that are equal in the first order aren't. `query/one_side_orders.rs` takes the order from the other side
  ([decision 91](decisions/0091-one-order-after-a-join.md)).
- **Measured** (2026-10-17, [`bench/results/PERFORMANCE.md`](../bench/results/PERFORMANCE.md), P8): TSBS geomeans 4–5%
  faster on local disk, selective group-bys up to 40%; first queries 12–17% slower at 20 ms per request. The Phase 0
  baseline found the same direction in plain DataFusion: 1.2–1.6× slower on object storage (extra range requests),
  slightly faster locally ([spec 44](0044-timebench.md)).

## Open questions and issues

- [#75](https://github.com/polythings/timelake/issues/75) Query: re-measure Parquet filter pushdown (late materialization)

## History

- 2026-10-17: built and measured (P8)
- 2026-10-19: moved from SPEC.md into spec 20, then into this spec when the specs were regrouped one per feature.
- 2026-12-24: conditions on entries of maps inside structs are applied after decoding (#377).
- 2026-12-30: filters from joins stop at a name that leads to more than one column (#731).
- 2027-01-02: rules that leave work out because of a key only see keys that are true (#747, #793).
- 2027-01-02: a join whose partitions can be skipped gives no filter to scans, and no longer waits for ever (#796).
- 2027-01-02: sorts by a constant stay above steps that put NULL beside it (#764, #795).
- 2027-01-02: a join counts as sorted by one side only (#809).
- 2027-01-02: filters by the local time of a zone pick a range of the time (#193).
- 2027-01-02: DataFusion 56 has #731, #764, #793, and #795 right, and their rules are gone (#193).
