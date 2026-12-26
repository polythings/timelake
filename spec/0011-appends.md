---
number: 11
title: Appends
area: Writing
status: done
updated: 2026-12-26
versions: [0.1.0, 0.5.0, 0.6.0, 0.7.0, unreleased]
related: [2, 5, 12, 14, 15, 19]
issues: [54, 67, 464, 515, 609]
---

# 11. Appends

**Done** · updated 2026-12-26 · versions 0.1.0, 0.5.0, 0.6.0, 0.7.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Writes from JavaScript](milestones/javascript-writes.md), [Tuned on real data](milestones/real-data.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 2](0002-commits.md), [spec 5](0005-file-layout.md), [spec 12](0012-late-data-and-dedup.md), [spec 14](0014-hot-tier.md), [spec 15](0015-backfill.md), [spec 19](0019-compaction.md)
· decision records: [Loads check every value, though that takes longer](decisions/0019-exact-values.md), [Appends sort rows by numbered series](decisions/0020-numbered-series-sort.md), [Declared rounding is a decimal column that rounds what it gets, and only if the table asks for it](decisions/0036-rounding-in-decimal-columns.md)

## Summary

An append takes Arrow batches, aligns them to the table's schema, sorts them by (partition, series…, time), keeps the
last of equal keys, writes Parquet in the table's layout and commits it, then runs inline maintenance. Writers batch
rows and commit every few seconds or megabytes; batch IDs make retries safe.

## Design

### Ingestion modes
- **Continuous:** Records stream into `timelake-ingest` ([spec 36](0036-ingest-and-rules.md)) or the Rust/Python
  writer. They are buffered and committed to Iceberg every *T* seconds or *S* MB (`timelake-ingest` defaults:
  10 s / 128 MiB).
- **Batch / backfill:** Bulk loads of historical data go through the backfill path ([spec 15](0015-backfill.md)).
- **Idempotency:** An append carries the IDs of the batches that its rows are, which are committed with them, so
  repeated batches are no-ops ([spec 2](0002-commits.md)).
- **Seconds-fresh reads** before a commit need the hot tier ([spec 14](0014-hot-tier.md)).

### The write path
1. **Align** the batches to the table's schema; fill `_ingest_ts` with the time the append started unless the input
   brings its own values ([spec 12](0012-late-data-and-dedup.md)). Types are converted only where no value is lost: a
   value that doesn't fit (out of range, unparsable, inexact) is an error naming the column, never a null. Text is read
   the same way (`timelake_format::text`, also for CSV files): with all of its digits, or not at all. Only the fraction
   of a number becomes the nearest `float` or `double`, since hardly any is exact. The rules go for the values inside
   structs, lists of any kind, and maps, too. With `round-decimals` (off by default), numbers for a decimal column are
   rounded first (`timelake_format::rounding`): see [Rounding](#rounding-to-declared-decimals). Two keys of a map that would become the same one are an error.
2. **Sort** by `(partition, series…, time, insertion time)` and split by time partition. With dedup on, only the last
   of equal `(series, time)` keys is kept, so every file is free of duplicates on its own (0.5.0). Appends past 1 GiB
   sort groups of up to 1 GiB and merge them, so a string column of more than 2 GiB no longer overflows (0.7.0).
   Rows are hardly compared with each other (`timelake_format::order`): the values of the key's first columns are
   numbered, such as the days and the series, and each row goes into the bucket of its numbers, in the order of the
   input. In a bucket, 64 bits of the rest of the key decide, such as the time. Rows that are in order already are
   neither sorted nor copied.
3. **Write** Parquet in the table's layout ([spec 5](0005-file-layout.md)), columns encoded in parallel (0.6.0).
4. **Commit** in two steps ([spec 2](0002-commits.md)), with the extended last-value index
   ([spec 6](0006-last-value-index.md)) and head ([spec 7](0007-table-head.md)).
5. **Maintain** inline when thresholds are met ([spec 20](0020-maintenance.md)).

### Rounding to declared decimals
A decimal column declares its decimals, and values as decimals take less space than as `double`s
([spec 5](0005-file-layout.md)). Few `double`s are exact decimals, so without rounding an append refuses them.
`round-decimals` accepts that loss for a table ([why like this](decisions/0036-rounding-in-decimal-columns.md)):

- **One rule:** half away from zero, on the decimal text of the number. For a `double` or `float` that is the shortest
  text that reads back as the same number, so 2.675 becomes 2.68 whether it comes as a `double`, as text, or as JSON.
  Rounding the value in binary gives 2.67, and then two writers of the same reading differ.
- **One implementation:** the engine, the WASM writer, the command line, and the ingestion call
  `timelake_format::rounding`. Their tests share the cases in `fixtures/rounding.csv`. The result is worked out with
  arithmetic, and from the text only close to the middle between two decimals; a test compares both on random numbers.
- **Once, and first:** the row is rounded before dedup, files, the last-value index, rollups, and rules see it.
- **Never silent:** appends, receipts, and `Stats` count the values that changed. NaN, infinity, and a number with too
  many digits before the point are errors that name the column and the value, as without the setting.
- **Not rounded:** the series key, since two series could become one, and decimals inside of structs, lists, and maps.

The same path runs in WebAssembly for JavaScript writers ([spec 13](0013-wasm-writes.md)).

**Recommended:** one writer per table batching rows into appends of a few thousand rows or more. Concurrent writers
are safe (optimistic commits), but each conflict costs a retry, and many tiny appends make many tiny files.

## Open questions and issues

- [#54](https://github.com/polythings/timelake/issues/54) Ingest: backpressure and limits
- [#67](https://github.com/polythings/timelake/issues/67) Ingest: measure arrival delay and derive how long a slot stays open

## History

- 2026-10-11: ingestion modes (SPEC.md §8)
- 2026-10-12: built in v0
- 2026-10-17: dedup within an append; columns encoded in parallel
- 2026-10-18: appends past 1 GiB sorted in groups and merged
- 2026-10-19: moved from SPEC.md into spec 9, then into this spec when the specs were regrouped one per feature.
- 2026-10-20: lossy type conversions on append are errors (#22), a timestamp to a coarser unit too
- 2026-12-24: maps, fixed-size lists, and list views are converted by the same rules; they had been refused since then
  (#398)
- 2026-12-25: text that would be rounded or cut off is an error, as other types were already, and so are given insertion
  times (#464)
- 2026-12-25: rows are sorted by buckets of their series instead of by comparing them (#515)
- 2026-12-26: numbers are rounded to the decimals of their column if the table wants it (#609)
