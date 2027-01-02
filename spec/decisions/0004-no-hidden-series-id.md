---
number: 4
title: No hidden column with an id of the series
status: rejected
decided: 2026-10-18
confidence: medium
raw-data: some
specs: [4, 12, 24]
issues: [103]
---

# 4. No hidden column with an id of the series

**Rejected** · decided 2026-10-18 · confidence: medium · raw data: partly · specs: [4](../0004-table-contract.md), [12](../0012-late-data-and-dedup.md), [24](../0024-in-list-pruning.md)

## Question

A series key is often one or several texts. Would a hidden column `_series_id` with a 64-bit hash of the key make deduplication
and queries for many series faster?

## Options

- **No column:** the hash stays inside indexes, and queries compare the key's own columns.
- **A hidden column** in every data file, for comparing copies of a reading and for skipping pages.

## Measurements

The column itself was never built. What was measured is the time that it could save at most.

**Setup:** 2026-10-18, commit `f8c9b22` (from before the history was rewritten, so it isn't in the repository any more), M1 Pro
laptop, local disk, release build. The industrial benchmark (IIoT small, the key is one text), loaded with the maintenance in
appends only, so that files overlap. 11 queries, 2 runs of each setting with 3 repeats, geometric means.

| | Without deduplication on read | With it |
|---|---:|---:|
| First run | 54.0 ms | 61.7 ms |
| Best repeat | 37.3 ms | 45.0 ms |
| `energy`, best repeat | 71.9 ms | 100.3 ms |

In `energy`, comparing keys takes 2.1 ms. The scan takes 631 ms over all partitions instead of 341: overlapping files are merged in
fewer partitions, of unequal size. An id wouldn't change that.

Skipping pages: DataFusion does it for lists of up to 20 values, whatever their type. A list of 20 tags decodes 2.4 million rows, and
one of 21 tags 12.4 million. An id would hit the same limit.

**Raw results:** the runs `iiot-ingested`, `dedup-true`, and `dedup-false` in
[`experiments/2026-10-18`](../../bench/results/experiments/2026-10-18/README.md) (experiment 11). None for the lists, which were
scratch tests. The write-up is in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#q4-no-hidden-_series_id-column-2026-10-18).

**To repeat it:** `uv run timebench run iiot --scale small --systems timelake --readers timelake --checkpoints ingested`, once more
with `--reuse` and `TIMEBENCH_TIMELAKE_SETTINGS=timelake.read_dedup=false`.

## Decision

No such column. It would save the 2 ms of comparing keys in a query of 100 ms, and nothing in the scan. Long lists of series are
skipped by the bounds of the key's own columns instead ([spec 24](../0024-in-list-pruning.md)): 100 tags take 31 ms instead of 54 in
compacted files. That needs no change to the tables.

## How sure we are

Medium. The time to be saved was measured, and is small. The column itself wasn't tried.

## What the measurements can't show

- Keys of several long texts, whose comparisons cost more than those of one short tag.
- Joins and `GROUP BY` on the series, which could be faster on one number.
- Tables on object storage, and more than 1,000 series.

## What would change our mind

- A profile of real queries in which comparing or hashing keys takes a tenth of the time or more.
- A reason to have the id in the files anyway, such as buckets by series.
