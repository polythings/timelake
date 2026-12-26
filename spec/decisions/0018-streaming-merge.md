---
number: 18
title: Compaction merges sorted files as a stream
status: accepted
decided: 2026-10-17
confidence: high
raw-data: none
specs: [19]
issues: [135]
---

# 18. Compaction merges sorted files as a stream

**Accepted** · decided 2026-10-17 · confidence: high · raw data: none · specs: [19](../0019-compaction.md)

## Question

Compaction read all files of a run into memory, and sorted them. That took too much memory for small machines and Workers. How should it
merge?

## Options

- **A k-way merge as a stream:** the files are sorted, so one batch of each is enough.
- **Sorting everything in memory,** as before.
- **Copying groups of rows without decoding them,** where files don't overlap ([#135](https://github.com/polythings/timelake/issues/135)).
  Not built.

## Measurements

**Setup:** 2026-10-17 and 2026-10-18, M1 Pro laptop, local disk, release builds. `timelake maintain` on TSBS IoT, 11.7 million rows in 72 files,
which become 3. Three runs each.

| | Time | Peak memory |
|---|---:|---:|
| Sort in memory | 3.65 to 3.73 s | 1.95 to 1.98 GB |
| Merge as a stream | 2.37 to 2.41 s | 529 to 542 MB |
| The same, and columns encoded in parallel | 1.16 to 1.21 s | 424 to 480 MB |

Two inputs in memory whose rows alternate, 10 million rows each:

| | Time |
|---|---:|
| First version of the merge | 13.9 s |
| Rows gathered in one pass | 9.9 s |
| And runs found by galloping | 2.57 s |
| Sorting both together | 3.43 s |

Batches of 1,024 to 16,384 rows made no difference beyond the noise.

**Raw results:** none in the repository. The write-ups are in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#streaming-compaction-2026-10-17-spec-19).

**To repeat it:** `timelake import --no-maintain` of hourly files, then `timelake maintain` on a copy of the table, under `/usr/bin/time -l`.

## Decision

Compaction streams. It takes a quarter of the memory and two thirds of the time, and gives the same rows in the same order. The engine and the
writer for JavaScript use the same code.

## How sure we are

High. The differences are large, in three runs each, and the output was compared column by column.

## What the measurements can't show

- Merges on S3, where reading the files takes longer.
- Tables with very many columns, for which one group of rows per file is a lot of memory.
- Files that aren't sorted: each of those is still read whole.

## What would change our mind

- Copying without decoding (#135), if most files don't overlap.
