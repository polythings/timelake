---
number: 7
title: Tables are partitioned by day unless told otherwise
status: accepted
decided: 2026-10-19
confidence: low
raw-data: none
specs: [5, 19]
issues: [131]
---

# 7. Tables are partitioned by day unless told otherwise

**Accepted** · decided 2026-10-19 · confidence: low · raw data: none · specs: [5](../0005-file-layout.md), [19](../0019-compaction.md)

## Question

Each partition of a table covers a stretch of time, and compaction merges files within one. How long should it be by default?

## Options

- **A day,** as before.
- **An hour:** a query for some hours reads whole files instead of parts of larger ones. There are 24 times as many files after
  compaction.
- **A month:** for tables with little data.
- **Hours for new data, days or months after compaction** ([#131](https://github.com/polythings/timelake/issues/131)). Not built.

## Measurements

**Setup:** 2026-10-19, M1 Pro laptop, local disk, TSBS DevOps standard, through Timelake's reader, best of 7.

| `double-groupby-all`, 12 hours of all hosts | Time |
|---|---:|
| Day partitions | 438 ms |
| Hour partitions | 343 ms |

The queries over all hosts took 20% to 25% less time with hours: they read 12 of 24 files whole, instead of half of one. Queries for one
series took little longer; the write-up has no number for that.

**Raw results:** none in the repository. The write-up is in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#p8-float-encoding-2026-10-19), at the end of the section on floats.

**To repeat it:** write the benchmark's table once with `--chunk hour` and once with `--chunk day`, then
`uv run timebench run tsbs-devops --scale standard --systems timelake --readers timelake --reuse`.

## Decision

A day stays the default. A partition's length can't change after the table is created, hours make many small files in tables that get little
data, and the gain was seen for one kind of query. `--chunk` and `chunk_interval` set an hour or a month for a table that needs it.

## How sure we are

Low. This was a side result of another measurement, on one data set. "For now" is what the write-up says.

## What the measurements can't show

- Object storage, where each file costs requests.
- What hours do to appends with late rows, to compaction, and to the size of the metadata.
- Tables with much more or much less data for each day.

## What would change our mind

- #131: hours for new data would give both. It needs partitions that change with age.
- Measurements on S3 with the number of rows for each day as the variable. The default could then follow from it.
