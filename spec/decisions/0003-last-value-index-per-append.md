---
number: 3
title: The last-value index is one Parquet file, written anew by every append
status: accepted
decided: 2026-10-19
confidence: medium
raw-data: some
specs: [6]
issues: [119, 120]
---

# 3. The last-value index is one Parquet file, written anew by every append

**Accepted** · decided 2026-10-19 · confidence: medium · raw data: partly · specs: [6](../0006-last-value-index.md)

## Question

"The newest value of every device" is the most common query, and a scan is slow at it. How does a table keep the newest row of
each series, and what may that cost each append?

## Options

- **No index:** scan the newest files.
- **One Parquet file for each snapshot,** with one row per series. An append merges the last one with its own newest rows. Any
  engine can read it.
- **The same in a Puffin blob,** Iceberg's format for statistics. Fewer engines read those. Not measured.
- **Differences:** each append writes only its newest rows, readers merge them, and maintenance puts them together
  ([#119](https://github.com/polythings/timelake/issues/119)). Not built.
- **Several files, by a hash of the series.** An append whose rows touch every part gains nothing. Not measured.

## Measurements

**What it saves.** The first version, October 2026, TSBS IoT (500 trucks, 3 days, 1,728 commits), tables on RustFS with a delay
added to each request, from an M1 Pro laptop. Requests of `last-loc`, the last position of each truck
([V0.md](../../bench/results/V0.md)):

| Timelake with the index | Iceberg, plain appends, with DuckDB | Lance |
|---:|---:|---:|
| 12 | 1,733 | 3,614 |

**What it costs.** 2026-10-19, M1 Pro laptop, local disk, release build. An append of 100,000 rows of random series, median of
20 ([PERFORMANCE.md](../../bench/results/PERFORMANCE.md#p10-extending-the-last-value-index-at-a-million-series-2026-10-19)):

| | 100,000 series | 1,000,000 series |
|---|---:|---:|
| Append, index and rows sorted together | 66 ms | 264 ms |
| Append, two sorted inputs merged | 54 ms | 171 ms |
| Of that, encoding the index with ZSTD 3 | | 78 ms, 9.1 MB |
| Encoding it without compression | | 50 ms, 25.1 MB |

**Raw results:** `*.v0-s3-*.jsonl` in [`bench/results`](../../bench/results) for the queries. None in the repository for the
cost: these were scratch tests.

**To repeat it:** `uv run timebench run tsbs-iot --target s3 --systems timelake,iceberg,lance` for the queries. For the cost, time
appends to tables with 100,000 and 1,000,000 series. There is no command for that.

## Decision

One Parquet file per snapshot, merged and written anew by each append (D18). Queries for the newest rows need a dozen requests
instead of thousands. Up to some hundred thousand series, the cost disappears in the append, and one file is simple for other
engines to read.

## How sure we are

High that an index is needed. Medium that writing all of it each time is right: it is, up to about a million series.

## What the measurements can't show

- 10 million series: about 1.5 s for each commit is an estimate from the numbers above.
- The cost on S3, where the file is also uploaded with each append.
- Tables in which most series are idle, which gain most from differences
  ([#120](https://github.com/polythings/timelake/issues/120)).

## What would change our mind

- A table with several million series that gets small appends. Then #119 is due.
- An index that other engines ignore anyway. Then its form could change freely.
