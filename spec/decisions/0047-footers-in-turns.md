---
number: 47
title: The queries of a lake read 32 footers at a time
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [22]
issues: [636, 671]
---

# 47. The queries of a lake read 32 footers at a time

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [22](../0022-block-cache.md)

## Question

An export of one small customer from a table with many files took longer than DuckDB's on the same files, and some runs took much longer
than others ([#671](https://github.com/polythings/timelake/issues/671)). The scan also fetched blocks twice and used more memory with the
block cache than without it ([#636](https://github.com/polythings/timelake/issues/636)). What should a scan of many files do differently?

## Options

- **A limit on the footers that the queries of a lake read at the same time** (`timelake_footer_reads`), of 16 to 96. Before, a query read
  the footers of all its files at once.
- **A limit for each scan,** instead of one for all queries of a lake.
- **A share of the block cache for each scan,** half of the budget. Past it, the scan reads what the cache has, and fetches the rest from the
  store without keeping it.
- **More files at once than the query has partitions:** the scan reads 64, 128, or 256 files, and hands them on as 32 partitions.
- **Smaller requests past the cache:** ranges are put into one request if they are at most 16 KiB, 64 KiB, or 256 KiB apart, instead of
  1 MiB.

## Measurements

**Setup:** 26 December 2026, S3 directly, without a proxy, from a c8gd.2xlarge (8 cores) in the same region, `d5f36be69` with the change. The table has 105.12 million
rows of 2,000 devices, one file of about 1.1 MB for each of 365 days. `COPY (SELECT * … WHERE customer = …) TO` a Parquet file, 420,480 rows,
with 32 partitions. Each run is a new process, and the cases took turns. "Before" is the changed build with both options set as it was before
(`timelake_footer_reads=0`, and no limit for a scan).

**The limit, 40 runs of each case:**

| Case | p50, s | p95 | Max | CPU, s | Peak, MiB | GETs | Segments sent again, all runs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Before: all through the cache, all footers at once | 0.86 | 5.23 | 5.24 | 1.44 | 467 | 846 | 266 |
| The same, 64 footers | 0.70 | 0.88 | 0.89 | 1.26 | 434 | 825 | 3 |
| Share of the cache, all footers at once | 0.75 | 0.96 | 1.02 | 1.24 | 281 | 596 | 14 |
| Share, 96 footers | 0.63 | 0.84 | 0.86 | 1.19 | 262 | 596 | 10 |
| Share, 64 footers | 0.64 | 0.79 | 0.80 | 1.15 | 250 | 596 | 5 |
| Share, 48 footers | 0.63 | 0.74 | 0.77 | 1.14 | 248 | 596 | 1 |
| **Share, 32 footers** | 0.64 | 0.70 | 0.70 | 1.11 | 245 | 596 | 1 |
| Share, 24 footers | 0.68 | 0.75 | 0.82 | 1.08 | 242 | 596 | 0 |
| Share, 16 footers | 0.82 | 0.85 | 0.86 | 1.07 | 241 | 596 | 0 |

In 4 of the 40 runs of the first case, the process took over 5 s to end. In the two that were looked at, the query had been done
for more than 4 s ([#708](https://github.com/polythings/timelake/issues/708)).

**More files at once, 30 runs of each case,** with the share and 64 footers:

| Files at once | 32 | 64 | 128 | 256 |
|---|---:|---:|---:|---:|
| p50, s | 0.64 | 0.64 | 0.62 | 0.66 |
| p95, s | 0.86 | 0.78 | 0.77 | 0.80 |

**Distance for merging, 7 runs of each case,** all reads past the cache, no limit on footers:

| Merged up to | 1 MiB | 256 KiB | 64 KiB | 16 KiB |
|---|---:|---:|---:|---:|
| p50, s | 0.94 | 0.95 | 0.98 | 0.94 |
| GETs | 595 | 1,325 | 2,055 | 2,420 |
| MB received | 502 | 302 | 147 | 134 |

**Raw results,** all in [`runs/footers`](../../bench/results/experiments/2026-12-26/runs/footers): `limit.txt`, `limit-and-files.txt`,
`distance.txt`, `one-processor.txt`, `two-processors.txt`, `four-queries.txt`, and `four-queries-2-processors.txt`.

**To repeat it:** `timelake -o timelake_footer_reads=32 -o timelake_cache_scan_bytes=134217728 sql "COPY … TO …" --stats`, with other numbers.
Reading more files at once and the distance were experiments in the code, which isn't in the repository.

**Small machines:** the same export with fewer processors, 12 runs of each case, medians in seconds. All but the first column with the share.

| Processors | Before | No limit | 64 | **32** | 16 |
|---|---:|---:|---:|---:|---:|
| 1 | 1.30 | 1.08 | 0.94 | 0.88 | 1.01 |
| 2 | 0.92 | 0.77 | 0.72 | 0.71 | 0.83 |

**The share, where it went wrong:** four exports of the same customer at the same time in one process.

| | 8 processors, 20 runs: p50, s | 2 processors, 8 runs: p50, s | GETs |
|---|---:|---:|---:|
| Before | 0.93 | 1.41 | 842 to 876 |
| Share, no limit on footers | 1.18 | 1.63 | 1,414 |
| Share, 32 footers for all queries | 1.15 | 1.67 | 1,413 |
| Share, 32 footers for each scan | 1.09 | 1.63 | 1,369 to 1,378 |
| Share, 64 footers for all queries | 1.14 | 1.60 | 1,414 |
| Share, 64 footers for each scan | 1.10 | 1.59 | 1,336 to 1,367 |

Before, the four queries shared the blocks that they fetched. A scan's share also counted blocks that were cached already or on their way for
another query. So each ran out of its share and fetched the rest for itself.

## Decision

The queries of a lake read at most 32 footers at the same time (`timelake_footer_reads`). 32 has about the same median as 48 to 96, the smallest
spread, and is at least as good with 1 and 2 processors. One limit for all queries and one for each scan differ by less than the spread, so there is
one for all, which also holds with many queries.

- **The share of the cache isn't in.** It saves requests and memory for one large scan (596 GETs instead of 825, and 250 MiB instead of 434 with
  64 footers), but it slowed down four equal queries. Counting only the blocks that a scan itself brings in should fix that. It stays open in
  [#636](https://github.com/polythings/timelake/issues/636).
- **More files at once than partitions** gains nothing once the footers are limited, so it isn't built.
- **Ranges are still merged up to 1 MiB apart.** The time is the same, and in the same region requests cost money and bytes don't.

## How sure we are

Medium. The effect of a limit is far above the noise and shows in several jobs, but it is one query on one table and one kind of machine. Without
the share, only 64 footers were compared with no limit (0.70 against 0.86 s). Why many footers at once are slow isn't proven: each needs a
connection of its own (about 450 in all), and far more TCP segments had to be sent again.

## What the measurements can't show

- A client far from the store, for which more requests at once count for more.
- The benchmarks of `timebench` read through a proxy on the same machine. Their clients never look up the store's name, so their times can't be
  compared with these.

## What would change our mind

- A store or a network on which a table with many files is faster with more footers at once.
- One limit on all reads of data that does as well for footers. Then a second one isn't needed
  ([#713](https://github.com/polythings/timelake/issues/713)).
