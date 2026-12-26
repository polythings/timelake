---
number: 47
title: A scan reads 32 footers at a time, and has a share of the block cache
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [22]
issues: [636, 671]
---

# 47. A scan reads 32 footers at a time, and has a share of the block cache

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [22](../0022-block-cache.md)

## Question

An export of one small customer from a table with many files took longer than DuckDB's on the same files, and some runs took much longer
than others ([#671](https://github.com/polythings/timelake/issues/671)). The scan also fetched blocks twice and used more memory with the
block cache than without it ([#636](https://github.com/polythings/timelake/issues/636)). What should a scan of many files do differently?

## Options

- **A limit on the footers that the queries of a lake read at the same time** (`timelake_footer_reads`), of 16 to 96. Before, a query read
  the footers of all its files at once.
- **A share of the block cache for each scan** (`timelake_cache_scan_bytes`, half of the budget). Past it, the scan reads what the cache has,
  and fetches the rest from the store without keeping it.
- **More files at once than the query has partitions:** the scan reads 64, 128, or 256 files, and hands them on as 32 partitions.
- **Smaller requests past the cache:** ranges are put into one request if they are at most 16 KiB, 64 KiB, or 256 KiB apart, instead of
  1 MiB.

## Measurements

**Setup:** 26 December 2026, S3 from a c8gd.2xlarge (8 cores) in the same region, `d5f36be69` with the change. The table has 105.12 million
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

**Raw results:** [the limit](../../bench/results/experiments/2026-12-26/runs/footers/limit.txt),
[the files at once](../../bench/results/experiments/2026-12-26/runs/footers/limit-and-files.txt), and
[the distance](../../bench/results/experiments/2026-12-26/runs/footers/distance.txt).

**To repeat it:** `timelake -o timelake_footer_reads=32 -o timelake_cache_scan_bytes=134217728 sql "COPY … TO …" --stats`, with other numbers.
Reading more files at once and the distance were experiments in the code, which isn't in the repository.

## Decision

The queries of a lake read at most 32 footers at the same time, and each scan has half of the block cache's budget. Together that takes the
export from 0.86 to 0.64 s, its slowest run from 5.2 to 0.7 s, its memory from 467 to 245 MiB, and its requests from 846 to 596. 32 has the same
median as 48 to 96 and the smallest spread. More files at once than partitions gains nothing once the footers are limited, so that
isn't built. Ranges are still merged up to 1 MiB apart: the time is the same, and in the same region requests cost money and bytes don't.

## How sure we are

Medium. The effect is far above the noise and shows in several jobs, but it is one query on one table and one kind of machine. Why so many
footers at once are slow isn't proven. Each needs a connection of its own (about 450 in all), and far more TCP segments had to be sent again.

## What the measurements can't show

- A client far from the store, for which more requests at once count for more.
- Machines with 1 or 2 processors, several large queries at the same time in one process, and scans of large files. These runs are open.
- DuckDB's time in the same job. #671 has its times from another one.

## What would change our mind

- A store or a network on which a table with many files is faster with more footers at once.
- One of the open runs that is slower with 32 than with another number.
