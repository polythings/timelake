---
number: 47
title: A lake has at most 64 reads of data open at the same time
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [22]
issues: [636, 671, 713]
superseded-by: 77
---

# 47. A lake has at most 64 reads of data open at the same time

**Superseded by [77](0077-open-reads-again.md), was accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [22](../0022-block-cache.md)

## Question

On S3, some scans took about 5 s for work that others did in less than one: an export of one small customer from many files
([#671](https://github.com/polythings/timelake/issues/671)), and a sum over a few large files, which was slow each time with the block cache and
never without it ([#713](https://github.com/polythings/timelake/issues/713)). Why, and what should a scan do differently?

## Options

- **A limit on the reads of data that a lake has open** (`timelake_open_reads`), footers included, each until its last byte has arrived.
- **A limit on the footers that queries read at the same time,** alone or beside the other. Before, a query read the footers of all its files at once.
- **Requests larger than 1 MiB** for blocks that the cache lacks, so that there are fewer of them.
- **A share of the block cache for each scan,** half or three quarters of the budget. Past it, the scan reads what the cache has, and fetches the
  rest from the store without keeping it ([#636](https://github.com/polythings/timelake/issues/636)).
- **More files at once than partitions.**
- **Merging ranges only if they are closer** than 1 MiB.

## Measurements

**Setup:** 26 December 2026, S3 directly, without a proxy, from a c8gd.2xlarge (8 cores, 16 GB) in the same region, on experimental builds of main at
`d5f36be69` and `9dc3d632b`. Each run is a new process, and the cases of a table took turns. "As on main" is the changed build with no limits.

- **Many small files:** 105.12 million rows of 2,000 devices, one file of about 1.1 MB for each of 365 days. `COPY (SELECT * … WHERE customer = …)
  TO` a Parquet file, 420,480 rows.
- **Few large files:** 51.84 million rows, six files of 189 MB, `sum` of one or three of the columns.

**The cause,** 10 runs each of the sum of three columns:

| | Time, s | Connections | Name look-ups | Slowest answer | Packets dropped |
|---|---:|---:|---:|---:|---|
| Block cache, as on main | 5.20 to 5.30 | 532 to 702 | 1,300 to 1,350 | 5.0 s | in each run |
| Block cache, 64 open reads | 0.76 to 1.03 | 68 to 130 | 130 to 242 | under 5 ms | none |
| No block cache | 0.82 to 0.95 | 35 to 42 | 64 to 66 | under 5 ms | none |

Each new connection asks for the store's name twice, for its IPv4 and its IPv6 address. AWS takes 1,024 packets a second from a network interface to its
resolver, and drops more. The slow runs sent about 1,300 within a second. "Dropped" is the network driver's counter
`linklocal_allowance_exceeded`. A question without an answer is asked again after 5 s.

**One limit or two:** the export, 15 runs, p50 / slowest in s.

| | One export | Four equal ones at once | Four different ones at once |
|---|---:|---:|---:|
| As on main | 0.86 / 5.21 | 0.90 / 5.24 | 0.97 / 5.23 |
| 32 footers | 0.60 / 0.67 | 0.66 / 0.71 | 0.70 / 0.77 |
| 32 open reads | 0.88 / 0.93 | 0.94 / 0.98 | 0.95 / 1.02 |
| **64 open reads** | 0.60 / 0.66 | 0.67 / 0.72 | 0.71 / 0.80 |
| 128 open reads | 0.80 / 5.21 | 0.87 / 5.22 | 0.89 / 5.21 |
| 32 footers and 64 open reads | 0.61 / 0.63 | 0.65 / 0.74 | 0.72 / 0.83 |

**With fewer processors,** 10 runs, p50 / slowest in s:

| | One export, 1 processor | 2 processors | Four equal ones at once, 1 processor | 2 processors |
|---|---:|---:|---:|---:|
| As on main | 1.30 / 1.33 | 0.92 / 1.11 | 2.15 / 2.21 | 1.31 / 1.51 |
| 32 footers | 0.97 / 1.15 | 0.68 / 0.76 | 1.82 / 1.89 | 1.13 / 1.15 |
| 32 open reads | 1.04 / 1.07 | 0.89 / 0.91 | 1.86 / 1.91 | 1.23 / 1.24 |
| **64 open reads** | 0.99 / 1.03 | 0.69 / 0.72 | 1.82 / 1.84 | 1.10 / 1.15 |
| 128 open reads | 1.12 / 1.15 | 0.74 / 0.89 | 1.95 / 1.98 | 1.18 / 1.23 |

**Large files,** 8 runs, p50 in s / requests / peak memory in MiB:

| Open reads, largest request | Sum of 1 column | Sum of 3 columns |
|---|---:|---:|
| No limit, 1 MiB (as on main) | 0.59 / 421 / 497 | 5.24 / 1,116 / 958 |
| 32, 1 MiB | 0.49 / 421 / 453 | 1.12 / 1,101 / 570 |
| **64, 1 MiB** | 0.42 / 421 / 478 | 0.81 / 1,099 / 601 |
| 128, 1 MiB | 0.56 / 421 / 488 | 0.98 / 1,109 / 773 |
| 256, 1 MiB | 0.62 / 421 / 509 | 1.10 / 1,115 / 927 |
| No limit, 4 MiB | 0.41 / 121 / 481 | 0.87 / 302 / 840 |
| 64, 4 MiB | 0.38 / 121 / 482 | 0.80 / 302 / 801 |
| No block cache, no limit | 0.33 / 56 / 227 | 0.92 / 56 / 507 |

**The share of the cache,** corrected so that it counts only the blocks that a scan itself brings in, 15 runs, p50 in s / requests:

| | As on main | 32 footers | 32 footers, half the cache | 32 footers, three quarters |
|---|---:|---:|---:|---:|
| Four equal exports at once | 0.91 / 844 | 0.67 / 816 | 1.05 / 1,239 | 0.98 / 1,109 |
| Four different ones at once | 1.01 / 845 | 0.73 / 816 | 1.07 / 1,231 | 0.98 / 1,091 |
| Three customers one after another | 1.68 / 1,576 | 1.38 / 1,547 | 1.26 / 1,195 | 1.19 / 1,164 |
| The same, half of the time range | 0.61 / 332 | 0.37 / 332 | 0.61 / 469 | 0.51 / 401 |

Queries at the same time read the same blocks, and with a share each fetches some of them for itself. An earlier version, which also counted blocks that
were cached already, was slower still (1.15 s for four equal exports, and 1.67 with 2 processors, against 0.93 and 1.41 as on main).

**More files at once, 30 runs,** with the share and 64 footers: 0.64, 0.64, 0.62, and 0.66 s with 32, 64, 128, and 256 files.

**Distance for merging, 7 runs,** all reads past the cache, no limit:

| Merged up to | 1 MiB | 256 KiB | 64 KiB | 16 KiB |
|---|---:|---:|---:|---:|
| p50, s | 0.94 | 0.95 | 0.98 | 0.94 |
| GETs | 595 | 1,325 | 2,055 | 2,420 |
| MB received | 502 | 302 | 147 | 134 |

**Raw results,** all in [`runs/open-reads`](../../bench/results/experiments/2026-12-26/runs/open-reads): the README of
[the day](../../bench/results/experiments/2026-12-26/README.md) says what each file has.

**To repeat it:** `timelake -o timelake_open_reads=0 sql "…" --stats`, with other numbers, and `timelake_cache_request_bytes` for the largest request. On
AWS, `ethtool -S <interface>` shows the packets dropped. The limit on footers, the share, more files at once, and the distance were experiments in
the code, which isn't in the repository.

## Decision

**A lake has at most 64 reads of data open at the same time.** 64 was the best number for both kinds of table, and with 1, 2, and 8 processors. 128 had runs of 5 s again, and with 32 the
export was as slow as on main at the median. Reads of table metadata and writes don't wait, so a commit doesn't wait behind a scan.

Rejected:

- **A limit on footers:** one limit on all reads does as well for footers, and helps large files too.
- **A share of the cache for each scan:** it only helps one large scan alone, and slows down queries that run at the same time.
- **More files at once than partitions:** no gain.
- **Merging only closer ranges:** the time is the same. In one region, requests cost money and bytes don't, so fewer requests win.

Put off: **larger requests** take a quarter of the requests at about the same time. [Record 24](0024-block-cache-one-mebibyte.md) chose 1 MiB, since it
was faster with a slower connection for each response. That needs both kinds of measurement together (#713).

## How sure we are

High about the cause: the counter went up in each of the 10 slow runs, and in none of the 20 fast ones. Medium about the number: it comes from two tables on
one kind of machine.

## What the measurements can't show

- A machine with a much faster network, where a large scan may want more than 64.
- A client far from the store, for which more requests at once count for more.
- Several processes on one machine. Each has a limit of its own, but they share the network interface's allowance.
- Clients that read through a proxy, as in `timebench`, look up no name of the store. Their times can't be compared with these.

## What would change our mind

- A client that keeps the store's addresses for some seconds, or a DNS cache on the machine. Then connections cost less, and a higher limit may win.
- Runs on a faster network, or with another store, in which more reads at once are faster.
