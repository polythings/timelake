# Experiments of 2026-12-26: many TypeScript writers on S3, requests that weren't counted (#585), DuckLake's checkpoints and repeated runs (#644)

Also of this day: [writers from Python](writers.md), [many processes](many-processes.md), [one write a second to an
object](overwrites.md), [a version hint that only goes up](hint.md), [a landing place for new rows and a cache that
machines share](landing.md), [history loaded into a live table](loading-history.md), and [a change by a machine whose
clock is behind](clock-behind.md).

## Writers from TypeScript on one table

`TableWriter` of `@timelake/client`, 0.7.0 against main at [a467aa747](https://github.com/polythings/timelake/commit/a467aa747)
(#568). `timebench writers` ([`../../../README.md`](../../../README.md)) measures the Python package instead, so the two
don't compare. The Python package, several writers in one process, and a stopped process: [writers.md](writers.md).
Distributions, and the groups of values in them: [distributions.md](distributions.md).

**Method:** 1 to 16 writers, each a process of its own (Bun) with a device of its own, append 100 rows at a time to one
table on S3 for 60 s. They begin the next append right after the last one ("none"), or 2 to 6 s after its start ("4 s").
Each append opens the table anew, as a serverless function does. At the start, the table has 1,000 or 10,000 data files,
one for each of as many days. The two versions take turns, and each round begins with the other one: four rounds with
1,000 files, and two with 10,000. A c8gd.2xlarge in the bucket's region that did nothing else, 2026-12-25. The tables have
no deduplication, so a row that was written twice would show. Runs: `runs/writers-ts.jsonl`, one line per case and round,
with the milliseconds and the attempts of each append (no attempts: it gave up).

**The TypeScript client's writer, 0.7.0 → main.** The engine (Python, the command line, `timelake-ingest`) wasn't
measured. Times in ms, of the appends that didn't give up, over all rounds:

| Files | From start to start | Writers | Appends per second | p50 | p95 | p99 | Gave up | Requests per append | $ per 1,000 appends |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1,000 | none | 1 | 1.8 → 3.1 | 363 → 212 | 943 → 704 | 7,422 → 1,768 | 0 → 0 | 34 → 37 | 0.046 → 0.063 |
| 1,000 | none | 4 | 3.3 → 4.2 | 1,053 → 665 | 2,247 → 2,748 | 7,828 → 4,186 | 0 → 0 | 84 → 70 | 0.097 → 0.117 |
| 1,000 | none | 8 | 4.1 → 4.6 | 1,609 → 1,181 | 3,352 → 4,989 | 9,052 → 6,751 | 13 → 0 | 136 → 105 | 0.151 → 0.171 |
| 1,000 | none | 16 | 5.0 → 5.0 | 2,306 → 2,163 | 4,266 → 9,144 | 10,427 → 14,898 | 98 → 0 | 213 → 161 | 0.231 → 0.255 |
| 1,000 | 4 s | 1 | 0.3 → 0.3 | 376 → 216 | 1,012 → 689 | 1,079 → 703 | 0 → 0 | 25 → 21 | 0.045 → 0.054 |
| 1,000 | 4 s | 4 | 1.0 → 1.1 | 392 → 229 | 1,280 → 884 | 1,532 → 1,111 | 0 → 0 | 39 → 27 | 0.057 → 0.061 |
| 1,000 | 4 s | 8 | 2.0 → 2.0 | 563 → 279 | 1,708 → 1,077 | 2,677 → 1,943 | 0 → 0 | 64 → 37 | 0.080 → 0.071 |
| 1,000 | 4 s | 16 | 3.5 → 3.9 | 1,527 → 680 | 3,149 → 2,854 | 8,516 → 4,421 | 2 → 0 | 131 → 70 | 0.144 → 0.119 |
| 10,000 | none | 8 | 2.6 → 3.3 | 2,556 → 1,669 | 4,481 → 7,673 | 12,972 → 11,060 | 1 → 0 | 152 → 103 | 0.168 → 0.172 |
| 10,000 | 4 s | 8 | 2.0 → 1.9 | 1,703 → 388 | 3,395 → 1,815 | 8,872 → 2,726 | 0 → 0 | 91 → 39 | 0.105 → 0.074 |

- **Every row** of every append was there once at the end, with both versions.
- **Appends that gave up:** 114 with 0.7.0 (113 after the last attempt to commit, one because a connection was closed),
  and none with main.
- **Better with main:** the median everywhere, and with a pause of 4 s p95 and p99 as well.
- **Worse with main:** without a pause, p95 is higher with 4, 8, and 16 writers (2.2 → 2.7 s, 3.4 → 5.0, 4.3 → 9.1; with
  10,000 files 4.5 → 7.7), and p99 with 16 (10.4 → 14.9 s). The times of 0.7.0 don't have the appends that gave up in them.
  Issue: #592.
- **Requests:** main sends fewer per append in all cases but one (one writer without a pause). Their price is higher in
  seven of the ten cases, by up to 37% in that one, since more of them are writes and
  listings, which cost more than reads. That isn't intended: #591.

Joins that gave wrong rows (#716, #731), against nested loops and DuckDB: [joins.md](joins.md).

Many clients that append through the REST catalog: [catalog-appends.md](catalog-appends.md). Who finds the
files for a query, the client or the catalog: [catalog-plans.md](catalog-plans.md).

## Requests that weren't counted (#585)

A commit of Timelake returns before its version hint and head are written. After every tenth arrival, and at the end of a
stage, the harness stops counting to look at the table, and it missed the requests that were still to come then: PUTs of
hints and heads, and GETs of heads. HEAD, LIST, and POST were right.

**Method:** `iiot tiny` on RustFS in CI, every request logged, four runs of each version in turns.

| | Before #570 (9a3d9f74) | Main (edbf425f) |
|---|--:|--:|
| Ingest requests sent | 4,799 | 4,799 |
| Counted | 4,777 to 4,783 | 4,763 to 4,767 |
| Not counted | 16 to 22 | 32 to 36 |
| Uploaded, counted | 142.89 to 143.01 MB | 142.24 to 142.46 MB |

- With the fix: 4,799 requests and 143.63 MB (one run). So up to 0.75% of the requests and 1.0% of the bytes were
  missing here. Other workloads weren't measured, and whether other lakes send requests after a commit wasn't checked.
- #570 made the harness's look at the table longer, from about 1 to 2 ms, so more requests fell into it. It sends no
  fewer.
- Runs with Timelake 0.7.0 or older still miss them: those versions have no way to wait for them.

## DuckLake: checkpoints during ingest (#644)

DuckLake can keep small inserts in its catalog and write them to files at a `CHECKPOINT`. Its docs recommend running one
from time to time, without saying how often. How often does the benchmark's tuned form run one?

**Method:** TSBS IoT small on S3, 1,728 commits of about 1,350 rows as fast as they go, the catalog in PostgreSQL 18.7 on
the same machine, inserts of up to 100,000 rows kept in the catalog. `CHECKPOINT` after every 100 or 500 commits, or only
in the maintenance after the ingest. A fresh reader asks the dashboard's query every 5 s meanwhile. One run each, in this
order: none, 500, 100, in one job on a c8gd.2xlarge in the bucket's region that did nothing else. DuckDB 2.0.1. The
commit in the runs (1926dfd5a) is a snapshot of the working tree, not on GitHub: the adapter is the one that #644's pull
request added. To repeat: `BENCH_DUCKLAKE_CHECKPOINT_COMMITS=100 timebench run tsbs-iot --scale small --target aws-s3
--systems reference,ducklake-postgres --runs 2 --live-interval 5`. Runs: `runs/20261226T08*-tsbs-iot-small-aws-s3.jsonl`.

| | none | every 500 | every 100 |
|---|--:|--:|--:|
| Ingest, checkpoints included | 51.5 s | 57.7 s | 64.0 s |
| Commit p50 / p95 / slowest | 32 / 37 / 180 ms | 32 / 39 / 2,099 ms | 32 / 41 / 969 ms |
| Uploaded during ingest | 0 MB | 38 MB | 109 MB |
| Requests during ingest | $0 | $0.00013 | $0.00053 |
| CPU of the machine during ingest | 113 s | 121 s | 134 s |
| Dashboard query during ingest, p50 | 0.264 s | 0.142 s | 0.115 s |
| 17 queries before the maintenance, first run / best repeat | 0.574 / 0.529 s | 0.163 / 0.090 s | 0.125 / 0.035 s |
| Maintenance | 6.1 s | 1.9 s | 1.7 s |
| 17 queries after it, first run / best repeat | 0.134 / 0.016 s | 0.132 / 0.016 s | 0.130 / 0.016 s |

Every answer was right. Times of the 17 queries are geometric means.

**Decided:** the tuned form runs one every 100 commits. Queries before the maintenance are 4.6 times as fast as without,
for a quarter more ingest time, and that is what a reader of fresh data sees.

**How sure:** the difference between none and 100 is far larger than what runs differ by; between 500 and 100 there is one
run each, in a fixed order, so the smaller differences may be chance. **What would change it:** other sizes of commits, a
catalog on another machine, or a checkpoint that runs beside the writer instead of in its turn.

## Timelake beside DuckLake, repeated (#644)

One run doesn't tell a difference of a few percent from chance, so TSBS IoT small on S3 (576 commits, tuned) ran five
times on 2026-12-26 with the same settings, three times beside Iceberg, and once beside Delta Lake, too, on a c8gd.2xlarge in
the bucket's region that did nothing else. The first run has another build of Timelake than the others (their
checksums are in the runs). The systems took their turns in the same order. The table has the lowest and
the highest of the five runs.

| | Timelake | DuckLake, DuckDB file | … files | DuckLake, PostgreSQL | … files |
|---|--:|--:|--:|--:|--:|
| Commit p50, ms | 89 to 92 | 75 to 77 | 39 to 44 | 74 to 77 | 35 to 37 |
| Commit p95, ms | 230 to 274 | 85 to 89 | 57 to 70 | 86 to 93 | 49 to 53 |
| Requests during ingest | 8,926 to 8,933 | 60 | 1,111 | 60 | 1,111 |
| 17 queries before the maintenance, first run, ms | 103 to 108 | 103 to 118 | 105 to 120 | 156 to 189 | 107 to 116 |
| 17 queries after it, first run, ms | 99 to 112 | 110 to 130 | 110 to 127 | 109 to 123 | 119 to 129 |
| The same, DuckDB on Timelake's tables, ms | 178 to 189 | | | | |
| Stored after the maintenance, without files that wait for deletion, MB | 56.0 | 38.6 | 33.3 | 25.2 | 25.2 |
| Files that wait for deletion, MB | 58.6 | 0 | 0 | 0 | 0 |
| Data files of the current versions, MB | 22.7 | 24.7 | 24.7 | 24.7 | 24.7 |

- **Holds in every run:** the times and requests of a commit, the queries of plain DuckDB, and the stored bytes.
- **Holds, but is small:** Timelake's queries after the maintenance are faster than those of DuckLake's best form in each
  run, by 4 to 15%. DuckLake's fastest run (109 ms) is faster than Timelake's slowest (112 ms), so one run each could
  have said the opposite.
- **Doesn't hold:** before the maintenance, Timelake and DuckLake with a DuckDB file are the same.

Runs: `20261226T090341Z` and `20261226T142338Z` in `../../runs`, and `20261226T102442Z`, `20261226T140317Z`, and
`20261226T141051Z` in `runs`, all `…-tsbs-iot-small-aws-s3-lakehouse.jsonl`. The last one was cut off after half an hour,
before DuckLake with PostgreSQL and files, which has four runs. **Don't use the numbers of Delta Lake in `20261226T102442Z`:** the
adapter opened the table anew for each commit, which no writer would do.

Why Timelake stores more than DuckLake on TSBS IoT: [stored-bytes.md](stored-bytes.md).

## At most 64 reads of data open at once (#671, #713)

The setup and the conclusions are in [record 47](../../../../spec/decisions/0047-open-reads.md). All of it read S3 directly. "First byte" is the time
until a request was answered, "segments sent again" and "lost SYNs" are the machine's TCP counters, and lines with "start" are the times of a run
that took longer than 1.4 s. The files are in [`runs/open-reads`](runs/open-reads).

**All times here include the end of the process.** Where they are about 5 s, most of it can be the process waiting for lost look-ups
after its answer, as [measured on 2026-12-30](../2026-12-30/README.md).

- `look-ups.txt`: a sum over large files, with its connections, its name look-ups, and what the network dropped. A raw socket on the network interface
  saw the packets from and to port 53, `ethtool -S` counted the dropped ones, and `nstat` the connections. "Most packets in 1 s" counts questions and
  answers.
- `one-limit-or-two.txt`: an export from 365 small files, one and four at once, with a limit on footers, on open reads, or both, 15 runs.
- `one-limit-one-processor.txt`, `one-limit-two-processors.txt`: the same with fewer processors, 10 runs.
- `large-files.txt`: sums over six files of 189 MB, by the limit and the largest request, 8 runs.
- `share.txt`: a limit of 32 footers, with and without a share of the cache for each scan, 15 runs.

Earlier runs, whose builds had a limit on footers only and a first version of the share.

- `limit.txt`: how many footers at once, 40 runs. "main" has everything in the cache, "share" a share for the scan.
- `one-processor.txt`, `two-processors.txt`: the same export with fewer processors, 12 runs.
- `four-queries.txt`, `four-queries-2-processors.txt`: four such exports at once in one process, 20 and 8 runs. "for all" is one limit for the lake, "for
  each scan" one for each.
- `limit-and-files.txt`: more files at once than partitions, 30 runs. "as it is" has a share and no limit.
- `distance.txt`: ranges up to 16 KiB, 64 KiB, 256 KiB, or 1 MiB apart in one request ("gap"), with 8, 32, and 64 partitions, 7 runs, medians.
- `partitions.txt`: 64 partitions instead of 32, 60 runs. This build didn't log requests, so its "errors 0" says nothing.

## How much of a file's end the first read takes (#636)

The setup and the conclusions are in [record 68](../../../../spec/decisions/0068-first-read-of-a-footer.md).

- [`lengths.txt`](runs/footer-reads/lengths.txt): how long the end of a file is. "f" are random numbers, and "s" random texts of 64 characters.
- [`sizes.txt`](runs/footer-reads/sizes.txt): three queries with three sizes, 15 runs. The last line has the time of each run.
- [`too-short.txt`](runs/footer-reads/too-short.txt): files whose footer is longer than the estimate, 15 runs.

## Refreshes of rollups by the series that changed (#638)

The refresh as it was built, and before that a prototype with several ways to find what changed, against a refresh by
time: [refresh-by-series](refresh-by-series/README.md).
