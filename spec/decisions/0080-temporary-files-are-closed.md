---
number: 80
title: Temporary files of queries are closed between writing and reading
status: accepted
decided: 2027-01-01
confidence: high
raw-data: all
specs: [21, 27]
issues: [785]
---

# 80. Temporary files of queries are closed between writing and reading

**Accepted** · decided 2027-01-01 · confidence: high · raw data: in the repository · specs: [21](../0021-reader.md), [27](../0027-rollups.md)

## Question

A query or a refresh under a memory limit writes what doesn't fit to temporary files. With many groups it writes hundreds or
thousands, and DataFusion keeps each open until it is deleted. Where a process may have 1,024 open files, as in a serverless
function, it fails. How should it get by with few?

## Options

- **Files of our own, and a limit on how many are merged at once:** DataFusion takes a factory for its temporary files. Ours
  are closed after they are written, and opened again to be read. A merge still reads many at once, so the setting
  `max-open-spill-files` limits these for all partitions of a query together. With more files, a merge takes several rounds.
- **Only the limit on merges,** with DataFusion's files.
- **Only files of our own,** with any number merged at once (`max-open-spill-files` = 0).
- **Fewer partitions,** which write fewer and larger files.
- **Fewer buckets in each query of a refresh.** Not measured: one bucket of many series already has too many files, and queries
  that aren't refreshes stay as they are.

## Measurements

**Setup:** 1 January 2027, 32 Graviton cores, local NVMe disk, made-up data, each command in a process that may have 1,024 open
files. Before is commit 7cfe73961. Medians of 3 runs in turns. Each cell has seconds / the most open files.

| | Memory limit | Before | Only the limit on merges | Both |
|---|--:|--:|--:|--:|
| 150 million groups | 20 MB | 27.7 / 478 | 27.3 / 478 | 26.8 / 48 |
| | 100 MB | fails: open files | fails: open files | 5.8 / 202 |
| | 1 GB | fails: open files | fails: open files | 2.2 / 297 |
| Sort of 200 million rows | 20 MB | 20.9 / 302 | 21.0 / 302 | 21.0 / 86 |
| | 100 MB | fails: memory | 9.8 / 918 | 9.7 / 269 |
| | 1 GB | 9.7 / 841 | 9.9 / 745 | 9.7 / 297 |
| Refresh, 8 million series | 64 MB | 25.4 / 100 | 25.0 / 100 | 25.0 / 42 |
| | 256 MB | 14.2 / 147 | 14.1 / 147 | 14.3 / 78 |
| | 1 GB | 10.2 / 338 | 10.0 / 329 | 10.1 / 166 |
| Refresh, 32 million series (one run) | 1 GB | fails: open files | not measured | 61.2 / 275 |
| | 2 GB | fails: open files | not measured | 59.6 / 270 |

Nearly all of the open files were temporary ones, and about 10 were others. The peak of memory was up to 25 MB higher with 20 MB, and
up to 7% in the refreshes. Where a query failed before, there is nothing to compare it with.

**How many are merged at once,** files of our own, a limit of 100 MB, seconds / the most open files:

| `max-open-spill-files` | 16 | 64 | 256 | 1,024 | any number |
|---|--:|--:|--:|--:|--:|
| 150 million groups | 7.7 / 33 | 6.2 / 74 | 5.8 / 202 | 5.9 / 202 | 5.5 / 204 |
| Sort of 200 million rows | 10.9 / 29 | 9.8 / 74 | 9.7 / 269 | fails: memory | fails: memory |

The sort fails with more, since each file of a merge needs a buffer.

**Fewer partitions,** before, a limit of 100 MB, 2 runs, seconds / the most open files:

| Partitions | 1 | 2 | 4 | 5, as now |
|---|--:|--:|--:|--:|
| 150 million groups | 25.5 / 219 | 14.3 / 934 | fails: open files | fails: open files |
| Sort of 200 million rows | 19.6 / 81 | 12.2 / 505 | fails: memory | fails: memory |

**Raw results, the script, and how to repeat it:**
[`bench/results/experiments/2027-01-01/open-files/`](../../bench/results/experiments/2027-01-01/open-files/README.md).

## Decision

Temporary files are our own and are open only while they are written or read, and a query merges 256 of them at once at most.
Neither is enough alone: with DataFusion's files all stay open, and without the limit a merge opens as many as it likes, or runs
out of memory. Nothing measured got slower beyond noise. One partition took two to four times as long, and two still opened up to
934 files.

256 leaves room for the connections of a process that may have 1,024. If a process still has none left, the error says what to
change.

## How sure we are

High. All runs of a case agree on whether it fails, and the times of three runs in the
first table are within 7% of each other. Two tests with a low
limit for their own process, a query and a refresh, fail with DataFusion's files and pass with ours.

## What the measurements can't show

- Slow disks, and the small ones of serverless functions. Merging in several rounds writes the rows again.
- Several queries at once: each has its own 256, and so has each sort or aggregation within a query.
- Serverless functions themselves. Only their limit on open files was set here.

## What would change our mind

- A DataFusion that closes its temporary files itself: then ours can go.
- Processes that still run out of open files, with many queries at once: then the limit should be for all of them together.
