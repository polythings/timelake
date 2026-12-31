---
number: 67
title: A long refresh is saved in steps, and its memory is limited by query
status: accepted
decided: 2026-12-30
confidence: medium
raw-data: all
specs: [27]
issues: [679]
---

# 67. A long refresh is saved in steps, and its memory is limited by query

**Accepted** · decided 2026-12-30 · confidence: medium · raw data: in the repository · specs: [27](../0027-rollups.md)

## Question

A refresh that covers days of many series took one commit at the end, and as much memory as its buckets. A process with
less memory, or with less time, began again each time and never caught up. How is progress saved, how is the memory
limited, and how can a caller end a refresh early?

## Options

- **Steps, each a commit with a note of how far the refresh is,** that read about 50 million rows of the raw table. The
  buckets of a step come from one query after the other, and each of these is as short as the memory limit asks for.
- **Steps as short as the memory limit asks for,** with one query each. This was built first.
- **One commit, with queries that write to the disk what doesn't fit.** Nothing is saved.
- **Files that are written but not committed,** and a list of them elsewhere. Queries couldn't use them, and something
  would have to delete them. Not measured.

And within the first one:

- **From the newest bucket to the oldest,** or the other way.
- **Merging the rollup's files after each step,** or once after the last.
- **A caller's limit** by values that are read, by time, or both. The limit of the maintenance after an append is the
  same one.

## Measurements

**Setup:** 2026-12-30, S3 in the same region, made-up pumps with a reading a minute, 2% of them 6 hours late. A rollup of
1 minute is up to date, and then three days come that no refresh has seen. Each refresh is a process of its own. "Before"
is the same code without steps. The 8 cores are a c8gd.2xlarge with nothing else running. The machine with 32 cores had
other jobs at the same time, so its times vary.

| | Before | With steps |
|---|---:|---:|
| **108 million rows, 8 cores, limit of 2 GB** | | |
| Time, s | 70.1, 68.6 | 58.6, 56.3, 56.1 |
| Peak of the process, MB | 10,357 to 10,442 | 1,797 to 1,838 |
| Commits, and files left | 2, and 37 | 4, and 23 |
| After a kill at 35 s: rows computed again, and time | 108 million, 70.0 s | 58 million, 25.7 s |
| **259 million rows, 32 cores, limit of 4 GB** | | |
| Time, s | 175.1 | 133.9, 157.9 |
| Peak of the process, MB | 24,239 | 3,134, 3,755 |
| Commits, and files left | 2, and 183 | 7, and 104 to 139 |
| After a kill at 80 s: rows computed again, and time | not measured | 59 million, 30.9 s |

Without a limit, the 108 million rows took 52.3 and 53.1 s, and 2,561 to 2,573 MB. In earlier runs of "before", the 259
million rows took 137, 150, and 155 s, so that the difference in time on this machine is no gain to count on.

**What fits into one step,** 43 million rows with 7.6 million (2% late) or 14.3 million (20% late) buckets to compute, on 8
cores, two runs each:

| | Before | With steps | With steps, 512 MB |
|---|---:|---:|---:|
| 2% late: time, s | 7.56, 7.44 | 7.03, 7.00 | 8.44 |
| 2% late: peak, MB | 2,500, 2,492 | 1,168, 1,151 | 991 |
| 20% late: time, s | 23.13, 22.76 | 18.68, 18.20 | 20.31 |
| 20% late: peak, MB | 5,114, 4,731 | 1,339, 1,381 | 1,171 |

Requests, bytes, commits, and files are the same in each row. A refresh after one reading of each of 25,000 series took
0.26 and 0.30 s before, and 0.29 s twice with steps, with 8 or 9 PUT and 3 or 4 GET requests either way.

**All answers were right:** each of the 14 million buckets has the count and values of the raw rows, before, after, and in
steps of 3 million rows with 256 MB. Sums differ by 4e-16 of their value at most, from the order of adding.

**Steps as short as the memory limit asks for** made 125 commits for one day of 60,000 series at 4 GB, and 312 at 2 GB, in
81.5 and 150.8 s. With the limit on each query, that day is 4 commits, and takes 67 to 69 s at 4, 2, or 1 GB.

**Merging after each step** read 4.3 GB for the 259 million rows instead of 2.1 to 2.6 GB, and took 168 and 195 s.

**The newest hour while a refresh is halfway,** with 30 rows a bucket: 0.11 to 0.13 s with the newest first, 0.13 to 0.15 s
with the oldest first, 0.13 to 0.14 s with nothing done, and 0.13 to 0.16 s with all done. That is no difference.

**Snapshots and files left behind:** a maintenance with no retention took the rollup from 36 to 1 snapshots and from 23 to 4
files on 8 cores, and from 25 to 1 and 139 to 14 on 32 cores. The snapshots are those of all runs before.

**Raw results and scripts:** [`bench/results/experiments/2026-12-30/refresh-in-steps/`](../../bench/results/experiments/2026-12-30/refresh-in-steps/README.md).

## Decision

A refresh takes steps of about 50 million rows of the raw table and commits each, so most refreshes are one commit as
before, and one that was stopped goes on after its last step. The memory limit applies to each query of a step, so little
memory makes more queries and not more commits. The newest buckets come first: it costs nothing, and queries of the
newest times then read far fewer rows, although that saved no time here. The rollup's own files are merged once, at the
end. A caller can end a refresh by time or by values, and learns whether more is left.

**What can stop it for good:** a single bucket of all series that needs more memory than the limit. The refresh then fails
with an error that names both settings. In a test, a bucket of 40,000 series passes with 4 MB and fails with 64 KB.

**The note** belongs to one raw snapshot and one snapshot of the rollup. A program that doesn't know it, such as 0.7.0,
leaves it out of its commit, and then nothing counts as done. Tested with 0.7.0: it reads a rollup with a note, it
refreshes one, and this version goes on after that, all with the right answers. One case remains: if the raw table is
rolled back to a version between the one that the rollup reflects and the one that some buckets are from, 0.7.0 can use
buckets with rows that were rolled back, until this version refreshes the rollup.

## How sure we are

Medium. The memory and what a kill costs are far apart and repeat. Progress is tested by killing a refresh at each of its
requests, and with random histories of late rows, deletes, rollbacks, and refreshes. More than 2,000 of them missed a
fault that a review found: a rollback during the first refresh of a rollup left out late readings of dropped days. All of
them began with rollups that had been refreshed. A third now begin with new ones. The times rest on two or three
runs each.

## What the measurements can't show

- What the limit leaves out: caches of 256 MB each for blocks and metadata, and buffers that grow with the cores. With 2
  GB, one day of 60,000 series took 2.8 GB on 32 cores. No machine with less than 16 GB was tried.
- Tables with several rollups that each have days to catch up, and rows of many or wide columns.
- Two earlier runs took twice as long as the others for no reason that we found (120 s before, 157 s with steps).
- Whether the order matters where reading the raw rows is slow, such as with far more rows in a bucket.

## What would change our mind

- A process that is ended before it has read 50 million rows, each time: the step should then go by time by default.
- A table whose refresh fails at the smallest query with a limit that its machine can't raise.
- Queries that get slower from the snapshots or files that a catch-up leaves until the next maintenance.
