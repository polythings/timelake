---
number: 62
title: The file with a commit's batch ids says which data files are whose
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: none
specs: [2, 36]
issues: [714]
---

# 62. The file with a commit's batch ids says which data files are whose

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: none · specs: [2](../0002-commits.md), [36](../0036-ingest-and-rules.md)

## Question

Appends of one process that wait for each other share a commit ([decision 11](0011-one-commit-for-waiting-appends.md)). After that, nobody
could tell which rows came with which batch. Rules need that when a batch is sent again after a crash: without it, they left out rows that
have no time of their own, and events were missing.

## Options

- **The places are in the file with the commit's batch ids:** for each batch, where its data files are among those that the commit added.
  The file is then also written for a single id, which stays in the summary, too.
- **The sizes of the appends are in the snapshot's summary,** equal ones in a row written once (`1/1x1000`). No request more to read them.
- **A pipeline with rules asks for a commit of its own** for each append.
- **Leave it, and say so in the docs.**

## Measurements

**Setup:** debug build of the pull request for #714, a c8gd build machine that other jobs also used, a table on local disk. For the
summary: 100 commits with the property, then 60 more that were timed, one run. For the events: six pipelines in one `Lake`, and the process
ends after a commit and before the rules have stored their state.

What the property in the summary costs:

| Value | Commit, p50 | Commit, p90 | `metadata.json` with 160 snapshots |
|---|---:|---:|---:|
| none | 10.4 ms | 19.7 ms | 127 KB |
| 1,000 equal appends | 11.1 ms | 20.1 ms | 131 KB |
| 10 that alternate | 10.4 ms | 20.7 ms | 136 KB |
| 100 that alternate | 11.0 ms | 22.2 ms | 194 KB |
| 1,000 that alternate | 10.8 ms | 20.4 ms | 770 KB |

Events of rows without a time of their own. All 20 cases had a shared commit:

| Rule | No crash | Crash, a commit for each batch | Crash, shared commits, before | Crash, shared commits, now |
|---|---:|---:|---:|---:|
| `range` | 12 | 12 | 12 | 12 |
| `range` with `count: 2` | 12 | 12 | 2 | 12 |
| `too_often` with `count: 2` | 6 | 6 | 1 | 6 |

What the released 0.7.0 finds, in 40 tables that this version wrote with 8 threads (the Python package, debug build):

| The id's commit has | Ids | Found by 0.7.0 |
|---|---:|---:|
| this id alone | 66 | 66 |
| several ids | 174 | 0 |

That is so with and without this change. The commits with several ids came with decision 11.

A commit for each append was measured for decision 11: 9 appends a second instead of 28.

**Raw results:** None in the repository.

**To repeat it:** `cargo test -p timelake-ingest --lib shared_come_again -- --nocapture` for the events. For the summary, one would have to
write the property again, and time commits.

## Decision

The places go into the file with the batch ids. The metadata file, which every commit writes anew and every open reads, doesn't grow, and
all that is known of a commit's batches is in one place. Reading the rows of one batch takes one small request more, only if its commit was
shared, and only when somebody asks for them. A single id is in the summary as well, since Timelake 0.7.0 and older look only there.

## How sure we are

Medium. The tests cover the order of the files, merged files, and other processes. The cost of the summary was measured once, and only the
sizes differ clearly: the times are within the noise.

## What the measurements can't show

- Times on S3, where a larger metadata file is uploaded with each commit.

## What would change our mind

- Programs that read the rows of single batches often, so that the additional request counts.
- A place in Iceberg's metadata for such data that isn't read with every open.
