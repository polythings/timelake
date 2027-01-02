---
number: 82
title: A temporary file is open only for one block, and a process reads 64 at once
status: accepted
decided: 2027-01-02
confidence: high
raw-data: all
specs: [21, 27]
issues: [792]
---

# 82. A temporary file is open only for one block, and a process reads 64 at once

**Accepted** · decided 2027-01-02 · confidence: high · raw data: in the repository · specs: [21](../0021-reader.md), [27](../0027-rollups.md)

## Question

[Decision 80](0080-temporary-files-are-closed.md) closes the temporary files of queries after they are written, and limits how many
one merge reads. A query over many data files whose rows overlap still ran out of open files where a process may have 1,024. Its
scan splits the rows of each data file by series, and has a temporary file for each pair of data file and partition, which a writer
and a reader keep open for as long as the scan runs. There is no merge for the limit to apply to. What keeps the open files of a
process low, whatever its queries do?

## Options

- **Open for one block:** a file is open only while about 128 KB of it are written or read. At most 64 reads run at once in the
  process. A thread writes one block at a time, so writes need no limit.
- **Keep some open:** the same, and the 64 or 256 files that were used last stay open.
- **Smaller or larger blocks:** 8 KB, 32 KB, or 1 MB.
- **Close a file when its writer is done, as before, and limit how many are open:** a writer that waits for a place can hold one
  that the reader needs which it waits for, so a query could stop forever. Not measured.
- **Fewer inputs of the scan:** sort the overlapping data files together first. Not measured: it changes the plans of all such
  scans, and other plans could still open many files.

## Measurements

**Setup:** 1 and 2 January 2027, before is commit f37ffc3df, made-up data: 200 data files that each have one reading of every series, all on
the same day. Each command may use 6 processors and have 1,024 open files.

**With the lake in S3,** 1 million series, a memory limit of 5 GB, one run each. The refresh computes three rollups (1 hour, 12 hours, and
1 day) in one call:

| | Temporary disk | Before | Open for one block |
|---|--:|---|---|
| Query by series and day | 20 GB | fails: open files (at least 725) | 22.2 s, 114 open, 5.1 GB on disk |
| Refresh | 20 GB | fails: open files (at least 1,018: 927 temporary, 68 connections) | 133.9 s, 105 open (22 temporary, 74 connections), 5.1 GB on disk |
| Refresh | 512 MB | fails: open files | saves 1 of 3 rollups, then says that the disk is full, 128 open |
| The next refresh | 3 GB | | saves the second, and says the same of the third |
| The one after that | 20 GB | | 26.9 s, finishes the third, 86 open |

The three rollups have the sums of the raw table in the end. No temporary file was left behind. Before, a command that failed left
some, since the command line program ended before its tasks had.

**On a local disk,** 200,000 series, medians of 7 rounds in turns on a machine with 8 Graviton cores where nothing else ran. Seconds / peak memory in MB / the most open files:

| | Before | Open for one block | The last 64 kept open |
|---|--:|--:|--:|
| Overlapping files, limit of 1 GB | fails: open files | 1.8 / 1,387 / 95 | 1.8 / 1,364 / 119 |
| Overlapping files, limit of 5 GB | 1.3 / 1,263 / 106 | 1.3 / 1,298 / 81 | 1.3 / 1,283 / 80 |
| Sort of 100 million rows, limit of 200 MB | 4.8 / 229 / 203 | 4.7 / 212 / 62 | 4.7 / 209 / 122 |
| 75 million groups, limit of 200 MB | 3.0 / 268 / 267 | 3.0 / 265 / 61 | 2.9 / 255 / 127 |

**Refreshes of files that don't overlap,** the case of decision 80 with 4 million series, 3 rounds on the same machine, in the same
units:

| Memory limit | Before | Open for one block |
|---|--:|--:|
| 64 MB | 11.7 / 1,158 / 34 | 11.7 / 1,181 / 28 |
| 256 MB | 7.4 / 1,497 / 42 | 7.5 / 1,508 / 19 |
| 1 GB | 6.0 / 1,527 / 33 | 6.0 / 1,547 / 16 |

**Sizes of a block,** 4 rounds while other jobs ran, so only large differences count. The fastest run in seconds / the most memory in MB:

| | 8 KB | 32 KB | 128 KB | 1 MB |
|---|--:|--:|--:|--:|
| Overlapping files, limit of 1 GB | 2.8 / 1,831 | 2.7 / 1,879 | 2.1 / 2,044 | 2.1 / 2,016 |
| 75 million groups, limit of 200 MB | 7.2 / 247 | 5.9 / 306 | 4.4 / 407 | 4.1 / 798 |
| Sort of 100 million rows, limit of 200 MB | 5.0 / 204 | 6.5 / 237 | 5.0 / 272 | 5.7 / 512 |

With 1 MB, the blocks themselves take memory that the limit doesn't know of.

**Raw results, the scripts, and how to repeat it:**
[`bench/results/experiments/2027-01-01/open-files-s3/`](../../bench/results/experiments/2027-01-01/open-files-s3/README.md).

## Decision

A temporary file is open only while one block of it is written or read, and all queries of the process together read 64 blocks at
once at most. That holds for every plan, since no operator of a query can keep a file open. Keeping the last files open wasn't
faster, and needs a list that all threads share.

A reader never has a place while it waits for something else. Each read runs as a task of its own that gives its place back when
the block is there, also if nobody asks for the block. Tests with one place for four queries and for a reader that is dropped or
left alone check this.

`max-open-spill-files`, which wasn't released, is now `max-merged-spill-files`: it only bounds the buffers of a merge.

If the disk for temporary files is full, the query's error says so. A refresh then tries smaller queries, as it does without
memory, and the next one goes on after the steps that were saved.

## How sure we are

High. The query and the refresh that failed in each run pass in each, and a test that fails on the commit before passes. The
times come from one machine.

## What the measurements can't show

- Slow disks. Opening a file again costs little here because the system keeps its blocks in memory.
- Serverless functions themselves. Only their limits on open files, processors, and the temporary disk were set here.
- How much disk a query needs. With many overlapping files it can be much more than the 512 MB of a serverless function: a day of
  200 million overlapping rows took 5 GB. Merging these files first would avoid that, and compaction does.

## What would change our mind

- A DataFusion that limits the open files of its temporary files itself.
- A disk or a system on which opening a file is slow: then keep the last ones open.
