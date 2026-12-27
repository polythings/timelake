---
number: 11
title: Appends of one process that wait for each other go into one commit
status: accepted
decided: 2026-12-26
confidence: high
raw-data: some
specs: [2]
issues: [563, 621]
---

# 11. Appends of one process that wait for each other go into one commit

**Accepted** · decided 2026-12-26 · confidence: high · raw data: partly · specs: [2](../0002-commits.md)

## Question

A table takes about 9 commits a second on S3. With the queue ([decision 9](0009-commit-queue.md)), the appends of one process no longer
race, but each still waits for a commit of its own. Can those that wait be committed together?

## Options

- **One commit for all that wait** (`timelake_commit_queue=on`): the append whose turn it is takes those behind it along, up to a limit.
  Each gets its own answer.
- **One commit for each append,** one after the other (`one-by-one`), as decision 9 has it.
- **Racing** (`off`).
- **Merging rows into larger files on the way.** Not measured: each append's data files are uploaded before it waits.
- **Giving appends their places back when a slow commit has lost its turn and then fails.** Not built, and not measured: an append that
  overtook them is in the table by then, as it is when the slow commit succeeds.

## Measurements

**Setup:** the Python package from the branch of [#582](https://github.com/polythings/timelake/pull/582) at e472fb7c, 2026-12-26, S3 from
one c8gd.2xlarge in the same region that did nothing else, a table with 1,000 data files, 100 rows an append. 960 appends for each number,
in 2 rounds, in turns. `off` → `one-by-one` → `on`, times in ms.

| Processes × threads | Appends | p50 | p99 | Appends a second | Requests per append |
|---|---|---:|---:|---:|---:|
| 1 × 8 | without a pause | 80 → 660 → 189 | 11,026 → 2,273 → 628 | 9.4 → 9.5 → 28.5 | 35 → 15 → 5 |
| 1 × 8 | one a second | 362 → 241 → 158 | 4,012 → 1,103 → 1,005 | 6.4 → 7.8 → 7.9 | 35 → 14 → 11 |
| 1 × 32 | without a pause | 102 → 2,635 → 321 | 29,395 → 6,076 → 488 | 9.2 → 9.7 → 90.5 | 95 → 15 → 2 |
| 2 × 4 | without a pause | 81 → 286 → 160 | 15,218 → 9,560 → 5,231 | 9.0 → 9.5 → 14.5 | 37 → 23 → 14 |

No append failed, and every row was there once. One writer alone: medians of 77.4, 78.1, and 77.9 ms over 4,200 appends for each setting.

**Raw results:** `runs/shared-commits/` in [`bench/results/experiments/2026-12-26/`](../../bench/results/experiments/2026-12-26/writers.md),
where the table has two more columns and one more case. The programs that made the appends aren't in the repository.

**To repeat it:** threads that append through one `Lake` object, with each value of `timelake_commit_queue`, and a count of the rows
afterwards. `timebench writers` starts a process for each writer instead.

## Decision

Appends that wait for each other in one process go into one commit by default. With 8 threads that append without a pause, the table takes
28 appends a second instead of 9, for a third of the requests. The cost: a snapshot can have the rows of several appends, so a rollback
takes out all of them, and `rows_of_append` can't tell them apart. (Since #714 the file with the batch ids says which
data files are of which batch, so `rows_of_batch` can.) `one-by-one` keeps one snapshot for each append.

## How sure we are

High for the speed: the difference is far above the noise in every case with several threads.

## What the measurements can't show

- Later commits of the branch, which changed what happens when a commit stands still. The normal path is the same, and wasn't measured
  again.
- Several processes: each joins only its own appends ([decision 10](0010-no-turns-between-processes.md)).
- The TypeScript client's writer, which has no queue.

## What would change our mind

- Users who need a snapshot for each append more often than they need the speed.
- An order that has to hold when a commit is slow: today, whoever needs an order waits for one append before making the next
  ([#621](https://github.com/polythings/timelake/issues/621)).
