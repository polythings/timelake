---
number: 9
title: Commits of one process wait in a queue instead of racing
status: accepted
decided: 2026-12-25
confidence: high
raw-data: some
specs: [2]
issues: [563]
---

# 9. Commits of one process wait in a queue instead of racing

**Accepted** · decided 2026-12-25 · confidence: high · raw data: partly · specs: [2](../0002-commits.md)

## Question

Only one writer can commit the next version of a table. When several threads or tasks of one process append to it, all but one lose
each time, load the table again, and try again. Can the process settle that by itself?

## Options

- **A queue for each table in a process,** first come, first served. A commit starts from the newest version that the process has
  seen.
- **Racing,** as before: whoever loses waits 5 to 50 ms for each attempt so far.
- **One commit for all that wait** ([#563](https://github.com/polythings/timelake/issues/563)). Not part of this decision. It needs the
  queue first.
- **A writer that lost goes on from the winner's metadata file,** without looking for the newest version. Tried in a simulation: nothing
  got better, and with 8 processes that each append once a second, a commit took 58 requests instead of 47. Why isn't known.

## Measurements

**Setup:** 2026-12-25, S3 from one EC2 machine in the same region, a table of 1,000 files, maintenance in the appends, both sides in
turns. 960 appends for each number in 2 rounds (1,440 in 4 rounds for 2 processes). Without the queue → with it, times in ms.

| Processes × writers | p50 | p95 | p99 | Longest | Requests per append | Appends a second |
|---|---|---|---|---|---|---|
| 1 × 1, no pause | 79 → 78 | 244 → 220 | 618 → 612 | 1,098 → 1,133 | 14 → 14 | 8.1 → 8.3 |
| 1 × 8, no pause | 85 → 676 | 2,420 → 1,588 | 12,195 → 2,630 | 32,078 → 4,043 | 34 → 15 | 9.0 → 9.2 |
| 1 × 8, one append a second each | 391 → 264 | 2,391 → 719 | 3,919 → 1,340 | 6,507 → 2,721 | 36 → 14 | 6.3 → 7.7 |
| 1 × 32, one append a second each | 923 → 2,700 | 11,316 → 5,595 | 21,696 → 7,952 | 35,803 → 8,732 | 114 → 15 | 7.7 → 9.3 |
| 2 × 4, no pause | 83 → 312 | 3,282 → 2,404 | 12,537 → 11,939 | 20,559 → 18,204 | 36 → 22 | 8.7 → 9.2 |

No append failed, and every table had every row once. [Spec 2](../0002-commits.md) also has the numbers of a simulation.

**Raw results:** none in the repository for this table. Its numbers are from [#568](https://github.com/polythings/timelake/pull/568).
A later run on the branch of #582 has them (`runs/shared-commits/` beside [`writers.md`](../../bench/results/experiments/2026-12-26/writers.md)), and shows the same: with
8 writers without a pause, the longest append went from 24,341 to 5,649 ms, and p50 from 80 to 660 ms.

**To repeat it:** the simulation is `cargo test -p timelake --lib contention -- --ignored --nocapture`. For S3, several threads would
have to append through one lake object: `timebench writers` starts a process for each writer.

## Decision

The queue is on by default (`timelake_commit_queue`). The longest append of 8 writers takes 4 s instead of 32, and each sends less than half
the requests. The median gets worse when more appends come than the table takes, about 9 a second. Before, it was that of one lucky writer,
while the others waited far longer.

## How sure we are

High for several writers in one process. One writer alone neither gains nor loses.

## What the measurements can't show

- Several processes: there, the queue helps only within each ([decision 10](0010-no-turns-between-processes.md)).
- The TypeScript client's writer, which has no queue.
- Stores that are much slower or faster than S3 in the same region.

## What would change our mind

- One commit for all that wait (#563), measured and in `main`. It would add to the queue rather than replace it.
- A workload in which the median counts and the slowest appends don't.
