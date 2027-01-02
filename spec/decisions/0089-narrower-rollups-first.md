---
number: 89
title: Narrower rollups come before the one that has waited longest
status: accepted
decided: 2027-01-02
confidence: high
raw-data: all
specs: [27]
issues: [808]
---

# 89. Narrower rollups come before the one that has waited longest

**Accepted** · decided 2027-01-02 · confidence: high · raw data: in the repository · specs: [27](../0027-rollups.md)

## Question

A run that refreshes the rollups of a table can have a limit of time or values, as the maintenance after an append has. So that no
rollup waits forever, the one that had waited longest came first. But a wide rollup is computed from narrower ones, and only where
these are up to date. Coming first, it read the table's rows instead, which can need more memory than there is. One that failed
had waited longest from then on, so it came first and failed each time. In which order do rollups come, so that each
gets its turn, and a wide one is computed from the narrower ones?

## Options

- **Narrower ones first, with half of the limit at most:** then the one that has waited longest has its turn, with all that is left,
  and then the others go on. One that failed comes last, and its failure counts as its turn.
- **The one that has waited longest first,** with half of the limit, as before.
- **Always from the narrowest to the widest.** If the narrowest one takes the whole limit each time, the others never get any.
  [Decision 79](0079-refreshes-read-files-once.md) has measurements with runs of 5 s and 20 s, and didn't take it for that reason.
- **Half of the limit for the narrowest, half of the rest for the next, and so on.** It needs no record of turns. But the seventh of
  seven rollups would get a 64th of the limit, which is less than one of its buckets. Not measured.

## Measurements

**Setup:** commit ae91352d5 and the same with this change, 2 January 2027, a shared machine with other jobs, 6 processors for the
process, a local disk. 300 million made-up readings of 30,000 series on one day, in 1,000 files that overlap, and seven rollups
from 1 minute to 1 day. The one of days has waited longest, and all lack some late rows. `timelake maintain
--max-refresh-time 600s` with 5 GB for the queries, medians of 3 runs in turns:

| | Before | Narrower ones first |
|---|---:|---:|
| seconds | 39.3 | 14.8 |
| peak memory, GB | 9.2 | 4.5 |
| read, GB | 16.6 | 10.3 |
| temporary disk, GB, about | 7.9 | 0.6 |

Both gave the same buckets. With 32 partitions instead of 6, as with a lake in S3, a rollup of days that is computed from the
rows fails with this limit.

**Raw results, and how to repeat it:**
[`bench/results/experiments/2027-01-02/rollup-order/`](../../bench/results/experiments/2027-01-02/rollup-order/README.md).

## Decision

In a run with a limit, the narrowest rollup comes first. Those that are narrower than the one that has waited longest get up to
half of the limit. Then that one has its turn with all that is left, and a step at least. So it is computed from what the narrower ones
just got, and no rollup waits forever. A rollup whose refresh failed twice in a row comes after all others until it has newer
buckets, so it doesn't take their time.

- **One failure changes nothing.** It can be an error of the store that passes. If the narrowest rollup came last because of one, the next
  wider one would read the table's rows in its place, and then it would read them, too. The price is one more run that is lost to a
  rollup that fails or kills its process each time. Whether the cause was a lack of memory, which a failure would say, isn't looked at:
  a killed process can't say it.
- **The failure is written into the rollup** (`timelake.rollup-tried-at`, and how many there were in a row in
  `timelake.rollup-tries`), since the next run can be another process. That is one
  commit to its properties. It holds while the rollup reflects what it did then (`timelake.rollup-tried-with`). By the time
  of the rollup's snapshot, a merge of its files would clear it, and a run that merges all tables before it refreshes is
  common. A failure only because another process came first isn't written.
- **So is the beginning of a long step,** since a process that is killed, for its memory or its time, can't write anything after
  that. It is a commit to the properties before the first step of a rollup, if the step has at least a 50th of the rows of a usual
  step, which are 1 million. Shorter ones, as after most appends, cost no commit more. Newer buckets make the note void, so nothing has
  to remove it. The last commit of a narrower rollup can't carry it: that is another table, and there may be none.
- **Two processes at once:** the note is only a hint for the order. One that sees the note of another that is still at work takes
  the other rollups first. If one fails while the other succeeds, the newer buckets count.
- **Older versions of Timelake** ignore the note, and keep it. They refresh in their own order.
- **All rollups of a run stay at one version of the table.** One whose earlier refresh had been stopped went on from that
  one's goal to the newest version, which the narrower ones didn't have yet, and read the rows. Now it goes on to the version
  that the run began with. After a commit that was lost to another process, too, unless the table was rolled back or the other
  process left newer buckets.

## How sure we are

High that wide rollups come from narrower ones: a test with seven rollups counts which files are read while appends
come before the first commit to each of them, after a failure (limit of time) and after a refresh that was stopped (limit of values). It fails without either of the two changes. Other tests
let the narrowest of the seven fail once, and count that only it reads the table's files in the next run, kill a run three times in the middle of the same rollup, with and without a limit, and let two processes refresh one rollup at once. Version 0.7.0 refreshed a table with such a note right. Medium for the numbers,
which are from one state of one table.

## What the measurements can't show

- A process that is killed in a step after the first one of a rollup has left newer buckets, so its rollup doesn't count as failed.
  The next run goes on after the last step.
- A rollup that is killed each time is tried again in each run that gets that far, after the others. Nothing gives it up.
- The limit of memory covers what queries sort, group, and merge. What the readers of many files hold comes on top: about 2.8 GB
  for the 1,000 files here, and up to 1.9 GB, while files were read, that was freed but not given back to the system.
- If the narrower rollups can't catch up with half of the limit, the wide one still reads the table's rows for the whole of each
  bucket that lacks any.

## What would change our mind

- Wide rollups that often read the table's rows because the narrower ones aren't through: then a bucket should be put together from
  the narrower buckets that are right and the rows of the others.
