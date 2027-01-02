---
number: 78
title: A rollup is listed before it is computed
status: accepted
decided: 2026-12-31
confidence: high
raw-data: all
specs: [27]
issues: [777, 679, 782]
---

# 78. A rollup is listed before it is computed

**Accepted** · decided 2026-12-31 · confidence: high · raw data: in the repository · specs: [27](../0027-rollups.md)

## Question

`CREATE MATERIALIZED ROLLUP` computed all buckets before it added the rollup to the raw table's list. If it was stopped,
the steps that were done stayed, but maintenance and queries didn't know of the rollup, and nothing said so. How does a
creation go on, and how can a rollup over a long history be created by processes that may only run for minutes?

## Options

- **List the rollup right after its table is made, then compute it in steps.** Each part that a first computation needs is
  there for listed rollups already: steps that go on, queries that use what is done, and a retention that waits.
- **Compute first, and let maintenance look for rollups that aren't listed.** It would need a look at every table of the
  lake. The raw table's retention knows nothing of the rollup meanwhile, and drops rows that it lacks. And a `DROP` that was
  stopped leaves the same state, so maintenance could bring back what someone removed. Not measured.
- **A note in the raw table that a creation begins,** and the list at the end. That is one more commit to the raw table, and
  every reader of the list has to know of a second one. Not measured.
- **List first, then make the table.** A stop in between leaves a name in the list without a table. Not measured.

And for the work beside a creation that is on its way:

- **A name of the run in the rollup, which others respect for some minutes** after its last commit.
- **Nothing:** the maintenance after an append takes steps of the same computation.

And for a long history:

- **`WITH NO DATA`, and maintenance with its limits.** The form is the one that PostgreSQL has for materialized views.
- **A limit for `CREATE` itself.** It would repeat the limits of maintenance, and the statement would have to be sent again
  until it is through. Not built.

## Measurements

**Setup:** 2026-12-31, 259 million made-up readings (2,000 series, one a minute for 90 days), an hourly rollup with a sum, a
maximum, and a count, on a local disk and 32 cores that had other jobs at the same time. "Before" is commit c065d60dc. A
first computation takes about 6 steps.

| | Before | After |
|---|---:|---:|
| The whole `CREATE`, s (3 runs) | 2.50, 2.52, 2.54 | 2.51, 2.55, 2.55 |
| Versions of the rollup's table that it makes | 9 | 9 |
| **Killed after 50% of that time:** rows that are in the rollup | 100 million | 100 million |
| Rows after `timelake maintain` | 100 million, also after the same statement with `IF NOT EXISTS` | all, once 5 minutes have passed |
| To finish it: what to run | `DROP` and `CREATE` | `REFRESH`, or only maintenance |
| To finish it: rows computed | 259 million | 159 million |
| **Killed after 80%:** rows computed to finish it | 259 million | 109 million |

`WITH NO DATA`, and then `timelake maintain --max-refresh-time 2s` until it was done: 2 runs of 2.3 and 2.0 s. With `5s`, one
run.

**A process that appends at the same time,** each append with its inline maintenance, one run each:

| | Appends with no pause | One a second |
|---|---:|---:|
| `CREATE`, others leave the rollup to it: s, and the median of an append | 5.4, and 0.05 | 3.8, and 0.05 |
| `CREATE`, others don't (`0s`) | fails after 10.5, and 0.24 | 10.1, and 0.23 |
| `REFRESH` after `WITH NO DATA`, others leave the rollup to it | 5.2, and 0.05 | 3.8, and 0.06 |
| `timelake maintain` after `WITH NO DATA` | fails after 10.0, and 0.22 | 7.5, and 0.17 |

Those that fail lost 10 steps in a row to the appends, whose steps are smaller and so always finished first. The appends went on
with the rollup.

**All answers were right** once the rollup was finished: it and the queries on the raw table had the counts, sums, and
maximums of the raw rows. Beside appends, that was after one more `timelake maintain`. The answers in the middle are
tested, not measured (below).

**Raw results and the script:**
[`bench/results/experiments/2026-12-31/rollup-creation/`](../../bench/results/experiments/2026-12-31/rollup-creation/README.md).

**To repeat it:** in that folder, `python creation.py.txt BEFORE AFTER FOLDER`, with two release builds of the command
line.

## Decision

The raw table lists a rollup before its first bucket is computed. Whatever stops the creation after that, the next
maintenance goes on after the last step, queries use what is done, and retention keeps what is needed. `WITH NO DATA`
leaves all of the computing to maintenance, whose runs can be limited by time or by values. `REFRESH` and the same
`CREATE … IF NOT EXISTS` go on, too, and they also add a rollup that isn't in the list. Maintenance doesn't, since
it can't tell a stopped `CREATE` from a stopped `DROP`: it names the rollup.

While a `CREATE` is on its way, others leave the rollup to it until it had no commit for 5 minutes
(`rollup-create-timeout`). Otherwise, the maintenance after appends takes small steps of the same work, and the large
ones of the statement are for nothing: it took more than twice as long beside one append a second, and failed beside more.
A `REFRESH` that goes on with a first computation does the same. `timelake maintain` doesn't yet
([#782](https://github.com/polythings/timelake/issues/782)).

**Another definition is an error** as long as the creation isn't finished. For a finished rollup, `IF NOT EXISTS` does
nothing as before, whatever the definition.

**Older versions:** 0.7.0 finds a rollup in the list that reflects nothing. Its queries read the raw rows, and its next
refresh, also one after an append, computes everything in one go. So all writers should be updated before a rollup over a
long history is created. Tested with 0.7.0 on a rollup without buckets and on one with some: 0.7.0 queries, appends, and
maintains, this version goes on after that, and all answers are right.

## How sure we are

High that nothing is lost and no answer is wrong. A test stops the creation at each of its requests, before and after the
request takes effect. After each stop, late readings, corrections, deletes, expiry, or a retention come, or nothing does,
and then maintenance, `CREATE`, or `REFRESH` goes on. Queries have to give what the raw rows give each time, and the
rollup has to be finished or named. This found a fault: a refresh that went on took readings that another program
had deleted from finished buckets for dropped by a retention, and then left older buckets out of the rollup. Queries
on the raw table were right. Low for the 5 minutes: they rest on how long a step takes on one kind of machine.

## What the measurements can't show

- Object storage, where a step takes longer, and several rollups that are created at the same time.
- How often a creation is stopped between its first two commits. Then a statement has to be sent again.

## What would change our mind

- Steps that take longer than 5 minutes in practice: then the time has to go by the step, or the run has to commit a sign
  of life.
- A way to tell a stopped `DROP` from a stopped `CREATE` for tables of all versions. Then maintenance could finish both.
