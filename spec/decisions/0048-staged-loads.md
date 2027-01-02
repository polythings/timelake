---
number: 48
title: History is written beside the table and published at once
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [15]
issues: [679, 707, 715]
---

# 48. History is written beside the table and published at once

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [15](../0015-backfill.md)

## Question

New equipment often comes with months or years of history, in many batches and in no order, for a table that is written
to and queried all the time. How do these rows get in, so that the cost follows from the rows loaded, live appends go on,
and a run that stops can be repeated?

## Options

- **A staged load:** the batches become sorted data files that no snapshot names, listed in small objects beside the
  table. Publishing merges them by day and commits them all at once. An object is written per batch, and the table's
  metadata once.
- **Appends, each with its maintenance:** the default of `append`. Nothing new to learn or build.
- **Appends without maintenance,** and one maintenance at the end.
- **One append with all rows.** They have to fit into memory, and an interrupted run begins at the start.
- **A branch of the Iceberg table** for the batches, merged at the end: the first plan of spec 15. Not measured: each
  batch would be a commit to the same metadata as the live appends, like an append without maintenance.
- **A mark on loaded rows that makes them lose** against the table's, such as an insertion time of 0, so that publishing
  has nothing to compare. Not measured: the column says when a row was inserted, some tables don't have it, and other
  engines read it.

## Measurements

**Setup:** the branch for #679 on main at f9f689b15, without the choice for conflicts. 1,000 batches of a week of 5 new
series, in a random order, 5.0 million rows, into a table of 105 million rows with two rollups, while another process
appends every second. c8gd.2xlarge, S3, 2026-12-26. The lowest and the highest of all runs.

| | Appends with maintenance | Appends, maintenance at the end | Staged load | One append |
|---|---:|---:|---:|---:|
| Runs | 1 | 5 | 4 | 1 |
| All rows visible after, s | 800 | 142–143 | 94–100 | 1.4 |
| All done, with rollups and compaction, s | 823 | 234–257 | 148–155 | 49 |
| Runs in which a live append failed | 0 | 4 of 5 | 0 | 0 |
| Slowest live append, s | 28.4 | 177, or it failed | 9.3–10.0 | 9.6 |
| Requests, $ | 0.18 | 0.080–0.082 | 0.051 | 0.004 |
| Peak memory, MB | 1,802 | 1,934–2,382 | 1,335–1,401 | 1,419 |

The table and the rollups had the same rows and values with each way.

Which row counts, on later code (after main at 8e4a96788): a year of 50 series that the table has, 2.6 million rows in one
part, three runs each.

| | Between the table's readings: `existing` | `loaded` | The table's own readings: `existing` | `loaded` |
|---|---:|---:|---:|---:|
| All rows visible after, s | 7.2–7.5 | 1.7–1.8 | 6.7–6.8 | 1.3 |
| All done, s | 43.9–45.4 | 47.1–47.7 | 10.2–10.7 | 47.3–48.8 |
| Slowest live append, s | 13.4–13.9 | 13.4–13.7 | 0.4 | 9.6–10.0 |

With that code, the first case took the staged load 127, 145, and 147 s in three runs (92–94 s until all rows were
visible), and the slowest live append was 10.5–10.8 s.

**Raw results:** [bench/results/experiments/2026-12-26](../../bench/results/experiments/2026-12-26/loading-history.md).

**To repeat it:** `uv run timebench backfill --root s3://… --cases many-batches --way staged`, and `inline`, `deferred`,
or `once`.

## Decision

`timelake load` and `Table.load` write history beside the table and publish it at once. It took a fifth of the time of
appends with their maintenance and two thirds of that of appends without. Without maintenance, the appends also kept the
live writer from committing, and in four of five runs one of its appends failed. For some batches in the order of time,
plain appends stay the simpler way, and one append is the fastest where all rows fit into memory. If the table has a row
with the same series and time as a loaded one, the table's counts by default, since history mustn't replace a value that
arrived live or was corrected. Whoever loads corrections says so. Publishing reads rows of the table only where files
overlap and the series isn't new: that made the rows visible about 5.5 s later in the table above, and the whole load no
slower.

## How sure we are

Medium. The order of the ways is clear and was the same in every run. Much of what is slow about plain appends comes from
faults that are being worked on: an append that is starved by another writer (#715), and maintenance that loses its
commits (#707). The ways were compared on code that didn't look for conflicts yet.

## What the measurements can't show

- A live append without a wait while a load is published: the first one after it still merges the loaded files or refreshes
  the rollups by itself. A limit on the rows that an append's maintenance merges (#66, not merged) didn't help alone: the
  slowest took 31 to 32 s, since the refresh has no limit.
- Tables with many more series.
- Stores with other request times and prices than S3.
- A table that nobody writes to while history is loaded: nothing is starved then.
- The refresh of the rollups takes a third of the time of a staged load, a day at a time. Longer ranges at once are
  faster, and change all four ways.

## What would change our mind

- Plain appends that neither starve others nor merge the same rows again, once #707 and #715 are fixed: measured again
  then, they could be close enough to need no second way.
- Iceberg files of rows that can be committed without competing for the table's one current version.
