---
number: 87
title: Whether anything has arrived is answered from the last-value index
status: accepted
decided: 2027-01-02
confidence: high
raw-data: all
specs: [6, 21]
issues: [57]
---

# 87. Whether anything has arrived is answered from the last-value index

**Accepted** · decided 2027-01-02 · confidence: high · raw data: in the repository · specs: [6](../0006-last-value-index.md), [21](../0021-reader.md)

## Question

"Has anything arrived in the last 10 minutes, and from how many series?" takes a database with an index a few milliseconds. What
does it take in a table with a new file each minute, and what would make it faster?

**What was found:** the newest files have to be opened, decoded, and, where rows came late or twice, merged to leave out the
older copies. With 10,000 series, that was 188,000 rows from 11 files for a count of 9,900 series, or for one row. `max(time)`
of each series read the whole table. But the last-value index, which a query loads anyway, has the newest row of each series.

## Options

- **Read the last-value index where the result doesn't change without the older rows of a series:** `max(time)`, `DISTINCT` and
  `count(DISTINCT …)` of the series, `LIMIT 1`, and the side of `EXISTS`, `IN`, and `NOT IN` in which a row is looked for.
- **Take the newest time from the bounds of files and partitions.** Not built: it answers only for a whole table, and the index
  does that as well.
- **Stop removing copies for `LIMIT 1` and `EXISTS`,** since a copy doesn't change whether there is a row. Not built: it still
  reads a file, and it helps only queries with conditions on the key.
- **Trust every index.** Timelake 0.7.0 and older could leave series out (#281, #366), and a query that read the data files before
  would then lose them.
- **A new mark in the index that says that it is complete.** Not needed: `timelake.by-field-id-after` in the snapshot's summary
  already says since which commit no such version did more than append.

**A gap that this would have shown:** while a retention is under way, another writer can append the first row of a series, as old
as the rows that are dropped. That row stayed until the next retention, but the index had lost its series. What to do with it:

- **Plan the retention again,** if the table has rows past it that the plan doesn't know. Chosen: it reads no data file, the row goes
  with the others, and both writers, the engine and the TypeScript one, already plan again if others took files away. Each plan is
  one attempt to commit, and it is only made again if another writer's commit came first. So old rows that keep coming cost no
  more attempts than any other rows, and `commit-timeout` limits them, as it does for every commit.
- **Merge the newest rows of the files that are left over into the index.** Right as well, but each attempt to commit would
  have to read and decode data files, and the rows go with the next retention anyway.
- **Leave the table without an index, for maintenance to build again.** That reads the series and time of every row, and queries
  that come in between have no index.

A publish of loaded history had the same gap if a retention or a rollback took away the newest row of a series meanwhile, and the
load had an older one. It now gives the index that row, too. If the row that is gone was as new as the loaded one, the load is prepared
again. `timebench orders` has each pair of these steps, in the group
`index`.

## Measurements

**Setup:** 2027-01-02, 10,000 made-up tags with a reading every 30 seconds, 71 million rows, Amazon S3, a machine with 8 cores
and 16 GB. Two days and 9 hours are merged, and the last 2 hours are in 120 files of a minute each. In the second of two tables, each
of these files also has 200 readings that are up to 90 minutes old, and every tenth was written twice. `before` is commit
27873eeef. Medians in milliseconds.

**In the last 10 minutes,** or of the whole table where it says so, with 2 cores, before → after:

| | First, rows in time | First, late rows | Repeated, rows in time | Repeated, late rows |
|---|---:|---:|---:|---:|
| A row of any series | 64 → 42 | 113 → 42 | 2.4 → 1.0 | 19 → 1.1 |
| A row of one of 20 series | 70 → 43 | 102 → 44 | 8.1 → 1.0 | 24 → 1.0 |
| The same for 20 that stopped | 43 → 44 | 42 → 43 | 1.4 → 1.0 | 1.4 → 1.0 |
| How many series have a row | 106 → 48 | 107 → 47 | 12 → 4.3 | 26 → 4.2 |
| The newest time of these rows | 88 → 41 | 103 → 44 | 3.2 → 1.4 | 25 → 1.7 |
| The newest time of all | 146 → 40 | 637 → 43 | 10 → 1.1 | 397 → 1.3 |
| The newest time of a series | 177 → 40 | 241 → 42 | 41 → 1.5 | 75 → 1.4 |
| The newest time of each series | 770 → 44 | 2072 → 47 | 608 → 5.5 | 1640 → 5.5 |
| A row with a value above a limit | 64 → 65 | 100 → 96 | 3.2 → 3.2 | 21 → 22 |
| How many rows | 80 → 83 | 110 → 96 | 3.5 → 3.2 | 23 → 23 |

With 8 cores the picture is the same. With the setting off, the times are those of before. No query got slower by more than
the noise. About 40 ms of a first query are for opening the table.

**Raw results:** [bench/results/experiments/2027-01-02/recent](../../bench/results/experiments/2027-01-02/recent/README.md)

**To repeat it:** the commands are in that README.

## Decision

SQL queries whose result stays the same without the older rows of a series read the last-value index (setting
`last-value-index-queries`, on by default), if the snapshot's summary says that it has every series. Here they take 1 to 6 ms
when repeated, however many rows the table has, and 37 to 48 ms the first time, most of it for opening the table. Conditions may be on the series key and
a lower bound for the time. With an upper bound, the index is used if it leaves out no series' newest row. All other queries
read the data files as before.

## How sure we are

High: no data file is read, the difference is larger than the noise in every query, and tests compare the answers with the
setting on and off, for late rows, rows written twice, deleted rows, NULL keys and times, and changed columns.

Random questions, 10,000 after each of 7 histories, give what DuckDB gives, with the setting on and off: joins of two tables, bounds
on the times of both, subqueries in subqueries, after appends alone, a retention, renamed columns, deletes by another
program, a rollback, and for a reader that is a few versions behind. Each version of a table names its own index, so a rolled back table
is answered from the index of that time.

## What the measurements can't show

- Tables with millions of series, where the index takes longer to load. Queries loaded it before, too.
- A table in which a device's clock is ahead: with an upper bound such as `time <= now()`, the data files are read, and the
  query takes as long as before.

## What would change our mind

- Conditions on other columns, such as `value > 500`, or `count(*)` turn out to matter. They still take as long as
  before, since the index can't answer them.
- An index that isn't loaded as a whole (#119), so that reading it costs something.
