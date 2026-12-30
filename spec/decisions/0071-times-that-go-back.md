---
number: 71
title: A version is never older than the one before it
status: accepted
decided: 2026-12-26
confidence: high
raw-data: all
specs: [2, 20, 32]
issues: [744, 583]
---

# 71. A version is never older than the one before it

**Accepted** · decided 2026-12-26 · confidence: high · raw data: in the repository · specs: [2](../0002-commits.md), [20](../0020-maintenance.md), [32](../0032-rest-catalog.md)

## Question

Each version of a table, and each snapshot, has the time of the clock of the machine that made it. What does Timelake do if
that clock is behind the table's last change? Until now, it either couldn't commit, or it committed a version that neither
Timelake nor Spark can read ([#744](https://github.com/polythings/timelake/issues/744)). And what if a clock is ahead?

## Options

For a clock that is behind:

- **The version gets a time one millisecond after the one before it**, and so does its snapshot.
- **It gets the same time as the one before it.** Built first, and measured below.
- **The change is refused**, with a text that says how far the clock is behind. A device with a wrong clock then can't
  write at all, and its live rows are lost or late.
- **Times may go back by up to a minute**, which is what other engines allow. That needs the same rule for everything
  that is further behind.
- **The time of the store**, from the `Date` header of its answers. See "ahead". Not measured.

For a table that has such a version already:

- **Timelake reads it with its times put in order, and the next change writes them so.** `timelake maintain` does it if no
  change is due.
- **A command of its own** that repairs the table, and an error until then.
- **Only the instructions to repair it by hand.**

For a clock that is ahead:

- **Nothing notices it, for now.** Later versions get times just after it, until the other clocks have caught up.
- **The writer compares its clock with the store's**, by the `Date` header, and dates its version by that. It takes no
  request more. This is planned as the next change (#744). Not measured.
- **The first change with a clock that is right sets the time back.** Other engines refuse the table then.

## Measurements

**Setup:** Timelake 0.7.0 (the released program), main at b81a6ad56, and main with this change (237a9e7bd on its branch,
debug builds), on tables on local disk with four appends of a row. The table's last change was given a time two minutes
ahead of the machine's clock, as if another machine had made it: once a change of a setting, and once an append. Each
build then changed the table, and each engine counted its rows from the newest metadata file: PyIceberg 0.12.0, DuckDB
2.0.1, and Spark 4.1.4 with Iceberg for Java 1.12.0. Run on an EC2 machine with Linux, 2026-12-30. A run before that, of
the build at 411ad3322, had the same results but for the one named below. There is no timing in it.

What the change did, and who could read the table then:

| The table's last change, two minutes ahead | The next change | 0.7.0 and main | With this change |
|---|---|---|---|
| a setting | `alter`, `rollback`, `maintain --no-compact` | reports success; Timelake and Spark refuse the table, PyIceberg and DuckDB read it | done; all read it |
| a setting | `maintain` | 0.7.0 refuses it. Main fails too, but leaves a version that Timelake and Spark refuse | done; all read it |
| a setting | `append` | refused; the table stays as it was | done; all read it |
| an append | each of the five | refused; the table stays as it was | done; all read it |

- **The same time as the one before it** (411ad3322) hides rows from Spark. After an append onto an append, two snapshots
  had one time, and Spark counted 4 rows as of that time, not 5. In Iceberg for Java 1.12.0,
  [`SnapshotUtil.nullableSnapshotIdAsOfTime`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/util/SnapshotUtil.java)
  takes a later entry of the log only if its time is later, too. So a query as of any time until the next change that is
  later wouldn't find the row either. PyIceberg takes the last of them. With the millisecond, Spark finds the right rows
  for the time of every snapshot, in all runs.
- **Repair:** each of the five changes with this build, on the table that `alter` of 0.7.0 or of main had left, made one
  that all read, Timelake 0.7.0 and Spark among them, with the right number of rows. Spark also counted the right rows for
  each snapshot that was left, by its id.
- **Another engine adds a row through the REST catalog** to a table that was changed two minutes ahead: PyIceberg and
  DuckDB can. Spark stops by itself, before it asks the catalog, and the table stays as it was.

**Raw results:** [bench/results/experiments/2026-12-26/](../../bench/results/experiments/2026-12-26/clock-behind.md)

**To repeat it:** `bench/scripts/clock_behind.py`, whose first lines say how.

## Decision

A version gets the time of the machine's clock, or one a millisecond after that of the version before it if the clock is
behind. So the times of a table never go back, everybody can read it, and a machine with a wrong clock can write. A
table whose times go back already is read with its times put in order, and the next change, or `timelake maintain`,
writes them so. Only the times change. Refusing the change instead would lose the rows of a device whose clock is wrong,
and an exact time matters less: it is used for expiry and for queries for a table as it was at a certain time. There is
no setting for it, since the other way makes a table that others can't read.

Several snapshots can have the same time all the same: TypeScript writers up to 0.7.0 made them, and the REST catalog
commits several together. So the ones to keep, the newest `min-snapshots`, are found by their sequence
numbers. By the times alone, an expiry took the oldest of them for the newest.

A writer whose clock is ahead doesn't notice it until the next change of this code. Later versions get
times just after such a one, until the other clocks have caught up:

- A query for the table as it was at a time in between doesn't find the changes that were made then. `snapshot-log` says
  that they all came just after the later time.
- Their snapshots, and the files of replaced ones, are kept for that much longer. None is deleted too early, unless the
  machine with that clock does the maintenance. It also deletes rows that are past the retention by its clock.
- `timelake info` warns if the last change is more than a minute ahead of its own clock.

On S3, a clock can be off by 15 minutes at most. S3 refuses a request whose time is further from its own
([RequestTimeTooSkewed](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/RESTAuthentication.html)). Local files
have no such limit, and other stores may not have one.

## How sure we are

High for a clock that is behind: real programs made the tables and read them, and tests go through every kind of change,
of the engine, the shared writer, and the REST catalog. Medium for leaving a clock that is ahead for later: it damages no
table, and we haven't seen how often it happens.

## What the measurements can't show

- A time that goes back in a table that is there already is raised to the one in front of it, not past it. So Spark finds
  the snapshot in front of it by that time, as it did before the repair.
- Trino and Flink weren't tried. They read metadata with the same library as Spark.
- The other machine's clock was made up, by editing the metadata file. The metadata is what such a machine writes.
- How wrong clocks are in practice. The machines of cloud providers are synchronized. Devices and laptops may not be.

## What would change our mind

- If somebody needs to know when a machine with a wrong clock really made a change, the version would have to say both
  times.
