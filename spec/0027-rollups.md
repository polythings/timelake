---
number: 27
title: Materialized rollups
area: Reading
status: done
updated: 2027-01-02
versions: [0.5.0, 0.7.0, unreleased]
related: [12, 28, 30, 31]
issues: [15, 136, 616, 638, 679, 763, 777, 808]
---

# 27. Materialized rollups

**Done** · updated 2027-01-02 · versions 0.5.0, 0.7.0, unreleased · milestones: [Time-series SQL](milestones/time-series-sql.md), [Millions of series](milestones/millions-of-series.md)
· related: [spec 12](0012-late-data-and-dedup.md), [spec 28](0028-function-library.md), [spec 30](0030-signal-aggregates.md), [spec 31](0031-m4.md)
· decision records: [A rollup that another program rewrote is out of use until it is created again](decisions/0021-rollup-out-of-use.md), [New rows can land in objects before they are committed, off by default](decisions/0041-landing-objects.md), [A refresh computes only the series that changed](decisions/0049-refresh-by-series.md), [A long refresh is saved in steps, and its memory is limited by query](decisions/0067-refreshes-in-steps.md), [A rollup is listed before it is computed](decisions/0078-creations-that-stop.md), [A refresh reads each file once](decisions/0079-refreshes-read-files-once.md), [Temporary files of queries are closed between writing and reading](decisions/0080-temporary-files-are-closed.md), [Queries of many series find the rows of these series first](decisions/0081-rows-of-series-first.md), [A temporary file is open only for one block, and a process reads 64 at once](decisions/0082-open-files-of-the-process.md), [Narrower rollups come before the one that has waited longest](decisions/0089-narrower-rollups-first.md), [A bucket isn't put together from narrower buckets and rows](decisions/0093-no-mixed-buckets.md)

## Summary

A rollup is a Timelake table of aggregates per time bucket, defined in SQL, refreshed incrementally from the raw table's changed buckets, and used automatically by the reader with exact answers. Coarser queries and fewer keys are answered by re-aggregating a rollup, and wider rollups are computed from narrower ones.

## Design

### Materialized rollups
A materialized rollup is a table of aggregates per time bucket (for example, per device per minute) that Timelake
keeps up to date as data lands, so dashboards read a small table instead of the raw data.
- Defined declaratively in SQL:
  ```sql
  CREATE MATERIALIZED ROLLUP sensor_1m AS
  SELECT device_id, metric,
         time_bucket('1 minute', ts) AS bucket,
         avg(value), min(value), max(value),
         time_weighted_mean(ts, value, 'linear') AS twa,
         count(*)
  FROM iot.sensor
  GROUP BY 1, 2, 3
  WITH (refresh_lag = '2 minutes', retention = '2 years');
  ```
- **Every rollup is itself an Iceberg table**, so DuckDB and others can query rollups directly.
- **Incremental refresh:** Only buckets touched since the last refresh are recomputed (from snapshot diffs). This handles late data correctly.
- **Hierarchical rollups:** 1 min → 1 h → 1 d, each built from the previous level.
- **Real-time aggregation (Timelake reader):** Combines materialized buckets with on-the-fly aggregation of the not-yet-materialized tail and hot-tier data.
- **Automatic query routing:** The Timelake reader rewrites `GROUP BY time_bucket(...)` queries to use the best matching rollup.
- **Mergeable state:** Aggregates that can't be re-merged from final values (percentiles, time-weighted averages) store intermediate **state** (sketches, partial sums).

#### First version (built 2026-10-16)
The first version builds one level, from the raw table, with aggregates that a bucket's rows give exactly. What it
leaves out is listed at the end.

**Definition.**
```sql
CREATE MATERIALIZED ROLLUP [IF NOT EXISTS] iot.readings_1m AS
SELECT device, time_bucket(INTERVAL '1 minute', time) AS bucket,
       avg(value) AS avg_value, min(value) AS min_value, max(value) AS max_value, count(*) AS n
FROM iot.readings
GROUP BY device, bucket
[WITH (retention = '2y', chunk_interval = 'month', refresh_interval = '5m')]
[WITH [NO] DATA];

REFRESH MATERIALIZED ROLLUP iot.readings_1m;   -- bring it up to date now
DROP MATERIALIZED ROLLUP [IF EXISTS] iot.readings_1m;
```
- The query reads one Timelake time-series table, with no `WHERE`, join, or subquery. It groups by one
  `time_bucket` (or `date_bin`) of the table's time column, with a fixed width (no months) and the default origin, and
  by any of the table's series-key columns, each of which must be selected.
- Aggregates: `count(*)`, `count(x)`, `sum`, `min`, `max`, `avg`, and `first_value` / `last_value` ordered by the
  time column. Unaliased outputs get names like `avg_value` and `bucket`.
- Grouping only by series-key columns keeps a row in the same group when a newer write of it replaces it ([spec 12](0012-late-data-and-dedup.md)), so
  for rows that are added, appending recomputed buckets is enough. Only rows that are taken out of the raw table can leave
  a group empty, and its bucket has to go then.
- `WITH` takes the rollup table's `retention`, `chunk_interval` (default: day for buckets under an hour, else month)
  and `refresh_interval`, and any other table setting.

**Storage.** A rollup is an ordinary Timelake table: time column `bucket`, series key the grouping columns, dedup on, no
insertion-time column. Its properties hold the definition, which Timelake manages: `timelake.rollup-source` (the raw
table), `timelake.rollup-bucket` (the width) and `timelake.rollup-aggregates` (JSON: output name, function, column).
`timelake.rollup-source-uuid` says which table with the raw table's name it is, and `timelake.rollup-created-after`
since when (both below). The raw table lists its rollups in `timelake.rollups`. Every snapshot of the rollup records in
its summary the raw table snapshot it reflects: `timelake.rollup-source-snapshot` and `timelake.rollup-source-sequence`
(that snapshot's sequence number), carried forward by the rollup's own compaction. No format change: older Timelake
versions read a rollup as a plain table and don't refresh it.

**Creation** (#777, [decision 78](decisions/0078-creations-that-stop.md)). `CREATE` makes the rollup's table, adds it to
the raw table's list, and then computes it in the steps of a refresh. So from the second commit on, whatever stops it
leaves a rollup like any other that lacks rows: maintenance goes on with it, retention keeps the partitions that it
lacks, and queries use the buckets that are done.
- **`WITH NO DATA`** ends after the second commit. Maintenance computes the rollup then, with the limits of its caller, and
  appends do within theirs. The statement's result says in `more_to_refresh` whether the rollup lacks buckets.
- **One process computes it.** `CREATE`, and `REFRESH` if it goes on with a first computation, put a name of their run
  into the rollup's property `timelake.rollup-creating`. Maintenance and other `CREATE` statements leave the rollup alone
  while its first computation isn't finished and its last commit is younger than `timelake.rollup-create-timeout`
  (5 minutes, `0s` for not at all, `off` for always). `REFRESH` doesn't wait. Another statement that goes on puts its own
  name there, and the first one ends at its next step if it was alive. Maintenance that goes on removes the name. If the
  statement fails with an error, it tries to take its name out. If that fails, too, as when the store doesn't answer,
  others wait for the timeout, and with `off` until a `REFRESH`. Once the rollup is finished, the name means nothing, so
  that nobody needs a commit to remove it. This only saves work: a step is committed on the note that it began with, so
  two processes can't mix up their buckets.
- **The same statement again** with `IF NOT EXISTS` goes on with a rollup whose creation isn't finished. It compares the
  definitions first, and fails if they differ. With a finished rollup, it does nothing, whatever its definition.
- **A rollup that the raw table doesn't list** is left by a `CREATE` that stopped after its first commit, by one of 0.7.0
  or older that stopped anywhere, and by a `DROP` that stopped halfway. Nothing tells these apart, so maintenance only
  names it. `REFRESH` and `CREATE … IF NOT EXISTS` add it to the list, if it is one of this raw table: by the table's UUID, or, for
  a rollup from 0.7.0, by the raw snapshot that it reflects.
  - Without a rollup, the raw table may have kept no record of rows that were deleted or dropped. If anything after the
    snapshot that the rollup reflects is unknown, it is refreshed first, which computes all of it again, and added to
    the list then. `CREATE … WITH NO DATA` computes nothing, so it fails then, and says what to do.
- **What names it:** the maintenance report (`rollups_unfinished`: the rollup and the reason) for the raw table's rollups
  and for the table itself, the warnings of `info`, the error of a `CREATE` without `IF NOT EXISTS`, and
  `unused_rollups` in `EXPLAIN` while it has no bucket.
- **0.7.0 and older** find a rollup in the list that reflects nothing, or is empty. They don't use it in queries, and
  their next refresh computes all of it, in one go.

**Refresh.** A refresh computes the series that changed, in the buckets in which they did (#638,
[why](decisions/0049-refresh-by-series.md)). `crates/timelake/src/changes.rs` holds such changes, and `changes/find.rs`
finds them, for rollups and for anything else that is derived from a table.
- **New rows:** the keys and times of the rows in files that came after the recorded sequence number. If a compaction wrote
  a file, its snapshot says which files it took, and the new ones among those are read instead, back to the appends.
- **Rows that another program changed:** for each commit that replaced files, the rows that it took out and those that it
  added are summed up by series and bucket, as hashes of the values that matter to the rollups. Where the sums differ, the
  bucket changed. So does one in which another copy of a reading can win now, although all rows are still there. A row
  that was written again counts as later than a copy in a file that stayed. And copies from different commits that were
  written again in one count as equally late.
- **All series** of a time count as changed if nothing tells which: files with deletes, expired snapshots, or the counts of
  a rollup that don't fit. "Unknown" never means "nothing". Both kinds are joined before anything is computed, so a bucket
  is written once.
- **Once a quarter of the rows in a file's buckets are new,** by the number of rows and the times of files, these buckets
  are computed for all series, and the file isn't read. That covers readings in order, an hour that is sent twice, and
  merged files whose snapshots have expired.
- **Once a quarter of the series changed in a bucket,** all of it is computed, and so are the buckets beside it in which
  an eighth did. How many series there are is in the last-value index of the rollup.
- **Deletes by another program** from files with a quarter of the rows in their buckets or more go by time: the files with
  the old buckets have to be written again in any case. Corrections, which leave as many rows, go by series.
- What changed is held in at most 64 MB. Beyond that, whole buckets are computed. So they are if a correction wrote so
  many series again that comparing them, in buckets as wide as it takes, needs more than 256 MB.
- **After expiry,** a merged file with new rows counts whole: all of its series, in all buckets that it has rows of.
- **The maintenance report** says how many of the computed rows are from series that changed alone
  (`rollup_rows_by_series`). The others are from whole buckets.
- `rollup-refresh-by` is `auto` (this), `series` (whole buckets only if it isn't known which series
  changed, or the list of them gets too long), or `time`: the way until 0.7.0, which the rest of
  this section describes. The first refresh, and one after a rollback, go by time as well.
- `rollup-skip-equal-rows` compares what was computed with the stored rows, and writes only those that differ. Off by
  default.
- Rollups that are refreshed in one run share what was found.

**By time,** the changed buckets are those covered by the time bounds of the raw table's live data files with a data
sequence number above the recorded one. Compaction keeps the newest data sequence number of the files it merges
([spec 19](0019-compaction.md)), so rewritten files whose rows the rollup already reflects don't count as changed; retention's deletes don't
either, so a rollup keeps history the raw table has dropped. The changed buckets are recomputed from the raw table
(read with dedup on), a window of at least a day at a time, and written to the rollup in parts of about a million rows.
Dedup on read keeps the newest copy of each bucket, and the rollup's own compaction removes the rest.
- **A step of a refresh is one commit** (#405, #679), and most refreshes have one step. The first build of a rollup
  takes steps, too. A commit brings the files of all parts and a record of what is done. Someone who reads the rollup
  itself sees it from before a step or from after it, so while a longer refresh is on its way, some buckets are newer
  than others. Queries on the raw table know which. Until 0.7.0, each part was a commit, and only the last one had a
  record. If the refresh stopped in between and the raw table was rolled back then, buckets of rows that were gone
  stayed in the rollup: the record fitted, and nothing said which ones they were.
  - It holds the rows of one part in memory, and the end of each of its files. The ends of earlier parts are sent first.
  - If it fails, it deletes the files it wrote, unless it can't tell whether its commit got through. If its process ends,
    they stay in the store until orphan files are deleted (#50). The grace period there has to be longer than the longest
    refresh.
- `timelake maintain` and `REFRESH MATERIALIZED ROLLUP` refresh every time. Inline maintenance after an append
  refreshes a rollup once its last refresh is older than `timelake.rollup-refresh-interval` (default 1 minute, `off`
  for never), so a busy table doesn't commit to its rollups on every append.
- **A refresh takes steps, a commit for each** (#679). So one that was stopped goes on after its last step, and a caller can
  end it between two. A step has several queries, so memory doesn't depend on how much is new
  ([decision 67](decisions/0067-refreshes-in-steps.md)).
  - **How long a step is:** about 50 million rows of the raw table (storage option `timelake_refresh_rows`, `0` for one
    commit), one bucket at least. The rows of a time are estimated from the files' bounds and counts: of the rollup that
    the query is routed to in the times that this one has right, and of the raw table in the others. If only some series
    are computed, a step has more time. Its end is moved to where files with few rows, a quarter of a query's, have some
    on both sides, since both steps would read those. So a step is shorter than that, or up to four times as long if it
    has less than one partition and no limit ([decision 79](decisions/0079-refreshes-read-files-once.md)). What fits into one step is one commit, with the requests of one. If the caller
    gave a time, the first step has one query, and each later one only as much as the time that is left is enough for, by
    the pace so far.
  - **Memory:** `timelake_refresh_memory_bytes`, or the `memory-limit` of the session that runs `REFRESH`, is for the
    queries, and changes nothing about the commits. One query gives about a million buckets (131,072 with distributions), or
    as few as fit a quarter of the limit, by the number of series in the last-value index, and by the number of rows if
    there is none. Queries are cut between files, as steps are. If a partition has more buckets, each query takes a range
    of its series instead of a part of its time: files are sorted by series, so it skips the rest of them. The ranges
    come from the index, and compare the leading columns of the series key that the rollup has. Floating-point columns
    don't count, since 0.0 and -0.0 are equal in a query, and two series. It has a partition per 64 MB of the limit at most, and writes to the disk
    what doesn't fit. One that fails for lack of memory, or because that disk is full, is done again in two halves; the next
    ones are as short, and twice as long after eight that fit. If one bucket of such a range is too much, the refresh fails.
    The error names both settings and what ran out, and the next refresh goes on after the steps that were saved.
    The caches, what is read, and the rows on their way to a file aren't counted.
  - **Which buckets:** those that changed up to a raw snapshot G, the goal, from the newest to the oldest, each computed
    from the newest raw snapshot. Once they are through, the rollup reflects G, and what came later is next. So a goal is
    reached however many rows keep coming, and wherever.
  - **What the rollup says:** until then it still reflects the raw snapshot from before (S, or none in a first refresh).
    The snapshot of each step has a note, `timelake.rollup-progress`: `{"goal": {"id": …, "sequence": …, "from": …,
    "until": …, "first": …}, "newest": …}`. All buckets that start from `from` on and before `until` (µs) have all rows
    up to G. `newest` is the last raw snapshot that some buckets are computed from, if that can be after the one that
    the rollup reflects.
  - **Queries use both parts:** the buckets that are done by G, the others by S. If rows were deleted after S, only those
    that are done are used until the end.
  - **A lost note costs work, not answers, with one exception.** A program without the note, 0.7.0 among them, starts at
    S, and the note leaves with its commit. The exception: if the raw table is rolled back to a snapshot between S and
    `newest`, 0.7.0 can use buckets with rows that are gone, until this version refreshes the rollup
    ([decision 67](decisions/0067-refreshes-in-steps.md)).
  - **A query on an older version** of the raw table than `newest` doesn't use the rollup, since it can have newer rows.
  - **A rollback** can take out a raw snapshot that buckets are from, while S is still in the history. If it took out
    one from G to `newest`, nothing counts as done. If it took out one after S and up to `newest`, all buckets that
    aren't done are computed again. A first refresh begins again as a first one then, and takes what is left of dropped
    partitions. The note has `first` for that: up to when partitions had been dropped as it began. If more were dropped
    since, buckets of that time can have rows that are gone. So those that start before the time in
    `timelake.dropped-before` stay as they are, and `rows_skipped` counts the readings that they may lack. Without the
    note, nothing tells whether it was a first refresh, so the same goes, and the property `timelake.rollup-in-parts`,
    which is set before the first step, says that any snapshot after S can be one.
  - **The rollup's own maintenance** runs once, after the last step that a refresh takes, so that the files of a day aren't
    merged after each. If the process ends before, the next refresh does it.
  - **Two refreshes at once:** a step is only committed on the note that it began with. The other one has written the same
    buckets then, and this work is lost (`rows_lost`). After an append, the refresh that lost leaves the rest to the
    other one.
  - **One commit in any case** if a file has no time bounds, or if the last refresh was by 0.7.0 or older, which kept no
    record of the columns.
- **A refresh after an append has a limit** (#679, `timelake.inline-maintenance-values`, 15 million rows × columns of
  the raw table, for all rollups of the table together). After a load of history, one append would otherwise compute
  everything, and take as long. The narrowest rollup comes first, since wider ones are computed from it
  ([decision 89](decisions/0089-narrower-rollups-first.md)). If another one has the oldest last commit, those that are
  narrower get up to half of the limit, and then it has its turn, with all that is left. After it, the others go on from
  where they stopped. If one of them can't have all that it lacks, the ones after it wait, since they would read raw rows
  in its place. The exception is a single bucket with more values than the limit: it is computed when its rollup has
  its turn, so there is one at most in an append. A rollup whose refresh failed twice in a row comes after all others
  until it has newer buckets, also in a run without a limit. After one failure, which can be an error of the store, it keeps
  its place, since wider ones would read raw rows without it. A failure counts as its turn. Its time and how many there were in
  a row are in `timelake.rollup-tried-at` and `timelake.rollup-tries`, for other processes. They count as long as the rollup's
  snapshot says what it said then about the rows that it reflects, and about how far a refresh has come
  (`timelake.rollup-tried-with`). So a merge of the rollup's files, which makes a newer snapshot, doesn't clear them. How
  long a rollup has waited goes by its last refresh, too, and not by a merge since. A process that is killed can't write that it failed. So a run over several rollups writes it before the first
  step of each one, if that step has at least a 50th of the rows of a usual step (1 million). Of several that failed,
  the one that was tried last comes last. A step that fails doesn't count towards the limit, so that a rollup that fails each time
  doesn't take the turns of the others: that costs at most the reading of one step for each failing rollup in an append.
  `timelake maintain` and `REFRESH` have no limit.
- **A caller's limit:** `maintain` takes one by time and one by values. It ends between two steps, after one at least if
  there is one to take, reports `more_to_refresh`, and gives rollups their turns as after an append. If a rollup that
  isn't the narrowest has waited longest, it takes one step at least, too.
- **What the raw table dropped stays as it was computed.** Retention drops whole partitions, and the commit that does
  records in `timelake.dropped-before` up to where. The time only moves forward. A bucket that starts before it may have
  lost rows, and a refresh leaves it alone (except the first refresh, which takes what there is): computed again from a
  late reading, it would hold that reading only.
  - The late reading isn't merged into the stored bucket. `min`, `max`, and `m4` would allow it, but `count`, `sum`, and
    `avg` would count a reading twice that was sent again, and nothing tells whether the bucket has it.
  - What is left out is counted: `rows_skipped` of `REFRESH`, `rollup_rows_skipped` of the maintenance report, which
    also has the rows that retention dropped before any refresh saw them. The count goes by the files. If compaction has
    merged such rows with rows the rollup has, those count too, and the number is too high.
  - The time doesn't depend on the retention the table has now, so one that was short for a while without dropping
    anything changes nothing, and rows older than the retention are computed for as long as they are there.
  - Rows written again for that time, a backfill, answer queries on the raw table, but no rollup takes them, also when
    the retention was removed since. To have them in a rollup, create it again; it then lacks what the raw table no
    longer has.
- **Maintenance refreshes before it drops.** A rollup that lacks rows of a partition that is about to go is refreshed even
  if it isn't due yet, unless it is only refreshed on request.
  - After the refresh, retention keeps the partitions from the first bucket on that one of those rollups still lacks rows
    of and can take, because its refresh failed or the rows came meanwhile. All later partitions stay too: a series can
    have its newest row in one of them, and the last-value index holds only that.
  - A rollup that fails for good keeps the raw table growing. The alternative, to drop the rows after some time, would
    lose data without being asked. The error names the partitions, the rollup, and the two ways out: create the rollup
    again, or `--no-rollups`.
  - A rollup that fails stops neither the refresh of the others nor compaction and expiry.
  - A listed name that is another table by now, no rollup or one of another table, is left alone.
  - The TypeScript writer drops partitions, but doesn't refresh; it counts the rows that rollups lack.
- **Partitions dropped without a record.** 0.7.0 and older keep none. The files tell it: a rollup has buckets of a time
  that the raw table has no partition for. Retention drops the oldest partitions, so this counts only if all files before
  that time were committed later than some file after it. A day that another program deleted between others is no sign of
  a retention. Routing sees it in the lists of files, which it has read anyway.
  - The first maintenance that refreshes a rollup, or that is about to drop partitions, writes down what it finds: up to
    where partitions were dropped, or, if each bucket still has its partition, a time before all others. So nothing has to
    look again. It does so before retention drops anything, also if the run refreshes no rollup: after a longer retention
    was set, the oldest partition can be one from before those that are gone, and its record alone would hide them. If a
    rollup can't be read then, the partitions stay until the next run, and the run ends with an error that says so.
  - The look goes by the newest version, whichever one the run began with: an older one doesn't show what was dropped
    since. If a partition goes before the record is committed, the run looks again, up to four times.
  - The TypeScript writer doesn't look. Its drops begin no record on a table with rollups, and the next engine run finds
    them.
  - The record ends where the rollups' rows do, not where the next partition begins: after the partition of the newest
    bucket that has none, or after that bucket if it is wider. What follows may be an outage, and its readings may still
    come. A drop ended after the start of each rollup's newest such bucket, and not after the end of one that had all rows,
    so of the ends the record is the earliest one after the latest start. A bucket that the next partition cuts has rows
    from after the gap too. It counts if the bucket before it was dropped as well: retention goes from the oldest on.
  - It ends later if a commit in the table's history shows that a retention dropped partitions no refresh had seen. The
    rollups have no buckets of them, and a late reading makes none: its value alone would be wrong for the day. Once that
    commit has expired, nothing shows it, and such a reading makes a bucket.
  - A refresh that meets a late reading before there is a record looks for partitions dropped after it, in all rollups of
    the table and before the first of them is refreshed, and records them. If the reading is older than the retention, it
    takes the reading's own partition for dropped as well when it has no older file.
  - **Late readings begin a dropped partition again** (#370), and it looks like any other then. The age of files doesn't
    tell, since compaction and other programs put old rows into new files. Two other things do:
    - **The insertion times.** Retention only drops partitions that have ended, the oldest first. So one that has a row
      from before its end was never dropped, and none after it was. The bounds in the lists of files are enough to see
      that, and in a table that gets its readings as they are measured, it goes for the first partition already. A table
      from before 0.5 has no insertion times, and one that history was loaded into has late ones.
    - **The counts.** For the partitions that this leaves, the look compares the rollups' counts with the rows. If a
      rollup counts more than the partition has, that one was dropped. For buckets wider than a partition, it compares
      the rows of the whole bucket, and for one that reaches into the next partition as well. Of a partition that a
      bucket only has a part of, as with buckets of 36 hours, or of a week in partitions of a month, only the rows with a
      time in the bucket count. A `count` of a column that can be null is also compared with the values there, by the
      null counts in the lists of files. Without a `count` in the rollup, each of its rows stands for one. Copies of a
      reading count once in a rollup. Where files can have some, by their bounds and footers, or have times in the bucket
      and outside of it, and that makes the difference, the look reads the partition's times, too: once for each part.
  - If the first of these partitions has all its rows, and no missing one shows a drop, there was none: retention drops
    the oldest first. So the look reads the counts of that one first, and the others only if rows are missing there.
    Then, the drop reached to the newest with fewer rows than the rollup counts, those without any row included. A table
    has its record after that, so none pays twice. One that gets no record (below) reads the counts of one partition for
    each rollup, in each run with a late reading for a partition like these.
  - Rows that another program deleted look the same in those partitions. The snapshots that are still there can tell: if
    the readings from just before one of that program's commits, together with those that are there now, are as many as
    the rollup counts, and none of the commits that took files out of the partition can be a drop, it isn't taken for
    dropped.
    - So it doesn't matter how many rows went, which would be hard to say: rows can have copies, a program can write
      files anew without them, and delete files take effect in a compaction that says it changes no row.
    - The readings that are there now count, too, because 0.7.0 leaves the bucket of a device that has no row any more,
      and computes the others again. So a rollup can count the deleted readings of one device, and later ones of
      another.
    - Going by each device on its own would be more exact: in the model below, it loses 4 partitions where this rule
      loses 15. It needs the counts of each device from the rollup and from the files, so it isn't built.
    - A commit from before the rollup's last refresh counts, too, since 0.7.0 doesn't notice that rows are gone. Only
      files from up to that refresh count as those of the partition, since the rollup has no others.
    - A commit can be a drop by 0.7.0 if it says that it only deletes, unless one of three things shows another program.
      It has an entry that Iceberg's libraries write and Timelake doesn't. It lost the last-value index, which 0.7.0
      keeps. Or it left a file that is as old as one it took, by their sequence numbers, in the same partition or an
      older one. A drop takes all files that are there when it begins, but if another commit comes first, it leaves that
      one's. Many tables have no index to lose: compaction by the shared writer of 0.7.0 loses it, and later appends make
      no new one.
    - A snapshot whose list of manifests is gone, or a data file that only it has, tells nothing.
    - The look reads the manifest list of each snapshot back to the oldest such commit, and each manifest once. Without
      a commit of another program that can have taken rows out, it reads nothing.
  - If no snapshot tells, as after they have expired, or if a delete took out all files of the partition and of older
    ones in a table without a last-value index, the partition counts as dropped. No row is lost then: queries on
    the raw table read its rows, which is right in both cases, and the bucket stays as it was, so late readings aren't
    in it. The report of the maintenance that wrote the record names each such partition
    (`partitions_taken_for_dropped`), and creating the rollup again gives it buckets without the deleted rows. A value
    that a newer copy of its reading doesn't have looks like a deleted one, too, if compaction merged the two before the
    rollup's refresh.
  - `timelake upgrade` writes the record as a step of its own, before the steps that change data. If it stops halfway,
    the next run finds it done. Its report says what the record holds, which can be more than the plan of a dry run said.
  - Queries compare no counts. So until the first maintenance or upgrade, a query on the raw table counts what a rollup
    still has of a dropped partition that 0.7.0 refreshed with late readings: its other buckets, and the rows of devices
    that have no reading in the refreshed bucket any more.
  - So these cases are left, each until there is a record, while the retention has been made longer or removed. In the
    first five, a late reading replaces a bucket in a rollup, and for buckets narrower than a partition, queries on the
    raw table count what the rollup still has of that partition:
    - Rows arrived late for the first partition that 0.7.0 dropped, or for one from before all others, such as a reading
      of a device with a wrong clock, and 0.7.0 refreshed the rollup with them. The rollup counts no more rows there than
      there are. So nothing seems to be dropped, unless a partition is missing.
    - At least as many rows arrived since the last refresh as were dropped, for the last partition that 0.7.0 dropped, or
      for the rest of its bucket if buckets are longer. The record ends before it.
    - Another program deleted late readings of a partition that 0.7.0 had dropped, at least as many as the rollup counts,
      and the drop's snapshot has expired. Then the partition seems to have been whole before that delete.
    - Another program deleted a part of a partition, and that delete was rolled back after 0.7.0 had planned to drop the
      partition, and before its commit. The files that came back are left, and look like ones that a delete didn't take.
    - No rollup has a `count(*)`, and a few rows arrived late for the first partition that was dropped. They are as many
      as the rollup shows: one for each of its rows, or the values that it counts of a column that is often null.
    - The other way round, readings stay out of the rollups that could take them: an outage began right after the
      dropped partitions and reached into the next bucket of a rollup wider than a partition. That bucket counts as cut, so
      the record ends with the outage. Or a table only has rollups with buckets wider than a partition: if the drop ended
      inside of one, the record ends with that bucket, or with the first row after it that came in time.
  - In a model of 54,000 random histories of 0.7.0 followed by this version, with 12 readings a day and one to four late
    ones, refreshes took readings of dropped partitions out of a rollup in 813 without this look, and in 49 with it.
  - The rule for deletes has a model of its own, `crates/timelake/src/rollup/histories.rs`: random histories of one or
    two old days in one bucket, with two devices, late readings, copies, deletes, files written anew, expiry, and
    refreshes, compactions, and drops by 0.7.0, some of them with late readings committed meanwhile. Of 300,000, 66,658
    had readings that 0.7.0 had dropped and that only the rollup had left. The rule took 3 of them for ones with
    deletes, all by the third case above. It would be 493 if any file left behind showed another program. In 94,360,
    nothing was dropped, but the rollup had deleted readings. It took 19,601 of them for ones with drops. The tests run
    histories of each kind through the engine, which has to decide as the model does, and as many that end with a drop
    that up to five other commits came before. In 100,000 histories, no drop counts as made by another program because of
    the files that it left. CI runs a few of them, and a weekly job 20 of each kind.
  - A table gets its record with its first rollup: nothing was dropped that a rollup has. Only until a table with rollups
    from 0.7.0 or older has one are late readings that compaction merged with older rows left out of buckets past the
    retention, and counted in `rows_skipped`.
  - A bucket wider than a partition can also begin with one that no row was ever in, such as the week in which a table
    was created. Routing and a refresh for a reading older than the retention take it for dropped until there is a
    record. The look compares the rows, and records that nothing was dropped.
  - There is no record if a file is in no partition, if a rollup can't be read or is out of use, or if the raw table
    went back from what a rollup reflects, and nothing else shows a drop. A rollup that is out of use can be rolled back
    to a version that isn't, and is to be looked at then. The next maintenance or refresh looks again then.
  - A drop by 0.7.0 or older after the record, beside a newer release, isn't noticed. A late reading for that time
    replaces the bucket.
  - For the same reason, compaction leaves partitions past the retention as they are. Merging them would be wasted work
    anyway. One that stays for a rollup keeps its small files until the rollup has their rows.
- **Settings that can't work are refused.** The raw table's retention has to cover the time from the end of a bucket's
  first partition to the refresh after the bucket's end: the refresh interval, plus the bucket without that partition
  for buckets longer than one. If neither divides the other, as with 7-hour buckets and day partitions, it has to cover
  the whole bucket and the refresh interval. It is checked when the rollup is created, and when the retention or the
  interval changes.
- Two refreshes at once are safe: one commits only while the record is the one it started from. The one that is too late
  begins again at the new record, with the raw table as it is then, which may have been rolled back in between. The
  other one has done the work up to its own version of the raw table, so usually little is left.
- **Rows that are gone** (#374). Added rows show by their files. Rows that another program deleted or overwrote don't:
  the files that are left can all be older than the last refresh, so the rollup looked up to date, and queries on the raw
  table counted those rows. Row-level deletes and erasure ([spec 17](0017-deletes.md), [spec 18](0018-gdpr-erasure.md))
  need the same three things: to notice it, to leave the rollup alone until a refresh, and to replace buckets.
  - **The snapshots tell.** An `append` or a `replace` takes no row away. An `overwrite` does, and so does a `delete`, but
    for the one that Timelake's retention commits. That one is told by its summary: every release since 0.8 writes an entry
    of its own into each, and older ones carry over the last-value index. If there is neither, and the snapshot before
    had no index, nothing tells. Then it counts from the first partition that was left: one with a file as old as those
    that went, since late ones can come in while 0.7.0 drops partitions. An operation that isn't known counts as a
    change. Row counts say nothing: an overwritten value doesn't change them.
  - **Which time:** that of the files the snapshot added and removed, by their time bounds, else by their partition, and
    for files with deletes that of the partition. If one of them has neither, any time can have changed. The same goes
    for an expired `delete` that can have been a drop by 0.7.0: what it dropped isn't recorded.
  - **After expiry, the table's `timelake.changed-rows` tells.** Expiry writes it in the commit that removes the
    snapshots, in both writers and by the same function: for each such commit its sequence number and the times of its
    files (one for files whose times meet), up to which commit this goes, and that one's snapshot. It reads the
    manifests of expired snapshots anyway, to find their files. Of more than 16 times, the oldest become one, with what
    is between them.
    - The record begins with the first rollup of a table, or with the first maintenance after an upgrade, before anything
      has expired. Otherwise the first gap wouldn't show.
    - It is a property and no entry in the snapshot summary, which each commit would have to carry over: other programs
      and older releases keep properties they don't know, and appends cost nothing.
    - An engine's expiry through the REST catalog ([spec 32](0032-rest-catalog.md)) gets the same record from the
      catalog.
    - If the oldest snapshot doesn't follow the record's end, another program expired some without the catalog, and what
      they did isn't known. That counts as a change of any time. The ids tell: the snapshot names the last recorded one
      as its parent. One that names none can be the table's first, which its sequence number (1) says. PyIceberg's
      expiry takes the parent's name out of the oldest snapshot that it leaves. Then there is a gap, unless the record
      began with that snapshot. What was recorded before a gap stays in the record.
    - The numbers of commits to branches, and of ones that were rolled back, are missing in the history. A rollup can
      reflect one of them, and the record then says that any time can have changed for it (`after`), but for no other.
    - After a rollback the record can name a commit that is no longer in the history. Its time is then computed again
      without need.
  - **Routing** uses no rollup that a change came after, whatever time it was: until the refresh, each query reads the
    raw rows. `EXPLAIN` then has a row `unused_rollups` with the reason, and `rollup.problem` in the rollup's `info`
    says the same. That costs no request. So a `delete` whose summary doesn't tell who made it counts here, too, until a
    refresh has looked at its files.
  - **A refresh replaces the buckets of that time.** The rollup's files with such buckets go, and new files come with the
    buckets computed from the raw table, and with the other buckets of the old files. It is one commit, an `overwrite`,
    with those of added rows and the record. A reader never sees both copies of a bucket or neither, nor a rollup of
    which one part is corrected and another isn't.
    - The commit brings the last-value index of the files that are there afterwards, since a series can have lost its
      newest bucket.
    - If another process compacts the rollup meanwhile, other files have to go. The refresh looks them up again and
      writes the buckets it keeps from them once more. What it computed stays right.
    - Retention of the raw table waits for it, as it does for rows that a rollup lacks.
  - **Buckets from before `timelake.dropped-before` stay,** also if some of the rows they are made from were deleted by
    another program: computed again, they would lose the rows that retention has dropped. A bucket that this time cuts
    stays as a whole, and queries on the raw table read its rows. Erasure will need more: see
    [spec 18](0018-gdpr-erasure.md).
  - **A refresh only takes out a bucket that it can't compute again if a record says that its rows were deleted.** If it
    isn't known what changed, everything is computed again, but for the times whose rows retention can have dropped
    without a record. Those are the oldest ones: partitions that are missing, and partitions that late readings have
    begun again, which have fewer rows than the rollup counts. Their time is recorded as dropped, and their buckets stay.
    Queries on the raw table are right in both cases, since they read its rows for that time.
    - Rows can be missing for another reason, and then the buckets are computed: compaction took out copies, a reading
      was written again, or a recorded commit deleted rows of that time. The count goes by distinct readings, and not by
      values, since a reading can be written again without one.
    - A retention takes all files of a partition, and the oldest partitions first. So a missing day in the middle was
      deleted if an older partition has a file from before all files of later times. If that file is also from before the
      rollup's last refresh, nothing was dropped since then from its partition on, and rows that are missing there were
      deleted. It has to be a file that a retention takes: it has bounds of its rows' times, and they are in the
      partition. Otherwise it shows nothing.
    - A record of a deletion doesn't explain why a whole partition is gone: rows of it can have been deleted, and the
      rest dropped later. So its buckets go only if all commits since the last refresh are known, and none of them can
      be such a retention.
    - If another program deleted the rows of the oldest partitions, and expired the snapshots that say so without the
      REST catalog, the buckets stay with the deleted rows. The report names the last such partition
      (`partitions_taken_for_dropped`), once, with the earlier ones that are there or that a record says rows were
      deleted from, and `info` on the rollup has the time up to which buckets stay (`kept_before_ms`). To compute them
      again, create the rollup again ([#575](https://github.com/polythings/timelake/issues/575): a way that keeps the
      buckets of other series). The same goes for a dropped day whose rows are all written again.
    - The same if it deleted whole files of the oldest partitions in a table without a last-value index, and newer files
      of them stay, also if the snapshots or the record tell of it: a retention of 0.7.0 can have done that. Corrections
      of these partitions since the last refresh are lost for the rollup then, too.
    - But that retention takes all files that its partitions have in the version it begins from, and fails if one of
      them is gone by its commit. So if a delete says nothing of who made it, and files stay before the end of the
      partitions it took files from, a refresh compares the versions back to the newest file that was deleted. If none
      of them had exactly the deleted files there, another program made the delete, and its rows count as changed (#763).
      If a snapshot in between has expired, the partitions count as dropped, as before. Only such a delete makes the
      refresh read the lists of earlier versions.
  - **From an earlier release.** 0.7.0 and older refresh a rollup as if no row had been deleted. A rollup without field
    ids (see below) was written by one of them last, so the first refresh looks at all changes that the snapshots and
    the record tell of, not only at those after the last refresh. For commits from before the record it compares counts:
    where the rollup's `count(*)` isn't the number of rows in the raw table's files, that time is computed again. It is a
    partition, or a bucket if that is wider. If neither divides the other, it is the shortest time that both divide, such
    as three days for buckets of 36 hours in partitions of a day. With partitions of a month and buckets that don't
    divide a day, there is none, and all buckets are computed again. That finds deleted rows, but not overwritten ones,
    and nothing if the rollup has no `count(*)`. Such a rollup keeps the rows, and one that is created from it gets them,
    so all of them have to be dropped before the first is created again, as the upgrade guide says. Rows that were written twice and not merged yet cost a computation
    without need. As long as 0.7.0 goes on writing to the rollup, each refresh looks again.
- If the recorded raw snapshot is no longer in the history of the raw table's current snapshot (a rollback past it),
  the rollup may hold rows the raw table no longer has. Routing skips it, and the next refresh replaces its buckets, in the
  same way as those of deleted rows, but of all time.
  - Buckets from before `timelake.dropped-before` stay (#307): the raw table can't give them again.
  - Without that record, all partitions past the retention count as dropped, since late readings can have begun them
    again. The age of their files doesn't tell: a table can have been empty when the late readings came, and compaction
    or another program can have written the files of all other partitions anew. So the buckets there keep rows that the
    rollback took out. Queries on the raw table don't use them, but one on the rollup shows them.
  - Without that record, and without a retention that tells where to look for a drop, buckets the raw table has no rows
    of are taken for rolled back, and go. That needs a table that 0.7.0 or earlier dropped partitions of, and whose
    retention was made longer or removed since. The same goes for partitions that 0.7.0 dropped after the record, or
    from a table with a file in no partition, where nothing tells which are missing. And for those that 0.7.0 dropped on
    another branch of the history: a rollback brought them back, the rollup was created, and the table is set to a
    snapshot from after the drop.
  - `timelake.dropped-before` only moves forward, also when a rollback brings dropped partitions back: the metadata
    doesn't tell which of them an earlier drop had taken for good. The buckets of that time stay as they are, and late
    readings for it aren't added to them. They count in `rows_skipped`, and raw queries for that time read the raw table.
- **A rollup that another program wrote to last** (#409) has no record of what it reflects: programs other than Timelake
  leave it out of their summaries, as Spark's `rewrite_data_files` does. A refresh starts it over, as after a rollback,
  and until then no query uses it.
  - But a rollback is rare, and such a compaction can come every night. So it is started over only if
    `timelake.dropped-before` has every drop since the rollup was created. A rollup has a property for that,
    `timelake.rollup-created-after`: the sequence number of the raw table's snapshot when it was created. Other programs
    keep it, as they lose only what is in summaries. If the raw table's `timelake.by-field-id-after` isn't higher, this
    version made all commits since then that did more than add rows, and it records what it drops.
  - A drop has no record in one case: the shared writer made it on a table with rollups and without a record. It leaves
    the first one to the engine, since an earlier release can have dropped partitions, too, and it doesn't look for
    those. A record that begins later goes by the rollups that can be used, and one that is out of use can be the only
    one with the dropped rows. So a rollup gets `timelake.rollup-created-after` only if there was a record when it was
    created. The first rollup of a table begins it. With others from an earlier release, `CREATE` looks for what was
    dropped, as a refresh does. If that can't be told, because the others are out of use, the new rollup goes without
    the property, and is never started over after another program wrote to it.
  - `timelake rollback` can set a table to any snapshot, also to one that isn't behind the current one. Then "created
    after the drop" doesn't mean that the rollup never had those rows. So the number counts only if
    `timelake.rolled-back` doesn't have it. And a refresh that reads an older snapshot than the one with that number
    lowers the number to it first. That is a commit of its own, which changes only this property and adds no snapshot.
    It only comes after the raw table was set to a snapshot from before the rollup was created.
  - Otherwise nothing is deleted, and the rollup is out of use until it is created again, or rolled back to its version
    from before the other program. Until then, retention drops no partition of the raw table, and the first look for a
    record goes by the other rollups alone. The error and `rollup.problem` say why. That goes for all rollups that 0.7.0
    or older created, and for all whose raw table another program has compacted since. The alternative, to compute what
    there is and leave the rest, is what 0.7.0 does: rows that were rolled back stay, and late readings replace buckets
    of dropped partitions, both without a word.
  - Why not to tell from the raw table whether partitions are missing (#409): some buckets are lost then
    ([decision 21](decisions/0021-rollup-out-of-use.md)).
- **A raw table that is dropped and created again under its name** (#427) isn't the one that the rollup has rows of. Its
  snapshots and sequence numbers say nothing about the rollup, and a refresh took the old rows for rolled back and deleted
  them. Dropping the raw table leaves its rollups in place, for the history they have. So a rollup has the raw table's
  UUID (`timelake.rollup-source-uuid`), as a property, since other programs keep those. If the table has another UUID, a
  refresh fails, and the rollup is out of use until it is created again.
  - A rollup from 0.7.0 or older gets the property with its first refresh, in a commit of its own. Until then, the raw
    table's list of its rollups tells: a new table doesn't have this one on it.
- **Columns that are others now** (#292). A definition names columns, and Iceberg tells them apart by field id: another
  program can rename a column, or swap two names. So a refresh records the ids behind the names in the snapshot summary,
  next to `timelake.rollup-source-snapshot`, in the form of `timelake.key-field-ids` ([spec 4](0004-table-contract.md)):
  `timelake.rollup-field-ids = {"source":{"series-key":[2],"time-column":1,"aggregates":[4,null]},"rollup":{…}}`, for the
  raw table and for the rollup itself, with `null` for `count(*)`. When a name stands for another id, or for none, no
  query is routed to the rollup and a refresh fails. Its error names the column, as does `rollup.problem` in the
  rollup's `info`. Changing the names back is one way out, creating the rollup again the other. The ids are those of the
  first refresh, not of `CREATE`: a rollup without rows has nothing of another column.
  - **Names that were changed back** can hide what 0.7.0 and older did in between, since they go by the names. Two things
    tell of their commits:
    - The ids are in the summary, not in a property, because those versions carry over the two `rollup-source` keys and
      nothing else. A rollup without ids was written by one of them last. Its refresh can have read the wrong column, or
      nulls for a name that a file doesn't have. So the rollup counts only if none of its columns, and of the raw
      table's key columns, had another name in any schema of the metadata, and no other column had theirs.
    - Every commit of a Timelake that goes by field ids carries `timelake.by-field-id-after` over to the new snapshot: the
      sequence number after which all commits did, or only added files. The first one after another kind of commit by
      another program starts it anew, with that one's number. So does the first one after an append whose predecessor has
      expired, or that has none although it isn't the first: Spark's `CREATE OR REPLACE TABLE` begins the history again,
      while the sequence numbers go on. If the raw table's is higher than `timelake.rollup-source-sequence`, a commit that may have gone by names
      came after the last refresh. A compaction by 0.7.0 of columns with swapped names swaps their values, and then a
      rollup that was right no longer has what the raw table has. So the rollup counts only if none of these columns
      ever shared a name with another one. A name that no other column had does no harm there: 0.5.0 to 0.7.0 refuse to
      compact a file with a column that the table doesn't have. A rollup that is started over anyway, after a rollback,
      doesn't go by this: it is computed again from the rows as they are, and what it keeps is from before.
  - None of the schemas may be missing from the metadata then. If the rollup counts, the next refresh records ids and
    source anew, even if it has nothing to compute.
  - The rollup isn't repaired by itself: nothing tells which buckets are wrong, and buckets of partitions that the raw
    table has dropped can't be computed again.
  - Commits of other programs count as going by names, though most go by field ids: their summaries don't say. On a
    table where two columns shared a name, such a commit puts the rollups on them out of use, if it does more than add
    files. The same goes for all columns once a program has removed an old schema from the metadata.
  - Until the rollup is created again, maintenance that refreshes it drops no partition: the new one needs the rows, also
    those that the old one had. Partitions go with `--no-rollups`, with the TypeScript writer, which doesn't refresh, and,
    if the rollup is only refreshed on request, with the maintenance after an append.
  - Columns that are added, moved, or in no definition change nothing.
- **A column with a wider type.** Iceberg lets a program make `long` of an `int`, `double` of a `float`, and give a
  decimal more digits, without touching the files. If that was done to a column of the raw table, the rollup's columns
  of it can't take every value any more. So the next refresh compares the types it computes with those of the rollup, and
  gives the rollup's columns the wider ones in a commit of its own, before it writes.
- **Rollbacks are written down** (#334). The walk back from the current snapshot ends where expiry has removed one, and
  then nothing tells whether the recorded snapshot was before that or was rolled back. So `timelake.rolled-back` has the
  sequence numbers that rollbacks took out of the history, as ranges, such as `9-10`.
  - `rollback` writes them, and so does expiry, in both writers and by the same function. Expiry finds what other
    programs and older releases rolled back: numbers between a snapshot of the history and its parent, if one of those
    snapshots was the current one. Commits to branches were not, and don't count. The record of `rollback` is for expiry
    by a program that writes none.
  - A program that replaces all rows can leave a current snapshot without a parent. An expiry by PyIceberg leaves the
    same, since it takes away the name of a parent that has expired. If all snapshots since an earlier current one are
    still there, none of them was the parent, so everything before is out of the history. If one is missing, nothing
    tells which it was. For a rollup that is a gap in the record: everything is computed again, but for what retention can
    have dropped. For batches it counts as a replacement: one that is sent again is written, since copies can be removed,
    and lost rows can't come back.
  - A rollback to a snapshot that an earlier one took out brings that and its ancestors back, so their numbers go from
    the record. For ancestors that have expired this can't be told, and they stay: a rollup that reflects one is
    computed again without need, but for the buckets from before `timelake.dropped-before`.
  - It is written whether or not the table lists rollups. One that isn't in the list, since its creation was stopped, can
    be added later. With a condition, a rollback and an expiry in between would leave no trace.
  - A rollback adds a few bytes. Ranges that meet become one; none is ever dropped, since expiry would need a request
    for each rollup to know what they reflect.
  - Not covered: a rollback and the expiry after it that are both by other programs or older releases.

**Routing.** The Timelake reader answers `SELECT … GROUP BY time_bucket(w, time), keys…` on a raw table from a
rollup when the grouping is the rollup's (same width, same key columns), every aggregate is one the rollup stores,
and the filters are on the time column (comparisons with constants, `now()` included) or on the grouping columns.
Grouping columns may be filtered by another table (`tag IN (SELECT tag FROM tags WHERE line = 'L0002')`, which
DataFusion plans as a semi-join): the rollup's rows go through the same semi-join (built 2026-10-20). IIoT small,
daily statistics for the tags of one line from an hourly rollup: 551 → 37 ms.
The answer is exact, not a stale rollup:
- Buckets that are inside the query's time range, unchanged since the refresh, and complete in both tables come from the
  rollup. Where the raw table has no partition any more, the rollup's history is filtered out of the answer; where the
  rollup has none, or has lost the raw table the start of a bucket wider than a partition, the raw table answers.
- Every other row (the changed buckets, the partial buckets at the edges of the time range) is aggregated from the raw
  table as usual. The two parts share no bucket, so they are combined with `UNION ALL`.
- `timelake.rollup-routing` (table and session; default on) turns it off; the session's value overrides the table's.
  A table read without dedup (`read-dedup` off, the table's or the session's) is not routed, since rollups count each
  reading once.

**Not in the first version:** rollups of rollups, aggregates that need stored state (percentiles, time-weighted
averages), answering a coarser query (hourly from minutes) or fewer keys from a rollup, calendar buckets (months),
filters in the definition, routing in plain DuckDB, and recomputing buckets after a delete ([spec 17](0017-deletes.md)).

#### Coarser queries (built 2026-10-18)
Routing also answers a query whose bucket is a whole multiple of the rollup's and whose keys are a subset of the
rollup's. The rollup's rows in the query's buckets are aggregated again: `count` and `sum` by `sum`, `min` and `max` by
themselves, `first_value` and `last_value` ordered by the bucket, and `avg` as `sum(sum) / sum(count)`, or
`sum(avg × count) / sum(count)` when the rollup stores the average and a count of the column (`count(*)` where the
column can't be null). A query bucket comes from the rollup only if every rollup bucket in it is unchanged since the
refresh; the rest come from the raw table as before. A query at the rollup's own width and keys reads its rows as
they are. Measured on IIoT small (30 days, 1,000 tags, 1-minute rollup of 30 M rows): daily statistics per tag 2.07 →
0.25 s, 6-hourly totals over all tags 1.10 → 0.11 s, hourly for 20 tags 144 → 66 ms; answers equal the raw table's
to floating-point rounding (relative difference at most 9 × 10⁻¹³).

A key that a filter holds to one value (`device = 3`, but not a floating-point one, of which 0.0 and -0.0 are equal)
counts as one that the query groups by.

`first_value` and `last_value` need all of the rollup's keys in the query. With fewer, rows of several series share a
bucket, and nothing tells which series read first or last in it. `m4` has the times of its points, so it merges over
series, too. A rollup that stored the time of its first and last reading could answer them (#616).

**Rollups of rollups** come from the same routing: every rollup is defined on the raw table, and its refresh query
(a `GROUP BY time_bucket` over the changed buckets) is routed like any query to the table's other rollups, leaving out
the one being refreshed. Refreshes go from the narrowest bucket to the widest, so a daily rollup is computed from an
up-to-date hourly or minute one. IIoT small: creating a daily rollup 5.2 s from the raw table, 1.8 s with a 1-minute
rollup. A rollup isn't computed from one that can have rows from before the record of changed rows (above), as after an
upgrade from 0.7.0: it would keep them, since only the other one's next refresh looks for them.

All rollups of a run read the version of the raw table that the run began with, and which buckets of a narrower one are
right is worked out for that version, whatever has been committed since (#746). In 0.7.0, it was worked out for the
newest version: with an append between two rollups, the next one read the raw rows. A refresh that reaches the goal of an
earlier one, or loses its commit to another process, goes on with that version, too. It takes a newer one if the raw table
was rolled back behind it, or if the other process left buckets of newer rows. A rollup that reflects a
newer version than the one read answers nothing, so a session that keeps a version longer reads the raw rows.
Seven rollups of a day with 36 million rows, refreshed while a writer appended each second: 1.35 s instead of 1.87 s, and
153 requests instead of 172. The refreshes after it, of few new rows, took the same
([runs](../bench/results/experiments/2026-12-30/rollup-levels/README.md)).

#### Time ranges without a bucket, and which rollup (built 2026-10-19)

A query grouped by some of a rollup's key columns and by no `time_bucket`, over a time range, is rewritten as the same
query per bucket of a rollup's width, with its aggregates in mergeable form (`count`, `sum`, `min`, `max`; `avg` as
`sum` and `count`; `m4`; the signal and gap aggregates as their states, `time_weighted_state` and `gap_state`), routed
as a bucketed query, and merged once more by the query's keys. At a rollup's own width and keys, stored states are
read as they are, not merged per bucket (30 M one-row groups took 16 s). A rollup may also store
`time_weighted_state` and `gap_state` directly. IIoT small, an hourly rollup, 30 days per tag: statistics 1.75 s →
55 ms, gaps 1.34 s → 44 ms, time-weighted means 1.50 s → 0.15 s; a day of statistics 93 → 39 ms. Same answers up to
the rounding of sums.

**Which rollup:** the widest that answers (fewest rows), then the next. A rollup answers from stored signal states
only where it holds at least 32 raw rows per row on average, and from `m4` points or gap runs at 4: merging an 80-byte
state costs about 25–50 readings. Measured on IIoT small: daily time-weighted means from a 1-minute rollup (12 readings
a row) 3.6 s against 2.0 s from the readings (the coarser routing of 0.7.0 did this), daily averages from it 0.29 s
against 1.9 s, gaps over 30 days 0.24 s against 1.2 s. The counts come from both tables' live files.

**Gaps:** `gap_count` and `gap_seconds` are stored as their state for one threshold, named with it
(`gap_count:300s`), which answers both at that threshold. Default output names now replace `:` with `_`
(`integral_linear_value`, `gap_count_300s`).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D33 | A reading for a bucket that the raw table's retention has dropped rows of is **left out and counted**, not merged into the stored bucket: `count`, `sum`, and `avg` could count it twice, and a stored bucket never gets worse. | Accepted |

## Open questions and issues

- [#136](https://github.com/polythings/timelake/issues/136) Rollups: what the first versions leave out
- [#616](https://github.com/polythings/timelake/issues/616) Rollups: store the time of a bucket's first and last value, to answer them over several series

## History

- 2026-10-16: first version built (P7)
- 2026-10-18: coarser queries, fewer keys, rollups of rollups
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 21; specs regrouped one per feature, with milestones on the roadmap.
- 2026-10-19: time ranges without a bucket, the widest rollup first, readings per row for states, gap states.
- 2026-10-20: grouping columns filtered by another table (`IN (SELECT …)`) route too.
- 2026-10-21: `rollup-routing` and `read-dedup` resolve as other settings do (the session's value, else the table's).
- 2026-12-23: settled where definitions live (#108): in table properties, read and changed through the REST catalog when
  one is used ([spec 32](0032-rest-catalog.md), D32).
- 2026-12-23: the commit in which retention drops partitions records up to where, and a refresh leaves the buckets before
  that alone (#282); leaving late readings out is decision D33. Routing takes from the lists of files which rows are gone
  (#283), whatever dropped them. Maintenance refreshes rollups before retention. A retention too short for a rollup is
  refused (#15). Issue 15 asked for recomputed buckets to overwrite the old ones in one commit; they are appended
  instead, and dedup on read keeps the newest copy.
- 2026-12-24: a rollback of the raw table leaves its rollups the buckets the raw table has dropped rows of (#307).
- 2026-12-24: a rollup records the field ids of the columns it names, and isn't used once they are other columns, or may
  have been in between (#292).
- 2026-12-24: rollbacks are recorded, so that rollups notice them after expiry (#334).
- 2026-12-24: the first record sees partitions that were dropped and have late rows again, by what rollups count, and
  `timelake upgrade` writes it (#370).
- 2026-12-24: rows that another program deleted or overwrote leave the rollups: routing doesn't use one until its next
  refresh, which replaces the buckets. Expiry records what the snapshots tell (#374). A refresh is one commit, so that one
  that stops leaves nothing (#405). With that, all three rules of #15 hold.
- 2026-12-25: a refresh gives a rollup's columns the wider types that the raw table's got (#522).
- 2026-12-26: `first_value` and `last_value` are only answered with all of the rollup's keys. In 0.7.0, over several
  series, they could come from the wrong one.
- 2026-12-26: a refresh computes only the series that changed, in the buckets in which they did (#638); settings
  `rollup-refresh-by` and `rollup-skip-equal-rows`.
- 2026-12-26: a refresh of several rollups computes the wider ones from the narrower ones also while rows come in (#746).
- 2026-12-30: a refresh takes steps, goes on where it was stopped, and keeps to a memory limit; after an append it has a
  limit (#679).
- 2026-12-31: a delete that doesn't say who made it only counts as a retention of 0.7.0 if that could have made it.
  Before, corrections of earlier days were lost with it (#763).
- 2026-12-31: the raw table lists a rollup before it is computed, so a creation that was stopped is finished by the next
  refresh, and is named until then. `WITH NO DATA` leaves the computing to maintenance (#777).
- 2027-01-01: a refresh reads each file once, whatever its memory limit: steps and queries end between files, and the
  series of a partition are taken in ranges
  ([decision 79](decisions/0079-refreshes-read-files-once.md)).
- 2027-01-02: a refresh whose temporary disk is full tries smaller queries, as one without memory does, and the error says
  which of them ran out (#792).
- 2027-01-02: with a limit, the narrower rollups come before the one that has waited longest, and one that failed or
  was killed twice in a row comes last. A rollup that goes on with an earlier refresh stays at the version that the run began with
  ([decision 89](decisions/0089-narrower-rollups-first.md), #808).
