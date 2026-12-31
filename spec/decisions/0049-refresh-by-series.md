---
number: 49
title: A refresh computes only the series that changed
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [27]
issues: [638]
---

# 49. A refresh computes only the series that changed

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [27](../0027-rollups.md)

## Question

One late reading made a refresh compute all series again, in every bucket between the oldest and the newest row of its
file. How does a refresh find the series and buckets that did change, and is it worth looking?

## Options

- **Read the keys and times of the new rows, from the files as they were appended.** If a compaction merged them, its
  snapshot says which files it took, back to those that are new. Files that another program wrote again are compared with
  those they replaced.
- **By the time of files,** as in 0.7.0: all series between the oldest and the newest row of each new file.
- **A record in each commit** of its series and buckets.
- **An index of the series in each file,** with the first and last time of each, or the bounds that files have anyway.
- **The insertion time of rows:** those later than the last refresh are new.
- **Only live files:** without going back to the files before a compaction.
- **Add the new rows to the stored values** instead of computing them again. Not measured.

For what is written: all rows that were computed, or only those that differ from the stored ones.

## Measurements

**Setup:** 2026-12-26, c8gd.2xlarge (8 cores), S3 in the same region, made-up readings: 21.6 million rows of 10,000
series, and 14.4 million of 100,000. Seconds are the sum of three rollups (1 minute, 1 hour, 1 day).

**What was built:** the median of three runs, in changing order. All results were right.

| | 10,000 series: by time | `auto` | 100,000 series: by time | `auto` |
|---|---:|---:|---:|---:|
| Nothing late | 0.57 s | 0.59 s | 0.78 s | 0.70 s |
| 2% late by up to 6 hours | 1.42 s | 0.79 s | 1.98 s | 0.83 s |
| 20% late by up to 6 hours | 1.37 s | 0.83 s | 1.98 s | 0.84 s |
| 2% late, compacted before the refresh | 2.36 s | 0.64 s | 2.97 s | 0.79 s |
| 50 new devices, over the whole time | 18.28 s | 2.14 s | 11.35 s | 1.67 s |
| no refresh for a day, snapshots expired | 22.76 s | 5.97 s | 23.24 s | 10.03 s |
| an hour of readings sent twice | 0.86 s | 0.86 s | 1.23 s | 1.30 s |

**Where finding out can cost more than it saves:** in each minute of an hour, some of the series have a late reading. 2%
of 100,000 are few enough to compute them alone. The others are close to a quarter: of the rows, of the series, or both.

| | By time | `auto` | Rows by time | Rows with `auto` |
|---|---:|---:|---:|---:|
| 10,000 series, 25% of them late | 0.86 s | 0.95 s | 620,000 | 620,000 |
| 10,000 series, 40% late | 0.82 s | 0.87 s | 620,000 | 620,000 |
| 100,000 series, 2% late | 1.31 s | 1.44 s | 908,363 | 320,202 |
| 100,000 series, 30% late | 1.63 s | 1.81 s | 2,421,121 | 2,421,121 |

The limit was: no more than 10% or 0.2 s longer than by time, whichever is more. The largest
differences are 0.18 s (11%) with 30% of 100,000 series late, and, in an earlier run of the same code, 1.30 to 1.47 s
(13%) with 2% of them late.

**Another program deleted a device,** and wrote all files again without it. Nine runs of each way (median, and the
shortest and longest):

| | By time | Comparing the files, by series |
|---|---:|---:|
| 10,000 series | 10.60 s (9.34 to 11.37) | 7.39 s (7.29 to 7.59) |
| 100,000 series | 7.01 s (6.38 to 9.01) | 8.38 s (8.16 to 8.54) |

By series, no row was computed, but the refresh read four times as much, and wrote only a tenth less. With 100,000
series that is over the limit, so `auto` goes by time here.

**Memory of what changed,** with one key and one range for each series (MB):

| Series | 250,000 | 500,000 | 1 million | 4 million |
|---|---:|---:|---:|---:|
| without a limit | 131 | 258 | 511 | 1,897 |
| at most 64 MB for the list | 131 | 258 | 173 | 178 |

The refresh has up to three such lists for a moment, so the process needs more than 64 MB. Without the list of series,
whole buckets are computed.

**The peak of memory of the whole process,** when 2% of the readings of a minute are up to 6 hours late, from any of the
series. The table has 48 million readings in 8 hours. Three runs, each in a process of its own (the highest peak, and the
median time of the three rollups together):

| | By time | `auto` |
|---|---:|---:|
| 100,000 series, peak | 3,608 MB | 972 MB |
| 100,000 series, time | 13.67 s | 2.51 s |
| 1 million series, peak | 3,499 MB | 1,252 MB |
| 1 million series, time | 21.05 s | 3.30 s |

By time, the times include merging the 35 files that the refresh writes. One of the runs by time with 1 million series
took 45 s, for a reason that we don't know.

**A new hour in 2,000 files** of 300 or 3,000 rows, not compacted, took about as long and as much memory by time as with
`auto`: medians of 2.6 to 4.6 s, and a peak of at most 1.11 GB for the whole process.

These peaks were measured on 2026-12-30, before the check of the result. An earlier version of this record said 1.83 GB
for the 2,000 files, which could include the check. So can the column `MB` in the raw files of 2026-12-26.

**What was tried first:** a prototype with all options as switches. One run for each number, and two for "by time". It
failed 13 of the rollup tests, so these numbers compare ideas.

| | By time | New rows, as appended | Record in each commit |
|---|---:|---:|---:|
| 10,000 series, nothing late | 0.67, 0.70 s | 0.72 s | 0.64 s |
| 2% late by up to 6 hours | 3.17, 3.19 s | 0.93 s | 0.94 s |
| rows written for that | 3,659,628 | 29,994 | 29,994 |
| 2% late, compacted before the refresh | 8.35, 8.13 s | 0.80 s | 0.78 s |
| 50 new devices, over the whole time | 18.79, 19.19 s | 2.40 s | 2.53 s |
| an hour of readings sent twice | 0.97, 1.01 s | 1.38 s | 1.41 s |
| 100,000 series, nothing late | 0.85, 0.91 s | 0.80 s | 0.90 s |
| 2% late by up to 6 hours | 2.17, 2.19 s | 0.99 s | 0.93 s |
| 2% late, compacted before the refresh | 3.28, 3.08 s | 1.00 s | 0.89 s |
| 50 new devices, over the whole time | 13.29, 12.83 s | 1.79 s | 1.95 s |

- **Only live files:** 12.84 s after a compaction with 10,000 series, and 15.80 s with 100,000. The merged file has mostly
  old rows, and they all count as new.
- **An index in each file:** 14,649 rows written where 3,220 were needed (1,000 series, 2% late), and no faster.
- **Many series changed:** with 10%, 25%, and 100% of 10,000 series in each minute of an hour, the rollup of 1 minute took
  0.40, 0.58, and 1.51 s by series, and 0.46, 0.49, and 0.48 s by time.
- **Only rows that differ:** 0.05 to 0.9 s more for the three. After the hour sent twice, 6 rows were written instead of
  620,000.

**Raw results:** [`experiments/2026-12-26/refresh-by-series`](../../bench/results/experiments/2026-12-26/refresh-by-series/README.md).

**To repeat it,** the ways that were built (`crates/timelake/src/rollup/refresh_costs.rs`), with `PLACE` a folder on S3:

```bash
measure() { cargo test --release -p timelake --lib rollup::refresh_costs -- --ignored --nocapture; }
export PLACE=s3://bucket/folder RUNS=3 WAYS=time,auto
SERIES=10000 EVERY=60 HOURS=36 \
  SCENARIOS=now,late,late20,late-merged,copies,share25,share40,machine,delete,expired measure
SERIES=100000 EVERY=600 HOURS=24 \
  SCENARIOS=now,late,late20,late-merged,copies,share2,share30,machine,delete,expired measure
SERIES=10000 EVERY=60 HOURS=6 SCENARIOS=files2000,mixed2000 measure
SERIES=10000 EVERY=6 HOURS=1 SCENARIOS=files2000,mixed2000 measure
```

For the peaks of memory, `TABLE=name` keeps the table. `RUNS=0` creates it for one scenario (`spread`, `files2000`, or
`mixed2000`), and then each run with `RUNS=1`, `CHECK=0`, and one way in `WAYS` is a process of its own. The sizes for
`spread` were `SERIES=100000 EVERY=60 HOURS=8` and `SERIES=1000000 EVERY=600 HOURS=8`.

For `delete`, `RUNS=9`. `series` in `WAYS` still compares the files then. The other ways were switches of the prototype.
Its last state isn't kept, so its measurements can't be repeated from its code. Where both cover the same case, the
numbers of what was built replace them.

## Decision

A refresh reads the keys and times of the new rows, from the files as they were appended, and computes the series that
changed in the buckets in which they did. With 2% late rows, that takes 40 to 60% of the time, and
writes a hundredth of the rows. From a quarter of the series on, a whole bucket is computed. `rollup-refresh-by` =
`time` is the old way.

**When whole buckets are computed.** The refresh decides that twice, for each time by itself:

1. **Before it reads anything,** by the number of rows and the times of files, which the table's metadata has. If at
   least a quarter of the rows in the buckets of a new file are new, all series of these buckets are computed, and the
   file isn't read. That is so for readings that come in order, for an hour that is sent twice, and for a merged file
   whose snapshots have expired: nothing tells which of its rows are new, so all count.
2. **After it read the keys and times** of the other files: if at least a quarter of the series changed in a bucket.
   Beside such a bucket, an eighth is enough. Otherwise, whole buckets and buckets with some series alternate by chance
   where the share is close to a quarter, and each run of them is a query of its own.

**Deletes by another program** are decided before that, for each commit. If it left fewer rows than it took, and the files
that it took had at least a quarter of the rows of their buckets, these buckets are computed whole. Comparing pays if a
commit left as many rows, as a correction does: the refresh then writes only what changed. For a delete it has to write
the rollup's files for that time again anyway, since a bucket can only leave the rollup with its file. In the table
above, the slower way took 20% longer with 100,000 series, and 43% longer with 10,000: `auto` gives that up.

**What a wrong decision costs** in the other two:

- **Wrong for whole buckets:** few series have most of the new rows, such as one device that sends far more often than
  others. The refresh then computes at most about four rows for each new one, which is never more than by time.
- **Wrong for reading:** many series changed, with few rows each. The refresh reads keys and times of the new files for
  nothing, and then computes whole buckets.
- Rows count as spread evenly over the time of their file. A file with a few late rows among many has a long time, so
  its share is small, and it is read.

**What was turned down:**

- **No record in the commits.** It was no faster in any case that counts: the differences go both ways, and are as large
  as those between two runs of the same. It would make each commit larger, and other programs don't write it.
- **No index in the files.** It makes the refresh compute more, and is no faster.
- **Not by insertion time.** A slow writer can commit rows after a refresh whose insertion time is from before it. They
  would never get into the rollup.
- **Values are computed again, not added to.** A reading that is sent twice would count twice.
- **Writing only rows that differ** is a setting, off by default (`rollup-skip-equal-rows`).

**An hour sent twice counts as an hour of new rows.** So whole buckets are computed, without reading the copies first.

- **Finding out that nothing changed doesn't end it early.** The keys and times are the same for a copy and for a
  correction. Only the values tell, and to compare those, the stored readings of the same time have to be read, which is
  what computing the buckets does.
- **Copies that a batch id tells of** never get into the table, and cost a refresh nothing.

**Limits of memory:**

- What changed: 64 MB for a list, as above. Many separate times count, too: those next to each other become one.
- Comparing the files of a correction: 256 MB for the sums by series and bucket. With more, the buckets of the comparison
  get wider, up to one for each series. If there are still too many, whole buckets are computed.
- **No limit yet** for rows that are compared with the stored ones: with `rollup-skip-equal-rows`, or if rows can be gone
  from buckets. The refresh then reads the stored rows of a part, which is up to a day of all series, beside those that
  it computed. An estimate, not measured: that is fine for up to about 10,000 series in buckets of a minute (14.4
  million rows), or 600,000 in buckets of an hour.

## How sure we are

Medium. The gain with late rows is far above the noise in what was built. But the options that were turned down were only
compared in one run of a prototype.

**The results are checked** against buckets computed anew, in random histories
(`crates/timelake/src/rollup/series_histories.rs`): late rows, copies, loads of history, deletes and
corrections by another program, files that it only writes again, compaction, retention, expiry, rollbacks, and two
refreshes at once. What they and the other tests found, each with a test of its own by now:

- Buckets that only the counts of a rollup tell of, and files with deletes that were read as readings.
- Times: a table stores microseconds, and computed buckets are in nanoseconds.
- A file whose outdated buckets are taken out: its other buckets were written again too, beside the ones that were
  computed in the same commit. Two rows of one bucket, and the old one could win.
- Keys that are floats: `-0.0` and `0.0` are one series in `GROUP BY`, and were two here. A late reading of one would
  have computed the bucket without the rows of the other.
- Copies of a reading from two commits that another program writes again in one. No row is gone or new, but another
  copy can win from then on. That needs a table without an insertion time.

## What the measurements can't show

- **Deletes by another program in the options that were turned down.** The prototype had a mistake there.
- Rollups of many columns, wide keys, and buckets with few series.
- Stores with a longer way to them: finding the files from before a compaction takes a few more requests.
- What fewer rows save later, in the rollup's own compaction.
- Whether each row was right: the check compares the number of rows and sums over them.

## What would change our mind

- Tables whose snapshots often expire before the refresh. Then the files from before a compaction are gone, and a merged
  file counts as new with all its rows, and its buckets are computed whole. A record in each commit could outlast the
  files.
- A refresh in which reading keys and times takes longer than computing.
- Cheaper whole buckets, for instance fewer queries for many days at once: then the share of changed series from which on
  a whole bucket is computed goes down from a quarter.
