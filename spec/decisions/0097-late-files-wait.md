---
number: 97
title: Late rows wait beside the file of their day
status: accepted
decided: 2027-01-02
confidence: medium
raw-data: all
specs: [12, 19, 20]
issues: [66, 833]
---

# 97. Late rows wait beside the file of their day

**Accepted** · decided 2027-01-02 · confidence: medium · raw data: in the repository · specs: [12](../0012-late-data-and-dedup.md), [19](../0019-compaction.md), [20](../0020-maintenance.md)

## Question

Once a day is over, inline maintenance makes one file of it. Until now it did so again whenever the day had a second small file. With
devices that send late all the time, nearly every commit read and wrote the whole day before. When should late rows go into the file of
their day?

## Options

- **Tiers of their own, then a share of the day (chosen):** late files are merged with each other when there are 8 of a similar size, as
  in the current day. All go into the day's file when they have a share of its size, or when no file has come to the day for
  `compact-cold-after`.
- **Each time:** as before. Now `compact-late-percent = off`.
- **A number of files:** the day is rewritten when 4, 8, or 16 late files are there.
- **A share of the day without the tiers:** late files stay as they came until they have the share.
- **Tiers of 4 files instead of 8.**

## Measurements

**Setup:** 4f9bef358 with the change, AWS c8gd.2xlarge (8 Graviton cores), local disk, nothing else running. Two days of made-up readings of
machines, 12.5 million rows in 312 commits of 5 minutes of data each. Late rows come up to 6 hours after their time. One load per option;
reads are the median of 9. In each run, the table had the same rows and the same sum before and after a full `timelake maintain`, so
copies were left out while late files waited.

| | Each time | 8 files | 16 files | Share of 10%, no tiers | Tiers, 1% | Tiers, 10% | Tiers, 25% |
|---|---:|---:|---:|---:|---:|---:|---:|
| 20% of the rows late: load (s) | 27.5 | 7.8 | 6.5 | 5.8 | 7.7 | 5.5 | **5.4** |
| Rewritten (MB; 50 MB were appended) | 908 | 175 | 120 | 106 | 175 | 93 | **93** |
| 95th percentile of an append (ms) | 385 | 41 | 40 | 40 | 41 | 41 | **40** |
| Most files at a time | 24 | 28 | 28 | 76 | 24 | 24 | **24** |
| 2% late: load (s) | 26.8 | 7.1 | 5.6 | 5.3 | 4.4 | 4.5 | **4.4** |
| Rewritten (MB; 39 MB were appended) | 773 | 146 | 98 | 86 | 74 | 74 | **74** |
| History into days that are over: load (s) | 12.3 | 6.0 | | | 13.2 | 7.8 | **6.5** |
| Rewritten (MB; 38 MB were appended) | 284 | 79 | | | 284 | 130 | **95** |

History is every second series, loaded after all the others. Without late rows nothing changes: 3.8 s with `off`, 3.7 s with 25%, and
57 MB rewritten with both. Another run of `off` and 25% with the final code rewrote the same number of bytes, in times that
differ by at most 9%.

**Reads while late files wait,** after 90 commits, with 20% late rows:

| | Each time | 8 files | 16 files | Share of 10%, no tiers | Tiers, 10% | Tiers, 25% |
|---|---:|---:|---:|---:|---:|---:|
| The whole day that is over (ms) | 29 | 275 | 341 | 349 | 259 | **260** |
| One hour of one series of it (ms) | 3.3 | 3.3 | 3.4 | 3.4 | 3.3 | **3.7** |
| The whole current day (ms) | 42 | 44 | 41 | 41 | 41 | **42** |
| Files | 4 | 9 | 17 | 57 | 8 | **8** |

Reading such a day whole takes 9 times as long, because the query has to look for copies. At the end of the load, the day was one file again
with the tiers (30 ms), but not with a number of files: fewer than that were left, and nothing merged them (268 ms).

**The price in more detail,** with main of #820, which reads large files in parts, and the table as it is after 90 commits. An aggregate of each
series over the whole day, in ms:

| | 1 core | 2 cores | 8 cores |
|---|---:|---:|---:|
| 6 million rows, late files merged | 161 | 84 | 32 |
| They wait, `read-dedup-in-parts` on | 623 | 411 | 223 |
| They wait, off | 621 | 444 | 281 |
| They wait, `keys-first` | 709 | 435 | 212 |
| With 2% late rows, they wait, on | 596 | 405 | 200 |
| 43 million rows (a file of 97 MB), merged | 1,100 | 562 | 172 |
| They wait, `read-dedup-in-parts` on | 4,701 | 3,579 | 2,482 |
| They wait, off | 4,706 | 3,491 | 2,673 |
| They wait, `keys-first` | 5,488 | 3,059 | 1,567 |

So it is 4 times as long with one core, and 7 to 14 times with eight, and more so in a larger day. Reading in parts helps little. Of the
656 ms in one run with one core, reading took 118, aggregating 90, and the step that removes copies 32. The other 410 aren't
counted by any step, and can only be the merge, which compares every row of the day. Only 131 of the 6.18 million rows were older copies. The current
day costs the same, with or without this change. [#833](https://github.com/polythings/timelake/issues/833) is about a read
whose cost grows with the late rows instead of with the day.

This lasts as long as late files wait: for the days that late rows still come for, and after the last one for `compact-cold-after` or 68
commits.

**With a rollup** of 1 minute, refreshed at each commit, and 20% late rows: 55.2 s with `off`, 32.5 s with 25%. The rollup had the same rows
with both.

**With maintenance in a process of its own,** every 6 commits, and none in the appends: 20.1 s and 582 MB. `timelake maintain` still makes
one file of every day that has two small ones, each time.

**Raw results:** [bench/results/experiments/2027-01-02/late-files](../../bench/results/experiments/2027-01-02/late-files/README.md).

**To repeat it:** the README there has the steps.

**With several writers,** a model of the planner, in the tests: 8 processes append at the same time, from one append in 40 to all of them
late, with 64 to 163 snapshots kept, and appends each 50 ms to each 2 minutes. In half of the histories, every tenth process ends before
its maintenance. In 300 histories, the day was rewritten 1,221 times. One time, several did it at once, after three processes whose
turn it was had ended. Without such ends, never. Of 10,718 merges, 21 were done twice. No day was left with small files next to each
other, and at most 45 small files waited.

The model found two mistakes of the first version, which are fixed: two appends rewrote the day when it was due for both reasons at once,
and all of them did once the snapshot of the last late file had expired. So 68 commits without a late file now count as a long
time, which is before that snapshot expires.

## Decision

Late files are merged among themselves, and go into the day's file at 25% of its size (`compact-late-percent`), or when the day has got
no file for `compact-cold-after`. This writes a tenth of the bytes that a rewrite at each commit does, with no more files than before. A
number of files writes more the larger the day is, and leaves the last files for good. Shares of 10% and 25% are equal for late rows, and
25% is better for a load of history. The price is that a query over a whole day is slower while its late rows wait.

## How sure we are

Medium: the differences in bytes are large and follow from the method, and two shares of late rows agree. It is one kind of data, at one
scale.

## What the measurements can't show

- The wait for `compact-cold-after`: the replay took seconds, so here the last late files were merged when the snapshots of their commits
  had expired (after 100), which counts as long ago. Tests check the wait itself.
- Object storage, where more files cost more requests, and days of several gigabytes. A day above two target sizes isn't rewritten
  for late rows, as before.

## What would change our mind

- Queries over whole days that are over, run all the time on tables with steady late rows, for which the time of the writes matters less:
  there, `off` is better until #833 is done.
- Maintenance in a process of its own as the usual way: it should then wait for late files by the same rule.
