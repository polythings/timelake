---
number: 79
title: A refresh reads each file once
status: accepted
decided: 2027-01-01
confidence: high
raw-data: all
specs: [27]
issues: [679, 782, 785]
---

# 79. A refresh reads each file once

**Accepted** · decided 2027-01-01 · confidence: high · raw data: in the repository · specs: [27](../0027-rollups.md)

## Question

A refresh in steps ([decision 67](0067-refreshes-in-steps.md)) read the same files many times, and the more, the lower its
memory limit was. Why, and how does it read each part of a file about once?

**What was found:**

Files are sorted by series and then by time. Each row group and each page has rows of all the file's times, but of few
series. So a query for a part of a file's time reads nearly all of the file.

- **This was the cause:** steps and their queries were cut by time alone. A query read about 5 million rows, and fewer
  with a memory limit, as if each row had a bucket of its own. A day partition of 72 million rows took 15 queries, or 74
  with a limit of 1 GB, and each of them read almost the whole file.
- **Levels that read the raw rows instead of a narrower rollup** read them once more each. That happens with `avg(x)` in a
  rollup that lacks `count(x)`, since `count(*)` also counts nulls. It is in the docs, but nothing says so when the rollup
  is created.
- **Not a cause:** footers that are read again, or the chunks of a step that several levels need. Once queries are cut
  well, a whole first refresh reads each raw byte once.

## Options

- **Size a query by the buckets it gives, and cut it where the files allow.** The memory of a query grows with its
  buckets, not with the rows it reads. The number of buckets follows from the number of rows, or from that of the series,
  which the last-value index has. Queries and steps end at a time that no large file has rows on both sides of.
- **If a file has more buckets than that, cut by series instead of by time.** A query takes a range of series. It skips
  the other row groups and pages of the file. The ranges come from the last-value index.
- **Queries of 0.5, 1, 2, or 4 million buckets.**
- **Cut by series also where a cut by time does.** More queries than needed, and each reads the footers of all files of the
  step. Not measured.
- **Compute several levels in one pass over the raw rows.** It saves reading the raw rows once per level. But wider
  levels come from the narrower rollup already, which is small. Only aggregates that can't be derived would gain. Not
  built.
- **Take averages from `count(*)` where the files say that the column has no nulls.** Then `avg(x)` without `count(x)`
  would be derived, too. But a sum of averages times counts is rounded differently from the sum of the readings, and a
  rollup would have one or the other depending on the files. Not built. The docs now say to store `count(x)`.
- **Keep chunks between steps.** With each byte read once, there is nothing to keep. Not built.
- **With a limit of time or values, start with the narrowest rollup** instead of the one that waited longest, so that the
  wider ones can be derived from it.

## Measurements

**Setup:** 2027-01-01, made-up readings with random values, rollups of 1 minute, 5 minutes, 1 hour, and 1 day, and RustFS
with 15 ms added to each request, on a machine with 32 Graviton cores that did nothing else. "Before" is commit 7cfe73961.
`day` and `avg` have 2,000 series with a reading every 10 seconds for 4 days, in day partitions. `hour` has the same in hour
partitions, and `wide` has 50,000 series with a reading a minute for 2 days. `avg` lacks `count(x)` in its rollups.
"Read" counts all data files, also those of narrower rollups. Medians of 3 runs, and one run of `wide`.

**No limit,** before → after:

| | MB read | Of the raw files, MB (they have) | GET | Seconds | Peak, MB | Open files |
|---|---:|---:|---:|---:|---:|---:|
| `day`, first | 2,104 → 1,229 | 1,496 → 665 (665) | 2,055 → 1,213 | 7.8 → 7.9 | 2,400 → 2,729 | 99 → 75 |
| `day`, a day of appends | 260 → 260 | 171 → 171 (171) | 277 → 277 | 2.6 → 2.3 | 1,589 → 1,465 | 73 → 73 |
| `day`, a day of appends, merged | 255 → 254 | 166 → 166 (166) | 272 → 272 | 2.3 → 2.4 | 1,575 → 1,737 | 100 → 73 |
| `day`, late rows | 593 → 556 | 376 → 338 (338) | 596 → 560 | 2.2 → 2.0 | 1,624 → 1,694 | 98 → 99 |
| `avg`, first | 3,199 → 2,889 | 2,946 → 2,658 (665) | 3,109 → 2,808 | 9.4 → 8.6 | 2,219 → 2,623 | 95 → 75 |
| `avg`, a day of appends | 175 → 174 | 171 → 171 (171) | 196 → 195 | 2.6 → 2.1 | 1,487 → 1,426 | 60 → 67 |
| `avg`, a day of appends, merged | 170 → 170 | 166 → 166 (166) | 191 → 191 | 2.4 → 2.2 | 1,352 → 1,657 | 95 → 64 |
| `avg`, late rows | 788 → 642 | 786 → 640 (338) | 780 → 640 | 3.0 → 2.4 | 2,380 → 3,137 | 103 → 96 |
| `wide`, first | 45,379 → 7,724 | 21,067 → 1,385 (1,383) | 43,667 → 7,538 | 80.9 → 73.0 | 3,065 → 3,774 | 93 → 95 |
| `wide`, a day of appends | 16,104 → 6,018 | 1,978 → 696 (696) | 15,587 → 5,876 | 70.9 → 57.1 | 3,246 → 3,565 | 75 → 102 |
| `wide`, a day of appends, merged | 21,411 → 5,158 | 9,824 → 692 (692) | 20,662 → 5,064 | 48.8 → 47.5 | 3,026 → 3,591 | 97 → 101 |
| `wide`, late rows | 12,937 → 6,947 | 2,872 → 2,036 (1,402) | 12,479 → 6,713 | 26.4 → 10.8 | 4,215 → 3,456 | 89 → 92 |

**A limit of 1 GB for the queries:**

| | MB read | Of the raw files, MB (they have) | GET | Seconds | Peak, MB | Open files |
|---|---:|---:|---:|---:|---:|---:|
| `day`, first | 2,803 → 1,240 | 2,216 → 665 (665) | 2,719 → 1,220 | 11.2 → 9.1 | 2,045 → 2,349 | 78 → 104 |
| `day`, a day of appends | 259 → 260 | 171 → 171 (171) | 275 → 276 | 3.7 → 2.1 | 1,306 → 1,513 | 39 → 74 |
| `day`, a day of appends, merged | 254 → 255 | 166 → 166 (166) | 270 → 271 | 3.1 → 2.7 | 1,255 → 1,523 | 104 → 74 |
| `day`, late rows | 566 → 557 | 351 → 341 (338) | 569 → 560 | 3.5 → 2.6 | 1,266 → 1,297 | 99 → 99 |
| `avg`, first | 3,220 → 2,892 | 2,970 → 2,660 (665) | 3,123 → 2,806 | 16.5 → 10.2 | 1,749 → 2,372 | 77 → 101 |
| `avg`, a day of appends | 175 → 175 | 171 → 171 (171) | 196 → 195 | 4.0 → 2.2 | 1,156 → 1,470 | 25 → 67 |
| `avg`, a day of appends, merged | 170 → 170 | 166 → 166 (166) | 190 → 190 | 4.1 → 2.6 | 1,013 → 1,434 | 96 → 56 |
| `avg`, late rows | 979 → 975 | 977 → 973 (338) | 961 → 958 | 12.7 → 4.8 | 1,773 → 2,197 | 98 → 97 |
| `wide`, first | 252,174 → 7,720 | 124,016 → 1,385 (1,383) | 241,255 → 7,542 | 485.6 → 77.4 | 2,758 → 2,710 | 100 → 80 |
| `wide`, a day of appends | 63,534 → 5,345 | 3,826 → 696 (696) | 60,924 → 5,282 | 128.4 → 44.8 | 2,857 → 2,731 | 97 → 134 |
| `wide`, a day of appends, merged | 119,530 → 5,054 | 61,061 → 692 (692) | 114,351 → 5,002 | 237.8 → 45.0 | 2,506 → 2,675 | 101 → 98 |
| `wide`, late rows | 15,572 → 6,947 | 3,687 → 2,085 (1,402) | 15,018 → 6,758 | 34.4 → 18.0 | 2,490 → 2,820 | 97 → 100 |

**Runs of `timelake maintain --max-refresh-time 5s`, one after the other until nothing is left** (the sums of all):

| | MB read | Of the raw files, MB (they have) | GET | Seconds | Peak, MB | Open files |
|---|---:|---:|---:|---:|---:|---:|
| `day`, first | 2,855 → 1,588 | 2,078 → 992 (665) | 2,789 → 1,573 | 8.7 → 9.0 | 2,218 → 2,695 | 101 → 102 |
| `day`, a day of appends | 258 → 254 | 171 → 171 (171) | 277 → 273 | 2.6 → 2.8 | 1,666 → 1,597 | 59 → 66 |
| `day`, a day of appends, merged | 253 → 253 | 166 → 166 (166) | 272 → 272 | 2.5 → 2.6 | 1,594 → 1,704 | 98 → 100 |
| `day`, late rows | 750 → 573 | 446 → 357 (338) | 761 → 578 | 3.7 → 2.5 | 1,602 → 1,498 | 100 → 100 |
| `avg`, first | 4,020 → 3,003 | 3,789 → 2,770 (665) | 3,908 → 2,931 | 10.7 → 9.5 | 2,164 → 2,537 | 99 → 101 |
| `avg`, a day of appends | 176 → 174 | 171 → 171 (171) | 199 → 198 | 2.8 → 2.7 | 1,516 → 1,515 | 59 → 68 |
| `avg`, a day of appends, merged | 171 → 170 | 166 → 166 (166) | 194 → 193 | 2.8 → 2.5 | 1,460 → 1,571 | 101 → 99 |
| `avg`, late rows | 1,207 → 850 | 1,096 → 847 (338) | 1,202 → 849 | 4.4 → 3.0 | 2,287 → 2,855 | 101 → 100 |
| `wide`, first | 56,324 → 50,156 | 32,030 → 33,655 (1,383) | 54,708 → 48,993 | 223.8 → 219.2 | 5,460 → 5,204 | 101 → 104 |
| `wide`, a day of appends | 12,010 → 7,688 | 2,641 → 2,430 (696) | 11,869 → 7,714 | 66.7 → 62.1 | 2,712 → 2,380 | 101 → 107 |
| `wide`, a day of appends, merged | 22,912 → 21,359 | 15,175 → 16,180 (692) | 22,334 → 20,841 | 54.3 → 58.2 | 4,696 → 4,727 | 101 → 104 |
| `wide`, late rows | 15,906 → 11,756 | 4,732 → 2,204 (1,402) | 15,426 → 11,436 | 27.5 → 22.3 | 5,196 → 5,191 | 99 → 103 |

`hour` is like `day`. With a limit of 256 MB, the first refresh of `day` took 52.5 s before and 15.9 s
after. That of `wide` takes 134 s, and was stopped after 18 minutes before. Runs of their own counted temporary files: no
query wrote one without a limit, or with 1 GB. With 256 MB, the late rows of `wide` had 30 open at most after (not measured
before), and the other cases none.

**Raw results, scripts, and how to repeat it:**
[`bench/results/experiments/2027-01-01/refresh-reads/`](../../bench/results/experiments/2027-01-01/refresh-reads/README.md).

## Decision

A query of a refresh is sized by the buckets that it gives: about a million, or as many as fit a quarter of the memory
limit. Steps and queries end where no file with many rows has some on both sides. If a partition has more buckets than a
query may give, each query takes a range of its series instead of a part of its time, since files are sorted by series.
So a refresh without a limit of time or values reads each part of a file about once, whatever its memory limit is.

- **A million buckets,** as many as are written at once. Two million took 4% less time and 21% more memory, and half a
  million took 16% more time.
- **A step can be up to four times as long as usual to end with a file.** Otherwise, each step that has some of the file
  reads nearly all of it. Not with a limit of time or values, which the step has to keep.
- **The ranges of series** leave no series out, since the first one has no start, and the last one has no end. Without
  a last-value index, with a floating-point column first in the key, or for a rollup that lacks the key's first column,
  queries are cut by time as before, and read a file as often as before.
- **The narrowest rollup first, with a limit of time, isn't built.** With runs of 5 s, it read 3% less at first and 18%
  less after a day of appends, and with runs of 20 s no less. But the widest rollups would wait until all others are done.
  Since then, [decision 89](0089-narrower-rollups-first.md) puts the narrower ones first, and keeps time for the others.

**What got worse:** without a memory limit, the peak is up to 32% higher, since a query now reads more rows at a time
where many of them share a bucket. With the limit, it is up to 42% higher in the small refreshes, 1.0 GB to 1.4 GB, and
still below that of the first refresh. The limit covers the buckets, and the rest is for reading files.

**Not solved:** a run that may only take 5 s and doesn't get through a partition reads that partition's files again in the
next one. The first refresh of `wide` takes 32 such runs, before and after, which read 24 times what the raw files have.
After a day of appends that were merged, they took 4 s longer than before, in one run each. Runs of 20 s read a third of
what they did, and took 111 s instead of 130 s.

## How sure we are

High that files are read once: the numbers are counts of bytes, and hardly differ between runs. High that the buckets are right.
Each bucket of each rollup was compared with the raw rows after the first run of each kind. 1,200 random histories with
late rows, deletes, and refreshes that are killed give what the raw rows give, also with queries of one and of three
buckets, and so does a refresh that is killed at each of its requests. Medium for the million: it is from one machine and two kinds
of data.

## What the measurements can't show

- Object storage with its own limits of requests and bandwidth. There, fewer bytes should save more time than here, where the
  store was a local disk with 15 ms added.
- Machines with few cores, where reading takes a larger part of the time.
- Tables whose files overlap in time because they aren't compacted yet, beyond a day of appends.

## What would change our mind

- Files that aren't sorted by series first: then ranges of series skip nothing.
- Steps that read a partition again in practice, since maintenance has little time a run. Steps could then also be
  cut by series, which the saved progress can't say yet.
- Queries that run out of open files or write much to the disk (#785). Here, a process had 134 open files at
  most, and 123 before.
