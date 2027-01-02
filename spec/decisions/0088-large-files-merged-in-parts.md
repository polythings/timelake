---
number: 88
title: Files that are merged to remove copies are read in parts
status: accepted
decided: 2027-01-02
confidence: high
raw-data: all
specs: [12, 24]
issues: [821]
---

# 88. Files that are merged to remove copies are read in parts

**Accepted** · decided 2027-01-02 · confidence: high · raw data: in the repository · specs: [12](../0012-late-data-and-dedup.md), [24](../0024-in-list-pruning.md)

## Question

Raw rows of 100 to 1,000 out of 10,000 series over 6 to 24 hours, returned or aggregated, where no rollup fits, and exact
percentiles of each: where does the time go in a table that gets a new file each minute, and some rows late?

**What was found:**

- **Waiting for one file took most of the first query.** If rows come late, the files of the newest day can have copies of the same
  reading, and are merged. Then one partition read each file, so the 11 row groups of the large merged file were asked for one
  after the other, while the 120 small files had long arrived. Without removing copies, where several partitions share a large file,
  the same query took 226 ms instead of 789.
- **It wasn't the number of reads.** With 0 to 64 reads at the same time (`timelake_open_reads`), the first query took 780 to
  820 ms, and with 8 and 16, longer.
- **Percentiles cost no more than averages.** Of both, reading is the largest part.
- **Repeated queries mostly decode the small files,** in which a page has the rows of thousands of series.

## Options

- **Read the row groups of a large file in several partitions,** each of which the merge takes as an input of its own. They are
  in order, as the file is. At most about as many parts are added as the scan has partitions.
- **Read ahead within the file's partition.** Not built: it also needs a limit for what it holds in memory, and decodes with
  one core.
- **The strategy `keys-first`,** which exists: lists the older copies first.
- **The series' rows looked up first** ([decision 81](0081-rows-of-series-first.md)), which these queries have already.

## Measurements

**Setup:** 2027-01-02, the table with late rows of [decision 87](0087-what-needs-no-older-rows.md): 71 million rows, Amazon S3, a
machine with 8 cores and 16 GB. `before` is commit 27873eeef. Medians of 3 processes each, in milliseconds, before → after:

| | First, 2 cores | First, 8 cores | Repeated, 2 cores | Repeated, 8 cores |
|---|---:|---:|---:|---:|
| Rows of 100 series, 6 hours | 763 → 340 | 657 → 225 | 149 → 150 | 57 → 59 |
| 5-minute averages of 100 series, 6 hours | 831 → 334 | 663 → 211 | 150 → 148 | 54 → 56 |
| Exact 95th percentile of each of 100 series, 6 hours | 780 → 345 | 664 → 235 | 144 → 146 | 54 → 55 |
| Rows of 1,000 series, 6 hours | 1,172 → 717 | 852 → 386 | 486 → 480 | 234 → 208 |
| 5-minute averages of 1,000 series, 6 hours | 1,090 → 641 | 790 → 299 | 434 → 434 | 180 → 158 |
| Rows of 1,000 series, 24 hours | 1,493 → 1,036 | 1,092 → 543 | 776 → 779 | 414 → 397 |
| 5-minute averages of 1,000 series, 24 hours | 1,249 → 829 | 884 → 387 | 643 → 643 | 250 → 241 |
| Exact 95th percentile of each of 1,000 series, 24 hours | 1,219 → 763 | 892 → 340 | 577 → 565 | 211 → 198 |
| Average of each of all series, 24 hours | 2,134 → 1,806 | 984 → 590 | 1,622 → 1,576 | 475 → 438 |

**The other options,** first and repeated query, 5-minute averages over 6 hours, 8 cores of the large build machine, on which other
jobs ran:

| | 100 series | 1,000 series |
|---|---:|---:|
| `before` | 947 and 106 | 1,098 and 302 |
| `keys-first` | 698 and 170 | 1,034 and 482 |
| Without the lookup of decision 81 | 755 and 132 | 1,061 and 398 |
| Copies not removed (another answer) | 251 and 78 | 309 and 172 |

**Memory:** the peak of a process with a first and a repeated query, medians of 3, whole → in parts:

| | 2 cores | 8 cores |
|---|---:|---:|
| Rows of 1,000 series, 24 hours | 663 → 695 MiB | 676 → 703 MiB |
| Average of each of all series, 24 hours | 830 → 1,034 MiB | 764 → 937 MiB |

**`auto` without a `memory-limit`, and with one of 4 GiB,** under which files are read whole. The same table and machine, medians of 3
processes, each with a first and 3 repeated queries, so the peaks are higher than above. Without and with the limit:

| | Cores | First query | Repeated | Peak memory |
|---|---:|---:|---:|---:|
| Rows of 100 series, 6 hours | 2 | 370 and 808 ms | 142 and 142 ms | 165 and 159 MiB |
| Rows of 100 series, 6 hours | 8 | 237 and 703 ms | 56 and 56 ms | 183 and 179 MiB |
| Exact 95th percentile of each of 100 series, 6 hours | 2 | 327 and 757 ms | 142 and 139 ms | 163 and 158 MiB |
| Exact 95th percentile of each of 100 series, 6 hours | 8 | 243 and 711 ms | 53 and 52 ms | 185 and 180 MiB |
| Rows of 1,000 series, 6 hours | 2 | 652 and 1,166 ms | 464 and 467 ms | 315 and 289 MiB |
| Rows of 1,000 series, 6 hours | 8 | 364 and 922 ms | 201 and 223 ms | 344 and 318 MiB |
| Rows of 1,000 series, 24 hours | 2 | 980 and 1,437 ms | 744 and 758 ms | 678 and 656 MiB |
| Rows of 1,000 series, 24 hours | 8 | 543 and 1,050 ms | 385 and 401 ms | 707 and 674 MiB |
| Exact 95th percentile of each of 1,000 series, 24 hours | 2 | 725 and 1,224 ms | 548 and 557 ms | 376 and 337 MiB |
| Exact 95th percentile of each of 1,000 series, 24 hours | 8 | 348 and 870 ms | 193 and 204 ms | 438 and 380 MiB |
| Average of each of all series, 24 hours | 2 | 1,767 and 2,509 ms | 1,517 and 2,032 ms | 1,385 and 1,031 MiB |
| Average of each of all series, 24 hours | 8 | 580 and 1,123 ms | 426 and 648 ms | 1,296 and 1,031 MiB |

Memory grows most for the average of each of all series over 24 hours with 2 cores: 1,031 → 1,385 MiB, 34%. The repeated queries of
all series take longer with a limit than they did before this change without one (2,032 and 1,622 ms with 2 cores), so a part of their
difference comes from the limit, not from reading whole.

**With a `memory-limit`,** a query whose merge or aggregation doesn't fit ends with an error that names the limit, whole or in parts.
It doesn't get slower instead. The least limit with which a query ran, 2 cores, whole → in parts, to within 16 MiB:

| | |
|---|---:|
| Rows of 1,000 series, 6 hours | 752 → 574 MiB |
| Rows of 1,000 series, 24 hours | 954 → 1,025 MiB |
| Exact 95th percentile of each of 1,000 series, 24 hours | 87 → 111 MiB |
| Average of each of all series, 24 hours | 301 → 348 MiB |
| Average of all series in each hour, 24 hours | 289 → 324 MiB |
| Queries of 100 series, and averages of 1,000 over 24 hours | the same |

**Raw results:** [bench/results/experiments/2027-01-02/series](../../bench/results/experiments/2027-01-02/series/README.md)

**To repeat it:** the commands are in that README.

## Decision

When files are merged to remove copies, several partitions read the row groups of a large file at the same time (setting
`read-dedup-in-parts`). By default (`auto`), only in a session without a `memory-limit`: with one, files are read whole, so that
no query fails that fits today. `true` reads them in parts with a limit, too. The first query of raw rows of 100 to 1,000 series takes 31 to 68% less time. Repeated
ones take about as long as before. If one of the files can have several rows of the same key, all are read whole, since the merge wouldn't
keep the order of these rows.

## How sure we are

High for first queries on object storage: the difference is many times the noise, for 2 and 8 cores. Tests compare the answers with
the setting on and off.

## What the measurements can't show

- **What got worse:** queries of all series need about a quarter to a third more memory. Repeated queries of 100 series take 2 to 4% longer with
  8 cores (54 → 56 ms), about the noise.
- Files with many wide columns, where each part holds more in memory.
- Tables on a local disk were tested, but not timed.

## What would change our mind

- Repeated queries turn out to matter more than first ones. The next step would be the small files: pages with fewer series, or
  merging these files sooner.
- A count of the memory that the parts of a scan will take, so that a session with a limit can use them where they fit
  ([#821](https://github.com/polythings/timelake/issues/821)).
