---
number: 81
title: Queries of many series find the rows of these series first
status: accepted
decided: 2027-01-02
confidence: medium
raw-data: some
specs: [24, 27]
issues: []
---

# 81. Queries of many series find the rows of these series first

**Accepted** · decided 2027-01-02 · confidence: medium · raw data: partly · specs: [24](../0024-in-list-pruning.md), [27](../0027-rollups.md)

## Question

A chart of 100 or 1,000 series out of 20,000 over a day, from a 1-minute rollup, needs few of the rows in the files. Where does
its time go, and what makes it faster, above all with few cores?

**What was found:**

- **Decoding takes the time, not planning or sorting.** In merged files, a page of 20,000 rows has 14 series. With one of them
  asked for, the whole page is decoded and compared: 4.1 million rows for the 144,000 of 100 series.
- **In files that maintenance hasn't merged,** a page has thousands of series, so no page can be skipped. All 34.5 million rows
  were decoded for the 173,000 of a day. With 1,000 series, preparing the conditions for each of 288 files and merging the
  copies of buckets took much of the rest.

## Options

- **Look up the rows first.** The scan reads the columns of the series key as the numbers of the file's dictionary, checks each
  text once, and decodes only the rows it found of the other columns. What was found for a dictionary is used again for the next
  file with the same one.
- **Look them up in every file,** or only where many rows are left to read.
- **Read the other columns ahead,** during the lookup, so that there is no additional request to wait for.
- **Compare texts with a small filter in front of a set** instead of the hashes that DataFusion's `IN` uses.
- **Smaller blocks in the cache:** 16 KiB to 1 MiB.
- **Filter pushdown on object storage:** DataFusion's own way to read the filtered column first.
- **Fewer partitions** when there are few cores: 2 or 8 instead of 32.
- **Smaller pages in small files.** Not measured. With 100 series from everywhere out of 20,000, even a page of 5,000 rows
  has about 4 of them in such a file, so none could be skipped.
- **Merge the copies of buckets in another way.** Not built.

## Measurements

**Setup:** 2027-01-02, 20,000 made-up tags, Amazon S3, a machine with 32 Graviton cores of which the process could use 2, 4, or
all. `before` is commit 4530d66ae. Medians of 5 processes each, in milliseconds: the first query, and the repeated ones.

**One value for each series and minute,** before → after:

| | First, 2 cores | First, 4 cores | First, 32 cores | Repeated, 2 cores | Repeated, 4 cores | Repeated, 32 cores |
|---|---:|---:|---:|---:|---:|---:|
| Merged files, 1 series | 136 → 137 | 134 → 129 | 125 → 125 | 5.6 → 6.0 | 4.6 → 4.8 | 14 → 15 |
| Merged files, 30 series | 174 → 186 | 188 → 170 | 156 → 142 | 26 → 26 | 17 → 16 | 14 → 15 |
| Merged files, 100 series | 303 → 207 | 282 → 196 | 197 → 189 | 60 → 32 | 38 → 22 | 25 → 23 |
| Merged files, 1,000 series | 578 → 362 | 480 → 326 | 312 → 312 | 346 → 169 | 230 → 130 | 143 → 124 |
| 288 small files, 1 series | 689 → 724 | 494 → 453 | 472 → 404 | 278 → 286 | 173 → 176 | 88 → 92 |
| 288 small files, 30 series | 937 → 866 | 624 → 596 | 469 → 446 | 514 → 458 | 295 → 276 | 138 → 137 |
| 288 small files, 100 series | 1,026 → 955 | 669 → 623 | 473 → 490 | 631 → 546 | 356 → 298 | 163 → 159 |
| 288 small files, 1,000 series | 1,849 → 1,384 | 1,148 → 892 | 612 → 663 | 1,381 → 926 | 803 → 562 | 364 → 322 |

With 32 cores, the medians are of 15. In buckets of 5 minutes, the gains are about the same. With series that are
beside each other, pages are skipped already, and little changes.

**The other options,** 2 cores:

| | Result |
|---|---|
| Lookup in every file | The first query of 1 series in merged files 133 → 153 ms, and of 30 series 171 → 192, since it waits for the store once more |
| Reading ahead | First query of 100 series in merged files 270 ms, and 221 without it |
| A small filter and a set | Small files, repeated, 1,000 series: 1,198 ms, and 940 with DataFusion's `IN` |
| Blocks of 64 KiB to 512 KiB | First query of 100 series in merged files 191 to 306 ms, 218 with 1 MiB, and up to 11 times the requests with 1,000 series. Repeated ones gain nothing. |
| Filter pushdown | No clear gain, and slower with blocks of 16 KiB |
| 8 or 2 partitions | Small files, without the lookup: at most 9% less with 8, and nothing with 2 |

**Raw results:** [bench/results/experiments/2027-01-02/charts](../../bench/results/experiments/2027-01-02/charts/README.md). The profiles
are not in the repository.

**To repeat it:** the commands are in that README, and what one would have to build for the options that were dropped.

## Decision

A scan for some values of the series key finds their rows first, and decodes only these rows of the other columns (setting
`series-row-lookup`, on by default). It does so if 1,000,000 rows of a file are left after its pages are pruned by series and time, or 50,000 in a
file of up to 2 MiB behind the block cache. With 2 to 4 cores, a chart of 100 to 1,000 series from merged files takes about half
the time when repeated, and 30 to 37% less the first time. Queries of a few series stay as they were. A rollup in
hundreds of small files gains less, and is best merged by maintenance.

## How sure we are

Medium. The gains with few cores are far larger than the noise. Row counts and sums were the same in every run of the final
measurement, and tests compare whole answers with the setting on and off. The limits of 1,000,000
and 50,000 rows come from one machine, one store, and one shape of data.

## What the measurements can't show

- Small machines: limited to 2 cores, the process still had the network of the large one.
- On 32 cores, the first query of 1,000 series from small files was 8% slower (612 → 663 ms), and 9 to 10% in two earlier runs.
  The cause wasn't looked for.
- Keys of several columns, and keys that aren't texts, were tested for their answers but not timed.

## What would change our mind

- A query of few series that gets slower with the setting on.
- DataFusion checks conditions once for each text of a dictionary, and finds rows before it reads the other columns, without a
  cost for each file.
- A store with much slower or much faster answers, which would move the limits.
