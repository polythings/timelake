---
number: 68
title: The first read of a footer is as long as the footer is likely to be
status: accepted
decided: 2026-12-26
confidence: high
raw-data: all
specs: [22]
issues: [636]
---

# 68. The first read of a footer is as long as the footer is likely to be

**Accepted** · decided 2026-12-26 · confidence: high · raw data: in the repository · specs: [22](../0022-block-cache.md)

## Question

A Parquet file ends with its page indexes and its footer. A query needs both, and nothing in a table's metadata says how long they are. How much
should the first read take? Too little costs a second round trip, and too much is received for nothing.

## Options

- **512 KiB,** as before: DataFusion's default, which the scan passed on.
- **64 KiB,** which Timelake had meant to read.
- **Worked out for each file** from the columns of the table and the file's rows, at least 64 KiB: for each column 450 bytes, 150 more for each row
  group, and for each page 60, or 180 if the column isn't of numbers.
- **The exact length** from a table's head. The head can hold whole footers, so a query reads those only that aren't in it.

## Measurements

**How long the end of a file is,** files that Timelake wrote, 26 December 2026:

| Columns | Rows | Row groups | End of the file, bytes |
|---|---:|---:|---:|
| 5 | 100,000 | 1 | 3,195 |
| 5 | 1,000,000 | 1 | 12,586 |
| 5 | 8,000,000 | 8 | 93,469 |
| 12 | 4,194,304 | 4 | 112,623 |
| 12, of text | 1,000,000 | 1 | 88,897 |
| 102 | 100,000 | 1 | 49,818 |
| 102 | 1,000,000 | 1 | 231,129 |
| 102, of text | 100,000 | 1 | 134,472 |
| 302 | 10,000 | 1 | 100,954 |
| 302 | 1,000,000 | 1 | 684,869 |

**Requests, bytes, and time:** 26 December 2026, S3 directly from a c8gd.2xlarge in the same region, `9c7f289b3`, 15 runs of each case in turns, each a new
process. Medians: seconds / GETs / MB received.

| Query | Block cache | 512 KiB | 64 KiB | Worked out |
|---|---|---:|---:|---:|
| Export of one customer from 365 files of 1.1 MB | on | 0.94 / 928 / 488 | 0.84 / 922 / 485 | 0.79 / 936 / 477 |
| | on, blocks of 64 KiB | 0.82 / 1,597 / 222 | 0.63 / 1,826 / 147 | 0.62 / 1,826 / 147 |
| | off | 0.94 / 595 / 502 | 0.69 / 595 / 397 | 0.67 / 595 / 397 |
| Average of a column for one device, 6 files of 189 MB | on | 0.10 / 13 / 12.8 | 0.09 / 13 / 12.8 | 0.09 / 13 / 12.8 |
| | off | 0.09 / 7 / 10.4 | 0.09 / 7 / 10.4 | 0.09 / 7 / 10.4 |
| The same, 12 files with 302 columns and 300,000 rows | on | 0.16 / 35 / 32.6 | 0.16 / 35 / 32.6 | 0.16 / 35 / 32.6 |
| | on, blocks of 64 KiB | 0.15 / 35 / 7.7 | 0.17 / 45 / 5.1 | 0.15 / 35 / 7.1 |
| | off | 0.15 / 35 / 6.0 | 0.21 / 55 / 4.0 | 0.15 / 35 / 5.3 |

For the small files, the computed size is 64 KiB too, so the two columns differ only by noise. With the cache on, some exports took 5.2 s with all three sizes, which has
[another cause](https://github.com/polythings/timelake/issues/713).

**When the estimate is too short,** as it can be for files of another program: 12 files of 300,000 rows and 12 columns, written with row groups of 2,000 rows,
in a table whose setting then said 1,048,576. The average of a column for one device, 15 runs, seconds / GETs / MB received:

| Block cache | 512 KiB | 64 KiB | Worked out (64 KiB) |
|---|---:|---:|---:|
| on | 0.153 / 31 / 25.7 | 0.153 / 22 / 16.3 | 0.151 / 22 / 16.3 |
| off | 0.145 / 22 / 5.4 | 0.195 / 40 / 4.2 | 0.189 / 40 / 4.2 |

**Raw results:** [`sizes.txt`](../../bench/results/experiments/2026-12-26/runs/footer-reads/sizes.txt) with the times of all runs,
[`too-short.txt`](../../bench/results/experiments/2026-12-26/runs/footer-reads/too-short.txt), and
[`lengths.txt`](../../bench/results/experiments/2026-12-26/runs/footer-reads/lengths.txt).

**To repeat it:** `SET datafusion.execution.parquet.metadata_size_hint = 65536` for another size. 524288 is DataFusion's default and means the computed
size, so take 524289 for "512 KiB". `--stats` prints the requests and the bytes.

## Decision

The size is worked out for each file. For small files it receives a fifth less than 512 KiB without the cache, and a third less with blocks of 64 KiB, and the export was a
quarter faster in both. For wide tables it avoids the second read that 64 KiB needs.

`datafusion.execution.parquet.metadata_size_hint` still sets the size, if it is another than DataFusion's default.

## How sure we are

High for files that Timelake wrote: the estimate held for all of them, and the requests and bytes don't vary between runs. The cost of a wrong estimate is known too: one
more request for a file, 0.04 s in the case above without the cache, and nothing measurable with it.

## What the measurements can't show

- A client far from the store, for which a second read costs more.
- Columns with long texts at the bounds of each page. The numbers for text come from random texts of 64 characters.

## What would change our mind

- Tables whose footers are often longer than the estimate: then files from other programs are common, and the size should come from what the last footers
  of the table were like.
- The length of each footer in the table's metadata or its head. Then exactly that is read.
