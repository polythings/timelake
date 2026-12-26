---
number: 35
title: Row groups keep 1,048,576 rows, however many series they hold
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [5]
issues: [635]
---

# 35. Row groups keep 1,048,576 rows, however many series they hold

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [5](../0005-file-layout.md)

## Question

A dictionary covers one row group. With fewer series in it, it is smaller, and so are doubles with many digits. Should row groups
be smaller, or be chosen by the rows of a series?

## Options

- **1,048,576 rows,** as before.
- **512k, 256k, or 128k rows,** or 16, 4, or 1 series in each.
- **256k rows with neighbouring chunks of a column side by side,** so that a scan sends fewer requests. arrow-rs can't write
  that. Computed, not built.

## Measurements

**Setup:** release build at `e1937f061`, S3 in the same region as a c8gd.2xlarge, no cache, one query at a time, median of 24 rounds with
the sizes in turns. Made-up sensors with a calibration, 21 million rows in one file. Milliseconds for `avg` of one column.

| Table | Rows in a row group | File | 1 series | 100 series | All series |
|---|---:|---:|---:|---:|---:|
| 2,000 series | 1M | 55.4 MB | 69 | 108 | 104 |
| | 256k | 53.1 MB | 64 | 143 | 152 |
| | 128k | 52.6 MB | 65 | 182 | 215 |
| 100,000 series | 1M | 139.8 MB | 109 | 148 | 156 |
| | 256k | 120.9 MB | 106 | 187 | 194 |
| | 128k | 123.1 MB | 104 | 223 | 259 |

One series in each row group makes a file of 200 series 15% smaller, and a scan of all sends 202 requests instead of 7. Side by
side, 256k rows would need 5 requests for that scan instead of 17, as many as 1M rows now.

**Raw results:** `row-groups-s3.jsonl`, `row-groups.jsonl`, and `row-groups-layout.jsonl` in
[`experiments/2026-12-26`](../../bench/results/experiments/2026-12-26/README.md#row-groups-with-fewer-series-635-rejected).

**To repeat it:** tables with the setting `row-group-rows`, one merge, and the queries above with `timelake_cache` off. The script
isn't in the repository.

## Decision

Row groups stay at 1,048,576 rows, without an automatic choice. With 256k, files get only 4% to 14% smaller, and scans of all series
take 24% to 46% longer. One series reads 12% to 71% less, but gains 5 ms at most, since it sends about as many requests. The setting
`row-group-rows` remains for a table that is only read by single series.

## How sure we are

Medium. Scans got slower with every smaller size in all tables, but on one machine, with one file a day, and one kind of data.

## What the measurements can't show

- Many queries at once, where the bytes that each reads count for more.
- Tables with many files, and data of other kinds.
- The side-by-side layout in a real file.

## What would change our mind

- A workload that is limited by the bytes it reads, not by its requests, such as many small queries at once.
- A Parquet writer that can lay the chunks of several row groups side by side.
