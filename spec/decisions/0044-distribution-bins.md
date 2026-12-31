---
number: 44
title: Distributions in bins of one width, that merge exactly
status: accepted
decided: 2026-12-26
confidence: high
raw-data: some
specs: [49]
issues: [125, 632]
---

# 44. Distributions in bins of one width, that merge exactly

**Accepted** · decided 2026-12-26 · confidence: high · raw data: partly · specs: [49](../0049-distributions.md)

## Question

What a rollup stores of the values in a bucket, so that percentiles, histograms, the share above any limit, and groups
of values can be read from it later. It decides the size of rollups, and whether a rollup and the readings give the same
answer.

## Options

- **At most 128 bins of one power-of-two width,** as narrow as that allows, with zeros apart, and up to 128 distinct
  values kept as they are. Parts merge to the same bins in any order.
- **A t-digest,** as in `approx_quantile`.
- **Bins of a fixed relative width,** 1% here, as many sketches for latencies have. Each quantile is within 1% of its
  value, for any data.
- **Bins that widen with the value,** narrow near zero and wide far from it.
- **64, 96, or 192 bins** instead of 128.
- **8 distinct values as they are,** or as many as there are bins.
- **Row groups** of a million rows in the rollup, as in any table, or of fewer.
- **Answering `approx_quantile` and `quantile`** on the raw table from a stored distribution, or only
  `distribution_quantile`.
- **131,072 rows of a rollup with distributions at once** in a refresh, or a million, as in other rollups.
- For the groups: **one gap at a time,** or several at once, and **null below 120 rows** for every bucket, or an answer
  where the groups are clear.

## Measurements

**Setup:** made-up values, one seed for each table. The first two tables and the t-digest's size are from prototypes on
a laptop, before the engine had any of it. The third is from the engine's code for groups, 2,000 buckets for each cell,
with one group always taken as an answer.

Bins against a fixed relative width. Weighted by time, irregular readings, 24 hours merged. The share above a random
limit, error in points (mean / worst of 1,200), size, and the time to merge an hour:

| Values, over 24 hours | Bins as chosen | Bins of 1% |
|---|--:|--:|
| Fan at 0 or 1,200 ± 8 | 0.02 / 0.10, 614 B, 4.3 µs | 8.03 / 32.5, 35 B, 0.1 µs |
| 230 V ± 0.8 | 0.19 / 0.88, 512 B | 24.3 / 49.0, 22 B |
| Temperature, 19 and 24 ± 0.7 | 0.04 / 0.63, 424 B | 2.23 / 7.84, 143 B |
| Long tail (log-normal, σ = 1) | 0.21 / 1.76, 576 B, 6.8 µs | 0.16 / 0.73, 1,728 B, 6.4 µs |
| Very long tail (σ = 2) | **15.1 / 33.5**, 483 B, 8.6 µs | 0.08 / 0.39, 3,086 B, 10.8 µs |

A t-digest took 890 to 1,160 bytes for a bucket where 64 bins took 100 to 130.

**Against the t-digest** of `approx_quantile`, with the engine: 24 hours of 360 rows merged, 28 shapes, 20 runs of each.
Mean and worst error of the rank, in points. The t-digest is at most 0.52 points off on average for every shape, and the
bins at most 0.4 for 23 of them. The other five:

| Values | 5th percentile, bins | t-digest | Median, bins | t-digest | Share above a value, bins |
|---|--:|--:|--:|--:|--:|
| Fan that starts slowly | 5.00 / 5.00 | 0.05 / 0.16 | 0.50 / 0.95 | 0.06 / 0.24 | 4.67 / 15.14 |
| A narrow group and a wide one | 5.00 / 5.00 | 0.04 / 0.10 | 0.25 / 0.76 | 0.35 / 0.76 | 5.00 / 18.42 |
| Most values at both ends (U) | 4.82 / 6.20 | 0.03 / 0.12 | 0.02 / 0.06 | 0.07 / 0.30 | 0.77 / 5.49 |
| Long tail (Pareto, 2.5) | 0.90 / 1.27 | 0.03 / 0.09 | 0.45 / 0.69 | 0.06 / 0.24 | 0.55 / 1.39 |
| Very long tail (log-normal, σ = 2) | 12.75 / 13.78 | 0.04 / 0.09 | 8.92 / 9.49 | 0.06 / 0.14 | 10.51 / 20.73 |

These are values of which many lie within one bin, so the rank is wrong and the value is off by less than the bin's
width, about 1/64 of the span of the values or less. The bins are better, and exact, for up to 128 different values
(counts, levels, rounded ones).

The number of bins, for the 5th percentile of 24 hours of a long tail (log-normal, σ = 1):

| Bins | Error of the value | Error of the rank, in points | Bytes |
|--:|--:|--:|--:|
| 64 | 42.5% | 3.6 | 128 |
| 96 | 16.9% | 1.5 | 200 |
| **128** | 3.7% | 0.39 | 208 |
| 192 | 0.9% | 0.1 | 351 |

Charts of the 95th percentile in buckets of 6 hours, from an hourly rollup of 1,000 series with a reading every 10
seconds for 7 days, on a c8gd.2xlarge (8 cores) with its local disk. One run, medians of 7:

| Rows per row group | Bytes per bucket and series | 1 series, ms | 10 series | 100 series | 1,000 series |
|--:|--:|--:|--:|--:|--:|
| 1,024 | 99.0 | 6.0 | 11.4 | 65.9 | 130.5 |
| 2,048 | 100.3 | 6.1 | 11.5 | 65.2 | 110.9 |
| 4,096 | 94.4 | 6.7 | 12.0 | 66.1 | 122.4 |
| **8,192** | 88.4 | 8.3 | 13.3 | 65.9 | 118.6 |
| 16,384 | 90.6 | 8.3 | 13.2 | 65.8 | 141.8 |
| 1,048,576, the default | 92.8 | 9.1 | 13.9 | 65.6 | 662.1 |

100 series don't gain: they are the first tenth of the file, which DataFusion gives to one thread whatever its row
groups.

Wrong numbers of groups, too few / too many, in percent of the buckets:

| Values | 12 rows | 20 | 30 | 60 | 120 | 1,440 |
|---|--:|--:|--:|--:|--:|--:|
| 0, or 1,200 ± 8 for 67% | 67.2 / 0 | 15.6 / 0.1 | 1.2 / 0.2 | 0 / 0 | 0 / 0 | 0 / 0 |
| The same, rounded | 37.6 / 0 | 0.8 / 0.5 | 0 / 0.2 | 0 / 0 | 0 / 0 | 0 / 0 |
| 0, or 1,200 ± 200 for 67% | 68 / 0 | 31.8 / 0.1 | 31.4 / 0.1 | 1.6 / 0 | 0 / 0 | 0 / 0 |
| 0 ± 1, or 1,200 ± 60 for 67% | 65.8 / 0 | 13.6 / 0.4 | 1.2 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| 0 ± 1, or 1,200 ± 8 for 20% | 93.7 / 0 | 62 / 0.1 | 24.8 / 0.1 | 0.5 / 0.2 | 0 / 0 | 0 / 0 |
| 0, 30, 45, or 60 (± 0.5) | 100 / 0 | 99.1 / 0 | 37 / 0.1 | 0.1 / 3.6 | 0 / 0.1 | 0 / 0 |
| 30, 45, or 60 (± 0.4 to 0.6) | 100 / 0 | 77.8 / 0 | 28.6 / 0.5 | 0.5 / 0.2 | 0 / 0 | 0 / 0 |
| Ten shapes with one group, the worst | 0 / 2.4 | 0 / 0.3 | 0 / 0.1 | 0 / 0.3 | 0 / 0.1 | 0 / 1.3 |
| Counts of about 4 (Poisson), one group | 0 / 0.6 | 0 / 0.1 | 0 / 1.4 | 0 / 7 | 0 / 0.9 | 0 / 0 |

Each row is in a group by chance, so of 30 rows, a group with 20% of them has 6 on average, and often fewer than the 5
that a group needs. With one gap at a time instead of several, 27 of 40 buckets with 60 rows of 0, 30, 45, or 60 had too
few groups. Counts can have at most 8 different values in a bucket, which then look like fixed levels.

An outlier among values that are within a factor of ten: up to a million times as large, the others keep 98 bins, and
the median is off by 0.07 points. At 10 million times they have 29 bins (0.07 points, the 5th percentile 0.28), and at a
billion times 2, which is no answer.

**In a rollup, measured again on 2026-12-31,** after refreshes had changed: a c8gd.2xlarge that did nothing else, 1,000
series with a reading every 10 seconds for 7 days, hourly buckets. A bucket and series takes 12.4 bytes with an average,
minimum, maximum, and count, 89.8 with a distribution, and 132.3 with one weighted by time. The 95th percentile of each
hour of a day, median of 15, in ms:

| Series | `distribution_quantile`, rollup | The same, raw rows | `approx_quantile`, raw rows | `quantile`, raw rows |
|--:|--:|--:|--:|--:|
| 10 | 8.7 | 10.6 | 10.2 | 8.2 |
| 100 | 18.1 | 58.2 | 57.4 | 39.1 |
| 1,000 | 35.7 | 126.0 | 111.7 | 93.1 |

A refresh of everything, and of one late row in each of 20 series, medians of 3:

| What a bucket has | 1 hour: all of it, s | Peak MB | 10 minutes: all of it, s | Peak MB | Late rows: 1 hour, s | 10 minutes, s |
|---|--:|--:|--:|--:|--:|--:|
| Average, minimum, maximum, and count | 0.77 | 330 | 0.93 | 400 | 0.04 | 0.06 |
| These and `distribution` | 2.29 | 1,179 | 6.61 | 1,524 | 0.05 | 0.60 |
| These and `time_weighted_distribution` | 2.52 | 1,432 | 7.48 | 1,923 | 0.05 | 0.71 |

From how many readings in a bucket the rollup is faster, in ms, rollup / raw rows:

| Readings an hour | Hours of a day: 100 series | 1,000 series | Days of a week: 100 series | 1,000 series |
|--:|--:|--:|--:|--:|
| 30 | 9.1 / 7.3 | 21.5 / 20.4 | 15.8 / 11.3 | 51.3 / 56.1 |
| 60 | 11.6 / 9.0 | 33.6 / 33.5 | 23.2 / 16.0 | 77.7 / 101.3 |
| 120 | 14.4 / 11.3 | 59.6 / 58.1 | 34.6 / 23.6 | 126.4 / 219.4 |
| 360 | 15.4 / 58.5 | 35.0 / 123.6 | 32.2 / 58.2 | 126.7 / 666.1 |

The rows that a refresh sorts and writes at once, for a million buckets of 10 minutes, on an m8gd.8xlarge (32 cores),
medians of 3:

| Rows at once | `distribution`, s | Peak MB | `time_weighted_distribution`, s | Peak MB |
|--:|--:|--:|--:|--:|
| 1,048,576, as for other rollups | 5.09 | 3,454 | 6.23 | 4,486 |
| **131,072** | 6.27 | 2,098 | 7.15 | 2,568 |

**Raw results:** those of the engine are in the experiments of
[2026-12-26](../../bench/results/experiments/2026-12-26/distributions.md) and
[2026-12-31](../../bench/results/experiments/2026-12-31/README.md), which has the build's sha256, and those of the groups
by the number of rows. None in the repository for the prototypes.

**To repeat it:** `uv run python bench/scripts/distributions.py` with `groups`, `errors`, `rollup`, `row-groups`, `hours`,
`density`, or `refresh`, with a release build of the engine. That `groups` makes the table of 2026-12-26 with 28 shapes. The wrong numbers of
groups above, down to 12 rows, are from a harness that isn't in the repository. The other kinds of bins would have to be built again.

## Decision

A rollup stores at most 128 bins of one width. Sensors often stay within a few percent of one value, and all their
readings are in one bin if its width is relative. The bins merge exactly, so a rollup gives the same answer as the
readings, and a late row or another order of merging changes nothing. A t-digest is up to ten times as large and depends
on the order. What the choice costs: no bound of the error in percent, and values over many orders of magnitude need a
distribution of their logarithm.

A rollup with distributions gets row groups of 8,192 rows, unless its definition says otherwise. One thread reads a row
group and merges its states, which is most of the work. With the default, 1,000 series took 5.6 times as long, about as
long as from the raw rows. From 1,024 to 16,384 rows the times are close, and at 8,192 the file is the smallest.

**`quantile` and `approx_quantile` always read the raw rows.** The first is exact and interpolates. The second is at most
0.52 points off on average for every shape, and a distribution about 5 to 13 for four of them. Whether it would be depends on
the values in each bucket, which aren't known when a query is planned. So neither gets a worse answer because a rollup
exists. `distribution_quantile(distribution(x), q)` says what it is, and gives the same number from the rollup and from
the raw rows. `timelake.rollup-routing` turns that off, like every use of rollups.

**A distribution in a rollup is used if the table has 64 readings or more for each of its rows,** on average, not in each
bucket: planning knows the rows of the files. Around that number, both take about the same time for 1,000
series, and over a week the rollup starts to win. For 100 series and up to 120 readings, it costs up to 11 ms.

**131,072 rows at once.** That takes two fifths off the peak of the memory for a million buckets, and 15 to 23% more time.
Fewer rows than that, as in most hourly rollups, aren't affected.

Several groups are an answer for any number of rows: chance rarely makes one too many. With few rows a rare group can be
missing, and from 60 on it seldom is. One group is an answer from 120 rows on, which is an argument, because another one
can have too few rows to show.

## How sure we are

High for the bins: the differences are large, and that merging is exact is tested, also through random histories of late
rows, corrections, deletions, and refreshes in steps. Medium for the rule of the groups,
whose shapes are made up. Its limit of 4 standard deviations is from a sweep: at 3.5, 10% of the buckets with 1,440
evenly spread values had a group too many, at 4 0.3%. The final rule, which finds several gaps at once, has 1.3%.

## What the measurements can't show

A refresh that stores distributions takes 3.6 to 4.8 times as much memory as one without, and what most of it is wasn't
looked into. Real signals, and how often their groups are what a person would say. Relative bins of other widths than 1%, and other
sketches for quantiles, weren't measured.

## What would change our mind

- Many signals that cover several orders of magnitude, for which users don't think of the logarithm.
- A sketch in the Parquet or Iceberg formats that other engines merge.
- Real signals whose groups are found wrongly.
