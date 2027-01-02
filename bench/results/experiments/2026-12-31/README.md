# Experiments of 2026-12-31: distributions in rollups, again (#125, #632)

Another one of that day: [what a stopped `CREATE MATERIALIZED ROLLUP` costs](rollup-creation/README.md) (#777).

The same as on [2026-12-26](../2026-12-26/distributions.md), after refreshes had changed (only the series that changed, in
steps, wider rollups from narrower ones), and more. The decision is in
[record 44](../../../../spec/decisions/0044-distribution-bins.md).

**Setup:** [`bench/scripts/distributions.py`](../../../scripts/distributions.py) with made-up values of 28 shapes, on a
c8gd.2xlarge (8 cores, 16 GB) that did nothing else, with its local disk. `setup.txt` has the sha256 of the build and the
git tree of `crates/` that it was made from. If nothing else is said, there are 1,000 series with a reading every 10
seconds for 7 days (60 million rows), and the rollup is hourly (168,000 buckets).

Three corrections of rare cases came after that build: the bin of a tiny negative value beside a huge one, the mean of a
range beside huge values, and groups of fewer than 5 rows. On an m8gd.8xlarge, charts of groups took as long with them as
without (147 and 144 ms for 1,000 series, 34 ms for 100).

## Size

One run.

| What a bucket holds | Bytes per bucket and series | Seconds to compute |
|---|--:|--:|
| Average, minimum, maximum, and count | 12.4 | 0.69 |
| `time_weighted_mean` | 23.8 | 0.66 |
| `distribution` | 90.4 | 2.05 |
| `time_weighted_distribution` | 135.9 | 2.15 |

## Percentiles of each hour of a day

The 95th percentile, median of 15 runs in turns, in ms:

| Series | `distribution_quantile`, rollup | The same, raw rows | `approx_quantile`, raw rows | `quantile`, raw rows |
|--:|--:|--:|--:|--:|
| 10 | 8.5 | 10.3 | 9.9 | 7.9 |
| 100 | 17.7 | 57.0 | 55.9 | 37.8 |
| 1,000 | 37.6 | 127.4 | 110.2 | 94.2 |

## Charts of the whole week in buckets of 6 hours

Medians of 7, in ms, rollup / raw rows:

| Chart | 1 series | 100 series | 1,000 series |
|---|--:|--:|--:|
| 95th percentile, `distribution` | 8.9 / 5.8 | 35.4 / 59.3 | 152.2 / 701.8 |
| Groups, `distribution` | 8.9 / 6.0 | 39.7 / 62.7 | 190.1 / 745.3 |
| Share above 50, `time_weighted_distribution` | 10.8 / 6.1 | 49.0 / 107.8 | 203.2 / 611.2 |
| `time_weighted_mean` | 10.3 / 5.8 | 12.6 / 50.8 | 30.2 / 285.3 |
| 95th percentile, `approx_quantile`, which no rollup has | 5.9 | 44.6 | 547.7 |

## How many readings a bucket needs

The 95th percentile from the hourly rollup / the raw rows, medians of 15, in ms. The rollup is read as a table here, so
that it is used whatever its buckets have.

| Readings an hour | Hours of a day: 10 series | 100 series | 1,000 series | Days of a week: 10 series | 100 series | 1,000 series |
|--:|--:|--:|--:|--:|--:|--:|
| 4 | 3.1 / 3.3 | 4.8 / 4.4 | 10.4 / 8.8 | 4.2 / 4.0 | 7.4 / 5.2 | 20.1 / 14.3 |
| 12 | 3.7 / 3.8 | 6.6 / 5.2 | 14.0 / 13.9 | 5.1 / 4.6 | 10.5 / 7.4 | 31.7 / 28.6 |
| 30 | 4.8 / 4.7 | 9.0 / 6.7 | 21.5 / 20.1 | 6.3 / 6.0 | 15.7 / 11.7 | 51.0 / 57.9 |
| 60 | 5.1 / 5.1 | 11.2 / 8.1 | 32.9 / 32.9 | 7.7 / 6.7 | 22.9 / 14.7 | 79.9 / 100.2 |
| 120 | 6.4 / 5.5 | 14.1 / 10.7 | 59.1 / 57.1 | 9.5 / 7.0 | 34.1 / 23.3 | 127.2 / 216.1 |
| 360 | 5.7 / 10.1 | 14.7 / 57.0 | 33.5 / 121.0 | 9.2 / 11.1 | 31.9 / 55.6 | 125.0 / 659.6 |

From 60 readings on, 1,000 series over a week gain from the rollup, and from somewhere between 120 and 360 everything
does. Between, 100 series lose up to 11 ms. With 120 readings, a state still has each value as it is, which is its
largest form.

## Refreshes

Each in a process of its own: all 7 days, and then one late row for each of 20 series. Medians of 3. The peak is the
process's, of its resident memory.

| What a bucket has | 1 hour: all of it, s | Peak MB | 10 minutes: all of it, s | Peak MB | Late rows: 1 hour, s | 10 minutes, s |
|---|--:|--:|--:|--:|--:|--:|
| Average, minimum, maximum, and count | 0.77 | 327 | 0.94 | 398 | 0.04 | 0.07 |
| These and `distribution` | 2.33 | 1,179 | 6.62 | 1,515 | 0.05 | 0.61 |
| These and `time_weighted_distribution` | 2.59 | 1,459 | 7.47 | 1,940 | 0.05 | 0.71 |

A bucket of 10 minutes has 60 readings, so its distribution is nearly as large as they are: such a rollup costs seven
times as long as one without, and queries for a percentile don't use it.

**Rows at once.** How many rows of the rollup a refresh collects before it sorts and writes them, for 10-minute buckets
(a million). On an m8gd.8xlarge (32 cores), medians of 3. Tests and Clippy ran beside the first of the runs with 131,072
rows; the third, with nothing beside it, took as long (6.23 and 7.17 s). `batches.txt` has the sha256 of both builds, which
didn't keep the first value of a run apart yet:

| Rows at once | `distribution`, s | Peak MB | `time_weighted_distribution`, s | Peak MB |
|--:|--:|--:|--:|--:|
| 1,048,576, as for other rollups | 5.09 | 3,454 | 6.23 | 4,486 |
| **131,072** | 6.27 | 2,098 | 7.15 | 2,568 |

For hourly buckets it makes no difference: there are only 168,000 of them.

## Errors, beside the t-digest of `approx_quantile`

Mean and worst error of 20 runs, in points of the share of the values. One hour of 360 rows:

| Shape | p5, bins | p5, t-digest | p50, bins | p50, t-digest | p95, bins | p95, t-digest | share above a value |
|---|--:|--:|--:|--:|--:|--:|--:|
| fan, exactly 0 when off | 0.00 / 0.00 | 0.00 / 0.00 | 0.10 / 0.28 | 0.26 / 0.83 | 0.01 / 0.28 | 0.00 / 0.00 | 0.16 / 0.58 |
| fan, about 0 when off | 0.24 / 1.11 | 0.10 / 0.28 | 0.11 / 0.56 | 0.22 / 0.56 | 0.10 / 0.56 | 0.00 / 0.00 | 0.24 / 0.75 |
| fan, starts slowly | 5.00 / 5.00 | 0.15 / 0.28 | 0.10 / 0.28 | 0.26 / 0.83 | 0.07 / 0.28 | 0.00 / 0.00 | 2.82 / 11.14 |
| three speeds | 0.11 / 0.56 | 0.07 / 0.28 | 0.24 / 0.83 | 0.15 / 0.83 | 0.15 / 0.28 | 0.00 / 0.00 | 0.15 / 0.44 |
| three speeds and off | 0.00 / 0.00 | 0.00 / 0.00 | 0.07 / 0.28 | 0.74 / 1.67 | 0.10 / 0.28 | 0.00 / 0.00 | 0.15 / 0.45 |
| forward, off, back | 0.11 / 0.56 | 0.15 / 0.28 | 0.58 / 3.06 | 0.18 / 0.56 | 0.06 / 0.28 | 0.00 / 0.00 | 0.28 / 1.26 |
| narrow and wide | 4.62 / 5.00 | 0.06 / 0.28 | 0.90 / 5.00 | 0.69 / 1.39 | 0.04 / 0.28 | 0.00 / 0.00 | 3.98 / 12.93 |
| two, far from 0 | 0.07 / 0.28 | 0.12 / 0.28 | 0.01 / 0.28 | 0.71 / 1.67 | 0.07 / 0.28 | 0.00 / 0.00 | 0.21 / 0.50 |
| rounded to 0.5, and off | 0.00 / 0.00 | 0.04 / 0.28 | 0.00 / 0.00 | 0.57 / 1.94 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| even, with a gap | 0.15 / 1.11 | 0.10 / 0.28 | 0.07 / 0.56 | 0.53 / 1.67 | 0.19 / 0.83 | 0.00 / 0.00 | 0.14 / 0.39 |
| U | 5.08 / 7.22 | 0.10 / 0.28 | 0.14 / 0.83 | 0.22 / 0.56 | 4.62 / 7.22 | 0.00 / 0.00 | 0.97 / 7.00 |
| sine wave | 0.17 / 0.56 | 0.11 / 0.28 | 0.11 / 0.28 | 0.24 / 0.56 | 0.17 / 0.56 | 0.00 / 0.00 | 0.24 / 0.76 |
| two levels | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| three levels | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| always the same | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| even | 0.18 / 0.56 | 0.12 / 0.28 | 0.18 / 0.83 | 0.38 / 0.83 | 0.14 / 0.56 | 0.00 / 0.00 | 0.23 / 0.57 |
| ramp | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.14 / 0.24 |
| bell | 0.04 / 0.28 | 0.11 / 0.28 | 0.39 / 0.83 | 0.28 / 1.39 | 0.11 / 0.56 | 0.00 / 0.00 | 0.26 / 0.66 |
| triangle | 0.08 / 0.28 | 0.12 / 0.28 | 0.17 / 0.83 | 0.28 / 0.83 | 0.12 / 0.56 | 0.00 / 0.00 | 0.21 / 0.59 |
| exponential | 0.33 / 1.11 | 0.14 / 0.28 | 0.08 / 0.28 | 0.24 / 1.11 | 0.01 / 0.28 | 0.00 / 0.00 | 0.26 / 0.90 |
| Laplace | 0.07 / 0.28 | 0.14 / 0.28 | 0.22 / 0.56 | 0.19 / 0.56 | 0.06 / 0.28 | 0.00 / 0.00 | 0.21 / 0.52 |
| Student's t, 3 | 0.12 / 0.56 | 0.15 / 0.28 | 0.22 / 0.83 | 0.32 / 1.39 | 0.07 / 0.28 | 0.00 / 0.00 | 0.19 / 0.54 |
| Pareto, 2.5 | 0.17 / 0.56 | 0.11 / 0.28 | 0.21 / 0.83 | 0.29 / 1.11 | 0.01 / 0.28 | 0.00 / 0.00 | 0.16 / 0.59 |
| log-normal, 1 | 0.28 / 0.83 | 0.12 / 0.28 | 0.26 / 0.56 | 0.29 / 0.83 | 0.03 / 0.28 | 0.00 / 0.00 | 0.18 / 0.36 |
| log-normal, 2 | 1.03 / 4.17 | 0.08 / 0.28 | 0.25 / 0.83 | 0.42 / 1.39 | 0.00 / 0.00 | 0.00 / 0.00 | 0.26 / 1.67 |
| a day's temperature | 0.14 / 0.56 | 0.19 / 0.28 | 0.11 / 0.28 | 0.18 / 0.56 | 0.13 / 0.56 | 0.00 / 0.00 | 0.21 / 0.89 |
| counts of about 4 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| 1% spikes | 0.08 / 0.56 | 0.11 / 0.28 | 0.19 / 1.11 | 0.24 / 0.83 | 0.04 / 0.28 | 0.00 / 0.00 | 0.19 / 0.51 |

24 hours of 360 rows each, merged:

| Shape | p5, bins | p5, t-digest | p50, bins | p50, t-digest | p95, bins | p95, t-digest | share above a value |
|---|--:|--:|--:|--:|--:|--:|--:|
| fan, exactly 0 when off | 0.00 / 0.00 | 0.00 / 0.00 | 0.03 / 0.13 | 0.09 / 0.34 | 0.02 / 0.07 | 0.04 / 0.12 | 0.05 / 0.17 |
| fan, about 0 when off | 0.24 / 0.47 | 0.04 / 0.10 | 0.05 / 0.20 | 0.06 / 0.19 | 0.04 / 0.14 | 0.03 / 0.08 | 0.18 / 0.71 |
| fan, starts slowly | 5.00 / 5.00 | 0.04 / 0.14 | 0.54 / 0.93 | 0.08 / 0.27 | 0.36 / 0.52 | 0.03 / 0.07 | 1.31 / 10.72 |
| three speeds | 0.04 / 0.15 | 0.04 / 0.12 | 0.04 / 0.12 | 0.09 / 0.31 | 0.07 / 0.19 | 0.02 / 0.09 | 0.07 / 0.28 |
| three speeds and off | 0.00 / 0.00 | 0.00 / 0.00 | 0.02 / 0.06 | 0.32 / 0.72 | 0.04 / 0.15 | 0.03 / 0.08 | 0.04 / 0.15 |
| forward, off, back | 0.03 / 0.17 | 0.04 / 0.14 | 0.14 / 0.32 | 0.08 / 0.22 | 0.04 / 0.10 | 0.04 / 0.23 | 0.30 / 1.54 |
| narrow and wide | 5.00 / 5.00 | 0.03 / 0.09 | 0.13 / 0.60 | 0.28 / 0.89 | 0.03 / 0.10 | 0.04 / 0.08 | 2.93 / 13.94 |
| two, far from 0 | 0.04 / 0.15 | 0.05 / 0.13 | 0.01 / 0.05 | 0.52 / 1.04 | 0.03 / 0.07 | 0.04 / 0.14 | 0.05 / 0.12 |
| rounded to 0.5, and off | 0.00 / 0.00 | 0.25 / 0.60 | 0.00 / 0.00 | 0.44 / 1.02 | 0.00 / 0.00 | 0.19 / 1.08 | 0.00 / 0.00 |
| even, with a gap | 0.04 / 0.12 | 0.05 / 0.14 | 0.02 / 0.08 | 0.43 / 1.09 | 0.03 / 0.08 | 0.04 / 0.23 | 0.04 / 0.09 |
| U | 4.79 / 5.82 | 0.03 / 0.10 | 0.02 / 0.08 | 0.05 / 0.12 | 4.75 / 6.61 | 0.03 / 0.08 | 0.38 / 4.51 |
| sine wave | 0.24 / 0.39 | 0.03 / 0.06 | 0.04 / 0.12 | 0.09 / 0.15 | 0.25 / 0.43 | 0.03 / 0.09 | 0.19 / 0.72 |
| two levels | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| three levels | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| always the same | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| even | 0.03 / 0.07 | 0.03 / 0.13 | 0.03 / 0.09 | 0.05 / 0.12 | 0.04 / 0.08 | 0.04 / 0.09 | 0.03 / 0.07 |
| ramp | 0.00 / 0.00 | 0.03 / 0.10 | 0.00 / 0.00 | 0.06 / 0.30 | 0.00 / 0.00 | 0.01 / 0.03 | 0.01 / 0.01 |
| bell | 0.03 / 0.08 | 0.02 / 0.07 | 0.05 / 0.14 | 0.07 / 0.25 | 0.03 / 0.13 | 0.04 / 0.12 | 0.06 / 0.15 |
| triangle | 0.05 / 0.09 | 0.03 / 0.07 | 0.05 / 0.13 | 0.06 / 0.30 | 0.03 / 0.10 | 0.03 / 0.10 | 0.03 / 0.10 |
| exponential | 0.10 / 0.24 | 0.03 / 0.10 | 0.06 / 0.16 | 0.06 / 0.16 | 0.02 / 0.05 | 0.04 / 0.12 | 0.05 / 0.15 |
| Laplace | 0.03 / 0.08 | 0.02 / 0.07 | 0.05 / 0.13 | 0.06 / 0.28 | 0.03 / 0.08 | 0.04 / 0.17 | 0.08 / 0.19 |
| Student's t, 3 | 0.05 / 0.13 | 0.04 / 0.09 | 0.06 / 0.19 | 0.04 / 0.10 | 0.04 / 0.09 | 0.03 / 0.14 | 0.13 / 0.38 |
| Pareto, 2.5 | 0.88 / 1.16 | 0.02 / 0.06 | 0.48 / 0.80 | 0.11 / 0.46 | 0.02 / 0.05 | 0.03 / 0.08 | 0.35 / 1.32 |
| log-normal, 1 | 0.37 / 0.94 | 0.04 / 0.12 | 0.06 / 0.27 | 0.05 / 0.15 | 0.02 / 0.08 | 0.02 / 0.07 | 0.25 / 1.76 |
| log-normal, 2 | 12.78 / 13.30 | 0.03 / 0.08 | 8.80 / 9.59 | 0.07 / 0.21 | 0.03 / 0.06 | 0.04 / 0.10 | 6.80 / 21.13 |
| a day's temperature | 0.02 / 0.08 | 0.05 / 0.17 | 0.05 / 0.16 | 0.07 / 0.22 | 0.07 / 0.14 | 0.02 / 0.07 | 0.06 / 0.17 |
| counts of about 4 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.17 / 0.45 | 0.00 / 0.00 |
| 1% spikes | 0.02 / 0.06 | 0.02 / 0.10 | 0.05 / 0.16 | 0.09 / 0.49 | 0.03 / 0.09 | 0.03 / 0.09 | 0.08 / 0.97 |

## Groups

Wrong numbers of groups for the 28 shapes, with 30 to 3,600 rows: `groups.txt`, from the build with those corrections. Of
40 buckets with 60 rows of three speeds and off, the build before found a group too many in one, and now in none. All
others are the same.

Runs: `runs/distributions/`.

## To repeat it

`uv run python bench/scripts/distributions.py MODE`, with `errors`, `rollup`, `hours`, `density`, `refresh`, and `groups`. It needs a
release build of the Python package, and Linux for the peak of the memory. For the rows at once, change
`DISTRIBUTIONS_AT_ONCE` in `crates/timelake/src/rollup.rs`.
