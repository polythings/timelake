# Experiments of 2026-12-26: distributions (#125, #632)

Measured again, with the refreshes of today, on [2026-12-31](../2026-12-31/README.md).

How exact, how large, and how fast the engine's distributions are. The decision, with what else was tried, is in
[record 44](../../../../spec/decisions/0044-distribution-bins.md).

**Method:** [`bench/scripts/distributions.py`](../../../scripts/distributions.py), made-up values of 28 shapes with one
seed. The rule for groups was written with other shapes and another seed. "Too few" and "too many" compare with the
number of groups that a shape was made of; "not sure" is a null, for one group below 120 rows.

## Groups

Of 40 runs: too few groups, too many, not sure.

| Shape | Groups | 30 rows | 60 rows | 120 rows | 240 rows | 360 rows | 1,440 rows | 3,600 rows |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| fan, exactly 0 when off | 2 | 0, 0, 1 | ok | ok | ok | ok | ok | ok |
| fan, about 0 when off | 2 | ok | ok | ok | ok | ok | ok | ok |
| fan, starts slowly | 2 | 0, 0, 4 | 0, 0, 1 | 0, 1, 0 | 0, 2, 0 | ok | ok | ok |
| three speeds | 3 | 2, 0, 9 | ok | ok | ok | ok | ok | ok |
| three speeds and off | 4 | 0, 0, 11 | 0, 1, 0 | ok | ok | ok | ok | ok |
| forward, off, back | 3 | 0, 0, 3 | ok | ok | ok | ok | ok | ok |
| narrow and wide | 2 | 0, 0, 9 | ok | ok | ok | ok | ok | ok |
| two, far from 0 | 2 | ok | ok | ok | ok | ok | ok | ok |
| rounded to 0.5, and off | 2 | ok | ok | ok | ok | ok | ok | ok |
| even, with a gap | 2 | 0, 0, 38 | 0, 0, 7 | ok | ok | ok | ok | ok |
| U | 2 | 0, 0, 39 | 0, 0, 6 | 2, 0, 0 | ok | ok | ok | ok |
| sine wave | 2 | not sure | not sure | 40, 0, 0 | ok | ok | ok | ok |
| two levels | 2 | 0, 0, 6 | ok | ok | ok | ok | ok | ok |
| three levels | 3 | ok | ok | ok | ok | ok | ok | ok |
| always the same | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| even | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| ramp | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| bell | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| triangle | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| exponential | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| Laplace | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| Student's t, 3 | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| Pareto, 2.5 | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| log-normal, 1 | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| log-normal, 2 | 1 | 0, 1, 39 | not sure | 0, 0, 2 | ok | ok | ok | ok |
| a day's temperature | 1 | not sure | not sure | ok | ok | ok | ok | ok |
| counts of about 4 | 1 | not sure | 0, 3, 37 | ok | ok | ok | ok | ok |
| 1% spikes | 1 | not sure | not sure | 0, 0, 4 | 0, 2, 0 | 0, 2, 0 | ok | ok |

The sine wave has most values at its two ends, and too few rows to tell that at 120.

## Errors, beside the t-digest of `approx_quantile`

24 hours of 360 rows merged, 20 runs: mean and worst error, in points of the share of the values.

| Shape | p5, bins | p5, t-digest | p50, bins | p50, t-digest | p95, bins | p95, t-digest | share above a value |
|---|--:|--:|--:|--:|--:|--:|--:|
| fan, exactly 0 when off | 0.00 / 0.00 | 0.00 / 0.00 | 0.05 / 0.10 | 0.07 / 0.27 | 0.04 / 0.08 | 0.03 / 0.12 | 0.02 / 0.09 |
| fan, about 0 when off | 0.19 / 0.45 | 0.04 / 0.13 | 0.04 / 0.10 | 0.05 / 0.20 | 0.02 / 0.07 | 0.03 / 0.06 | 0.15 / 0.68 |
| fan, starts slowly | 5.00 / 5.00 | 0.05 / 0.16 | 0.50 / 0.95 | 0.06 / 0.24 | 0.36 / 0.45 | 0.04 / 0.14 | 4.67 / 15.14 |
| three speeds | 0.04 / 0.16 | 0.05 / 0.14 | 0.04 / 0.15 | 0.07 / 0.28 | 0.05 / 0.13 | 0.04 / 0.22 | 0.06 / 0.18 |
| three speeds and off | 0.00 / 0.00 | 0.00 / 0.00 | 0.02 / 0.05 | 0.45 / 0.96 | 0.04 / 0.14 | 0.03 / 0.13 | 0.04 / 0.18 |
| forward, off, back | 0.03 / 0.07 | 0.04 / 0.12 | 0.11 / 0.35 | 0.08 / 0.34 | 0.04 / 0.09 | 0.03 / 0.07 | 0.40 / 1.91 |
| narrow and wide | 5.00 / 5.00 | 0.04 / 0.10 | 0.25 / 0.76 | 0.35 / 0.76 | 0.03 / 0.07 | 0.04 / 0.15 | 5.00 / 18.42 |
| two, far from 0 | 0.04 / 0.10 | 0.04 / 0.13 | 0.01 / 0.05 | 0.52 / 1.20 | 0.03 / 0.07 | 0.03 / 0.14 | 0.04 / 0.18 |
| rounded to 0.5, and off | 0.00 / 0.00 | 0.17 / 0.54 | 0.00 / 0.00 | 0.38 / 0.86 | 0.00 / 0.00 | 0.25 / 1.22 | 0.00 / 0.00 |
| even, with a gap | 0.03 / 0.07 | 0.04 / 0.13 | 0.04 / 0.07 | 0.40 / 0.79 | 0.04 / 0.10 | 0.03 / 0.10 | 0.02 / 0.08 |
| U | 4.82 / 6.20 | 0.03 / 0.12 | 0.02 / 0.06 | 0.07 / 0.30 | 4.79 / 6.49 | 0.03 / 0.06 | 0.77 / 5.49 |
| sine wave | 0.21 / 0.34 | 0.02 / 0.06 | 0.07 / 0.17 | 0.07 / 0.15 | 0.19 / 0.43 | 0.03 / 0.19 | 0.11 / 0.23 |
| two levels | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| three levels | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| always the same | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| even | 0.03 / 0.08 | 0.03 / 0.09 | 0.03 / 0.12 | 0.05 / 0.20 | 0.02 / 0.05 | 0.03 / 0.10 | 0.03 / 0.06 |
| ramp | 0.00 / 0.00 | 0.03 / 0.10 | 0.00 / 0.00 | 0.06 / 0.30 | 0.00 / 0.00 | 0.01 / 0.03 | 0.01 / 0.01 |
| bell | 0.03 / 0.08 | 0.04 / 0.19 | 0.05 / 0.12 | 0.07 / 0.66 | 0.04 / 0.10 | 0.03 / 0.09 | 0.06 / 0.21 |
| triangle | 0.03 / 0.13 | 0.03 / 0.08 | 0.05 / 0.14 | 0.05 / 0.17 | 0.02 / 0.07 | 0.05 / 0.14 | 0.03 / 0.09 |
| exponential | 0.11 / 0.29 | 0.04 / 0.14 | 0.07 / 0.14 | 0.05 / 0.17 | 0.02 / 0.03 | 0.04 / 0.22 | 0.07 / 0.17 |
| Laplace | 0.02 / 0.10 | 0.04 / 0.10 | 0.04 / 0.14 | 0.05 / 0.12 | 0.03 / 0.13 | 0.03 / 0.09 | 0.05 / 0.11 |
| Student's t, 3 | 0.06 / 0.16 | 0.04 / 0.23 | 0.05 / 0.14 | 0.08 / 0.38 | 0.04 / 0.12 | 0.03 / 0.12 | 0.11 / 0.31 |
| Pareto, 2.5 | 0.90 / 1.27 | 0.03 / 0.09 | 0.45 / 0.69 | 0.06 / 0.24 | 0.02 / 0.07 | 0.03 / 0.09 | 0.55 / 1.39 |
| log-normal, 1 | 0.32 / 0.74 | 0.02 / 0.07 | 0.04 / 0.12 | 0.07 / 0.42 | 0.02 / 0.07 | 0.02 / 0.17 | 0.11 / 0.38 |
| log-normal, 2 | 12.75 / 13.78 | 0.04 / 0.09 | 8.92 / 9.49 | 0.06 / 0.14 | 0.02 / 0.06 | 0.04 / 0.13 | 10.51 / 20.73 |
| a day's temperature | 0.02 / 0.06 | 0.04 / 0.12 | 0.09 / 0.20 | 0.06 / 0.19 | 0.08 / 0.20 | 0.04 / 0.10 | 0.07 / 0.31 |
| counts of about 4 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.19 / 0.45 | 0.00 / 0.00 |
| 1% spikes | 0.02 / 0.07 | 0.02 / 0.05 | 0.05 / 0.19 | 0.05 / 0.17 | 0.03 / 0.08 | 0.03 / 0.13 | 0.04 / 0.12 |

## Rollups

An hourly rollup of 1,000 series with a reading every 10 seconds for 7 days (60 million rows, 168,000 buckets), on a
c8gd.2xlarge (8 cores) that did nothing else, with its local disk. One run.

| What a bucket holds | Bytes per bucket and series | Seconds to compute |
|---|--:|--:|
| Average, minimum, maximum, and count | 12.1 | 0.51 |
| `time_weighted_mean` | 22.8 | 0.52 |
| `distribution` | 88.4 | 1.83 |
| `time_weighted_distribution` | 130.5 | 2.05 |

Charts in buckets of 6 hours, medians of 7, in ms, rollup / raw rows:

| Chart | 1 series | 100 series | 1,000 series |
|---|--:|--:|--:|
| 95th percentile, `distribution` | 8.3 / 6.3 | 67.0 / 60.1 | 126.2 / 714.5 |
| Groups, `distribution` | 8.4 / 6.1 | 70.7 / 64.4 | 156.2 / 755.0 |
| Share above 50, `time_weighted_distribution` | 9.8 / 6.8 | 82.3 / 108.0 | 157.2 / 624.1 |
| `time_weighted_mean` | 10.8 / 6.1 | 13.4 / 51.8 | 33.4 / 278.5 |
| 95th percentile, `approx_quantile`, which no rollup has | 6.1 | 47.3 | 562.4 |

- **For 1,000 series,** a chart from the rollup takes a quarter to a sixth of the time. For one series the raw rows are
  faster, by 2 to 3 ms, and for 100 the two are close: merging a state costs as much as adding about 60 rows.
- **Row groups.** `rollup-one-row-group.json` is the same with row groups of a million rows, where 1,000 series took 761
  ms from the rollup. `row-groups.txt` has six sizes; the table is in the record.

Runs: `runs/distributions/`. `few-rows.txt` has the groups by the number of rows, from the engine's code in a harness
that isn't in the repository.
