---
number: 49
title: Distributions
area: SQL functions
status: done
updated: 2026-12-31
versions: [unreleased]
related: [27, 28, 30]
issues: [125, 632]
---

# 49. Distributions

**Done** · updated 2026-12-31 · versions unreleased · milestone: [Time-series SQL](milestones/time-series-sql.md)
· related: [spec 27](0027-rollups.md), [spec 28](0028-function-library.md), [spec 30](0030-signal-aggregates.md)
· decision records: [Distributions in bins of one width, that merge exactly](decisions/0044-distribution-bins.md)

## Summary

A fan that turns at 1,200 rpm for 40 minutes of an hour and is off for 20 has an average of 800 rpm, a speed that it
never had. `distribution(value)` and `time_weighted_distribution(time, value)` keep which values there were, and how
often or for how long, in one small state. A rollup stores it. Percentiles, histograms, the time above a limit, the mean
while running, and the groups that the values fall into are read from it, for any limit that is chosen later and for
wider buckets.

## Design

**Two aggregates** make the state: by rows, and by the time that each value held until the next reading. The second one
reads each series in the order of its time, like the [signal aggregates](0030-signal-aggregates.md), and covers a
group's first to last reading. Called with states, both merge them. **Five functions** read it: `distribution_quantile`,
`distribution_share`, `distribution_mean`, `distribution_groups`, and `distribution_bins`. The
[docs](https://timelake.dev/docs/querying#distributions) describe them.

**The state** is the weight of the values in at most 128 bins:

- The bins have one width, a power of two, and start at its multiples. It is the narrowest that is allowed: at most 128
  bins have values, and none is narrower than a billionth of the largest value.
- Zeros are apart, and values closer to 0 than 1e-290 are zeros. Up to 128 other distinct values are kept as they are.
- Each bin has its number of rows, and their weight. Both are whole numbers (µs for the time), so their sums don't
  depend on an order.
- For the weights by time, the first and last time of each run of readings and its first and last value are there too,
  since the last value holds until the next bucket's first reading.

**The same values give the same bins, in whatever parts and order they are added.** The width follows from the set of
bins that aren't empty, and that set, at any wider width, doesn't depend on the order. So a rollup gives the same answer
as the raw rows, bit for bit, and a test compares them so. A column of a rollup holds it as a struct that other engines
can read:

| Field | Type | |
|---|---|---|
| `exponent` | int | Bins are 2 to this power wide. Null: each has one value, its start |
| `zero_rows`, `zero_weight` | bigint | The zeros |
| `starts`, `rows`, `weights` | list of double, bigint, bigint | The bins |
| `runs` | list of `{first_time, first_value, first_held, last_time, last_value}` | Runs of readings. How long the first value of a run held isn't in the bins |

Weights and runs are null for `distribution`.

**The time a value held** goes to the bucket of its reading only as far as the bucket's last reading. The state has that
reading, so the rest is added when buckets are merged, as for `time_weighted_mean`. Of several readings at one time, the largest counts. The bucket before can have
it, so the first value of a run is kept apart from the bins, with how long it held, and what reads a state adds it. A late row changes the bucket that
it is in, which a refresh computes anew, and the time before and after that bucket follows from the runs. A silence has
no limit ([#673](https://github.com/polythings/timelake/issues/673)).

**Groups** are found in two ways, and rows count for that, not weights, since chance depends on how many there are:

- **By density.** Windows of one width slide over the values, for 12 widths from a third of their span to a 256th. Two
  groups are apart where a valley has less than half the density of the peaks on both sides, and 4 standard deviations
  less than chance would give (3.5 below 120 rows). The width that finds the most groups counts, up to 8 of them.
- **By gaps** that are wider than the groups on either side of them: as many gaps as that is true for at once, and then
  the same inside each group. 5 rows in each group are enough.

A group has at least 5 rows, and 2% of the rows or of the weight. Values that all are at most 8 fixed levels, with 3
rows or more each, are a group each. If only one group is found, the answer is null below 120 rows (an argument), and if
values with 2% of the weight are beyond a wide gap but have fewer than 5 rows.

**Which error is guaranteed:** none in percent, beforehand. The state knows the width of its bins, so an answer has a
bound afterwards: a quantile is off by at most a bin's width, and a share by at most what the bins hold in which its
ends lie.

### Measurements

An hourly rollup of 1,000 series with a reading every 10 seconds for 7 days (60 million rows, 168,000 buckets), on a
c8gd.2xlarge (8 cores) that did nothing else, with its local disk. One run.

| What a bucket holds | Bytes per bucket and series | Seconds to compute |
|---|--:|--:|
| Average, minimum, maximum, and count | 12.4 | 0.68 |
| `time_weighted_mean` | 23.8 | 0.67 |
| `distribution` | 89.8 | 2.02 |
| `time_weighted_distribution` | 132.3 | 2.16 |

The 95th percentile of each hour of a day, median of 15, in ms:

| Series | `distribution_quantile`, rollup | The same, raw rows | `approx_quantile`, raw rows | `quantile`, raw rows |
|--:|--:|--:|--:|--:|
| 10 | 8.7 | 10.6 | 10.2 | 8.2 |
| 100 | 18.1 | 58.2 | 57.4 | 39.1 |
| 1,000 | 35.7 | 126.0 | 111.7 | 93.1 |

Charts of the week in buckets of 6 hours, medians of 7, in ms, rollup / raw rows:

| Chart | 1 series | 100 series | 1,000 series |
|---|--:|--:|--:|
| 95th percentile, `distribution` | 9.1 / 6.0 | 35.7 / 59.9 | 154.8 / 710.0 |
| Groups, `distribution` | 9.5 / 6.1 | 40.3 / 64.8 | 192.2 / 751.7 |
| Share above 50, `time_weighted_distribution` | 11.0 / 6.2 | 50.2 / 107.5 | 204.2 / 624.6 |
| `time_weighted_mean` | 10.6 / 6.0 | 12.4 / 51.1 | 30.6 / 276.5 |
| 95th percentile, `approx_quantile`, which no rollup has | 5.6 | 45.2 | 557.8 |

A refresh of everything, and of one late row in each of 20 series, medians of 3:

| What a bucket has | 1 hour: all of it, s | Peak MB | 10 minutes: all of it, s | Peak MB | Late rows: 1 hour, s | 10 minutes, s |
|---|--:|--:|--:|--:|--:|--:|
| Average, minimum, maximum, and count | 0.77 | 330 | 0.93 | 400 | 0.04 | 0.06 |
| These and `distribution` | 2.29 | 1,179 | 6.61 | 1,524 | 0.05 | 0.60 |
| These and `time_weighted_distribution` | 2.52 | 1,432 | 7.48 | 1,923 | 0.05 | 0.71 |

So a rollup with distributions pays for many series, for data that is dropped, and for buckets with some hundred readings
or more. For a few series the raw rows are as fast. A rollup is used if the table has 64 rows or more for each of its rows, on average, since merging a
state costs as much as adding about 60.

**Which function is answered from it:** only the `distribution` ones. `quantile` is exact, and `approx_quantile` is closer
for some shapes than a distribution is, so both read the raw rows even if a rollup has the distribution of their column.

**A refresh** sorts and writes at most 131,072 rows with distributions at once, instead of a million, since each takes up
to 3 KB in memory. States of another layout, from another version, are refused, as for the other states.

**Errors:** at most 0.4 points of the rank on average for 23 of 28 shapes, and zero for up to 128 different values. The
worst is a tail over many orders of magnitude, with 13 points. Tables: experiments of
[2026-12-26](../bench/results/experiments/2026-12-26/distributions.md) and
[2026-12-31](../bench/results/experiments/2026-12-31/README.md).

**Bins no narrower than a billionth of the largest value.** A millionth was too coarse: an outlier 100,000 times as
large as the rest left 6 bins for them. With a billionth, one a million times as large leaves the rest as they were, and
a billion times as large is no answer. The docs say so.

**As many distinct values as bins.** With 8 instead of 128, the bins of counts (0, 1, 2, …) were narrow, but nothing
said that their values are all at the start. A share above 4 then counted half of the fours: it was off by 15 points on
average, for counts of about 4.

**Several gaps at once.** One gap that is wider than everything on a side of it doesn't exist between 0, 30, 45, and 60.
With that rule, 27 of 40 buckets with 60 rows had too few groups. Now 0.1% do.

**Row groups of 8,192 rows** in a rollup with distributions, unless its definition says otherwise. One thread reads a
row group and merges its states, which takes most of a query's time, and the default of a million rows left one thread
with all of it.

**Rows and weights apart.** If the groups count weights, a row that weighs as much as 60 others looks like 60 rows, and
chance among 20 of them like groups. So the state has both numbers, for about a byte more a bin.

**What was chosen from,** with the numbers: [decision 44](decisions/0044-distribution-bins.md).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D71 | One state, at most 128 bins of one power-of-two width, serves percentiles, histograms, shares, and groups | Accepted ([why](decisions/0044-distribution-bins.md)) |
| D72 | One group is an answer from 120 rows on, several with fewer, of which a rare one can be missing | Accepted ([why](decisions/0044-distribution-bins.md)) |

## Open questions and issues

- [#125](https://github.com/polythings/timelake/issues/125) Quantiles from rollups
- [#632](https://github.com/polythings/timelake/issues/632) Averages while running, duty cycle, and groups of values

## History

- 2026-12-26: built.
- 2026-12-31: tested through refreshes by series, in steps, and after deletions; less memory for a refresh; measured
  again.
