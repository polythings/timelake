---
number: 93
title: A bucket isn't put together from narrower buckets and rows
status: rejected
decided: 2027-01-02
confidence: medium
raw-data: all
specs: [27]
issues: [808]
---

# 93. A bucket isn't put together from narrower buckets and rows

**Rejected** · decided 2027-01-02 · confidence: medium · raw data: in the repository · specs: [27](../0027-rollups.md)

## Question

A refresh computes a bucket of a wide rollup from narrower ones only if all of them are right. If a few late rows came after the
narrower rollup's refresh, the whole bucket is computed from the table's rows, a day for a few minutes. Should it be put together
instead, from the narrower buckets that are right and the rows of the others? And should a query do the same?

## Options

- **Only from narrower buckets that are all right, or from rows,** as it is.
- **From both,** split by time: narrower buckets where nothing changed, and rows for the time in between.
- **From both, split by time and series:** the rows of the series that changed in a narrower bucket, and the bucket for all others.
  Not measured. It reads the same files, since each has rows of most series, but sorts and groups fewer rows.
- **Keep the narrower rollups ahead,** so that the case is rare. [Decision 89](0089-narrower-rollups-first.md) does this.

## Measurements

**Setup:** commit 7af71b59b and the same with the change, 2 January 2027, a shared machine that was busy with other jobs, 6 processors for
the process, a local disk. 300 million made-up readings of 30,000 series on one day, in 1,000 files that overlap, and seven rollups from
1 minute to 1 day that are up to date. Then 3 million more rows in 10 files. A share of them is late, and spread over the whole day. The limit
for queries is 5 GB. Each cell has two runs, in turns, in seconds.

| Late rows | Rollup of 1 minute, as it is / from both | Then the other six | Rollup of days alone, the others behind |
|---|---:|---:|---:|
| none | 0.4 / 0.4 | 1.8–2.1 / 1.8–2.1 | 38–40 / 0.6–0.9 |
| 2% | 6.4–6.5 / 5.7–6.0 | 3.2–3.5 / 3.1 | 31–32 / 27–32 |
| 20% | 5.6–6.0 / 5.2–7.3 | 5.1–5.2 / 5.0–5.5 | 26–28 / 24–27 |

The first two cells without late rows are from three later runs of each. Peak memory of the days alone is 8.6 to 9.2 GB in all cases
with late rows, and 0.33 instead of 8.7 GB without any. Both gave the same buckets.

A query by day over all series, while the rollups lack rows of which 5% are late, takes 17.5 to 18.6 s as it is and 15.7 to 17.9 s from
both, and reads the same.

**Raw results, the change, and how to repeat it:**
[`bench/results/experiments/2027-01-02/mixed-buckets/`](../../bench/results/experiments/2027-01-02/mixed-buckets/README.md).

## Decision

Measured, and not built. In the usual run, where the narrower rollups are refreshed first, the wide ones find what they need, so nothing
changes. If a wide rollup is refreshed or queried alone, it only helps when no row is late: even 2% late rows are in nearly every
minute of the day, so nearly all of the day is read from rows. That case isn't worth a second way to compute buckets, each of
which has to be right with deletes, corrections, and rows that come during a refresh.

## How sure we are

Medium. The runs were on a busy machine, two of each, and the seconds differ by up to a third between equal runs. But what is read and how
much memory it takes is the same with and without the change wherever rows are late, and that doesn't depend on the machine.

## What the measurements can't show

- Late rows that come close together, such as the hours after an outage of a few devices. Then most of the day is untouched, and its
  buckets could be used.
- Tables on object storage, where reading less counts for more.

## What would change our mind

- Days that are often queried or refreshed alone while the narrower rollups are behind.
- Late rows that are usually from a small part of the day.
