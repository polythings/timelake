---
number: 19
title: Loads check every value, though that takes longer
status: accepted
decided: 2026-12-25
confidence: high
raw-data: all
specs: [11, 16]
issues: [463, 464]
---

# 19. Loads check every value, though that takes longer

**Accepted** · decided 2026-12-25 · confidence: high · raw data: in the repository · specs: [11](../0011-appends.md), [16](../0016-import.md)

## Question

A load could change values without an error: `1.239` became `1.24`, and the older of two rows with the same time could win, since pieces of a
file were read at once. What may it cost to prevent that?

## Options

- **Read files in order, with the table's types, and check that each value stays as it is.**
- **As before:** faster, and sometimes wrong.
- **A setting to turn the check off.** Not built: nobody can want other values than those in the file.

## Measurements

**Setup:** 2026-12-25, c8gd.2xlarge that did nothing else, release builds, local disk, six runs of each, medians.

| | Before | With the check | |
|---|---:|---:|---:|
| 5 million rows of CSV | 3.01 s | 3.35 s | +11% |
| 10 million rows of Parquet | 6.08 s | 6.39 s | +5% |
| 50,000 JavaScript objects, times as numbers | 116.9 ms | 127.6 ms | +9% |
| 50,000 JavaScript objects, times as text | 119.3 ms | 133.0 ms | +11% |

**Raw results:** `loads.jsonl` and `objects.jsonl` in
[`experiments/2026-12-25`](../../bench/results/experiments/2026-12-25/README.md).

**To repeat it:** the commands are in the README of that folder.

## Decision

Every value is checked, and a load that would change one stops with an error that names the row and the column. A load that is 5% to 11% faster
and sometimes wrong isn't worth having. The faster sort of the same day ([decision 20](0020-numbered-series-sort.md)) saved much more
than that.

## How sure we are

High. The ranges of the runs don't overlap, and the machine did nothing else.

## What the measurements can't show

- Rows with many text columns, or with decimals, for which the check may cost more.
- Loads from S3.

## What would change our mind

- Nothing would bring the wrong values back. A faster way to check is welcome.
