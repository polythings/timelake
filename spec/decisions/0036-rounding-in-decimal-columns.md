---
number: 36
title: Declared rounding is a decimal column that rounds what it gets, and only if the table asks for it
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [11]
issues: [609]
---

# 36. Declared rounding is a decimal column that rounds what it gets, and only if the table asks for it

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [11](../0011-appends.md)

## Question

Many sensors send more digits than anybody needs. How does a table declare that its values may be rounded, and what is stored?

## Options

- **A `decimal(p,s)` column with the setting `round-decimals`:** the column already declares its decimals in every SDK, the command
  line, and SQL. Without the setting, a value with more of them stays an error.
- **A `double` that is rounded before it is stored:** nothing changes for other tools.
- **Decimals chosen for each series,** as few as its values need.
- **Rounding the value in binary,** instead of its decimal text. Not measured: 2.675 becomes 2.67 that way, and 2.68 on paper.

## Measurements

**Setup:** release build at `165f9122`, one column written alone with ZSTD 3. Made-up sensors with a calibration: 200 series of 21,000
readings. `walk` holds a level for a few readings, `noise` doesn't. Bytes for each value.

| Rounded to | `walk`: `double` | `walk`: decimal | `noise`: `double` | `noise`: decimal |
|---|---:|---:|---:|---:|
| not rounded | 0.40 | | 1.07 | |
| 3 decimals | 0.39 | 0.28 | 1.05 | 0.99 |
| 2 decimals | 0.30 | 0.19 | 0.87 | 0.65 |
| 1 decimal | 0.11 | 0.07 | 0.47 | 0.31 |

Decimals chosen for each series take 0.86 bytes on IIoT data, instead of 0.89 with the finest one for all.

Queries on 14.8 million rows: `sum`, `avg`, `min`, and `max` were as fast on decimals as on doubles or faster. `lag`, `rolling_mean`,
`stddev`, and `quantile` were 4% to 20% slower.

**Raw results:** `calibrated.jsonl`, `integers.jsonl`, and `queries.jsonl` in
[`experiments/2026-12-26`](../../bench/results/experiments/2026-12-26/README.md#values-with-a-calibration).

**To repeat it:** tables of the same values as `double`, rounded `double`, and `decimal`, and the sizes of their column chunks. The
measuring scripts aren't in the repository.

## Decision

A decimal column that rounds, off by default. A `double` that is only rounded gains 2% until the rounding makes two readings one,
while the decimal is smaller at the same precision and sums exactly. Rounding is half away from zero, on the shortest decimal text of the
number, once, before anything else sees the row, and with one implementation for all writers. Every append counts the values it
changed. NaN, infinity, and numbers with too many digits stay errors. Decimals for each series aren't worth 3%.

The setting binds Timelake's writers only. Other engines that write through the catalog convert by their own rules: of 200,000 made-up
doubles with three decimals, DuckDB 2.0.1 converted 911 to another `decimal(10,2)` than this rule does. It multiplies the double by
100 and rounds the product, which explains every one of the 200,000.

## How sure we are

High for the rule: a test compares the fast path with the decimal text on random numbers. Medium for the sizes, which depend on the data.

## What the measurements can't show

- Sensors other than the made-up ones.
- How often readings differ only in digits that nobody needs.

## What would change our mind

- Users whose tools can't read decimals.
- A series whose values need far more decimals than the others in its table.
