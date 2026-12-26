---
number: 29
title: Windows over each series read in series order only within one partition
status: accepted
decided: 2026-10-19
confidence: medium
raw-data: some
specs: [26]
issues: []
---

# 29. Windows over each series read in series order only within one partition

**Accepted** · decided 2026-10-19 · confidence: medium · raw data: partly · specs: [26](../0026-series-order.md)

## Question

`lead` and `lag` for each series need its rows together and in order. DataFusion moves and sorts all rows for that, though the files are
sorted already. Can the scan give them in order?

## Options

- **`auto`:** merge the files in the order of the series if all of them are in one partition of the table, such as a day, and otherwise let
  DataFusion sort.
- **Always merge,** or **always sort** (`window-series-order` is `true` or `false`).
- **Declare the order of plain scans, too,** with each file split into ranges of bytes, so that other queries can use it.

## Measurements

**Setup:** 2026-10-19, M1 Pro laptop, local disk, IIoT small, best of 7:

| | Sorted by DataFusion | Merged |
|---|---:|---:|
| `gaps`, a day, one file | 260 ms | 215 ms |
| `time-above-limit`, one file | 396 ms | 327 ms |
| `energy`, one file | 81 ms | 84 to 85 ms |
| `gaps`, 7 days, seven files | 1.95 s, 4.3 GB | 3.03 s, 1.5 GB |
| `gaps`, 30 days | 13.1 s, 8.5 GB | 17.4 s, 5.6 GB |

Declaring the order of plain scans, 2026-10-20, TSBS IoT standard, best of 5, without → with:

| | |
|---|---:|
| `avg-daily-driving-duration` | 100 → 185 ms |
| `daily-activity` | 145 → 261 ms |
| `breakdown-frequency` | 121 → 211 ms |
| `avg-load` | 61 → 74 ms |
| `avg-vs-projected-fuel-consumption` | 122 → 101 ms |

**Raw results:** none for the first table. The second one is from
[`experiments/2026-10-20`](../../bench/results/experiments/2026-10-20/README.md), which has it as text, without its runs.

**To repeat it:** `uv run timebench run iiot --scale small --systems timelake --readers timelake`, with
`TIMEBENCH_TIMELAKE_SETTINGS=timelake.window_series_order=true` and `=false`. The second needs a changed build.

## Decision

`auto`. Merging is faster for one file and slower for several. The order of plain scans isn't declared: DataFusion then chooses plans that
keep the order, and most queries take longer.

## How sure we are

Medium. One data set, and the switch between the two ways goes by partitions, not by what is really cheaper.

## What the measurements can't show

- Memory as a limit: merging takes a third to two thirds of it, which counts on small machines.
- Object storage.

## What would change our mind

- A merge of several files that is as fast as the sort. Then `true` could be the default, for its memory.
- A DataFusion that uses an order only where it helps.
