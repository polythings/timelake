---
number: 23
title: Filters are applied while decoding on local disk, and not on object storage
status: accepted
decided: 2026-10-17
confidence: high
raw-data: some
specs: [23]
issues: [75]
---

# 23. Filters are applied while decoding on local disk, and not on object storage

**Accepted** · decided 2026-10-17 · confidence: high · raw data: partly · specs: [23](../0023-filter-pushdown.md)

## Question

Parquet files can be read in two steps: the columns of the filter first, and the others only for the rows that pass. Is that faster?

## Options

- **`auto`:** on for local files, off on object storage.
- **Always on,** or **always off.** The setting `filter-pushdown` still allows both.

## Measurements

**Setup:** 2026-10-17 and 2026-10-18, M1 Pro laptop, release build, TSBS standard after maintenance, each query in a process of its own.
Geometric means, first run / best repeat.

| | Off | On, with the filters reordered |
|---|---:|---:|
| TSBS IoT, local disk, 12 queries | 29.7 / 10.7 ms | 29.4 / 10.2 ms |
| TSBS DevOps, local disk, 15 queries, two rounds | 30.6 / 16.5, 30.6 / 16.2 ms | 28.9 / 15.6, 29.2 / 15.5 ms |
| TSBS IoT, RustFS, 20 ms per request, 50 MiB/s per response, 17 queries | 125 / 12.5 ms | 147 / 11.9 ms |
| The same without a limit of the throughput | 102 / 12.5 ms | 115 / 11.5 ms |

On local disk, queries that keep few rows gain up to 40%, and those that keep most rows lose up to 20%.

**Raw results:** experiments 2, 4, 8, and 9 in [`experiments/2026-10-18`](../../bench/results/experiments/2026-10-18/README.md). More in
[PERFORMANCE.md](../../bench/results/PERFORMANCE.md#p8-filter-pushdown-by-store-2026-10-17).

**To repeat it:** `uv run timebench run tsbs-iot --scale standard --systems timelake --readers timelake --checkpoints maintained`, with
`TIMEBENCH_TIMELAKE_SETTINGS=timelake.filter_pushdown=true` and `=false`.

## Decision

The default follows the store. Reading in two steps costs one more round trip for each group of rows, and a query that finds nothing in its cache
waits for it: 13% to 18% on object storage. On a local disk it saves 4% to 5%.

## How sure we are

High for the direction on both. The gain on local disk is small.

## What the measurements can't show

- Real S3. The delay was simulated.
- Readers that ask the same again and again from their cache: they gain with `true` on object storage, too.
- Filters that keep nearly nothing on very wide tables.

## What would change our mind

- A reader that decides by query, from how many rows a filter keeps ([#75](https://github.com/polythings/timelake/issues/75)).
- Both steps in one round trip.
