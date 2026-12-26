---
number: 33
title: Whole numbers are written with a dictionary or as differences, whichever is smaller
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [5]
issues: [55, 608]
---

# 33. Whole numbers are written with a dictionary or as differences, whichever is smaller

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [5](../0005-file-layout.md)

## Question

How are int, long, decimal, and time columns encoded in Parquet? All but the time column had a dictionary, which is large
for a number that counts up and for sensor values that are declared as decimals.

## Options

- **Both, and keep the smaller chunk:** each column chunk is encoded with a dictionary and as differences between neighbours
  (`DELTA_BINARY_PACKED`).
- **A dictionary only,** as before.
- **Differences only.**
- **A dictionary in appends, both in merges:** files of small appends are merged soon.
- **Byte-stream-split** of decimals.

## Measurements

**Setup:** release builds at `165f9122` and `e1937f061`, c8gd.2xlarge that did nothing else, local disk, ZSTD 3. Bytes for
each value; best of five reads. TSBS and IIoT benchmark data as decimals, and made-up counters and ids.

| Column | Dictionary | Differences | Smaller of both |
|---|---:|---:|---:|
| IIoT readings | 1.81 | 1.31 | 1.31 |
| TSBS DevOps | 0.80 | 0.36 | 0.36 |
| TSBS IoT, diagnostics | 0.68 | 0.75 | 0.68 |
| A number that counts up in each series | 1.912 | 0.004 | 0.004 |
| 200 different ids of 64 bits | 1.0 | 8.1 | 1.0 |
| Encoding an IIoT value | 25 ns | | 36 ns |

Appends of made-up data with 8 decimal columns, median of 40, and the size of ten of them:

| Rows in an append | Dictionary | Differences | Both |
|---|---:|---:|---:|
| 10,000 | 3.3 ms, 1.9 MB | 3.1 ms, 1.2 MB | 3.8 ms, 1.2 MB |
| 1,000,000 | 58 ms, 132 MB | 49 ms, 76 MB | 73 ms, 76 MB |
| The merge of ten with 1,000,000 | 711 ms | 633 ms | 947 ms |

**Raw results:** `encodings.jsonl`, `integers.jsonl`, `queries.jsonl`, and `appends.jsonl` in
[`experiments/2026-12-26`](../../bench/results/experiments/2026-12-26/README.md#sensor-values-and-counters-as-whole-numbers-608-55-609),
with reading times, queries, and all sizes.

**To repeat it:** write tables with the setting `integer-encoding` as `dictionary`, `delta`, and `dictionary-or-delta`, and
compare the column chunks. The measuring scripts aren't in the repository.

## Decision

Both, everywhere, and each column chunk keeps the smaller one. Neither encoding is good for all columns: differences alone make
some ids eight times as large, and a dictionary alone makes a counter hundreds of times as large. Appends do it as well, for up to
0.5 ms more with 10,000 rows, and files that are 26% to 43% smaller. The setting `integer-encoding` chooses one of the two.

## How sure we are

High for the sizes, which are exact and differ by a lot. Medium for appends, which were timed on local disk only.

## What the measurements can't show

- The upload of an append to object storage, where the larger files of a dictionary alone should cost more.
- Many queries at once.
- Appends of columns with few different values, which take the same time and get no smaller.

## What would change our mind

- Appends to object storage that are faster with a dictionary alone, although its files are larger.
- A sample of a chunk that tells the smaller encoding reliably, so that nothing is encoded twice.
