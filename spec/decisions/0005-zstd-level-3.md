---
number: 5
title: ZSTD at level 3 is the default codec
status: accepted
decided: 2026-10-18
confidence: low
raw-data: all
specs: [5]
issues: []
---

# 5. ZSTD at level 3 is the default codec

**Accepted** · decided 2026-10-18 · confidence: low · raw data: in the repository · specs: [5](../0005-file-layout.md)

## Question

Which compression do data files have by default?

## Options

- **ZSTD, level 3,** as before.
- **ZSTD, level 1:** less work to write, slightly larger.
- **LZ4 and Snappy:** faster to read, and larger.

Higher levels of ZSTD, GZIP, and Brotli weren't measured.

## Measurements

**Setup:** 2026-10-18, commit `7bdccb5` with uncommitted changes (from before the history was rewritten, so it isn't in the
repository any more), M1 Pro laptop, local disk. TSBS IoT standard after maintenance, 17 queries, each in a process of its own, one
run of each codec with 5 repeats. Geometric means.

| Codec | First run | Best repeat | Size of the data |
|---|---:|---:|---:|
| ZSTD 3 | 25.8 ms | 11.5 ms | 200 MB |
| ZSTD 1 | 20.0 ms | 11.1 ms | 204 MB |
| LZ4 | 21.4 ms | 12.3 ms | 242 MB |
| Snappy | 19.3 ms | 10.8 ms | 277 MB |

The first runs were worked out from the raw results for this record. ZSTD 3 was measured first, so it may have paid for a cold disk
cache that the others found warm.

**Raw results:** the runs `codec-zstd3`, `codec-zstd1`, `codec-lz4`, and `codec-snappy` in
[`experiments/2026-10-18`](../../bench/results/experiments/2026-10-18/README.md) (experiment 3).

**To repeat it:** `uv run timebench run tsbs-iot --scale standard --systems timelake --readers timelake --checkpoints maintained
--runs 5` for a table of each codec. The property `write.parquet.compression-codec` sets it. The runs don't say how the tables were
written.

## Decision

ZSTD 3 stays the default, since on object storage the size counts twice: for the price of storage, and for the bytes that a query
waits for. Snappy's files are 39% larger, and its best repeats 6% faster. The codec is a property of the table
(`write.parquet.compression-codec`, `write.parquet.compression-level`), so whoever has other needs can change it.

## How sure we are

Low for ZSTD 3 against ZSTD 1: one run of each, 4% apart, and 2% in size. High that LZ4 and Snappy make larger files on this data.

## What the measurements can't show

- Object storage, for which the decision was made.
- The time to write, for appends and for merges.
- Floats with other encodings: this was a day before they changed to dictionaries ([decision 6](0006-floats-in-dictionaries.md)).
- Higher levels for data that is merged once and then stays.

## What would change our mind

- ZSTD 1 being clearly faster in appends or merges, at the same size. That is quick to measure.
- Queries on S3 that wait for decompression rather than for bytes.
