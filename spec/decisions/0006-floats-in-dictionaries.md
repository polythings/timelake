---
number: 6
title: Floats are written with a dictionary, and with byte-stream-split where it gets too large
status: accepted
decided: 2026-10-19
confidence: high
raw-data: some
specs: [5]
issues: [55, 74]
---

# 6. Floats are written with a dictionary, and with byte-stream-split where it gets too large

**Accepted** · decided 2026-10-19 · confidence: high · raw data: partly · specs: [5](../0005-file-layout.md)

## Question

How are columns of floating point numbers encoded in Parquet? They were byte-stream-split until then, and plain DataFusion read a
benchmark's files with dictionaries 3 to 5 times as fast as Timelake read its own table.

## Options

- **Byte-stream-split:** the bytes of all values, regrouped by position, so that ZSTD finds more to compress.
- **Dictionary:** each different value once, and small numbers that point to it. A column chunk with too many values falls back to
  another encoding, here byte-stream-split.
- **Plain.**
- **ALP:** made for decimals that are stored as floats. Parquet and its Rust library don't have it yet
  ([#74](https://github.com/polythings/timelake/issues/74)). Not measured then.

## Measurements

**Setup:** 2026-10-19, M1 Pro laptop, local disk, release builds, tables written by Timelake. Best of 7.

| | Byte-stream-split | Dictionary | Plain |
|---|---:|---:|---:|
| TSBS DevOps, size | 610 MB | 842 MB | 924 MB |
| `double-groupby-all` | 436 ms | 279 ms | 576 ms |
| `high-cpu-all` | 274 ms | 136 ms | 399 ms |
| IIoT, last 5 days, size | 366 MB | 119 MB | |
| 4 million random doubles, size | 28.6 MB | 30.0 MB (falling back) | |
| Their `avg` and `max` for each device | 25.5 ms | 27.1 ms (falling back) | |

**Where the dictionary ends.** TSBS IoT standard, 17 queries, geometric means of two rounds:

| Limit of a dictionary | First run | Best repeat | TSBS IoT, size | One day of IIoT, size |
|---|---:|---:|---:|---:|
| 1 MiB, Parquet's default | 21.8 ms | 10.5 ms | 331 MiB | 24.7 MB |
| 128 KiB | 20.9 ms | 9.7 ms | 331 MiB | 71.2 MB |
| 32 KiB | 22.0 ms | 9.5 ms | 328 MiB | |
| None (byte-stream-split) | 23.3 ms | 10.8 ms | 305 MiB | |

**Raw results:** the runs `dict-*` and `bss-*` in
[`experiments/2026-10-19`](../../bench/results/experiments/2026-10-19/README.md) for the second table. None in the repository for the
first one. The write-up is in [PERFORMANCE.md](../../bench/results/PERFORMANCE.md#p8-float-encoding-2026-10-19).

**To repeat it:** `uv run timebench run tsbs-devops --scale standard --systems timelake --readers timelake`, with tables whose setting
`float-encoding` is `dictionary` and `byte-stream-split`. The limit of the dictionary has no setting: that was a changed build.

## Decision

A dictionary with Parquet's limit of 1 MiB, and byte-stream-split once it is full. Sensors have few different values: industrial
data takes a third of the space, and scans of DevOps metrics up to half the time. Values that are all different lose about 5%. The
setting `float-encoding` brings the old encoding back.

## How sure we are

High for these kinds of data: the differences are far above the noise, and three data sets agree on speed.

## What the measurements can't show

- Object storage. TSBS DevOps is 38% larger with dictionaries, which counts more there.
- Real sensors. Only benchmarks were measured then.
- The best limit for each column: 128 KiB was a few percent faster on one data set, and three times as large on another.

## What would change our mind

- ALP in Parquet and in the engines that read our tables (#74).
- Data for which the files with dictionaries are much larger, and queries no faster.
