---
number: 34
title: ALP for doubles waits until DuckDB can read it
status: put-off
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [5]
issues: [74]
---

# 34. ALP for doubles waits until DuckDB can read it

**Put off** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [5](../0005-file-layout.md)

## Question

ALP stores doubles that are short decimals as whole numbers and keeps their exact bits. Parquet has it, and arrow-rs 60 can write
it. Should Timelake?

## Options

- **Not now:** a dictionary, and byte-stream-split where it gets too large.
- **ALP for every column of doubles.**
- **ALP as a choice for each column chunk.** Not built.

## Measurements

**Setup:** a program on arrow and parquet 60.3, c8gd.2xlarge, one file for each column, row groups of 1,048,576 rows, pages of
20,000. Mean of a set's columns: bytes for each value, and nanoseconds to decode it, best of seven.

| Data | As now | ALP, ZSTD 3 | ALP alone | Declared decimal, differences |
|---|---:|---:|---:|---:|
| TSBS DevOps | 0.80, 1.8 | 0.69, 1.5 | 0.76, 0.6 | 0.36, 2.1 |
| TSBS IoT, readings | 2.36, 3.9 | 1.30, 2.9 | 1.32, 2.5 | 0.92, 3.7 |
| TSBS IoT, diagnostics | 0.68, 3.1 | 0.69, 3.2 | 0.90, 2.7 | 0.75, 4.0 |
| IIoT | 1.90, 3.5 | 1.98, 2.9 | 2.47, 0.9 | 1.31, 1.7 |
| Made up, calibrated, levels that hold | 0.40, 3.4 | 0.75, 5.5 | 8.55, 1.5 | |
| Made up, calibrated, noise | 1.07, 2.5 | 1.73, 8.8 | 7.40, 1.3 | |

**Raw results:** `alp.jsonl` in
[`experiments/2026-12-26`](../../bench/results/experiments/2026-12-26/README.md#alp-in-parquet-74-put-off), with a filter that keeps
1%.

**To repeat it:** a program that writes each column with parquet 60 and `Encoding::ALP`, dictionary off, and the settings above.
The one used isn't in the repository.

## Decision

Not now. DuckDB can't read ALP, so a table with it would be closed to a tool that Timelake promises to work with, and Timelake isn't
on arrow-rs 60. It also isn't better everywhere: calibrated values get 62% to 86% larger, so it could only be a choice for each
column chunk. Whoever knows the decimals of a column declares them, which is smaller than ALP in most sets.

## How sure we are

High that it can't be the default for every column. Medium for the times: one machine, one thread, data in memory.

## What the measurements can't show

- Object storage, and queries in Timelake.
- How often a column has short decimals that nobody declared.
- What a choice for each chunk costs on writing.

## What would change our mind

- A DuckDB release that reads ALP, and Timelake on arrow-rs 60. Then measure it as a third way for each chunk, on time as well as
  size: without ZSTD it decodes up to four times as fast as now.
