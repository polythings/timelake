---
number: 2
title: DataFusion is the engine inside Timelake, not DuckDB
status: accepted
decided: 2026-10-12
confidence: medium
raw-data: all
specs: [21]
issues: []
---

# 2. DataFusion is the engine inside Timelake, not DuckDB

**Accepted** · decided 2026-10-12 · confidence: medium · raw data: in the repository · specs: [21](../0021-reader.md)

## Question

Compaction, rollups, rules, and Timelake's own reader run queries inside Timelake's processes. Which engine do they embed?

## Options

- **DataFusion:** Rust and Arrow, as Timelake is. Table providers, optimizer rules, operators, and aggregates can be added from
  outside.
- **DuckDB, embedded:** fast, and known to users. It is C++, which makes builds for other platforms harder, and changes to its
  scans or optimizer have to be extensions in C++.
- **Polars:** fast, but made for data frames. Its SQL had no time buckets, and failed on four ClickBench queries.
- **No engine:** everything by hand. Not measured.

The [page on the embedded engine](../engine.md) compares them in more detail.

## Measurements

**Setup:** 2026-10-11, M1 Pro laptop (10 cores, 32 GB, not idle), local SSD, plain Parquet files. DuckDB 1.5.6, DataFusion
54.1.0 from Python, Polars 2.0.0. Best of 3 repeats of each query, geometric mean over the queries, relative to the fastest
engine for the suite.

| Suite | DuckDB | DataFusion | Fastest |
|---|---:|---:|---|
| TSBS IoT, 12 queries | 1.43 | 1.32 | Polars |
| TPC-H SF10, 22 queries | 1.11 | 1.65 | Polars |
| ClickBench 10%, 43 queries | 1.15 | 1.00 | DataFusion |

All engines gave the same number of rows. Details: [BASELINE.md](../../bench/results/BASELINE.md).

**Raw results:** `tsbs_iot.jsonl`, `tpch.jsonl`, and `clickbench.jsonl` in [`bench/results`](../../bench/results).

**To repeat it:** [`bench/README.md`, "Phase 0 engine comparison"](../../bench/README.md#phase-0-engine-comparison-runpy).

## Decision

DataFusion is embedded (D3), and DuckDB is the main way for users to query the tables with another engine. The speed didn't
decide it: DataFusion is about as fast on scans and aggregates by time, and slower on joins of many tables, which
time-series queries rarely have. What decided it is that Timelake can add its own scans, rewrites, and aggregates in Rust, without a border
between two languages.

## How sure we are

Medium. The first version was built on it right away, and the comparison that was planned before, one compaction and one rollup
refresh in both engines, was never made. What was built since (deduplication on read, the last-value index in queries, rollup
routing, newest-first scans) relies on being able to extend the engine.

## What the measurements can't show

- Memory, the size of the binary, and how well each merges sorted files.
- Object storage: all files were on the local disk.
- Today's versions: Timelake is on DataFusion 55, and DuckDB is at 2.0.

## What would change our mind

- A kind of query that matters for time series, and that DataFusion can't be made to run well.
- An embedded DuckDB whose scans and optimizer can be extended from Rust.
