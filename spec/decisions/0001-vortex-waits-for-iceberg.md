---
number: 1
title: Data files stay Parquet, and Vortex waits until Iceberg has it
status: put-off
decided: 2026-10-11
confidence: high
raw-data: all
specs: [5, 47]
issues: [191]
---

# 1. Data files stay Parquet, and Vortex waits until Iceberg has it

**Put off** · decided 2026-10-11 · confidence: high · raw data: in the repository · specs: [5](../0005-file-layout.md), [47](../0047-format-boundaries.md)

## Question

Should a table's data files be Vortex instead of Parquet? Vortex is a newer columnar format that is made for fast random
access.

## Options

- **Parquet** for all data files, as now.
- **Vortex** for all data files. Iceberg's specification allows Parquet, Avro, and ORC only, so other engines couldn't read
  the tables.
- **Vortex only where Timelake alone reads,** such as a cache on local disk. Not built.

## Measurements

**Setup:** 2026-10-11, M1 Pro laptop (10 cores, not idle), the same rows in both formats. DuckDB 1.5.6 with its `vortex`
extension, and DataFusion 55.2 with `vortex-datafusion` 0.88 in a small Rust reader. Local disk, and RustFS with 20 ms added to each
request. Geometric mean over the queries of each query's best of 3 repeats, in seconds, through DataFusion. The number in
brackets is Vortex divided by Parquet. The first runs, which find nothing in a cache, have a column of their own.

| Workload | Queries | Parquet | Vortex | First runs: Vortex / Parquet | Requests per query (first run) |
|---|---:|---:|---:|---:|---|
| TPC-H SF10, local | 22 | 0.340 | 0.192 (0.57) | 0.55 | |
| ClickBench 10%, local | 43 | 0.034 | 0.023 (0.67) | 0.76 | |
| TSBS IoT, local, sorted by series and time | 12 | 0.060 | 0.047 (0.78) | 0.78 | |
| One truck, local, sorted | 5 | 0.018 | 0.005 (0.25) | 0.35 | |
| TPC-H SF10, 20 ms | 22 | 0.859 | 0.779 (0.91) | 0.99 | 192, 360 |
| ClickBench 10%, 20 ms | 43 | 0.130 | 0.144 (1.10) | 1.33 | 35, 92 |
| TSBS IoT, 20 ms, sorted | 12 | 0.193 | 0.213 (1.10) | 1.16 | 24, 25 |
| One truck, 20 ms, sorted | 5 | 0.099 | 0.124 (1.25) | 1.48 | 9, 11 |

Size of TSBS IoT sorted by truck and time, both written by DuckDB: 195 MB as Parquet, 224 MB as Vortex. Row counts were the
same for all queries. More numbers, also through DuckDB: [VORTEX.md](../../bench/results/VORTEX.md).

**Raw results:** `*.fmt-*.jsonl` and `*.rs-*.jsonl` in [`bench/results`](../../bench/results).

**To repeat it:** [`bench/README.md`, "Phase 0 engine comparison"](../../bench/README.md#phase-0-engine-comparison-runpy), with
`--engine datafusion-rs` and `--engine datafusion-rs-vortex`.

## Decision

Data files stay Parquet (D16, D27). On object storage, where the tables are, a first run with Vortex takes as long as with Parquet or up to 48% longer, and in
Timelake's order of rows its files are 15% larger. That isn't worth tables that no other engine can read. On local disk it is
1.3 to 4 times as fast, so it stays a candidate for files that only Timelake reads, and for data files once Iceberg has the format.

## How sure we are

High that it doesn't pay on object storage today, since two engines agree. High on compatibility: that is Iceberg's
specification, not a measurement.

## What the measurements can't show

- Real S3, with its limits on throughput. The delay was simulated.
- Writing with Timelake's own writer: DuckDB wrote both formats.
- Vortex 0.88 only. Its versions before 1.0 change quickly.
- The first runs through DuckDB are too high for both formats ([#560](https://github.com/polythings/timelake/issues/560)). The
  table above doesn't use them.

## What would change our mind

- Iceberg lists Vortex as a data file format ([#191](https://github.com/polythings/timelake/issues/191)).
- Vortex needs as few requests as Parquet on object storage.
