---
number: 32
title: The reader has a table provider of its own, not iceberg-datafusion
status: accepted
decided: 2026-10-20
confidence: medium
raw-data: none
specs: [21, 47]
issues: []
---

# 32. The reader has a table provider of its own, not iceberg-datafusion

**Accepted** · decided 2026-10-20 · confidence: medium · raw data: none · specs: [21](../0021-reader.md), [47](../0047-format-boundaries.md)

## Question

iceberg-rust has a finished connection to DataFusion, `iceberg-datafusion`. Does Timelake's reader use it?

## Options

- **A table provider of its own:** it reads Timelake's manifests, and plans DataFusion's scans of Parquet files itself.
- **`iceberg-datafusion`** 0.10.1.

## Measurements

The two weren't timed against each other. What `iceberg-datafusion` 0.10.1 does was read in its source:

- A scan is one stream, so one core decodes a whole table.
- It doesn't go through DataFusion's Parquet reader, and so has no skipping of pages, no cache of footers, no splitting of files, and no
  statistics.
- It bypasses Timelake's block cache.
- It skips files only by the filters that it can translate.

The reader also needs places for removing duplicates, for the last-value index, for the newest rows first, and for the order of the series.

**Raw results:** none, there was no measurement.

**To repeat it:** look at the source of the newest version, or time `SELECT avg(…)` over one table through both.

## Decision

The reader has its own table provider (D24). On `iceberg-datafusion`, its scan and its filters would have to be replaced anyway, and what is left is
a connection to the catalog, which Timelake has.

## How sure we are

Medium. The reasons are facts about one version, and no measurement says how much each counts.

## What the measurements can't show

- Later versions, which may read through DataFusion's own Parquet scan.

## What would change our mind

- `iceberg-datafusion` plans scans of files through DataFusion's Parquet reader, and lets a program add its own rules.
