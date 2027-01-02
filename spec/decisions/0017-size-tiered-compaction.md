---
number: 17
title: Appends merge files of similar size
status: accepted
decided: 2026-10-12
confidence: medium
raw-data: some
specs: [19]
issues: [68, 69, 70]
---

# 17. Appends merge files of similar size

**Accepted** · decided 2026-10-12 · confidence: medium · raw data: partly · specs: [19](../0019-compaction.md)

## Question

Many small appends leave many small files. Which files does the maintenance in an append merge, and when?

## Options

- **Size-tiered:** once 8 files of similar size are in a partition, they become one. A row is so rewritten a few times, not with every
  merge.
- **One file for each partition, always:** the fewest files, but each merge writes the whole partition again.
- **Only in a separate run,** as services for Iceberg do.

Only the first one was built, and measured against tables without any maintenance in the appends.

## Measurements

**Setup:** October 2026, TSBS IoT (500 trucks, 3 days, 23.3 million rows in 1,728 commits), M1 Pro laptop, tables on RustFS with a delay added
to each request ([V0.md](../../bench/results/V0.md)).

| | Timelake, merging in appends | Iceberg, plain appends | Lance |
|---|---:|---:|---:|
| Data files after the load | 286 | 1,729 | 1,729 |
| Time of the load | 434 s | 1,607 s | 817 s |
| p50 of a commit | 163 ms | 922 ms | 425 ms |
| p95 | 620 ms | 1,132 ms | 863 ms |
| Longest | 3.7 s | 2.5 s | 1.2 s |

Of Timelake's files, 24 to 45 for each table are live, and the others are only kept for running queries. It made 235 merges.

**Raw results:** `*.v0-s3-*.jsonl` in [`bench/results`](../../bench/results), for the queries on these tables.

**To repeat it:** `uv run timebench run tsbs-iot --target s3 --systems timelake,iceberg,lance`.

## Decision

Appends merge size-tiered (D19), and `timelake maintain` rewrites each partition into one file. Tables stay fast to read without a job beside
them, and the load is still faster than the others'. The cost is in the slowest appends, which wait for a merge.

## How sure we are

Medium. That merging in appends works was measured. That size-tiered is the best way to choose the files was taken from what is known of
such trees, and not compared with another way here.

## What the measurements can't show

- How often each byte is rewritten, against other ways to choose.
- Late rows: a small file that overlaps many large ones ([#69](https://github.com/polythings/timelake/issues/69)).
- What part of the difference to the other systems is from merging, and what from faster commits.

## What would change our mind

- A measured plan that rewrites each byte at most once ([#68](https://github.com/polythings/timelake/issues/68)).
- Writers that answer first and maintain afterwards. The slowest appends would then no longer count.
