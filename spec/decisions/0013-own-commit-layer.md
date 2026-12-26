---
number: 13
title: Timelake has a commit layer of its own on iceberg-rust's types
status: accepted
decided: 2026-10-11
confidence: high
raw-data: none
specs: [2, 47]
issues: [189]
---

# 13. Timelake has a commit layer of its own on iceberg-rust's types

**Accepted** · decided 2026-10-11 · confidence: high · raw data: none · specs: [2](../0002-commits.md), [47](../0047-format-boundaries.md)

## Question

iceberg-rust can append to a table and read it. Can Timelake use it for its commits, extend it, or does it need its own?

## Options

- **A commit layer of its own** on the public types of iceberg-rust: it writes manifests and manifest lists itself.
- **iceberg-rust's transactions,** as they are.
- **A fork** with the missing operations.

## Measurements

**Setup:** 2026-10-11, iceberg-rust 0.10.1, a trial program on a local disk, tables in Iceberg v2 and v3.

| | iceberg-rust 0.10.1 |
|---|---|
| Append, partitions by day, reads that skip partitions | Works |
| 8 appends at once from an old version | All rows there |
| Plain DuckDB reads the tables | Yes |
| Replace files in one commit (compaction) | Missing |
| Commit delete files | Missing |
| Commit to a branch | Missing |
| Merge manifests | Missing |
| Delete the files of expired snapshots | Missing |
| Add any of these from outside | Not possible, the parts are private |
| Time of a commit over 100 small ones | 12 ms, growing to 25 to 29 ms |

**Raw results:** none in the repository. The table is from
[`spikes/iceberg-write/README.md`](../../spikes/iceberg-write/README.md).

**To repeat it:** `git checkout e868475fc^ -- spikes/iceberg-write` brings the program back. Run it with the newest iceberg-rust.

## Decision

Timelake writes its commits itself (D13), and uses iceberg-rust for the types. Compaction, deletes, merged manifests, and cleaning up are
most of what Timelake is for, and none of them could be added from outside. No fork was needed, since the types to write manifests and
metadata are public.

## How sure we are

High. It was read in the source and tried, not estimated. What was built since needed all of these operations.

## What the measurements can't show

- Later versions of iceberg-rust, which may have some of the operations.
- Speed: the two weren't compared.

## What would change our mind

- iceberg-rust has these operations, and lets a program take part in a commit: the head, the last-value index, and the check after a
  commit have to go along.
- [Spec 47](../0047-format-boundaries.md): the engine is to use a shared library for tables instead of iceberg-rust.
