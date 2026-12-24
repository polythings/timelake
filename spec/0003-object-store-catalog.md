---
number: 3
title: Object-store catalog
area: Tables and storage
status: done
updated: 2026-12-23
versions: [0.1.0, unreleased]
related: [2, 7, 32]
---

# 3. Object-store catalog

**Done** · updated 2026-12-23 · versions 0.1.0, unreleased · milestone: [v0: a maintenance-free time-series table on S3](milestones/v0.md)
· related: [spec 2](0002-commits.md), [spec 7](0007-table-head.md), [spec 32](0032-rest-catalog.md)

## Summary

Tables are committed through the object store alone: `vN.metadata.json` written with put-if-absent, plus a version
hint, in the layout of Iceberg's Hadoop catalog. Plain DuckDB and Spark read the tables with no catalog service, and
concurrent writers need nothing but the bucket.

## Design

- **Layout:** `<table>/metadata/vN.metadata.json`, committed with a conditional write that fails if the version
  exists (S3 `If-None-Match`; GCS and Azure preconditions) and confirmed by a listing ([spec 2](0002-commits.md)), and `<table>/metadata/version-hint.text`, updated after
  each commit, in the background since the two-step commit ([spec 2](0002-commits.md)).
- **Readers:** plain DuckDB `iceberg_scan('<table dir>')` and Spark's HadoopCatalog read the newest version through
  the hint. The Timelake reader finds it with a listing or the head ([spec 7](0007-table-head.md)).
- **Lake:** a lake is a prefix in a bucket; `timelake-tables.json` lists its tables.
- **Stores:** any store with conditional writes, and listings that show a file as soon as it is written: S3, GCS, Azure, R2, Tigris, MinIO, RustFS, local disk. HTTPS for
  reading only.
- **Testing the store:** before an opened lake creates its first table in object storage, it writes an object of its
  own (`<namespace>/<uuid>.probe`) twice and deletes it. If the store takes the second write, or answers that it has no
  conditional writes, the create fails and names the store. The object isn't one of the table's files, and lies beside
  the tables, not under one: a drop of the same table by another process can't delete it between the two writes, which
  would look like a store that ignores the condition. Two PUTs and a DELETE per opened lake that creates tables;
  `timelake_conditional_write_check=off` skips them. A test write that fails proves nothing, so it fails the create
  too; credentials that may write only the table's own prefix get an error that says so. A probe that can't be deleted
  stays, and keeps an otherwise empty namespace in `namespaces()`. Opening a table doesn't test the store, since that would cost every writer the requests.
- **CI** runs writers that race on RustFS (`crates/timelake/tests/s3_compatible.rs`), as a service container on
  localhost.
- **Later:** the REST catalog ([spec 32](0032-rest-catalog.md)) can serve the same layout, adding commit queueing,
  caching and scan planning; tables don't change.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D17 | v0 catalog layout is Hadoop-catalog compatible: `<table>/metadata/vN.metadata.json` committed with put-if-absent, plus `version-hint.text`. Plain DuckDB `iceberg_scan('<table dir>')` and Spark's HadoopCatalog read tables with no catalog service. A REST endpoint can serve the same layout later. | Accepted |

## Open questions and issues

None open.

## History

- 2026-10-12: built in v0 (D17)
- 2026-10-19: moved from SPEC.md into spec 4, then into this spec when the specs were regrouped one per feature.
- 2026-12-23: creating a table tests the store's conditional writes; CI tests commits on an S3-compatible server (#28).
- 2026-12-23: a commit is confirmed by a listing, and creating a table checks that no newer versions of an older table
  are there (#256).
