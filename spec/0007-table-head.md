---
number: 7
title: One-request table state and version checks
area: Tables and storage
status: done
updated: 2026-12-24
versions: [0.3.0, 0.6.0, 0.7.0, unreleased]
related: [2, 21, 22]
issues: [133]
---

# 7. One-request table state and version checks

**Done** · updated 2026-12-24 · versions 0.3.0, 0.6.0, 0.7.0, unreleased · milestone: [Fast first queries on object storage](milestones/fast-first-queries.md)
· related: [spec 2](0002-commits.md), [spec 21](0021-reader.md), [spec 22](0022-block-cache.md)
· decision records: [Connections aren't opened early](decisions/0026-no-early-connections.md)

## Summary

Each commit also writes a head object with the table's metadata, live files, the last-value index and Parquet footers, so a cold query plans after one GET instead of six or seven dependent requests. Readers validate it with a listing or a check for the next version, and may reuse a checked version for `version-check-interval`.

## Design

**Status:** P1–P3 built and measured (2026-10-14). From a laptop, cold `one-truck-latest` went 502 → 314 ms on S3 with P1, and 810 → 213 ms on Tigris with P1–P3 ([`bench/results/PERFORMANCE.md`](../bench/results/PERFORMANCE.md)). The WASM reader and TypeScript client read the head too. Decisions taken on 2026-10-14 are recorded below.

**Goal:** a cold query learns everything it needs to plan in one GET, so a small query takes two dependent round trips (table state, then data or the last-value index) instead of six or seven.

**The head object.** After each commit, the writer also writes `<table>/metadata/timelake-head` with the state of the current version:
- the whole `vN.metadata.json` (schema, partition spec, sort order, properties, snapshots), so writers can commit from a head-loaded table too. With the default limits it is tens of KB and compresses well.
- the live data files: path, partition, row count, size, sequence numbers, and per column the bounds and counts (what the manifests hold).
- the last-value index while it fits the inline budget, otherwise only its path (in the metadata).
- P2: the Parquet footers and page indexes of the live files, in the same budget.

**Decided:**
1. **Validate the head on every load.** Results are always as current as before; trusting the head stays P6's opt-in staleness bound. How (refined while building P2):
   - **Cold load** (the process has no version of the table): on stores that list by prefix (S3, GCS, Azure, local disk), LIST `metadata/v` together with the head GET. The listing names the newest version, so a current head is confirmed in the same round trip and an outdated one is skipped for the metadata chain. Without this, the check for `vN+1` was a second round trip on the critical path, and once footers came from the head (P2) nothing overlapped it. A LIST costs like a PUT on S3 ($0.005 per 1,000), once per table per process.
   - **Warm load** (the process has version N): check whether `vN+1.metadata.json` exists and `vN.metadata.json` is unchanged (expiry deletes both in time), at once and with no head download. Queries start the check and the scan awaits it; a stale version makes the scan reload the table and plan the newest one. `Lake::table()` and writers wait for it.
   - **Plain HTTPS** (no listing): GET the version hint with the head, then the deferred check.
2. **How to check for `vN+1`, per store:** a HEAD request by default; a LIST of the exact name (one key, `max-keys=1`) on Tigris, where a HEAD of a missing key takes 285 ms and the LIST 40 ms. Storage option `timelake_freshness_check=head|list` overrides it; `list` needs S3, GCS or Azure. The metadata chain uses the same check.
3. **One inline budget** for optional sections, `timelake.head-inline-bytes`, default 1 MiB: the last-value index first, then (P2) footers. The files and metadata are always in the head.
4. **Format: pluggable, Arrow IPC by default.** The head's content is format-neutral: string properties plus named Arrow tables (`metadata`, `files`, `columns`, `last_values`). A `HeadCodec` encodes it, and the head's header (`TLHD`, header version, table version, codec name) names the codec, so readers decode any head whose codec they have. Built in: `arrow` (Arrow IPC streams, zstd) and `json` (Arrow's JSON rows plus serde schemas; it has no NaN and no infinity, so a last-value index with one stays out of the head, and readers take it from its file). Avro, Vortex, BSON or Parquet are one more codec each (all have Arrow bridges), registered with `Lake::register_head_codec`. Tables choose with `timelake.head-format` (`none`: no head; a writer without the chosen codec deletes the head rather than leave a stale one).

**Writing it.** Iceberg metadata is written exactly as before and `vN+1.metadata.json` stays the commit point, so DuckDB, Spark and PyIceberg see no change. The head is a cache of that commit, written in the background like the version hint (P4), so commits don't get slower. The writer reads the first bytes of the stored head (version and ETag) and replaces it only with a conditional write on that ETag, so racing writers never move it back to an older version. One of the same version is kept if it is of the same table; that takes a read of the whole head, but only where one of that version is there. One of a higher version is usually of a commit made since, but a table that was dropped without a marker ([spec 3](0003-object-store-catalog.md)) can have left it. So the writer reads the first kilobyte of that version's metadata file. If the file isn't this table's, or is gone, a listing decides: the head is replaced if no version is newer than the writer's own. Without the listing, a slow writer could take a version that has expired for one of a dropped table, as expiry deletes many files at once, in no order that is known. The TypeScript writer does the same, but its write has no condition. If it opened the table without a head of its version, it doesn't know the table's files, and finds them after its commit (below). The local disk has no conditional updates. There, the writers of one process compare and write one after another, and only another process can still put an older head over a newer one. A writer whose conditional write is refused reads the stored head again, up to 20 times: the one that got in between can be older than its own. A commit knows its new file list from its base when the base was loaded from a head, so writing the head reads no manifests.

**The files of a table without a current head.** With several writers, the head is often a version or two behind when one of them opens the table, and a process that runs for one append only finds what the one before it has left. A TypeScript writer then reads manifests for its head, up to `timelake.head-read-bytes` (default 4 MiB, 0 for none):
- **From an outdated head.** It has the files of an earlier version. If the manifests left from that version still count as many files and rows, all of those files are still there, and only the manifests added since are read: one for each append. If a commit has merged or rewritten manifests, the writer reads the ones that the snapshots since then added or removed files with, and finds them by the manifest lists of those snapshots, for up to four between the head's snapshot and the current one. A merge itself adds no files, so the merged manifest isn't read. The files found must be as many, with as many rows, as the current manifest list counts. So the cost depends on what changed, and not on the size of the table.
- **From all manifests**, if there is no head, or the table isn't built on its version any more (a rollback), or snapshots in between have expired. A commit that merges the manifests, one that rewrites some (compaction, retention), and an expiry have read them anyway, and keep the files for the head.

Why 4 MiB: with 10,000 data files of 3 columns, the manifests have 3.2 MiB, and the head has 0.6 MiB. Reading those manifests takes a WebAssembly writer 93 ms of CPU time (on a laptop), once. Its memory grows to 33 MiB, about as much as with a current head, which has the same files (32 to 35 MiB). A writer that doesn't know the files needs 4 MiB. A commit that also merges the manifests needs 92 MiB. More columns make manifests larger, since they have statistics of each: with 3,000 files of 102 columns, they have 10 MiB, over the limit.

If that is over the limit, or fails, the writer deletes a head that it would replace, and readers go by the metadata files. One of the next eight appends merges the manifests and writes a head again. The engine has no such limit: it reads in the background, and keeps manifests in its cache.

**Reading it.** The head and the listing (or the version hint) are read at the same time. A table without a head (another engine, an older Timelake, a head removed by orphan-file cleanup) loads exactly as before, with no extra round trip; a listing or hint newer than the head skips the head.

**Measured round trips** (unit test `cold_queries_read_the_head_first`): cold `latest` 3 → 1, cold filtered scan 6 → 2.

**Known limit:** on plain HTTPS (no listing), if an older Timelake (which writes no heads) commits more than `write.metadata.previous-versions-max` (20) times after a newer one wrote a head, and expiry deletes `vN+1.metadata.json`, a reader can trust the old head. Fix: delete `metadata/timelake-head` after writing a table with an old version, or upgrade every writer.

**P2, footers.** The head carries the Parquet footers (encoded with `ParquetMetaDataWriter`, page indexes included) of the newest files, newest partition first, in what the last-value index leaves of the budget. The writer reads each new file's footer once in the background (one GET) and keeps footers in memory, so later heads don't read them again. A process that keeps no metadata takes them from the head it replaces instead. Footers from the head go into the lake's metadata cache ([spec 21](0021-reader.md)) and are decoded for the scan that needs them.

**P3, warm connections.** While the head GET and the listing are in flight, a cold load sends a few small HEAD requests (on the version hint), so the data reads that follow find open connections. Storage option `timelake_warm_connections`. Measured on S3 and Tigris: at most about 20 ms off cold scans, nothing on point queries, so it is off by default.

**Cost option.** `timelake_version_lookup=hint` makes a cold load read the version hint instead of listing (one more round trip, no LIST). Options are named for the request they change, not for an outcome ("cheap"), so the trade-off is visible; the docs explain each one and why its default was chosen. Requests per operation and their prices are documented in the storage docs ("Requests and cost").

**TypeScript client and WASM reader.** The client GETs the head and the hint together; the WASM reader decodes heads written with the built-in codecs (the codecs and header live in `timelake-format` under its `head` feature, shared with the engine). A HEAD for `vN+1` runs alongside the query's data reads; if a newer version exists, the result is dropped and the query reruns on the metadata chain from `vN+1`. `latest` answers from the inline index without a request, and scans open files from inline footers.

### Staleness bound (P6, built 2026-10-17)

Setting `version-check-interval` (table, session; default 1 s, the planning cache's old lifetime): a reader uses a
version it loaded or checked that long without the per-query check; writers always check, and a process sees its own
commits at once. `0s` checks on every query (one query's lookups share one check). A check that fails is no check: its
query has the error, and the next one checks again. If a query can't be planned with the version at hand, for example
because it names a column that isn't there, the reader checks as well, and plans again if there is a newer version: only
scans wait for the check otherwise, and such a query has none ([#369](https://github.com/polythings/timelake/issues/369)).
A load that another query started, and that this one waited for (#56), doesn't count as its check if it began before the
query. Once the process has seen a version, no query joins a load that began earlier.
If a scan finds a newer version with another schema, it reads that one, as long as every column of the query is still
the same one there, by name, field id, and type. If not, it stops (`Error::Outdated`), since the query can mean another
column. Then the whole query is planned again, once, where the session has its text: Python, the CLI, and Rust's
`sql_with_stats`. A `DataFrame` is a plan already, so its error reaches the caller.
Unit test: a warm `latest` takes 1 → 0 round trips. Not measured on
S3 yet. The TypeScript client follows the table's setting too unless it is given `cacheMs` (2026-10-21; it reused a
version for 5 s before). Not built: a head pointer on S3 Express One Zone, for single-digit-millisecond checks.

## Open questions and issues

- [#133](https://github.com/polythings/timelake/issues/133) Head pointer on S3 Express One Zone for millisecond version checks

## History

- 2026-10-14: P1–P3 built and measured (SPEC.md §19.2)
- 2026-10-17: P6 staleness bound built
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 18; specs regrouped one per feature, with milestones on the roadmap.
- 2026-10-21: the TypeScript client reuses a version for the table's `version-check-interval` unless given `cacheMs`.
- 2026-12-23: the engine's check for a newer version also checks that the version it has is still there, and a head
  counts only if its version is the newest one listed (#256).
- 2026-12-23: a last-value index with NaN or infinity stays out of a `json` head (#306).
- 2026-12-24: heads that the WebAssembly writer writes can be read. arrow-ipc 59 wrote the lengths of compressed buffers
  with 4 bytes there, so every reader fell back to the manifests ([#327](https://github.com/polythings/timelake/issues/327)).
- 2026-12-24: a commit replaces a stored head of the same version that is another table's, as a late commit to a table
  dropped without a marker leaves it (#277).
- 2026-12-24: a failed check for a newer version isn't remembered for the rest of `version-check-interval`, in the engine
  and the TypeScript client ([#351](https://github.com/polythings/timelake/issues/351)).
- 2026-12-24: it replaces one of a higher version, too, if a dropped table left it. That one stayed until the new table
  had come so far, and readers that go by the head read the dropped table until then
  ([#397](https://github.com/polythings/timelake/issues/397)).
- 2026-12-24: a running process finds columns that another program renamed or added (#369).
- 2026-12-24: a shared writer without the table's files deletes an outdated head only if the version after it has expired.
- 2026-12-24: a shared writer that doesn't know the table's files finds them for the head, from an outdated head and what
  changed since, or from the manifests, up to `timelake.head-read-bytes`. Before, it left or deleted the stored head
  ([#428](https://github.com/polythings/timelake/issues/428)).
- 2026-12-24: on the local disk, the writers of a process no longer put an older head over a newer one, and a writer that
  others get ahead of tries 20 times instead of 5.
