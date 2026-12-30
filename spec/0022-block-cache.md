---
number: 22
title: Block cache
area: Reading
status: done
updated: 2026-12-26
versions: [0.5.0, 0.7.0, unreleased]
related: [3, 7, 21, 23]
issues: [42, 71, 85, 88, 278, 469, 636, 671, 708, 713]
---

# 22. Block cache

**Done** · updated 2026-12-26 · versions 0.5.0, 0.7.0, unreleased · milestone: [Fast first queries on object storage](milestones/fast-first-queries.md)
· related: [spec 3](0003-object-store-catalog.md), [spec 7](0007-table-head.md), [spec 21](0021-reader.md), [spec 23](0023-filter-pushdown.md)
· decision records: [The block cache is in memory, with blocks and requests of 1 MiB](decisions/0024-block-cache-one-mebibyte.md), [Queries don't read ahead](decisions/0027-no-read-ahead.md), [No cache service for several machines yet, the disk cache first](decisions/0042-no-shared-cache-service.md), [A lake has at most 64 reads of data open at the same time](decisions/0047-open-reads.md), [The first read of a footer is as long as the footer is likely to be](decisions/0068-first-read-of-a-footer.md), [The limit of 64 open reads stays, though most of the 5 s it saved came after the answer](decisions/0071-open-reads-again.md)

## Summary

A caching layer under every read: immutable objects (data files, manifests, index files) in 1 MiB blocks, in memory and optionally on local disk shared by processes, with a read's missing blocks fetched together in GETs of at most 1 MiB. Repeat queries on S3 run at local speed.

## Design

**Status:** built 2026-10-17. Measured on the benchmark instance on S3 (`bench/results/PERFORMANCE.md`, "P5"):
repeat runs of TSBS IoT 54 → 16 ms (geometric mean) with no requests, 1 / 4 / 16 clients 22 / 94 / 288 → 133 / 339 /
398 queries/s; TSBS DevOps repeats 85 → 27 ms. A second process with the disk cache warm: IoT first runs 151 → 71 ms.
256 KiB blocks gained nothing and cost more requests on first runs, so 1 MiB is the default.

**Why.** Within one process, table metadata, manifests and footers are already cached in memory, but every repeat
query on object storage fetches its data again. In the weekly run of 2026-10-16 on S3, repeat runs took 32 ms
(`one-truck-last-hour`, 4 requests) against 3 ms on local disk, and 135 ms (`cpu-max-all-8`, 8 requests) against
14 ms; 16 clients on S3 reached about half the local throughput. One request per query remains either way: the check
for a newer table version, which P6 addresses.

**Design.**
- A caching layer wraps the object store, so every read goes through it: DataFusion's Parquet reads, manifests,
  manifest lists, the last-value index and footers.
- Only immutable objects are cached: `*.parquet` and `*.avro` (data files, manifests, manifest lists, last-value
  index files), whose names carry a UUID and which Timelake never rewrites. The version hint, the head, table
  listings, `vN.metadata.json` and `timelake-tables.json` always go to the store, so freshness is as before.
- Objects are cached in aligned blocks (`timelake_cache_block_bytes`, default 1 MiB). A read takes the blocks it
  covers; missing blocks next to each other are fetched in one ranged GET, and concurrent reads of the same missing
  block share one fetch. The store's answer also gives the object's size, recorded with its blocks; a block whose
  length doesn't fit that size is treated as missing.
- Writes of cacheable objects put their blocks in the cache too, so a process reads what it just wrote without a
  request. Deleting an object drops its blocks.
- Two levels: memory (least recently used blocks evicted past `timelake_cache_memory_bytes`, default 256 MiB), and
  optionally local disk, shared by every process on the machine (`timelake_cache_disk_bytes`, default 4 GiB, in
  `timelake_cache_dir`, default the OS cache directory). Disk blocks are written to a temporary name and renamed into
  place; a process that finds the directory over its cap deletes the least recently used blocks (by modification
  time, refreshed on use at most once a minute). A block deleted while another process reads it is fetched again.
- `timelake_cache = off | memory | disk`: memory by default for object stores and HTTPS, off for local disk.
- Hits, misses and bytes fetched are counted per lake (`Storage::cache_stats`, `Lake.cache_stats()` in Python, and
  per run in the benchmark output).
- The blocks are the read-ahead: a sorted file has a series' neighbouring times in the same block, so a read isn't
  widened further (#84, measured: no request for the hours before and the machine's other tags).
- Table metadata (manifest lists, manifests, last-value indexes, footers) is kept parsed in one cache per lake, bounded
  by the estimated memory of what it holds (`timelake_metadata_cache_bytes`, default 256 MiB, `0` for none), the least
  recently used dropped first. Budgets by count, as before, let the memory depend on the tables: a footer of 300
  measurement columns takes about 0.4 MB, more with more row groups and pages, so 8,192 of them would take 3 GB.
- A footer is in that cache once: encoded, as a head carries it, until a scan needs it, and decoded from then on. All
  sessions share it; DataFusion's own cache of footers (one per session) isn't used for a lake's files. A scan holds the
  footers of its files while it runs, so it reads each at most once with any budget.
- Not in the budget: loaded table versions with their file lists (#278), and the footers a running query holds.
- The first read of a footer (#636, [why](decisions/0068-first-read-of-a-footer.md)): no metadata of a table says how long the end of a file is (page indexes and footer), but
  in Timelake's files it follows from the columns, the row groups, and the pages. So it is worked out for each file, a
  little too long rather than too short, since a second read costs a round trip: for each column 450 bytes, 150 more for
  each row group, and for each page 60, or 180 if the column isn't of numbers. At least 64 KiB. Measured: 3 KB with 5
  columns and 100,000 rows, 231 KB with 102 columns and a million rows, and 685 KB with 302.
- Reads open at once (`timelake_open_reads`, default 64, [why](decisions/0071-open-reads-again.md)): the limit is where requests are
  sent, below the block cache, and counts a read of a data file until its last byte has arrived. A task of its own reads
  the body, so a stream that nobody polls for a while doesn't keep its place. Reads of metadata and writes don't wait.
  It keeps the number of new connections low, and so the name look-ups, of which AWS drops those above 1,024 packets a
  second for each network interface.
- Request rate (`timelake_request_rate = adaptive | <requests a second> | off`): when the store answers 429 or 503, the
  rate of all requests to it halves, then grows by 5% of the throttled rate a second, and the limit is lifted at twice
  that rate. `object_store` retries each throttled request by itself, which leaves the rate of the others as it was. A
  throttled answer to a request sent before the rate was last lowered doesn't lower it again. Nor does a 429 to a write
  of a version hint, a head, or a new version's metadata file: some stores take one write a second to the same object
  ([spec 3](0003-object-store-catalog.md)). The limit sits where
  `object_store` sends HTTP, so it covers listings, writes and retries. Requests that wait are let go one after another,
  each when it's due, those for a table's metadata first. Otherwise a commit, which is a few such requests in a row,
  would wait behind every read of a large scan each time, and lose to other writers. After 4 of them in a row, one for
  data goes, so scans go on when there is no end to the others. A task gives out the turns: a request can be part of a
  stream that nobody polls for a while, and must not hold up those behind it.
- Not covered: the WASM reader and the TypeScript client (the browser has its own HTTP cache).

**Measure:** the S3 query-only runs and the 16-client test on the benchmark instance, and a new CLI process running
`one-truck-last-hour` against a warm disk cache, before and after; block sizes of 256 KiB and 1 MiB.

## Open questions and issues

- [#71](https://github.com/polythings/timelake/issues/71) Storage: hedge slow GETs
- [#85](https://github.com/polythings/timelake/issues/85) Spike: keep cached data compressed (Parquet bytes, Arrow or Vortex)
- [#88](https://github.com/polythings/timelake/issues/88) Spike: an optional read-through cache shared by readers in one region
- [#278](https://github.com/polythings/timelake/issues/278) Metadata cache: count loaded table versions in the budget

## History

- 2026-10-17: built (P5, SPEC.md §19.3)
- 2026-10-18: concurrent run fetches and 1 MiB requests
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 19; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-23: read-ahead (#84) measured and dropped.
- 2026-12-23: metadata caches bounded by bytes, one copy of each footer (#43).
- 2026-12-23: request rate lowered when the store throttles (#42).
- 2026-12-25: a 429 to a write of a version hint, a head, or a new version doesn't lower the request rate (#469).
- 2026-12-26: the first read of a footer is as long as the footer is likely to be (#636).
- 2026-12-26: a limit on the reads of data that are open at once (#671, #713).
- 2026-12-30: what the limit on open reads saves, measured again: most of the 5 s came after the answer (#708).
