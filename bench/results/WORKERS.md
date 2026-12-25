# Writes from Cloudflare Workers (2026-10-17)

`TableWriter` from `@timelake/client/workers` in workerd, Cloudflare's runtime, run locally through Miniflare
(4.20260730.0, workerd 2026-08-06 compatibility) with a local R2 bucket. Script: [`bench/workers`](../workers)
(`cd bench/workers && bun install && bun bench.ts`, with a release `timelake` CLI built). The table is created
with the CLI and copied into the bucket; rows are TSBS-like (time, `tags_id`, 7 doubles with noise), 100 or 1,000
devices, one reading per device every 10 s. Each measurement runs in a fresh isolate, so its memory is its own:
WebAssembly memory (what the module grew to; it never shrinks) and, in parentheses, the peak of heap bytes in use.
Times are wall time of the request in workerd on a laptop (M1 Pro), local R2 included; CPU time is lower.

| Run | Rows | Time | WASM memory (heap peak) | Result |
|---|---:|---:|---:|---|
| append, fresh isolate | 1,000 | 196 ms | 5 MiB (3 MiB) | 1 file |
| append, fresh isolate | 10,000 | 253 ms | 12 MiB (10 MiB) | 1 file |
| append, fresh isolate | 100,000 | 673 ms | 37 MiB (36 MiB) | 1 file |
| 60 appends with inline maintenance, one isolate | 1,000 each | median 18 ms, max 197 ms | 16 MiB (13 MiB) | 56 files compacted inline |
| `maintain({ maxBytes: 64 MiB })`, fresh isolate | 1,371,000 | 2,736 ms | 95 MiB (80 MiB) | 38 files (47 MiB) merged, among them a day of 24 files of 50,000 rows (1.2 MiB each) |

Afterwards the bucket is copied to disk and the engine reads 1,371,000 rows, as written.

## Tables with more columns, and the limit for compaction (2026-12-25)

**In 0.7.0, nothing limited what a merge takes** ([#448](https://github.com/polythings/timelake/issues/448)).
The rows above have 7 doubles, and files that are merged have at most 50,000 rows. A merge held a part of each column of
each file, with its dictionary, and fetched each part with a request of its own. Measured on 2026-12-24 with the client
of 0.7.0: appends to one day, 100 devices, each append in a process of its own (Bun instead of workerd). The bucket is a
folder behind `r2Store`. The memory is WebAssembly's, and JavaScript's heap comes on top. A Worker has
[128 MB for both, and 1,000 calls to R2 per request on the Free plan or 10,000 by default on the paid one](https://developers.cloudflare.com/workers/platform/limits/).
**Bold** is more memory than that.

| Rows per append | Doubles | Append | 8th append: merges 8 files | Calls | 65th: merges 8 merged files | Calls |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 7 | 4 MiB | 15 MiB | 141 | 31 MiB | 372 |
| 20,000 | 7 | 14 MiB | 45 MiB | 701 | 64 MiB | 4,861 |
| 48,000 | 7 | 20 MiB | 59 MiB | 1,585 | | |
| 5,000 | 20 | 15 MiB | 63 MiB | 981 | 103 MiB | 7,419 |
| 3,000 | 30 | 14 MiB | 79 MiB | 853 | | |
| 1,000 | 50 | 16 MiB | 68 MiB | 485 | **164 MiB** | 3,448 |
| 5,000 | 50 | 31 MiB | **143 MiB** | 2,184 | | |
| 10,000 | 50 | 57 MiB | **173 MiB** | 4,306 | | |
| 10,000 | 100 | 109 MiB | **328 MiB** | 8,309 | | |

The doubles are random numbers. Ones with 1,000 different values take a little less: 134 instead of 143 MiB for 5,000 × 50.

With a limit of 128 MiB, at which the process is stopped, the appends of 5,000 × 50 end at the 8th one. The rows are
committed before the merge starts, so there is no answer for rows that are written, and each later append finds the same
files and ends the same way, also on the next day. Of 28 batches with 10,000 rows and 50 doubles, each sent up to 4 times
without a batch id, 21 got no answer, and the files had 910,000 rows instead of 280,000. Then
`timelake alter iot.r --set auto-maintain=false` made appends work again, with 31 MiB each for 5,000 × 50, and
`timelake maintain` made one file and removed the repeated rows. How Cloudflare's own limit behaves wasn't tried: its
documentation says that a request gets error 1102, and also that requests in flight may complete.

With a limit of 1,000 calls, at which each further one fails, the appends of 5,000 × 50 are answered from the 8th one on
as well, with the error in `maintenanceError`. Nothing is merged, and each of them makes 1,000 calls again.

**Since then, a merge holds at most 24 MiB of its files** (`compactMemory`, unreleased), decodes one column at a time, and
fetches a row group with one request. The same appends, each in a process that is stopped at 128 MiB (2026-12-25, commit
a460b16c, the last three rows bb966cfa):

| Rows per append | Doubles | Appends | Append | 8th append: merges 8 files | Calls | 65th: merges 8 merged files | Calls |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 7 | 530 | 4 MiB | 5 MiB | 42 | 21 MiB | 38 |
| 20,000 | 7 | 70 | 13 MiB | 43 MiB | 42 | 68 MiB | 57 |
| 1,000 | 50 | 70 | 16 MiB | 17 MiB | 42 | 37 MiB | 40 |
| 5,000 | 50 | 28 | 31 MiB | 43 MiB | 43 | | |
| 10,000 | 50 | 28 | 51 MiB | 51 MiB | 44 | | |
| 10,000 | 100 | 28 | 97 MiB | 98 MiB | 45 | | |
| 48,000 | 7 | 10 | 20 MiB | 49 MiB | 46 | | |
| 5,000 | 20 | 70 | 14 MiB | 29 MiB | 42 | 50 MiB | 41 |
| 3,000 | 30 | 10 | 14 MiB | 24 MiB | 42 | | |

Every append was answered at the first try, and every row is in the files once. An append itself takes about what it did.
Files that don't fit into the limit are merged in parts, or stay:

- With 10,000 × 50, the 13th append merged 5 files, and later ones 2 or 3 each.
- With `compactMemory` at 2 MB, none of 12 files of 10,000 × 50 fits beside another one. All 12 appends are answered with
  51 MiB, and `timelake maintain` elsewhere makes one file of the 12.
- A table that was stuck in 0.7.0, with 20 files of 10,000 × 50 that no append could merge, takes appends again, with 51 to
  52 MiB each. The first of them merges the 20 files, in 70 reads and 19 writes.

In workerd, before (ece6c835) and after (bb966cfa), one after the other on an m8gd.8xlarge. The rows are those of the first
table; the last line is one call for the day of 24 files:

| Run | Rows | Before | After |
|---|---:|---:|---:|
| append, fresh isolate | 1,000 | 391 ms, 5 MiB | 377 ms, 4 MiB |
| append, fresh isolate | 10,000 | 452 ms, 11 MiB | 500 ms, 11 MiB |
| append, fresh isolate | 100,000 | 1,138 ms, 43 MiB | 1,238 ms, 37 MiB |
| 60 appends with inline maintenance, one isolate | 1,000 each | median 44 ms, max 359 ms, 19 MiB | median 45 ms, max 478 ms, 7 MiB |
| `maintain({ maxBytes: 64 MiB })`, fresh isolate | 171,000 | 1,753 ms, 65 MiB | 963 ms, 42 MiB |
| `maintain()`, fresh isolate | 1,200,000 | 9,508 ms, 190 MiB | 3,772 ms, 65 MiB |

The last run doesn't do the same before and after. Before, it made one file of the 24. After, it merges them in parts, as
they don't all fit into 24 MiB, and says so with `moreToCompact`: the next run merges the parts.

## How memory came down

The first run of this benchmark exceeded a Worker's 128 MB. Each change below, measured on the same runs:

| Change | Append, 100k rows | Compaction (24 files) |
|---|---:|---:|
| First version (JSON rows through `serde_json`, compaction decoding whole row groups) | 161 MiB | 291 MiB |
| Rows decoded from newline-delimited JSON straight into Arrow | 37 MiB | |
| Row groups being written capped at 16 MiB | | 187 MiB |
| Inputs read a window of pages at a time (offset index) | | 177 MiB |
| Smaller read and merge batches (1,024 and 8,192 rows), 128 KiB windows, 8,192-row data pages, at most 24 files per merge | | 140 MiB (92 MiB heap) |
| Output as the writer's chunks, sent in parts of exactly 8 MiB (no doubling buffers) | | 95 MiB (80 MiB heap) |

- **Data page size** decides most of the rest: a merge holds a decompressed page per column of each input. Measured
  natively on the same 24 files (heap above the store's data, row groups capped at 16 MiB): 20,000-row pages 123 MiB,
  8,192 rows 97 MiB, 4,096 rows 85 MiB. Smaller windows don't help with 20,000-row pages (99 MiB, and 445 ms instead
  of 245 ms: windows smaller than a page fetch and decode the same page again).
- **Data page size on the engine side** (TSBS readings, 11.7M rows, one file per day, local disk, median first/warm
  run in ms):

  | Query | 20,000 | 8,192 | 4,096 |
  |---|---:|---:|---:|
  | one truck, a day's max | 5.7 / 1.8 | 6.4 / 1.8 | 6.4 / 2.0 |
  | one truck, an hour of rows | 5.0 / 1.6 | 5.4 / 1.6 | 6.0 / 1.7 |
  | fleet hourly average (scan) | 53.7 / 51.7 | 52.6 / 51.6 | 55.7 / 53.0 |
  | filtered count (scan) | 23.0 / 18.7 | 23.7 / 19.6 | 29.2 / 22.3 |
  | three trucks, a day | 6.1 / 2.5 | 6.6 / 2.4 | 7.1 / 2.4 |
  | live data | 200.0 MB | 207.1 MB (+3.6%) | 209.6 MB (+4.8%) |

  So the engine keeps 20,000-row pages (no change to its files), files written from JavaScript have 8,192-row pages,
  and the table setting `data-page-rows` overrides both.
- **Fragmentation:** WebAssembly memory only grows. Buffers that grew by doubling and were freed at other sizes
  left 50 MiB the allocator couldn't reuse (142 MiB memory for a 92 MiB heap peak); fixed-size parts and chunked
  output brought it to 15 MiB.

## Found on the way

- Workers don't compile WebAssembly from bytes at runtime ("Wasm code generation disallowed by embedder"), so the
  client's default entry, which embeds the module as base64, never ran in Workers, for reading either. Hence
  `@timelake/client/workers` with `initWasm` and `@timelake/client/timelake.wasm`.
- R2 multipart uploads need every part but the last to have the same size, and the last no larger.
