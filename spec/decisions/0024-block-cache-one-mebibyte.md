---
number: 24
title: The block cache is in memory, with blocks and requests of 1 MiB
status: accepted
decided: 2026-10-18
confidence: medium
raw-data: all
specs: [22]
issues: [65]
---

# 24. The block cache is in memory, with blocks and requests of 1 MiB

**Accepted** · decided 2026-10-18 · confidence: medium · raw data: in the repository · specs: [22](../0022-block-cache.md)

## Question

Each repeated query read its data from S3 again. What does a cache hold, how large are its blocks, and how large are its requests?

## Options

- **In memory, blocks of 1 MiB, and one request for each missing block,** all at once.
- **Blocks of 256 KiB.**
- **One request for a whole run of missing blocks,** as large as it gets, or in parts of 2, 4, or 8 MiB.
- **On local disk** (`timelake_cache=disk`): processes share it, and it outlives them.
- **No cache.**

## Measurements

**The cache and its blocks:** 2026-10-17, S3 from a c8gd.2xlarge in the same region, commit `7e38163` (from before the history was
rewritten), one run of each. Geometric means.

| | First run | Best repeat | Requests of all first runs |
|---|---:|---:|---:|
| TSBS IoT: no cache | 151 ms | 54 ms | 279 |
| in memory, 1 MiB | 150 ms | 16 ms | 251 |
| in memory, 256 KiB | 150 ms | 16 ms | 279 |
| on disk, filled by the run before | 71 ms | 16 ms | 58 |
| TSBS DevOps: no cache | 203 ms | 85 ms | 295 |
| in memory, 1 MiB | 171 ms | 27 ms | 295 |
| in memory, 256 KiB | 262 ms | 26 ms | 430 |

**The largest request:** 2026-10-18, M1 Pro laptop, RustFS with 20 ms per request, TSBS IoT, 3 runs of each. First runs:

| Largest request | 50 MiB/s per response | No limit | Requests |
|---|---:|---:|---:|
| Any size | 126 ms | 104 ms | 247 |
| 4 and 8 MiB | 126 ms | | |
| 2 MiB | 123 ms | 104 ms | 268 |
| 1 MiB | 115 ms | 105 ms | 364 |
| 512 KiB, with blocks of 512 KiB | 111 ms | | |

**Raw results:** [`experiments/2026-10-17`](../../bench/results/experiments/2026-10-17/README.md), and experiment 10 in
[`experiments/2026-10-18`](../../bench/results/experiments/2026-10-18/README.md).

**To repeat it:** `TIMEBENCH_TIMELAKE_OPTIONS` sets `timelake_cache`, `timelake_cache_block_bytes`, and `timelake_cache_request_bytes` for a run
of `uv run timebench run tsbs-iot --reuse --checkpoints maintained`.

## Decision

In memory, with 1 MiB for blocks and requests. Repeated queries take a third of the time and send no requests. Smaller blocks gain
nothing there, and cost 46% more requests in DevOps. Requests of 1 MiB transfer a long run in parallel. The disk is an option: it helps new
processes, but a library shouldn't fill a disk unasked.

## How sure we are

High for a cache in memory. Medium for 1 MiB: one run on S3, and the size of the requests was only measured with a simulated store.

## What the measurements can't show

- The price: 364 requests instead of 247 for the same queries. On S3 each GET costs.
- What new connections cost on S3 when more requests go out at once.
- First runs vary: one query took 170 ms with the cache and 74 ms without, with the same requests.

## What would change our mind

- A run on S3 in which larger requests are as fast. They cost less.
- Processes that live only for one query, for which the disk or a shared cache
  ([#88](https://github.com/polythings/timelake/issues/88)) counts more.
