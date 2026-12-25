# Experiment of 2026-10-17 (P5, block cache)

The runs behind [P5: block cache](../../PERFORMANCE.md#p5-block-cache-2026-10-17). They were in the benchmark's bucket
only, and were added here on 2026-12-25.

**Machine and method:** the weekly instance (c8gd.2xlarge, us-east-2), Timelake reader only, on the S3 tables of the
weekly run of 2026-10-16, with `--reuse --checkpoints maintained --runs 3 --concurrency 1,4,16`. Build of commit
`7e38163` (branch `block-cache`), one run of each arm, one after another. The `label` names the arm's storage options
(`TIMEBENCH_TIMELAKE_OPTIONS`).

First and best are geometric means over the queries. Requests are the sums over all queries' first runs and last repeats.

| Workload | Arm | First | Best repeat | Requests: first, repeat | Queries/s with 1, 4, and 16 clients |
|---|---|---:|---:|---:|---:|
| TSBS IoT standard | `timelake_cache=off` | 151 ms | 54 ms | 279, 221 | 22, 94, 288 |
| | `default`: in memory, blocks of 1 MiB | 150 ms | 16 ms | 251, 0 | 133, 339, 398 |
| | `timelake_cache_block_bytes=262144` | 150 ms | 16 ms | 279, 0 | 133, 345, 395 |
| | `timelake_cache=disk`, a new folder | 96 ms | 16 ms | 107, 0 | 135, 348, 402 |
| | `timelake_cache=disk`, folder of the run before | 71 ms | 16 ms | 58, 0 | 136, 345, 395 |
| TSBS DevOps standard | `timelake_cache=off` | 203 ms | 85 ms | 295, 262 | 9, 19, 21 |
| | `default` | 171 ms | 27 ms | 295, 3 | 18, 22, 21 |
| | `timelake_cache_block_bytes=262144` | 262 ms | 26 ms | 430, 3 | 18, 22, 21 |

Each query runs in a new process. With the cache on disk these processes share a folder, so its first runs have fewer
requests than the others already in the first of the two rounds. Decision: the cache is on, in memory, with blocks of 1 MiB.
