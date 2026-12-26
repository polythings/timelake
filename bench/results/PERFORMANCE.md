# Performance plan results

Measurements for the steps of the performance plan ([the milestone "Fast first queries on object storage"](../../spec/milestones/fast-first-queries.md)), newest first. Each step is
measured from a laptop (M1 Pro) over the internet, against the numbers before it.

## Footers in turns (2026-12-26, #671)

Decision: a limit of 32 is in, and a share of the block cache for each scan isn't: it slowed down four equal queries ([record
47](../../spec/decisions/0047-footers-in-turns.md) has the setup, that case, and the other ways). An export of one
customer from 365 files on S3 (c8gd.2xlarge in the same region, 40 new processes for each case, in turns):

| Case | p50, s | p95 | Max | CPU, s | Peak, MiB | GETs | Segments sent again, all runs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Before: all through the cache, all footers at once | 0.86 | 5.23 | 5.24 | 1.44 | 467 | 846 | 266 |
| The same, 64 footers | 0.70 | 0.88 | 0.89 | 1.26 | 434 | 825 | 3 |
| Share of the cache, all footers at once | 0.75 | 0.96 | 1.02 | 1.24 | 281 | 596 | 14 |
| Share, 96 footers | 0.63 | 0.84 | 0.86 | 1.19 | 262 | 596 | 10 |
| Share, 64 footers | 0.64 | 0.79 | 0.80 | 1.15 | 250 | 596 | 5 |
| Share, 48 footers | 0.63 | 0.74 | 0.77 | 1.14 | 248 | 596 | 1 |
| **Share, 32 footers** | 0.64 | 0.70 | 0.70 | 1.11 | 245 | 596 | 1 |
| Share, 24 footers | 0.68 | 0.75 | 0.82 | 1.08 | 242 | 596 | 0 |
| Share, 16 footers | 0.82 | 0.85 | 0.86 | 1.07 | 241 | 596 | 0 |

## The newest row of some series from the index (2026-12-26, #618)

Decision: in. A query for the newest rows of some series reads the last-value index if every condition keeps a series'
newest row or drops the whole series ([spec 6](../../spec/0006-last-value-index.md) has the rule).

17.28 million rows (1,000 devices, two days, a reading every 10 s) in local files, on a c8gd.2xlarge; main at `4518afadc`
against the branch at `2b6c30fae`. `SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY device ORDER BY time DESC) AS
rn FROM iot.r WHERE device IN (…)) WHERE rn = 1`, once with `time >=` the start of the second day. `timelake sql
--bench-runs 10` in four rounds, the two builds in turns, each run a new process. Medians in ms, main → branch; both gave
the same number of rows ([all cases](experiments/2026-12-26/runs/newest-of-some-series.txt)):

| Series | First | Repeated | First, with a lower bound | Repeated, with a lower bound |
|--:|--:|--:|--:|--:|
| 1 | 12.3 → 2.8 | 9.2 → 1.0 | 10.3 → 3.0 | 7.9 → 1.2 |
| 10 | 26.5 → 3.0 | 21.2 → 1.2 | 19.8 → 3.1 | 15.5 → 1.2 |
| 100 | 107.6 → 3.5 | 99.9 → 1.8 | 72.6 → 3.7 | 64.5 → 2.0 |
| 750 | 660.4 → 7.9 | 622.7 → 6.0 | 441.4 → 8.0 | 414.8 → 6.2 |

Forms that didn't change are as fast as before: all series without a filter 0.8 ms, and with `value > 0`, which still
scans, 100 → 98 ms. Not measured: S3, where a scan also needs requests that the index doesn't, and joins with a list. What
would change the decision: a query that gets another row than a scan gives. Conditions on other columns, an upper bound
for the time, `last_value`, and `LATERAL … LIMIT 1` (which DataFusion can't run yet) aren't in it (#618).

## A stream of small reads on S3, and what each cache does for it (2026-12-26, #81)

`timebench reads iiot --scale small --target aws-s3`: 1,000 reads one after another (84% the latest value of a series, 9%
its last hour, 5% the latest value of all series, 1% a longer range, 1% alarms; a few series are asked for most often).
IIoT small after maintenance: 370.9 million rows, 30 data files, on S3 in us-east-2, read from a c8gd.2xlarge in the same
region with main at `61e7bf1d`. Each setting ran twice, in turns. The table has both runs.

**One process for the whole stream**, all reads together:

| Setting | p50, ms | p90, ms | p99, ms | Requests per read | KB per read |
|---|--:|--:|--:|--:|--:|
| Defaults | 1.5 / 1.1 | 4.4 / 4.0 | 54 / 60 | 0.50 / 0.49 | 489 / 489 |
| `timelake_cache=off` | 1.2 / 1.3 | 29.6 / 29.5 | 85 / 64 | 0.78 / 0.79 | 383 / 380 |
| `timelake_cache=disk`, empty at first | 1.3 / 1.0 | 4.1 / 3.8 | 60 / 56 | 0.43 / 0.42 | 419 / 419 |
| `timelake_cache=disk`, filled | 1.3 / 1.0 | 3.9 / 3.8 | 33 / 22 | 0.01 / 0.01 | 0.5 / 0.5 |
| `version-check-interval=0s` | 12.7 / 11.7 | 17.6 / 15.7 | 64 / 72 | 2.49 / 2.49 | 489 / 489 |
| `version-check-interval=1h` | 1.1 / 1.5 | 3.9 / 4.3 | 56 / 51 | 0.48 / 0.48 | 489 / 489 |
| `filter-pushdown=true` | 1.2 / 1.3 | 4.0 / 4.0 | 67 / 66 | 0.50 / 0.50 | 495 / 491 |
| Iceberg with DuckDB, for comparison | 33.8 / 32.9 | 37.2 / 36.3 | 872 / 862 | 1.14 / 1.14 | 1,693 / 1,693 |

**A new process for each read** (the first 100 of the stream), p50 in ms:

| Setting | All | Latest value of a series | Its last hour | Requests per read |
|---|--:|--:|--:|--:|
| Defaults | 48.5 / 46.8 | 47.8 / 45.2 | 96.4 / 90.6 | 2.35 / 2.35 |
| `timelake_cache=off` | 47.2 / 48.3 | 45.9 / 47.6 | 81.2 / 84.0 | 2.20 / 2.20 |
| `timelake_cache=disk`, filled | 47.2 / 47.7 | 47.3 / 47.9 | 49.1 / 51.0 | 2.00 / 2.00 |
| Iceberg with DuckDB, for comparison | 499 / 505 | 503 / 510 | 313 / 313 | 147 / 147 |

- **Block cache (P5): worth it in a process that stays.** 87% of the blocks for the last hour of a series come from
  memory, and its p50 goes from 33 to 4–5 ms. The latest value doesn't use it: the index of last values answers that. In a
  new process, the cache in memory has nothing yet, and reading whole blocks (3.2 instead of 0.9 MB) makes the last hour 7
  to 15 ms slower than without it. With the cache on disk it takes about half the time, and all that is left on S3 are the
  2 requests that find the table's current version.
- **Version check (P6): worth it at its default of 1 second.** Checking at each read takes 2 more requests and about 11 ms.
  An hour instead of a second is no faster here: the whole stream takes some seconds, so it has only a few checks.
- **Read-ahead: still nothing to add** ([#84](#read-ahead-nothing-to-add-2026-12-23-84)). 97% of the reads need no request.
  Of the 34 that do, 17 are for the last hour of a series that the process hasn't read yet, which nothing could have
  foreseen, and 11 for long ranges and alarms. The cache on disk helps those: long ranges go from a p50 of 54–59 to 15 ms.
- **Filter pushdown stays off.** All reads together take as long with it. The 9 long ranges have a lower p90 (149–190
  instead of 262–330 ms), but the 7 reads of alarms a higher one (380–386 instead of 311–312 ms), and the last hour takes
  16 to 22 ms more in a new process.
- The Iceberg table has 1.6% more rows, since it keeps those that a gateway sent twice. Its answers differ in 72 of the 1,000
  reads because of that. A new process gets the location of its metadata for free, as `bench/README.md` says.

Results: `reads/20261226*-iiot-small-aws-s3.jsonl`.

## Exact values in loads and in appends from JavaScript (2026-12-25, #463, #464)

A load takes the types of the table and checks that every value stays as it is. That costs 11% for CSV (5 million rows
3.01 → 3.35 s) and 5% for Parquet (10 million rows 6.08 → 6.39 s). JavaScript objects are decoded as text and read exactly:
50,000 objects 117 → 128 ms, or 119 → 133 ms with times as ISO strings. Release builds in turns on a c8gd.2xlarge. Runs and
method in [`experiments/2026-12-25`](experiments/2026-12-25/README.md).

## Newest rows by several columns, and of conditions that few rows meet (2026-12-24, #419, #421)

The first query of a process, before → after, with the setting `newest-first` on. Debug builds on a laptop, with a local S3 server.
A round trip is what a query takes longer if each request waits 200 ms, in units of these 200 ms, ±1. Every answer is the
same as that of a scan of the whole table.

| Query, with a limit | Requests | MB | Round trips |
|---|--:|--:|--:|
| **A second sort column** | | | |
| The newest 10 readings of 10 days, by time and tag | 22 → 4 | 12.40 → 1.38 | 2 → 2 |
| The same of one tag | 12 → 3 | 10.54 → 1.10 | 2 → 2 |
| The newest 10 readings of 128 days, by time and tag | 42 → 3 | 1.95 → 0.13 | 2 → 2 |
| The newest 30,000 of 128 days, a bit more than a day | 82 → 4 | 3.84 → 0.17 | 3 → 3 |
| **Few rows qualify** | | | |
| 10 alarms of a tag, which has 8 in 10 days | 12 → 12 | 10.54 → 10.54 | 11 → 4 |
| 10 alarms, all in the oldest of 128 days | 130 → 130 | 6.11 → 6.11 | 132 → 8 |
| 10 alarms, one every 8 days | 42 → 69 | 1.95 → 3.37 | 42 → 8 |
| 10 readings of a tag that has been silent for 10 days | 13 → 17 | 0.58 → 0.77 | 12 → 5 |
| 10 alarms in the second newest day | 4 → 5 | 0.17 → 0.22 | 3 → 3 |
| 1,500 readings of a tag, which has 1,440 a day | 4 → 4 | 0.17 → 0.17 | 3 → 3 |

- Without `newest-first`, a query reads every partition, in 2 to 5 round trips.
- Reading more partitions at once costs bytes if the query ends early: up to about twice as many partitions as it needed.
  If the second partition would have been enough, it's one partition more. How many it is varies a bit from run to run.
- Repeated queries that need one or two partitions take as long as before: of six queries by time or by bucket, the
  medians went from 57–157 ms to 56–152 ms, between 13% less and 6% more, with 1 to 4% less CPU time (10 turns with 10
  queries each, on a busy machine).
- A first version kept DataFusion from spreading the batches of each partition's scan over several streams. Then the
  partitions could run beside each other, but queries that need only one took 17 to 65% longer. Now the batches are spread
  as before, and what counts against the limit are the streams that read files.

## A store that throttles (2026-12-24, #42)

`timelake_request_rate` `off` against `adaptive`, on a laptop: RustFS behind a proxy that adds 20 ms and answers 503 to
requests above a rate. 96 cold queries from 32 threads at once, over 30 files of 20,000 rows, in turns; medians of 3
rounds. Every answer was compared with the one without the proxy, and none was wrong. Not measured on S3 yet.

| Requests a second the store takes | Setting | Failed queries | Requests answered | Throttled | Time, all queries |
|---|---|---:|---:|---:|---:|
| **A lake for each query**, so 32 limits at a time | | | | | |
| 120 | `off` | 79 of 96 | 2,596 | 16,049 | 22.4 s |
| 120 | `adaptive` | 0 | 3,077 | 2,199 | 28.5 s |
| 40 | `off` | 95 of 96 | 1,340 | 19,553 | 33.9 s |
| 40 | `adaptive` | 36 of 96 | 2,972 | 8,092 | 77.4 s |
| **One lake for all of them**, without caches | | | | | |
| 120 | `off` | 88 of 96 | 2,035 | 17,928 | 17.3 s |
| 120 | `adaptive` | 0 | 5,959 | 1,543 (2 rounds) | 66.9 s |
| 40 | `off` | 92 of 96 | 955 | 21,344 | 24.7 s |
| 40 | `adaptive` | 0 | 6,024 | 77 | 189.9 s |

- Without the limit, `object_store` gives a request up after its retries, and the query with it. The times of `off` are
  those of queries that mostly failed.
- Lakes don't know of each other's limits. With 32 of them on a store that takes 40 requests a second, each would have to
  go down to about one, and the lowest rate is 5.
- One lake with the limit sent 32 requests a second to the store that takes 40, and 89 to the one that takes 120.
- 20 queries of one lake, one after another, opened 30 connections for 1,276 requests.
## Looking for rollups only when one could answer (2026-12-24)

Before a query, Timelake looked for rollups of each table in it, which takes a listing and reads of their metadata. Only a
query that groups or aggregates can be answered from one. The industrial benchmark (IIoT tiny, local S3, the job "Request
and byte counts"), first query of a process, requests and bytes read:

| Query | State | Before | After |
|---|---|---:|---:|
| `latest-area` | ingested | 7 / 145,227 | 5 / 101,399 |
| `recent-machines` | ingested | 5 / 557,205 | 3 / 513,313 |
| `alarm-window` | ingested | 9 / 1,016,616 | 7 / 972,789 |
| `latest-area` | maintained | 7 / 137,900 | 5 / 92,222 |
| `recent-machines` | maintained | 5 / 1,169,822 | 3 / 1,124,080 |
| `alarm-window` | maintained | 9 / 2,236,082 | 7 / 2,190,404 |

The other queries aggregate, and take the same requests as before. Repeated queries took none before either. Not yet
measured: the time this saves on S3.

## Read-ahead: nothing to add (2026-12-23, #84)

Panning through one tag's history in the industrial benchmark (IIoT small, maintained, local S3), one process, requests
per query:

| Query | Requests |
|---|---:|
| One tag, the newest hour | 7 |
| The hour before, and the one before that | 0 |
| Another tag of the same machine | 0 |
| A tag of the next machine | 1 |
| The same tag, the day before (another file) | 4, in parallel |

The block cache already reads ahead: a block is 1 MiB of a file sorted by series and time, so it holds the series'
neighbouring times and its neighbouring series. Widening reads past the block would only add bytes. Not built.

## Skipping partial aggregation earlier: no gain (2026-12-23, #34)

DataFusion gives up on a partial aggregation that doesn't reduce its rows once a partition has seen 100,000 rows
(`skip_partial_aggregation_probe_rows_threshold`). With the 32 or more partitions Timelake uses on object storage, a
partition may never see that many. Plain DataFusion 54.1 on local files of the industrial benchmark, 32 partitions, average per tag and
second, threshold of 100,000 against 8,192 rows, interleaved, best and median of 9 runs:

| Range | Groups | 100,000 rows | 8,192 rows |
|---|---:|---:|---:|
| 1 hour | 0.5 M | 157 / 168 ms | 153 / 181 ms |
| 4 hours | 2.1 M | 373 / 435 ms | 356 / 440 ms |
| 12 hours | 6.2 M | 922 / 1,197 ms | 914 / 1,253 ms |

No difference beyond noise (the laptop was busy with other builds), so the default stays.

## Why plain DuckDB read Timelake tables slower than PyIceberg's (2026-12-23, #134)

The benchmark gave DuckDB a Timelake table's directory and a PyIceberg table's metadata file. For a directory, DuckDB
looks the version up again for every query and every reference to the table: `HEAD` and `GET` of `version-hint.text`,
then `HEAD` of `vN.metadata.json`, one after another. The metadata file and the manifests are cached after the first
query, so on repeats this is what's left. Median over the queries of two AWS runs, after maintenance:

| Run | First: Timelake / Iceberg | Median difference | Repeats: median difference |
|---|---:|---:|---:|
| TSBS IoT, 2026-12-15 | 471 / 260 ms | 133 ms | 132 ms |
| IIoT, 2026-12-17 | 526 / 304 ms | 160 ms | 114 ms |

The difference on TSBS IoT is the same for first queries and repeats, so it comes from these requests, not from the
data files. The files are no slower to read: on a local disk DuckDB reads Timelake's faster (median first query 44 ms,
Iceberg's 68), and one tag's 30 days from a file of the `timelake` layout take 3 requests and 2 MB, from a file sorted
by time 38 requests and 32 MB. On a local S3 server, a repeated query over a maintained IIoT lake sends three requests
for each reference to a table opened by directory (six for two references), and none when the table is opened by its
metadata file (five queries, medians of three interleaved runs; the laptop was too busy to compare times). The
benchmark now opens Timelake tables by metadata file too, as a catalog would, so its DuckDB times before and after this
date don't compare. DuckDB's `enable_http_metadata_cache` isn't a way around the lookup: on the local S3 server, with
DuckDB 1.5.6, the first query after each commit failed ("ETag on reading file … version-hint.text was initially …"), and
the next one read the new version.

## DataFusion 55 upgrade (2026-10-21, #184)

DataFusion 55.2 and Arrow 59 against 54.1 and Arrow 58, TSBS IoT small, local, the reference checking every answer
(all right; runs in [`experiments/2026-10-21`](experiments/2026-10-21/README.md)). One query got slower:
breakdown-frequency after maintenance, 10.8 → 15.7 ms, 10.1 → 15.5 ms best of 10 with the two CLIs alternating.
DataFusion 55 lowered `datafusion.optimizer.repartition_file_min_size` from 10 MiB to 1 MiB, so the 2 MB
`diagnostics` table, three files of about one row group each, was split into 10 byte ranges instead of being read as
3 partitions and spread over 10 after the scan; a range without a row group reads nothing, and the partial aggregate
ran on fewer cores. Timelake sessions set 10 MiB again unless the caller sets it (`session_config`): 10.0 ms on both
versions. With it, every query is within noise of DataFusion 54 (geometric mean of best repeats after maintenance
4.21 → 4.03 ms, after ingest 5.24 → 5.34 ms) and ingest is unchanged (9.4 s). Splitting files at row-group
boundaries, which the head's footers allow, could replace the threshold later.

## D23: tuned Timelake on industrial IoT (2026-10-20, #149)

A tuned run (spec 44, D23) creates an hourly rollup per tag (`bench/tunings/iiot/timelake.sql`: min, max, sum,
counts, the time-weighted state and the 5-minute gaps) and reads Timelake's own version of eight queries: signal
aggregates instead of `lead()` windows, the last-value index's query shape, and per-tag groups filtered by the asset
model, which the rollup router now follows (`tag IN (SELECT tag FROM tags WHERE …)`, planned as a semi-join, applied
to the rollup's rows as to the readings). IIoT small, local, both arms back to back with the reference checking every
answer (all right), best repeat:

| Query | Default | Tuned, right after ingest | Default | Tuned, after maintenance |
|---|---:|---:|---:|---:|
| latest-area | 39 ms | 1 ms | 57 ms | 1 ms |
| daily-stats | 460 ms | 60 ms | 434 ms | 14 ms |
| gaps | 237 ms | 107 ms | 198 ms | 18 ms |
| time-above-limit | 411 ms | 327 ms | 309 ms | 147 ms |
| shift-report | 28 ms | 32 ms | 37 ms | 20 ms |
| energy | 80 ms | 44 ms | 59 ms | 52 ms |
| all 11, geometric mean | 40 ms | 21 ms | 43 ms | 16 ms |

Keeping the rollup fresh costs little: ingest 450 → 456 s, commit p50 132 ms in both, storage 758 → 812 MB. Right
after ingest the buckets changed since the last inline refresh come from the readings, so the gains are smaller there.
Concurrent dashboards (latest-area, recent-machines, trend-30d) went from 61 to 187 queries a second at 16 clients,
mostly from the last-value index. `time-weighted-avg` was slower from the rollup (14 → 19 ms): a day of 10-second
temperatures is 360 readings an hour, well above the 32 per row where states pay off, so this is within noise.

## P8: newest-first for the newest buckets (2026-10-19)

`GROUP BY time_bucket(…) ORDER BY bucket DESC LIMIT k` (TSBS DevOps `groupby-orderby-limit`, the five newest
minutes' maximum: TimescaleDB 19 ms, Timelake 254 ms) reads time partitions newest first and stops once k buckets
start after an older partition's newest time. Release build, local disk, best of 7, same answers:

| | Time |
|---|---:|
| Off | 254 ms |
| First version: one output partition, so the aggregate above ran on one thread | 705 ms |
| Each output partition reads its share of each time partition, what's seen shared | 135 ms |
| … rows no newer than the k-th seen skipped before the bookkeeping | 115 ms |
| IIoT 10 newest readings: before / several output partitions / one | 70 / 76 / 61 ms |

Rows (`ORDER BY time DESC LIMIT k`) keep one output partition: the top-k above is cheap and several partitions
measured 8% slower. What's left is reading the newest day whole: the file is sorted by series, not time.

## P10: extending the last-value index at a million series (2026-10-19)

Each append rewrites the last-value index: the base index merged with the newest rows of the append, encoded and
uploaded. Tables of 100,000 and 1,000,000 series, appends of 100,000 rows on random series (a stream writer's batch),
local disk, release build:

| | 100,000 series | 1,000,000 series |
|---|---:|---:|
| Append, a writer process (median of 20), before | 66 ms | 264 ms |
| Merge of base and append (stable sort of both) | | 148 ms |
| Merge as a k-way merge of the two sorted indexes | | 56 ms |
| Append, after | 54 ms | 171 ms |
| Encoding the index (ZSTD 3 / ZSTD 1 / LZ4 / none) | | 78 / 75 / 65 / 50 ms (9.1 / 9.1 / 13.3 / 25.1 MB) |

Both inputs are sorted by the write order with one row per series, so the merge (compaction's, deduplicating on the
series key) replaces the sort. Encoding costs about as much uncompressed, so ZSTD 3 stays. What remains grows with
the number of series: at 10 M about 1.5 s a commit. Avoiding it needs a different format: small index deltas per
commit, merged by readers and folded into the base now and then ([spec 6](../../spec/0006-last-value-index.md), #119).

## P7: rollups for time ranges, and which rollup (2026-10-19)

A query over a time range without a bucket, grouped by tag, routed through a rollup per bucket of its width and
merged (#122). IIoT small (30 days, 1,000 tags, 370 M readings), a 1-minute rollup (30.4 M rows) and an hourly one
(0.72 M), release build, best of 5 interleaved runs on a loaded machine (load 40–100), same answers up to the
rounding of sums:

| Per tag | Readings | 1-minute rollup | Hourly rollup |
|---|---:|---:|---:|
| Statistics (`avg`, `min`, `max`, `count`), a day | 93 ms | 67 ms | 39 ms |
| Statistics, 30 days | 1.50–1.75 s | 0.22 s | 55 ms |
| Gaps over 5 minutes (`gap_count`, `gap_seconds`), 30 days | 1.2–1.3 s | 0.24 s | 44 ms |
| `time_weighted_mean`, 30 days | 1.27–1.50 s | 2.9 s | 0.15 s |
| Daily `time_weighted_mean` (bucketed, 0.7.0's coarser routing) | 2.0 s | 3.6 s | |
| Daily `avg`, `max` (bucketed) | 1.9 s | 0.29 s | |

A signal state is 80 bytes and merging one costs about what 25–50 readings do; the 1-minute rollup holds 12 readings
a row, the hourly one 515. Decided: the widest rollup that answers goes first; signal states are routed only where a
rollup holds 32 readings or more per row, `m4` points and gap runs (32 bytes) at 4. At a rollup's own width the
stored states are read as they are: merging them per bucket made 30 M one-row groups (16 s for the monthly means).

## P7: gaps in the readings (2026-10-19)

`gap_count(time, threshold)` and `gap_seconds(time, threshold)` are run aggregates like the signal aggregates, with a
run of their own (first and last time, gaps and their length: 32 bytes). IIoT small, the benchmark's `gaps` query (100
one-second pressure tags, gaps over 5 minutes), release build, best of 7 interleaved runs on a loaded machine (load
15–100), same answers:

| | `lead()` window | `gap_count`, `gap_seconds` |
|---|---:|---:|
| A day | 226 ms | 77 ms |
| 30 days | 17.8 s | 1.36 s |

The window form sorts or merges every reading and materializes `lead()` for each; the aggregates keep 32 bytes per
group. The run code moved into a generic module shared with the signal aggregates; their cost is unchanged (hourly
`time_weighted_mean` per tag over 30 days 3.58 → 3.50 s, all four 4.80 → 4.68 s, same interleaved runs).

## P7: time in a state from the signal aggregates (2026-10-19)

A condition is a value of 1 while true, so the IIoT window queries for time in a state are signal aggregates. Same
answers (IIoT small, release build, best of 7):

| Query | `lead()` window | Signal aggregate |
|---|---:|---:|
| `time-above-limit`: seconds above the limit, 100 pressure tags, a day | 334 ms | 191 ms (`integral(time, value > hi_limit)`) |
| `uptime`: share of 7 days running, 10 machines | 33 ms | 31 ms (`time_weighted_mean(time, value = 1)`) |

`state_duration` and `uptime` in [spec 28](../../spec/0028-function-library.md) are these instead of functions of their own.

## P7: gap filling (2026-10-19)

`forward_fill`, `backward_fill` and `interpolate` are window functions that compute a partition's results at once
(the indices of the last or next value that isn't null, then one `take`). 10 M rows, 1,000 partitions, a third null,
release build, best of 7, same answers as the built-in forms:

| | Time |
|---|---:|
| `forward_fill(x)` | 256 ms |
| `last_value(x) IGNORE NULLS` over `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` | 3,581 ms |
| `backward_fill(x)` | 267 ms |
| `first_value(x) IGNORE NULLS` over `ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING` | 374 ms |
| `interpolate(x, t)` | 264 ms |

## P8: float encoding (2026-10-19)

Plain DataFusion read the TSBS DevOps reference Parquet (dictionary floats, arrival order) 3–5× faster than Timelake's
reader read its table: `double-groupby-all` 103 vs 444 ms, `high-cpu-all` 55 vs 270 ms. Bisected with the same rows
rewritten (DataFusion 54 from Python, best of 7, `double-groupby-all`):

| Files | Time |
|---|---:|
| Timelake's (byte-stream-split floats, `sorting_columns` recorded) | 843 ms |
| The same without `sorting_columns` | 303 ms |
| The same with dictionary floats | 212 ms |
| Hourly files instead of daily, through Timelake's reader | 343 ms (daily: 438) |

The `sorting_columns` metadata slows plain DataFusion down 2.8× (it plans with the files' order); Timelake's reader
doesn't take orderings from files and is unaffected, so the metadata stays. Float encoding, tables written by
Timelake (a scratch switch), Timelake's reader, best of 7:

| | byte-stream-split | dictionary | plain |
|---|---:|---:|---:|
| TSBS DevOps size | 610 MB | 842 MB | 924 MB |
| `double-groupby-all` | 436 ms | 279 ms | 576 ms |
| `double-groupby-5` | 265 ms | 189 ms | 344 ms |
| `high-cpu-all` | 274 ms | 136 ms | 399 ms |
| `groupby-orderby-limit` | 244 ms | 190 ms | 269 ms |
| other DevOps queries | 14–26 ms | the same or 1–3 ms less | |
| IIoT, last 5 days, size | 366 MB | 119 MB | |
| IIoT queries | 17–320 ms | the same or up to 6% less | |
| 4 M random doubles, size | 28.6 MB | 31.8 MB (falling back to byte-stream-split: 30.0) | |
| their `avg`, `max` per device | 25.5 ms | 32.2 ms (falling back: 27.1) | |

**Dictionary size limit (later the same day).** The first local TSBS runs with dictionaries (`../results/runs`,
2026-10-19) showed TSBS IoT `latitude` and `longitude` filling 1 MiB dictionaries (490 KiB compressed per column
chunk) before falling back, which a one-truck query reads and decodes too. A/B, TSBS IoT standard, two rounds each,
compacted tables, geomean over the 17 queries (first run / best repeat), and one IIoT day's size:

| Dictionary limit | All queries | Point queries | TSBS IoT size | IIoT day size |
|---|---:|---:|---:|---:|
| 1 MiB (Parquet's default) | 21.8 / 10.5 ms | 7.8 / 2.0 ms | 331 MiB | 24.7 MB |
| 128 KiB | 20.9 / 9.7 ms | 7.2 / 1.6 ms | 331 MiB | 71.2 MB |
| 32 KiB | 22.0 / 9.5 ms | 7.8 / 1.6 ms | 328 MiB | |
| none (byte-stream-split) | 23.3 / 10.8 ms | 7.4 / 1.7 ms | 305 MiB | |

The 1 MiB limit stays: 128 KiB is a few percent faster on TSBS IoT but makes IIoT data three times larger, its
dictionaries being between the two. The point queries' slower first runs than on 2026-10-16 (`one-truck-latest`
4 → 8 ms) appear with byte-stream-split too, so they come from elsewhere (open).

Chosen: a dictionary, falling back to byte-stream-split once it outgrows its page (setting `float-encoding`,
`byte-stream-split` for the old encoding). Hourly chunks cut the all-host DevOps queries 20–25% (12 of 24 files read
whole instead of half of one file) and cost per-series queries little, but the chunk is fixed at creation; left at a
day for now.

## P8: windows over each series read in series order (2026-10-19)

The IIoT window queries (`lead`/`lag` partitioned by tag, ordered by time) had DataFusion repartition every row by tag
and sort it. The series-order merge (the dedup scan's, keeping every row) already gives rows split by series hash
and sorted, and declares it, so a window over it needs neither. IIoT small, local disk, best of 7:

| Query | Repartition and sort | Merged |
|---|---:|---:|
| `gaps`, a day of 1-second pressure tags (one file) | 260 ms | 215 ms |
| `time-above-limit` (one file) | 396 ms | 327 ms |
| `energy`, 1-minute counters (one file) | 81 ms | 84–85 ms |
| `uptime`, `time-weighted-avg` | 32 ms | 31–34 ms |
| `gaps` over 7 days (seven files) | 1.95 s | 3.03 s |
| `gaps` over 30 days | 13.1 s | 17.4 s |

Peak memory merged: 1.5 GB instead of 4.3 GB over 7 days, 5.6 instead of 8.5 GB over 30. Merging several sorted
files costs more than DataFusion's sort, so setting `window-series-order` is `auto` by default: merged when the files
read are in one time partition (the 24-hour queries above), else repartitioned and sorted; `true` and `false` force
either.

## P7: `integral`, `counter_diff`, `counter_rate` (2026-10-18)

The three share `time_weighted_mean`'s segments, which gained the values of the readings next to the first and last
and the counter's growth. IIoT small (30 days, 1,000 tags, 370 M readings), maintained, local disk, release build;
hourly value per tag (719,554 groups), best of 7, routing off:

| | Time |
|---|---:|
| `avg(value)` | 1.98 s |
| `time_weighted_mean`, segments as in 0.7.0 (56 bytes) | 2.17 s |
| `time_weighted_mean`, the neighbours as `Option<f64>` (96 bytes) | 2.30 s |
| `time_weighted_mean`, the neighbours as `f64`, null in the state while one time (80 bytes) | 2.17 s |
| The same, each group's open segment inline instead of behind the vector's pointer | 2.95 s |
| `integral` / `counter_diff` / `counter_rate` | 2.20 / 2.18 / 2.20 s |
| All four in one query, a state each | 3.74 s |

Against the window form the IIoT benchmark uses (portable SQL, kept there), over all 30 days, answers equal to
rounding: energy per machine from counters that reset, `lag` 1.66 s, `counter_diff` 1.09 s; time-weighted means of
one line's temperatures, `lead` 166 ms, `time_weighted_mean` 87 ms.

Those queries first failed with "runs that overlap in time", as did `time_weighted_mean` grouped by tag over the month
in 0.7.0: the scan spread the 30 daily files over 10 partitions by size, so one partition's run of a tag went from
day 5 to day 15 while another held day 10. Scans under these aggregates now give each partition a stretch of days,
files in time order, and turn off DataFusion 54's file stealing between partitions (an idle partition took a file
of another's stretch: day 1 and day 3 in one partition, day 2 in another). Same speed: hourly means 2.21 s.

Kept: `f64` neighbours, segments behind the pointer.

One state for several (setting `shared-signal-state`): an optimizer rule computes `time_weighted_state` once per
column and method and each result from it. Same answers:

| Hourly per tag, 30 days | A state each | One state |
|---|---:|---:|
| `time_weighted_mean`, `counter_diff` | 2.47 s | 2.08 s |
| All four | 3.47 s | 2.11 s |
| `time_weighted_mean` alone | 2.03 s | | Inline segments double the group array (about 130 bytes a group),
which DataFusion grows and moves. All four together cost 1.7× one, since each aggregate keeps its own state (one state
for several: below). Peak memory of `counter_diff`: 605 MB.

## P7: `time_weighted_mean` (2026-10-18)

IIoT small (30 days, 1,000 tags, 370 M readings), maintained, local disk, release build; hourly mean per tag
(719,554 groups):

| | Time | Peak memory |
|---|---:|---:|
| `avg(value)` | 2.04 s | 270 MB |
| `time_weighted_mean(time, value)`, segments (best of 7) | 1.99 s | |
| The same as windows (`lead` per tag and hour in time order; the first fallback built) | 550 s | 20.6 GB |

The window form sorted and spilled every reading twice; it was replaced by merging out-of-order files in series order
(the dedup scan's merge keeping every row), which costs what dedup on read costs (+21% on IIoT before compaction,
measured above for Q4) and only for tables with dedup off and overlapping files.

## P8: newest-first scans (2026-10-18, #72)

`ORDER BY time DESC LIMIT k` over a time-partitioned table: each partition's scan planned as usual, read newest first
(in parallel within the partition), stopping once the k newest rows so far are newer than any older partition's
newest time. Setting `newest-first`, on by default. Release build, best of 7, process start included:

| Query | Off | On |
|---|---:|---:|
| IIoT small (30 days), 100 newest before 2026-01-20 | 298 ms | 38 ms |
| IIoT small, 10 newest | 68 ms | 68 ms |
| IIoT small, 100 newest of one tag | 32 ms | 33 ms |
| TSBS IoT (3 days), 10 newest, local disk | 102 ms | 80 ms |
| TSBS IoT, 10 newest, local S3 (20 ms, 50 MiB/s per request) | 392 ms | 320 ms |
| TSBS IoT, 10 newest before a past time, local S3 | 349 ms | 312 ms |
| TSBS IoT, newest row of one truck before a past time | 24 ms | 25 ms |

- TSBS 10 newest: the scan reads 3.89 M rows (67 MB, the newest day) instead of 9.88 M (170 MB); its CPU 226 vs
  675 ms summed over partitions.
- The first version passed no filters into the partitions' scans (the operator stopped DataFusion's filter pushdown):
  one truck's newest row took 87 ms instead of 27. It now passes them through, the sort's runtime filter included.

## P7: `m4` (2026-10-18, #73)

IIoT small (30 days, 1,000 tags), local disk, release build, best of 7, hourly buckets:

| | Time |
|---|---:|
| `m4(time, value)` per tag and hour from the readings, per-group accumulator | 3.50 s |
| Same, columnar group accumulator | 2.05 s |
| `min`, `max`, `first_value`, `last_value` per tag and hour (no times for min and max) | 1.76 s |
| `m4` per tag and hour from a 1-minute `m4` rollup (30.4 M rows, 405 MB, created in 18 s) | 0.51 s |
| `m4` of 20 tags: readings / rollup | 131 / 77 ms |

The rollup gives the same points as the readings (2,081,619 for all tags).

## P7: coarser queries from a rollup (2026-10-18)

IIoT small (30 days, 1,000 tags, 370 M readings), maintained, local disk, release build, a 1-minute rollup
(`tag`, `avg`, `min`, `max`, `count(*)`, `count(value)`; 30.4 M rows, created in 13 s); best of 7, process start
included:

| Query | Raw table | From the rollup |
|---|---:|---:|
| Hourly `avg`, `max` of 20 tags, 30 days | 144 ms | 66 ms |
| Daily `avg`, `min`, `max`, `count(*)` per tag | 2,067 ms | 253 ms |
| 6-hourly `avg`, `count(*)` over all tags (no key) | 1,099 ms | 113 ms |
| 1-minute `avg` of 20 tags (the rollup's own width, as before) | 279 ms | 190 ms |

Same rows; numbers differ only by the rounding of sums added in another order (at most 9 × 10⁻¹³ relative).

Creating a daily rollup (`tag`, `avg`, `min`, `max`, `count(*)`; 30,000 rows) on the same lake: 5.24 s from the raw
readings, 1.78 s with the 1-minute rollup in place, which its computation is routed to. Same rows, rounding as above.

## P10: k-way merge on inputs that alternate key by key (2026-10-18)

The merge behind compaction and large appends (`timelake_format::merge`) took each run as a slice of its batch and
concatenated the slices per output batch, and found each run's end by a binary search over the rest of the batch. When
inputs alternate series by series (5-minute IIoT files, an index and its update), runs are one row long. Now the
merge records (batch, row) pairs and gathers each output batch in one pass (`interleave`), and finds a run's end by
galloping (probing 1, 2, 4… rows ahead) before the binary search.

Two inputs of N rows (string key `tag`, timestamp), every key in both, release build, in memory:

| N | Before | Gathered in one pass | And galloping | Sorting both together |
|---:|---:|---:|---:|---:|
| 400,000 | 532 ms | 353 ms | 124 ms | 118 ms |
| 1,000,000 | 1.33 s | 858 ms | 255 ms | 309 ms |
| 10,000,000 | 13.9 s | 9.9 s | 2.57 s | 3.43 s |

TSBS compaction (72 hourly files → 3, runs of an hour per truck) is unchanged: 1.25 s before and after (3 runs each,
same peak memory).

## P10: 100,000 series (2026-10-18, R27)

IIoT `large` (10,000 machines × 10 tags = 100,000 series, mixed 1 s / 10 s / 60 s rates), 3 days, local disk, release
build, Timelake only (run `20261018T063959Z-iiot-large-local`, kept out of the committed runs as an experiment).

| | |
|---|---|
| Rows | 3.75 billion (1.24 billion a day), 25 GB of Parquet |
| Ingest | 1,706 s, 2.2 M rows/s overall |
| History: one hour per commit (52 M rows) | 19.4 s per commit (p50) |
| Live: 5 minutes per commit (4.3 M rows) | 1.1 s per commit (p50) |
| Last-value index | 585 KB, rewritten on every commit |
| `maintain` | 5.9 s |

Commit time follows the rows per commit, not the series. A typical deployment (20,000 devices × 10 metrics at 1 s) is
200,000 rows/s, a tenth of this laptop's rate.

| Query (first / best, ms) | 1,000 series, 30 days (maintained) | 100,000 series, 3 days (maintained) |
|---|---:|---:|
| `latest-area` | 79 / 64 | 74 / 52 |
| `recent-machines` | 10 / 4.7 | 10 / 3 |
| `trend-30d` | 30 / 21 | 77 / 34 |
| `alarm-window` | 24 / 16 | 23 / 5 |
| `shift-report` | 46 / 39 | 38 / 25 |
| `daily-stats` | 506 / 469 | 236 / 180 |
| `time-above-limit` | 438 / 391 | 360 / 328 |
| `time-weighted-avg` | 23 / 16 | 43 / 23 |
| `uptime` | 24 / 16 | 97 / 53 |
| `energy` | 79 / 65 | 94 / 64 |
| `gaps` | 294 / 248 | 21,695 / 21,693 |

- The dashboard and report queries stay within tens of milliseconds of the 1,000-series run (different spans, so a
  rough comparison).
- `gaps` (per 1-second pressure tag, gaps over 5 minutes in the last 24 hours) reads 853 M rows: the window
  (`lead`) takes 41.8 s of CPU, the dedup merge of the newest day's overlapping files 12.6 s, the scan 0.25 s, summed
  over 36 partitions; no re-sort. It grows with the data, not the series count; a rollup that keeps per-bucket gap
  statistics would answer it from buckets (P7).
- The last-value index grows about 6 bytes per series compressed: 6 MB at a million series, 600 MB at a hundred
  million, where rewriting it on every commit stops working (R27's top end needs it split by series hash).

**400,000 series** (40,000 machines, 1 day, 4.95 billion rows, 40 GB; run `20261018T075500Z-iiot-large-local`, after
the fix for appends past 2 GiB of strings below): ingest 2,167 s, 2.3 M rows/s; live commits of 5 minutes (17 M rows)
4.5 s p50, 16.9 s p95; last-value index 1.8 MB.

| Query, maintained (first / best, ms) | 100,000 series | 400,000 series |
|---|---:|---:|
| `latest-area` | 74 / 52 | 85 / 53 |
| `recent-machines` | 10 / 3 | 22 / 2 |
| `trend-30d` | 77 / 34 | 49 / 10 |
| `alarm-window` | 23 / 5 | 36 / 9 |
| `shift-report` | 38 / 25 | 66 / 28 |
| `daily-stats` | 236 / 180 | 155 / 99 |
| `time-above-limit` | 360 / 328 | 421 / 378 |
| `time-weighted-avg` | 43 / 23 | 116 / 62 |
| `uptime` | 97 / 53 | 111 / 61 |
| `energy` | 94 / 64 | 171 / 114 |
| `gaps` | 21,695 / 21,693 | 87,621 / 87,805 |

Dashboards stay flat at four times the series; queries over an area grow with the area's rows (an area holds four
times the machines here), and `gaps` with the rows it reads.

**The last-value index per commit**, by series count, every series in the commit (as in a 5-minute IIoT commit),
release build, in memory (scratch test, not kept):

| Series | Sort of index + new rows | Encode | Decode | Size |
|---:|---:|---:|---:|---:|
| 400,000 | 118 ms | 34 ms | 11 ms | 0.9 MB |
| 1,000,000 | 309 ms | 69 ms | 25 ms | 1.9 MB |
| 10,000,000 | 3.4 s | 0.7 s | 0.25 s | 18 MB |

- At 400,000 series that is 0.15 s of a 4.5 s commit. It grows with the series, about as the commit's own work does
  when every series reports each commit.
- Tried: merging the sorted index with the sorted new rows (compaction's k-way merge) instead of sorting them
  together: 532 ms, 1.3 s and 13.9 s, 4× slower. With inputs that alternate series by series the merge took one row
  at a time, each as a slice of its batch, and searched the rest of the batch for each run's end. Fixed in the merge
  (next section); the index keeps the sort, which is as fast at these sizes.
- Left for the top end of R27: when most series don't report in a commit (millions of slow meters), rewriting the
  whole index is wasted; writing only the new rows and folding them in during maintenance would make a commit's cost
  follow its rows.

## P8: pruning with long `IN` lists (2026-10-18, #103)

DataFusion prunes with `IN` lists of at most 20 values. Timelake now computes, for longer lists of literals, the row
groups and pages whose `[min, max]` holds one of the values (a binary search per page over the sorted values) and
passes them to the scan as each file's access plan. Setting `in-list-pruning`, on by default.

IIoT small, `SELECT count(*), sum(value) FROM readings WHERE tag IN (<n energy tags>) AND time >= <last day>`, local
disk, release build, best of 7 (process start included):

| Layout | Tags | Off | On |
|---|---:|---:|---:|
| After inline maintenance (29 files for the day, 704 tags per small file) | 21 | 73.5 ms | 35.5 ms |
| Same | 100 | 93.3 ms | 88.2 ms |
| Compacted (3 row groups for the day) | 21 | 52.6 ms | 26.4 ms |
| Same | 100 | 54.2 ms | 30.9 ms |

- In small files a 20,000-row page spans hundreds of tags and always holds one of the list, so only row groups and
  files whose range misses the list are skipped. In compacted files each tag fills pages of its own.
- **Joins.** A hash join's runtime filter on the probe side is an `IN` list of the build side's keys (up to 150),
  known only once the scan runs. A predicate adapter takes it as each file is opened (the join has built its side by
  then; a runtime filter only narrows) and adds to the list an OR of lists of at most 20, which DataFusion prunes
  with. `readings JOIN tags … WHERE area = 'A000' AND signal = 'energy'` (100 tags), compacted, local disk, best of 7:
  off 81 ms; the list replaced by the split 57 ms; the list kept and the split added 49 ms (rows are checked against
  the one list first).
- But with filters evaluated while decoding (local disk), the added lists are evaluated on every surviving row too.
  On the IIoT suite (local, maintained, 2 runs each) `energy` went 64.5 → 32.7 ms but `daily-stats` 469 → 712 ms,
  `shift-report` 39 → 56 ms, `alarm-window` 16 → 25 ms: those tags are contiguous in sort order, so the filter's own
  bounds already pruned as well, and the extra lists only cost (opening 19 → 145 ms, scanning 4.5 → 6.2 s summed).
  Geomean best 47.6 → 50.5 ms. So the adapter applies only to scans without filter pushdown (`filter-pushdown`
  `auto`: object storage), where the predicate only prunes:

| IIoT small, local S3 (20 ms, 50 MiB/s per request), 3 runs each | Off | On |
|---|---:|---:|
| Geomean, median first run / best repeat | 212.1 / 38.4 ms | 213.2 / 36.7 ms |
| `energy` | 203.7 / 54.0 ms | 182.8 / 26.4 ms |
| `daily-stats` | 711.1 / 461.3 ms | 701.1 / 481.0 ms |
| Others | | within ±5% |

  Locally with pushdown (adapter off) the suite is unchanged: 49.8 → 49.0 ms.

## Q4: no hidden `_series_id` column (2026-10-18)

IIoT small (string series key `tag`, dedup on), loaded with inline maintenance only (overlapping files remain),
local disk, release build; 11 queries, 2 runs per setting, 3 repeats each:

| | `read-dedup = false` | `read-dedup = true` |
|---|---:|---:|
| Geomean, median first run / best repeat | 54.0 / 37.3 ms | 61.7 / 45.0 ms |
| `energy` best | 71.9 ms | 100.3 ms |
| `latest-area` best | 26.2 ms | 41.2 ms |

- `EXPLAIN ANALYZE` of `energy`: `DedupExec` computes for 2.1 ms. The readings scan takes 631 ms summed over
  partitions with dedup and 341 ms without (the merge reads overlapping files in fewer, skewed partitions). Both decode
  12.3 M rows to keep 144 K.
- A hidden 64-bit `_series_id` would shorten the 2 ms of key comparisons, not the scan; it would not prune better
  either, since DataFusion prunes with `IN` lists of at most 20 values whatever the type: `tag IN (20 tags)` decodes
  2.4 M rows (scan 250 ms), `tag IN (21 tags)` 12.4 M (780 ms). Decided: keep the series id index-only; pruning for
  large series-key sets is #103.

## P8: block cache requests of at most 1 MiB (2026-10-18, #65)

Setup as in the next section (RustFS, 20 ms per request, 50 MiB/s per response; 3 runs each, interleaved). The cache
fetched each run of missing blocks in one GET however long; storage option `timelake_cache_request_bytes` now splits
longer runs into parts fetched at once.

| Largest GET | First run, geomean (50 MiB/s) | No throughput cap | First-run requests, 17 queries |
|---|---:|---:|---:|
| No limit | 126 ms | 104 ms | 247 |
| 8 MiB | 126 ms | | |
| 4 MiB | 126 ms | | |
| 2 MiB | 123 ms | 104 ms | 268 |
| 1 MiB (one block) | 115 ms | 105 ms | 364 |
| 512 KiB (blocks of 512 KiB) | 111 ms | | |

- The gain is in the heavy queries: `daily-activity` 237 → 198 ms, `avg-vs-projected-fuel-consumption` 240 → 224 ms.
  Point queries read one block per column and don't change; repeats come from the cache and don't change.
- Without a throughput cap the size doesn't matter, so the gain is the parallel transfer of a long run.
- Default 1 MiB, one block per GET. Smaller parts went on gaining here, but each extra parallel request may open a
  connection, which on S3 costs TLS handshakes this plain-HTTP setup doesn't model; the AWS runs will check.
- Column chunks in the TSBS IoT readings: 3 KiB (`tags_id`) to 5.7 MiB (`latitude`) per 1M-row row group, so most
  scans read runs of 1–6 blocks. Merging nearby runs into larger requests (the issue's other half) would only add
  bytes per request, which costs time at a per-request rate; not done.

## P8: block cache fetches separate runs at once (2026-10-18)

The block cache answers a ranged read with one GET per run of missing blocks, and awaited them one after another, so
a read of three column chunks took three round trips. They now go out together.

TSBS IoT standard, maintained, on RustFS behind `tools/s3proxy` (20 ms per request, 50 MiB/s per response), release
build, filter pushdown off, 4 runs each; median first run and best repeat, geomeans over 17 queries:

| | Before | Runs at once |
|---|---:|---:|
| First run | 162 ms | 125 ms |
| Best repeat | 13.3 ms | 12.7 ms |
| `one-truck-all-history`, first run | 233 ms | 109 ms |
| `one-truck-hourly-avg`, first run | 170 ms | 89 ms |
| `avg-vs-projected-fuel-consumption`, first run | 320 ms | 241 ms |

Unit test: three runs take one request's latency (`block_cache::tests::separate_runs_are_fetched_at_once`).

**The local S3 target on macOS.** RustFS in Docker Desktop stalled about 200 ms on new connections opened several at
a time (fresh connections fetching 1 MiB, 8 or 16 at a time: 3–10 of 48 took over 150 ms; one at a time, none). First runs
there were bimodal by about 200 ms, which hid differences like the one above. RustFS's native macOS build has no
stall (48 of 48 under 10 ms), and the bench README now uses it. Local-S3 first-run numbers before 2026-10-18 carry
the stall; AWS runs don't. `s3proxy` also gained `-mibps` (timebench `--mibps`), a throughput cap per response, so
request sizes count as on S3 (roughly 50–90 MiB/s per request).

## P8: filter pushdown, by store (2026-10-17)

Laptop (M1 Pro), release build, TSBS standard scale, maintained checkpoint, Timelake reader, each query in a fresh
process. Parquet filter pushdown (with filter reordering) decodes a row group's filter columns first and the other
columns only for rows that pass; the setting `filter-pushdown` chooses it.

**Local disk**, one first run and 5 repeats, geomean of per-query medians, each pair run twice:

| Geomean first / best | Off | Pushdown | Pushdown + reorder |
|---|---:|---:|---:|
| IoT (12 queries) | 29.7 / 10.7 ms | 29.7 / 10.3 ms | 29.4 / 10.2 ms |
| DevOps (15 queries), two runs | 30.6 / 16.5, 30.6 / 16.2 ms | | 28.9 / 15.6, 29.2 / 15.5 ms |

- Faster: IoT `long-daily-sessions` −40%, `long-driving-sessions` −30%, `stationary-trucks` −15%; DevOps
  `high-cpu-all` −20%, `double-groupby-1` −15%, `double-groupby-all` −10%: filters that keep few rows.
- Slower: IoT `avg-vs-projected-fuel-consumption` +9–20% and `avg-load` +11%: filters that keep most rows pay for
  evaluating them while decoding. Point queries are unchanged.

**Object storage**, IoT (17 queries) on RustFS (native, see below) behind `tools/s3proxy` with 20 ms per request,
with the block cache fetching runs at once (next section); median of 3–4 first runs and best repeat, geomeans:

| | Off | Pushdown + reorder |
|---|---:|---:|
| 20 ms, 50 MiB/s per response: first run | 125 ms | 147 ms |
| Same, best repeat (from the cache) | 12.5 ms | 11.9 ms |
| 20 ms, no throughput cap: first run | 102 ms | 115 ms |
| Same, best repeat | 12.5 ms | 11.5 ms |
| No block cache (in-process store over local files, 20 ms per GET), best of 3 cold runs | 192 ms | 253 ms |

- Pushdown fetches a row group's filter columns, then its other columns: one more round trip per row group, which a
  cold query waits for (`one-truck-all-history` 111 → 152 ms, `avg-load` 171 → 196 ms). Repeats from the cache gain
  as on local disk.
- With the cache's runs fetched one after another (before the next section), the extra round trip hid behind the
  others: 162 ms both ways.

Decision: `filter-pushdown = auto`, on for local files and off on object storage; `true` for repeat-heavy readers
on object storage. Timelake's scans no longer follow `datafusion.execution.parquet.pushdown_filters`.

Other options measured on the way, not taken:

- **Codec** (IoT, best geomean, data size): ZSTD 3 11.5 ms 200 MB, ZSTD 1 11.1 ms 204 MB, LZ4 12.3 ms 242 MB,
  Snappy 10.8 ms 277 MB. ZSTD 3 stays the default; the codec now follows `write.parquet.compression-codec`.
- **TopK on the newest reading before a time across the fleet** (#72): 75–113 ms; DataFusion's TopK dynamic filter
  prunes 1 of 12 row groups on day files. A scan that reads partitions newest first and stops once the top k are
  settled would be about 3× faster; recorded on #72.
- Profile of `avg-vs-projected-fuel-consumption` (11.7M rows × 3 columns): decoding 248 ms CPU, join 130 ms, partial
  aggregate 171 ms; DataFusion's operators, not Timelake's scan, take most of it.

## Columns encoded in parallel (2026-10-17)

Same machine, data and method as streaming compaction below. The shared file writer (`timelake_format::file`)
encodes each row group's columns on scoped threads; files are byte-identical to iceberg-rust's writer (test
`write::tests::shared_writer_matches_iceberg_rust`).

| | Before (streaming merge) | Parallel columns |
|---|---:|---:|
| `maintain` (72 files → 3), 3 runs | 2.41, 2.37, 2.37 s | 1.21, 1.16, 1.17 s |
| Peak RSS | 529–542 MB | 424–480 MB |
| `import` of `readings.parquet` (11.7M rows, one append, `--no-maintain`), 2 runs | 6.25, 5.82 s (`d703958`) | 4.82, 4.62 s |

User CPU for `maintain` stays about 3.2 s: the same work on more cores.

## Streaming compaction (2026-10-17, [spec 19](../../spec/0019-compaction.md))

Laptop (M1 Pro), local disk, release build. TSBS IoT readings (11,671,497 rows, 2026-01-01 to 01-03) split into 72
hourly Parquet files and imported with `timelake import --no-maintain` (one file per commit, day partitions), then
`timelake maintain tsbs.readings` on a fresh copy each run; time from the command's report, peak memory from
`/usr/bin/time -l`.

| | Time (3 runs) | Peak RSS |
|---|---:|---:|
| Before (in-memory sort, `d703958`) | 3.73, 3.65, 3.65 s | 1.95, 1.98, 1.95 GB |
| Streaming merge | 2.41, 2.37, 2.37 s | 532, 542, 529 MB |
| Streaming merge, without writing the output | 0.44 s | |
| `maintain` with nothing to do | | 19 MB |

- Output: the three compacted files hold the same rows in the same order as before (compared column by column).
- One day alone (24 files): 362 MB. With `row-group-rows = 131072`: 390 MB for three days instead of 536 MB.
- Read batch rows and read-ahead (1,024–16,384 rows, 1–4 batches): 2.34–2.43 s and 438–571 MB, no trend beyond
  noise; defaults 4,096 rows and 1 batch.
- Data page size (files written with 32 KiB, 128 KiB pages): 347 and 365 MB for one day, against 362 MB with 1 MiB.
- Reading the same 24 files outside the engine (parquet-rs, 8,192-row batches, one batch from each in turn): 67 MB
  synchronously from the files, 134 MB with each file in memory, 155 MB with the async reader. Per open input the
  cost is its row group held while decoding.

## P5: block cache (2026-10-17)

Measured on the benchmark instance (c8gd.2xlarge, us-east-2) on the S3 tables of the weekly run of 2026-10-16, with
`timebench run … --reuse --checkpoints maintained --runs 3 --concurrency 1,4,16` and `TIMEBENCH_TIMELAKE_OPTIONS`
setting the cache; one run per setting, commit `7e38163` (branch `block-cache`). Geometric means over the queries,
requests over all queries (runs in [`experiments/2026-10-17`](experiments/2026-10-17/README.md)):

| TSBS IoT, S3 | Cache off | Memory (default, 1 MiB blocks) | 256 KiB blocks | Disk, second process |
|---|---:|---:|---:|---:|
| First run (new process) | 151 ms, 279 requests | 150 ms, 251 | 150 ms, 279 | 71 ms, 58 |
| Repeat runs | 54 ms, 221 requests | 16 ms, 0 | 16 ms, 0 | 16 ms, 0 |
| Queries/s, 1 / 4 / 16 clients | 22 / 94 / 288 | 133 / 339 / 398 | 133 / 345 / 395 | 136 / 345 / 395 |

| TSBS DevOps, S3 | Cache off | Memory (1 MiB) | 256 KiB blocks |
|---|---:|---:|---:|
| First run | 203 ms, 295 requests | 171 ms, 295 | 262 ms, 430 |
| Repeat runs | 85 ms, 261 requests | 27 ms, 0 | 26 ms, 0 |
| Queries/s, 1 / 4 / 16 clients | 9 / 19 / 21 | 18 / 22 / 21 | 18 / 22 / 21 |

- Repeat runs read nothing from S3: the data comes from memory, and a repeat within a second of the last query reuses
  the table version without the freshness check (as before). Examples: `one-truck-last-hour` 36 → 4 ms,
  `cpu-max-all-8` 133 → 13 ms, `single-groupby-1-8-1` 55 → 8 ms.
- DevOps at 16 clients stays at 21 queries/s: its dashboard queries are limited by computation, not reads.
- 256 KiB blocks: no gain on repeats, and more requests on first runs (DevOps `cpu-max-all-8` 10 → 83 requests,
  1,016 ms), since runs of missing blocks break up more often. 1 MiB stays the default.
- First runs vary: `one-truck-last-hour` took 170 ms with the memory cache against 74 ms without it, in one run each,
  with the same 6 requests; a 1 MiB block reads more bytes than the ranges it covers. Worth more runs.
- A second process with the disk cache warm: first runs 151 → 71 ms, requests 279 → 58.

## P2 + P3: footers in the head, connections opened early (2026-10-14)

- **P2:** the head also carries the Parquet footers (with page indexes) of the newest files, in what the last-value
  index leaves of the 1 MiB budget, so a cold scan doesn't read footers first.
- **Cold load in one round trip:** on stores that list by prefix, a cold load lists `metadata/v` while it reads the
  head. The listing says which version is newest, so a current head needs no second request. A reader that already has
  a version checks only for `vN+1`, without downloading the head again.
- **P3:** a cold load can also send a few small HEAD requests, so the data reads that follow find open connections.
  Measured below, it gained little, so it is off by default (`timelake_warm_connections`).

Unit test (`cold_queries_read_the_head_first`): a cold `latest` waits for 1 round trip (P1: 2, before: 3), a cold
filtered scan for 2 (P1: 3, before: 6).

**Tigris, cold queries only** (`v0/small.py --queries-only --cold-runs 5` on warehouses written by the full runs,
three batches alternating between setups; median of 15 first runs in a fresh `Lake`, ms):

| First query | No head | Head + footers | + 4 warm-up connections |
|---|---:|---:|---:|
| `one-truck-latest` | 810 | 210 | 213 |
| `last-loc` | 762 | 269 | 273 |
| `one-truck-history` | 1,187 | 522 | 497 |
| `fleet-avg-velocity` | 1,094 | 511 | 492 |

**S3 us-east-2, cold queries only** (same method, on a warehouse written by a full run of this code; "no head" is the
P1 run written with `--head-format none`):

| First query | No head | Head + footers | + 4 warm-up connections | `timelake_version_lookup=hint` |
|---|---:|---:|---:|---:|
| `one-truck-latest` | 509 | 240 | 245 | 305 |
| `last-loc` | 601 | 313 | 329 | 366 |
| `one-truck-history` | 1,031 | 560 | 543 | 644 |
| `fleet-avg-velocity` | 991 | 567 | 543 | 621 |

P1 alone measured 318 / 446 / 1,052 / 714 ms on Tigris (one run each, below). Opening connections early saves at most
about 20 ms on the scans and nothing on point queries, within noise on S3; it costs 4 HEAD requests per cold load, so
it is off by default (`timelake_warm_connections=4` turns it on). `hint` costs about one round trip (60 ms on S3) per
cold load and avoids the LIST. Queries-only runs read but don't write, so they are cheap to repeat on a free tier.

## P1: one-request table state (2026-10-14)

After each commit the writer also writes `metadata/timelake-head` in the background: the table metadata, the live files
with their statistics, and the last-value index while it fits in 1 MB. A cold reader loads it instead of the version
hint, metadata, manifest list and manifests, and checks that no newer version exists while the query is planned (HEAD of
`vN+1.metadata.json`; a LIST of that name on Tigris). Unit test (`cold_queries_read_the_head_first` in
`crates/timelake/src/head/mod.rs`): a cold `latest` waits for 2 round trips instead of 3, a filtered scan for 3
instead of 6.

**Small run** (`v0/small.py --windows 50`, with `--head-format none` for "before"; raw lines in
[small.laptop.jsonl](small.laptop.jsonl)). First query in a fresh `Lake`, in ms; S3 is the mean of two runs each, Tigris
one run each:

| First query | S3 before | S3 P1 | Tigris before | Tigris P1 |
|---|---:|---:|---:|---:|
| `one-truck-latest` | 502 | 314 | 868 | 318 |
| `last-loc` | 676 | 421 | 1,097 | 446 |
| `one-truck-history` | 986 | 823 | 1,484 | 1,052 |
| `fleet-avg-velocity` | 1,013 | 780 | 1,143 | 714 |

Warm queries and commits don't change (the head is written after the commit returns). Tigris "before" already uses the
LIST check, which is why it is lower than the 1,005 ms of the P4 run. The rest of a cold query is mostly opening
connections (P3) and reading Parquet footers (P2). The two Tigris runs used about 2,600 writes, 2,000 reads and 70 MB,
inside the free tier.

## P4: two-step commit (2026-10-13)

An append now encodes its data files, manifests, manifest list and last-value index, uploads them all at once, then
makes the one conditional write. The version hint is updated in the background. Unit test: an append waits for 2
round trips instead of 5 (`append_takes_two_round_trips` in `crates/timelake/src/commit.rs`).

**v0 ingest on S3 us-east-2** (1,728 commits, `v0/ingest.py --system timelake --storage s3` through `tools/s3proxy`,
the `aws-s3-p4` record in [v0_ingest.laptop.jsonl](v0_ingest.laptop.jsonl); before: [S3.md](S3.md)):

| | Before | P4 |
|---|---:|---:|
| Commit p50 | 483 ms | 243 ms |
| Commit p95 | 2,007 ms | 1,630 ms |
| Whole ingest | 1,307 s | 795 s |
| Objects / data files written | 1,083 / 286 | 1,083 / 286 |

p95 is mostly the inline compactions (235 of them), which read data back and are bound by bytes, not round trips.

**Tigris vs. S3, small run** (`v0/small.py --windows 50`: 100 commits, then 4 queries, first run in a fresh process
and best of 2 warm runs; Tigris bucket in its global location):

| | S3 us-east-2 | Tigris (global) |
|---|---:|---:|
| Commit p50 / p95 | 198 / 1,086 ms | 252 / 863 ms |
| `one-truck-latest` first / warm | 553 / 1 ms | 1,005 / 1 ms |
| `last-loc` first / warm | 673 / 66 ms | 1,084 / 57 ms |
| `one-truck-history` first / warm | 1,062 / 139 ms | 1,973 / 270 ms |
| `fleet-avg-velocity` first / warm | 1,010 / 160 ms | 1,255 / 170 ms |

Cold queries are slower on Tigris because of one request type, not the store overall: see "Why Tigris was slower
here" below. One small run: indicative only. The run used about 1,000 writes, under 1,000 reads and 33 MB on Tigris, inside its free tier.

### Why Tigris was slower here (2026-10-13)

Per request on a warm connection from the same laptop (`p50 / p90` ms, 10 requests each, boto3):

| Request | S3 us-east-2 | Tigris (global) |
|---|---:|---:|
| GET, 2-byte object | 67 / 72 | 37 / 38 |
| HEAD, existing object | 53 / 61 | 36 / 44 |
| **HEAD, missing object (404)** | **53 / 56** | **283 / 314** |
| GET, missing object (404) | 61 / 70 | 285 / 311 |
| GET, 256 KB range | 70 / 79 | 59 / 67 |
| PUT, 1 KB | 114 / 120 | 79 / 88 |
| PUT, `If-None-Match: *` | 107 / 110 | 82 / 88 |
| LIST, one table's `metadata/` | 82 / 96 | 55 / 58 |
| LIST, keys after `v9` | 51 / 56 | 38 / 42 |

Tigris is faster for every request that finds its object, as it claims. Its own benchmark (1 KB objects, a client in
San Jose next to a Tigris region, YCSB) measures exactly those. A key that doesn't exist costs about 285 ms, likely
because a global bucket has to check beyond the nearest region. Timelake's reader looks up `vN+1.metadata.json`
(normally missing) on every table load, so each cold query on Tigris pays it once or twice. Checking with a LIST of the
`vN+1` prefix instead would take about 40 ms there ([spec 44](../../spec/0044-timebench.md), [spec 7](../../spec/0007-table-head.md)).
