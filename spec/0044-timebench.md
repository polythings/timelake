---
number: 44
title: Benchmark harness: timebench
area: Benchmarks
status: in-progress
updated: 2027-01-02
versions: []
related: [8, 45, 46]
issues: [64, 81, 90, 94, 132, 137, 138, 139, 147, 148, 149, 150, 151, 152, 153, 326, 436, 581, 612, 644, 645, 770, 771]
---

# 44. Benchmark harness: timebench

**In progress** · updated 2027-01-02 · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Benchmarks against every alternative](milestones/benchmarks.md)
· related: [spec 8](0008-format-versions.md), [spec 45](0045-iiot-benchmark.md), [spec 46](0046-agent-benchmark.md)
· decision records: [The benchmarks use IoTDB's table model](decisions/0085-iotdb-table-model.md), [The benchmarks keep readings in Cassandra in two layouts](decisions/0086-cassandra-layouts.md)

## Summary

One reproducible suite run against Timelake and every alternative with each system's own tooling: TSBS IoT and DevOps plus lake-specific workloads (streaming ingest, late data, maintenance, cost), local and on object storage, every run kept with its commit, and a weekly regression run.

## Design

One reproducible suite, run against Timelake **and every alternative** in [landscape](landscape.md), using each system's idiomatic tooling.

### Base workload: TSBS IoT, adopted
We adopt the **TSBS IoT use case** (Timescale's Time Series Benchmark Suite) rather than inventing our own. It is the de-facto TSDB benchmark with an IoT scenario, it has published results for TimescaleDB, InfluxDB, QuestDB, and TDengine, and it already models what IoT data looks like:
- **Scenario:** A fleet of trucks.
  - `readings`: 7 metrics + 8 tags
  - `diagnostics`: 3 metrics + 8 tags
  - Nanosecond timestamps, one record per ~10 s
  - **Includes out-of-order and missing data**
- **Scale:** The number of trucks (we use 1k / 10k / 100k).
- **The 12 IoT queries:**

| TSBS query | Shape it exercises |
|---|---|
| `last-loc` | Last value per series |
| `low-fuel`, `high-load` | Latest-state filter across the fleet |
| `stationary-trucks` | Recent-window aggregate per series |
| `long-driving-sessions`, `long-daily-sessions` | Session/state analysis over a window (≈ `state_duration`) |
| `avg-vs-projected-fuel-consumption`, `avg-load` | Group-by aggregate over tags |
| `avg-daily-driving-duration`, `avg-daily-driving-session` | Daily bucketing + sessions |
| `daily-activity` | Uptime/downtime per day (≈ `uptime`) |
| `breakdown-frequency` | Event detection over history |

**Data generation:** Use the TSBS generator (`tsbs_generate_data --use-case=iot`), then convert it once to Parquet as the common input for every system. The data is the same as in published TSBS results, but the method isn't: TSBS loads in bulk with parallel workers and reports throughput, while timebench streams commits and times single queries from fresh processes. Numbers that sit next to published ones need TSBS's own loader and query runner ([spec 44](0044-timebench.md)).

### Lake extensions (what TSBS doesn't cover)
TSBS assumes a database. A lake also has to be judged on these, borrowing ideas from IoTDB-Benchmark and TPCx-IoT (out-of-order ingestion, downsampling):

| Workload | Measures |
|---|---|
| **Streaming ingest** in small batches (1 s / 10 s / 60 s) | Throughput; **freshness** (write → visible to a query); files and metadata created per hour |
| **Bulk load / backfill** of 1 year | Time, cost, final file count, behavior under concurrent live ingest |
| **Late data** at 1% / 10% / 30%, up to 30 days late | Query correctness, small-file growth, rollup correctness after refresh |
| **Maintenance** | Compaction time/cost; query speed before vs. after; snapshot/metadata size over 30 days of commits |
| **Rollups** | Rollup refresh cost; TSBS daily queries answered from rollups vs. raw |
| **Deletes** | Logical delete (device + range) latency; GDPR purge time and bytes rewritten |
| **Extra query shapes** | Time-weighted average with irregular sampling; gap-filled `time_bucket`; ASOF join of two series; raw range read for 1 / 100 series over 1 h / 1 d / 30 d |
| **Storage** | Bytes on disk per raw row (compression), object count |

### Systems under test
| Category | Systems | Writer / engine used |
|---|---|---|
| Timelake | Lake-only, object-store WAL, Valkey hot store (Q5 ([#107](https://github.com/polythings/timelake/issues/107))) | Timelake writer; Timelake reader **and** plain DuckDB |
| Plain Iceberg | Iceberg + REST catalog | PyIceberg / Spark write; DuckDB, Trino read |
| Managed Iceberg | S3 Tables; R2 Data Catalog | Spark/PyIceberg write; **Firehose → S3 Tables** (AWS's recommended streaming path; planned, needs an AWS Paid plan); Athena / DuckDB read |
| Other formats | Delta Lake, Hudi, Paimon, DuckLake, Lance | delta-rs, Spark, Flink, DuckDB, lance |
| No table format | Plain Parquet files per commit, by day (what a Firehose or Kafka Connect S3 sink writes) | pyarrow; DuckDB and DataFusion over a listing |
| TSDB baselines | TimescaleDB, InfluxDB 3 Core, QuestDB, ClickHouse, Apache IoTDB, Apache Cassandra | Their native TSBS loaders; in timebench, each one's recommended client ([spec 45](0045-iiot-benchmark.md)) |

PyIceberg appends are the naive baseline (what v0 compares against today). Published results must also include Iceberg written the way an expert team would (planned): a Flink or Spark streaming sink that batches commits, with scheduled `rewrite_data_files` and sorting; the Kafka Connect Iceberg sink; iceberg-rust; and DuckDB's Iceberg writer. Beating only the naive writer proves too little.

### Default and tuned (decided 2026-10-20, D23)

Every system runs twice, so results neither flatter a system with expert tuning nobody does nor punish it for
defaults nobody keeps:

- **Default:** installed and loaded with its defaults, the way a team's first afternoon with it looks: tables as its
  library or loader creates them, no sort order or indexes chosen, its server settings as shipped.
- **Tuned:** configured as its own docs recommend for the workload, using anything the system offers: layout, sort
  order, indexes, compaction, server settings, and precomputation (Timelake rollups, TimescaleDB continuous
  aggregates, ClickHouse materialized views and projections, QuestDB materialized views, InfluxDB's caches). Where a
  system's precomputation is read by different SQL, it gets a tuned version of the queries, written as its docs show;
  every answer is still checked against the reference.

| System | Default | Tuned |
|---|---|---|
| Timelake | the contract only (time column, series key), default settings | rollups for the workload's bucketed queries, settings for the workload; queries unchanged (routing) |
| Iceberg, S3 Tables | PyIceberg appends, day partitions | a sort order on (series key, time) and sorting compaction; later the expert writer below (#138) |
| Delta Lake (delta-rs) | tables as `write_deltalake` creates them, no maintenance | day partitions, zstd, Z-order by (series key, time), a checkpoint of the log, old files deleted |
| Paimon (Java API) | tables as they are created, with a primary key where rows repeat; compaction of small files | day partitions of one bucket, clustered by (series key, time) while it ingests, deletion vectors where there is a primary key, a full compaction, old snapshots deleted |
| Hudi (Java client) | copy-on-write tables without partitions, inserts that fill up small files, upserts where rows repeat | day partitions; bulk inserts with clustering by (series key, time) after every 100 commits; merge-on-read tables, compacted after every 100 commits, where rows repeat; old files deleted |
| DuckLake | tables as `CREATE TABLE` makes them, inserts of up to 10 rows kept in the catalog, `CHECKPOINT` | day partitions, a sort order on (series key, time), zstd, inserts of up to 100,000 rows kept in the catalog, `CHECKPOINT` every 100 commits ([compared](../bench/results/experiments/2026-12-26/README.md)), old snapshots and files deleted |
| Lance | appends | compaction and scalar indexes on the series key and time |
| Parquet files | a file per commit | one sorted file per day |
| TimescaleDB | a hypertable, row store | columnstore (segment by the series key, order by time) and continuous aggregates, read by its tuned queries |
| ClickHouse | MergeTree ordered by time | ordered by (series key, time), monthly partitions, ReplacingMergeTree, materialized views and projections, read by its tuned queries |
| QuestDB | tables as ingestion creates them | indexed SYMBOL keys, dedup keys, materialized views, read by its tuned queries |
| Apache IoTDB ([decision 85](decisions/0085-iotdb-table-model.md)) | the workload's tables in its table model, the series key as tag | what describes a device as attributes in the tables of its readings, which saves the joins, and `last_by` for the newest rows, read by its tuned queries |
| Apache Cassandra ([decision 86](decisions/0086-cassandra-layouts.md)) | as an IoT platform keeps any device's data: a row for each value, by device, measurement, and month; its settings as shipped | a row for each reading, by device and day, the newest first, time-window compaction, `cassandra_latest.yaml` |
| InfluxDB 3 Core | as shipped (a query reads at most 432 files) | the file limit raised, the last value and distinct value caches, read by its tuned queries |

Runs record their tuning; the weekly schedule runs both every week, over more days of the instance. The site shows
one tuning at a time with a switch per section, entries keeping their plain names. The lake systems have both
since 2026-10-20 (a tuned run runs `bench/tunings/<workload>/<system>.sql` after creating the tables, and reads a
query's `[<reader> tuned]` version where it has one); Timelake's tuned IIoT tables have an hourly rollup per tag. The
database servers have both since 2026-10-20 too: TimescaleDB's continuous aggregates, QuestDB's materialized views,
ClickHouse's materialized views (TSBS only: IIoT's rows repeat, and an insert-triggered view would count them twice),
InfluxDB's last value cache. Where rows repeat, every system removes them in both tunings, since the answers are wrong
otherwise. Measured on 7 days of IIoT (bench/results/experiments/2026-10-20), tuned against default after maintenance:
TimescaleDB 378 → 59 ms, QuestDB 376 → 82 ms, ClickHouse 267 → 199 ms; InfluxDB as shipped refuses 3 of 11 queries,
which would read more files than its limit, and 3 more ran into the time limit, which may have been the harness's fault
(#560). TimescaleDB's continuous aggregates miss rows that arrive late into hours already materialized until the next
refresh, so its tuned answers right after ingest are wrong where they read them. Work: #147 (harness), #148 (site), #149
(lake systems), #150 to #153 (TimescaleDB, ClickHouse, QuestDB, InfluxDB).

### Methodology
- **Same hardware and same object store** for every lake system:
  - Locally: RustFS (or SeaweedFS), with injected latency (e.g. toxiproxy) to approximate S3's per-request latency.
  - Published runs: real S3 in-region, plus S3 Express One Zone and R2. Local object stores don't reproduce S3's request latency, so they are for repeatability only. MinIO's community edition is no longer maintained.
  - **Planned: one published run per popular object store**, each with latency, request counts and $ per month at that store's prices: AWS S3 (Standard, Express One Zone), Cloudflare R2, Tigris, Wasabi, Backblaze B2, Azure Blob, Google Cloud Storage. Stores without request fees (R2, Wasabi) or with different latency (Tigris, Express) change the cost and speed picture most.
- **Object-store compatibility matrix (CI):** S3, GCS, Azure Blob, R2, Tigris, Wasabi, Backblaze B2, RustFS, SeaweedFS, Garage. Each is tested for the features Timelake relies on, especially **conditional writes** (`If-None-Match` / `If-Match`), which the object-store-only catalog and WAL require ([spec 3](0003-object-store-catalog.md), [spec 14](0014-hot-tier.md)).
- **Store notes (measured 2026-10-13 from a laptop, warm connections, [bench/results/PERFORMANCE.md](../bench/results/PERFORMANCE.md)):**
  - **Tigris** answers GET, HEAD, PUT and LIST faster than S3 us-east-2 (small GET 37 vs 67 ms, PUT 80 vs 110 ms), but a request for a key that doesn't exist (HEAD or GET 404) takes about 285 ms, against 55 ms on S3. Timelake's reader asks for `vN+1.metadata.json` on every table load, so on Tigris each cold load paid it. A LIST of that exact name answers the same question in about 40 ms; it is the default check on Tigris since P1 ([spec 7](0007-table-head.md)).
  - **Tigris global buckets** are strongly consistent within a region and eventually consistent across regions; a conditional write is decided by the bucket's leader only with `X-Tigris-Consistent: true`. Writers to one table from different regions need that header or a single-region bucket. To verify in the compatibility matrix.
- **Cold and warm runs reported separately:** cold means no local caches.
- **Results include:** p50/p99 latency, bytes read, **object-store request counts**, and **estimated $** (per query, per GB ingested, per month of storage). Storage is everything that is there. The part that a system deletes by itself later, such as files that wait for running queries, is given beside it and not in the monthly price, for every system.
- **Configurations:** Every system's configuration and version is committed, in a default and a tuned form (above), and vendors are invited to review.
- **Harness (built 2026-10-15):** `timebench` in `bench/timebench`, named on its own because it may move to its own repository: only its Timelake adapter knows Timelake. The website explains its method at /benchmarks/timebench. Our own benchmark system, extended over time with new workloads and systems: public benchmarks miss most of what a time-series lake has to do in practice (streaming commits, late data, maintenance, cost), and it isn't limited to Iceberg.
  - A **workload** is data at a named scale, the order its rows arrive in (in stages, each optionally ending at a checkpoint), and its queries (written once with dialect placeholders; a reader-specific version only where its SQL lacks a construct). Now: TSBS IoT (`small`, `standard`, `large`), TSBS DevOps cpu-only (`small`, `standard` = 4,000 hosts) and IIoT ([spec 45](0045-iiot-benchmark.md)).
  - A **system** is one adapter: create tables, append a commit, run its own maintenance, open its readers. Now: Timelake, Iceberg (PyIceberg), S3 Tables, Delta Lake (written by delta-rs), Paimon (written through its Java API), Hudi (written with its Java client), DuckLake (its catalog in a DuckDB file, SQLite, or PostgreSQL, each with small inserts kept in the catalog and without), Lance, plain Parquet files, TimescaleDB (any server: a container, the benchmark instance, Tiger Cloud), ClickHouse, QuestDB, InfluxDB 3 Core, Apache IoTDB, Apache Cassandra, and `reference` (the right answers, [spec 45](0045-iiot-benchmark.md)).
  - A **run** streams the workload into each system, then runs every query in a fresh process on every reader at each checkpoint (right after ingest, after maintenance), and checks that row counts match across readers.
  - **Under load (2026-10-15):** fresh readers probe each system while it ingests (query latency under writes, and whether they see every finished commit); then 1, 4 and 16 dashboard clients query at once (queries per second, p50/p95/p99). On AWS, every record carries its cost at S3 list prices; machines are not priced yet.
  - **History:** every run is one file in `bench/results/runs/` with the commit, machine, versions and all measurements. The website charts it per target. Runs from before the harness (v0, Tiger Cloud) were converted.
  - `timebench run tsbs-iot --scale small` reproduces a run; `report` and `history` read them back.
- **End-to-end run on AWS:** `bench/e2e/kinesis.py` deploys the quick start's Kinesis path (`examples/aws-lambda`) in one CloudFormation stack, sends synthetic readings with repeats, unreadable records, and calls that fail after their commit, and passes only if every reading is in the table exactly once, no two function copies report the same table version, and every unreadable record was kept. Missing rows are counted by shard. It reports append lag, commits, retries, requests, and cost, and deletes the stack. Run by hand; results in `bench/results/e2e/`.
- **Many writers on one table:** `timebench writers` runs N processes that append to one Timelake table at once (closed loop or paced), with a share of batches sent twice, and compares every row with what was sent. It reports commits per second, append latency (p50, p95, maximum), commit attempts, appends that gave up, compaction's share, and requests per commit. Results in `bench/results/writers/`.
- **What ingest costs the store (2026-12-23):** a run reports write amplification (rows written to data files, merges included, per row appended), files per partition at the peak and at the end, and requests by kind, uploads, and dollars per GB of rows appended. The IIoT workload can let a share of its rows arrive late (`late=20:6`: 20%, up to 6 hours), with even or exponential delays; the weekly run has it as the variant `late`.
- **A stream of small reads:** `timebench reads` sends a seeded stream (84% one series' latest value, 1% a machine's last 10 alarms, 5% every series' latest value, 9% one series' last hour, 1% a long range; popular series far more often) to tables a run left, in one process that keeps its reader open and in a new process per read. It reports p50, p90, and p99 per kind of read, requests and bytes, and the share of blocks from memory, disk, and the store. The baseline is DuckDB on plain Iceberg, and both systems' tables must be in the same state: after their maintenance, unless the run asks for them as ingest left them. The results name the run that made the tables, and their live files and rows. Results in `bench/results/reads/`.
- **Orders of events around a commit (2026-12-23):** a check from outside rather than a benchmark: `timebench orders` holds a writer back at each of its requests in turn, on an S3 server in memory, while others commit, the process ends, an answer is lost, or the table is dropped and created again, and then counts the rows. An order that isn't in the situation it is about fails. It found that a late write of the head, or an expiry, by a writer of a dropped table made the new one unreadable ([#277](https://github.com/polythings/timelake/issues/277), [#293](https://github.com/polythings/timelake/issues/293)); since drops leave a marker ([spec 2](0002-commits.md)), neither does. Open bugs are listed in the check with their issue; whoever fixes one takes it out. With `--writer js`, the writer and a late process are JavaScript (`TableWriter`, `Lake`); that found that the client read a dropped table's version ([#326](https://github.com/polythings/timelake/issues/326)). Three groups are about maintenance: a retention that is held while others append a reading of a new series as old ([#290](https://github.com/polythings/timelake/issues/290)), and a rollup that is refreshed after a rollback of its table, beside a refresh from before it ([#405](https://github.com/polythings/timelake/issues/405)), and each pair of two commits that change the last-value index or its rows, of which one is held ([decision 87](decisions/0087-what-needs-no-older-rows.md)). They compare the last-value index with the rows, too. `bench/tests` runs a small set of all, with tables that expire metadata sooner; all of them run before a release.
- **Beside the last release (2026-12-24):** `timebench compat` lets this version and the last release, from PyPI and npm, use the same tables in turns ([spec 8](0008-format-versions.md)). PyIceberg reads the files after each write, by field id, as a judge that knows nothing of Timelake. Another program can change the table in between (names, wider types, new and dropped columns and fields, settings, rows of its own, rows it deletes or gives to another device under a rollup, and the rollup's own files, written again), and a retention can be made longer, shorter, or removed while a rollup keeps the history. A table can be dropped and created again while the last release goes on writing to the old one. What is found goes into issues, and stays in the check's list of known problems until it is fixed.
- **The other lakehouse formats (since 2026-12-26):** `bench/profiles/lakehouse.toml`, run by hand and shown on the website as the variant `lakehouse`, so that it doesn't take the place of the weekly run. DuckLake, Delta Lake (written by delta-rs), Paimon (written through its Java API), and Hudi (written with its Java client) are there (#644). The writers that need a JVM are one program, `bench/tools/jvmwriter`, that `infra/jvm.sh` builds on the machine of a run; the time the JVM takes to start is recorded by itself. A catalog's database counts: its bytes are in the storage, at the price of a disk, and a run records the CPU time of the whole machine, with the processes that a system needs beside its writer. Storage has the snapshots that a system keeps; [where the bytes are](../bench/results/experiments/2026-12-26/stored-bytes.md).
- **Weekly regression run (decided 2026-10-15):** `bench/profiles/weekly.toml` every Monday (and `iiot.toml`, industrial IoT, every Thursday, so each fits in a day: every system on local disk, then the lake systems on S3, since 2026-10-20) on one fixed instance in us-east-2 (c8gd.2xlarge, local NVMe), started by a GitHub Actions workflow through a role limited to that instance. The instance stops itself when done; an hourly job commits finished runs, so a run may take longer than a GitHub job. When AWS has no capacity for the instance, the start asks again every 15 minutes for up to 5 hours. Same workloads, scales and pinned competitor versions each week, so changes in the history come from Timelake. No benchmark runs in CI.
- **A gate on request and byte counts in CI (2026-12-23):** those counts don't depend on the machine, so they catch an extra metadata read or a lost pruning step on every push. The job streams 12 million IIoT rows (`iiot tiny`: 500 tags, 2 days, enough for every query to find rows) into Timelake on a local S3 server, runs the queries at every checkpoint, and `timebench gate` compares the counts with `bench/baselines/`: exact for the requests of queries, and 2%, 3 requests, or 4 KB elsewhere. In four CI runs of one commit, all 44 request counts of queries were equal, and ingest's requests differed by 0.3%. A change that moves a count updates the baseline. Measured first with `spikes/request-counts` (2026-10-15): across three runs, query request counts were exact or within one or two requests, bytes within 0.5%, and Timelake's ingest within 0.1%.

### All data of one customer (2026-12-26)
Handing over all data of one customer, and deleting it, are measured on tables of their own: 100 customers, the largest
with a fifth of the rows, in three layouts (the customer in the series key, as an ordinary column, or with a table of its
own). The export (`timebench export`) is there for every system but the reference. The delete waits for deletes in the engine ([spec 17](0017-deletes.md), [spec 18](0018-gdpr-erasure.md)).
[`bench/README.md`](../bench/README.md#all-data-of-one-customer) has the method of both, and what the delete has to
reach ([#612](https://github.com/polythings/timelake/issues/612)). The runs are in
[`bench/results/exports/`](../bench/results/exports/README.md), and [decision 43](decisions/0043-customer-first-in-the-key.md) says which layout to take.

### Phase 0 baseline (2026-10-11)
Full results: [`bench/results/BASELINE.md`](../bench/results/BASELINE.md).
- **Coverage:** TSBS IoT (500 trucks × 3 days), TPC-H SF10, and ClickBench (10% subset), on DuckDB, DataFusion, Polars, DuckDB over Iceberg, and TimescaleDB. Local disk, M1 Pro.
- **No engine dominates.** Polars won TSBS and TPC-H, DataFusion won ClickBench, and DuckDB was close behind on all three. DataFusion is weakest on join-heavy TPC-H, which is not Timelake's workload.
- **TimescaleDB vs. lake:**
  - TimescaleDB is **~100× faster on last-value lookups** (2–3 ms vs. 34–317 ms). → The last-value index / hot store is mandatory.
  - The lake engines are **4–44× faster on analytics** and use **14× less storage** (vs. *uncompressed* TimescaleDB).
- **Sorted, day-partitioned Iceberg beat unsorted Parquet** in DuckDB (`last-loc` 2× faster). This validates time-aware layout and compaction.
- **DuckDB pitfall:** `time_bucket(INTERVAL '1 day', timestamptz)` is ~130× slower than `INTERVAL '24 hours'` ([spec 28](0028-function-library.md)).
- **DuckDB's first runs over Parquet files and Iceberg tables in these results are too high**, by 125 to 250 ms when
  repeated ([#560](https://github.com/polythings/timelake/issues/560)): the script loaded PyArrow while the clock ran.
- **Object storage (RustFS + 20 ms per request, [`OBJECT_STORAGE.md`](../bench/results/OBJECT_STORAGE.md)):**
  - First runs are 2.7–6.4× slower than local disk.
  - Repeat speed depends on in-process caching: DuckDB caches, DataFusion/Polars don't. → The reader cache is a priority.
  - Iceberg metadata adds round trips. → Catalog-side planning matters.
  - The latest-value query downloads ~165 MB.
- **Parquet vs Vortex ([`VORTEX.md`](../bench/results/VORTEX.md)):** Vortex is faster locally (2.4–4× on single-device queries), at parity to slower on object storage (more requests), and not smaller in our layout. → D16.
- **DataFusion (Rust) vs DuckDB on object storage:** DataFusion was slower on repeats (DuckDB caches file data). Which is faster on first runs can't be told (TSBS 0.29 s vs 0.35 s, single-device 0.12 s vs 0.22 s, DuckDB's too high). → D3 plus a Timelake data cache.
- **Parquet filter pushdown** in DataFusion is 1.2–1.6× *slower* on object storage (extra range requests) and slightly faster locally. Enable it per query shape.
- **Real S3 (2026-10-13, laptop → us-east-2, [`S3.md`](../bench/results/S3.md)):**
  - Right after 1,728 five-minute commits, TSBS queries take **1.5 s on Timelake** vs 3.3 s on Lance and 20–22 s on naive Iceberg and **real S3 Tables**, with 65 requests per query vs 1,500–2,800.
  - S3 Tables' managed compaction ran 2.4–2.6 h after ingest. After it, Timelake was still faster: 1.2 s vs 2.4 s on TSBS, 1.0 s vs 6.7 s on single-truck queries.
  - Timelake commits fastest: 0.48 s median, vs 0.99 s for Lance, 1.46 s for S3 Tables and 2.41 s for Iceberg.
  - Every engine is 9–24× slower on S3 than on local disk for first runs. → The reader cache matters.
  - Lance reads stale versions on S3 Express One Zone (unsorted listings); Timelake doesn't.

### Beside DuckLake (2026-12-26)
Tuned tables on S3 on a c8gd.2xlarge in the bucket's region; DuckLake is its best and worst form. TSBS IoT is the range of [five runs](../bench/results/experiments/2026-12-26/README.md), IIoT a single run. All answers were right, but for the known duplicates of the Iceberg baseline and of plain DuckDB on Timelake's tables before maintenance.

| | TSBS IoT: Timelake | DuckLake | IIoT: Timelake | DuckLake |
|---|---:|---:|---:|---:|
| Commit, median | 89 to 92 ms | 35 to 77 ms | 91 ms | 235 to 586 ms |
| Commit, 95th percentile | 230 to 274 ms | 49 to 93 ms | 343 ms | 445 to 1,248 ms |
| Requests during ingest | 8,930 | 60 to 1,111 | 4,807 | 341 |
| Stored after maintenance, without files that wait for deletion | 56 MB | 25 to 39 MB | 54 MB | 89 to 100 MB |
| Files that wait for deletion | 59 MB | 0 | 50 MB | 0 |
| Data files of the current versions | 23 MB | 25 MB | not measured | not measured |
| First runs of the queries, before maintenance (geometric mean) | 103 to 108 ms | 103 to 189 ms | 161 ms | 207 to 347 ms |
| The same after maintenance | 99 to 112 ms | 109 to 130 ms | 120 ms | 204 to 211 ms |
| After maintenance, with DuckDB as the reader of both | 178 to 189 ms | 109 to 130 ms | 314 ms | 204 to 211 ms |

- **Where Timelake is behind:** the time and the requests of a commit where rows don't repeat ([#691](https://github.com/polythings/timelake/issues/691)), the space of coordinates ([#692](https://github.com/polythings/timelake/issues/692)), kept snapshots (100, where tuned DuckLake keeps one; with one, Timelake stores 24 MB: [measured](../bench/results/experiments/2026-12-26/stored-bytes.md)), and first runs of plain DuckDB on S3. With its own reader, it is behind DuckLake's best form on 8 of the 17 queries, and by more than a quarter on 4 that read many trucks (`avg-load`, `breakdown-frequency`, `stationary-trucks`, and `fleet-last-hour-avg`: [#695](https://github.com/polythings/timelake/issues/695)).
- **Where it is ahead:** rows that can arrive twice (DuckLake has no keys and needs a `MERGE`), queries with its own reader, most of all on local disk (13 against 44 to 47 ms), and a commit on local disk (3.5 against 10 to 36 ms).
- **What doesn't compare:** DuckLake needs a database for its catalog, which the run has on the same machine. With a DuckDB file as the catalog, nothing else can read the tables while they are written.

### Public benchmarks (reviewed 2026-10-15)
We run the public benchmarks that fit a time-series lake, so results compare with published numbers, and say why for the others. The website lists the same, with a methodology page for each benchmark we run or plan (`dashboard/lib/benchmark-catalog.ts`).

| Benchmark | Status | Why |
|---|---|---|
| TSBS IoT | Running | The base workload ([spec 44](0044-timebench.md)). |
| TSBS DevOps / cpu-only | Running (2026-10-15) | The TSBS use case most databases publish; same generator. 4,000 hosts, streamed and as a bulk load (rows per second). |
| TSBS with its own tools | Planned, after F8 (decided 2026-10-15) | timebench uses TSBS's generator and queries but its own method ([spec 44](0044-timebench.md)). For numbers comparable with published TSBS results, run TSBS's loader and query runner against Timelake's server mode through the Postgres wire protocol (F8, [spec 43](0043-server-mode.md)), as for TimescaleDB; or add a Timelake target to TSBS. |
| ClickBench | Planned | A 10% subset runs in development. Comparable numbers need the full dataset on its reference machine (c6a.4xlarge). An official entry waits until the system is more refined (issue #90). Its SQL is CC BY-NC-SA, so it stays out of the repository. |
| RTABench | Planned | Fresh data, selective lookups and joins. Its pre-aggregate queries wait for rollups ([spec 27](0027-rollups.md)). |
| TSM-Bench | Planned | Seven query templates, queries while ingesting, compression. Its repository has no license: ask the authors first. |
| IoT-benchmark (Apache IoTDB) | Planned | Batch size, writer concurrency, out-of-order data and read/write mixes. Its Java adapters need a server endpoint: F8 ([spec 43](0043-server-mode.md)). |
| LST-Bench | Method only | Rounds of appends, compaction and expiry on our own data, charting how queries degrade; not its TPC-DS workload. |
| TS-Benchmark (ICDE 2021) | Not planned | Unmaintained since 2022; its five queries are covered above. |
| TSDBBench / YCSB-TS | Not planned | Unmaintained since 2019. |
| TPCx-IoT | Not planned | TPC rules allow only audited results; 1 KB key-value records don't suit columnar files. |
| STAC-M3 | Not planned | Closed, member-only, paid audits. |
| TSRBench | Not planned | Measures LLM reasoning with the series pasted into the prompt, so storage plays no part. See [spec 46](0046-agent-benchmark.md). |

## Decisions

| ID | Decision | Status |
|---|---|---|
| D15 | `timebench`: TSBS IoT as the base workload plus lake extensions, run against every alternative in [landscape](landscape.md) ([spec 44](0044-timebench.md)) | Accepted |
| D23 | Every system runs in two tunings: default (as installed) and tuned (its docs' recommendations, precomputation included, with tuned queries where the system needs them, answers checked against the reference); the site switches between them per section | Accepted |
| D21 | Benchmarks compare against every opponent (InfluxDB 3, TimescaleDB, ClickHouse, QuestDB, naive Iceberg, Lance), publish where Timelake is worse as well as better, and always report cost per month and behavior as data grows next to latency ([spec 45](0045-iiot-benchmark.md)). | Accepted |

## Open questions and issues

- [#90](https://github.com/polythings/timelake/issues/90) Submit an official ClickBench entry
- [#94](https://github.com/polythings/timelake/issues/94) Bench: time moving data out of Tiger Cloud and Snowflake
- [#137](https://github.com/polythings/timelake/issues/137) Bench: the public benchmarks still to run
- [#138](https://github.com/polythings/timelake/issues/138) Bench: Iceberg written the way an expert team would
- [#139](https://github.com/polythings/timelake/issues/139) Bench: one published run per popular object store, and a compatibility matrix in CI
- [#581](https://github.com/polythings/timelake/issues/581) Benchmark: a query without an answer says what its server knows
- [#644](https://github.com/polythings/timelake/issues/644) Bench: add DuckLake, Delta Lake, Hudi, and Paimon
- [#645](https://github.com/polythings/timelake/issues/645) Bench: measure each system at what it says it is good at

## History

- 2026-10-11: Phase 0 baseline (SPEC.md §17.5)
- 2026-10-15: timebench built; public benchmarks reviewed
- 2026-10-19: every A/B experiment archived with an index
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 32; specs regrouped one per feature, with milestones on the roadmap.
- 2026-10-20: the weekly industrial IoT run also runs the lake systems on S3.
- 2026-10-20: default and tuned runs of every system decided (D23); work in #147–#153.
- 2026-10-20: default and tuned lake systems (#149): tuning statements and tuned queries in the harness.
- 2026-10-20: default and tuned database servers (#150–#153), measured on IIoT.
- 2026-12-23: the Kinesis quick start runs end to end on AWS (`bench/e2e`); its first long run lost rows (#256).
- 2026-12-23: a benchmark of many writers on one table (`timebench writers`).
- 2026-12-23: the weekly start waits for capacity: on 2026-12-21 AWS had none and the week had no run.
- 2026-12-23: write amplification, requests per GB, files per partition, and rows that arrive late (#64).
- 2026-12-23: a stream of small reads with latency percentiles and shares per cache tier (`timebench reads`, #81).
- 2026-12-23: every order of events around a commit (`timebench orders`).
- 2026-12-23: request and byte counts compared with a baseline in CI (`timebench gate`, #140).
- 2026-12-24: this version and the last release on the same tables (`timebench compat`, #25).
- 2026-12-24: tables that another program changes, and rollups that keep what a retention drops, beside the last release (`timebench compat`).
- 2026-12-24: tables dropped and created again, and columns that PyIceberg changes, beside the last release (`timebench compat`).
- 2026-12-24: the orders of events with the JavaScript writer (`timebench orders --writer js`, #300).
- 2026-12-24: a retention and a rollup's refresh in the orders of events, with the last-value index compared (`timebench orders`).
- 2026-12-24: results name the build of Timelake by its SHA-256: all builds between two releases have one version.
- 2026-12-24: the newest rows that meet a condition, which 0.7.0 gets wrong on object storage (#416): in `timebench compat` a silent device and rare alarms, in `timebench reads` a machine's last alarms.
- 2026-12-24: runs record how much of the storage the system deletes by itself later, and their five slowest commits (#436).
- 2026-12-24: CI and the runs on AWS reserve the benchmark's ports, which an outgoing connection could hold by chance.
- 2026-12-24: for the slowest commits, runs on Linux record what the machine waited for (#436).
- 2026-12-25: a system without results in a run is named on the website, with the error, and in the pull request with new runs. ClickHouse and QuestDB had been missing from the `iiot` runs with default settings since 2026-10-22.
- 2026-12-25: the benchmark's ports are below 32768, where no outgoing connection can have one. Reserving them came too
  late in CI: the runner is connected before a job's first step.
- 2026-12-25: ClickHouse and QuestDB start in the runs with default settings, which had only errors for them since October.
- 2026-12-25: a scheduled run that fails or breaks off is noticed: the workflow looks for the mark that it leaves at its
  end, and warns about run files without an end record.
- 2026-12-25: the Kinesis quick start lost nothing on AWS with main, in two runs (`bench/results/e2e/`).
- 2026-12-25: all cases of `timebench compat` run once a week, not only those that CI runs for each pull request.
- 2026-12-25: two faults that measured every reader but Timelake's own too long (#560): the results are marked, from
  `bench/results/faults.json`.
- 2026-12-26: one rule for what a query's time covers, with a test for every reader (#560). TimescaleDB and QuestDB answer
  in PostgreSQL's binary format, and InfluxDB over Arrow Flight. Runs have `clock` in their header, and the charts over
  time show where it changed.
- 2026-12-26: a third fault (#560): asked over HTTP, InfluxDB now and then gave no answer to four `iiot` queries that it
  answers in 1.4 to 4.3 s over Arrow Flight (scale `tiny`). Its timeouts in the published runs are marked.
- 2026-12-26: a query without an answer has the word of its server in the run, for InfluxDB first (#581).
- 2026-12-26: the stream of small reads measured on S3, with each cache on and off (`bench/results/PERFORMANCE.md`, #81).
- 2026-12-26: DuckLake, with each of its catalogs and with data inlining on and off; Delta Lake, written by delta-rs; Paimon and Hudi, written through their Java libraries (#644).
- 2026-12-26: all data of one customer: the workload `tenants` and `timebench export`; what a delete will be measured by (#612).
- 2027-01-02: Apache IoTDB, loaded and asked in its table model (#770). TSBS IoT can have late rows (`late=20:6`) and rows
  that arrive twice (`twice=2`), as the industrial workload has, and `timebench reads` can read a day and 30 days of one series.
- 2027-01-02: Apache Cassandra, in the layout of IoT platforms and in one for readings (#771). The client does what CQL
  can't, in the query's time.
- 2027-01-02: [results of both beside Timelake](../bench/results/experiments/2027-01-02/iot-databases/README.md), on one node. IoTDB
  and tuned Cassandra load late rows faster than Timelake, Cassandra with default settings slower (#66). A number that isn't finite is `null` in a run's file.
