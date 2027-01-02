# timebench

Benchmarks for time-series storage ([spec 44](../spec/0044-timebench.md)): Timelake against the table formats and databases a team would
otherwise use. Results, their history and the methodology of each benchmark are on
[timelake.dev/benchmarks](https://timelake.dev/benchmarks); how timebench runs them is on
[timelake.dev/benchmarks/timebench](https://timelake.dev/benchmarks/timebench).

timebench lives here for now and may move to its own repository: only its Timelake adapter
(`timebench/systems/timelake.py`) knows about Timelake.

| What | Run | Results |
|---|---|---|
| **`timebench`**: a workload streamed into each system, then its queries before and after each system's maintenance | `uv run timebench run …` | `results/runs/` (the history), `timebench report` |
| **Weekly regression run** on a fixed AWS instance | `.github/workflows/bench-weekly.yml` → `infra/weekly.sh` | `results/runs/` |
| **The Kinesis quick start on AWS**, end to end, every row checked | `e2e/kinesis.py` | `results/e2e/` |
| **A stream of small reads** on the tables of a run | `uv run timebench reads …` | `results/reads/` |
| **All rows of one customer** to files, out of a table with 100 | `uv run timebench export …` | `results/exports/` |
| **Many writers** on one table, every row checked | `uv run timebench writers …` | `results/writers/` |
| **History loaded into a live table** with rollups | `uv run timebench backfill …` | `results/backfill/` |
| **Phase 0 engine comparison**: DuckDB, DataFusion, Polars, Iceberg and Vortex over static files | `run.py` | [`results/BASELINE.md`](results/BASELINE.md), [`OBJECT_STORAGE.md`](results/OBJECT_STORAGE.md), [`VORTEX.md`](results/VORTEX.md) |
| **Beside the last release**, on the same tables: a check, not a benchmark | `uv run timebench compat` | printed; [below](#beside-the-last-release) |
| **Orders of events around a commit**: a check, not a benchmark | `uv run timebench orders` | printed; [below](#orders-of-events-around-a-commit) |
| **Any S3-compatible store**, small and without the proxy (free tiers) | `v0/small.py` | [`results/PERFORMANCE.md`](results/PERFORMANCE.md) |

## Setup
```bash
uv sync                                                    # at the repo root: Python, the engines, and timelake (built from crates/timelake-py)
cargo build --release -p timelake-cli                      # the Timelake reader (target/release/timelake)
(cd bench/tools/s3proxy && go build -o ../../.bin/s3proxy .)   # request-counting S3 proxy
GOBIN=$PWD/bench/.bin go install github.com/timescale/tsbs/cmd/tsbs_generate_data@v0.0.0-20260527045238-8323e59c7402
```
Run Python from anywhere in the repo with `uv run …`; it uses the root `.venv`. Tests: `uv run pytest bench/tests`
(offline, on a tiny generated workload).

## timebench
```bash
uv run timebench list                                         # workloads, scales, systems, readers
uv run timebench run tsbs-iot --scale small                   # every lake system on the local disk, a few minutes
uv run timebench run tsbs-iot --systems timelake,timescaledb  # with BENCH_TIMESCALEDB_DSN set
uv run timebench run iiot --param machines=50 --param days=9 --systems reference,timelake,clickhouse  # a quick IIoT run
uv run timebench report latest                                # one run as Markdown
uv run timebench history --workload tsbs-iot                  # one line per run
```
- **Workloads** (`timebench/workloads/`): data at a named scale, the order its rows arrive in, and the queries. The
  data is generated on first use into `data/workloads/<workload>-<scale>/`. Both stream in 5-minute windows
  (`--param window_minutes=…`; `--param max_windows=N` for a quick check):
  - `tsbs-iot` ([spec 44](../spec/0044-timebench.md)): `small` (50 trucks), `standard` (500 trucks, the published runs), `large` (5,000).
    `--param late=20:6` and `--param twice=2`: 20% of the rows arrive up to 6 hours late, as in `iiot` below, and 2%
    arrive again within an hour. With `twice`, a device also has one row at a time: TSBS has a few pairs that differ, and
    systems that replace rows by their key don't agree on which of the two stays.
  - `tsbs-devops`, TSBS's cpu-only use case and its 15 query types: `small` (100 hosts), `standard` (4,000 hosts,
    104M rows, the size published TSBS results use). Its file is in time order, so it streams without being held in
    memory.
  - `iiot` ([spec 45](../spec/0045-iiot-benchmark.md)): a plant's process historian from our own generator (`timebench/workloads/plant.py`), arriving
    through gateways that go offline and send some rows twice. `small` (1,000 tags, 30 days), `standard` (10,000),
    `large` (100,000), `xlarge` (1,000,000, 7 days), `tiny` (500, 2 days, for request counts);
    `--param machines=N --param days=D` for other sizes. It arrives in stages: history in bulk (an hour per commit)
    with checkpoints `1d` and `7d`, then the last day live (a 5-minute window per commit) and `ingested`. Its queries
    are relative to the data's present (`@AGO(15 minutes)`). `--param late=20:6` lets 20% of the rows arrive up to
    6 hours late, on top of the gateways' outages: spread evenly, or mostly by less than 1.5 hours with
    `late=20:6:exponential`.
- **Variants** (`--variant NAME`): a different kind of run of the same workload and target, kept apart in reports and
  on the site. The weekly `bulk` variant loads TSBS DevOps in 1-hour windows as fast as each system commits, with no
  queries (`--checkpoints ""`), and is judged by rows per second. The weekly `late` variant is IIoT with a fifth of
  its rows up to 6 hours late.
- **Tunings** (`--tuning`, a profile's `tunings`; D23 in spec 44): every system runs `tuned` (its docs'
  recommendations for the workload, precomputation included) and `default` (as installed). A system lists the tunings
  it has built (`tunings`); a run of another tuning leaves it out. A default system's tables live apart
  (`<system>-default`), and a default run's file ends in `-default`. A tuned run first runs the statements in
  `tunings/<workload>/<system>.sql` after creating the tables (Timelake's rollups), and reads a query's
  `-- name: <query> [<reader> tuned]` version where it has one: the SQL the system's docs write for its
  precomputation, checked against the reference like every answer. The reference runs in both tunings.
- **Systems** (`timebench/systems/`), each written and read the way its docs suggest:

  | System | Writes | Maintenance | Tuned (default leaves it out) | Readers |
  |---|---|---|---|---|
  | `timelake` | `Table.append` per commit, inline compaction | `Table.maintain()` | the workload's rollups, tuned queries | `timelake` (the CLI), `duckdb` |
  | `iceberg` | PyIceberg `append`, `day(time)` partitions | binpack rewrite (S3 Tables' default) | sort order on (series key, time), compaction sorts | `duckdb` |
  | `s3tables` | the same, through S3 Tables' REST endpoint (AWS only) | its managed compaction (waits up to 6 h) | sort order, compaction strategy `sort` | `duckdb` |
  | `delta` | `write_deltalake` append per commit with delta-rs (a merge where rows repeat) | none: nothing runs any by itself | day partitions, zstd, `optimize.z_order()` by (series key, time), a checkpoint of the log, and `vacuum()` | `duckdb` |
  | `ducklake` | `INSERT` per commit through DuckDB (`MERGE INTO` where rows repeat); inserts of up to 10 rows stay in the catalog | `CHECKPOINT` | `epoch_day(time)` partitions, sorted by (series key, time), zstd, inserts of up to 100,000 rows stay in the catalog, a `CHECKPOINT` every 100 commits, old snapshots and files deleted at maintenance | `duckdb` |
  | `paimon` | a commit per batch through the Java API, as its Flink sink does, with one JVM; a primary key where rows repeat | compaction of small files | `_day` partitions of one bucket, whose files the writer keeps clustered by (series key, time) while it ingests; deletion vectors where rows repeat; a full compaction, and old snapshots deleted | `duckdb` (the community extension `paimon`) |
  | `hudi` | copy-on-write tables, and an insert per commit with the Java client (an upsert where rows repeat), which fills up small files | none: nothing else is on | `_day` partitions; bulk inserts, and clustering by (series key, time) after every 100 commits; where rows repeat, merge-on-read tables, compacted after every 100 commits; old files deleted | `duckdb` (the community extension `hudi`) |
  | `lance` | `write_dataset(mode="append")` | none | `compact_files()`, `cleanup_old_versions()`, B-tree on the series key, zone map on time | `duckdb`, `datafusion` |
  | `parquet` | a Parquet file per commit under `day=…/` | none | one sorted file per day | `duckdb`, `datafusion` |
  | `timescaledb` | `COPY` per commit into hypertables (via a staging table and `ON CONFLICT DO NOTHING` where rows repeat) | `ANALYZE` | (series, time) index, columnstore at maintenance, continuous aggregates | `postgres` |
  | `clickhouse` | Arrow inserts into `MergeTree` ordered by time (`ReplacingMergeTree` by series and time where rows repeat) | none (background merges) | ordered by (series, time), monthly partitions, `OPTIMIZE … FINAL`, materialized views where rows don't repeat | `clickhouse` (with `FINAL`) |
  | `questdb` | QWP (`questdb.connect().dataframe`) into WAL tables, `DEDUP UPSERT KEYS` where rows repeat | none (waits for the WAL) | indexed series symbol, materialized views | `questdb` (PGWire) |
  | `influxdb3` | line protocol over HTTP, 4 concurrent requests | none (Core has no compaction) | query file limit raised, last value cache | `influxdb3` (SQL over Arrow Flight) |
  | `iotdb` | tablets over its native session, 10,000 rows each, the rows of a device beside each other | `FLUSH` | attributes of the devices in the tables of their readings, `last_by` for the newest rows | `iotdb` (its native session) |
  | `cassandra` | its Java driver: 1,000 asynchronous requests at a time, an `INSERT` for each value | `flush`, and waiting for its compactions | a row for each reading, by device and day, in unlogged batches; time-window compaction; `cassandra_latest.yaml` | `cassandra` (its Python driver, and DuckDB for what Cassandra can't do) |
  | `reference` | a local Parquet file per commit | none | the same | `duckdb`, rows that arrived twice removed |

  Paimon, Hudi, and Cassandra need a JVM to write. `infra/jvm.sh` puts a JDK, Maven, and the writer (`tools/jvmwriter`) into `.bin/jvm`; it
  works only on Linux and isn't needed for the tests. The time that the JVM takes to start is `jvm_start_s` of the
  ingest record and in no other number. A run has `paimon`, `hudi`, or `cassandra` only if it
  names it.

  DuckLake keeps its metadata in a SQL database, so it has a form per database: `ducklake` in a DuckDB file,
  `ducklake-sqlite`, and `ducklake-postgres`, whose server runs on the machine of the run (`infra/servers.sh`, port
  25433, `BENCH_DUCKLAKE_POSTGRES_DSN`). Each also comes with `-files` after its name, where no insert stays in the
  catalog. `BENCH_DUCKLAKE_CHECKPOINT_COMMITS` sets how often the tuned form runs a checkpoint while it ingests (0: only
  the maintenance does). A run has only `ducklake` unless it names the others. One process at a time can use a DuckDB file while
  another writes, so readers that probe during ingest fail there.

  IoTDB is loaded and asked in its table model ([why](../spec/decisions/0085-iotdb-table-model.md)). Its server runs without a container:
  `infra/servers.sh up iotdb` gets its archive and a JDK, on Linux only, and keeps its data in `data/servers/iotdb`
  (port 26667, `BENCH_IOTDB`). It takes half of the machine's memory unless `IOTDB_MEMORY` (such as `8G`) says how
  much. `up` without a name doesn't start it, and a run has `iotdb` only if it names it.

  Cassandra has two layouts ([why](../spec/decisions/0086-cassandra-layouts.md)), and a server for each: `cassandra` (port 29042,
  `BENCH_CASSANDRA`) and `cassandra-defaults` (29043, `BENCH_CASSANDRA_DEFAULTS`). They start like IoTDB's, with
  `CASSANDRA_HEAP` (such as `4G`) for the memory. The loader needs `infra/jvm.sh`. Cassandra has no joins and groups
  only within a partition, so its queries are plans: what to fetch from Cassandra, and the SQL that DuckDB runs over it
  in the client (`timebench/systems/cassandra.py`). The comment of each `[cassandra]` query says who does what. All of
  it is in the query's time.

  The other database servers run in Docker at pinned versions: `infra/servers.sh up` starts them (data in
  `data/servers/`, ports 25432, 28123, 29900/28812, 28181, 28182), and `eval "$(infra/servers.sh env)"` sets the
  variables the adapters read (`BENCH_TIMESCALEDB_DSN`, `BENCH_CLICKHOUSE_URL`, ...; all in `timebench/config.py`,
  read once per process). A system missing a setting fails its ingest and the run goes on. Each dataset gets its own
  schema or database that runs drop; QuestDB holds one dataset at a time. `influxdb3` tuned runs with
  `--query-file-limit` raised (server `influxdb3`), default as shipped (server `influxdb3-defaults`: a query reads at
  most 432 files). With
  `BENCH_SERVERS` set to `infra/servers.sh`, a run starts each system's server just before that system's turn and
  stops it after, so one server uses the machine at a time; the run file records each server's version.
- **Targets** (`--target`): `local` (tables under `data/lakes/`), or S3 through `tools/s3proxy` on `localhost:29100`:
  `s3` for a local RustFS, `aws-s3` / `aws-s3x` for real buckets (`infra/`). `BENCH_S3_FOLDER` names the bucket's
  folder for the tables (`lakes`), so that two runs can share a bucket. TimescaleDB ignores the target.
- **Reusing tables** (`--reuse`): query the tables an earlier run left on the target, at the given checkpoints, and run
  the concurrent dashboards if asked, without ingesting (servers start as in a full run). `TIMEBENCH_TIMELAKE_OPTIONS=key=value,...` adds storage
  options to Timelake's readers, to compare settings on the same tables (`timelake_cache=off`), and
  `TIMEBENCH_TIMELAKE_SETTINGS=key=value,...` session settings of them
  (`timelake.filter_pushdown=true`). `TIMEBENCH_TIMELAKE_TABLE_SETTINGS=max-snapshots=1,...` creates the tables with
  other settings, so it needs an ingest. The run file records all three (`reader_settings`, `reader_options`,
  `table_settings`). Such A/B runs go
  in `results/experiments/<date>/` with an index of what each arm changed, not in `results/runs`.
- **Adding a workload or system:** subclass `Workload` or `System` and register it in its package's `__init__.py`.
  Queries go in `queries/<suite>/queries.sql` with the dialect placeholders of `timebench/queries.py`.

### Method
- Each query runs in a fresh process: one first run, then `--runs` repeats (default 2). Row counts are compared across
  readers, and a mismatch is recorded in the run. What a time covers: [below](#what-is-timed).
- **Three faults favour Timelake** in every run from 2026-10-16 until the clock was changed on 2026-12-26
  ([#560](https://github.com/polythings/timelake/issues/560)): the first run of some readers includes loading a Python
  library, and every reader's runs but those of Timelake's command line include the check of the answer. And InfluxDB was
  asked over HTTP for Parquet files, where a query now and then gives no answer: four `iiot` queries ran into the time
  limit in the published runs, and answer in 1.4 to 4.3 s over Arrow Flight (scale `tiny`).
  [`results/faults.json`](results/faults.json) says which readers and queries, and by how much at most on the weekly
  runs' machine; the website marks their results from it. The published times stay as they were measured.
- **Timelake's ingest requests and uploaded bytes are too low** in runs before `clock: 2`, by up to 0.75% and 1.0% in
  `iiot tiny`; other workloads and other lakes weren't measured
  ([#585](https://github.com/polythings/timelake/pull/585)). Runs with Timelake 0.7.0 or older still miss some, since
  those versions have no way to wait for them. Numbers:
  [`results/experiments/2026-12-26`](results/experiments/2026-12-26/README.md).
- Right answers: when the run includes `reference` (first), every other answer is compared with its answer at the
  same checkpoint: the same row count and, per column, the same sum (timestamps in epoch seconds) within 1e-6. Each
  query record gets `correct`, and the `end` record lists the wrong ones.
- "First run" is not cold-cache on local disk: the OS page cache stays warm (dropping it needs root on macOS). A
  database server's buffer cache stays warm too.
- On S3 targets every request goes through the proxy, which counts requests (by kind, in AWS mode) and bytes for
  ingest, maintenance and each query run. With `--ttfb-ms` it adds a fixed delay per request (local stores).
- A failing system or query is recorded and the run goes on. `--timeout` (600 s; the reference gets
  `--reference-timeout`, 1800 s) caps each query process, first run and repeats together. It's the same for every system,
  and the run's first record has it (`timeout_s`). The record of a query that
  timed out has what its server says of it just then (`server`, so far only for InfluxDB). A query that timed out on a
  system's reader is recorded as `skipped` at that system's later checkpoints instead of running again
  (`--no-skip-after-timeout` runs it anyway). Profiles set the same as `timeout`, `reference_timeout` and
  `skip_after_timeout`.
- `--live-interval S`: while each system ingests, a probe round every S seconds runs the dashboard queries (the
  workload's `dashboard_suite`) in fresh processes with the system's own reader, plus a freshness probe (the newest
  timestamp of `live_table`). Recorded per system as a `live` record: query latency under writes, and how far behind
  the newest finished commit each probe was (`lag_s`).
- `--concurrency 1,4,16`: after the last checkpoint, that many client processes per system, each keeping a reader open
  and running the dashboard queries in turn for `--concurrency-seconds` (30): queries per second (those that finished
  within the seconds) and p50/p95/p99, as `concurrency` records. A query that fails counts as one error per client and is left out of that client's turns.
- Writes: a report's "Writes" section says what ingest cost per GB of rows appended (as Arrow buffers): requests by
  kind, GB uploaded, and dollars; for Timelake also the write amplification (rows written to data files, merges
  included, per row appended) and the files a partition holds, at its peak and at the end. Partitions are looked at
  every 10 commits, outside the measured time and requests.
- Cost: on AWS targets, every query, ingest and maintenance record carries `usd` (its requests at S3 list prices,
  `timebench/cost.py`), and ingest and maintenance of systems on S3 `storage_usd_month` (not database servers or S3
  Tables, whose storage isn't billed at S3's prices). Machines aren't priced yet.
- Storage: `bytes` is everything that is there after a phase, files the tables no longer use included. `expiring_bytes`
  is how much of it, at least, the system deletes by itself, with the run's settings and no further command. For Timelake,
  those are files that wait for `expired-file-retention` (an hour by default) and go with the next expiry after it, but
  not the ones that kept snapshots still use. For ClickHouse, they are parts that a merge replaced (8 minutes); runs
  before 2026-12-25 leave them out of `bytes`. It is 0 for a system whose old files stay until someone cleans up. The
  monthly cost leaves this part out, for every system: a run writes days of data in less than an hour, so all the files
  that wait are still there.
  `catalog_bytes` is how much of `bytes` is in the database of the system's catalog (DuckLake). It isn't on S3, so the
  monthly cost has it at the price of an EBS gp3 disk.
- CPU time: `machine_cpu_s` is what all processors of the machine worked during ingest and maintenance (on Linux), so
  that a catalog's server counts. With `--live-interval` it includes the readers that probe.
- Slowest commits: `slowest_commits` has the five that took longest, with their number, stage, and table, the CPU time
  they used (a slow commit with little of it waited), and what the commit did besides appending, for systems that say so
  (Timelake's maintenance report). On Linux, `waited` says for what: how long something on the machine waited for the
  disk, for memory, or for a processor (`/proc/pressure`), and how much written data wasn't on the disk yet before and
  after the commit. Where the kernel doesn't offer that file, it is the time in which processors had nothing to do
  because of a disk (`iowait` in `/proc/stat`); `source` names the file. These are the whole machine's numbers, and
  reading them is in no measured time.

### What is timed
One rule for every system: **the clock starts when a query is sent, and stops when its whole answer is in the client's
memory**, in the form in which the system's usual client takes it. Loading a library, checking the answer, and counting
its rows come before or after. A run's header says which clock it had (`clock`: 2 since 2026-12-26, absent before), and
its `end` record names the queries whose process loaded a module while the clock ran (`loaded_while_timed`): there
should be none. `tests/test_clock.py` checks both for every reader and every kind of answer.

| Reader | Where the query runs | In the time | Before the clock starts | The first run finds |
|---|---|---|---|---|
| Timelake: queries at the checkpoints | Timelake's command line, a new process per query | reading the tables' metadata and data; the answer as Arrow batches in the process's memory | nothing is read from the tables | empty caches |
| Timelake: probes, dashboards, `reads` | Python, in the process | the same, and handing the answer to Python as an Arrow table | nothing is read from the tables | empty caches (dashboards and `reads`: what their own earlier queries left) |
| DuckDB on Iceberg tables (`iceberg`, `s3tables`, `timelake`) | Python, in a new process per query | the answer as an Arrow table | the current metadata file of every table is looked up and read | no data, at most the metadata that was read before |
| DuckDB on Delta tables | the same | the same | the tables are attached, and a view of each leaves out the partition column | no data |
| DuckDB on Paimon tables | the same | the same | the extension is loaded, and each table gets a view. The tables' metadata is read while the clock runs | no data |
| DuckDB on Hudi tables | the same | the same | the extension is loaded, and each table gets a view, for which its metadata is read | no data |
| DuckDB on DuckLake tables | the same | the same | the catalog is attached: a file or a database on the same machine. The tables' metadata is read while the clock runs | no data |
| DuckDB or DataFusion on Lance tables | the same | the same | every table is opened: its newest manifest is read | Lance's caches with those manifests |
| DuckDB or DataFusion on Parquet files (`parquet`, `reference`) | the same | the same | the files are listed, and their columns are read from one file of each table (DuckDB) or from all of them (DataFusion) | no data; DataFusion keeps the listing, DuckDB lists the files again in every run |
| TimescaleDB, QuestDB | the server, asked by a new Python process | the whole answer in the client's memory, in PostgreSQL's binary format; turning it into Python values isn't in it | the connection is open | the server's memory, warm from ingest and earlier queries |
| ClickHouse, InfluxDB 3 | the same | the whole answer as an Arrow table | the connection is open | the same |
| Cassandra | the server and the client: every request of a plan, and DuckDB over what came | the same | the answer as an Arrow table | the session is open; a statement is prepared when it is first needed | the same |
| IoTDB | the same | the whole answer in the client's memory, in the blocks of columns that the server sends; turning them into Arrow isn't in it | the session is open | the same |

What isn't equal, and whom it favours:
- **Opening the tables** (favours the others): their metadata is read before the clock starts, Timelake's while it runs.
  On S3, that took them 4 to 9 requests for the tables of `iiot`, and 114 to 306 ms in the median, the start of
  DuckDB included (2026-12-25, scale `tiny`, after maintenance). Before maintenance, DataFusion reads something of every
  Parquet file there: 316 requests, 348 ms. A query's requests and bytes don't include them either. The record has them
  as `setup_requests`, and the time as `setup_s`.
- **Timelake's command line** (favours Timelake): it doesn't hand its answer to another program, and the others' ends up
  in Python. Through Python, the same first runs take 2.7 ms more in the median (on 2026-12-25 a mean of 19.8 instead
  of 16.6 ms for `iiot`, scale `tiny`, and 13.5 instead of 10.6 ms for `tsbs-devops`, scale `small`), and repeats take
  the same time. That was on the local disk; on S3 it isn't measured.
- **PostgreSQL's binary format, and IoTDB's blocks** (favour TimescaleDB, QuestDB, and IoTDB): the answer isn't turned
  into values that a program can use. Python takes about 0.5 ms for 1,000 values.
- **Servers** (favours them): they run all the time, with an open connection and warm memory. Everything else starts with
  nothing in memory.

What the other times cover:

| Measurement | In the time | Not in it |
|---|---|---|
| Probes while ingesting (`--live-interval`) | a query's first run, as above | starting the process, opening the reader |
| Dashboards (`--concurrency`) | each query, as above; queries per second count what finished within the seconds | opening the readers, checking the answers |
| Commits, and rows per second of ingest | `System.append`: from a batch in Arrow until the system says that it is kept, with what the client does to the rows in between (line protocol, `COPY`) | reading the workload's files, waiting for the next arrival's time, counting files |
| Maintenance | `System.maintain()` | the counting of files and bytes after it |
| `timebench reads` | in a kept process each read by itself; in new processes the first read with the opening of the reader | starting the process, checking the answers |
| `timebench writers` | the latency of an append until it returned, its retries included; commits per second count over the time from the common start until the last writer is done | the latency leaves out making a batch's rows; commits per second don't |
| `e2e/kinesis.py` | the lag: from the second in which a reading was due to its append (`_ingest_ts`, the function's clock); AWS's own numbers for the calls | the commit itself, which AWS's numbers for the calls include |
| `v0/small.py` | `Table.append`, and `Lake.sql` until the answer is an Arrow table; the first run in a new `Lake` reads the metadata | opening the `Lake` (no request) |
| `workers/bench.ts` | a whole request to the Worker: starting the isolate where a line says "fresh", making the rows, and the append. All of it is Timelake's, and looks slower for it | making the table, and the check with the engine |
| `lastStats.ms` of the TypeScript client (the website's lab) | a call until its answer is in JavaScript, with the check for a newer version | drawing |
| `scripts/to_vortex.py` | DuckDB's `COPY` with reading its source, for both formats | |
| `run.py`, `rust-reader/` | a query until its answer is in Arrow; **DuckDB's first runs with loading PyArrow**, see [below](#phase-0-engine-comparison-runpy) | |

### Request and byte counts (`gate`)
How many requests and bytes an append, a merge, or a query takes doesn't depend on the machine, so a small run catches
an extra metadata read or a lost pruning step. CI compares every change with `baselines/`:
```bash
export TIMEBENCH_TIMELAKE_SETTINGS=timelake.version_check_interval=1h
uv run timebench run iiot --scale tiny --target s3 --systems timelake --readers timelake --runs 1
uv run timebench gate latest             # fails if a count differs; --update makes the run the baseline
```
The setting makes that true for a query's second run, too: if the first one took longer than `version-check-interval`
(1 s by default), the second one would look for a newer version of each table.
A commit of Timelake returns before its version hint and head are written. Before the harness stops counting, to look at
the table's files after every tenth commit, or at the end of a stage, it waits for those requests, so that they count
wherever they fall.
Queries must take exactly the baseline's requests; other counts may be 2% off, or 3 requests or 4 KB where that is more.
Fewer than that fails too: commit the new baseline with the change that explains it. The run file and the counts are in
the CI job's log and artifact, so a baseline can be updated without running it here.

### Results
`results/runs/<started>-<workload>-<scale>-<target>.jsonl`, one per run: a `run` record (commit, uncommitted changes,
machine, versions, builds, settings), `ingest` and `maintain` records per system, a `query` record per query and reader,
and an `end` record. `builds` tells apart two builds of Timelake with one version: the first 12 digits of the SHA-256 of
the Python package's library and of the command line, and their commit, if the build left it in a file `COMMIT` beside
them, as `infra/remote.sh` does. Commit the runs worth keeping: they are the history the website charts (it reads a copy in
`dashboard/data/runs`, refreshed by `bun dashboard/scripts/sync-results.ts`). The runs before 2026-10-15 were
converted from the v0 scripts' result files.

## The Kinesis quick start, end to end
```bash
uv run python bench/e2e/kinesis.py estimate                # what a run costs at most
AWS_PROFILE=timelake AWS_REGION=us-east-2 uv run python bench/e2e/kinesis.py run --minutes 10
```
Deploys [`examples/aws-lambda`](../examples/aws-lambda), the handler the [quick
start](https://timelake.dev/docs/quick-start/aws/kinesis) shows, in one CloudFormation stack (`timelake-e2e`: a bucket, a
stream, the function, its image, log, and role), and sends it readings from synthetic devices. Some records are sent
twice, some can't be read, and every eighth call of each copy of the function fails after its commit (`e2e/chaos.py`),
so Lambda sends its batch again. The run passes if the table holds every reading exactly once with its value, every
unreadable record was kept, and batches did come again. It reports how long readings took to be appended, commits,
attempts, retries, cold starts, S3 requests, and cost at list prices, and deletes the stack (`--keep` leaves it; `down`
deletes it later). `--wheel` tests a Timelake built from a checkout instead of the release on PyPI. With `--keep-lake`
each copy of the function keeps the lake open between its calls, instead of opening it in every one.

The run needs Docker, to build the image. To build it on another machine:
```bash
uv run python bench/e2e/kinesis.py deploy                                    # the stack; prints its repository
uv run python bench/e2e/kinesis.py context --to image --wheel dist/….whl     # copy this folder to the other machine
docker build --platform linux/arm64 --provenance=false -t REPOSITORY:COMMIT image && docker push REPOSITORY:COMMIT
uv run python bench/e2e/kinesis.py run --minutes 10 --image REPOSITORY:COMMIT
```

Results of 10 minutes of readings from 2,000 devices, 4 shards, and up to 4 copies of the function:

| | Timelake 0.7.0, lake kept open | main at 49af0a57, lake opened in each call | main at 49af0a57, lake kept open |
| --- | --- | --- | --- |
| Readings in the table | 821,160 of 1,200,000 ([#256](https://github.com/polythings/timelake/issues/256)) | all 1,200,000, each once | all 1,200,000, each once |
| Unreadable records kept | 299 of 299 | 299 of 299 | 299 of 299 |
| Batches that came again and were skipped | 45 | 134 | 104 |
| Commit, p50 and p95 | 67 and 305 ms | 394 and 1,175 ms | 154 and 1,003 ms |
| Commits that needed more than one attempt | 33 of 458, at most 3 attempts | 532 of 957, at most 5 attempts | 370 of 743, at most 6 attempts |
| S3 requests | 11,735 | 78,882 | 29,123 |
| Cost at list prices | $0.05 | $0.15 | $0.09 |
| Lag from sending to the commit, p50 | 4 s | 673 s, see below | 212 s, see below |

The lags of the two newer runs say nothing about Timelake: the laptop that sent the readings was overloaded and fell 902
and 448 seconds behind the clock (`behind_s`), so the function waited for records. Their other numbers compare with the
first run's only roughly for the same reason, since the records came in bursts. What the runs do show is that no reading
is lost, and that half of the commits lose a race with only four writers
([#443](https://github.com/polythings/timelake/issues/443) and
[#428](https://github.com/polythings/timelake/issues/428) are about that).

## A stream of small reads
```bash
uv run timebench run iiot --scale tiny --target s3 --systems timelake,iceberg --checkpoints maintained   # the tables
uv run timebench reads iiot --scale tiny --target s3 --ttfb-ms 20 --mibps 50
```
Dashboards and APIs send many small reads, not a few big queries. `timebench reads` draws 1,000 (`--reads`) from a seed
and sends them, one after the other, to each system that an earlier run left tables of. By default 84% ask for one
series' latest value, 1% for a machine's last 10 alarms, 5% for every series' latest value, 9% for one series' last
hour, and 1% for a long range (`--mix`; the queries are in `queries/<suite>_reads`). Some series are asked for far more
often than others: the r-th most popular one in proportion to 1 / r^1.1 (`--zipf`).

The reference's reads took 9 to 13 GB of memory with 190 million rows. Leave it out of `--systems` when a database's server runs on the
same machine and has half of its memory; the systems' answers are then checked against each other.

Two kinds are only read if `--mix` has them: `day`, one series' raw values of the last day, and `days`, those of 30 days
(3 in TSBS IoT), such as `--mix latest=40,latest-all=10,hour=30,day=10,days=10`.

To compare with results from before the alarms were added, use `--mix latest=85,latest-all=5,hour=9,range=1`. The
reads of the other three kinds are the same with both mixes.

One process keeps its reader open for the whole stream (`kept`), as a backend does. The first 100 reads (`--fresh`) also
run in a new process each (`fresh`), as in a function that starts for every request: their times include opening the
reader, but not asking the catalog for an Iceberg table's current metadata file. A service would answer that; here it is
PyIceberg, whose imports take longer than the read. Timelake finds its current version in the store, and that counts, in
times and requests. So the comparison favours Iceberg by one lookup per reader opened.

Each kind of read gets p50, p90, and p99, and on S3 the requests and bytes per read and the share of reads that needed no
request. For Timelake, the last column says how many of the blocks its cache was asked for came from memory, from disk,
and from the store.

Every system's tables must be in the same state: after its maintenance, or with `--state ingested` as ingest left them
(for tables from a run with `--checkpoints ""`). That second state says more about writing than about reading: Timelake
compacts while it appends, and a PyIceberg table keeps a file per commit and day. The results name the run that made
the tables, their state, and each table's live files and rows.

The answers of the systems are compared read by read: on IIoT, Iceberg's differ where a gateway sent rows twice, since
PyIceberg's appends keep both. Results go in `results/reads/`.

## History loaded into a live table
```bash
uv run timebench backfill --cases machine,one-sensor --machines 2 --days 30   # small, on the local disk
uv run timebench backfill --root s3://bucket/prefix                           # every case on a year of 2,000 series
uv run timebench backfill --way deferred --cases machine                      # the load is compacted at its end
```
`timebench backfill` ([spec 15](../spec/0015-backfill.md)) measures what it costs to load the history of new equipment
and to bring the rollups up to date. The table has 40 machines of 50 sensors, a reading every 10 minutes for a year (105
million rows), and an hourly and a daily rollup. The data is made up. Each case runs in a process of its own and loads
new series, or a machine of its own that the table has, while another process appends a reading of every series each
second.

| Case | What it loads |
|---|---|
| `machine` | a machine of 50 sensors, a year |
| `machine-by-month` | the same, a month per append |
| `one-sensor` | one series, a year |
| `between-readings` | a year of a machine that the table has, each reading between two of its own |
| `same-readings` | a year of a machine that the table has, at the times that it has |
| `all-for-a-month` | every series, a month before the table's first day |
| `many-batches` | 1,000 appends (`--batches`) in a random order, each a week of 5 sensors |
| `level-from-rows` | nothing: it creates a rollup of 30 minutes, from the table's rows |
| `level-from-rollup` | nothing: it creates a rollup of 6 hours, from the hourly one |

`--way` says who compacts: each append (`inline`), only the maintenance at the end (`deferred`), or that with all rows
in one append (`once`). With `staged`, the slices are the parts of one load (`Table.load`), which is published at the
end; `--on-conflict` says which row counts there. `--set NAME=VALUE` changes a setting of the table, `--rollup-refresh`
the interval at which appends refresh the rollups, and `--live-no-maintain` takes the maintenance from the live appends.

A result has a line per case with the time, rows, requests, bytes, their price, and the peak memory of each phase (load,
refresh, maintain), the times of three queries before, between, and after them, and whether table and rollups agree on
the number of readings. A line of kind `values` counts the buckets that differ from those computed anew from the rows,
over all series and rollups. A line of kind `causes` divides the rows that were rewritten and rolled up into those that
were loaded, those of other series beside them, and those that were done more than once. A line of kind `live` has the
live appends during each case, with the slowest one's own times.

## All data of one customer
```bash
uv run timebench run tenants --param layout=customer --systems timelake --checkpoints maintained   # the tables
uv run timebench export --param layout=customer --systems timelake
```
A company with customers has to hand over all data of one of them some day, and to delete it
([#612](https://github.com/polythings/timelake/issues/612)). The workload `tenants` has 100 customers: the largest has a
fifth of the devices, and the r-th largest of the others a number in proportion to 1 / r. A device sends a reading of four
values every 10 minutes for a year. `small` has 2,000 devices and 105 million rows, `standard` ten times as many.
A device's id doesn't tell whose it is.

The layout matters most, so it's a parameter:

| `layout` | Tables | Series key | Partitions |
|---|---|---|---|
| `customer` | one | customer, device | a day |
| `device` | one, the customer an ordinary column | device | a day |
| `tables` | one per customer | device | a month: a day of a small customer is a few hundred rows |

**Export:** `timebench export` writes all rows of the smallest, the 50th, and the largest customer to one Parquet file
(zstd) and one CSV file on the target, each in a new process, three times (`--runs`). Timelake writes them with its own
engine (`COPY (SELECT …) TO …`), and DuckDB from the same Iceberg tables. DuckDB also exports out of plain Iceberg tables,
Parquet files, and Lance. The database servers send the rows to a process on the same machine, which writes them on as they
come: ClickHouse and QuestDB make the file themselves, TimescaleDB sends CSV, and InfluxDB Arrow batches. Peak memory is
that of the process, so for a server it leaves the server's own out, and only lakes have requests to count. The time goes from the command until the file is
there. The reader has been opened before. Beside the exports, the next reading of every device is appended every 5
seconds (`--pace`), and one open reader asks for a device's latest value and a customer's last week. Both are also timed for a
minute before the first export, so the results say how much slower they get.

Every file is read afterwards. It must have all rows of the customer's history and none of another customer, with the
sums that the generator noted. "Needed" is the customer's share, by rows, of the bytes of the table's data files.

`uv run python -m timebench.ranges customer` counts the requests and bytes of such a read with several settings of the block cache, against a
store in memory: no bucket, and no times. `INFLUXDB_OPTIONS` adds options to InfluxDB's server for one run
(`INFLUXDB_OPTIONS="--wal-files-per-snapshot 100" infra/servers.sh up influxdb3`).

**What a layout costs besides:** `--appends N` first appends the next N readings of all devices one after another and counts
their requests, with the maintenance that comes with a commit. With a table per customer, that is 100 commits for each
reading. `--drop` drops the three customers' tables at the end and counts what that takes. It looks at what is left: a
marker and the version hint of each table, so its name stays in the bucket, and none of its data.

**Delete** of one customer out of a table with others isn't built yet ([spec 17](../spec/0017-deletes.md), [spec 18](../spec/0018-gdpr-erasure.md)). On the same
tables, with the same three customers and the same appends and queries beside it, it will measure:

- The time until no query shows a row of the customer: of the table, its rollups, and its latest values, in a reader that
  was open before and in a new one.
- The time until the rows are gone from storage. After it, every object under the table's prefix is read, older versions
  of the table included, and searched for the customer's name and the ids of its devices: Parquet columns and their
  statistics, manifests, the last-value index, and rollups. None may be left. The same goes for a reader's cache on disk.
- The bytes and rows written anew against the bytes that the customer had, the requests, and their price.
- How much slower appends and queries are meanwhile, and whether an append fails.
- What the others have: the rows and sums of the 99 other customers and of their rollups are those that the generator noted.
- A reading of the customer that arrives after the delete: whether it shows, and what the system says about it.

## Many writers on one table
```bash
uv run timebench writers                                        # 1, 4, 8, and 16 writers on the local disk
uv run timebench writers --target s3 --ttfb-ms 20               # through the counting proxy (below)
uv run timebench writers --target aws-s3 --writers 4 --pace 5   # real S3, the proxy in AWS mode (infra/)
```
N processes append to one Timelake table at once, as one function per shard of a stream does, each its own series:
closed loop (`--pace 0`: the next batch as soon as the last committed) or paced (a batch every `--pace` seconds, varied
by 30%). A fifth of the batches (`--redeliver`) are sent again under the same batch id. An append that gives up
(`ConflictError`) is sent again, as an event source would. Each case is one line: commits per second, p50, p95, and
maximum latency of a batch (its retries included), commit attempts, appends that gave up, redelivered batches that
weren't recognized, rows compaction read for each row appended, and on S3 the requests by kind and bytes uploaded.

One more case has two writers, of which one waits after its first batch until the other has committed 150 times
(`--idle`; 0 leaves the case out). By then, maintenance has deleted the metadata files of the version the first one
holds. Timelake 0.7 and older lose what it appends from there on
([#256](https://github.com/polythings/timelake/issues/256)).

After each case, a new lake reads every row, which is compared with what was sent. A case is `ok` only if each row is
there exactly once with its value (`missing_by_writer` says whose aren't), no two appends report the same table version,
and a lake opened before the case sees the same rows. The command fails otherwise.

**Results on S3** (from an m8gd.8xlarge in the bucket's region; 5,000 rows per append, one short run of each case: 20 to
25 s, the last one 38 to 55 s). The first number is commits per second, the second the p95 of an append. The first two
columns are from 2026-12-24, when nothing else ran on the machine. The third is from 2026-12-25, when other jobs did, so
it says which rows are there and what failed, and its times only roughly:

| Case | 0.7.0 | With #276 | main at 50c7f39 |
|---|---|---|---|
| 1 writer, closed loop | 8.5, 157 ms; **a reader opened before stays on the empty table** | 7.9, 182 ms | 7.8, 230 ms |
| 4 writers, closed loop | 16.5, 619 ms; **540,000 of 1,675,000 rows missing** | 8.5, 1.7 s; **13 appends failed** (#317) | 8.1, 1.4 s |
| 8 writers, closed loop | 21.3, 1.2 s; **1,195,000 of 2,350,000 rows missing** | 8.4, 4.4 s; **7 appends failed** (#317) | 7.0, 6.2 s |
| 16 writers, closed loop | 28.4, 1.9 s; **1,875,000 of 3,075,000 rows missing** | 7.8, 14.4 s | 6.9, 11.2 s |
| 1, 4, 8, and 16 writers, one append each every 5 s | up to 2.6, 1.1 s | up to 2.6, 1.3 s | up to 2.6, 1.1 s |
| 2 writers, one waits while the other commits 150 times | 7.5, 273 ms; **25,000 of 1,960,000 rows missing**, 49 appends failed | 7.3, 1.1 s; **7 appends failed** (#317) | 7.7, 814 ms |

Where nothing else is said, all rows are there once and no append failed.

0.7.0 is fast here because it loses commits: writers on versions of their own don't wait for each other. Since
[#276](https://github.com/polythings/timelake/pull/276), every commit is checked, no row is missing or twice, and one table
takes about 8 commits per second, however many writers there are. The rest wait, and some give up with a conflict (31
to 36 times with 16 writers) and send again: use few writers with larger batches. An append that failed ("commit outcome
unknown", [#317](https://github.com/polythings/timelake/issues/317)) was sent again until it went through. Since
[#330](https://github.com/polythings/timelake/pull/330) none fails. The files are in `results/writers/`; there, `label`
says which Timelake ran. `commit` and `versions` don't: the builds were unpacked beside the installed package. Runs since
2026-12-24 say it in `build`.

**Rows per second by size of the batch** (2026-12-26, main at b42378466, a c8gd.2xlarge with 8 cores that ran nothing else;
closed loop, 20 s per case, no batch sent twice, one run of each). Every row was there once in all 18 cases, and no append
gave up.

| Rows per append | Writers | Local disk: rows/s | p50, p95 of an append | S3: rows/s | p50, p95 of an append | S3: slowest append | S3: requests per append |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 5,000 | 1 | 320,000 | 3 ms, 104 ms | 47,000 | 76 ms, 205 ms | 1.2 s | 13 |
| 5,000 | 4 | 492,000 | 4 ms, 277 ms | 46,000 | 78 ms, 1.8 s | 12.2 s | 31 |
| 5,000 | 16 | 327,000 | 20 ms, 1.1 s | 42,000 | 80 ms, 16.5 s | 23.5 s | 97 |
| 50,000 | 1 | 1,950,000 | 6 ms, 175 ms | 403,000 | 78 ms, 343 ms | 1.2 s | 13 |
| 50,000 | 4 | 1,881,000 | 8 ms, 705 ms | 391,000 | 83 ms, 2.3 s | 11.4 s | 33 |
| 50,000 | 16 | 1,782,000 | 131 ms, 2.2 s | 399,000 | 88 ms, 10.6 s | 18.5 s | 105 |
| 500,000 | 1 | 5,364,000 | 42 ms, 241 ms | 2,611,000 | 114 ms, 388 ms | 1.1 s | 14 |
| 500,000 | 4 | 6,659,000 | 92 ms, 1.0 s | 2,846,000 | 118 ms, 2.9 s | 5.1 s | 36 |
| 500,000 | 16 | 3,515,000 | 210 ms, 11.8 s | 3,028,000 | 682 ms, 7.6 s | 13.8 s | 102 |

- On S3, a table takes 5 to 9 commits per second whatever is in them, so rows per second grow almost with the batch.
- More writers add little on S3: up to 16% with batches of 500,000 rows, and nothing below. They cost requests, 13 per append with one
  writer and about 100 with 16, and they make single appends slow. Half of all appends take 80 ms, because the writer that
  has just committed knows the newest version and wins again. The others try up to 38 times.
- These rows are the easiest there are: a time, a series, and a value that is the same for the whole batch, so the files
  are small. Real rows are wider and compress less, and a table takes fewer of them per second.

The request counts can be slightly too low ([#585](https://github.com/polythings/timelake/pull/585)). The files name a commit
that isn't in the repository, a copy of b42378466 on the machine.

`TIMEBENCH_PROXY`, `TIMEBENCH_PROXY_ADMIN`, and `TIMEBENCH_S3_SETUP` (the store itself) give other addresses than
`localhost:29100`, `localhost:29101`, and `localhost:29000`, so that runs can share a machine.

## Orders of events around a commit
```bash
uv run timebench orders                               # all of them: before a release (scripts/release.py runs it)
uv run timebench orders --quick                       # the set in bench/tests, with tables that expire metadata sooner
uv run timebench orders behind fresh/lose             # some groups; --list says what they are
uv run timebench orders --issue N                     # the orders that show an open bug: they fail until it is fixed
uv run timebench orders --engine DIR --others OLD     # another build of the Python package, beside an older release
uv run timebench orders --writer js                   # the JavaScript writer instead of the Python package; needs Bun
```
Nothing here is timed: the command checks that no row whose append reported success is missing or there twice, whatever
happens around the append. The table is on an S3 server in memory (`timebench/s3_memory.py`), which holds a writer back at
one of its requests while something else happens: other processes commit, enough of them for the metadata file of the
writer's version to be deleted, the writer ends, an answer is lost, or the table is dropped and created again. One order
after the other does that at the writer's first request, its second, and so on. In the end others commit, and a new
process reads the table. A few groups are about what a dropped table's writer has left beside the new one.

If the table was dropped and its files kept (`keep…` and `over…`), PyIceberg reads the last version of it right after the
drop, and all that this version refers to must be there until the end: manifests, data files, the last-value index, and
older metadata files. The writer appends (`fresh/keep` and others), expires old versions (`expiring/keep`), compacts
(`compactor`), or creates the table (`creator`). In `keeper`, it is the drop that is held.

Two groups are about maintenance: `retention` holds a process that drops old partitions while others append a reading of
a new series as old, and `restart` refreshes a rollup after a rollback of its table, beside a refresh that began before
the rollback. These also compare the last-value index with the rows. Every process is a real one with the Python package
(`timebench/orders_process.py`).

In `staged` and `purger`, another engine (PyIceberg) writes a table's first files and then creates the table, through a
REST catalog on the same server (`timebench/orders_catalog.py`). The engine is held, or the process that drops the table
with its files. If the table is there in the end, so must be every file that it refers to. If it isn't, the engine must
have been told. An engine deletes its files unless it is told that the outcome is unknown, so when it gets any other
error, no version of any table may refer to them. More than one answer is right here, so the output lists what the engine
and the drop were told. If one of them failed, it tries again, and that must work. They need the catalog's program:
`cargo build -p timelake-catalog`. Without it, the command leaves the two out and says so.

With `--writer js`, the writer and a process that opens the table late are JavaScript, with `TableWriter` and `Lake` of
the TypeScript client (`timebench/orders_process.mjs`). The others stay Python. It leaves out what that writer can't do:
drop a table, hold a version before it has read the table's files, send a DELETE again, or refresh a rollup.

An order fails when it isn't in the situation it is about, for example when the metadata file that others should have
deleted is still there: it would say nothing about that situation.

The output lists each order with its outcome. A batch sent again after its snapshot has expired is written twice, a known
limit ([#48](https://github.com/polythings/timelake/issues/48)): it is named, and doesn't count as wrong. The same goes for
the open bugs in `BUGS` (`timebench/orders.py`), each with its issue. A change that fixes one takes its entry out: the
test of the quick set fails when an entry no longer shows.

## A landing place for new rows
```bash
L="uv run python -m timebench.landing"
$L sim --stream few-late --rate 1000 --hours 24 --probe 878 --copy-to BUCKET --out sims.jsonl    # on RustFS; copies to S3
$L live --stream few-late --rate 1000 --probe 878 --s3-bucket BUCKET --out live.jsonl            # on S3, on a quiet machine
$L delete --s3-bucket BUCKET                                                                 # the copies
$L kills --out kills.jsonl                                                                   # offline
$L report sims.jsonl live.jsonl                                                              # Markdown
```
An experiment for [#611](https://github.com/polythings/timelake/issues/611) and
[#88](https://github.com/polythings/timelake/issues/88). It compares ways to store a stream whose rows come late:

- `direct`: appends to the long-term table every 1 to 900 seconds,
- `landing`: appends to a second table, whose rows move to the long-term table after 1 minute to 1 day,
- `objects`: one Parquet object per batch and no commit, with the same move,
- `rolling`: the same, and each object also holds the batches of its minute so far, and the newest row of each device.

Nothing of it is in the engine: the script uses the Python package, ordinary tables, and a job that moves rows. The results
are in [landing.md](results/experiments/2026-12-26/landing.md). `timebench/landing_postgres.py` lands the rows in a PostgreSQL
database instead. It needs a server in a Docker container, and a table that `sim --copy-to` left.

`sim` replays made-up readings of 10,000 devices from 18:00 to 18:00, after 18 hours that are loaded at once. Rows have
a median delay of 30 seconds, 90% within 5 minutes. In `few-late`, another 2% of them come up to 6 hours late, and in
`many-late`, 20%. These numbers are chosen, not measured on any real stream. The replay counts requests, rows written,
files, and CPU time. They don't depend on how fast the rows are sent, except where the engine looks at the clock: files
that a merge has replaced would stay for an hour, so here they are deleted at once. Where each append rewrites the day before
([#66](https://github.com/polythings/timelake/issues/66)), it replays the first 2 minutes of the hour and counts them 30
times. At the end, every option must have the same rows.

`live` continues the copied tables on S3 at their real speed, and queries them at the same time: with empty caches, from
the disk cache, through a cache that several machines share (`tools/s3proxy` with `-cache-mib`), and from a process that
stays open. It reads the long-term table alone, and both places together.

`kills` stops the writer and the move at each of their requests and at random, and starts them again, while another
process reads. Every row must be there exactly once, in the end and in each read.

## Beside the last release
```bash
uv run timebench compat                               # all: before a release (scripts/release.py) and once a week
uv run timebench compat --quick                       # those that CI runs for each pull request
uv run timebench compat --tables nan --heads arrow    # some; --list says what they are
uv run timebench compat --release 0.6.0               # beside another version than the last release
uv run timebench compat --engine DIR                  # another build of the Python package
uv run timebench compat --partitions 32               # as on a machine with up to 8 cores, such as CI's
```
An upgrade doesn't reach every process at once, so this version and the last release use the same tables for a while.
The command lets each of the two read, append to, and maintain what the other has written, for many kinds of tables,
each form of the table head, and several orders of who does what, such as "append, query, append again" in one process,
after which a head carries what the query has cached. With the head `json`, queries use 4 partitions. With the others,
the engine chooses by the number of cores, 32 or more. The answers must be those worked out from the rows: all rows,
counts, filters, statistics per day, the newest rows (of all, or of a device that has stopped sending), and the latest
row of each series. A rollup must give the answers of the same query of the table itself, by this version. The
TypeScript clients of both versions read the tables too.
After each write, PyIceberg reads the files, so a row that a version loses or changes shows at that step, and the next
steps go on from what is in the files. If the check itself breaks off at one kind of table, the others still run. It
then fails, and lists the kinds that it didn't finish.

Three groups of orders are about more than taking turns:

- **Tables that another program changes** (`changed…`): it renames a column, swaps the names of two, drops a column and
  adds one with its name, does that with a field inside a list and a map, appends, deletes, or overwrites rows with
  PyIceberg, sets another series key and sets it back, or leaves the number of rows out of a snapshot. Every answer must
  be right for the table as it is then, whichever version wrote it and whether a process had it open before. In one of
  the orders, the last release refreshes a rollup after the change, and this version drops it and creates it again.
  PyIceberg also gives a number a wider type (in a column, a struct, a list, or a map), adds a column or a field of a
  struct, and drops a column. Then both versions append rows with the columns from before and from after, and upgrade
  the table without compaction.
  Rows can go from under a rollup in many ways: a device's readings of a day or all of them, a whole day, the only
  readings in a file, or the whole table are deleted, readings get another device, or a rollback takes the newest append
  back. The rollup must then lose what it has of them at the next refresh, also if the snapshots in between have expired,
  and no query of the table may count it before that. In `changed-again`, the deleted readings are sent again.
- **Rollups that keep what the table drops** (`kept…`): partitions pass a retention, the retention is made longer,
  shorter, or removed, readings for dropped days arrive late, and both versions do maintenance in turn. The rollup must
  keep the buckets of dropped days, and the table must not count them. In `kept-changed…`, another program also deletes
  readings, before or after a drop. The rollup must lose what was deleted of the days that the table still
  has, and keep the buckets of dropped days. Or it writes the rollup's own rows into new files, as its compaction
  would. No bucket may change by that, although its snapshot doesn't say what the rollup was computed from. If 0.7.0
  may have dropped partitions, of which there is no record, this version may also refuse to use the rollup, with the
  reason, as long as it deletes nothing.
- **Tables that are dropped and created again** (`dropped…`) while the last release has the old one open and goes on
  writing. If this version drops the table, everything in the next one must stay right. If 0.7.0 drops it, a late
  writer with 0.7.0 can hide the next table or delete its metadata, and this version can't repair that. The orders check
  what is right all the same: a process that has the new table open, until the metadata is gone, and every process once
  the old table's metadata files are deleted by hand.

The last release is the newest one with a lake in `fixtures/upgrade` that is on PyPI, so nobody has to name it:
`scripts/release.py` adds the lake. Its Python package and TypeScript client are downloaded once, into
`bench/data/releases`; the clients need Bun. A computer whose uv leaves out new packages (`exclude-newer`) can't install
a release in its first days: `--release` takes the one before. What is known to go wrong is in `KNOWN`
(`timebench/compat.py`), each with its issue, and doesn't fail the command. A change that fixes one of them takes out
its entry and the line in `SHOWN` (`tests/test_compat.py`). If the entry is about the last release as well, it stays,
with `release=` that version, and the line in `SHOWN` then shows the problem with that release. A full run, and the one
in CI, fails while an entry about this version no longer shows. An entry is called lasting if it's about damage that the
last release does to a table, which this version can't repair: that's not an open bug.

All cases run every Sunday in the workflow "Weekly checks", which can also be started by hand. Its summary names what was
wrong without an issue.

## Local S3 (RustFS + 20 ms per request)
On macOS, run RustFS natively (the `rustfs-macos-aarch64` build from its GitHub releases): behind Docker Desktop's
networking, new connections opened several at a time stall about 200 ms in their first response, which shows up
in every first-run time. On Linux the container works as well.
```bash
RUSTFS_ACCESS_KEY=benchkey RUSTFS_SECRET_KEY=benchsecret123 \
  rustfs server --address 127.0.0.1:29000 --console-address 127.0.0.1:29001 data/rustfs &
# Linux: docker run -d --name timelake-bench-rustfs -p 29000:9000 -v timelake-bench-rustfs:/data \
#   -e RUSTFS_ACCESS_KEY=benchkey -e RUSTFS_SECRET_KEY=benchsecret123 rustfs/rustfs:latest
.bin/s3proxy -listen :29100 -listen-uncounted :29102 -upstream localhost:29000 -admin :29101 -ttfb 20ms &
uv run timebench run tsbs-iot --scale small --target s3 --ttfb-ms 20 --mibps 50
```
Create the bucket `bench` first (any S3 client against `localhost:29000`). `--ttfb-ms` is the latency the proxy adds
before each response, `--mibps` caps each response's throughput (S3 serves one request at roughly 50–90 MiB/s;
`0` for no cap), so request sizes and concurrency matter as they do on S3. Both default to 0, and every S3 run sets
both and records them, so a run never inherits the last one's.

## Real AWS S3
From this machine (`run_aws.sh`) or from an instance in the region, including the weekly run: see
[`infra/README.md`](infra/README.md).

## Phase 0 engine comparison (`run.py`)
Query engines over the same static files, one suite × one engine:
```bash
.bin/tsbs_generate_data --use-case=iot --seed=123 --scale=500 \
  --timestamp-start=2026-01-01T00:00:00Z --timestamp-end=2026-01-04T00:00:00Z \
  --log-interval=10s --format=timescaledb | uv run python scripts/tsbs_to_parquet.py data/tsbs/parquet
uv run python scripts/to_vortex.py          # Vortex copies
uv run python scripts/tsbs_to_iceberg.py    # Iceberg copy (PyIceberg); add "s3" to write it through the proxy
uv run python run.py --suite tsbs_iot --engine duckdb --layout sorted --tag mytag
```

| Suite | Data | Queries |
|---|---|---|
| `tsbs_iot` | TSBS IoT, 500 trucks × 3 days at 10 s, seed 123 | 12 TSBS IoT queries ported to portable SQL (`queries/tsbs_iot/queries.sql`, porting rules in its header) |
| `iot_point` | the same data | 5 single-truck queries (`queries/iot_point`) |
| `tpch` | TPC-H SF10 as Parquet (`scripts/tpch_to_parquet.py`) | 22 TPC-H queries from DuckDB's `tpch` extension |
| `clickbench` | ClickBench `hits`, 10% subset (as in `infra/remote.sh`, `data`) | 43 official queries, downloaded at a pinned commit (`queries/README.md`) |

Engines: `duckdb`, `datafusion`, `polars` (Python packages), `duckdb-iceberg`, `duckdb-vortex`, and `datafusion-rs*`
(DataFusion in Rust, `rust-reader/`). Results: `results/<suite>.<tag>.jsonl`. The proxy's addresses are defined once,
as `PROXY` in `timebench/s3.py`: `run.py` hands them to the Rust reader as `AWS_*` variables and `--proxy-admin`, as
`timebench` does for the `timelake` CLI.

DuckDB's first runs over Parquet files and Iceberg tables are too high in `run.py`'s results, by 125 to 250 ms when
repeated: the script loaded PyArrow while the clock ran
([#560](https://github.com/polythings/timelake/issues/560)). It stays as it is, since nobody runs it any more.

The v0 scripts (`v0/ingest.py`, `run_queries.sh`, `summarize.py`, `tsdb_cloud.py`) that produced `V0.md`, `S3.md`
and `TIMESCALE.md` were replaced by `timebench` on 2026-10-15; recover them with
`git checkout b99aae9 -- bench/`. The older Phase 0 runners: `git checkout 2d66939 -- bench/`.
