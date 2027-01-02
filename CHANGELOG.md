# Changelog

Changes users can see, newest first. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
The crates, the CLI, the Python package, the WASM reader and the TypeScript client share one version, which follows
[Semantic Versioning](https://semver.org) as [Cargo applies it](https://doc.rust-lang.org/cargo/reference/semver.html):
before 1.0, a minor release (0.3 → 0.4) may break things, and its entry says how; a patch release never does. Each
version is a [tag on GitHub](https://github.com/polythings/timelake/tags), so its code and benchmarks can be checked out.

## Unreleased

### Added

- `CREATE MATERIALIZED ROLLUP … WITH NO DATA` only defines a rollup. Maintenance and appends compute it within their
  limits, such as `timelake maintain --max-refresh-time 5m`, so a rollup over a long history can be created by processes
  that may only run for minutes ([#777](https://github.com/polythings/timelake/issues/777)). The result of `CREATE`,
  `REFRESH`, and `DROP MATERIALIZED ROLLUP` has a new column `more_to_refresh`.
- Distributions: `distribution(value)` keeps which values there were, and `time_weighted_distribution(time, value)` for how
  long each, in one small state ([#632](https://github.com/polythings/timelake/issues/632),
  [#125](https://github.com/polythings/timelake/issues/125)). `distribution_quantile`, `distribution_share`,
  `distribution_mean`, `distribution_bins`, and `distribution_groups` read percentiles, the time above any limit, a
  histogram, and the groups of values from it, such as 1,200 rpm for 67% of the time and 0 for the rest. A rollup can
  store it, and then answers for wider buckets with the same result as the readings. `quantile` and `approx_quantile`
  still read the raw rows. 0.7 and older can't refresh such a rollup.
- `timelake load` loads history from files into a table that is in use: queries see all of it at once at the end, live
  appends aren't held up, a load that was cut short goes on where it stopped, and nothing is loaded twice. In Python,
  `table.load(id)` takes parts with `add` and shows them with `publish`; in Rust, `Table::load`. If the table has a row
  with the same series and time, that one counts, or the loaded one with `--on-conflict loaded`
  (`on_conflict="loaded"`). `timelake loads` lists the loads that aren't published and discards them. A load is known by
  its id for as long as batch ids are ([#679](https://github.com/polythings/timelake/issues/679)).
- For AWS Lambda and other hosts that stop a process between calls: with the storage option
  `timelake_background_writes=off`, a commit returns after its version hint and head are written. `timelake.flush()` in
  Python waits for those of earlier commits, with an optional `timeout`, and says what isn't written. Before, they could
  be missing until the next call, and engines that go by the version hint didn't see the newest rows. In Rust, `flush`
  returns the same, and `flush_within` takes a limit.
- An append can carry the ids of several batches: `append(…, batch_ids=[…])` in Python, `batchIds` in JavaScript,
  `AppendOptions::batch_ids` in Rust. They are committed with the rows, all or none, in one commit. If the table has them
  all, the append is a duplicate. If it has some, nothing is written, and the error names those (`BatchesKnownError`,
  `known`). 0.7.0 doesn't find these ids: update every writer.
- A table knows a batch id for 7 days after its commit, no longer only while the snapshot is kept, which was an hour, or
  100 commits by any writer. The settings `batch-id-retention` and `max-batch-ids` change that. The ids of expired
  snapshots are in one file that writers read and queries don't. If another program deletes such a file, appends with an
  id fail and name it, until `timelake maintain` has put an empty one in its place (`batch_id_files_lost`). Exclude
  `metadata/batch-ids-*` when another engine removes orphan files, and `metadata/lvi-*` too, the last-value index.
- `timelake maintain` builds a last-value index for a table that has none, since another engine has committed or has
  deleted it. Before, only `timelake upgrade` did. It reads the series key and the time of every row, and says how much
  that was. `--no-index` (`index=False` in Python) leaves the table as it is: where another engine commits often, each run
  would read them again. `timelake info` has a warning for a table without an index.
- A batch can have a number beside its id, for senders that number their batches and append them in that order:
  `append(…, batch_number=("line 1", 42))` in Python, `BatchId::number` in Rust. The table keeps the last number of each
  input without a time limit (`Table.batch_number(input)`). A batch with that number or a lower one is a duplicate.
- Snapshot summary properties that start with `timelake.ingest.` go on to every later snapshot, through compaction,
  retention, and other writers' appends: for programs that keep their position in a stream in the table. They outlast
  their snapshot, also after commits of other engines.
- `timebench compat` lets this version and the last release append to, maintain, and read the same tables in turns: many
  kinds of tables, each form of the head, and several orders of who does what. The Python package and the TypeScript
  client of both versions have to give the answers worked out from the rows. CI runs a part, the release script all.
  Among the tables are some that another program changes in between (columns renamed, swapped, or replaced, rows
  appended, deleted, or overwritten by PyIceberg, and a rollup's files written again) and rollups that keep what a
  retention drops. PyIceberg reads the files after each write.
- Benchmarks: results say which build of Timelake they measured, by the SHA-256 of the library and the command line, and
  by its commit if they ran on the machine of the weekly runs. Until a release, all builds have one version.
- Benchmarks: Delta Lake as a system, written by delta-rs and read by DuckDB. The lakehouse profile runs it.
- Benchmarks: Paimon as a system, written through its Java API and read by DuckDB. The time its JVM takes to start is
  recorded by itself. The lakehouse profile runs it.
- Benchmarks: Hudi as a system, written with its Java client and read by DuckDB. The lakehouse profile runs it.
- Benchmarks: DuckLake as a system, with its catalog in a DuckDB file, in SQLite, or in PostgreSQL, and with or without
  small inserts kept in the catalog. Results have the size of the catalog and the CPU time of the whole machine, and the
  cost counts the catalog's disk. `bench/profiles/lakehouse.toml` runs it beside Timelake and Iceberg.
- Benchmarks: `timebench reads` sends a stream of small reads (latest values, a machine's last alarms, the last hour, now
  and then a long range) to tables a run left, and reports p50, p90, and p99, requests, and the share served by each
  tier of the cache.
- Limits for queries, as session settings, all off by default: `memory-limit` with `spill-to-disk` (a query that needs
  more memory uses temporary files, or fails with an error instead of taking the process down), `query-timeout`, and
  `max-time-buckets` (a query for more time buckets fails before it reads data). `Error::LimitExceeded` in Rust.
- A query that is too deep is an error, and no longer ends the whole process: thousands of `a + b + …`, `UNION`s, or
  common table expressions that read each other used up the stack of the thread. The setting `max-query-depth` limits the
  levels of the plan, 500 by default. Longer queries run than before, since they're parsed and planned with a stack of the
  size they need: 5,000 `OR`s, or 1,900 `UNION ALL`s. Rules of `timelake-ingest` go by the limit, too (#559).
  In Rust, `Statement::Sql` holds an `Arc` now, and `Session::expression`, `plan_query`, and `with_stack_for` are new:
  they plan a condition, plan a query, and go down a plan, each with the stack that it needs.
- Benchmarks: `timebench writers` measures many writers on one table, closed loop or paced, with batches sent twice, and
  compares every row with what was sent. One case lets a writer wait while another commits 150 times.
- Benchmarks: `timebench backfill` measures loading history into a live table and bringing its rollups up to date: time,
  requests, bytes, and memory of each phase, the latency of live appends meanwhile, and why rows were written again (#679).
- Storage option `timelake_request_rate`: when the store throttles (429 or 503), all requests of the lake slow down, and
  speed up again once it stops. Those for the metadata of tables go first, so commits don't wait behind the
  reads of a scan. `adaptive` by default; a number is a cap, `off` turns it off.
- Storage option `timelake_metadata_cache_bytes` (default 256 MiB; `0` keeps nothing): one memory budget for manifest
  lists, manifests, last-value indexes, and Parquet footers, the least recently used dropped first. They were bounded by
  count, so their memory depended on the tables. A footer is kept once: queries kept it in two forms, one of them per
  session.
- Counts of what a query read: data files considered, pruned, and opened, row groups read and pruned by statistics or
  bloom filters, bytes, metadata and block cache hits, and requests by kind. `timelake sql --stats`, `Lake.sql_with_stats()`
  in Python, `Session::sql_with_stats` in Rust. `Lake.request_stats()` counts every request since the lake was opened.
- `timelake duckdb <table>` also prints the query that names the current metadata file, which saves DuckDB the three
  requests for the newest version that a query over the table's directory starts with.
- Creating a table tests that the object store refuses to overwrite an object when a conditional write says it must not
  exist, and fails with "does not support conditional writes" if it doesn't: on such a store, two writers could commit
  the same version. The test runs once per opened lake, on the first table it creates, and costs two PUTs and a DELETE
  of an object of its own, `<namespace>/<id>.probe`. So credentials limited to a table's own prefix can no longer create
  it: allow writes to the namespace's prefix, or skip the test with `timelake_conditional_write_check=off`.
- `timebench orders` tries every order of events around a commit, on an S3 server in memory: other writers commit while an
  append waits at one of its requests, the process ends, an answer is lost, or the table is dropped and created again.
  Others append while a retention drops partitions, or a rollup is refreshed after a rollback beside an older refresh.
  It fails if a row reported as written is missing or there twice, and names the open bugs that it runs into. With
  `--writer js`, the writer is JavaScript. The tests run a small set, the release script all.
- Benchmarks: runs report write amplification, files per partition, and requests, uploads, and dollars per GB of rows
  appended. The industrial workload can let a share of its rows arrive late (`--param late=20:6`).
- Benchmarks: `python -m timebench.ranges` counts the requests and bytes of reading one customer's rows with several
  settings of the block cache, against a store in memory.
- Benchmarks: runs record how much of the storage a system deletes by itself later, which the monthly cost leaves out,
  and the five slowest commits, with what they did and what the machine waited for meanwhile.
- `timelake-ingest`, a Rust library for programs that receive records ([docs](https://timelake.dev/docs/ingestion)): a
  pipeline from one YAML file takes JSON, newline-delimited JSON or Arrow batches, changes them with SQL if asked to,
  and commits them by age, size or row count. Batches sent again to an input with the same id are written once for as
  long as the table knows the id, a week by default; records that can't be read or don't fit go to a dead-letter table
  as they were sent, with the reason; a full pipeline refuses new batches at once, and a batch can take only so much
  memory. Of two values for one reading, the one accepted later counts, also after a join. In the repository, not on
  crates.io yet.
- `timelake-ingest` takes batches by HTTP too: JSON, newline-delimited JSON, Arrow IPC, and InfluxDB line protocol, with
  gzip or zstd. A request is answered once its rows are committed, with 429 when the pipeline is full, and with 503 when
  the commit takes too long. It listens on localhost by default, and other addresses need a bearer token. Lines of one
  request with the same measurement, tags, and time make one row, as in InfluxDB.
- `timelake-ingest` reads records that are inside a JSON message: in an envelope (`decode.envelope`), as AWS IoT Core
  rules make them, also as base64 and compressed, and in an array next to the fields they share (`decode.records`). A
  rejected one is a dead letter by itself, with what was around it.
- `timelake-ingest` reads Amazon Kinesis data streams ([docs](https://timelake.dev/docs/ingestion/kinesis)): all shards,
  also while they are split and merged, with the records of a partition key in order. How far it has read is in files
  next to the table, so it needs no other service. After a crash it goes on with the batch that was on its way, however
  long that takes, and a second process can take over. As long as the stream still has the records, nothing is lost, and
  rows are written twice only in [two cases](https://timelake.dev/docs/ingestion/kinesis#when-rows-are-written-twice).
  Records that the stream had deleted before they were read are reported.
- `timelake-ingest` reads the topics of an MQTT broker, with the feature `mqtt`, which is off by default
  ([docs](https://timelake.dev/docs/ingestion/mqtt)): parts of a topic can be columns
  (`plants/{site}/{device}/telemetry`), and a message is acknowledged once its rows are committed. A broker that has
  forgotten the input's session, and so the messages it kept for it, is reported.
- `timelake-ingest` reads Kafka topics ([docs](https://timelake.dev/docs/ingestion/kafka)), with the feature `kafka`
  (`kafka-tls` for TLS and SASL). The consumer group's offsets are stored once the rows are committed, and a message that
  is read twice never replaces a later one. Messages that the cluster had deleted before they were read, and a topic
  that was deleted and created again, are reported.
- `timelake-ingest` acknowledges a batch once it is committed, and merges small files after that. The next batches are
  committed meanwhile, until a table is `limits.max_commits_behind` (16) commits behind
  ([docs](https://timelake.dev/docs/ingestion#compaction-after-a-commit)).
- `timelake-ingest` goes on when another program drops a column, or changes its type, while batches are on their way
  ([docs](https://timelake.dev/docs/ingestion#when-the-table-changes)). A batch that doesn't fit the table any more is
  read again: from the stream, or its sender gets 503 (`WaitError::SchemaChanged` in Rust) and sends it again.
- `timelake-ingest` counts the time that each step of its batches takes, as `timelake_ingest_seconds_total` with a
  `step` (decode, write, commit, wait, maintain, and failed) and `Stats::spent`, and the tries that its commits needed
  ([docs](https://timelake.dev/docs/ingestion#as-a-service)).
- `timelake-ingest`, a program that runs a pipeline as a service, with a health check and Prometheus metrics. When it is
  told to stop, it commits what it holds and answers the requests that wait for it.
- Rules in `timelake-ingest` ([docs](https://timelake.dev/docs/ingestion#rules)): a value over or under a limit with
  hysteresis, one that changes too fast or not at all, a series without new rows, or any condition in SQL on a row. When
  it begins and when it ends, an event goes to the table `<table>_events`, before the batch is acknowledged. Several
  processes can take the rows of one source: each incident is raised once and cleared once, also if one of them ends.
  A rule can also ask for several bad readings in a row (`count`), too many rows in a short time (`too_often`), or a row
  that has to follow another one (`expected`), and look at a group of series as one (`per`). `min_interval` joins events
  that come too fast into one that counts them, and with `late_rows: count` every row counts once, whenever it arrives.
  A commit that a rule fails on is looked at again with the next ones, or with `timelake-ingest rules retry`.
- `Table::find_batches` in Rust says which of several batch ids a table has, and in which append each came.
  `Table::rows_of_append` returns the rows that an append wrote, as long as the table has its snapshot, and
  `Table::rows_of_batch` those of one batch, or nothing if the snapshot is gone or the append has rows of other batches.
  Neither returns the rows of a commit that several appends share.
- The rules of `timelake-ingest` can change while it runs. Named rule sets, stored in `_timelake/` of the lake, hold rules,
  settings, known series, and retired ones; the library, `timelake-ingest rules`, and HTTP with a token replace one in a single
  step or change a part of it. A setting gives some series or groups other limits, another severity, or `params` of their
  own. After a change, rules go on with what they remember, or begin anew with `on_change: restart`; the newest row of
  each series is judged by the new limits, and incidents of what is gone are cleared. What the table or another rule set
  makes unusable is left out and reported, and the rows go on. What can't be read ends no incident.
- `while` lets a rule look only as long as the newest row of another series fulfils a condition, and `missing_data`
  also reports known series that never sent a row.
- **Breaking:** namespaces that begin with `_` are Timelake's own. Creating or naming a table in one is an error, and lists
  of namespaces don't have them. What isn't a table's is in `_timelake/`, such as the rule sets of a pipeline. Tables can
  still have names that begin with `_`.
- `Table::earlier_schemas` in Rust returns the schemas that the table had before the one it has now.
- `timelake-catalog`, an Iceberg REST catalog over a warehouse's tables, for engines that find tables through a catalog.
  It keeps no state, so tables need no registration, and what others commit to the bucket is there at the next request.
  Engines list, load, create, and drop namespaces and tables through it, and commit to tables, while Timelake's own
  writers commit to the same bucket. A client that has a table's newest version isn't sent it again (`If-None-Match`,
  which DuckDB uses), and `--max-age` saves the look for a newer version. Clients that only add rows can say so with the
  header `Timelake-Rebase-Appends: true`. Their appends go on top of what others committed first, several in one version,
  where they would try again and give up (`--rebase-appends`). Timelake's own writers and `timelake maintain` ask it to let
  them go first (`timelake_commit_requests`). Engines can ask the catalog which files a query has to read. A commit after
  which Timelake couldn't read or write the table is refused with the reason, such as one with row-level deletes, and so
  is one that loses files of the table without saying that it removes them. Deletes and overwrites that write data files
  again (copy-on-write) are accepted, also in a table with rollups. An engine is told that its commit failed only if no
  table needs the files that it wrote, also when a proxy sends the commit twice.
  If an engine expires snapshots, the table still knows their batches, so one that is sent again isn't written twice.
  The program listens on this machine only unless told otherwise, and needs a token (`TIMELAKE_CATALOG_TOKEN` or
  `--token-file`) or `--allow-anonymous` where other machines reach it. In the repository, not on crates.io yet ([spec
  32](https://timelake.dev/spec/0032-rest-catalog)).
- A table can be dropped without its files, as `DROP TABLE` in most engines does, and they ask the REST catalog for it:
  `timelake drop --keep-files`, `drop_table(…, keep_files=True)` in Python, and `Lake::drop_table_keeping_files` in Rust.
  A new table under the name has nothing to do with the files, and `timelake drop` deletes them, before or after
  ([Dropping a table](https://timelake.dev/docs/architecture#dropping-a-table)).
- For programs that commit what another engine wrote (Rust): `Table::commit_metadata` publishes metadata made of a
  table's newest version as an append is published, and refuses settings and columns that Timelake can't go on with.
  `Lake::time_series_metadata` makes the first metadata of a table out of an Iceberg schema and properties, and
  `Lake::create_table_from_metadata` creates a table with it, also with a first snapshot. `Lake::reserve_table` reserves
  its place before its files are written, so that a drop beside it is noticed, and `Lake::check_reservation` says
  whether a missing file is one that such a drop has deleted. `Table::last_number_before` returns the last sequence
  number that the table had given before a snapshot's files were written, and `Lake::kept_tables` returns the tables
  that were dropped under a name without their files. `Lake::on_store` opens a warehouse on an `ObjectStore` that the
  program made.
- `timelake import` and `append` say how many rows the table's `retention` dropped after their commits, and how to keep
  them ([#477](https://github.com/polythings/timelake/issues/477)). A load of old data into a table with a retention
  looked like any other, and the table was empty after it. The report of `maintain` has the number as `rows_dropped`
  (`rowsDropped` in TypeScript).
- `timelake::parse_schema` reads a schema written as `name:type,…`, as `timelake create --schema` takes it. A column
  given twice is an error that names it.
- The website has a light theme. It follows the system's setting, and a button in the header switches between light and
  dark.
- `ASOF [LEFT] JOIN r ON l.key = r.key AND l.time >= r.time` (DuckDB's form) and `ASOF JOIN r MATCH_CONDITION
  (l.time >= r.time) ON l.key = r.key` (Snowflake's): each left row with the right row nearest in time. The right side
  can be a table, a subquery, or another join, and without keys all rows are one series. A form that isn't supported is
  an error. A day of 8.6 M IIoT readings matched with machine states: 0.23 s, against 78 s as a range join.
- Aggregates `ohlc(time, price)`, a group's open, high, low and close; `lttb(time, value, n)`, a series downsampled
  to `n` points for a chart (Largest-Triangle-Three-Buckets); and `histogram(x, low, high, bins)`, counts per bin as
  numpy's.
- Aggregates `quantile(x, q)`, exact with pandas' linear interpolation (DataFusion's `percentile_cont` drifts in the
  sixth digit), and `approx_quantile(x, q)`, a name for the t-digest `approx_percentile_cont`.
- Aggregates `flatline_count(time, value, threshold)` and `flatline_seconds(…)`: how often and how long a series kept
  exactly the same value for longer than a threshold (a stuck sensor). A day of 700 IIoT tags: 0.13 s, against 4.4 s
  written with window functions.
- Window functions `diff(x)`, `percent_change(x)` (`pct_change`), `rate(time, x)`, `rolling_mean(x, n)`,
  `rolling_std(x, n)` and `zscore(x)`, as pandas defines them; `rolling_mean` over 60 rows is about 4× faster than a
  framed `avg`. Aggregates `skewness` (`skew`) and `kurtosis` (`kurt`), and the pandas names `std` and `cov`.
- Aggregates `first(time, value)` and `last(time, value)`, a group's value at its earliest and latest time, and
  `value_at(time, value, at)` (alias `asof`), the latest value at or before a time. Rollups answer `first` and `last`.
- Rollup routing follows filters on grouping columns that come from another table, such as `tag IN (SELECT tag FROM
  tags WHERE line = 'L0002')`: the rollup's rows are kept the same way. IIoT daily statistics for one line's tags from an
  hourly rollup: 551 → 37 ms.
- The design moved from one file, `SPEC.md`, to numbered specs in `spec/` (in the spirit of Rust's RFCs and Python's
  PEPs): one spec per feature with the same template, its status (done, in progress, planned, dropped), the releases
  that changed it, and its history, and an index for people and agents. Milestones made of specs (`spec/milestones/`,
  v0 among them) are the roadmap, and background pages hold the purpose, architecture, license and releases. The
  website shows them at [/spec](https://timelake.dev/spec) and [/roadmap](https://timelake.dev/roadmap), generated from
  the same files. Open questions and tasks moved to GitHub issues (#104–#143), linked from the specs.

- Aggregates `integral(time, value [, 'forward_fill' | 'linear'])` (the area under the signal, in value × seconds),
  `counter_diff(time, value)` (how much a counter grew; a drop is a reset to zero) and `counter_rate(time, value)` (that
  growth per second), exact over irregular readings like `time_weighted_mean`, and about as fast (hourly values of
  1,000 tags over 30 days: 2.2 s, `avg` 2.0 s). Rollups answer them from a stored `time_weighted_mean`, or store them.
- The signal aggregates take a condition as the value, 1 while true: `integral(time, pressure > 8.5)` is the seconds
  above 8.5, `time_weighted_mean(time, state = 'running')` the share of time running. IIoT `time-above-limit` written
  this way: 334 → 191 ms, same answers.
- Gap filling: the table function `time_buckets(width, start, end [, origin])`, every bucket of a range to join
  readings against, and the window functions `forward_fill` (`ffill`), `backward_fill` (`bfill`) and
  `interpolate(x [, t])`. `forward_fill` over 10 M rows takes 0.26 s; `last_value(x) IGNORE NULLS` 3.6 s.
- Aggregates `gap_count(time, threshold)` and `gap_seconds(time, threshold)`: how many times a series' readings
  stopped for longer than `threshold` (an interval, such as `INTERVAL '5 minutes'`), and how long those gaps lasted in
  all, exact over each group's first to last reading. The gaps of 100 one-second tags: a day 226 → 77 ms, 30 days
  17.8 → 1.4 s against the same query written with `lead()`.
- Rollups answer queries over a time range without a `time_bucket`, grouped by some of their columns (each tag's
  average over the last day): the rollup's buckets inside the range, the raw rows at its edges, merged. Averages need
  the rollup's `sum` and `count` of the column. With an hourly rollup on the industrial benchmark, 30 days of
  statistics per tag take 55 ms instead of 1.75 s, of time-weighted means 0.15 s instead of 1.5 s.
- Rollups store `gap_count` and `gap_seconds` (as their state for the threshold) and answer both from it; 30 days of
  gaps per tag from an hourly rollup: 44 ms instead of 1.34 s. While a table has such a rollup, Timelake 0.7.0 can't
  maintain it ("a rollup can't store gap_count"). It still appends to the table and queries it correctly, so run
  maintenance with this version.
- Setting `window-series-order` (`auto`, `true`, `false`): a window over each series in time order
  (`lead(…) OVER (PARTITION BY <series key> ORDER BY time)`) reads the files merged in series order, so they are
  neither redistributed nor sorted. `auto` does so when the files are in one time partition: IIoT `gaps` 260 → 215 ms,
  `time-above-limit` 396 → 327 ms. Over a week of files merging is slower (2.0 → 3.0 s), so `auto` leaves it.
- Setting `shared-signal-state` (on by default): signal aggregates of the same column in one query compute their runs
  of readings once. All four, hourly for 1,000 tags over 30 days: 3.5 → 2.1 s.
- Docs: [recipes](https://timelake.dev/docs/recipes) for factory sensors, vehicles, energy meters, buildings, service
  metrics, trades and quotes, and moving from TimescaleDB, InfluxDB, or S3 Tables with Glue. Their commands run in a
  test that compares what they print with the page.
- TypeScript client: `table.info()` has the table's `ingestTimeColumn` and `retention` (`90d`), as the CLI and Python
  give them.
- Setting `expired-file-retention` (1 hour by default, `off` to delete at once): how long files stay after the last
  snapshot using them was replaced. `maintain` reports the files that wait as `objects_waiting`.
- `timelake create --schema` takes every Iceberg primitive type by name, such as `long`, `decimal(10,2)`,
  `timestamptz_ns` and `uuid`, besides the SQL spellings it took (`bigint`, `text`, `bool`).

### Fixed

- A series could be missing from the last-value index until its next row: if its only row came while a retention was under way,
  and was as old as the rows that were dropped, or if a retention or a rollback took its newest row away while a load with
  older ones was published. The retention now drops such a row with the others.
- A query or a refresh under a memory limit no longer runs out of open files where a process may have few, such as 1,024
  in a serverless function. Each temporary file was open until the query ended, and where many data files overlap, twice. Now
  one is open only while a part of it is written or read, and a process reads 64 of them at once at most. If there is still
  none left, the error says what to change ([#785](https://github.com/polythings/timelake/issues/785),
  [#792](https://github.com/polythings/timelake/issues/792)). A query merges 256 temporary files at once at most (new setting
  `max-merged-spill-files`), so a large sort no longer runs out of memory for their buffers.
- If the disk for temporary files is full, the error says so and what to change. A refresh tries again with smaller queries
  first ([#792](https://github.com/polythings/timelake/issues/792)).
- The command line program no longer leaves temporary files behind when a query fails
  ([#792](https://github.com/polythings/timelake/issues/792)).
- With a limit (`timelake maintain --max-refresh-time`, `--max-refresh-values`, and after each append), the rollup that had
  waited longest was refreshed before the narrower ones that it is computed from, so it read the table's rows instead. A
  wide rollup that failed for lack of memory once failed each time from then on. Now the narrower ones come first, with
  half of the limit at most, and one that failed twice in a row, or whose process was killed, comes last, also without a limit
  ([#808](https://github.com/polythings/timelake/issues/808)).
- A rollup whose refresh had been stopped went on to rows that came during the run, which the narrower rollups didn't
  have yet, so it read the table's rows. All rollups of a run now keep to the version that the run began with
  ([#808](https://github.com/polythings/timelake/issues/808)).
- Merging a rollup's own files counted as a refresh. It put off the next one by up to `rollup-refresh-interval`, and the
  rollup lost its turn in a run with a limit ([#808](https://github.com/polythings/timelake/issues/808)).
- A `CREATE MATERIALIZED ROLLUP` that was stopped left a rollup that no query used, that maintenance never finished, and
  that nothing named ([#777](https://github.com/polythings/timelake/issues/777)). The raw table now lists a rollup before
  its first bucket is computed, so maintenance goes on where it stopped, and queries use the part that is there.
  `REFRESH`, or the same statement with `IF NOT EXISTS`, goes on, too, also with one that an earlier version left. With
  another definition, that is an error. `timelake maintain` (`rollups_unfinished` in Python) and `timelake info` name the
  rollups that aren't finished. While a `CREATE` is on its way, others leave the rollup to it, until it had no commit for
  5 minutes (new setting `rollup-create-timeout`). Update all writers first: an append by 0.7 or older computes the whole
  rollup at once.
- A rollup can have `m4(time, x)` and the signal aggregates, such as `time_weighted_mean(time, x)`, of a column that isn't
  `DOUBLE` but another number, and answers queries with them. `CREATE MATERIALIZED ROLLUP` refused it.
- Some joins gave a wrong answer, without an error. 0.7.0 is affected; older versions weren't tested. All four come from
  DataFusion:
  - On local disk, joins of three tables or more could lose rows if two of the tables have a column of the same name,
    such as `machines m JOIN (readings r JOIN picked p ON r.id = p.id) ON r.machine = m.id`
    ([#731](https://github.com/polythings/timelake/issues/731)).
  - A condition in `ON` with columns of three tables, such as `t JOIN (r JOIN s …) ON t.k = r.k AND t.y = r.x + s.plus`,
    could be left out, which gave too many rows ([#716](https://github.com/polythings/timelake/issues/716)).
  - `=` could find NULL next to a join by `IS NOT DISTINCT FROM`, or that join could miss it.
  - `IS NOT DISTINCT FROM` and `INTERSECT` didn't find NULL in tables of the lake.

  Of 4,500 random joins of small tables on local disk, 0.7.0 got 148 wrong, and 49 with `filter-pushdown = false`, which
  is the default on object storage. That avoids the first, and most cases of the last.
- Queries over some grouped subqueries gave wrong rows, without an error. 0.7.0 is affected. Both faults come from
  DataFusion, which took a column for unique that was in several rows:
  - after a join with a table grouped by `id`, and a grouping by that `id` and another column
    ([#747](https://github.com/polythings/timelake/issues/747)),
  - after `unnest` of a list beside such an `id` ([#793](https://github.com/polythings/timelake/issues/793)).

  `SELECT DISTINCT id` over them could return an `id` twice, a join by `id` could find too few rows, `ORDER BY id, x`
  could leave `x` unsorted, `sum(DISTINCT x)` could be per `x`, and `sum(x) OVER (ORDER BY id)` could differ between rows
  of one `id`.
- Some joins never ended: of a grouped subquery that has a join of a small table in it, with few rows on the other side, such
  as `a JOIN (SELECT c.id, c.n FROM few JOIN (SELECT …, count(*) AS n … GROUP BY id) c ON …) b ON a.id = b.id`
  ([#796](https://github.com/polythings/timelake/issues/796)). It takes more than one partition. 0.7.0 is affected. This
  comes from DataFusion ([apache/datafusion#28034](https://github.com/apache/datafusion/issues/28034)).
- Sorting by a column with one value only, such as `2 AS k` or one with `WHERE k = 2`, did nothing above steps that put NULL
  beside that value: an outer join ([#764](https://github.com/polythings/timelake/issues/764)), and `GROUP BY ROLLUP`,
  `CUBE`, or `GROUPING SETS` ([#795](https://github.com/polythings/timelake/issues/795)). `ORDER BY k` gave the wrong
  order, and `count(*) OVER (ORDER BY k)` wrong numbers, without an error. 0.7.0 is affected. This comes from DataFusion,
  too.
- After a join of two sides with an order of their own, such as `(SELECT … ORDER BY ts DESC LIMIT 12) r JOIN (SELECT …
  ORDER BY site LIMIT 6) d`, `ORDER BY r.ts DESC, d.site` left rows with the same `ts` unsorted by `site`
  ([#809](https://github.com/polythings/timelake/issues/809)). With `LIMIT` they could be the wrong rows, and `rank()` or
  a running sum over that order had wrong numbers, without an error. 0.7.0 is affected. This comes from DataFusion, too.
- A change without new rows, made on a machine whose clock is more than a minute behind, could make a table unreadable for
  Timelake, Spark, and other engines that use Iceberg for Java ([#744](https://github.com/polythings/timelake/issues/744)).
  With 0.7.0 and older, `alter`, `rollback`, `upgrade`, and a `maintain` that only expires snapshots, as with
  `--no-compact`, do that if the change before had no new rows either, and report success. No rows are lost. Now a version
  is always later than the one before it, tables with this fault can be read again, and the next change or `timelake
  maintain` repairs them for the other engines (`times_put_in_order` in the report, `timesPutInOrder` in TypeScript). To
  repair one with 0.7.0: [Limitations](https://timelake.dev/docs/limitations).
- A machine whose clock is more than a minute behind couldn't append, compact, or refresh a rollup, and the REST catalog
  refused the rows of such a client ([#583](https://github.com/polythings/timelake/issues/583)). `timelake info` warns if
  a table's last change is in the future, since a clock that was ahead made it.
- An expiry of snapshots could keep the oldest ones for the newest if several had the same time.
- `SET datafusion.execution.parquet.metadata_size_hint` applies to the scans of a session that is already open. Before,
  only the settings that a session was opened with did.
- `timelake-ingest`: a pipeline whose table was dropped with its files kept, and created again together with its events
  table, no longer writes the old table's last events into the new events table
  ([#704](https://github.com/polythings/timelake/issues/704)).
- The TypeScript writer stored `NaN` and `Infinity` as null, without an error, since JSON has no such numbers, and an
  invalid `Date`, too. A `float` or `double` column keeps these numbers now, other columns of numbers refuse them, and an
  invalid `Date` is an error. `append` with an Arrow IPC stream was never affected.
- Rollups: 0.7.0 could give the first or last value of the wrong series for a query over several, such as
  `last_value(temp ORDER BY time)` grouped by `time_bucket` alone, if the rollup is per series: it doesn't tell which of
  them read last within a bucket. Such queries read the raw rows now, which takes longer. A query for one series (`WHERE
  device = 3`) reads the rollup, now also if it doesn't group by the device, and with any aggregate. In the small
  industrial benchmark, a 30-day trend of one tag reads 1.1 MB in 5 requests that way, and 4.3 MB in 8 before. A rollup
  of first or last values that groups by fewer columns than another rollup of the same table can have wrong values
  stored. Drop all such rollups of the table first, then create them again: a rollup is computed from a narrower one if
  it can be.
- The version hint of a slow writer could replace that of a newer commit by another process, until the table's next
  commit ([#588](https://github.com/polythings/timelake/issues/588)). Timelake's readers noticed, but DuckDB read the
  older version, without the newest rows. The hint is now written only if it hasn't changed since this process wrote or
  read it, which takes one more GET for a commit after one of another process. The WebAssembly writer still has this fault
  ([#589](https://github.com/polythings/timelake/issues/589)).
- A table with several commits a second slowed down all requests of its lake on Cloudflare R2 and Google Cloud Storage.
  They take about one write a second to the same object, and every commit overwrites the version hint and the head. Now a
  process writes each of the two at most once a second there (new storage option `timelake_overwrite_interval`), and a
  429 for one of them, or for a new version that another writer has just created, no longer lowers the request rate
  ([#469](https://github.com/polythings/timelake/issues/469)).
- A `decimal` column compared with a number such as `1234567.89` missed equal rows without an error, with `=`, `IN`, and
  `BETWEEN`, and `>` found a row that is equal ([#541](https://github.com/polythings/timelake/issues/541)). Such a number
  is a `double` for DataFusion, whose cast to a decimal has other last digits. It's now compared as it's written, up to
  15 digits. Computed numbers, and columns that are `double`, still need a `CAST`
  ([docs](https://timelake.dev/docs/querying#decimals)).
- If another program deleted the last-value index and the head, which Iceberg's metadata doesn't name, every append failed
  from then on, and so did queries for the newest rows. Both go on now. The append says so (`index_deleted`, in
  TypeScript `indexDeleted`), and the queries read the data files until `timelake maintain` has built an index
  ([#555](https://github.com/polythings/timelake/issues/555)).
- A batch that is sent again counts as written only if the newest version of the table has it. A process that had the
  table open answered from its own version: also after another one had dropped the table, or taken the batch out with a
  rollback.
- Appends and compaction on a table that another program partitioned, or whose partitioning or `chunk-interval` it
  changed, are an error that says so, in the engine and in the TypeScript client
  ([#318](https://github.com/polythings/timelake/issues/318)). They panicked, or wrote files with a partition value by
  which other engines skip them, such as the day as the number of a bucket.
- Queries on such a table gave a row twice if it had been written again in the other partitioning, `latest` could return
  the old version, and rollups counted both, without an error
  ([#528](https://github.com/polythings/timelake/issues/528)). Queries now look for older versions by the files' time
  and key bounds if the table's metadata has a partitioning that isn't Timelake's. A rollup that an earlier release
  filled from such rows keeps the wrong sums: drop it and create it again.
- A row with a null in its series key that was written twice came back twice until compaction removed the older version,
  if the other series in the two files were apart, and a rollup could count both. Queries went by the lowest and highest
  value in each file, which leave nulls out ([#538](https://github.com/polythings/timelake/pull/538)).
- A warehouse is in the folder that you name ([#323](https://github.com/polythings/timelake/issues/323)). If the path had
  a space, `%`, `#`, `?`, `{`, `}`, or a letter such as `ü`, Timelake wrote to another folder beside it, whose name had
  the encoded character: `/data/my lake` became `/data/my%20lake`. The tables' metadata has the path as it is now, too,
  which is how PyIceberg and DuckDB write and read it. If only the folder with the encoded name has tables, Timelake goes
  on there and says so (`Lake::warning` in Rust, a `UserWarning` in Python). A `file://` or `https://` URL can be encoded
  and means the path without the encoding. In a bucket, the prefix is taken as it is given, too. To open tables that
  0.7.0 wrote for `s3://bucket/my lake`, name `s3://bucket/my%20lake`. Listings have a space of the prefix as `%20`, since
  some S3-compatible servers, such as RustFS, take a `+` for a plus and refuse the request. Amazon S3 reads both.
- `drop_table` deleted files that aren't Timelake's: a name without a table, but with a directory, such as a table of
  another Iceberg catalog, lost everything in it. Now such a drop is an error and deletes nothing, and so is creating a
  table in such a directory ([#352](https://github.com/polythings/timelake/issues/352)). What Timelake itself left
  there is still deleted.
- A process that had read a table never found a column that another program renamed or added since, if all its queries
  named that column: each stopped with "No field named …" until the process was restarted
  ([#369](https://github.com/polythings/timelake/issues/369)). If a query can't be planned, the reader now looks for a
  newer version of its tables, and plans it again if there is one. A query that names other columns also works at once
  after such a change, and Python and the CLI plan it again if it names one that changed. Until now, it stopped with
  "changed while the query was planned; run it again" the first time. Rust: `Session::sql` returns a plan, whose error is
  now `Error::Outdated`. `Session::sql_with_stats` and the new `latest_with_stats` plan again.
- `ORDER BY time DESC LIMIT k` left out rows without a time, which come first in that order, if another program had written
  them into a file with other rows, and the k newest rows were in a newer partition.
- On object storage, as many partitions as the machine has cores (`datafusion.execution.target_partitions`) counted as not
  set, and a query used 4 times as many, or 32. The same for the smallest scan that is split into byte ranges, if it was
  set to DataFusion's default. A number that the caller gives now counts, whatever it is. In Rust, a `SessionConfig` that
  doesn't come from `Session::config()` keeps DataFusion's defaults
  ([#429](https://github.com/polythings/timelake/issues/429)).
- On the local disk, opening a table looked at every file in its `metadata/` directory, which took longer the more files
  there were. Only the files of its versions are looked at now
  ([#433](https://github.com/polythings/timelake/issues/433)).
- On the local disk, the head of an older version could replace that of a newer one if a process committed twice in a
  short time. No answer was wrong, but each load of the table read the manifests until the next commit. On object stores,
  that could happen if more than five writers wrote their heads at the same time.
- The AWS quick start's Lambda handler dropped messages that weren't JSON and fields missing from a batch's first
  message, and one value of the wrong type failed its whole batch until Lambda gave it up. It now loads what fits and
  keeps the rest, with the reason, under `rejected/` in the lake bucket. It also opens the lake again in every call,
  because with 0.7.0 and older a function kept warm through a pause can lose what it appends afterwards (#256, below).
  If you deployed the handler, take the
  [new file](https://timelake.dev/docs/quick-start/aws/setup#the-function-code) and set `TIMELAKE_REJECTED`.
- In a checkout, `uv sync` builds the Python package again when only `Cargo.lock`, a `Cargo.toml`, or the version of Rust
  changed. Until now, a benchmark or a test could go on with the build from before an update of dependencies.
- Python: a query whose rows don't have the types of its result is a `RuntimeError` that names the column. pyarrow would
  read them as other numbers without an error, as `Lake.latest` in 0.7.0 does after another program gave a column a wider
  type or dropped one ([#400](https://github.com/polythings/timelake/issues/400)).
- `timelake upgrade` on a table without a last-value index, such as one that another engine has written to:
  - Rows that others appended while it read the table weren't in the index, and after a rollback it had rows that the
    table no longer has. `latest()` answered from it until the next reading of each series. The upgrade now adds the
    rows that came meanwhile, or reads the table again (#308).
  - The index wasn't sorted, so the next append could leave a series in it twice, and `latest()` gave an old reading
    beside the new one. An index that an earlier version built is put right by the next append, whichever writer
    makes it (#361).
  - With `read-dedup` or `dedup` off, a reading that was written twice could be in the index with its earlier value,
    which `latest()` gave until the next reading of that series. The index now has the later write (#308).
- If the look for a newer version of a table failed, for example with expired credentials, every query of the table in
  that process returned the same error until `version-check-interval` was over, without asking the store again
  ([#351](https://github.com/polythings/timelake/issues/351)). With the default of a second it hardly showed. Now only
  the query that the look was for has the error, and the next one looks again. The TypeScript client had this too.
- `latest` could leave out series, without an error, after another program had committed a snapshot without Iceberg's
  optional `total-records`, or with a wrong 0: the next append took the table for empty, and started a last-value index
  with only its own rows. Appends now count the rows from the manifest list if the snapshot doesn't say that there are
  any. They start an index only in a table that is certainly empty, and record the right total again. `timelake upgrade`
  builds the index of such a table, but can't tell one that an earlier version already began too late (#366).
- Retention took a series out of the last-value index once its newest row was older than the retention, even while the
  partition with that row stayed, so `latest` and latest-row queries missed a series that a scan found. The index now
  loses exactly the series whose rows are dropped. In an existing table such a series is back with its next row.
- Rollups: a reading that arrived after the raw table's retention had dropped the rest of its bucket replaced the
  rollup's bucket, computed from every reading, with one computed from that reading alone. Such a bucket now stays, and
  the commit that drops partitions records up to where (`timelake.dropped-before`). Buckets already replaced can't be
  computed again from the raw table. Only `timelake rollback` on the rollup brings them back, while its snapshot from
  before that refresh exists (by default an hour). For partitions that 0.7.0 or earlier dropped, the first maintenance
  that refreshes a rollup or drops partitions finds out up to where, and records it. It can't always if the table only
  has rollups with buckets wider than a partition, and the drop ended inside a bucket: if the retention was made longer
  or removed, a late reading can still replace that one.
- Rollups: after the retention of a raw table was lengthened or removed, queries on it counted rows it had dropped
  before, from the rollup's history; after that of a rollup was, they missed rows the raw table still has. Queries now
  see from the tables' files which rows are gone, also in tables from earlier releases. Late readings can hide what
  0.7.0 or earlier dropped, if the retention was made longer or removed before the first maintenance with this version
  ([#370](https://github.com/polythings/timelake/issues/370)). So that maintenance compares the rows with what the
  rollups count: a partition that only has rows from after its end, and fewer than they count, was dropped, and its
  buckets stay. The report names it in `partitions_taken_for_dropped`. `timelake upgrade` records what was dropped, too.
  Run one of the two before you change the retention: a dropped partition still isn't found if 0.7.0 has refreshed a
  rollup with the late readings, or if there are as many as were dropped. Without a `count(*)` in a rollup, a few can be
  enough: as many as the rollup has rows there, or as it counts values of a column that is often null.
- Maintenance dropped partitions before it refreshed the rollups, so rows that no refresh had seen yet were missing from
  the rollups for good. It now refreshes first. If a rollup can't be refreshed, the partitions whose rows it lacks stay,
  and the raw table grows until a refresh works; the error says which, and what to do.
- One rollup that couldn't be refreshed kept a table's other rollups from being refreshed, and lost the report of what
  the run did. Maintenance now goes on, and reports both (`Error::RollupNotRefreshed`, `timelake.RollupError` in Python
  with the `report`). After this error, a Python `Table` goes on from what the run committed; it stayed on the version
  from before the run. `timelake maintain` goes on with the other tables, and `timelake upgrade` no longer refreshes
  rollups. A listed name that is no rollup of the table any more is left alone. `DROP MATERIALIZED ROLLUP` now also
  drops a rollup from a newer release that this one can't refresh.
- After a rollback of a raw table, queries could count the rows it took out, from a rollup that wasn't refreshed before
  the snapshots in between expired, by default an hour later (#334). Rollbacks and expiry now record what was rolled
  back (`timelake.rolled-back`), so such a rollup isn't used until its next refresh, which computes it again.
- Rollups: after `timelake rollback` on a raw table, the next refresh computed its rollups again from scratch and deleted
  the buckets of partitions that the raw table's retention had dropped. Those buckets now stay (#307). If 0.7.0 or
  older dropped the partitions, let this version maintain the table once before you change its retention or roll it back:
  without that, they can still go.
- Rollups: after another program deleted or overwrote rows of a raw table, queries on it could still count the old rows,
  from its rollups, and a refresh left them there ([#374](https://github.com/polythings/timelake/issues/374)). Such a
  rollup isn't used now until its next refresh, which replaces the buckets of that time. `EXPLAIN` names the rollups that
  aren't used (`unused_rollups`), and so does `timelake info`. Expiry records which time was changed
  (`timelake.changed-rows`). Buckets stay if nothing tells whether their rows were deleted or dropped by retention, and
  `timelake info` on the rollup says up to which time. A delete that doesn't say who made it only counts as dropped by
  retention if a retention of Timelake 0.7.0 could have made it
  ([#763](https://github.com/polythings/timelake/issues/763)). For changes from before the upgrade, see the upgrade
  guide.
- Rollups: a refresh is one commit now, however many buckets it computes. One of more than about a million rows took
  several. If one stopped in between, or if two ran at the same time, and the raw table was rolled back, queries could
  count rows that were gone, and no later refresh took them out
  ([#405](https://github.com/polythings/timelake/issues/405)).
- Rollups: after another program renamed or swapped columns that a rollup names, queries got the values of the wrong
  column from it, and a refresh mixed two columns in one. Such a rollup is no longer used. Changing the names back is
  enough, unless Timelake 0.7.0 or older, or another program, wrote to the rollup or compacted the raw table in between.
  Until then, or until the rollup is created again, `REFRESH` and `maintain` fail with the column's name, and
  `timelake info` on the rollup shows the reason (#292).
- Rollups: after another program gave a column of the raw table a wider type, such as `long` for `int`, a refresh failed
  at the first value that only the wider type has. The rollup's column now gets the wider type, too.
- Rollups: after another program wrote to a rollup, as Spark's `rewrite_data_files` does, a refresh could replace buckets
  of dropped partitions with ones of late readings, and rows that a rollback had taken out of the raw table stayed. The
  next refresh now computes such a rollup again, but for the buckets of dropped partitions. That needs a rollup that this
  version created, and a raw table that no other program has compacted since. Otherwise nothing is deleted, and the
  rollup is out of use until it is rolled back to its version from before, or created again (#409).
- Rollups: if a raw table was dropped, and a new one created with its name, `REFRESH` on a rollup of the old table deleted
  all its rows. It now fails, and says to create the rollup again
  ([#427](https://github.com/polythings/timelake/issues/427)).
- Settings changed by a process with an older version of the table were checked against that version, and maintenance
  went by its retention. Both now go by the newest version.
- A lake that had loaded a table was never freed ([#341](https://github.com/polythings/timelake/issues/341)): its cache
  held the table, and the table held the lake. A process that opened a lake for each query or each event grew by the
  data each one had read, and kept 2 to 6 connections open for each. Dropping the lake and its tables now frees both. A
  table still works after the lake it came from is dropped.
- With `head-format=json`, a series whose latest value was NaN or infinity got null for it in queries for the latest rows,
  and the next append by another process wrote the null into the last-value index (#306). Such an index now stays out of
  a JSON head, and one in a head of 0.7.0 or older isn't used if it has nulls in a float column. An index that already has
  the null gets the right value with the series' next reading. Data files and other queries weren't affected.
- Queries failed with "not found" if the warehouse's path had a space, a letter such as `ü`, or a character such as `~`,
  `%`, `#`, or `[` in it, as iCloud's folder `com~apple~CloudDocs` has (#322). Writing, `latest()`, and compaction worked.
- The WebAssembly module in the TypeScript package contained folder names of the machine it was built on, as the places
  that error messages name. It has fixed names now.
- After another program changed the schema of a time-series table, every append to it failed with "input 0 has a
  different schema". Queries for the latest row of each series failed too if a column was added, dropped, or given a
  wider type. The last-value index still had the old columns; it is now read with the columns the table has, found by
  their Iceberg field ids. The copy of the index in the table head is read the same way: if two columns had swapped
  their names, queries for the latest rows could return each one's value under the other's name.
- **Data loss after another program swapped the names of two columns**
  ([#295](https://github.com/polythings/timelake/issues/295)). Timelake found the time column, the series key, and the
  insertion-time column by the names in the table's properties. If one of these names had gone to another column, an
  append could take readings of two devices for duplicates and keep one, without an error. This also happened with 0.7.0
  and older. The key columns are now found by their Iceberg field ids, so appends keep every reading, under the new
  names. New and upgraded tables store these ids (`timelake.key-field-ids`, table format 0.3.1, which 0.5 to 0.7 read
  and write too); for others they come from the table's first sort order. If a key column was dropped, or another program
  removed `series-key` or `time-column` or made them name other columns than the table was created with, queries,
  appends, compaction, and `timelake upgrade` stop with an error that says what to do. Queries went on with the names
  before, and left out readings of other devices as duplicates. Compaction removed other devices' readings of the same
  time before if `series-key` was missing. `timelake alter` and `Table.set_properties` can now set `series-key`,
  `time-column`, and `ingest-time-column`, only to the names that the same columns have now. **Upgrade every process
  that writes to a table whose key columns were renamed**: compaction by 0.7.0 or older removes readings that aren't
  duplicates there, also those that a newer version wrote.
- **Wrong values after another program renamed columns** ([#291](https://github.com/polythings/timelake/issues/291)).
  Queries found the columns of a data file by name. In files written before a rename the column was null, and after two
  columns had swapped names, each had the values of the other, without an error. Filters skipped files, row groups, and
  pages by the bounds of the wrong column. Queries now go by the Iceberg field ids in the file. A file without field ids
  is still read by name, and so are the fields of a struct if none of them has an id there. If a name in it
  has meant several columns or fields, queries that need one of these from it stop with an error that names the file and
  says what to do. 0.7.0 and older also go by name when they write. If a name of any
  column has gone to another column, their last-value index can lack series or have values in the wrong column, so
  queries find the newest rows in the data files. If it was the name of a key column, their data files can be sorted by
  the wrong column and hold copies of readings, so queries also sort each file and remove the copies. If it was the time
  column's, a copy can also lie in another time partition, so queries look for copies by the files' bounds
  ([#344](https://github.com/polythings/timelake/issues/344)). All of this takes longer, the sorting until `timelake
  maintain` has rewritten the files, each of them once.
  It also happens after `timelake alter` has set `series-key` or `time-column` back that another program had changed
  ([#342](https://github.com/polythings/timelake/issues/342)).
  The same goes for a table whose metadata has lost an old schema, whatever changed in it, since the names in it can't
  be checked any more. Some programs remove old schemas when they clean up.
- **Queries gave a field inside a map, or a large list, the values of another field**
  ([#371](https://github.com/polythings/timelake/issues/371)), also in 0.7.0. It happened where another program had
  dropped a field there and added a new one: in older files, the new field had the dropped one's values, without an
  error. The same in a file without field ids that has another field in the place of one of the table's. If a field was
  only added or only dropped there, queries of the column stopped with an error for each older file. Fields inside a
  column now go by their field ids at every depth, and one that a file lacks is null, also if it lacks them all, which
  was an error everywhere. Otherwise, queries were right for structs, and for lists that aren't large ones or of a fixed
  size. **0.7.0 and older also store the wrong values:** their last-value index and their compaction give the new field
  the dropped one's values, in structs, lists, and maps alike. Compacted files stay wrong. This version's compaction
  leaves files from before such a change as they are. **Upgrade every process that writes to such a table.**
- **Conditions on what is inside a struct were left out**, so that queries returned rows that don't meet them, without
  an error ([#377](https://github.com/polythings/timelake/issues/377)). It happened with `filter-pushdown` on, the
  default for local files, in each file whose struct has other fields than the table's, such as those from before a field
  was added. In 0.7.0 it concerned every condition on a field of the struct (`s['a'] >= 20`), and since DataFusion 55
  those on an entry of a map in it (`s['m']['k'] >= 20`). Until you have this version, turn `filter-pushdown` off for
  such tables.
- **An entry of a map inside a struct** (`s['m']['k']`) couldn't be read in most queries, also in 0.7.0: they stopped
  with "Column references column 's' at index …" (#377). `map_extract(s['m'], 'k')[1]` works there.
- **Values in the wrong column after compaction**, if another program had swapped the names of two columns, or dropped a
  column and added another with its name ([#291](https://github.com/polythings/timelake/issues/291)). Compaction read
  files by column name, so it put older values into the column that has the name now, without an error, and after a
  column was renamed or dropped it failed on every older file. Compaction, in the engine and in the writer for
  JavaScript, now finds a file's columns by their Iceberg field ids. A file that it can't match for certain, for example
  one without field ids in a table whose columns were swapped, stays as it is, and the files before and after it are
  merged on their own. **Upgrade every process that writes to such a table**: 0.7.0 and older go on putting values into
  the wrong column. Files that they compacted after the change stay wrong: `timelake rollback` to a snapshot from before
  that compaction brings the old files back, without the rows written since, until that snapshot expires.
- **Wrong rows from the TypeScript client on tables with a struct, list, or map column**
  ([#303](https://github.com/polythings/timelake/issues/303)), also in 0.7.0. `range()` and `bucket()` left out nested
  columns or parts of them, and columns whose name is also that of a field inside an earlier struct, without an error. A
  filter on such a column could miss rows. Nested columns now come whole, and `zodSource` gives them the type
  `z.unknown()`, not `z.string()`.
- **The TypeScript client finds columns by their Iceberg field ids**
  ([#287](https://github.com/polythings/timelake/issues/287)). After another program renamed a column, `range()` and
  `bucket()` left out its older values, and after two columns swapped their names, they returned each one's under the
  other's name. Now every value comes under the name its column has today, and `range({ series: 1 })` works on a table
  whose series key was renamed. If the key columns can't be told, queries stop with an error, and so does one that needs
  a column that a file without field ids doesn't tell. After the name of any column has gone to another one, or if the
  metadata has lost an old schema, `latest()` reads the data files, since 0.7.0 and older may have left series out of the
  last-value index or put values into the wrong column.
- TypeScript client: a query over a data file with its timestamps in milliseconds or nanoseconds, as other programs may
  write them, next to one in the table's microseconds stopped with "column … is … in one file and … in another"
  ([#368](https://github.com/polythings/timelake/issues/368)). The times are now in the table's unit, as in SQL: digits
  that it can't hold are cut off, and a time out of its range is an error. A file that lacks a column no longer stops a
  query, whatever type the column has in other files.
- TypeScript client: `range()` and `latest()` stopped with "Only UTF8 keys supported by JSON MapArray Writer" on a map
  whose keys aren't text ([#372](https://github.com/polythings/timelake/issues/372)). They return it as an object with
  the keys as text, `{ "0": 1.5 }`.
- **The TypeScript client returns a column that a file lacks as null**, where the row didn't have it before, for example
  in readings from before the column was added. In a Zod schema of your own, such a column needs `.nullable()`;
  `.optional()` alone refuses the null. `zodSource` writes `.nullable()` already.
- `timelake maintain` expires snapshots and deletes unused files also when a step before that fails, such as refreshing a
  rollup. It returned the error first, so such a table kept every snapshot.
- `column IN (…)` with more than 20 values lost rows if a data file had its columns in another order than the table, as
  files of another engine can, and files from before a column in front of this one was dropped: row groups and pages were
  skipped by the bounds of the column at that position (#304).
- **Duplicates after another program changed a table's sort order**
  ([#305](https://github.com/polythings/timelake/issues/305)). Timelake took a data file as sorted by the key if the file
  named the table's default sort order. Another program can make that a different one, such as the time alone, and write
  files in it. Queries and compaction then merged files that weren't in order, which left duplicates in answers and in
  the files that compaction wrote. 0.7.0 and older do the same. A file now counts as sorted only if the order it names
  is by the key, and if Timelake wrote it by these columns, as its footer says. That also covers a file that 0.7.0 wrote
  while another program had `timelake.series-key` set to another column, and set it back since. Any other file is sorted
  when it is read, until `timelake maintain` has rewritten it, which also removes the duplicates that an older version
  left. For a table whose default sort order was changed, those are all files of 0.7.0 and older; appends don't rewrite
  them. Files that Timelake writes name the key's order, not the table's default.
- **An older copy of a reading instead of the newer one, from files of another engine.** An Iceberg sort order has the
  series and the time, not the insertion time, so an engine that sorts by it can write the newer copy first. Iceberg's
  Spark writer has named the table's sort order since 1.11. Queries returned both copies, or the older one, and
  compaction could remove the newer one for good. Such files are now sorted before they are merged. One that lies alone
  in its partition stays as it is, and queries remove its copies each time
  ([#305](https://github.com/polythings/timelake/issues/305)).
- Data files say in their Parquet footers whether they have one row per key (`timelake.one-row-per-key`). If another
  program switched `timelake.dedup` off and on again, queries remove the copies in the files that were written in between.
  This doesn't cover files that 0.7.0 and older wrote ([#360](https://github.com/polythings/timelake/issues/360)).
- With `timelake.read_dedup_strategy = 'keys-first'`, queries left out readings that a data file holds more than once,
  every copy of them. Files that Timelake wrote don't, but those of another engine can. The strategy now tells copies
  apart by their row in the file, and files that aren't sorted by the key are read with `merge`.
- Of a reading that a data file of another program holds more than once, a query returned any copy, while compaction kept
  the last one. Queries now return the last one too ([#315](https://github.com/polythings/timelake/issues/315)).
- The sort order in the Parquet footers that Timelake writes named the wrong columns if a struct, list, or map column came
  before a key column. New files name the right ones. No version of Timelake read them.
- **Data loss with a writer that fell behind** ([#256](https://github.com/polythings/timelake/issues/256)). A writer that
  held a table's version while others committed and expiry deleted the metadata of the version after it created that
  version again, reported success, and went on beside the table: rows it reported as written were not in it, and its
  maintenance deleted files the table uses. Every commit, from Rust, Python, the CLI, and JavaScript, is now checked
  against the metadata files listed after its write, before it is reported or anything is deleted; a writer that fell
  behind retries on the newest version. A commit takes one more HEAD, LIST, and round trip. **Upgrade every process that
  writes a table:** Timelake 0.7.0 and older don't check, and can still do this to a table that newer versions write
  too.
- **A handle to a table that was dropped and created again** wrote the old table's metadata over the new one, which made
  it unreadable, or added its rows to the new table, depending on how many versions that had. Writing through such a
  handle is now always an error that says so, and leaves the new table as it is. After `refresh()`, or with a new
  handle, writing works. Writing to a dropped table is a "not found" error and leaves no file behind.
- **A table created under the name of a dropped one** could be hidden or damaged by what processes still did to the old
  one: a late version hint or head made it unreadable
  ([#277](https://github.com/polythings/timelake/issues/277)), an append during the drop came back in the new table, or
  was reported as done and deleted ([#51](https://github.com/polythings/timelake/issues/51)), and late deletes removed
  its versions ([#274](https://github.com/polythings/timelake/issues/274)). `drop_table` now leaves a marker as the
  table's last version, and the version hint: two small files. The next table goes on from the marker's number instead
  of starting at version 1 again, so nothing of the old table is ever above it. A drop that was cut short is finished
  by the next one. As before, `drop_table` drops the table that has the name when it is called: if another process has
  created a new one since, repeating the drop deletes that one. The errors say so. If the new one is there before the
  files of the old one were deleted, they stay beside it, and the drop is an error. **If you write to a table from
  several processes, or read the lake from them, upgrade all of them before you drop it.** With Timelake 0.7.0 beside
  newer versions:
  - `SHOW TABLES` and queries on `information_schema` fail in 0.7.0 for the whole lake as long as there is a name whose
    table a newer version dropped, and its `tables()` lists that name.
  - `create_table` by 0.7.0 fails with "already exists" for a table that a newer version dropped. Create the table with
    the newer version, or delete the directory of the dropped one by hand first, once no process uses it.
  - A process with 0.7.0 that has the old table open adds what it writes to the new one, if it held the newest version,
    or reports it as written though it is lost.
  - A table dropped by 0.7.0, by another engine, or by deleting its files has no marker. A file that a process still
    writes for it can then hide the new table, or stop it from committing. The error names the file to delete. A late
    head can make queries fail because of missing files, or readers that don't list the files read the old table, until
    the new table's next commit (#397). And the snapshot expiry of a process with 0.7.0 that has the old table open can
    delete all metadata files of the new one: stop such processes before you create the table again.
- A table that several `TableWriter`s write to, or one that is opened for each append, as in a function, had no head most
  of the time, or an outdated one, which made each first query slower. Readers over plain HTTPS and in browsers could even
  take an outdated head for the newest version if the versions after it had expired. A writer that finds no head of the
  newest version now writes one with its commit. It reads what was added since the outdated head, or all manifests if
  there is none, up to the new table setting `head-read-bytes` (4 MiB; `0` reads nothing) (#428).
- A metadata file above the newest version that can't be read is an error that names it.
- `create_table` could say "already exists" of the table that it had just created, if the store client sent the write
  twice. It reads the file back now. If a table is there without its version hint, as after a create that crashed, it
  writes the hint before it says that the table exists.
- **A commit whose metadata write was refused or failed, though it had landed,** could be taken for lost if other
  writers committed and expired before the writer looked: its files were deleted, or its rows added twice. The store's
  client no longer repeats this write after a server error; the writer does, after it has looked for its file. It sends
  none later than 3 minutes after the first, as before.
- **A commit whose metadata write arrived twice** was also taken for lost if other writers had built on it, expiry had
  deleted that version and its snapshot, and another writer as far behind had put its own file under the number, all
  before the first one looked ([#518](https://github.com/polythings/timelake/issues/518)). Its files were then deleted
  while the table used them: queries failed with a missing file, and what a compaction had merged was gone. An append
  also wrote its rows a second time. The writer now goes by sequence numbers, which a table gives only once, and by the
  version after its own. If neither tells, the commit ends in "commit outcome unknown", and nothing is deleted. That can
  also happen now to a writer that was idle while an expiry was cut short halfway through its deletes.
- A commit whose metadata write timed out, or lost its connection, ended in "commit outcome unknown" at once. If the file
  isn't there, the write is now sent again, for up to 30 seconds. The JavaScript writer sends it up to 5 times after any
  error, which adds up to 1.5 seconds of waiting. A `Store` of your own for the JavaScript writer must not repeat
  `putIfAbsent` itself (the AWS SDK does by default).
- The error "commit outcome unknown", its documentation, and that of batch ids say what to do: repeat an append with the
  same batch id. Before repeating a rollback, look whether the first one went through: a second rollback takes out what
  others appended after the first. After this error, a Python `Table` goes on from the newest version.
- A process that had a table open and was idle while others committed and expired kept reading its old version. It now
  finds the newest one, as it does a table that was dropped and created again.
- `create_table` could succeed over an existing table that had lost its version hint, and its version 1 to expiry.
- With many commits a minute, snapshots beyond `max-snapshots` expired within minutes and their files were deleted at
  once, so a query still running on one failed with missing files. Files now stay for `expired-file-retention` after
  they were replaced; storage holds up to an hour more of replaced files by default.
- An expiry cut short after its commit left files nothing would ever delete. It now writes down what it is going to
  delete before it commits, and a later run finishes the work.
- One file that could not be deleted, such as one another engine added from another bucket, kept an expiry from deleting
  the rest. Files elsewhere are now left alone and reported as `objects_outside`; after another failure the run goes on
  and returns the error at the end.
- A URI in a bucket whose name starts with the lake's (`s3://lake-2/…` for `s3://lake`) was taken for an object of the
  lake.
- Expiry by a writer whose version of the table was outdated could delete files the table still uses. It now checks what
  the newest version uses right before it deletes, and reports what it kept for that reason as `objects_kept`. If it
  can't tell, it deletes nothing. ([#256](https://github.com/polythings/timelake/issues/256))
- **A table created right after a drop could lose all its metadata.** An expiry that was still running when another
  process dropped the table and created it again deleted old metadata files by their number, and those of the new table
  have the same ones, so every process then got "table not found". Expiry now makes sure that the files are its own
  table's, and that the table is still there, before it deletes any.
  ([#293](https://github.com/polythings/timelake/issues/293))
- On GCS and local disk, an expiry in which one of several deletions failed could leave a gap in the table's versions.
  A process that still had the version before the gap open then went on reading old data until the next expiry. The
  versions that stay now have no gap there.
  ([#313](https://github.com/polythings/timelake/issues/313))
- Queries lost rows with NaN in a float column when a file, a row group, or a page was skipped by its bounds, which leave
  NaN out: `WHERE value > 7`, `value <> 5`, `value = 'NaN'`, and sorts with a limit could miss them, depending on how the
  data was spread over files. A file that has NaN in a column, or whose manifest doesn't count them, is no longer skipped
  by that column. With a float series key, two copies of a row whose key is NaN are now recognised when their files' key
  ranges don't overlap (#284).
- Timelake's writers counted no NaN in tables with a struct, list, or map column, among them the rollups that keep
  aggregate states. They now do. In files that 0.7.0 and older wrote to such tables, no float column skips anything, so
  filters on one read more: on S3, a filter that had left one of 30 files to read went from 266 to 441 ms the first time,
  and from 8 to 21 ms after that. This ends for a file when compaction writes it again, which it does with small files,
  not with those that have reached their size (#284).
- `GROUP BY`, `DISTINCT`, and window functions returned a group twice if a table's series key has a float column that holds
  both `0.0` and `-0.0` (#302). SQL takes the two for equal, but the files are in the order of their bits, so a group's rows
  weren't next to each other as the plan assumed. Such a query on a float key now sorts or hashes its rows, which takes
  longer.
- A query that filters such a float for zero (`level = 0`) could return several copies of a reading if a data file wasn't
  sorted by the key, as those of other programs ([#343](https://github.com/polythings/timelake/issues/343)).
- A query failed on a data file of another engine that has Parquet offset indexes for only some columns, once its footer
  came from the head or from the lake's cache. The indexes the reader drops are left out of the copy.
- A lake at an Azure URL that names the container before the account
  (`abfss://container@account.dfs.core.windows.net/…`) couldn't read or write anything: every path failed with "is not
  under".
- A commit from JavaScript by a writer whose clock is behind the table's last update is dated at that update, so the
  snapshot log stays in time order; iceberg-rust refused to load such a table.
- A table with the property `read-dedup = false` was still answered from its rollups, which count each reading once,
  so its `GROUP BY time_bucket(…)` queries could differ from reading the table. Only a session's
  `SET timelake.read_dedup = false` stopped routing; the table's property now does too.
- `SET timelake.rollup_routing = true` didn't route a table whose `rollup-routing` property is off. The session's value
  now overrides the table's, as for every other setting.
- Snapshot expiry from the TypeScript writer retried at once and without end while other writers kept committing first.
  It waits between attempts and gives up after 10, as commits do.
- Snapshot expiry in the engine stopped with an error when a manifest only expired snapshots used was already gone (an
  earlier expiry was interrupted). It skips it now, as the TypeScript writer did; a missing manifest of a snapshot it
  keeps still stops it.
- The TypeScript client and `TableWriter` let every manifest entry without a sequence number take its manifest's,
  where Iceberg gives it only to files the manifest's snapshot added. Such an entry from another writer now counts as
  the oldest data, as in the engine, so of two rows with the same key and time the newer write wins in both.
- Two appends at once through one TypeScript `TableWriter`, or one Python `Table` from two threads, could leave the
  handle on the older of the two versions when they finished out of order. A handle now only moves forward.
- The TypeScript client's `latest` on a table without a last-value index could return an older write of a reading
  rewritten at the same time: it read files newest first, and the last one read won. Files are now planned oldest data
  first, so the newer write wins, as in the engine.
- The TypeScript client failed to return rows or latest values from files with different columns (written before a
  column was added, or by another writer), or with a column at a narrower type (`int` before it became `long`). Rows
  now have every column of the table, with nulls where a file lacks it.
- Benchmarks: on Linux, an outgoing connection could hold one of the benchmark's ports by chance, and the S3 proxy didn't
  start. CI and the runs on AWS reserve these ports now, and if a proxy can't start, they stop with its message
  (`run_aws.sh` waited without end).
- The TypeScript client ignored a series filter or time column the table doesn't have (a typo such as `tags_Id`) and
  returned every row; such a query is now an error naming the column. A file written before a filtered column was
  added has no rows matching the filter, rather than all of them.
- A time column whose name isn't a valid Avro name, such as `event-time`, gave the table a partition field
  (`event-time_day`) that manifests can't hold: reading them without the head failed, and the TypeScript client
  couldn't commit at all. New tables name it as Iceberg's Avro encoding does (`event_x2Dtime_day`), and the TypeScript
  client writes any partition name, with the field id the partition spec gives it. Existing tables with such a
  column need recreating: neither 0.7.0 nor this version can maintain them, or read them once they have no head.
- On a table with delete files (row-level deletes another engine such as Spark or Trino wrote), the TypeScript
  client's reads skipped them, so deleted rows came back, and its commits wrote their manifests back as data
  manifests. Both are now an error naming the delete file.
- Snapshot expiry removed branches and tags that another engine had made on old snapshots, and deleted the files only
  they used. A snapshot a branch or tag points at is now never expired.
- A `max-snapshots` or `min-snapshots` near 2^64 overflowed the check for inline snapshot expiry after an append, and
  a `target-file-size-bytes` near 2^63 the compaction plan: a crash in debug builds, a wrong decision in release ones.
- Data files recorded the bounds of a decimal column wider than 18 digits as 16 padded bytes; the Iceberg spec asks
  for the fewest bytes that hold the value, as Timelake already wrote narrower decimals.
- A `write.parquet.compression-level` that isn't a level of the codec (`high`, or a negative level for `gzip` or
  `brotli`) was ignored, and files were written at the default level. Setting one is now an error, and writing to a
  table that has one fails, naming the property.
- A setting given twice in one call under its two spellings (`timelake.read-dedup` and `timelake.read_dedup`) kept
  either value, at random. It is now an error.
- `timelake.row-group-rows=0` was accepted and then crashed every write; `timelake.target-file-size-bytes` and
  `timelake.data-page-rows` took 0 too. All three must now be positive.
- The WebAssembly reader compared the row-group statistics of a decimal column, stored unscaled (1.5 as 15), with a
  query's values, so a filter on `1.5` skipped the rows holding it. Statistics of decimals, unsigned integers and other
  types it can't compare are no longer used to skip row groups.
- The WebAssembly reader read the file bounds of a `timestamp_ns` column in a table's head as microseconds, so a
  time range skipped files that held matching rows. It scales them as it does a manifest's.
- Compaction from the TypeScript client dropped the table's last-value index: later appends didn't rebuild it, so
  `latest` queries read every file from then on. Compaction and retention now keep it, as the engine's do.
- Appending nanosecond timestamps to a microsecond column (or a `date64` with a time of day to a date column)
  truncated them, so two distinct times could become one row. Converting to a coarser unit is now checked like other
  conversions: a value it would change is an error. A supplied `_ingest_ts` that doesn't parse is an error too; it was
  replaced with the time of the append.
- The CLI prints a failed query's error once: DataFusion's errors repeat their cause, and each was printed again.
- Signal functions (`time_weighted_mean`, `integral`, `counter_diff`, `counter_rate`, and those for gaps and stuck
  sensors) failed with "runs that overlap in time" on a table with fewer files than the machine has cores, such as one
  small file ([#499](https://github.com/polythings/timelake/issues/499)), with a filter on few series if files had to be
  deduplicated on read, on a table without a series key that has to be, and on readings from a `DISTINCT`, a `GROUP BY`,
  a window, a `UNION ALL`, a join, or a table that isn't Timelake's
  ([#459](https://github.com/polythings/timelake/issues/459)). Rows that don't come in the order of their time are now
  sorted first; `EXPLAIN` shows it. Queries of one table that worked before are planned as they were. A `UNION ALL` of
  large tables that have no series in common worked too, and is sorted now, since the plan doesn't tell whether they do:
  over 86 million readings, 1.7 s and 2.7 GB instead of 0.5 s and 0.4 GB. The setting `series-order` = `segments` sorts
  nothing, as before ([#516](https://github.com/polythings/timelake/issues/516)).
- `time_weighted_mean` over a span of several files per scan partition, such as a month of daily files grouped by
  tag, failed with "runs that overlap in time": each partition now reads a stretch of time, kept to its files. Files
  that need merging are merged with the files of the time they span, not with the whole table.
- The TypeScript client's `TableWriter` trims trailing slashes from the warehouse in linear time; the regular
  expression it used took quadratic time on a string with many slashes.
- The TypeScript client's `TableWriter` writes `bigint` values beyond 2^53 exactly; it rounded them to the nearest
  float. Where `JSON.rawJSON` is missing (runtimes before ES2025), such a value is an error.
- Settings given at creation by their short names (`--prop retention=90d`, `properties={"read-dedup": "false"}`) were
  stored under that name and ignored. They are now read as `alter` reads them, and an unknown setting is an error.
  A table that 0.7.0 or older created this way still doesn't have the setting, a retention for example, and nothing says
  so ([#415](https://github.com/polythings/timelake/issues/415)). Set it with `timelake alter`.
- `timelake info` showed a retention shorter than a day as `0d`. It shows the duration as set (`12h`), and the JSON's
  `retention_days` is now `retention`, the same string.
- Python: `Lake(storage_options=…, settings=…)`, `create_table(properties=…)` and `set_properties` take any mapping, as
  the type stubs say; they raised `TypeError` for anything but a `dict`.
- The WebAssembly module grew every vector and string by copying it into a new block: its memory-counting allocator
  left out `realloc`, so the system allocator's growth in place went unused.
- The WebAssembly reader (the TypeScript client) treated every time column as microseconds: on a `timestamp_ns` column,
  or a Parquet file with millisecond times, time ranges, buckets and pruning gave wrong results without an error.
- One row with a time far in the future, from a device with a wrong clock, made each append rewrite the whole partition
  that it wrote to ([#531](https://github.com/polythings/timelake/issues/531)). `compact-cold-after` took the time of that
  row for how far the data had come, so every partition counted as done. Now rows from the future count as rows of now.
- A failed write from the TypeScript client (or its compaction) left the multipart upload it had started open, and
  the files it had already finished in the table's directory; S3 and R2 keep and bill such parts. It now aborts the
  upload and deletes the files.
- A commit whose metadata write landed but reported a failure (a retried request that got "already exists", or a
  timeout) was taken as lost or failed, and its cleanup deleted the manifests (and for an append, the data files)
  the committed version uses, leaving the table pointing at missing files. The writer now reads the version back: its
  own metadata there is the commit. When that can't be told, the commit fails with "commit outcome unknown" and
  deletes nothing. Timelake also no longer commits metadata it couldn't load itself.
- Snapshot expiry treated a kept snapshot whose manifest list was missing as using no files, and deleted every file it
  shared with the expired snapshots. It now reads what the kept snapshots use before changing anything, and stops with
  an error that names the broken snapshot.
- Benchmarks: ingest request counts and costs cover only the writes; they included the checkpoint queries and the
  live probes, which now go through an uncounted proxy listener (`-listen-uncounted`). Ingest seconds no longer
  include deleting the previous run's tables, and every S3 run sets and records the proxy's latency and throughput
  cap instead of keeping the last run's.
- Benchmarks: concurrent dashboard clients start together once all have opened their readers, so queries per second
  counts clients that overlap. A/B reader settings apply to probes and dashboard clients too, not only the measured
  queries.
- Benchmarks: every query was timed too long but those of Timelake's command line, which favoured Timelake: the time
  included a check of the answer, and in many first runs the loading of a Python library. The clock now covers sending a
  query and taking its whole answer, for every reader, and the published times up to then are marked (#560).
- Benchmarks: InfluxDB is asked over Arrow Flight. Over HTTP, some of its queries now and then got no answer. The
  published runs in which that may have made a query run into the time limit are marked (#560).
- Benchmarks: `timebench export` writes all rows of one of 100 customers to Parquet and CSV, with the customer in the
  series key, as an ordinary column, or with a table of its own, while appends and queries go on (#612).
- Benchmarks: if a query runs into the time limit, the run records what InfluxDB's server says of it: still running, or
  ended after how long. A client that hangs no longer looks like a slow server. The other servers follow (#581).
- Benchmarks: ClickHouse's answer to TSBS IoT `avg-daily-driving-session` is right; the query relied on `lead` giving
  NULL at a series' edge, which ClickHouse doesn't. QuestDB commits reuse one client instead of connecting each time.
  S3 Tables maintenance that never compacted is an error, not ok. Lance's maintenance on the local S3 target goes
  through the counting proxy like every other system's (`BENCH_LANCE_DIRECT`, which sent it around the proxy, is gone).
- With read deduplication off, `ORDER BY` the series key and time could return the rows of a file another engine wrote
  unsorted in the file's order. Such files are now sorted.
- A `column IN (…)` list of more than 20 values with `NaN` among them could skip the parts of a file holding `NaN`
  rows. Such lists no longer prune.
- `time_buckets`, `gap_count`, `gap_seconds` and the flatline aggregates overflowed (a panic in debug builds, wrong
  buckets otherwise) on intervals or timestamps beyond the microsecond range, such as `INTERVAL '200000000 days'`.
  They are now an error.
- With `SET timelake.rollup_routing = false`, planning a query still loaded the table's rollups, a few requests each,
  and so did every `CREATE MATERIALIZED ROLLUP`. They no longer do.
- `CREATE EXTERNAL TABLE IF NOT EXISTS` naming an existing lake table failed instead of doing nothing, and the
  DataFusion context's `table_exist` was false for tables until an `information_schema` query had listed the lake. It
  now also knows the tables the process has created or read.
- A latest-row query written `WHERE code = 1 AND rn = 1` (another column compared with 1 before `rn`) read every row
  instead of the last-value index.
- **The newest rows with a condition came back too few, or not at all, on object storage**
  ([#416](https://github.com/polythings/timelake/issues/416)). In 0.7.0, `WHERE … ORDER BY time DESC LIMIT k` stopped
  after the newest time partitions once they had `k` rows, whether these met the condition or not. It happened with
  `filter-pushdown` off, which is the default on object storage, and if the bounds of the files don't rule the condition
  out. So the last 10 readings of a device that has stopped sending could be none, without an error. Each partition's
  rows are now filtered before they count. Until you have this version, turn `newest-first` off
  (`timelake alter iot.readings --set newest-first=false`).
- A failed append or compaction could leave multipart uploads open on object storage, billed until a lifecycle rule
  removes them: the upload of the file being written, those of the other partitions' files, and uploads cut off when
  another one failed. They are now aborted, or run to their end and deleted. (A part that fails only once the file is
  finished can still leave its upload open: object_store gives no way to abort it.)
- A stray file in the disk cache's directory (such as macOS's `.DS_Store`), or an object directory removed while a
  sweep ran, stopped every sweep, so the disk cache grew past its budget. Sweeps now pass over such entries.
- A read cut short (a `LIMIT`, a timeout) could leave the block cache's GETs half done: the cache, and the store under
  it, then stayed in memory for good, and a later read resumed the stale request. Each fetch now runs to its end on
  its own, and another read can't miss both the fetch and its blocks.
- Through the block cache, a missing object was a generic error, so snapshot expiry failed instead of passing over a
  manifest list another process had already deleted. It is `NotFound` again.
- Changing settings, `rollback` and snapshot expiry retried without limit or pause when another writer kept publishing
  first (or a store kept reporting the version as taken). They now back off and give up with a conflict error after 10
  attempts, as commits do.
- A table with `head-format = none` sent a DELETE of its head after every commit. Each process now deletes it once.
- The disk cache keyed S3 objects by the endpoint only when it was given in a few option names, not when it came from
  `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3` or as `endpoint_url`: two endpoints with the same bucket name could then
  share cached blocks. The endpoint now comes from the same place as the store's own.
- The engine (and so the CLI and Python) read the delete files of a table another engine had written row-level deletes
  to as data, so deleted rows came back, and its commits and compaction would carry them on. Reads and writes of such
  a table are now an error naming the delete file, as in the TypeScript client.
- **`timelake import` and `append` lost corrections, and rows of a load that was started again**
  ([#456](https://github.com/polythings/timelake/issues/456)). A file over 10 MB, and the files of a folder, were read in
  pieces at once, and appended as they came. Of two rows with the same series and time, the older one could win. A load
  cut short and started again under its `--batch-id` skipped commits that had other rows than its own. Files are now
  read in the order in which they're given, those of a folder or a pattern by name, and each from start to end. Every
  commit with a `--batch-id` says which rows of the load it has, and if they aren't the same, the load stops with an
  error. The table knows them for as long as it knows the id. A load that an older version began stops with that error,
  too: start it again under a new id. A folder's subfolders aren't loaded, as before, but the command now says so.
- **CSV files: values that `timelake import` and `append` changed without an error**
  ([#454](https://github.com/polythings/timelake/issues/454)). Each column's type was guessed from the first 1,000 rows,
  also if the table or `--schema` had it: `0012` became 12, fractions of a second were cut off if the first rows had
  none, and `1200.5` failed after 1,000 whole numbers. The columns of the table now count, and are found by the header of
  each file; a pattern read all files with the first one's. A value that would change is an error with the file, the row,
  and the column. If `import` creates the table, numbers that begin with a zero are text, as is each column of the
  series key that has anything but whole numbers (`12E4` became 120000). The table is created with the first commit, so
  that a file with an error leaves none behind. Rust API: `Lake::new_table` returns the columns and
  the contract that a new table would have.
- `timelake import` and `append` failed on a file whose extension isn't lower case (`data.CSV`). Any case works.
- `timelake sql` printed nothing for an empty result with `--format csv` and `++` as a table; both now show the
  result's columns. A statement without columns (`SET`) prints nothing.
- The CLI's error messages could leave out a cause whose text appeared inside an earlier message. Only a cause the
  message before it ends with (DataFusion's repeats) is left out.
- `timelake sql --set read_dedup=false` failed: the name needed its `timelake.` prefix. A name without a prefix is now
  a Timelake setting, as in Python.
- `timelake info --json` gives `format_version` as a number (`2`, as the TypeScript client's `info()` does), not
  `"V2"`, and the text output shows snapshot times in UTC, marked `Z`. `timelake maintain --help` describes
  `--no-compact`, `--no-retention` and `--no-expire`.
- `--chunk` and `--retention` of `timelake create` and `import` are checked when the arguments are parsed, with the
  usage message, before any file is read.
- Python: `repr(Lake(...))` quotes the location as Python's `repr` does (`Lake('…')`), not with Rust's double quotes.
- TypeScript client: a table handle many commits behind reads the newest version. It moved forward at most two
  versions per query and took that for current; it now probes forward (doubling, then halving the step) until a
  version is missing.
- TypeScript client: a handle behind the metadata files maintenance deleted reads the newest version. It kept
  answering from its old version.
- TypeScript client: public S3 and CloudFront buckets that answer `403` for a missing key work. Every query after
  `cacheMs` failed on the check for a newer version.
- TypeScript client: a query whose request fails frees the Parquet files it already opened.
- TypeScript client: `lake.tables()` checks that `timelake-tables.json` is a list of names.
- TypeScript client: `zodSource` names a table such as `status` `Status`, not `Statu`.
- `scripts/serve-range.mjs` answers a malformed path with 400 instead of crashing, ends a response whose file can't
  be read, serves the whole file for a suffix range longer than it (`bytes=-500` of 100 bytes), and ignores
  `bytes=-`. The website's lab route reads suffix ranges too.
- The website's benchmark pages show sizes in decimal units throughout: a megabyte is 1,000,000 bytes, as the labels
  say. The per-system storage column divided by 1,024, so it showed the same bytes as about 5% fewer MB than elsewhere.
- The website shows a time just under a second as "1.00 s" instead of "1000 ms", and likewise at the other unit
  boundaries.
- S3 directory buckets (S3 Express One Zone): appends, queries, and maintenance failed there, because these buckets only
  list whole directories, and Timelake asked for the files whose names start with `metadata/v`. It now lists all of
  `metadata/` in buckets whose names end in `--x-s3` or `--xa-s3`, which takes one request per 1,000 files. The storage
  option `timelake_list_prefix` (`name` or `directory`) chooses it for other stores. Tested by hand on S3 Express One
  Zone, with six writers at once ([#451](https://github.com/polythings/timelake/issues/451)).
- The website draws a system it has no color for in gray, listed after the known ones, instead of in S3 Tables' color
  and first.
- On the website's benchmark pages, closing a query's results on a narrow screen and then widening the window no longer
  leaves the results pane empty, and a ranking whose values are all zero draws its bars instead of failing.
- Resizing the website's window redraws the requests chart's dots instead of stretching them.
- Benchmarks: maintenance request counts and costs cover only the maintenance itself; they included reading the
  tables' state and sizes afterwards (all metadata for Iceberg, a listing for Timelake, manifests for S3 Tables).
  Saving the state for the live probes is no longer counted as ingest either.
- Benchmarks: ingest seconds leave out reading the workload's data from its files (the initial rows and each
  arrival). With `--pace`, the next arrival is read while waiting for its time, and there is no wait after the last
  one.
- The table head that `TableWriter` writes from JavaScript could be read by nothing, so queries of such a table loaded
  its metadata file and manifests instead: right answers, with 16 requests instead of 7 for a table with 5 files. Arrow
  59 writes a wrong length in front of compressed data on WebAssembly. The next append with this version leaves a head
  that every version can read (#327).
- Benchmarks: a `--reuse` run starts each database server and records its versions, and skips a query at later
  checkpoints once it timed out, as a full run does.
- Benchmarks: `timebench report` shows only the costs the run priced; it showed S3 Standard storage prices for
  database servers, S3 Tables and the reference.
- Benchmarks: each TSBS IoT arrival holds the same time window of readings and diagnostics; they were paired by
  position, so a window missing from one table shifted the rest.
- Benchmarks: concurrent dashboards' queries per second count the queries that finished within the measured seconds,
  not the last one each client started before the end.
- Benchmarks: answer checks sum `Date64` columns as the Timelake CLI does, plain Parquet files are split into days
  correctly for any timestamp unit, and QuestDB maintenance closes the connection ingest left open.
- Benchmarks: the S3 proxy in front of a local object store counts a PUT with `Expect: 100-continue` once and adds
  its latency once; the interim `100 Continue` response made it count the request twice.
- Benchmarks: a system missing a setting (such as `BENCH_TIMESCALEDB_DSN` or S3 Tables' `BENCH_TABLE_BUCKET_ARN`)
  fails its own ingest and the run goes on; it stopped the whole profile and left the run file without its end. A
  database server is stopped even when reading its version fails.
- `maintain` on a table that others had written to since it was opened planned on the old version, and failed once other
  maintenance had replaced the files. It now begins with the newest version. If another process replaces files during the
  run, it goes on with what is left, and raises a conflict only after four tries. A byte limit is for all tries
  together, and `bytes_rewritten` counts them all (#337).
- Retention went by the time partitions of the files alone, and could drop readings that were still within it: 0.7.0 and
  older chose the partition by the name of the time column, which another program can have given to another column. A
  file with such readings now stays until they are past the retention too (#347).
- Compaction could give a reading that was written twice its earlier value back, for good. In 0.7.0 and older this can
  happen to tables without the insertion time (`ingest_time=False`), and to rows that another engine wrote, if one
  commit put several files into a partition and compaction merged only some of them with older files. A commit's files
  are now merged with older ones all together or not at all (#362). `timelake rollback` to a snapshot from before the
  compaction brings the later values back, without what was appended since, while that snapshot exists (by default an
  hour).
- Compaction with a byte limit, as the TypeScript writer runs it after appends, could rewrite the same files each time
  and get nowhere. That needed a partition with more than 24 files, one of which another program had written unsorted
  (#359).
- `timelake::flush()` waits for the writes in the background that were started before it. It also waited for those of
  commits that came later, and had no end in a program that commits all the time.

### Changed

- **Breaking:** `AT TIME ZONE` changes the kind of time, as in PostgreSQL and DuckDB
  ([#193](https://github.com/polythings/timelake/issues/193)). Before, it only said in which zone a time is shown. The same query
  can give other rows without an error, so look at each that uses it. For a `time` with a zone, as in most tables:

  | | Before | Now |
  |---|---|---|
  | `time AT TIME ZONE 'Europe/Berlin'` at 12:00 UTC in July | `2026-07-01T14:00:00+02:00` | `2026-07-01T14:00:00`, without a zone |
  | `time_bucket(INTERVAL '1 day', time AT TIME ZONE 'Europe/Berlin')` | days of UTC | days of Berlin |
  | `date_trunc('day', time AT TIME ZONE 'Europe/Berlin')` | the instant at which the local day begins | its date at `00:00:00`, without a zone |
  | `time AT TIME ZONE 'Europe/Berlin' < '2026-07-01T00:00:00Z'` | compares instants | compares the local time with `00:00:00` |
  | `time AT TIME ZONE 'UTC' AT TIME ZONE 'Europe/Berlin'` | the time in Berlin | an instant that is wrong by the offset: leave out the first step |

  A time without a zone is UTC. For its local time, write `time AT TIME ZONE 'UTC' AT TIME ZONE 'Europe/Berlin'`, as before.
  With one step, `time AT TIME ZONE 'Europe/Berlin'` takes it for the local time there and gives the instant, and buckets of that
  work now instead of ending with an error. To show a time in a zone as before, write
  `arrow_cast(time, 'Timestamp(Microsecond, Some("Europe/Berlin"))')`. For the instant at which a local day begins, write
  `date_trunc('day', time AT TIME ZONE 'Europe/Berlin') AT TIME ZONE 'Europe/Berlin'`.
- The engine uses DataFusion 56 and Arrow 60 ([#193](https://github.com/polythings/timelake/issues/193)). Programs that use the
  Rust crate have to use these versions, too. What changes in queries:
  - `value IN (0, 2, 3, 4)` finds `-0.0`, as `value = 0` does.
  - `min` and `max` of each group are right with `NaN` among the values: `max` is `NaN`, and `min` the least number. They could
    be any of the numbers, without an error. Rollups keep what they have stored until a bucket is computed again
    ([#830](https://github.com/polythings/timelake/issues/830)).
  - `a IS DISTINCT FROM b OR c` is `(a IS DISTINCT FROM b) OR c`. It was `a IS DISTINCT FROM (b OR c)`, so a query could give
    wrong rows without an error ([#810](https://github.com/polythings/timelake/issues/810)).
  - A named window in brackets counts: `OVER (w ORDER BY time)` left out what `w` says, without an error
    ([#816](https://github.com/polythings/timelake/issues/816)).
  - `IN (SELECT …)` can be among the columns of a query, and so can every `EXISTS` that refers to the outer query.
  - `CREATE EXTERNAL TABLE … STORED AS PARQUET` no longer believes a file that says it is sorted. If it wasn't,
    its rows could come in the wrong order without an error. DataFusion's own `register_parquet` still believes it.
- Files on Google Cloud Storage are deleted in requests of up to 100.
- Decimals with more than 18 digits are written with a dictionary if their values repeat. Such columns took 41 to 43% less space in
  two made-up tables, and 3% more in one without repeated values.
- In files that `COPY … TO` writes, the bounds of float columns follow an order that is new in the Parquet format. Programs that
  don't know it yet, such as PyArrow 26, leave these bounds out and read all row groups. Files of tables only have it for
  columns with `NaN`. DuckDB 2.0 lost rows with `NaN` from a whole file by the old bounds, as in `value > 7`, and has them in new
  files.
- Queries about what has arrived read the last-value index instead of data files: whether there is a row since some time
  (`LIMIT 1`, `EXISTS`), `max(time)`, of all or for each series, which series have rows, and how many (`count(DISTINCT tag)`)
  (#57). On S3, in a table of 10,000 series with a new file each minute, and 2 cores, they take
  1 to 6 ms instead of 2 to 27 when repeated, and instead of 1,640 for the newest time of each series. The first one takes 37
  to 48 ms instead of 63 to 130, or of 2,070. `SELECT EXISTS (…)` works,
  too: before, only `WHERE EXISTS` did. The new setting `last-value-index-queries` turns off all that SQL reads from the
  index, also for the newest row of each series.
- When files are merged to remove copies, several partitions read the row groups of a large file at the same time, and not one after
  the other. In a table on S3 that gets a new file each minute and some rows late, the first query of raw rows of 1,000 out of
  10,000 series over 6 hours takes 386 ms instead of 852 with 8 cores. Repeated ones take about as long as before. The new
  setting `read-dedup-in-parts` is `auto`, which leaves files whole in a session with a `memory-limit`, since parts take more
  memory. `false` turns it off.
- Queries of many series, such as `tag IN (<100 tags>)` over a day, find the rows of these series first and decode only those
  of the other columns. A chart of 1,000 out of 20,000 series from a 1-minute rollup on S3 takes 362 ms instead of 578 with
  2 cores, and 169 instead of 346 when repeated. Queries of a few series stay as they were. The new setting
  `series-row-lookup` turns it off.
- A query reads less from the end of each data file to get its footer: about as much as a footer takes with the table's
  columns, row groups, and pages, and at least 64 KiB, instead of always 512 KiB (#636).
  On S3, an export of one customer from 365 small files took 0.67 seconds instead of 0.94 without the block cache, and
  0.79 instead of 0.94 with it.
  `datafusion.execution.parquet.metadata_size_hint` still sets the size, if it is another than DataFusion's default.
- A lake has at most 64 reads of data open at the same time on object storage (#671, #713). On S3, queries that opened
  hundreds of connections at once sent more name look-ups than AWS takes, and those that got lost were sent again after 5
  seconds. The answer to a sum over six large files now takes 0.8 seconds instead of 1.1, and an export from 365 files 0.6
  instead of 0.8. The command `timelake` also waited for the lost look-ups after its answer: it ended after 5.2 seconds in
  each of these sums and in some of the exports, and now ends right after the answer. The new storage option
  `timelake_open_reads` changes the number, and `0` takes the limit away.
- Refreshing several rollups of a table computes the wider ones from the narrower ones also while a writer appends.
  Before, an append between two of them made the next one read the raw rows. New rows that come in meanwhile are in the
  next refresh (#746).
- A refresh of a rollup computes only the series that changed, in the buckets in which they did. Before, one late reading
  computed all series again, in every bucket between the oldest and the newest row of its file. The setting
  `rollup-refresh-by` has the old way (`time`). With `rollup-skip-equal-rows`, a refresh also leaves out rows that are
  stored already. See [Refresh](https://timelake.dev/docs/rollups#refresh).
- A refresh of a rollup now takes steps of about 50 million rows and commits each, with one query after the other. Its
  memory no longer grows with the time it covers, one that was stopped goes on after its last step, and queries already use the buckets that are done, the
  newest first (new storage option `timelake_refresh_rows`, `0` for one commit). `REFRESH` keeps to the session's
  `memory-limit`, and other refreshes to the new storage option `timelake_refresh_memory_bytes`. `timelake maintain
  --max-refresh-time` and `--max-refresh-values` (Python: `max_refresh_time`, `max_refresh_values`) end one early.
  Each file of the table is read about once for a rollup, however many steps and queries there are, unless a limit of
  time or values ends a step within one. So a memory limit no longer makes a refresh read more, and a bucket with more
  series than fit into it is computed in parts. Both need the last-value index, and a rollup that has the first column of
  the series key, if that isn't a floating-point number. Otherwise, queries are for parts of the time, as before
  ([#679](https://github.com/polythings/timelake/issues/679)).
- After a load of history, an append no longer waits until the rollups have all of it. The refresh after an append stops
  after reading about 15 million values (rows × columns) of the table, for all of its rollups together, and the next
  appends go on (new setting `inline-maintenance-values`, or `off`). The maintenance report says that there is more to do
  (`more_to_refresh`), and how many rows were computed for nothing since another process finished first
  (`rows_lost`).
- Rust and Python: commits that one lake object makes to the same table wait in a queue, first come, first served, and
  appends that wait there go into one commit (#563). So the threads and tasks of one process no longer race for the next
  version, and a table takes more appends a second than commits. On S3 with 8 writers in one process, each with an append
  a second, one in twenty appends took more than 0.5 seconds instead of 2.3, half of them more than 0.2 instead of 0.4,
  and requests per append went from 35 to 11. If all 8 append without a pause, the table took 28 appends a second instead
  of 9, and one append in a hundred took more than 0.6 seconds instead of 11, but half of them more than 0.2 instead of
  0.1, since each waits for the commit before it. Nothing changes for a lake object with one writer, for several
  processes, which race as before, and for `timelake-ingest`, which makes one append at a time. A snapshot can now have
  the rows of several appends: a rollback to the one before it takes out all of them, and `rows_of_append` and
  `rows_of_batch` return none. The new storage option `timelake_commit_queue=one-by-one` gives each append in the queue a
  commit of its own, and `off` turns the queue off.
- `timelake info` and `info()` say how many appends a snapshot has the rows of (`appends`).
- The newest rows of some series come from the last-value index, as those of all series do, and no longer from a scan:
  `ROW_NUMBER() OVER (PARTITION BY <series key> ORDER BY time DESC) = 1` over a table with filters on the series key, a
  join with a list of series, or a lower bound for the time (`time >= now() - INTERVAL '2 hours'`). The same for
  `ORDER BY time DESC LIMIT 1` with a join or a lower bound (#618).
- With several writers on a table, one append does the maintenance that is due. Before, each writer merged the same files
  at the same time, and one of the merges could be committed. If the append whose turn it is fails or its process ends,
  another one takes over after 16 appends or 10 minutes. Nothing changes with one writer. On S3 with 8 writers that
  append every few seconds, the median append took 41 to 45% less time, the 99th percentile was 21 to 28% lower, and an
  append sent less than half as many requests. For writers that never pause, the median is 36 to 54% lower, and the 99th
  percentile 5 to 26% higher. Writers with 0.7.0 on the same table still do all that they find due. The new table setting
  `auto-maintain-by` is `one-append`, or `every-append` for the behavior of before
  ([#443](https://github.com/polythings/timelake/issues/443)).
- The TypeScript client's writer keeps the manifests it has written when another writer commits first, and uses them in
  its next attempt. Before, each attempt of a commit that merges manifests read and wrote them all again
  ([#443](https://github.com/polythings/timelake/issues/443)).
- Rust: `AppendOptions::maintain_later` leaves an append's maintenance to a later `Table::maintain_after`, which takes the
  `AppendResult::appended` of one append or of several joined ones.
- The TypeScript client's writer waits for less after a commit. It writes the version hint and the head at once, and
  encodes a head once instead of three times ([#460](https://github.com/polythings/timelake/issues/460)). The expiry of
  snapshots that runs with an append from time to time reads 8 manifests at a time, not one
  ([#479](https://github.com/polythings/timelake/issues/479)).
- **An append keeps the values of its rows as they are, or is an error.** Text and rows from JavaScript could change on
  the way without one. These now fail, with the column and the value in the message, and nothing is written
  ([#464](https://github.com/polythings/timelake/issues/464)):
  - Text with more digits than the column has: `"1.239"` for a `decimal(10,2)` (was stored as 1.24), a time with
    nanoseconds (cut off), a time of day for a `date` (left out), and a whole number that a `double` or `float` can't
    hold, such as `"9007199254740993"`. Fractions still become the nearest `double` or `float`.
  - Numbers in JavaScript objects: `1.7` for a `bigint` (was stored as 1) and `1.239` for a `decimal(10,2)` (1.23).
  - Insertion times that you give in `_ingest_ts` with nanoseconds.

  Text may now write a whole number as `1.0` or `2e3`. In JavaScript objects, ISO strings keep their microseconds instead
  of milliseconds only, and a number or a boolean for a `string` column is stored as its text instead of being an error.
  A number for a `date` column is an error now; it was read as days since 1970, not as milliseconds as in a time column.
  A number for a time inside of a struct, a list, or a map is milliseconds, too; it was read as microseconds.
- Queries that start together on a table that nothing has loaded yet, such as the panels of a dashboard, load it once,
  with its manifests, last-value index, and Parquet footers. Each query sent these requests itself ([#56](https://github.com/polythings/timelake/issues/56)).
- An append no longer fails because other writers committed first ten times in a row, which with several busy writers can
  be a few seconds. It starts over for up to a minute (new table setting `commit-timeout`, for every kind of commit). A
  function with a shorter time limit needs a lower value.
- `ORDER BY time DESC, device LIMIT k` reads the newest time partitions first and stops there, as `ORDER BY time DESC LIMIT
  k` does (setting `newest-first`). With a second sort column, it read the whole table
  ([#419](https://github.com/polythings/timelake/issues/419)).
- Such a query that finds few rows in the newest partition, for example because a device went silent, goes back in time 2,
  4, 8, and so on partitions at once, instead of one after another
  ([#421](https://github.com/polythings/timelake/issues/421)).
- The first query of a table on object storage takes 2 requests fewer if it has no aggregates: it no longer looks for the
  table's rollups.
- A retention of a raw table that is too short for one of its rollups is refused, when the rollup is created and when
  the retention or the rollup's refresh interval changes: rows would be dropped before the rollup has them.
- Compaction no longer rewrites partitions past the retention.
- `REFRESH MATERIALIZED ROLLUP` returns `rows_skipped`, and maintenance reports `rollup_rows_skipped`: rows a rollup will
  never have, because retention dropped them, or the rest of their bucket, first.
- The installed Python package takes 109 MB on Linux for x86_64, and 96 MB for arm64; 0.7.0's took 199 and 188 MB. The
  wheels no longer contain symbol names, so the backtrace of a crash has no function names (its message still says where
  it happened), and releases no longer have several copies of a generic function (#552). Creating tables, appending, and
  maintenance work without pyarrow, which is now tested and documented: with `pip install --no-deps timelake arro3-core
  arro3-io` a function that writes takes about 144 MB on x86_64 and 126 MB on arm64, and fits in a zip-deployed AWS
  Lambda function (250 MB) (#98).
- The WASM reader and the writer for JavaScript runtimes read and write Iceberg manifests, manifest lists and table
  metadata through [lakekit](https://github.com/polythings/lakekit), a separate project for table formats without I/O of
  their own, and both writers, the engine's included, take a data file's Iceberg statistics from it. The files they
  write are the same as before, except that a column's bounds or null count are left out when a row group doesn't give
  them exactly (they would cover only part of the file). PyIceberg and DuckDB read them, which is now tested after
  every commit of the JavaScript writer. The writer takes the time and random numbers from
  [loko](https://github.com/polythings/loko)'s JavaScript implementations; a host without `crypto.getRandomValues` is
  now an error instead of falling back to `Math.random`.
- Built on DataFusion 55.2 and Arrow and Parquet 59 (from DataFusion 54.1 and Arrow 58), and the Python package on
  PyO3 0.29. No iceberg-rust release is on Arrow 59 yet, so Iceberg's types come from
  [`polythings-iceberg`](https://github.com/polythings/iceberg-rust), iceberg 0.10.1 with only its Arrow version
  raised; it goes once an iceberg-rust release catches up. Rust code that used `iceberg` types from Timelake's API
  depends on `polythings-iceberg` (library name `iceberg`) instead. Timelake sessions keep DataFusion 54's 10 MiB
  for `datafusion.optimizer.repartition_file_min_size` (55 lowered it to 1 MiB): a Timelake file holds few row
  groups, so a small table split into byte ranges ran on fewer cores (TSBS IoT breakdown-frequency 10 → 16 ms).

- Maintenance in the engine merges several groups of files at once (up to 8, reading at most 24 files together, the
  most one merge reads), instead of one partition after another. Rollup refreshes load their rollups, and queries
  look up the rollups they may route to, at once rather than one by one.
- Maintenance in the engine (`timelake maintain`, Python's `maintain()`, Rust) merges at most 24 files at once, as the
  TypeScript writer does, so a merge's memory stays bounded. A partition with more files to merge is merged in parts,
  the report's `more_to_compact` says so, and the next run finishes it (`timelake upgrade` runs until it is done). A
  table now compacts to the same files whichever writer runs maintenance.
- Maintenance reports have a new field, `files_unmatched` (`filesUnmatched` in TypeScript): the files that compaction
  left alone because it can't match their columns with the table's. `timelake maintain` lists them. The
  [docs](https://timelake.dev/docs/cli#files-that-compaction-leaves-alone) say what to do about them.
- Maintenance reports have the same fields everywhere. Rust's `MaintainReport` gains `bytes_rewritten` and
  `more_to_compact`; Python's dict gains those and `files_dropped`; the TypeScript `MaintainReport` gains
  `rollupsRefreshed`, `rollupRows` (always 0 there: only the engine refreshes rollups) and `seconds`.
  `partitions_compacted` counts each partition once, not each merged group. `timelake maintain` also prints the files
  retention dropped, the megabytes compaction read, and when to run again.
- Rust: `MaintainOptions` has a `max_bytes` field in the engine too, the bytes one compaction run reads at most, and
  `MaintainSteps` builds options from the steps to run. `MaintainOptions`, `MaintainReport` and `RollupRefresh` are
  `timelake_format`'s, re-exported from `timelake` as before.
- Snapshot expiry lists only the table's metadata files (`metadata/v…`) to find old versions to delete, not the whole
  metadata directory with every manifest.
- Appends convert a column to the table's type only where no value is lost. A value that doesn't fit (an integer out
  of range, text that doesn't parse, a fraction for an integer column, an integer above 2^53 for a double) is an error
  naming the column; it used to be written as NULL or truncated without a word. Conversions that are never exact, such
  as a boolean or a timestamp to an integer, are an error too. The same goes for values inside structs, lists of any
  kind, and maps, and for two keys of a map that would become the same one. The architecture page lists what converts.
- The docs on the website say above every page which release is the latest, and that they describe the development
  version, as long as something is unreleased. Settings that no release has yet are marked, and the Querying page says
  which of its functions 0.7.0 has.
- The website's Spec section opens on the first spec, with every spec in the sidebar (and in the menu on phones),
  instead of a list page. Spec pages are wider, and table cells break long words only when they don't fit.
- The website's roadmap is a board with a column per status and a small card per milestone; a milestone's page has no
  sidebar. The benchmarks page lists the benchmarks in a sidebar and shows each one's query times after maintenance,
  with the rest on its own page. The requests chart is drawn complete instead of played. The home page no longer has
  a benchmarks section. Query cost is shown for one query (`$0.000021`) instead of for a million. The header's icons are evenly spaced, and with a
  mouse or trackpad the page no longer bounces past its ends, which dragged the header along. Scrolling is smoother:
  nothing reacts to the cursor while the page scrolls (hover effects, chart tooltips and legends, the hero), the
  use-case pictures read their colors once instead of every frame, and the header is solid instead of blurred.
- Setting `newest-first` also covers the newest buckets of a `GROUP BY time_bucket(…)` sorted by the bucket with a
  limit: older time partitions are skipped once they can't hold a row of those buckets. TSBS DevOps
  `groupby-orderby-limit`: 254 → 115 ms.
- Appends to tables with many series extend the last-value index by merging it with the append's newest rows instead
  of sorting both: a 100,000-row append to a table of 1,000,000 series takes 171 ms instead of 264 ms.
- Sorting an append takes a half to a tenth of the time from 100,000 rows on, and about 60% of it for rows that come in
  order already: the rows go into buckets by partition and series, and only the times in a bucket are sorted. The engine
  copies the sorted columns with several threads. `timelake import` takes 1.8 s instead of 7.6 s for 10 million rows of
  Parquet, and 1.3 s instead of 3.6 s for 5 million rows of CSV. For 1,000 rows, the sort takes 37 to 70% of the time,
  and for 200 rows 65 to 91%. Fewer than 128 rows are compared as before. If they aren't in order, that takes up to
  0.4 µs longer, of about 5 ms for the append ([#515](https://github.com/polythings/timelake/issues/515)).
- When several rollups could answer a query, the widest is used. A rollup answers time-weighted averages, integrals
  and counters only where it holds 32 readings or more per row, `m4` and gaps at 4: daily time-weighted means from a
  1-minute rollup of one-second readings took 3.6 s, against 2.0 s from the readings, and now read the readings.
- **Breaking:** default names of rollup columns use `_` where they had `:` (`time_weighted_mean_linear_value`, not
  `time_weighted_mean:linear_value`). Existing rollups keep their names, but those with `time_weighted_mean` have to be
  created again (see below). To keep the old name then, write it in the definition: `AS "time_weighted_mean:linear_value"`.
- Float columns are written with a dictionary, falling back to byte-stream-split once it outgrows its page, instead
  of byte-stream-split alone (setting `float-encoding`). IIoT readings take a third of the space (5 days: 366 → 119
  MB) and TSBS DevOps scans run up to twice as fast (`high-cpu-all` 274 → 136 ms, 38% more space); random doubles cost
  5% more space and 6% more scan time. Files already written keep their encoding until compaction rewrites them.
- **Breaking:** setting `time-weighted-mean` is now `series-order` (SQL `timelake.series_order`), since it applies to
  all four aggregates over a signal. The state a rollup stores for `time_weighted_mean` gained fields: a rollup with
  `time_weighted_mean` created by 0.7.0 is no longer used to answer queries, and its refresh fails until it is dropped
  and created again. Until then, a raw table with a retention keeps the partitions whose rows the rollup lacks, and
  grows. `timelake maintain --no-rollups` drops them, and the rollup never has those rows. On a table that has the old
  setting, it no longer does anything, without a message: set `series-order` with `timelake alter`.
- Planning a newest-first query (`ORDER BY time DESC LIMIT k`) reads the file footers of all time partitions at once
  instead of one partition after another: one round trip instead of one per partition, when the footers aren't in the
  table's head.
- TypeScript client: durations use the engine's syntax, a whole number and `s`, `m`, `h`, `d`, `w` or `y`, or spelled
  out (`90 minutes`, `1 day`). `500ms` and fractions such as `1.5h` are now errors; pass a number of milliseconds
  instead (`500`).
- TypeScript client: time strings must be ISO 8601, and one without an offset (`2026-01-03T12:00:00`) is UTC, as in
  the engine's SQL. It was local time, so the same query returned different rows in a browser and on a server.
  Strings keep microseconds.
- TypeScript client: `table.lastStats` counts the requests that loaded or checked the table version for the query
  (the head, the version hint, metadata and manifests), and `bytes` is what was received, whole files included when a
  server ignores `Range`.
- Rust API: `timelake::align_batch` and `timelake::latest_per_series` are `timelake-format`'s and return its
  `WriteError`, which `?` turns into a `timelake::Error`. `TableName` is `timelake-format`'s too (still re-exported),
  so a bad table name is an `Error::Format`, not an `Error::Invalid`.
- A table property outside its setting's values (`read-dedup-strategy`, `filter-pushdown`, `series-order`,
  `window-series-order`, `float-encoding`), which only another engine could have written, makes opening the table an
  error naming the property, as a bad boolean or duration already did. `series-order` used to fall back to `auto`,
  `float-encoding` to `dictionary`, and the others failed queries.
- Table creation and `timelake alter` (`Table.set_properties` in Python and Rust) reject an unknown
  `write.parquet.compression-codec`, or a `write.parquet.compression-level` the codec doesn't have, instead of letting
  the next write fail. Set by another engine, such a value still fails writes only; the error is now a `ValueError` in
  Python, where it was a `RuntimeError`.
- Rust API: the contract's settings with fixed values are enums in `timelake_format::value` (`ReadDedupStrategy`,
  `AutoBool`, `SeriesOrder`, `FloatEncoding`, `CompressionCodec`), `Contract::compression` holds the checked codec and
  level, `Contract::head_format` is `None` for no head, and `Setting::kind` is a `settings::Kind`.
- Rust API: `timelake_format::rollup` holds a rollup's aggregates as `timelake.rollup-aggregates` stores them, each
  function a `RollupFunction` (the stored JSON is unchanged), and the settings registry checks that property against
  it.
- Rust API: `Table::files` returns the live files as a shared `Arc<Vec<LiveEntry>>` instead of a copy.
- Rust API: `RollupStatement`'s names are DataFusion `TableReference`s, parsed once, so a quoted name keeps its dots.
- Rust API: `timelake_format::IcebergType` names a column's Iceberg type: `bounds::decode` takes one and
  `metadata::Column::iceberg_type` is one (`Nested` for structs, lists and maps). `NewSnapshot::operation` is an
  `Operation`, which moved to `timelake_format::metadata` (still re-exported from `commit`).
- Rust API: `timelake_format::merge::Merge::new` takes a `MergeOptions` (inputs, `unique`, `batch_rows`) instead of
  three positional numbers, and `iceberg::write_manifest_file` writes a manifest and returns its manifest-list entry,
  replacing `manifest_file`.
- Rust API: `timelake_format::FormatError` is an enum (`FormatError::Invalid` holds a message; Arrow and JSON errors
  of the head keep their cause), and `WriteError` reports its cause through `source()`, with Avro errors as
  `WriteError::Avro`. An append's `maintenance` error is the `WriteError` itself, not its message. Arrow errors are no
  longer prefixed with `head:`.
- TypeScript client: `TableWriter` takes a table name without a namespace (`readings` is `default.readings`), like the
  reader and the engine, and both check names with the engine's rules, so `iot/readings` or `a.b.c` is an error.
- The WebAssembly reader (TypeScript client) decodes a file a batch at a time and, for a query with a `limit`,
  keeps only the rows that can still be in the result, so it uses memory for about `limit` rows rather than every
  matching row. The newest 10 of 1 Mi rows: 4 MB at most instead of 55 MB, which matters in a Worker's 128 MB.
- TypeScript client: without `cacheMs`, a table handle reuses a loaded version for the table's
  `version-check-interval` (1 s unless the table sets it), as the engine does, instead of 5 s; `cacheMs` still
  overrides it. `table.info()` gives the setting as `versionCheckIntervalMs`.
- Python: `Table.info()` returns every field of `timelake info --json`, typed as `TableInfo`: the schema, retention,
  partitions, and the newest 50 `snapshots`, newest first. `snapshots` was a count before; the count is now
  `snapshot_count`. `timelake info --json` gains `timelake_format_version` and `current_snapshot`. The Rust API has
  `Table::info()`.

### Removed

- The website's Explorer (`/explore`, with `/api/sql` and `/api/series`): the browser for tables, latest values,
  series charts and SQL is developed in its own project.

### Security

- The four Dependabot alerts on Rust dependencies are closed: `thrift` before 0.23 (excessive allocation, gone with
  Parquet 59) and PyO3 before 0.29 (an out-of-bounds read in `PyList`/`PyTuple` `nth`, and a missing `Sync` bound on
  `PyCFunction::new_closure`). Neither was reachable from Timelake's code.

## 0.7.0 – 2026-10-18

### Added

- Aggregate `time_weighted_mean(time, value [, 'forward_fill' | 'linear'])`: the mean of irregular readings weighted
  by how long each held, over each group's first to last reading; exact, as fast as `avg` (hourly means of 1,000 tags
  over 30 days: 2.0 s). Rollups store its state and answer wider buckets. Setting `time-weighted-mean` (`auto`,
  `segments`, `merge`) for tables with dedup off whose files overlap.
- Aggregate `m4(time, value)`: a group's first, smallest, largest and last points, as a list of `{time, value}`.
  Rollups store it and answer wider buckets from it (hourly points of 1,000 tags over 30 days: 2.0 → 0.51 s from a
  1-minute rollup). After Apache IoTDB's M4.
- Rollups of rollups: a table's rollups are refreshed narrowest first, and each is computed from a narrower one where
  that is up to date (a daily rollup from the minute rollup: 5.2 → 1.8 s on 30 days of IIoT readings).
- Rollups answer coarser queries: a query whose `time_bucket` is a multiple of the rollup's width (daily from an
  hourly rollup), or that groups by fewer of its columns, is answered by aggregating the rollup's rows again. IIoT,
  30 days, a 1-minute rollup: daily statistics per tag 2.1 → 0.25 s, 6-hourly totals 1.1 → 0.11 s.
- Setting `newest-first` (on by default): `ORDER BY time DESC LIMIT k` reads time partitions newest first and stops
  once older ones can't hold any of the k newest rows (#72). IIoT, 30 days: the 100 newest readings before a past
  time 298 → 38 ms; TSBS IoT on local S3: the 10 newest readings 392 → 320 ms.
- Setting `in-list-pruning` (on by default): `column IN (…)` filters of more than 20 values skip row groups and pages
  whose range holds none of the values, which DataFusion's pruning leaves alone (#103). IIoT, compacted, local disk:
  a 100-tag list 54 → 31 ms, a 21-tag list 53 → 26 ms. On object storage it also prunes with a join's runtime
  filter: IIoT `energy` on local S3 (20 ms per request) 54 → 26 ms repeated, 204 → 183 ms first run.
- Setting `filter-pushdown` (`auto`, `true`, `false`): the Timelake reader applies filters while decoding Parquet and
  decodes the other columns only for rows that pass. `auto`, the default, turns it on for local files (TSBS geomeans
  4–5% faster, selective group-bys up to 40%) and off on object storage, where it adds a round trip per row group.
- Data files use the codec in Iceberg's `write.parquet.compression-codec` and `write.parquet.compression-level`
  (ZSTD 3 by default; `lz4`, `snappy`, `gzip`, `brotli`, `uncompressed`). Before, Timelake always wrote ZSTD 3.

### Changed

- **Breaking:** Timelake's scans no longer follow DataFusion's `datafusion.execution.parquet.pushdown_filters`; set
  `timelake.filter_pushdown` instead (see Added).
- **Breaking (Rust):** in `timelake-format`, `rows::PartitionRows` holds a partition's rows as a list of batches
  (`(Option<i32>, Vec<RecordBatch>)`), and `Contract` has new fields for the new settings. Callers of `sort_and_split`
  iterate the batches; code that builds a `Contract` field by field uses `Contract::from_properties`.
- Tables created by other engines with a codec other than ZSTD in `write.parquet.compression-codec` are now written with
  that codec (see Added); tables Timelake created already say ZSTD.
- Compaction's merge (also used for appends past 1 GiB) is up to 5× faster on files that alternate series by series,
  such as 5-minute batches of every device: 10 M rows of two such inputs merge in 2.6 s instead of 13.9 s.
- The block cache sends GETs of at most 1 MiB (storage option `timelake_cache_request_bytes`; `0` for no limit),
  longer runs split into parts fetched at once. With 20 ms per request and 50 MiB/s per request, TSBS IoT first
  queries 126 → 115 ms (geomean), with 47% more requests.

### Fixed

- An append whose string or binary column held more than 2 GiB failed with "offset overflow" (one hour of a 400,000-tag
  plant): the rows were concatenated into one batch to sort. Appends now sort groups of up to 1 GiB and merge them.
- The block cache fetched the runs of blocks one read needs one after another; it fetches them at once. First
  queries on object storage with 20 ms per request: TSBS IoT geomean 162 → 125 ms, one truck's history 233 → 109 ms.
- Tigris is recognised when its endpoint comes from `AWS_ENDPOINT_URL_S3` (as Fly.io and the Tigris CLI set it), so
  readers check for new versions with a LIST there, about 245 ms faster per check than a HEAD (#102).

## 0.6.0 – 2026-10-17

### Added

- **Writes from JavaScript.** `TableWriter` in `@timelake/client` appends to tables from Cloudflare Workers, Node,
  Deno, Bun, or browsers, through a `Store` (`r2Store` for an R2 binding, `memoryStore`, or your own). The
  WebAssembly module runs the engine's write path: the same row preparation, Parquet files, commits with retries, last-value
  index and head. Rows are objects or an Arrow IPC stream; `batchId` makes retries safe. Appends run inline
  maintenance like the engine's (size-tier and cold-partition compaction by streaming merge, within `maxCompactBytes`,
  default 64 MiB; retention; snapshot expiry), and `writer.maintain()` runs a full pass. Tables are created with
  the CLI or Python ([spec 13](spec/0013-wasm-writes.md)). In Cloudflare Workers, import from `@timelake/client/workers` and pass the
  module from `@timelake/client/timelake.wasm` to `initWasm`. Measured in workerd: an append of 100,000 rows takes
  0.7 s and 37 MiB, compaction of a day of 24 files 2.7 s and 95 MiB (`bench/results/WORKERS.md`).
- **`data-page-rows`**: rows per Parquet data page in the files a table gets (default 20,000; 8,192 for files
  written from JavaScript, where compaction holds a page per column of each file it merges).
- **Version check interval.** The setting `version-check-interval` (table or session) says how long the Timelake
  reader uses a table version it loaded or checked before checking for a newer one. Within it, queries send no
  request for the table's version, and can miss commits by other processes; the process's own commits are seen at
  once, and writers always check. The default, 1 second, is the old fixed behaviour; `0s` checks on every query
  (`SET timelake.version_check_interval = '30s'`, `--set`, `Lake(settings=…)`, or `timelake alter --set`).
- **Ingestion guides.** The [Quick start](https://timelake.dev/docs/quick-start) has eight sub-pages that set up
  continuous ingestion, each with several designs, a recommendation, scheduled checks on recent data, and
  maintenance: Local, AWS (S3, Kinesis, SQS, IoT Core, and Firehose into Lambda), Azure (Blob Storage, Event Hubs,
  Service Bus, and IoT Hub into Azure Functions), Google Cloud (Cloud Storage and Pub/Sub into Cloud Run functions),
  Cloudflare (R2 and Queues, appended by a consumer Worker with `TableWriter` or by a writer script), Fly.io, Vercel,
  and Tigris. Each platform has an
  overview, a setup page, a page per design, and a checks page; the docs sidebar opens and closes nested pages. The
  Quick start compares the platforms and designs. The AWS page compares S3 with S3 Tables.

### Changed

- **Compaction streams.** Compaction merges its input files as sorted streams instead of loading a partition into
  memory, so its memory no longer grows with the partition. Full compaction of TSBS IoT (72 hourly files into 3 days):
  3.65 → 2.37 s, peak memory 1.95 → 0.53 GB, with identical files.
- **Columns are encoded in parallel.** Timelake writes Parquet with its own writer (shared with the WebAssembly
  writer), encoding each row group's columns on threads of their own. The files are the same, byte for byte. The
  compaction above takes 1.17 s instead of 2.37 s; importing 11.7M rows 4.7 s instead of 6.0 s.

### Fixed

- Docs: the storage page's check for conditional writes created a table twice, which fails the second time on any
  store. It now sends a put-if-absent twice with the AWS CLI. The quick start no longer says that Timelake reads AWS
  profiles: it reads the `AWS_*` environment variables (`aws configure export-credentials` exports a profile's). The
  storage page says to create a Tigris lake bucket as single-region or multi-region: on Tigris's default `global`
  buckets, conditional writes are checked within one region only.
- `@timelake/client` didn't run in Cloudflare Workers: Workers can't compile WebAssembly from bytes at runtime,
  which the client did on first use. The `@timelake/client/workers` entry takes the compiled module instead.

## 0.5.0 – 2026-10-17

### Added

- **Dedup on read.** In tables with dedup on, the Timelake reader (CLI, Python, Rust) returns only the latest write of
  each `(series, time)`, before compaction has removed the older copies. Only files that may share a key are merged;
  the rest are read as before. DuckDB, other Iceberg readers and the TypeScript client still see the copies until
  compaction. It can be turned off per table (`timelake.read-dedup = false`) or per session
  (`SET timelake.read_dedup = false`, or `--set timelake.read_dedup=false` on the CLI). A second strategy,
  `timelake.read-dedup-strategy = keys-first`, lists the older copies first and leaves them out of a normal scan.
- **Cold partitions compact sooner.** Once newer data is `timelake.compact-cold-after` (default 1 hour) past a
  partition's end, inline maintenance rewrites the partition into sorted, duplicate-free files when it has two small
  files, even if the append didn't touch it.
- **Insertion time.** Time-series tables get an `_ingest_ts` column: each append fills it with the time the append
  started, unless the input brings its own values (an import keeping arrival times). Among rows with the same
  `(series, time)` the latest insertion wins, then the later commit, everywhere: within an append, on read, in
  compaction and in the last-value index. DuckDB can pick the same rows with
  `QUALIFY row_number() OVER (PARTITION BY <series>, <time> ORDER BY _ingest_ts DESC) = 1`. Leave it out with
  `ingest_time=False` (Python) or `--no-ingest-time` (CLI); `timelake info` shows it.
- **Settings.** Every switch is declared in one registry, with its default, the levels it can be set at (creation,
  table, session, call) and the version that added it. `timelake settings` lists them, and with a table name shows
  the table's values; `timelake alter <table> --set read-dedup=false --unset retention` changes a table's settings
  (`Table.set_properties` in Python and Rust). `Lake(..., settings={...})` in Python sets session settings for every
  query, and `SHOW timelake.read_dedup` shows a session's value. Names work with dashes or underscores, with or
  without `timelake.`. The docs page "Table properties" is now "Settings".
- **Rollups.** `CREATE MATERIALIZED ROLLUP iot.readings_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS
  bucket, avg(value), max(value), count(*) FROM iot.readings GROUP BY device, bucket` creates a table of aggregates
  per time bucket and computes it. Maintenance keeps it up to date: inline after appends once its last refresh is
  older than `timelake.rollup-refresh-interval` (default 1 minute), and on every `timelake maintain`;
  `REFRESH MATERIALIZED ROLLUP` refreshes it now and `DROP MATERIALIZED ROLLUP` removes it. A `GROUP BY time_bucket(…)`
  query on the raw table with the same width and grouping reads the buckets the rollup has right from it, and the rest
  (buckets changed since the refresh, partial buckets at the edges of the time range) from the raw table, so the
  answer is the same as without it; `SET timelake.rollup_routing = false` turns that off. First version: one level from
  the raw table, grouped by series-key columns, with `count`, `sum`, `min`, `max`, `avg`, `first_value` and
  `last_value`. `timelake maintain` and `Table.maintain()` report `rollups_refreshed` and `rollup_rows`
  (`--no-rollups`, `rollups=False` to skip). The docs have a new page, "Rollups".
- **Block cache.** Reads of files a table never changes (data files, manifests, manifest lists, last-value index
  files) go through a cache of 1 MiB blocks, in memory by default on object stores and HTTPS (256 MiB), and on local
  disk with `timelake_cache=disk`, shared by every process on the machine (4 GiB). A query still checks for a newer
  table version, so answers are as fresh as before. Storage options `timelake_cache`, `timelake_cache_dir`,
  `timelake_cache_memory_bytes`, `timelake_cache_disk_bytes` and `timelake_cache_block_bytes`; `Lake.cache_stats()`
  in Python and `Storage::cache_stats()` in Rust count hits and misses. On S3, TSBS IoT repeat queries went from
  54 to 16 ms with no requests, and 16 clients from 288 to 398 queries per second.

### Changed

- **Table format 0.3.0** for new tables (the insertion-time column). Timelake 0.4 and older can't open them: upgrade
  every reader and writer first. `timelake upgrade` raises older tables to 0.3.0 but doesn't add `_ingest_ts` (a
  table's columns are fixed at creation for now).
- **Settings are checked.** Creating or altering a table with an unknown `timelake.*` property, a bad value, or a
  setting fixed at creation (`time-column`, `series-key`, `chunk-interval`, `dedup`, `ingest-time-column`) as a
  property is an error; use the table options for those. `timelake.format-version` can no longer be set by hand.
  `SET` of a table-only setting in SQL is an error. `timelake sql --set` with a bad key reports an error instead of
  crashing.
- Rust: `SessionSettings` has `get` and `flag` instead of public fields. `Session::parse` returns
  `timelake::Statement` (DataFusion's statement, or a rollup statement) for `Session::execute`.
  `MaintainOptions` has a `rollups` field and `MaintainReport` has `rollups_refreshed` and `rollup_rows`.
- With dedup on, rows with the same `(series, time)` within one append keep only the last, so the append's `rows`
  counts them once. Files written by earlier versions may still hold such copies until compaction.
- Benchmarks: Timelake's repeat runs on object storage now read from its memory cache, so their times drop from
  this version on; first runs, in a fresh process, are unaffected. `timebench run --reuse` also runs the concurrent
  dashboards, and `TIMEBENCH_TIMELAKE_OPTIONS` passes storage options to Timelake's readers.
- The TypeScript client's WebAssembly reader is about 4% smaller (6.7 MB), built with Rust 1.99.

### Fixed

- **Compaction could let an older write win.** Inline compaction merged files of a similar size even when a file of
  another size was committed between them, and the merged file then counted as newer than that file: where both held
  the same `(series, time)`, the older value won from then on. Compaction now merges only files next to each other in
  commit order, and a merged file keeps the data sequence number of the newest file it replaces.

## 0.4.0 – 2026-10-14

### Added

- **Install from the usual registries:** `pip install timelake`, `cargo install timelake-cli` (or the `timelake`
  library crate), and `npm install @timelake/client`. The CLI also has one-line installers for macOS, Linux and
  Windows and binaries on each [GitHub release](https://github.com/polythings/timelake/releases), with build
  attestations. See the [Quick start](https://timelake.dev/docs/quick-start).

### Changed

- **Table format versions are semantic versions,** separate from Timelake's: tables created now record
  `timelake.format-version = 0.2.0`. Tables marked `2` by Timelake 0.3.0 read as 0.2.0 and need no upgrade; tables
  without the property are 0.1.0. A newer patch format is read and written by older Timelakes, a newer minor format
  (before 1.0) by neither, with a message to upgrade Timelake. See
  [Upgrading](https://timelake.dev/docs/upgrading#table-format). Timelake 0.3.0 can't open tables created from now on:
  upgrade every reader and writer first.

## 0.3.0 – 2026-10-14

### Added

- **Table format version:** tables record `timelake.format-version` (2 for tables created now; tables without it are
  format 1). Timelake reads tables of any older format and refuses to write to a table of a newer format than it
  knows, with a message to upgrade.
- **`timelake upgrade`** (also `Table.upgrade()` in Python and Rust) brings tables to the current format: records the
  format version, builds a missing last-value index, rewrites unsorted or small files and writes the head. Each step is
  a commit, and no snapshot expires for 7 days (`--keep-snapshots`), so **`timelake rollback <table> <snapshot>`**
  (`Table.rollback()`) undoes it. `--dry-run` shows the plan. New table property `timelake.keep-snapshots-until`.

### Fixed

- After a rollback, a batch id from the abandoned snapshots no longer counts as already committed.

### Changed

- **Faster first queries:** after each commit the writer also writes `metadata/timelake-head`, which holds the table
  metadata, the live files, and (while they fit in 1 MiB) the last-value index and the Parquet footers of the newest
  files. A cold query reads it together with a listing of the table's metadata files that confirms it is current, so a
  first `latest` query takes one round trip to storage instead of three, and a first filtered scan two instead of six.
  A process that already has a table only checks for a newer version. Measured from a laptop, first queries take
  245–545 ms instead of 510–1,030 on S3, and 210–520 instead of 760–1,190 on Tigris. The TypeScript client reads the
  head too and checks for a newer version while its query runs (`TableInfo.manifests` is `null` for a table read from
  its head). Other engines see no change. New table properties `timelake.head-format` (`arrow`, `json`, a codec
  registered with `Lake::register_head_codec`, or `none`) and `timelake.head-inline-bytes`; new storage options
  `timelake_version_lookup` (`list` or `hint`: no LIST, one more round trip), `timelake_freshness_check` (`head` or `list`,
  `list` by default on Tigris) and `timelake_warm_connections` (off by default). The requests each operation makes,
  and what they cost, are in the storage docs. If you write a table with an older Timelake after this one, delete its
  `metadata/timelake-head`.

## 0.2.0 – 2026-10-14

Tagged after the fact: the code at this tag still reports version 0.0.1.

### Changed

- **Faster commits:** an append uploads its data files and metadata all at once, then makes the one conditional
  write, so it waits for two round trips to storage instead of five. The version hint is now updated in the
  background; Rust programs should call `timelake::flush()` before exiting (the CLI and the Python package do).

## 0.1.0 – 2026-10-13

The first version. Tagged after the fact: the code at this tag reports version 0.0.1.

### Added

- **Engine** (`timelake` crate): time-series and plain tables stored as Parquet files with Apache Iceberg metadata, on
  S3, GCS, Azure, S3-compatible stores (R2, MinIO, RustFS) or a local disk. Read-only access over HTTPS.
  - Time-series tables are partitioned by `hour`, `day` or `month` and sorted by `(series key, time)`.
  - Every append is one atomic commit. Concurrent writers are safe without a catalog service (put-if-absent on
    `vN.metadata.json`); a conflicting commit is rebased and retried.
  - Idempotent appends with a `batch_id`: a repeated batch is skipped and reported as 0 rows.
  - A last-value index per snapshot gives the newest row of every series without a scan.
  - Maintenance (compaction, deduplication where the latest write wins, retention, snapshot expiry) runs inline after
    appends, or on demand. A maintenance failure is reported separately and never undoes the append.
  - SQL through DataFusion, with `time_bucket()`, file, row group and page pruning, and "latest row" queries rewritten
    to read the index.
- **CLI** (`timelake`): `create`, `append`, `import`, `sql`, `latest`, `maintain`, `info`, `ls`, `duckdb`, `drop` and
  `index`. Loads Parquet, CSV, gzipped CSV and TSV.
- **Python** (`timelake` package): `Lake` and `Table` with `create_table`, `append` (pyarrow, polars or any Arrow
  stream), `sql`, `latest` and `maintain`, returning pyarrow tables. Full type stubs. Invalid input raises
  `ValueError`, a missing table `KeyError`, and an unresolvable concurrent commit `timelake.ConflictError`.
- **WebAssembly reader and TypeScript client** (`@timelake/client`): reads tables over HTTPS in the browser or Node,
  with latest, range and time-bucket queries and Zod-typed rows.
- **Open format:** plain DuckDB, Spark and PyIceberg read every table. `timelake duckdb <table>` prints the SQL.
