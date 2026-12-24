---
number: 36
title: Ingestion and rules
area: Services
status: in-progress
updated: 2026-12-23
versions: [unreleased]
related: [2, 11, 14, 37, 42]
issues: [48, 54, 109, 110, 256, 270]
---

# 36. Ingestion and rules

**In progress** · updated 2026-12-23 · versions unreleased · milestones: [Seconds-fresh data and ingestion](milestones/fresh-data.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 2](0002-commits.md), [spec 11](0011-appends.md), [spec 14](0014-hot-tier.md), [spec 37](0037-data-to-events.md), [spec 42](0042-edge-gateway.md)

## Summary

A library-first pipeline for ingestion with in-stream rules (thresholds, flatlines, heartbeats, anomalies), deployable embedded, on Lambda, as a container or at the edge, writing alarms to an events table and real-time sinks.

## Design

A pipeline that does **ingestion and in-stream analytics in one place**. It is a **library first**: the same pipeline code runs in every deployment form, and the binary, container, and Lambda handler are thin wrappers around it.

### Deployment forms
| Form | Triggered by | Best for |
|------|--------------|----------|
| **Embedded library** (Rust; Python via bindings) | User code calls `pipeline.push(batch)` | Apps that already receive data |
| **AWS Lambda** (and other FaaS) | Kinesis, SQS, IoT Core rules, API Gateway, S3 object-created events, EventBridge schedule | Bursty or low-volume fleets; scale to zero; no ops |
| **Container / microservice** | Long-lived consumers: MQTT, Kafka/Redpanda, NATS, HTTP, Arrow Flight | Steady high volume; persistent MQTT connections |
| **Edge binary** | Same as container, on a gateway | Factories and sites with unreliable uplinks: buffers locally, then catches up |

All forms share a single config file (`inputs → processors → rules → outputs`), so a pipeline can move from Lambda to a container without changes.

### Pipeline
- **Inputs:** MQTT (IoT first-class), HTTP (JSON/NDJSON), Arrow Flight / Arrow IPC, Kafka/Redpanda, Kinesis, NATS, InfluxDB line protocol, OTLP metrics. OPC-UA and Sparkplug B are candidates.
- **Stages:** decode → schema validation and evolution → enrichment (join with series metadata) → transforms (DataFusion SQL) → **rules** → buffer → WAL / hot tier → lake commit.

### What is built: the library
`crates/timelake-ingest` ([docs](https://timelake.dev/docs/ingestion)): `Pipeline::open(config)`, `push(batch)`, and a
receipt that resolves once the batch is settled. One pipeline writes one table.

- **Steps:** queue → decode, processors (SQL over `batch`), fit to the table (four batches at a time, results in order)
  → buffer → dead letters → rows → acknowledgements. One flush commits at a time while the next buffer fills.
- **Decoding** is per record: the JSON reader builds typed columns itself, because arrow-json fails a whole batch for
  one bad record and stores `3.7` in an int column as 3.
- **Processors see one client batch**, all of it. When a value makes one fail, the decoded records are halved and all
  later steps run again, until the records at fault are alone. That is only right for queries that make rows of each
  record by itself, which the pipeline reads from the query plan. With an aggregate, a window or a `LIMIT` the whole
  batch is rejected, also for a record that can't be decoded: a total without some records would be wrong without
  anyone knowing.
- **Dead letters have the record as it was sent**, whichever step it failed at. Because the halving works on the
  client's records, a rejected row never has to be traced back through a query.
- **Acknowledged** means committed to the table, and rejected records to the dead-letter table. Nothing is acknowledged
  from memory. Dead letters are written before the rows, so a crash can repeat them but not lose them.
- **Only with one writer so far:** a process that holds a table while others commit past metadata expiry can lose its
  next append and report it as committed (#256). Maintenance and rollup refreshes by another process count too. The fix
  belongs in the engine. Until then the docs tell users to let one process commit to a table, and the test
  `a_flush_after_many_commits_by_another_writer_loses_nothing` is ignored as a known gap.
- **Redelivery:** a client's batch id is recorded in the snapshot summary ([spec 2](0002-commits.md)), looked up on
  every commit attempt, and forgotten when the snapshot expires (#48). So each batch with an id is an append of its own;
  batches without one share an append under a new id, which makes the pipeline's own retries safe. A batch sent again
  while the first is still in the pipeline shares its receipt.
  Measured on local S3 with 20 ms per request (2026-12-23): 50 batches of 1,000 records in one flush took 481 requests
  with ids and 27 without, setup included, so about nine requests per batch with an id. An id is remembered for about
  the last 100 commits to the table by any writer (`max-snapshots`).
- **`commit_per_batch_id: false`** makes a flush one commit without ids, on tables with dedup only. The sender isn't told
  of duplicates, and since the copy that arrived last wins ([spec 12](0012-late-data-and-dedup.md)), a batch sent again
  after a correction undoes it. The default stays exact.
- **One interface for that check** (`destination.rs`): an append of several batches answers *written*, *all known* or
  *some known*, and in the last case the flush is sent again without the known ones. When the engine takes several ids
  per commit and keeps them beyond snapshot expiry, only this file changes.
- **Memory:** every accepted batch counts against `limits` until it is committed; over the limit `push` refuses before
  decoding (#54). Writes that fail are tried again without end, so a store that is down fills the pipeline.
- **The place for the hot tier** ([spec 14](0014-hot-tier.md)) is between the buffer and the commit: a write-ahead log
  there would acknowledge batches earlier.

### Rules
- **Built-in rules (configurable per series or group):**
  - Threshold and range (with hysteresis)
  - Rate of change / spike
  - Flatline or stuck sensor
  - Missing data / heartbeat timeout
  - Out-of-order or late beyond tolerance
  - Unit and schema anomalies
  - Statistical anomalies (rolling z-score, EWMA)
- **Outputs of rules:** Rows in an **`events` Iceberg table** (queryable history of alarms) plus real-time sinks (webhook, Kafka, SNS/SQS, MQTT topic). Generalized to any event type and any event stream in F3 ([spec 37](0037-data-to-events.md)).

### Rule state without a server (draft — Q17, #110)
| Rule type | State needed | How it works serverless |
|-----------|--------------|-------------------------|
| Stateless (threshold, range, schema) | None | Runs anywhere, any instance |
| Short windows (rate of change, flatline, z-score, hysteresis) | Small per-series state (last values, running stats) | Affinity via the source's partitioning (Kinesis shard / Kafka partition keyed by series), so one consumer sees a series in order. State is checkpointed with the source offset to object storage or the hot store, and restored on cold start. |
| Absence of data (heartbeat, missing data) | "Last seen" per series | Can't be triggered by data that never arrives. A **scheduled sweep** (e.g. EventBridge every minute, or a timer in the container) checks the last-value index / hot store for overdue series. |

### Today: the quick start's Lambda handler
Until the library exists, [`examples/aws-lambda`](../examples/aws-lambda) is the Lambda form: one file that loads
readings from Kinesis, SQS, and S3 with `Table.append` and the event's own batch id, so a batch that comes again while
its id is remembered loads nothing twice. Until [#256](https://github.com/polythings/timelake/issues/256) is fixed,
several functions on one table can lose rows: opening the lake in every call makes that unlikely, not impossible. What
it can't read goes to `rejected/` in the lake bucket with the reason, before the rest commits, and never fails the
batch. Its tests run offline on recorded events; `bench/e2e/kinesis.py` runs it on AWS and checks every row ([spec
44](0044-timebench.md)).

### Scaling
- Horizontal.
- Stateless stages scale freely.
- Stateful rules scale with the number of source partitions.
- Containers use consistent hashing on the series key when the source has no partitioning (e.g. MQTT).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D11 | Ingestion is a library-first pipeline (ingest + rules) deployable embedded, as AWS Lambda, as a container, or at the edge ([spec 36](0036-ingest-and-rules.md)) | Accepted |

- **Commit every 10 s by default**, not the 60 s first planned: a sender waits for the commit, and HTTP clients give up
  after about 30 s. It costs six times the commits; `buffer.max_age` changes it.
- **Dead letters are a Timelake table**, so they need no other service and are queried like the data.
- **The configuration is YAML**, read with `yaml_serde`, the YAML organization's continuation of `serde_yaml`.
- **Numeric times need a unit.** Guessing seconds or milliseconds from the size would store wrong times silently.

## Open questions and issues

- [#48](https://github.com/polythings/timelake/issues/48) Batch ids are forgotten when their snapshot expires
- [#256](https://github.com/polythings/timelake/issues/256) An append by a writer that was idle while others committed can be lost
- [#54](https://github.com/polythings/timelake/issues/54) Ingest: backpressure and limits; what remains belongs to the HTTP input
- [#270](https://github.com/polythings/timelake/issues/270) Question: which defaults and settings `timelake-ingest` should have
- [#109](https://github.com/polythings/timelake/issues/109) Question: rule engine scope, a rules DSL or YAML presets with a SQL escape hatch
- [#110](https://github.com/polythings/timelake/issues/110) Question: rule state on Lambda, and the sweep cadence for heartbeat rules

## History

- 2026-10-11: D11 accepted (SPEC.md §13)
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 35; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-23: the quick start's Lambda handler is a tested file. The end-to-end run on AWS found #256: an idle
  function's commits were lost.
- 2026-12-23: the library: configuration, decoding, SQL processors, buffering, batch ids, dead letters, limits
- 2026-12-23: processors see the whole client batch, and dead letters have the record as sent (review of #266)
