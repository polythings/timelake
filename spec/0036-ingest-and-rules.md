---
number: 36
title: Ingestion and rules
area: Services
status: in-progress
updated: 2026-12-25
versions: [unreleased]
related: [2, 11, 14, 37, 42]
issues: [48, 109, 110, 270, 426, 446]
---

# 36. Ingestion and rules

**In progress** · updated 2026-12-25 · versions unreleased · milestones: [Seconds-fresh data and ingestion](milestones/fresh-data.md), [Technical preview](milestones/technical-preview.md)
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
  one bad record and stores `3.7` in an int column as 3. Values a column can't hold are rejected, whole numbers in
  floats included; only fractions are rounded, and times cut to microseconds.
- **Records inside a message** (`nested.rs`): `decode.envelope` names the field of a JSON object that has the message,
  as base64 or text, and compressed if need be, and `decode.records` the field with an array of records. The fields
  around a record become defaults of its row, so they cost no more than `set` does, and the nearest one counts. A dead
  letter is the same objects with only this record in them, and is read the same way again. Both are settings and not a
  processor's work, since the columns that records are read as have no nested types. A format that the pipeline doesn't
  know is stored as bytes, or decoded before it.
- **A batch can have several messages** (`payload.rs`), each with its source and fields of its own: a broker's messages
  are small, and each batch has a cost. They are decoded together. If that fails, the halves are tried until the
  messages at fault are alone, since they only came at the same time.
- **Bodies are checked before they are read.** arrow-ipc trusts the lengths a stream claims, and allocates them. So
  every length in it (metadata, body, buffers, uncompressed size) is compared with the bytes that are there and with
  the memory a batch may take, `limits.max_held_bytes`, before the reader sees the stream. Decoding counts against the
  same limit as it goes. A batch over it, or one that makes reading panic, is one dead letter, and the pipeline goes
  on. The time is bounded too: a few bytes can make the reader clear 4 MiB for an LZ4 block, decompress the same buffer
  again, copy a dictionary, or go through all columns to find one. `tests/garbage` sends random and damaged bodies, and
  one of each of these.
- **Processors see one client batch**, all of it. When a value makes one fail, the decoded records are halved and all
  later steps run again, until the records at fault are alone. That is only right for queries that make rows of each
  record by itself, which the pipeline reads from the query plan. With an aggregate, a window or a `LIMIT` the whole
  batch is rejected, also for a record that can't be decoded: a total without some records would be wrong without
  anyone knowing. The halving goes level by level, and ends once a batch is known to have more bad records than
  `limits.max_bad_records`, since each part costs a query plan, and later batches wait. What still fails is rejected in
  groups. A batch within the limit loses no good record.
- **Dead letters have the record as it was sent**, whichever step it failed at. Because the halving works on the
  client's records, a rejected row never has to be traced back through a query.
- **Acknowledged** means committed to the table, and rejected records to the dead-letter table. Nothing is acknowledged
  from memory. Dead letters are written before the rows, so a crash can repeat them but not lose them.
- **With other writers:** a process that held a table while others committed past metadata expiry could lose its next
  append and report it as committed, until the engine checked every commit after its write (#256,
  [spec 2](0002-commits.md)). The test is `a_flush_after_many_commits_by_another_writer_loses_nothing`.
- **When the table changes** under the pipeline, it reads later batches into the new schema: all of those that are sent
  after the first commit to the changed table was acknowledged. If the rows it holds don't fit it, or the table was
  dropped or replaced, it stops with the reason. A replaced table can be for other data and doesn't know the earlier
  ids, and the senders still have what wasn't acknowledged, so stopping loses nothing.
  `outputs.table.when_replaced: continue` goes on with it, if the rows fit and the configuration works with the new
  table (#296).
- **Redelivery:** a client's batch id, with the names of the pipeline and the input, is recorded in the snapshot
  summary ([spec 2](0002-commits.md)), looked up on every commit attempt, and forgotten when the snapshot expires (#48).
  So each batch with an id is an append of its own; batches without one share an append under a new id, which makes the
  pipeline's own retries safe. Only neighbours share one, so that commits keep the order of arrival (below). A batch
  sent again while the first is still in the pipeline shares its receipt. Instances that share the work need the same
  pipeline name, and different pipelines on one table different names. The table knows a batch by
  `<pipeline>/<input>/batch/<id>`. The names can't have a slash, so two batches never share a key. If the form ever
  changes, the new one has to begin with a character that names can't have.
  Measured on local S3 with 20 ms per request (2026-12-23): 50 batches of 1,000 records in one flush took 481 requests
  with ids and 27 without, setup included, so about nine requests per batch with an id. An id is remembered for about
  the last 100 commits to the table by any writer (`max-snapshots`).
- **Of two copies of a row, the one accepted later counts**, and in one batch the later record. Batches are decoded a
  few at a time and taken over in the order they arrived, each gets a later insertion time than the one before, and
  commits follow that order too: it decides on a table without an insertion time, and when records bring the same one.
  Processors are SQL, which promises no order, and a hash join gives its rows in that of the lake table. So each
  record's number goes through the query as a column that the query doesn't see, and the result is sorted by it where the
  plan lost the order. That works for rows made of one record each. For others, as after a `GROUP BY`, the query
  decides: refusing two rows for one reading would reject the whole batch over a copy that may not matter.
- **`commit_per_batch_id: false`** makes a flush one commit without ids, on tables with dedup only. The sender isn't told
  of duplicates, and since the copy that arrived last wins ([spec 12](0012-late-data-and-dedup.md)), a batch sent again
  after a correction undoes it. The default stays exact.
- **One interface for that check** (`destination.rs`): an append of several batches answers *written*, *all known* or
  *some known*, and in the last case the flush is sent again without the known ones. When the engine takes several ids
  per commit and keeps them beyond snapshot expiry, only this file changes.
- **Memory:** every accepted batch counts against `limits` until it is committed, with its rejected records; over the
  limit `push` refuses before decoding (#54), and what is buffered is committed. Writes that fail are tried again
  without end, so a store that is down fills the pipeline. A batch is counted at three points:
  - When it is accepted, with what it keeps in memory as it was received. This comes before any work on it, and a batch
    that doesn't fit is refused. A few Arrow rows of a large batch are then copied, so that they don't keep all of it.
  - While it is decoded, before each step that makes something of what the client sent: a record's row, the values of an
    Arrow batch written out with the defaults of its other columns, a dead letter's text. One batch may take as much as
    all of them together, and at most 1 GiB. A batch over that is one dead letter, as it was received.
  - When it is ready to be committed, with what its rows and dead letters keep in memory. This can go over the limit,
    and then keeps later batches out.

  Two things aren't limited beforehand. Up to four batches are decoded at the same time, each against the limit for one,
  so together they can take more than `max_held_bytes` for a while. And what a processor makes of a batch can only be
  counted once it is there, since nothing says how large the result of a query will be. The query is the operator's own.
  If it makes rows by a number in the record, as `unnest(range(0, n))` does, whoever sends the records decides how many;
  the docs say so.
- **HTTP** (`http.rs`, feature `http`): a request costs its token check first, then room in the pipeline, its body,
  decompression, and decoding, each only if the one before passed (#54). It is answered after the commit, or with 503
  before the client's own timeout; an `Idempotency-Key` makes the retry safe. It listens on localhost unless told
  otherwise, and beyond that needs a token or `allow_anonymous`. Connections (`timelake-service`) have a limit in number, in
  how long they may take for a request, and in how long they may read nothing of an answer: a gateway that lost its
  network would otherwise keep one open for good, and each takes a file handle that the pipeline may need for its
  storage. An answer that needs no token ends its connection. A body takes room in the pipeline as it arrives, not when
  it is announced.
- **Line protocol**: the measurement is a field like the others, so without a column the line is rejected. Two
  measurements can have the same tags, time, and field names, and would replace each other in a table that keeps one row
  for each series key and time. For the same reason a line none of whose fields has a column makes no row with
  `unknown_fields: ignore`. Lines of one request with the same measurement, tags, and time are one point, as in
  InfluxDB, and make one row (`points.rs`, `decode.join_lines`). They are compared as they were sent, not by the table's
  series key and microseconds, so that two points aren't mixed. If one of them doesn't fit, all are rejected: the
  corrected line, sent alone, would replace the row of the others. Lines in different requests aren't joined
  ([#426](https://github.com/polythings/timelake/issues/426)).
- **Kinesis** (`kinesis/`, feature `kinesis`, in the default): it uses `object_store` to sign and send the four calls it
  needs, so it brings no AWS SDK. One process reads all shards of a stream.
  - **How far it has read** (`positions.rs`) is in numbered files,
    `<table>/ingest/<pipeline>/positions/<input>/v<n>.json`, each created only if it isn't there, as commits are. The
    process that wrote the newest one reads. A file names the next batch, with where its records end in each shard and
    which gaps it found, before the batch goes to the table. Whoever takes over reads it again and sends it under the
    same id.
  - **A batch that is read again has exactly the records it had**, with the same insertion times, also after shards
    were split or merged and with records that were packed together. The table looks only at the id, so it depends on
    this. Records of shards that were found later stay out, and a shard is only read once its range of hash keys is
    known, since packed records of other shards couldn't be left out otherwise. What the stream has deleted in the
    meantime is missing the second time, and is reported as a gap.
  - **Two processes** (a rolling update, or a standby) don't stop each other in turns: one that waits takes over when
    the other gives up, or when it has seen no new file for `takeover_after`. It measures that itself, so clocks aren't
    compared. Before each attempt to commit, a process that hasn't written a file for that long looks whether it still
    reads.
  - **The insertion time comes from the stream**: the time of arrival, made to ascend within a shard with the sequence
    number. So a record that is written again, by anyone and at any time, has the rank it had, and can't replace a
    correction. What is left is a process that stands still between its last look and the commit until the table has
    forgotten the batch id (#48): then rows are there twice, which matters without `dedup` only.
  - **A time to begin at is a place in the stream, not a filter.** Kinesis starts at the first record that arrived then
    or later. Its times are approximate, and records behind that one can have arrived a few ms earlier. They count, or
    a batch wouldn't have the same records when it is read again, and a later value could be left out for an earlier
    one. So after the start nothing goes by the time of a record. A shard after a split or a merge is read from its
    first record on, if one of those before it had a record that counted. A stand-in for Kinesis has to do the same.
    That goes by the stored positions, so the next process does it, too.
  - **`start: newest` is a time**, which the first process takes from its clock and stores before it reads (`start` in
    the files). Shards that come of a split before a record was read begin at that time as well. If each began at its
    own newest record, what arrived before the program found it would be missing.
  - **Resharding:** a shard is read once all that it came from are at their end: its parents, theirs, and so on. Its
    parents alone aren't enough. When a batch is read again, a shard without records in it is at its end from the
    start, whatever was before it. One that the stream has deleted counts as read, with a gap if it wasn't. Lost
    records are a line in the log, a dead letter, and a metric; `on_gap: stop` ends the service instead.
  - **The model** (`model.rs`) runs these parts as they are, with a stream, a store, and a clock that are made up.
    Processes end or stand still at each step, for longer than the table remembers ids, and thousands of random
    histories have splits, merges, refused calls, lists of shards that are late, and records that expire. Each record
    has to be in the table or in a reported gap, the later value has to count, and a batch that comes again has to be
    the same.
  - Records that Amazon's producer library has packed together are taken apart (`packed.rs`). A decoder of one's own
    gets the records of a key in order, which leaves room for formats with state.
- **As a service** (`service.rs`, `main.rs`, feature `service`): the program `timelake-ingest FILE` opens the inputs
  and answers `/health`, `/ready`, and `/metrics` at an address of its own, whose connections have limits too
  (`timelake-service`). On SIGTERM it takes no more requests, commits, answers those that wait, and exits. A second signal, or
  one while it opens the table, ends it at once. It exits with the reason if the pipeline stops by itself. It is a
  binary of its own, not a command of `timelake`: nothing published may depend on this crate yet, and whether it joins
  the CLI is decided at release time.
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
- **How far a stream was read is stored next to the table** (#450), in numbered files, not in DynamoDB: a pipeline then
  needs no other service and no disk. A process reads a whole stream alone. Several that share the shards of one are
  left to AWS Lambda, which keeps the positions itself.
- **After a gap in a stream, reading goes on** and says so. Waiting would only make the gap larger. `on_gap: stop` is
  for those who want to look first.
- **Numeric times need a unit.** Guessing seconds or milliseconds from the size would store wrong times silently.

## Open questions and issues

- [#48](https://github.com/polythings/timelake/issues/48) Batch ids are forgotten when their snapshot expires
- [#426](https://github.com/polythings/timelake/issues/426) Line protocol: fields of one point in different requests replace each other
- [#270](https://github.com/polythings/timelake/issues/270) Question: which defaults and settings `timelake-ingest` should have
- [#446](https://github.com/polythings/timelake/issues/446) Acknowledge after the commit, not after the compaction that follows it
- [#492](https://github.com/polythings/timelake/issues/492) Read Sparkplug B
- [#493](https://github.com/polythings/timelake/issues/493) Kinesis: enhanced fan-out
- [#109](https://github.com/polythings/timelake/issues/109) Question: rule engine scope, a rules DSL or YAML presets with a SQL escape hatch
- [#110](https://github.com/polythings/timelake/issues/110) Question: rule state on Lambda, and the sweep cadence for heartbeat rules

## History

- 2026-10-11: D11 accepted (SPEC.md §13)
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 35; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-23: the library: configuration, decoding, SQL processors, buffering, batch ids, dead letters, limits
- 2026-12-23: processors see the whole client batch, and dead letters have the record as sent (review of #266)
- 2026-12-23: other processes can commit to a pipeline's table (#256)
- 2026-12-23: ids belong to an input, bodies are checked before they are read, the search for bad records ends, and a
  pipeline whose table changed goes on or stops (second review of #266)
- 2026-12-24: at which points a batch is counted against the memory limits (review of #348)
- 2026-12-24: the HTTP input, with InfluxDB line protocol; #54 done
- 2026-12-24: the lines of one point are one row (#424)
- 2026-12-24: the program `timelake-ingest`, with health, metrics, and a stop that commits
- 2026-12-24: the later of two copies of a row counts, also after a join and with an insertion time that records bring
- 2026-12-25: serving HTTP is the crate `timelake-service`, shared with the REST catalog (spec 32)
- 2026-12-25: records in an envelope and in an array, and batches of several messages
- 2026-12-25: the Kinesis input, with its positions next to the table (#450)
