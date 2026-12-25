---
number: 36
title: Ingestion and rules
area: Services
status: in-progress
updated: 2026-12-25
versions: [unreleased]
related: [2, 11, 14, 37, 42]
issues: [48, 109, 110, 113, 270, 426, 446, 482, 483, 484, 485, 486, 488, 490, 492, 493]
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

- **Steps:** queue → decode, processors (SQL over `batch`), fit to the table (`limits.max_decoding_batches` at a time,
  results in order) → buffer → dead letters → rows → acknowledgements. One flush commits at a time while the next buffer fills.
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
  groups, each with the records of one message, since a dead letter names where its message is from. A batch within the
  limit loses no good record.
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
- **Redelivery:** a client's batch id, with the names of the pipeline and the input, is committed with the batch's rows
  ([spec 2](0002-commits.md)), looked up on every commit attempt, and known for `batch-id-retention` after that (#48).
  The batches of a flush are one append with all their ids, 1,000 at most. Those without one share a new id, which makes
  the pipeline's own retries safe; only neighbours share one, so that the append has the rows in the order of arrival
  (below). A batch sent again while the first is still in the pipeline shares its receipt. Instances that share the work
  need the same pipeline name, and different pipelines on one table different names. The table knows a batch by
  `<pipeline>/<input>/batch/<id>`. The names can't have a slash, so two batches never share a key. If the form ever
  changes, the new one has to begin with a character that names can't have.
  Measured on local S3 with 20 ms per request (2026-12-23): 50 batches of 1,000 records in one flush took 481 requests
  with ids, one commit each, and 27 without, setup included. In Python (2026-12-25), 50 appends of 1,000 rows with an
  id each take 576 requests, one append of all rows with the 50 ids 11, and one without ids 10.
- **Of two copies of a row, the one accepted later counts**, and in one batch the later record. Batches are decoded a
  few at a time and taken over in the order they arrived, each gets a later insertion time than the one before, and
  commits follow that order too: it decides on a table without an insertion time, and when records bring the same one.
  Processors are SQL, which promises no order, and a hash join gives its rows in that of the lake table. So each
  record's number goes through the query as a column that the query doesn't see, and the result is sorted by it where the
  plan lost the order. That works for rows made of one record each. For others, as after a `GROUP BY`, the query
  decides: refusing two rows for one reading would reject the whole batch over a copy that may not matter.
- **Without an id** a batch sent again is written again, and since the copy that arrived last wins
  ([spec 12](0012-late-data-and-dedup.md)), it can undo a correction. A setting that made one commit of a flush by not
  recording ids (`commit_per_batch_id`) is gone, since the ids no longer cost a commit each.
- **One interface for that check** (`destination.rs`): an append of several batches answers *written*, *all known* or
  *some known*, and in the last case the flush is sent again without the known ones.
- **Memory:** every accepted batch counts against `limits` until it is committed, with its rejected records; over the
  limit `push` refuses before decoding (#54), and what is buffered is committed. Writes that fail are tried again
  without end, so a store that is down fills the pipeline. A batch is counted at three points:
  - When it is accepted, with what it keeps in memory as it was received. This comes before any work on it, and a batch
    that doesn't fit is refused. A few Arrow rows of a large batch are then copied, so that they don't keep all of it.
  - While it is decoded, before each step that makes something of what the client sent: a record's row, the values of an
    Arrow batch written out with the defaults of its other columns, a dead letter's text. One batch may take as much as
    all of them together, and at most 1 GiB. If it takes more, its messages are read apart, and each that doesn't fit is
    a dead letter, as it was received. What is around the records of a JSON message may take as much again while they
    are read: the decompressed message, and each field next to them. An Arrow message has no text of its own, so the
    texts of all that fail in a batch share the limit, and one without room is stored as Arrow.
  - When it is ready to be committed, with what its rows and dead letters keep in memory. This can go over the limit,
    and then keeps later batches out.

  Several batches are decoded at the same time (`limits.max_decoding_batches`), and the limit is for all of them
  (`room.rs`). Each may take an equal part of it. One that needs more waits in the middle of its records, until what
  arrived before it is committed, and then has the whole limit. Those behind it keep their parts, so while it is read,
  all of them can take nearly twice the limit. They can't be dropped or committed first without changing the order.
  - So it is decoded once. Starting again would need its bytes a second time, and give it other times of arrival.
  - What is buffered is committed at once then, not after `max_age`, since the batch waits for it. The first in line is
    the only one that asks, so two batches can't wait for each other.
  - It has to be this way for a stream. A message that is small as it is sent and huge as rows comes again after a
    restart, with the same ones beside it. If the process ran out of memory over it, it would do so each time.

  One thing isn't limited beforehand: what a processor makes of a batch can only be counted once it is there, since
  nothing says how large the result of a query will be. The query is the operator's own. If it makes rows by a number
  in the record, as `unnest(range(0, n))` does, whoever sends the records decides how many; the docs say so. Rows that
  grow are copied to a place of twice the size, so for a moment they take three times what is counted.

  The process needs more than the limit: the engine's metadata cache, sorting and encoding a commit, compaction, and
  what the allocator keeps. That last part is the largest on Linux with glibc
  ([#526](https://github.com/polythings/timelake/issues/526)). The commit of a dead letter takes about nine times its
  text ([#539](https://github.com/polythings/timelake/issues/539)). The page names the measured peaks.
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
    `<table>/ingest/<pipeline>/positions/<table id>/<input>/v<n>.json`, next to the rules' state, each created only if
    it isn't there, as commits are. A drop deletes them, so for a new table of that name reading begins at `start`. The
    process that wrote the newest one reads. A file names the next batch, with where its records end in each shard and
    which gaps it found, before the batch goes to the table. Whoever takes over reads it again and sends it under the
    same id. The next file says that the batch is in the table. It comes with the next batch, or within 15 s of the
    last one by default: after one and a half times `max_age`, so that a stream with records all the time gets one file
    for each batch, but after no less than a third and no more than half of `takeover_after`.
  - **A batch is written once, without a time limit.** The table forgets the ids of old batches, so those of an input
    have ascending numbers, too, and the table keeps the last one ([spec 2](0002-commits.md)): it knows a batch with
    that number or a lower one. It needs them in their order, or it would take a batch that comes later for known. So an
    input commits one batch at a time, and a test fails if one comes after a higher number. A process that takes over
    goes on after the higher one of the table's number and the file's: somebody can have deleted the files. After a
    rollback the table's is the lower one, and the input goes on where it was, without the rows that were rolled back.
  - **One case is left in which rows are there twice** with `dedup` off: a process stands still between its last look at
    the files and the commit, and the next one, with a lower limit, makes smaller batches of that one. The first batch is
    written if none of those is in the table by then. Closing this takes a commit that depends on the last number not
    having changed, for a case that needs two rare things at once.
  - **A batch that is read again has exactly the records it had**, with the same insertion times, also after shards
    were split or merged and with records that were packed together. The table looks only at the id, so it depends on
    this. Records of shards that were found later stay out, and a shard is only read once its range of hash keys is
    known, since packed records of other shards couldn't be told apart otherwise. What the stream has deleted in the
    meantime is missing the second time, and is reported as a gap.
  - **Two processes** (a rolling update, or a standby) don't stop each other in turns: one that waits takes over when
    the other gives up, or when it has seen no new file for `takeover_after`. It measures that itself, so clocks aren't
    compared. Before each attempt to commit, a process that hasn't written a file for that long looks whether it still
    reads.
  - **The insertion time comes from the stream**: the time of arrival, made to ascend within a shard with the sequence
    number. So a record that is written again, by anyone and at any time, has the rank it had, and can't replace a
    correction.
  - **A batch that takes too much memory comes in parts.** How large the rows of a batch are shows only when they are
    there, and an answer of the stream can have 10 MiB. If they take more than `limits.max_held_bytes`, nothing is
    written, and nothing is rejected: the input halves the batch, stores the first half in its files with an id of its
    own, and learns from it how large the next ones may be. Before that, the table is asked whether it has the whole
    batch, from a process with a higher limit. A single record isn't split. If a producer library has packed so many
    into it that their rows don't fit, those without room are dead letters. A packed record can have six bytes and
    takes some hundred in memory, so one with too many of them is a dead letter as a whole.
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
  - **What the stream has deleted** (`kept.rs`) isn't what its retention says today, since somebody can have changed it.
    The files say until when the stream has surely deleted, as the latest that anybody saw. Between two looks that are
    more than a minute apart it can have been told a shorter time, and a longer one again, so it can have deleted all
    that is older than 24 hours, the shortest time there is. Then it is asked for a record that was read before: the
    last one of the shard, or of another one, since it deletes by age. If it still has that one, nothing after it is
    missing. If it doesn't, records *may* be lost, which is a gap, too.
  - **A stream that is deleted and created again** is another one, known by the time of its creation. Kinesis refuses the
    sequence numbers and the pointers of the first one, but has a place for every time, in shards of the same names. So
    each new pointer is followed by a look at the stream, or records of the second one would count as those of the
    first, and would be there twice. A refused call asks for the list of shards, which finds the other stream: at once
    the first time, and then after waits that grow to 30 s. The first batch of the new stream has no records and says
    what is lost of the one before: all that arrived between the last read and the new stream's creation, with the batch
    that was on its way. The numbers of the batches go on, as the table is the same. The new stream is read from its
    beginning also with `start: newest`, which is the time of the first process, and what it has deleted by then is a
    gap like any other.
  - **A gap covers too much rather than too little.** Where nobody saw when a loss began or ended, its report has the
    earliest beginning and the latest end that are possible, and says so. For a shard that was made of others, of which
    one came and went unseen, that is what was read for sure before any of them ended. A shard that was deleted before
    anybody read it may be lost, and not surely, if the input begins at a time by which it can have been closed.
  - **A list of shards can be out of date.** It can lack shards, also those that a process before has read. Those that
    have to be there are asked for again every 10 s: one with records to read, and what goes on with the keys of a closed
    one. A shard that isn't listed any more is only given up as deleted if the stream says so for that shard. A list can
    also have shards again that were read, deleted, and left out of the files. They are known by what was made of them.
    One that was deleted before anybody saw it can come, too: it had ended before those that were made of it began.
  - **A reader that gets nowhere says so.** A shard of which nothing comes into the table for 10 minutes, although this
    process reads, is an error in the log with the reason, and in the metric `stream_stalled_shards`. A call that fails
    for a minute, for the list or for any shard, is in the log and in `stats().failing`, too, and `/ready` says no. A
    shard that others read too much of isn't such a failure. The process keeps its place all the same, so one that
    stands by doesn't take over ([#554](https://github.com/polythings/timelake/issues/554)).
  - **The model** (`model.rs`) runs these parts as they are, with a stream, a store, and a clock that are made up.
    Processes end or stand still at each step, for longer than the table remembers ids, and thousands of random
    histories have splits, merges, refused calls, lists of shards that are late, records that expire, a retention that
    is raised and lowered, times without any process, and limits that a batch doesn't fit. Each record has to be in the
    table or in a reported gap, the later value has to count, and a batch that comes again has to be the same. Once
    nothing goes wrong any more, every shard that the stream has is read to its end in bounded time. CI runs a fixed set,
    with all those that ever found a mistake, and a weekly job runs others each time.
  - Records that Amazon's producer library has packed together are taken apart (`packed.rs`). One whose key belongs to
    another shard is a dead letter: the library sends it again, but another program that packs records may not, and
    then it would be missing without a trace. A decoder of one's own gets the records of a key in order, which leaves
    room for formats with state.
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
  - Threshold and range (with hysteresis): built, `range`
  - Rate of change / spike: built, `rate_of_change`
  - Flatline or stuck sensor: built, `flatline`
  - Missing data / heartbeat timeout: built, `missing_data`
  - Any condition on one row, in SQL: built, `sql`
  - Out-of-order or late beyond tolerance
  - Unit and schema anomalies
  - Statistical anomalies (rolling z-score, EWMA)
- **Outputs of rules:** Rows in an **events table** (queryable history of alarms), built, plus real-time sinks (webhook, Kafka, SNS/SQS, MQTT topic). Generalized to any event type and any event stream in F3 ([spec 37](0037-data-to-events.md)).

What is built, in `crates/timelake-ingest/src/rules` ([docs](https://timelake.dev/docs/ingestion#rules)):

- **After the commit, before the acknowledgement:** rows → state with its events → events table → acknowledged. A process
  that ends between two of them leaves the batches unacknowledged, so they come again. Batches that are in the table
  already are looked at too, since the process that committed them may have ended before it got to the rules. Rows that
  the state has seen are left out; the events that were found in them are in the state.
- **A batch that is sent again is looked at as the table has it** (`stored.rs`). What is made of it the second time can
  be something else: a record without a time gets that of its arrival, a processor can join a table that has changed
  since or go by the clock, and the processors can be other ones after a restart. An event would be about a row that
  isn't there, or missing. So the rules get the rows that the first commit added, which the engine reads by the batch's
  id (`Table::rows_of_batch`), in the order in which they were sent: files are sorted by time. Rows that aren't among
  those sent this time come before the first later one of their series.
  - They come from the files that the commit wrote, not from the table as it is now. Those are there as long as the
    commit's snapshot, also after a compaction, and have no rows of other batches: if the rules look at rows, each batch
    with an id is an append of its own.
  - Only the table can tell whether the rules have seen a batch: neither the rows that are made of it now nor the state
    say what was stored. So a process reads each batch that comes again, but only once: it keeps the ids of the last
    10,000 that it has shown to the rules. A source that sends thousands of batches again after a restart costs a few
    requests for each, eight batches at a time.
  - Of a batch without any rows this time, the table's newest version tells whether it has some of the first time. One
    look is for all such batches of a flush. If the table's history has forgotten the batch
    ([#48](https://github.com/polythings/timelake/issues/48)), it is acknowledged like one that never had rows. The
    rules may have missed those that the table has then, and no counter says so.
  - If the snapshot has expired, or its files are gone, nobody can tell the batch's rows from others. The rules then
    look at the rows that were sent, without those that have the time of their arrival, because nobody can tell any
    more which time these have in the table. They have a counter of their own, since an event may be missing. Leaving
    out the whole batch would lose events, if it comes again long after a process ended. The table knows ids for
    longer than it keeps snapshots ([#48](https://github.com/polythings/timelake/issues/48)), so this can happen to
    every batch that comes late.
  - A read that fails is repeated until it works, as an append is, and the batch isn't acknowledged before.
- **Every incident is raised once and cleared once,** also with several processes on one state, of which any can end or be
  held up at any step (`journal.rs`; `rules/tests.rs` tries it out).
  - Only one process can store the next state. The others have told nobody what they found, and look at their rows again.
  - The next state doesn't have the events of the one before. So whoever reads a state, a process that starts or one
    that was refused, writes its events to their table before anything else.
  - Events that are in the table already write nothing: they are appended under an id that is made from theirs. The
    number of the state wouldn't do, since the numbers begin anew if somebody removes the files. If the table has
    forgotten the id ([#48](https://github.com/polythings/timelake/issues/48)), it gets the same rows again, which
    `dedup` leaves out. That is why an events table with `dedup` off is refused.
  - A process that starts writes the events of `_all` and `_missing_data` at once. Those of a named part wait for its
    next rows. They come for certain: a source with parts sends again what wasn't acknowledged.
- **The same rows give the same events.** What a rule finds depends on the rows, the order they arrived in, and the
  state, and on nothing else. That is why `for` goes by the times of the rows, why conditions can't use `now()`, and why
  a row counts only if it is newer than every earlier row of its series: sorted within a commit, late rows would give
  other events if the batches were cut differently the second time. The price is that late rows raise nothing. One case
  is left: a row more than an hour ahead of the clock isn't looked at, unless its batch comes again when it is less far
  ahead. An event for it is true, since the row is in the table.
- **Conditions in SQL are about one row.** A whole `SELECT` over the committed rows would find what happened to be in one
  commit, and it has no way to say when an event ends. Aggregates, window functions, subqueries, and functions that
  aren't immutable are refused when the pipeline opens. A condition that fails on a row counts as null there; the row is
  found by halving, as for processors.
- **State** is a Parquet file per pipeline and part of the source,
  `<table>/ingest/<pipeline>/rules/<table id>/<part>/v<number>.parquet`: a row for each series and rule, with the time of
  the newest row of the series, and what the rule remembers (since when its condition holds, whether it raised an event,
  the reading to compare with). `_all` is the part of sources that have none, and `_missing_data` that of the sweep; names
  of partitions can't begin with `_`. It is written only if the state changed.
  - Each version is a file of its own (`numbered.rs`), created only if it isn't there, as for the versions of a table.
    So it needs no condition of a store that commits don't need, such as `If-Match`, and works on a local disk. If the
    number is taken, another process has written the part: the state is read again, and the rows are looked at again.
  - The two newest files are kept. A process that was held up for long can find its number free again, so it lists the
    files after it wrote one, and its file counts only if it is the newest. Two listings for each commit are the price:
    one to read, and this one. Its file doesn't become the newest later, and the next write deletes it.
  - If another process writes after that listing, it has read this state and builds on it. If it writes just before it,
    this process is refused although its state counted: it looks at its rows again, and they are late by then.
  - The events of a flush are in the same file, a row each in a column `event` that has the columns of their table. A
    file without events doesn't have the column.
  - The file's metadata has the version of its form, and a state of another version is an error, never an empty state. A
    new kind of rule adds columns, which an older file doesn't have, so that needs no new version.
  - The table's id is in the path. So a table that was created again begins anew, also if the drop left the files of the
    old one, as other engines can do it. A process that still runs for the old table has a folder of its own, and can't
    replace what is kept for the new one. The id is in the file's metadata, too, and a state of another table counts as
    none. `drop_table` deletes these files (`layout::is_timelakes`).
  - Parquet and not JSON, since it takes about a quarter of the time to write
    ([numbers](https://github.com/polythings/timelake/issues/110#issuecomment-8052536391)). With 100,000 series, the
    default of `max_rule_series`, and three rules, a file has 0.4 to 1.8 MB, depending on the values, and the rules add
    0.2 s to a commit with a row of each series, on a laptop's disk. With a million it is 5 to 15 MB and 2 s.
- **A rule whose column is gone is left out, and says why** (#522). Another program can drop or rename a column that only
  a rule reads. That is no reason to refuse readings, so they are stored, the other rules go on, and
  `stats().failing_rules`, a metric, and the log name the rule and the reason. `/ready` stays as it is: a restart
  wouldn't help. It is the same when the pipeline opens. What tells this from a mistake in the configuration is
  whether the rule works with a schema that the table had before (`Table::earlier_schemas`): one that never worked is an
  error. That needs the earlier schema in the table's metadata: if another program has removed it, as Iceberg's expiry
  can once no snapshot uses it, the rule looks like one that never worked, and the pipeline stops. The rule goes on from
  its state when the column is back.
  - A sweep for missing data makes its rules for the table's newest schema by itself, since the pipeline follows a new
    one only with the next batch, and no batch may come.
- **A series key with a wider type** (#522): the events table has the key's columns, so they get the wider type as well
  (`Table::widen_columns`). It can be wider than the key of a second table whose events it takes. The name of a series
  is the same in both types, so an open incident stays open.
- **When a Kinesis shard is split**, nothing has to change for the rules if the state is about the whole stream. The
  Kinesis input (#450) reads all shards in one process and has one part, `_all`. Who gives each shard a part of its own
  (`Batch::with_partition`) begins anew in the new shards, and an event that was open is raised again under a new
  `incident`. D41 changes that ([#485](https://github.com/polythings/timelake/issues/485)).
- **Missing data** is found by a sweep in the pipeline, every `check_every`, or by `Pipeline::sweep()` in a process that a
  schedule starts. It compares the newest row of each series, from the last-value index, with the clock. The time of
  the event is that of the last row and `after`, not that of the sweep, so it doesn't matter when or how often a sweep
  ran. A sweep that fails is tried again and doesn't stop the pipeline.
  - It reads the state first, and then loads the newest version of the table. The other way round, or with a version
    that the process has seen earlier, another process's state could be about newer rows. An incident that is over
    would be raised again, or one that is open be forgotten.
  - A row more than an hour ahead of the clock says nothing about when a device was last heard of, and the index has no
    other row of the series. So it raises and clears nothing. If the series has an open incident, the state has its last
    row before that, and rules with a longer `after` go by it. Finding that row for other series would be a query over
    the table's files at each sweep.
- **The events table is created when the pipeline opens.** Nobody is told of a batch before its events are written, so a
  table that can't be created, or that another pipeline created with other columns, would hold up every batch from the
  first event on.
- **A mistake in the rules doesn't keep rows out of the table.** If looking at a commit panics or fails, its rows are
  acknowledged, the log says why, and `stats().rule_errors` counts them.

### Rules, part 2: when a job is worth running
Not built yet; the table at the end of this section says what is. The rules above judge values. These also decide when
a job should run for a series: its data is there, something didn't come, or it is time. They write that as an event,
and [spec 37](0037-data-to-events.md) takes it to a queue. Rules look only at committed rows, and know nothing but
tables, columns, series, rules, and time.

```yaml
rules:
  - name: recompute                       # enough new rows for a job
    per: [site, pump]
    enough_rows: { count: 1000, span: 10m, max_delay: 1h }
    target: pump-efficiency
    sinks: [jobs]
  - name: no-answer                       # an expected event did not follow
    expected: { start: "kind = 'command'", expect: "kind = 'reply'", within: 30s, settle: 10s }
  - name: low-pressure                    # not while the pump is off
    where: tag = 'pressure'
    while: { per: [site, pump], where: tag = 'running', when: value = 1 }
    range: { column: value, min: 2, count: 3 }

rule_engine: { look_every: 5s, backlog: 10m }
```

| Kind | Settings | Events |
|---|---|---|
| `range`, `sql` | also `count`: that many bad readings in a row; with `for`, both have to be true | `raised`, `cleared` |
| `too_often` | `when`, `count`, `within`: that many rows within that time of each other | `raised`, `cleared` |
| `expected` | `start`, `expect`, `abort`, `within`, `settle` | `raised`, `cleared` |
| `missing_data` | also `repeat`, `never_sent`, `count_from: row` or `arrival` | `raised`, again with each `repeat`, `cleared` |
| `enough_rows` | `count`, `span`, `all_of`, `max_delay`, `after_delay: restart` or `keep` | `fired` |
| `window_complete` | `every`, `offset`, `all_of` | `fired` |
| `schedule` | `cron`, five fields in UTC, and `spread` | `fired` |

Every rule can also have:
- `per`: the columns of the series key that name its group. The default is all of them, so a group is one series. Rows
  are late or not by their series, and what a rule remembers belongs to the group. If the source has parts, a group has
  to come through one of them.
- `late_rows`: `ignore` (default) takes a row as a signal, so a late one adds nothing. `count` takes it as an
  occurrence, which counts once, whenever it arrives. For the kinds that count or wait for rows.
- `while`: a condition on the newest row of another series of the group `per`, in the order the rows arrive. Rows count
  only while it is true, and an open incident is cleared when it no longer is. Before the first such row it is false.
- `min_interval`: at most one event for each rule and group in that time. What comes meanwhile is in the next one.
- `severity`, `target`, `params`, `sinks`, `enabled`, `on_change`, and `table`.

**What the clock decides** (D37). A clock can't give the same answer twice, and it doesn't have to: a decision is
stored once, with its events, before anyone hears of it, as for the rules on rows. A process that is refused forgets
what it decided and begins from the newer state. Three rules keep the clock's part small:
- Rows come first. If a row shows that a wait is over, that ends it. The clock only ends what no row has ended.
- An event has the time of the deadline, not of when somebody noticed. So it is the same if it is found an hour later.
- `settle` is how long a verdict waits for rows that are delivered late. The times of the rows then say what came
  first.

`max_delay` counts from when the first waiting row arrived, so old rows that are sent late still get their time.
`count_from: arrival` does the same for devices with a wrong clock. Arrival times are part of the state.

**Deadlines.** All kinds have one state. `missing_data`, which has one of its own today (`_missing_data`) and reads the
newest row of every series with each sweep, joins it. A row of the state says when it is due. A process keeps the
deadlines in a queue in memory, and wakes for the next one, at most once a second. So the work grows with the rows that
arrive and with what is due, not with the quiet series.
- Rows from every writer count for `missing_data`, as today. So before it raises anything, it looks at the last-value
  index: another writer may have sent a row.
- `check_every` remains for what no deadline can tell: series that are new to the table, and incidents that another
  writer's row has ended.
- What the clock decides goes by the newest version of the table, never by one that the process remembers.
- Several processes wake for the same deadline. One stores the next state; the others read it, and nothing is due.
- Without a running process, `Pipeline::sweep()` handles whatever is due, in all parts of the source.
- While an input says that it is behind, no deadline of its parts is acted on: the rows may be on their way.

**A schedule for many series** has all its events in one second: 100,000 for 100,000 series. What that costs the state,
the events table, and a queue that takes ten messages at a time is measured before the kind is done. `spread: 5m` is
for when it is too much: each group has a place of its own within that time, made from its name. The event keeps the
time of the tick.

**After a long stop** (D38), one event stands for what was missed. Ticks and windows that were due become one event
that says how many. For rows more than `backlog` (10 minutes) behind the clock, the events of a rule and group are held
in the state and joined. They go out when newer rows arrive, or after a minute, unless the input is still behind. An
input that can't say how far behind it is can therefore cause one event a minute. `min_interval` holds and joins events
in the same way. `cleared` is never held if its `raised` went out, since an incident that is over shouldn't look open.
`backlog: off` gives every event by itself.

**A rule that can't run any more is set aside** (D52), for example because another engine dropped a column that only
the rule reads. A rule never keeps rows out of the table, so the pipeline goes on without it, and opens without it too.
That is an error in the log, a metric that stays above 0, and shown with the reason. The commits that it misses are
recorded as after a failure (below), and the rule goes on once it can. If the events table can't take the events any
more, all rules are set aside.

**Beyond `limits.max_rule_series`** (D53), the series with the oldest rows are forgotten, as today, but not without a
word:
- What is forgotten is decided after the comparison with the state before, never ahead of it. Today an event that was
  found in a series can get lost because the series is forgotten in the same step.
- An open incident that is forgotten is cleared, with the `reason` `forgotten`.
- The state has the time of the newest row that was forgotten. A row of an unknown series that isn't later than it
  doesn't count. So a batch that is sent again raises nothing again. A new series whose rows are older than that has to
  wait for a later one, and `stats().rule_skips` counts its rows.
- No rule looks at a forgotten series until its next row, `missing_data` included, and the look every `check_every`
  adds none while there is no room. The log, a metric with the number of forgotten series, and the command line say so.

**Occurrences** (`late_rows: count`) go around the check that leaves out late rows. An exact repeat doesn't count
(D47): a batch comes again if a process ended between storing the state and acknowledging, and a device may send a row
twice. So the state has the time and a hash of all values, without the insertion time, of the newest 1,000 occurrences
of each group and rule (`limits.max_occurrences`). The hash is of the row as the table has it, also for a batch that is
sent again. Beyond that limit, the time of the newest one that was forgotten is the border: a row that isn't later than
it doesn't count, and `stats().rule_skips` says so. So an occurrence can be left out, if it is older than the 1,000
newest, and none ever counts twice. Remembering the ids of batches instead wouldn't do: not every batch has one, and a
sender can cut the same rows differently the second time.

**Which series a row is of** is decided as the table decides it. The state names a series by its key as JSON, which has
no `inf` and no `NaN`: today both are written like a missing value, and are one series. They are to be written as text,
which a column of numbers can't have otherwise.

**If a rule fails on a commit** (D48), its rows stay in the table and are acknowledged, as today. But today they are
only counted, and for a rule that counts rows they would be missing for good. So:
- The rule alone is left out. The others look at the commit, and their state is stored.
- It is tried again twice, since a failure can pass, such as one for lack of memory. Then the state records what was
  skipped, in the same step as everything else: the rule, the commit, the span of its rows, their number, and the
  reason.
- That shows in the log, in a metric that stays above 0, in the command line, and over HTTP.
- What was skipped is looked at again when the pipeline starts, when the rule changes, and on `timelake-ingest rules
  retry`. A rule that counts takes the rows of the commit from the table. Any other judges the newest row of each
  series, since the earlier ones are late. The record goes away in the same step.
- If the commit's snapshot has expired by then, the rows can't be told from others any more. The record then stays, and
  says so, until somebody removes it with `retry --forget`. At most 100 records are kept for each part; more only raise
  the number.

**Rule sets** (D39, D40). Rules and settings that change while the service runs come from named rule sets, each stored
as `<table>/ingest/<pipeline>/rule-sets/<name>/v<number>.json`:

```json
{ "rules": [],
  "settings": [{ "rule": "overheated", "key": "high", "for": [{ "device": "p-17" }, { "device": { "like": "t-%" } }],
                 "max": 95, "params": { "job": "inspect" } }],
  "series": [{ "device": "p-99" }],
  "retired": [{ "device": "p-03" }] }
```

- **A change** is the next numbered file, so a rule set is replaced in one step, and two writers never lose each
  other's change. The same content writes nothing. The library, `timelake-ingest rules`, and HTTP write it, HTTP with a
  token of its own: who sends data shouldn't change rules. They also change one rule or one setting.
- **A process notices** by listing the pipeline's folder every `look_every` (5 s): one request that shows new rule sets
  and new states of other processes. It costs about $2.60 a month on S3. Whoever takes the change by HTTP has it at
  once.
- **Processes learn of a change at different times.** The state says which versions of the rule sets it was made with.
  A process that finds newer ones there reads those first, so no change is undone.
- **The rules of the YAML file are a rule set too,** `_file` (D51). It is stored when the pipeline opens, if it differs
  from the newest one. So the process that opened last decides, and one that still runs with an older file follows it.
- **No secrets.** Only rules are stored, never `outputs` or any other part of the file. `${NAME}` in a rule or a
  setting is an error, in the YAML file as in a rule set: its value would be stored in the bucket, and `params` goes
  into every event.
- **A rule set names sinks, and can't define any.** Only the YAML file says where events go. So nobody with the token
  for rules can make the service send to an address of their own. A rule that names an unknown sink is left out.
- **A rule that was away begins anew,** also if it comes back as it was. Each rule set says since which of its versions
  a rule has been there without a break. If that is later than the version that the state was made with, what the state
  remembers of the rule doesn't count. So it doesn't matter whether anybody looked at rows meanwhile. That goes for
  incidents too: one that ended while the rule was away must not hide the next one. What the state still has of a rule
  that is gone is removed with its next write, and is no reason for one: today each sweep writes a file for a
  `missing_data` rule that was renamed.
- **A rule belongs to one rule set.** The YAML file comes first, then the names in alphabetical order. Any rule set can
  have settings for any rule.
- **A setting** replaces limits and times of a rule, or its `severity`, `target`, `params`, and `enabled`, for the
  series or groups in `for`, by exact values or `like`. Each group has its own progress. Several settings with
  different `key`s apply side by side. Of those with the same key, exact values win, then the longest pattern, then the
  name of the rule set. `settings_only: true` is for a rule that applies nowhere else.
- **What can't be used is left out** and reported with the reason, and the rest applies. The YAML file remains strict:
  a mistake in it is an error when the pipeline opens, if the rule has never run. One that has run before is set aside.
- **Known and retired series.** `never_sent` counts from when a series was put into `series`. A retired one has no
  events, and its open incidents end.

**What a change does.** Each row of the state has two hashes of what its rule and setting were: one of the limits and
times, and one of the rest that matters. So a change is noticed also if it was made while nothing ran. Text,
`severity`, `target`, and `params` change nothing that a rule remembers. After a change of limits or times it goes on
with what it remembers (`on_change: continue`, the default) or begins anew (`restart`). Another kind, `where`, `per`,
or column always begins anew. Then the newest row is judged at once. If a rule is removed or disabled, or begins anew,
its open incidents are cleared. The events of all this have the `reason` `change`.

*Why files and not a Timelake table:* a rule set has to be replaced as a whole, removals included, and its number tells
processes which one is newer. A table has neither, and needs a commit and a scan where a file needs a PUT and a GET. A
table would be better for SQL, and for many more settings than planned. 10,000 settings are 1.8 MB of JSON. Since each
change writes its rule set again, a program that changes many should have several rule sets, such as one per customer.

**How much each commit writes** (D49, [#490](https://github.com/polythings/timelake/issues/490)). Today it is all of
the state: 0.4 to 1.8 MB for 100,000 series and three rules. At a commit every 10 s that is up to 16 GB a day, and at
one a second up to 155 GB, also if few series sent something. The requests are the same whatever the size: a PUT and
two listings, about $39 a month at one commit a second. The other form is a complete file now and then, and between two
of them files with only the groups that changed. Each is still the next number, created only if it isn't there, so who
may write and which file counts stay as they are. The complete form stays until the new kinds have added their columns,
and both are measured then. At 10 s it is good enough: encoding it takes 0.06 to 0.08 s on a laptop, less than 1% of
the time. At one commit a second that is up to 8% of a core, and there the other form has to show what it saves. It
saves nothing if every series is in every commit. How long the upload to S3 takes isn't measured yet for either form.

**A table that is created again** under its old name is another table. Today both have the same files, so a process
that still knows the old one can take the next number, and the new one then forgets its open incidents. The folder of
the state gets the table's id, `rules/<table-id>/<part>/`, so that the two never meet. Dropping a table removes all of
`ingest/`, the rule sets included; the rules of the YAML file are stored again when the pipeline opens.

**When a shard is split or merged** (D41), the memory of a series moves to the part through which its rows arrive. A
part that meets a series it doesn't know looks for it in the states of the other parts. The old part marks it as moved,
and keeps it until the new part has stored it, so a process can end between the two. A moved series has no deadlines in
the old part. Nobody has to tell the pipeline what was split, so it also works when partitions are added to a Kafka
topic. The Kinesis input ([#450](https://github.com/polythings/timelake/issues/450)) reads all shards in one process
with one state, and doesn't need it. AWS Lambda does: there, each shard has a part. The source has to send the rows of
a series through one part at a time, as Kinesis and Kafka do with a key.

That isn't so for a rule whose group is larger than what the source keeps together, such as `per: [site, pump]` with a
stream that is split by device. The memory of a group would move back and forth with each batch. So the state counts
the moves of a group. With the third one within an hour, the rule is set aside, and the reason names the group and the
parts.

**Rows of other writers** (D42). `rule_engine.tables` names the tables that rules look at, and how: `rows: pushed`, as
they pass through the pipeline (the default for its own table), or `rows: committed`, commit by commit, whoever wrote
them. The state then says up to which commit it has looked, and is stored in one step with the events. Commits that
only rewrite files are left out. Within a commit, rows are taken in the order of their times. If snapshots expired
before they were looked at, that is a gap: it is reported, and the rules go on with the newest rows. The running
pipeline looks for commits every few seconds. A notification of the object store, or of a catalog, can start a process
that calls `Pipeline::sweep()` instead ([#113](https://github.com/polythings/timelake/issues/113)). A rule about two
tables needs the same columns for `per` in both.

**Requirements.** Built means in `crates/timelake-ingest`, unreleased. The letters are those of the requirements, not
of the decisions below.

| | Requirement | State | Issue |
|---|---|---|---|
| A1 | Enough new rows, over a time, from all of the named series | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A2 | `max_delay` for fewer rows | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A3 | A window is complete | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A4 | Nothing came: `after`, and cleared | built | |
| A4a | … again every `repeat` | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A4b | … series that never sent a row | planned | [#483](https://github.com/polythings/timelake/issues/483), [#484](https://github.com/polythings/timelake/issues/484) |
| A4c | … counted from the arrival | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A4d | … noticed within about a second | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A5 | An expected event did not follow | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| A6 | Too often | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| A7 | It is time (cron) | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A8 | Several bad readings in a row | `for` is built, `count` planned | [#482](https://github.com/polythings/timelake/issues/482) |
| A9 | Depends on another series of the group | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| B1 | A rule for a group | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| B2 | Series by exact value and pattern | `where` is built, settings planned | [#484](https://github.com/polythings/timelake/issues/484) |
| B3 | Settings and `params` per series, several by key | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| B4 | One setting for several groups | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| B5 | Signals and occurrences | signals are built, occurrences planned | [#482](https://github.com/polythings/timelake/issues/482) |
| B6 | Several tables, and rows of other writers | only `missing_data` sees them | [#486](https://github.com/polythings/timelake/issues/486) |
| C1 | `min_interval` | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| C2 | An event has a span and a number of rows | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| D1 | Rule sets, replaced in one step | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| D2 | Changed without a restart, also one at a time | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| D3 | What can't be used is left out and reported | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| D4 | `on_change` | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| D5 | The newest row is judged after a change | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| D6 | `enabled`, and trials without a sink | planned | [#484](https://github.com/polythings/timelake/issues/484), [#487](https://github.com/polythings/timelake/issues/487) |
| D7 | Known and retired series | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| E1 | SQS and webhooks, then more sinks ([spec 37](0037-data-to-events.md)) | planned | [#487](https://github.com/polythings/timelake/issues/487) |
| E2 | At least once, after the events table | planned | [#487](https://github.com/polythings/timelake/issues/487) |
| E3 | Refused for good: the dead-letter table | planned | [#487](https://github.com/polythings/timelake/issues/487) |
| E4 | `target` is copied and never read | planned | [#487](https://github.com/polythings/timelake/issues/487) |
| F1 | Nothing lost or raised twice over a restart | built for today's kinds | [#482](https://github.com/polythings/timelake/issues/482), [#483](https://github.com/polythings/timelake/issues/483) |
| F2 | A standby takes over within seconds | planned with the Kinesis input | [#450](https://github.com/polythings/timelake/issues/450) |
| F3 | The state goes along when a shard is split, for sources with named parts | planned | [#485](https://github.com/polythings/timelake/issues/485) |
| F4 | One event for what was missed | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| G1 | Rules in force, and what they wait for | planned | [#488](https://github.com/polythings/timelake/issues/488) |
| G2 | Metrics by rule and reason, and delays | planned | [#488](https://github.com/polythings/timelake/issues/488) |
| G3 | Health of each series ([spec 37](0037-data-to-events.md)) | planned | [#489](https://github.com/polythings/timelake/issues/489) |
| R1 | A rule that can't run any more is set aside, and rows go on (review of [#473](https://github.com/polythings/timelake/issues/473)) | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| R2 | Beyond the limit of series: nothing raised twice, and it shows | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| R3 | A rule that was away begins anew | planned | [#484](https://github.com/polythings/timelake/issues/484) |
| R4 | A process of a dropped table leaves the new one's state alone | in #473 | [#482](https://github.com/polythings/timelake/issues/482) |
| R5 | The events table takes a key column that got wider ([spec 37](0037-data-to-events.md)) | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| R6 | A commit that a rule failed on is recorded, and looked at again | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| R7 | What the state has of a rule that is gone causes no writes | planned | [#482](https://github.com/polythings/timelake/issues/482) |
| R8 | Series whose keys differ only in `inf` and `NaN` are two | planned | [#482](https://github.com/polythings/timelake/issues/482) |

Planned for 100,000 series with three rules each in one process, a commit every 1 to 10 s, and 10,000 settings.

### Rule state without a server (Q17, #110)
| Rule type | State needed | How it works serverless |
|-----------|--------------|-------------------------|
| Stateless (threshold, range, schema) | None | Runs anywhere, any instance |
| Short windows (rate of change, flatline, z-score, hysteresis) | Small per-series state (last values, running stats) | Affinity via the source's partitioning (Kinesis shard / Kafka partition keyed by series), so one consumer sees a series in order. State is checkpointed with the source offset to object storage or the hot store, and restored on cold start. |
| Absence of data (heartbeat, missing data) | "Last seen" per series | Can't be triggered by data that never arrives. A **scheduled sweep** (e.g. EventBridge every minute, or a timer in the container) checks the last-value index / hot store for overdue series. |

### Today: the quick start's Lambda handler
Until the library has a Lambda form, [`examples/aws-lambda`](../examples/aws-lambda) is it: one file that loads readings
from Kinesis, SQS, and S3 with `Table.append` and the event's own batch id, so a batch that comes again while its id is
remembered loads nothing twice. It opens the lake in every call, because with Timelake 0.7 and older several functions
on one table can lose rows ([#256](https://github.com/polythings/timelake/issues/256)), and that makes it unlikely. What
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
| D34 | A rule is a preset in the YAML file, or a condition in SQL on one row; not a language of its own, and not a whole query (#109) | Accepted |
| D35 | What the rules remember is a Parquet file per pipeline and part of the source, in the table's folder, each version under a new number (#110). It is written with the events that were found, before they go to their table | Accepted |
| D37 | The clock only ends waits that no row has ended. What it decides is stored once with its events, which have the time of the deadline. Alternative: no clock in rules, which leaves out delays, schedules, and what never came | Accepted |
| D38 | After a long stop, and within `min_interval`, the events of a rule and group are joined, never dropped. A `cleared` whose `raised` went out is never held. Alternative: an event for each, which floods a queue after an outage | Accepted |
| D39 | Rules and settings that change at runtime are numbered JSON files next to the table, one series of files per rule set, noticed by a listing every 5 s. Alternative: a Timelake table, which can't be replaced in one step | Accepted |
| D40 | After a change of its limits a rule goes on with what it remembers, unless `on_change: restart` says otherwise, and judges the newest row at once. Incidents of removed and disabled rules are cleared. Alternative: always begin anew, which raises every open incident again when a limit moves | Accepted |
| D41 | What is remembered of a series moves to the part through which its rows arrive. Alternatives: the caller names the parents of a shard, which AWS Lambda doesn't tell its functions; or parts by a hash of the series, which writes several files with each batch | Accepted |
| D42 | A table's rows are looked at as they pass through the pipeline, or commit by commit from any writer, never both. Polling is the default start of a look, and `sweep()` serves notifications (#113) | Accepted |
| D47 | Repeated occurrences are known by time and a hash of their values, for the newest 1,000 of a group and rule. Beyond that, too few can be counted, and never twice. Alternative: the ids of batches, which not every batch has | Accepted |
| D48 | A rule that fails on a commit is left out alone, and the state records the commit until the rule has looked at it. Alternatives: only count the failure, which loses rows for a rule that counts; or stop the pipeline, which keeps rows out of the table | Accepted |
| D49 | Each commit writes the complete state, which is good enough at the default of one every 10 s. Files with only what changed are measured once the new kinds have their columns, for one commit a second (#490) | Accepted |
| D51 | The rules of the YAML file are stored as a rule set, and the process that opened last decides. Alternative: each process goes by its own file, and two of them undo each other's changes while one replaces the other | Accepted |
| D52 | A rule that has run and can't any more is set aside, and the pipeline goes on and opens without it. A rule that never ran is an error, since it is most likely a typing mistake. Alternative: always an error, which keeps rows out of the table | Accepted |
| D53 | Beyond the limit of series, forgotten incidents are cleared, and rows of unknown series count only if they are later than all that was forgotten. Alternative: treat a forgotten series as new, which raises again when a batch is sent again | Accepted |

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

- [#426](https://github.com/polythings/timelake/issues/426) Line protocol: fields of one point in different requests replace each other
- [#270](https://github.com/polythings/timelake/issues/270) Question: which defaults and settings `timelake-ingest` should have
- [#446](https://github.com/polythings/timelake/issues/446) Acknowledge after the commit, not after the compaction that follows it
- [#492](https://github.com/polythings/timelake/issues/492) Read Sparkplug B
- [#493](https://github.com/polythings/timelake/issues/493) Kinesis: enhanced fan-out
- [#109](https://github.com/polythings/timelake/issues/109) Question: rule engine scope, a rules DSL or YAML presets with a SQL escape hatch (D34)
- [#110](https://github.com/polythings/timelake/issues/110) Question: rule state on Lambda, and the sweep cadence for heartbeat rules (D35; the cadence is a setting)
- [#113](https://github.com/polythings/timelake/issues/113) Question: commit-driven event trigger, object-store notification, catalog event or poll (D42)
- [#482](https://github.com/polythings/timelake/issues/482) Rules: groups of series, several bad readings in a row, too often, and expected events
- [#483](https://github.com/polythings/timelake/issues/483) Rules: triggers for enough new rows, complete windows, schedules, and missing data
- [#484](https://github.com/polythings/timelake/issues/484) Rules: change while the service runs, with settings per series
- [#485](https://github.com/polythings/timelake/issues/485) Rules: a series keeps its state when a shard is split or merged
- [#486](https://github.com/polythings/timelake/issues/486) Rules: rows of other writers, and several tables
- [#490](https://github.com/polythings/timelake/issues/490) Rules: store only what changed of the state
- [#488](https://github.com/polythings/timelake/issues/488) Rules: show what they wait for, over HTTP, in the command line, and as metrics

## History

- 2026-10-11: D11 accepted (SPEC.md §13)
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 35; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-23: the quick start's Lambda handler is a tested file. The end-to-end run on AWS found #256: an idle
  function's commits were lost.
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
- 2026-12-24: rules: range, rate of change, flatline, missing data, and conditions in SQL; events table and state
- 2026-12-25: serving HTTP is the crate `timelake-service`, shared with the REST catalog (spec 32)
- 2026-12-25: records in an envelope and in an array, and batches of several messages
- 2026-12-25: the quick start's Lambda handler ran end to end on AWS with main (after #276 and #294): all 1,200,000
  readings are there once, with the lake opened in each call and with it kept open.
- 2026-12-25: D34 and D35 accepted
- 2026-12-25: the design of the rules' second part: triggers, groups, rule sets, other writers' rows, and moving state;
  with what the review of #473 left for it (R1 to R8)
- 2026-12-25: a sweep goes by the table's newest version, and not by rows from the future; a batch sent again is looked
  at as the table has it; the events table is created at the start (review of #473)
- 2026-12-25: the Kinesis input, with its positions next to the table (#450)
- 2026-12-25: the batches of a flush are one commit with their ids, and ids are known for 7 days (#48)
- 2026-12-25: a batch that is sent again is read from the table also if its processors make other rows of it, or none
  (#521)
- 2026-12-25: a rule whose column is gone is left out, and the events table follows a wider series key (#522)
