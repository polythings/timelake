---
number: 36
title: Ingestion and rules
area: Services
status: in-progress
updated: 2027-01-02
versions: [unreleased]
related: [2, 11, 14, 37, 42]
issues: [48, 109, 110, 113, 270, 426, 482, 483, 484, 485, 486, 488, 490, 492, 493, 704]
---

# 36. Ingestion and rules

**In progress** · updated 2027-01-02 · versions unreleased · milestones: [Seconds-fresh data and ingestion](milestones/fresh-data.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 2](0002-commits.md), [spec 11](0011-appends.md), [spec 14](0014-hot-tier.md), [spec 37](0037-data-to-events.md), [spec 42](0042-edge-gateway.md)
· decision records: [Within a process, one look at a time holds what the rules remember](decisions/0038-one-look-at-a-part.md), [A batch that doesn't fit a changed table is read again](decisions/0052-batches-read-again.md)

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
- **Maintenance comes after the acknowledgement** (`maintenance.rs`, #446). An append leaves it for later
  (`maintain_later`), and a task beside the commits does it ([spec 20](0020-maintenance.md)), for one table of the
  pipeline at a time, so that no two merges take memory at once. What was committed while it waited or ran is done in
  one run.
  - A table whose files come faster than they can be merged would get more and more of them. So a commit waits once the
    table has got `limits.max_commits_behind` commits since the last run for it began. It waits before the claim on its
    batches is looked at (below), since a merge takes longer than that look is good for.
  - A run that fails doesn't stop anything. It is tried once more after the next commit, with what that needs. After
    that, and after a crash, the turns of the engine see to it: another append takes over what is still due.
  - Closing a pipeline gives maintenance the rest of the time, also the one after the last flush: a program that opens a
    pipeline for one batch would never compact its table otherwise. If the time isn't enough, that is no error.
- **With other writers:** a process that held a table while others committed past metadata expiry could lose its next
  append and report it as committed, until the engine checked every commit after its write (#256,
  [spec 2](0002-commits.md)). The test is `a_flush_after_many_commits_by_another_writer_loses_nothing`.
- **When the table changes** under the pipeline, it reads later batches into the new schema: all of those that are sent
  after the first commit to the changed table was acknowledged. A batch that it holds, and whose rows don't fit the new
  schema, is read again (#701): the reader of a stream has the records until they are in the table, and every other
  sender gets `WaitError::SchemaChanged`, or 503 over HTTP. So a value for a dropped column is what `unknown_fields`
  says, whenever the column was dropped. A dropped column without a value is only left out, and rows still fit after a
  new column or a wider type. Only the batches that don't fit are left out of a commit, also if they share an id with
  others. The pipeline looks in the table for such a batch before it gives it back, since an attempt with an unknown
  outcome can have landed, and it has the new schema by then: so a batch comes again only after another change. It stops
  with the reason if its configuration doesn't work with the new schema, or if the table was dropped or replaced. A
  replaced table can be for other data and doesn't know the earlier ids, and the senders still have what wasn't
  acknowledged, so stopping loses nothing. `outputs.table.when_replaced: continue` goes on with it, if the configuration
  works with the new table (#296). [Why the pipeline doesn't stop or keep the records](decisions/0052-batches-read-again.md)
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
    Each file deletes all but the one before it. Only processes that stood still while others went on can leave more: one
    late file each, which doesn't count. The next file deletes them, too, so they don't pile up (#827).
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
    meantime is missing the second time, and is reported as a gap. A record behind it can then get an earlier insertion time,
    since that follows the time of the record before. It is still later than those of all records before it, and earlier
    than those of all after it. The table takes only one of the two batches, so nothing is lost or there twice.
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
  - **A stream that is deleted and created again** is another one, known by the time of its creation. Kinesis refuses
    the sequence numbers and the pointers of the first one, but has a place for every time, in shards of the same names.
    So each new pointer is followed by a look at the stream, or records of the second one would count as those of the
    first, and would be there twice. A refused call asks for the list of shards, which finds the other stream: at once
    the first time, and then after waits that grow to 30 s. The first batch of the new stream has no records and says
    what is lost of the one before: all that arrived between the last read and the new stream's creation, with the batch
    that was on its way. If nobody had found a shard of the stream before, that begins with its creation, which is in
    the files: what it has deleted since then says nothing of what was in it. That batch can be replaced in the same way
    before it is stored, or before anybody knows that it was. The next one has its gaps, too, so a loss can be reported
    twice, but not left out. The numbers of the batches go on, as the table is the same. The new stream is read from its
    beginning also with `start: newest`, which is the time of the first process, and what it has deleted by then is a
    gap like any other.
  - **A gap covers too much rather than too little.** Where nobody saw when a loss began or ended, its report has the
    earliest beginning and the latest end that are possible, and says so. For a shard that was made of others, of which
    one came and went unseen, that is what was read for sure before any of them ended. A shard that was deleted before
    anybody read it may be lost, and not surely, if the input begins at a time by which it can have been closed. The
    same goes for one that was read up to a time from which on the stream still has everything, by all that was seen.
  - **A list of shards can be out of date.** It can lack shards, also those that a process before has read. Those that
    have to be there are asked for again every 10 s: one with records to read, and what goes on with the keys of a closed
    one. A shard that isn't listed any more is only given up as deleted if the stream says so for that shard. A list can
    also have shards again that were read, deleted, and left out of the files. They are known by what was made of them.
    One that was deleted before anybody saw it can come, too: it had ended before those that were made of it began.
  - **A reader that gets nowhere says so.** A shard of which nothing comes into the table for 10 minutes, although this
    process reads, is an error in the log with the reason, and in the metric `stream_stalled_shards`. A call that fails
    for a minute, for the list or for any shard, is in the log and in `stats().failing`, too, and `/ready` says no. A
    shard that others read too much of isn't such a failure.
  - **A process that can't read any shard for `takeover_after` gives up its place** (#554), once the batch on its way is
    settled. The files don't show others that it has lost its way to the stream: with credentials that have expired it
    could renew them for ever. A list that works isn't enough, since a role can allow only that. It waits for half of
    `takeover_after` before it tries again, longer than others wait between two looks, so one that stands by is first.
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
- **MQTT** (`mqtt.rs`, feature `mqtt`, off by default, version 3.1.1): messages have no id, since the protocol has none
  that lasts. One is acknowledged (QoS 1) in the order of arrival, once it is committed or, with `ack: received`, once
  the pipeline has it. The broker keeps the session, so it sends what wasn't acknowledged again, and `dedup` leaves one
  copy. A broker waits after 20 or so messages, which would be one commit per `buffer.max_age`: when `in_flight`
  messages wait and none come for 100 ms, the pipeline commits at once. While the pipeline is full nothing is read.
  Parts of a topic become fields (`plants/{site}/{device}`). Every message is settled, also one that is too large, or
  the broker would send it for ever. The client is `rumqttc-v4-next`, the maintained fork of `rumqttc`.
  - A batch that a changed table gives back is handed over again by the input, which keeps the messages until they are
    stored: the broker would send them only to a new connection, or never if they are acknowledged. They count as
    inserted when they first were, so an earlier reading doesn't replace a correction that was stored in between.
  - A broker that has forgotten the session says so when the input connects again. That is reported as a gap, as with a
    stream. It says so only to the first connection after that: if one has reached the broker and its answer didn't
    arrive, the report is that it may have, and the input subscribes again, or it would get nothing from the new
    session. After a start it could also be the first time, so it is only in the log. Most other losses can't be
    noticed: messages with QoS 0, and those that a broker drops since its queue is full. The page says that no reported
    gap doesn't mean that nothing was lost.
- **Messages of a broker** go to the pipeline in batches of what is there at the moment, up to 1,000 or 1 MiB
  (`relay.rs`), since each batch is decoded by a task of its own and gets a receipt. They keep their places: a rejected
  record is rejected alone with its message's source, and a message that can't be read doesn't touch the others. Lines
  of one point are joined within a message only, since which messages come together is a matter of time. They are
  acknowledged in the order they came, so none is acknowledged while an earlier one isn't committed.
- **Kafka** (`kafka.rs`, feature `kafka`, not in the default since it builds librdkafka): the consumer group's offsets
  are stored after the commit to the table, so a crash loses nothing. Messages that were committed just before, or whose
  partition moved to another reader meanwhile, come again. That is `ack: committed`, the default. `ack: received` gives
  it up: offsets are stored at once, and a crash loses what isn't committed yet.
  - **The insertion time comes from the topic**, as for Kinesis: the message's timestamp, made to ascend within a
    partition with the offset. So a repeat has the rank it had. The last one is kept in the metadata of the group's
    offset, which is written together with the offset, so no other place is needed.
  - **One place decides where a partition is read on** (`kafka/place.rs`), when the input gets it. The client may not
    jump by itself (`auto.offset.reset` is `error`), or messages that the cluster has deleted would be missing without a
    word. A refused offset is looked up again, with waits that grow. A partition that isn't what was read before (a
    topic that was created again under its name) is told by the last message that was read, since the client doesn't
    give the topic's ID: its timestamp and a hash of its key and value are kept beside the offset. If the message is
    gone, as can be in a compacted topic, the topic counts as the same, or a restart would read all of it again. A
    cluster also deletes the group's offsets with a topic: the input takes that for a loss if it had an offset since it
    began, and can't tell after a restart. What else isn't noticed is
    [#578](https://github.com/polythings/timelake/issues/578).
  - Losses are reported as for Kinesis, with `on_gap`. The group's offset moves past one only once its dead letter is
    committed, with either `ack`.
  - A repeated message is written again, and `dedup` decides, as for MQTT. Numbered batches as for Kinesis would need a
    place for the offsets that the table's commit can check ([#47](https://github.com/polythings/timelake/issues/47)).
  - The rules see the topics as a whole, not a part for each partition. A key can move to another partition when a topic
    gets more of them, and the state would stay behind.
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
    commit's snapshot, also after a compaction. If the rules look at rows, or would if the table had their columns, each
    batch with an id is an append of its own, so these files have no rows of other batches. The exception is a commit
    with appends of other pipelines that share the lake object ([spec 2](0002-commits.md)): it counts as an append with
    other batches (below).
  - A process without such rules appends many batches at once: before the pipeline got its first one, or while others
    run with it already. If one of those batches comes again, its rows aren't read, since the table doesn't tell the
    rows of one append apart. The rules would see rows of other batches with it, and in the state of its part of the
    source also those of other parts, whose incidents nothing would end there. And each of up to 1,000 batches would
    read all rows of the append. So it is looked at like one whose snapshot has expired (below). `rows_of_batch`
    decides that and not its caller: only the engine knows the snapshot's summary, which says whether the append had
    several ids, and rows of others would be wrong for every caller. `Table::rows_of_append` returns them all.
  - Only the table can tell whether the rules have seen a batch: neither the rows that are made of it now nor the state
    say what was stored. So a process reads each batch that comes again, but only once: it keeps the ids of the last
    10,000 that it has shown to the rules. A source that sends thousands of batches again after a restart costs a few
    requests for each, eight batches at a time.
  - Of a batch without any rows this time, the table's newest version tells whether it has some of the first time. One
    look is for all such batches of a flush. A Kinesis batch can also have none because it is over
    `limits.max_held_bytes` by now. If its snapshot has expired, or its append had other batches, there is nothing that
    the rules could look at. They may have missed its rows, so `stats().rule_unknown_batches` counts it, and a warning
    names it, with the times at which its records arrived in the stream if the input knows them. If the table has
    forgotten the batch's id, it is acknowledged like one that never had rows, since nothing tells them apart.
  - If the append had other batches, its snapshot has expired, or its files are gone, nobody can tell the batch's rows
    from others. The rules then look at the rows that were sent, without those that have the time of their arrival,
    because nobody can tell which time these have in the table. They have a counter of their own, since an event may
    be missing. Rows that the processors leave out this time are missed without a count, also if they leave out only
    some of the batch. Leaving out the whole batch would lose events, if it comes again long after a process ended. The
    table knows ids for longer than it keeps snapshots ([#48](https://github.com/polythings/timelake/issues/48)), so
    this can happen to every batch that comes late.
  - A read that fails is repeated until it works, as an append is, and the batch isn't acknowledged before.
- **Every incident is raised once and cleared once,** also with several processes on one state, of which any can end or be
  held up at any step (`journal.rs`; `rules/tests.rs` tries it out).
  - Only one process can store the next state. The others have told nobody what they found, and look at their rows again.
  - Within a process, one look at a time holds the state of a part, from reading it until it is stored. The rows of a
    commit and the clock can come at the same moment, and one of them would read the state's file again otherwise
    ([why](decisions/0038-one-look-at-a-part.md)). Nothing depends on it for being right.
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
  - It has missed the rows in between, and nothing keeps them for it: a column can be gone for good. So a run of rows
    that is no incident yet and an answer that is waited for begin anew then. An open incident stays open until a later
    row ends it.
  - A sweep for missing data makes its rules for the table's newest schema by itself, since the pipeline follows a new
    one only with the next batch, and no batch may come.
- **A series key with a wider type** (#522): the events table has the key's columns, so they get the wider type as well
  (`Table::widen_columns`). It can be wider than the key of a second table whose events it takes. The name of a series
  is the same in both types, so an open incident stays open.
- **When a Kinesis shard is split**, nothing has to change for the rules if the state is about the whole stream. The
  Kinesis input (#450) reads all shards in one process and has one part, `_all`. A batch that it reads again has the
  same records as the first time, and one without a time gets that of its arrival in the stream. So the rules miss none
  of them, also if the batch shared its append with others. Who gives each shard a part of its own
  (`Batch::with_partition`) begins anew in the new shards, and an event that was open is raised again under a new
  `incident`. D41 changes that ([#485](https://github.com/polythings/timelake/issues/485)).
- **Missing data** is found by a sweep in the pipeline, every `check_every`, or by `Pipeline::sweep()` in a process that a
  schedule starts. It compares the newest row of each series, from the last-value index, with the clock. The time of
  the event is that of the last row and `after`, not that of the sweep, so it doesn't matter when or how often a sweep
  ran. A sweep that fails is tried again and doesn't stop the pipeline.
  - If rows are deleted from the table, or corrected to an older time, the same silence can be found again. Its event
    `raised` has the id of the first one, so the events table keeps one row and nobody hears of it a second time. That
    is intended: it is the same silence.
  - It reads the state first, and then loads the newest version of the table. The other way round, or with a version
    that the process has seen earlier, another process's state could be about newer rows. An incident that is over
    would be raised again, or one that is open be forgotten.
  - A row more than an hour ahead of the clock says nothing about when a device was last heard of, and the index has no
    other row of the series. So it raises and clears nothing, for a group with this series either. The state can have an
    older row of the series, but not whether others have come since. Finding that out would be a query over the table's
    files at each sweep. What is open stays open, and in a group a row of another series clears it.
- **The events table is created when the pipeline opens.** Nobody is told of a batch before its events are written, so a
  table that can't be created, or that another pipeline created with other columns, would hold up every batch from the
  first event on.
- **A mistake in the rules doesn't keep rows out of the table.** If looking at a commit panics or fails, its rows are
  acknowledged, and the state remembers the commit until the rules have looked at it (D48, below).

### Rules, part 2: when a job is worth running
The table at the end of this section says what is built. The rules above judge values. These also decide when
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
    expected: { start: "kind = 'command'", expect: "kind = 'reply'", within: 30s }
    settle: 10s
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
| `expected` | `start`, `expect`, `abort`, `within` | `raised`, `cleared` |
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
- `min_interval`: at most one event `raised` for each rule and group in that time. What comes meanwhile is in the next
  one, which says how many incidents it stands for. If the last of them is over, its `cleared` follows at once.
  With a shorter interval, what is held goes out when that one is over, but not before the end of what it is about.
- `settle`: how long a verdict of the clock waits for rows that are delivered late, by default twice
  `buffer.max_age`. It is a setting of the rule and not of a kind (D54), since `min_interval` waits as well.
- `severity`, `target`, `params`, `sinks`, `enabled`, `on_change`, and `table`.

**What the clock decides** (D37). A clock can't give the same answer twice, and it doesn't have to: a decision is
stored once, with its events, before anyone hears of it, as for the rules on rows. A process that is refused forgets
what it decided and begins from the newer state. Three rules keep the clock's part small:
- Rows come first. If a row shows that a wait is over, that ends it. The clock only ends what no row has ended.
- An event has the time of the deadline, not of when somebody noticed. So it is the same if it is found an hour later.
- `settle` is how long a verdict waits for rows that are delivered late. The times of the rows then say what came
  first. It begins at the deadline, or when the row that began the wait arrived, if that was later.
- A wait begins when the process does, at the earliest (D63). A source keeps rows while no pipeline runs, and they have
  to come first. Otherwise each start after a stop would raise what the next rows show to be wrong. So an event can
  come later by `settle` after a start. Other processes' waits, which a process looks after, aren't put off. The same
  goes for `timelake-ingest rules retry`, which can run while the pipeline is stopped.
- A process whose clock was ahead can have stored that a row arrived at a time that is still to come. Then the wait
  begins when that is noticed. An event that comes later is better than one that is wrong.
- That later rows of the same group have arrived ends no wait, unless one of them can't be judged otherwise: a second
  `start` after the deadline of the first, or a new run of rows after the last one. Else a device that sends out of
  order would raise what a moment later is known to be wrong.

`max_delay` counts from when the first waiting row arrived, so old rows that are sent late still get their time.
`count_from: arrival` does the same for devices with a wrong clock. Arrival times are part of the state.

**Deadlines, as built** (D55). The state of a part has the wait of each rule and group. A process goes through all of
them when it has looked at rows, and remembers only when the next one is due. Encoding the state takes far longer than
that. Once a second it compares this time with the clock, without a request. Once a minute it lists the states of all
parts, and reads those that no process has written since the last time: whoever worked on them may have ended with a
deadline open. `Pipeline::sweep()` does the same at once, for all parts.

**Deadlines, planned.** All kinds have one state. `missing_data`, which has one of its own today (`_missing_data`) and reads the
newest row of every series with each sweep, joins it. A row of the state says when it is due. Once a
commit writes only what changed ([#490](https://github.com/polythings/timelake/issues/490)), a process keeps the
deadlines in a queue in memory. So the work grows with the rows that arrive and with what is due, not with the quiet
series.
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

**Beyond `limits.max_rule_series`** (D53), the series with the oldest rows are forgotten, and as many groups can be
remembered besides. Not without a word:
- What is forgotten is decided after the comparison with the state before, never ahead of it. So an event that was
  found in a series isn't lost if the series is forgotten in the same step.
- An open incident that is forgotten is cleared, with the `reason` `forgotten`.
- The state has the time of the newest row that was forgotten. A row of an unknown series that isn't later than it
  doesn't count. So a batch that is sent again raises nothing again. A new series whose rows are older than that has to
  wait for a later one, and `stats().rule_skips` counts its rows.
- The last event of a series can be later than its last row: one that `min_interval` held, or a deadline. A group that is
  forgotten can still get rows of a series that isn't. So the state also has the time of the last event of those that a
  new event could have the same time as, and such an event is a microsecond later. Otherwise it would have the id of the
  earlier one, and replace it in the events table. `missing_data` does the same for a series that left the table, and
  all rules for what ends since a rule or a setting has changed or is gone: it can come back. For each rule these are
  the latest 1,000 series and as many groups. Of all others the state has one time, the latest of theirs: an event of a
  name that it has no time of its own for is later than that, so it can be later than it would have been. Of a rule that
  is gone it has only that one time, for up to 1,000 such rules. The fields are in the metadata of the state's file.
- `missing_data` doesn't raise anything for a series that has no place in its state, since the next look would raise it
  again. The log says how many there are.
- The log and a metric with the number of forgotten series say so.
- A series that isn't in the table any more is forgotten, too, and its incidents are cleared in the same way.

**Occurrences** (`late_rows: count`) go around the check that leaves out late rows. An exact repeat doesn't count
(D47): a batch comes again if a process ended between storing the state and acknowledging, and a device may send a row
twice. So the state has the time and a hash of all values, without the insertion time, of the newest 1,000 occurrences
of each group and rule (`limits.max_occurrences`), and in all ten times as many as `max_rule_series` allows series
(D56), since 100,000 series with 1,000 each would be more than fits into memory. A rule whose `count` is over the limit
for all could never be reached, so that is an error when the pipeline opens. The hash is of the row as the table
has it, also for a batch that is sent again. Beyond that limit, the time of the newest one that was forgotten is the
border: a row that isn't later than it doesn't count, and `stats().rule_skips` says so. The log says when rows begin to be forgotten, and
`stats().rule_rows_forgotten` counts them. So an occurrence can be left out, if it is older than the 1,000
newest, and none ever counts twice. A row that came while the condition of `while` wasn't true is remembered as one
that doesn't count, since it could otherwise count when its batch is sent again after the condition has become true.
It takes 16 bytes before compression. At most 1,000 of these are remembered besides those that count, and they set no
border: a real late row still counts, however long the condition wasn't true. So one that is sent again after 1,000
more of them can count once. Remembering the ids of batches instead wouldn't do: not every batch has one, and a
sender can cut the same rows differently the second time.

**Which series a row is of** is decided as the table decides it. The state names a series by its key as JSON, which has
no `inf` and no `NaN`. They are written as text, which a column of numbers can't have otherwise.

**If a rule fails on a commit** (D48), its rows stay in the table and are acknowledged. For a rule that counts rows
they would be missing for good. So:
- The rule alone is left out. The others look at the commit, and their state is stored.
- It is tried again twice at once. Then the state records what was skipped, in the same step as everything else: the
  rule, the commit, the span of its rows, their number, when they came, and the reason.
- That shows in the log and in a metric that stays above 0. The command line and HTTP follow with
  [#488](https://github.com/polythings/timelake/issues/488).
- **The rule catches up in order** (D62). A failure can pass, such as one for lack of memory. Each later look, with rows
  or every 10 seconds without, first tries the commit again, and what came after it waits for the rule. So the rule
  finds what it would have found without the failure, only later. Its clock stands still meanwhile, since the row that
  ends a wait can be among those it hasn't looked at.
- After five such looks it goes on without the commit, or one commit that it can never look at would silence it. As long
  as such a commit is recorded, the next failure isn't taken for one that passes, and the rule goes on at once.
- What it went on without is looked at again once after a pipeline has started or has met the part, once after each change
  of the rules, and on `timelake-ingest rules retry`. The state has the time up to which the rule itself has
  looked at each series of such a commit. Rows that are later count. The others are late by then, and count only for a
  rule with `late_rows: count`. So an incident that began and ended in such a commit can be missing, and none is raised
  that a later row has already shown to be over. The record goes away in the same step.
- **What it went on without can hide what is true,** so the rule tells less until it has looked, and nothing wrong:
  - The clock ends no wait into which a row of such a commit falls. A row that comes still can.
  - A run of rows that is no incident yet begins anew after a gap: rows that hold for some time, `count` of them in a
    row, a value that doesn't change, or an answer that is waited for.
  - An incident that is open stays open until a later row ends it.
  - The rows of a group count only in their order, except for `too_often`. So once a rule about groups has gone on, those
    that it missed are late. Rows with `late_rows: count` aren't.
  - Nobody knows whether the condition of `while` is true, until its series has another row.
  - One case is left: if not even the series of the rows could be read, nobody knows where the gap is.
- **The rows are kept in a file of their own** beside the state, `<part>/rows/<id>.arrows`, from before the state that
  refers to it until no state does. The table has them too, but not in the order in which they came, and nothing there
  says which part of the source they came through, or that there were two rows with the same series and time. A process
  that ends between the two steps leaves a file that nobody refers to.
  - **What limits them:** the 100 records of a part. Each file has the rows of one commit, as the processors gave them:
    `limits.max_held_bytes` limits what came in, but not what a processor makes of it. Rules that fail on the same commit
    share it.
  - **Who deletes them:** the process that stores a state without the record, right after that. The record goes when the
    rule has looked, when somebody gives it up, or when the rule isn't in the configuration any more. A rule that is
    changed and keeps its name looks at the rows as it is then. The files of a table that is dropped go with its folder.
  - **After a crash:** a running pipeline looks around every minute, and lists the folder for that anyway. It deletes a
    file that is older than a day and that no state refers to. The day is for a process that has written the file and is
    about to store the state.
  - **What is given up is counted:** `stats().rule_skips` has the rows of each record that `retry --forget` removes, and
    of each commit that there is no place for. The log says how many rows of which rule these are.
- A process can end after a rule has failed on a commit and before its batches are acknowledged. When they come again in
  the same commit, the rule doesn't count it a second time. The record is known by the ids of the batches, the times,
  and the number of rows. Of the commits that there was no place for, only the last one is known.
- A batch that comes again together with new ones, and that this process has shown to the rules, isn't part of the
  record: the rules get no rows of it. If a rule failed on it the first time, its own record is still there.
- If somebody deletes the file, the record stays, and says so, until it is removed with `retry --forget`. If it can't be
  read, that counts as a failure of the rule, and doesn't hold up new rows.
- A record names the first three batches and has the reason, cut to 300 characters, since a commit can have thousands of
  batches. At most 100 records are kept for each part, together less than about 100 kB in the state.
  Of more, only the number is, and from when to when their rows are, and the rule goes on without them for good. A wait
  that such a row could have ended is dropped without an event. So is one that a row could have ended in a commit that
  is given up with `--forget`.
  - **From when on a lost commit no longer counts:** for a series or group, as soon as the rule has looked at a row of it
    that is later than all rows of the commit (or than the time at which it came, if nobody could read the times of its
    rows). Before that, a run of rows or a wait begins anew when the rule catches up. So a failure that passes costs
    nothing long after a loss.
  - **How much time it hides:** the times of lost commits are kept apart, up to 20 spans for each rule, so that the state
    stays small. With more, the two that are the nearest to each other become one, and what is between them counts as
    lost, too. One span for all would hide what happened between two losses that are days apart.
- A rule that goes on without a commit is one of `stats().failing_rules`, with the reason.
- If looking at the clock fails, what the rule remembers of that series stays as it was, and it is tried again after 10
  seconds. If the events can't be made, or series can't be forgotten, the state is read again and nothing of the look
  counts but the record.

**Rule sets** (D39, D40). Rules and settings that change while the service runs come from named rule sets, each stored
as `<warehouse>/_timelake/ingest/<namespace>.<table>/<pipeline>/rule-sets/<name>/v<number>.json`. So they stay if somebody
drops the table (D64):

```json
{ "rules": [],
  "settings": [{ "rule": "overheated", "key": "high", "for": [{ "device": "p-17" }, { "device": { "like": "t-%" } }],
                 "limits": { "max": 95 }, "params": { "job": "inspect" } }],
  "series": [{ "device": "p-99" }],
  "retired": [{ "device": "p-03" }] }
```

- **A change** is the next numbered file, so a rule set is replaced in one step, and two writers never lose each
  other's change. The same content writes nothing, and a rule set that is taken away is an empty one. The library
  (`RuleSets`), `timelake-ingest rules`, and HTTP write it, HTTP with a token of its own: who sends data shouldn't
  change rules. They also change one rule or one setting.
- **If the files of a rule set are gone,** without an empty one having been stored, what its rules remember stays, and a
  pipeline that runs goes on with it as it was (D65). `failing_rules` says so.
- **A process notices** by listing the pipeline's folder of rule sets every `look_every` (5 s), one request. It costs
  about $2.60 a month on S3. A pipeline without any rule when it opens doesn't look, unless it is told to (D60).
  Whoever takes the change has it at once.
- **Processes learn of a change at different times.** The state says which versions of the rule sets it was made with.
  A process that finds newer ones there reads those first, so no change is undone.
- **The rules of the YAML file are a rule set too,** `_file` (D51). It is stored when the pipeline opens, if it differs
  from the newest one. So the process that opened last decides, and one that still runs with an older file follows it.
  A file with a mistake isn't stored.
- **No secrets.** Only rules are stored, never `outputs` or any other part of the file. `${NAME}` in a rule or a
  setting is an error, in the YAML file as in a rule set: its value would be stored in the bucket, and `params` goes
  into every event.
- **A rule set names sinks, and can't define any** ([#487](https://github.com/polythings/timelake/issues/487)). Only
  the YAML file says where events go. So nobody with the token for rules can make the service send to an address of
  their own. A rule that names an unknown sink is left out.
- **A rule belongs to one rule set.** The YAML file comes first, then the names in alphabetical order. Any rule set can
  have settings for any rule.
- **A setting** replaces limits and times of a rule (in `limits`, D58), or its `severity`, `target`, `params`,
  `min_interval`, `settle`, and `enabled`, for the series or groups in `for`, by exact values or `like`. Each group has
  its own progress. Several settings with different `key`s apply side by side. Of those with the same key, exact values
  win, then more columns, then the longest pattern, then the order of the rule sets. `settings_only: true` is for a
  rule that applies nowhere else. Settings with exact values are found by a hash, so many cost as much as one; those
  with patterns are compared one by one.
- **What can't be used is left out** and reported with the reason, and the rest applies (D61). The YAML file remains
  strict: a mistake in it is an error when the pipeline opens. Only what would work with a schema that the table had
  before is set aside, since another program has changed the table then. A rule that is set aside keeps its open
  incidents, and begins anew otherwise once it can be used.
- **What can't be read ends nothing** (D69). A rule set whose newest file is damaged, or in the form of a newer Timelake,
  is treated as one whose files are gone (D65): a process that runs goes on with the version that it knows, and one that
  starts opens without it, so its settings don't apply there. If another process can read the newer version and has stored a state with it, those that
  can't leave the rule set to it. A single setting that can't be read or used takes the place it has all the same:
  the rule doesn't look at its series, whose incidents stay open. The rule's own limits aren't what somebody wants
  there. If nobody can tell which series the setting is for, that goes for all of the rule. A key of a rule set that a
  process doesn't know is reported, and the rest counts.
- **Known and retired series.** `never_sent` counts from when a sweep first saw a series in `series`. A retired one has
  no events, and its open incidents end. Once all known series of a group are retired, so does the group's.

**What a change does.** The state has two hashes for what each rule and setting remembers: one of the limits and times
that it was made with, and one of the rest that matters. It also has the numbers of the rule sets, and a hash for each
rule with all its settings. So a change is noticed also if it was made while nothing ran, and the step below is done
once for each part, by whoever stores its next state (`rules/change.rs`). It comes before that process looks at any
row:
1. What belongs to a rule, a setting, or a series that is gone, turned off, or retired is forgotten, and its open
   incidents are cleared. Another kind, `where`, `per`, `while`, or column does the same, and so do other limits with
   `on_change: restart`. Text, `severity`, `target`, and `params` change nothing that a rule remembers.
2. Everything else goes on with the new limits (`on_change: continue`, the default). `too_often` counts the rows that
   it remembers again, and `expected` has another deadline.
3. The newest row of each known series is judged by the rules that changed or are new, going by the last-value index.
   A row that the state doesn't know yet is left to the look that brings it. For `rate_of_change` it is only the row
   to compare with.
   If no rule looked at rows before, the state knows no series. The newest rows are then taken as seen, so they are judged
   and later ones are compared with them. That needs a process that runs and whose source has no parts: nothing in the
   table says through which part a row came, so with parts, a series is judged from its next row on.

The events of all this have the `reason` `change`, and the time of the clock: they are about the change, not about a
row. That includes what `min_interval` holds for a rule that is gone: nobody waits for the interval any more. **A rule that was away begins anew** if anybody looked meanwhile, since each look with other versions does this
first (D57).

**`while`** (D59) remembers for each group the newest row for which its `where` is true, and whether `when` was true for
it. Each row of the rule goes by those that arrived before it, so it doesn't matter how batches are cut. What the state
doesn't know at a change comes from the table, but not from the rows of the commits that are looked at next, which it has
already. If the newest row of the other series is one of those, the last one that the rules have seen is read by its
time. Of a series that they have never seen, there is no such time: what its condition was before stays unknown until
the first of these rows.

The first rows of a pipeline are in the table before the first look. So before it appends them, the pipeline stores a
first state for their part, with what the table says then (D68). If nobody knows whether the condition is true, a row raises and clears
nothing, and a run that isn't an incident yet begins anew. That is so before the first row of the other series, after a
commit that the rule goes on without, and if the other series comes through another part of the source, whose rows this
state doesn't see.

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

**A table that is created again** under its old name is another table. The folder of the state has the table's id,
`rules/<table-id>/<part>/`, so that a process that still knows the old one never meets the new one's files. Dropping a table removes all of
its `ingest/` folder, and leaves the rule sets, which are elsewhere (D64).

**When a shard is split or merged** (D41), the memory of a series moves to the part through which its rows arrive. A
part that meets a series it doesn't know looks for it in the states of the other parts. The old part marks it as moved,
and keeps it until the new part has stored it, so a process can end between the two. A moved series has no deadlines in
the old part. Nobody has to tell the pipeline what was split, so it also works when partitions are added to a Kafka
topic. The Kinesis input ([#450](https://github.com/polythings/timelake/issues/450)) reads all shards in one process
with one state, and doesn't need it. AWS Lambda does: there, each shard has a part. The source has to send the rows of
a series through one part at a time, as Kinesis and Kafka do with a key.

That isn't so for a rule whose group is larger than what the source keeps together, such as `per: [site, pump]` with a
stream that is split by device. The memory of a group would move back and forth with each batch. So the state keeps
the last few parts of a group, and counts its returns: moves to a part that it was at before. A group that moves on and
on never returns, however often shards are split. With the second return within an hour, the rule is set aside, and the
reason names the group and the parts.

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
| A4b | … series that never sent a row | built | [#484](https://github.com/polythings/timelake/issues/484) |
| A4c | … counted from the arrival | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A4d | … noticed within about a second | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A5 | An expected event did not follow | built | [#482](https://github.com/polythings/timelake/issues/482) |
| A6 | Too often | built | [#482](https://github.com/polythings/timelake/issues/482) |
| A7 | It is time (cron) | planned | [#483](https://github.com/polythings/timelake/issues/483) |
| A8 | Several bad readings in a row | built | [#482](https://github.com/polythings/timelake/issues/482) |
| A9 | Depends on another series of the group | built | [#484](https://github.com/polythings/timelake/issues/484) |
| B1 | A rule for a group | built | [#482](https://github.com/polythings/timelake/issues/482) |
| B2 | Series by exact value and pattern | built | [#484](https://github.com/polythings/timelake/issues/484) |
| B3 | Settings and `params` per series, several by key | built | [#484](https://github.com/polythings/timelake/issues/484) |
| B4 | One setting for several groups | built | [#484](https://github.com/polythings/timelake/issues/484) |
| B5 | Signals and occurrences | built | [#482](https://github.com/polythings/timelake/issues/482) |
| B6 | Several tables, and rows of other writers | only `missing_data` sees them | [#486](https://github.com/polythings/timelake/issues/486) |
| C1 | `min_interval` | built | [#482](https://github.com/polythings/timelake/issues/482) |
| C2 | An event has a span and a number of rows | built | [#482](https://github.com/polythings/timelake/issues/482) |
| D1 | Rule sets, replaced in one step | built | [#484](https://github.com/polythings/timelake/issues/484) |
| D2 | Changed without a restart, also one at a time | built | [#484](https://github.com/polythings/timelake/issues/484) |
| D3 | What can't be used is left out and reported | built | [#484](https://github.com/polythings/timelake/issues/484) |
| D4 | `on_change` | built | [#484](https://github.com/polythings/timelake/issues/484) |
| D5 | The newest row is judged after a change | built | [#484](https://github.com/polythings/timelake/issues/484) |
| D6 | `enabled`, and trials without a sink | `enabled` is built | [#484](https://github.com/polythings/timelake/issues/484), [#487](https://github.com/polythings/timelake/issues/487) |
| D7 | Known and retired series | built | [#484](https://github.com/polythings/timelake/issues/484) |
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
| R1 | A rule that can't run any more is set aside, and rows go on (review of [#473](https://github.com/polythings/timelake/issues/473)) | built | [#484](https://github.com/polythings/timelake/issues/484) |
| R2 | Beyond the limit of series: nothing raised twice, and it shows | built | [#482](https://github.com/polythings/timelake/issues/482) |
| R3 | A rule that was away begins anew | built | [#484](https://github.com/polythings/timelake/issues/484) |
| R4 | A process of a dropped table leaves the new one's state alone | built in [#473](https://github.com/polythings/timelake/issues/473) | |
| R5 | The events table takes a key column that got wider ([spec 37](0037-data-to-events.md)) | built | [#482](https://github.com/polythings/timelake/issues/482) |
| R6 | A commit that a rule failed on is recorded, and looked at again | built | [#482](https://github.com/polythings/timelake/issues/482) |
| R7 | What the state has of a rule that is gone causes no writes | built | [#482](https://github.com/polythings/timelake/issues/482) |
| R8 | Series whose keys differ only in `inf` and `NaN` are two | built in [#473](https://github.com/polythings/timelake/issues/473) | |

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
| D54 | `settle` belongs to every rule for which the clock decides something, and is twice `buffer.max_age` by default. Alternative: a setting of `expected` alone, which leaves `too_often` and `min_interval` without one | Accepted |
| D55 | A process goes through all waits after each write, and looks once a minute for parts that nobody works on. Alternatives: a queue of deadlines at once, which saves nothing while each commit writes the complete state; or looking at every part each second, which costs a listing a second | Accepted |
| D56 | All occurrences of a part together are limited to ten for each series that may be remembered. Beyond that, the oldest are forgotten, and older rows don't count any more. Alternative: only the limit for each group, with which the state can outgrow the memory | Accepted |
| D57 | Each look with other rule sets than the state's first ends what is gone, and stores that. A rule that was taken away and came back before anybody looked goes on. Alternative: each rule set says since which version it has a rule without a break, which has to be kept through every change and tells nothing more once every look does this first | Accepted |
| D58 | A setting has the limits that it replaces in `limits`. Alternative: beside `rule` and `for`, where `for` would be both the series and a time | Accepted |
| D59 | When the condition of `while` ends, a rule's open incident ends with the next row of its own series. Alternative: at once, for which every row of the other series has to go through all series of its group | Accepted |
| D60 | A pipeline looks for rule sets every 5 s if it has a rule when it opens, and otherwise only if `look_every` or `http` is set. Alternative: always, which costs every pipeline without rules 17,280 listings a day | Accepted |
| D61 | A rule set is stored also if the table or the other rule sets make a part of it unusable, and the answer says what is left out and why. Only what can never be read is refused. Alternative: refuse it, so that a setting could never come before its rule, and a new column would have to come first | Accepted |
| D62 | A rule that failed on a commit tries it again at the next looks before it looks at anything later, up to five times, and the rows are kept beside the state. Alternatives: go on at once and look at the commit later, which misses incidents although the failure has passed, or raises old ones; or read the rows from the table, which has neither their order nor the part they came through | Accepted |
| D63 | What a process finds waiting when it starts gets `settle` from the start on, as `missing_data` counts from there. Alternative: go by the deadline alone, which raises for every row that waited for the pipeline to start | Accepted |
| D64 | Rule sets are in `<warehouse>/_timelake/ingest/<namespace>.<table>/<pipeline>/rule-sets/`, by the names of the table and the pipeline. People write them, and nothing can make them again, so they stay if somebody drops the table, and count for one that is created under its name. What the rules remember stays in the table's folder, under its id. One folder `_timelake/` is for everything of Timelake's own that isn't a table's, and namespaces that begin with `_` can't have tables ([spec 3](0003-object-store-catalog.md)). Alternatives: in the table's folder, with or without its id, where dropping it deletes them; only in the YAML file, so that every change is a restart | Accepted |
| D65 | If the files of a rule set are gone, a pipeline that runs keeps it as it was, and one that starts opens without it. What is remembered of its rules stays, and it is one of `stats().failing_rules`, until the files are back or somebody stores the rule set again, also as an empty one. `rule_engine.rule_sets` names those that have to be there when a pipeline opens. Alternatives: take it for a rule set that was taken away, which clears every open incident; stop, so that no rows are stored; or keep the content in the state, which every commit would write again with all settings | Accepted |
| D66 | An event says which version of a rule set its rule comes from (`rule_version`, such as `north/v3`), and which one its setting. It is null for the YAML file, which has no version that people know. After a change, an event for older rows has the new version, since that decided it. Alternative: a hash of the rule, which is the same everywhere and says nothing to people | Accepted |
| D67 | `part` belongs to the series key of the events table and to the ids of events. Each part has a state of its own, and `missing_data` has one beside the others, so two of them can tell of one rule, group, and time: a group whose series come through two parts, or a rule that has become one of another kind. Alternative: a new state takes over the time of the last event, which another process can still write while it is read | Accepted |
| D68 | Before the first rows of a part are appended, its first state is stored, if a rule has `while`. If these are the first rules about rows, that state judges the newest row of each series, as the clock would. If the pipeline ends before the rules have looked, its own rows are then no news from before. That is one PUT for each part, once. Alternative: take the condition as unknown at each first look, which would lose what the table knows from other writers | Accepted |
| D69 | A rule set or a setting that can't be read ends nothing, and the rule's own limits don't replace those of a setting that can't be used. Alternative: go by the rest, which raises and clears by limits that nobody wanted | Accepted |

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
- [#593](https://github.com/polythings/timelake/issues/593) Rules: processes with different buffer.max_age raise and clear events in turns
- [#594](https://github.com/polythings/timelake/issues/594) Rules: notice a rule set whose files were deleted by hand and stored again
- [#595](https://github.com/polythings/timelake/issues/595) Rules: a condition in SQL can take all memory
- [#683](https://github.com/polythings/timelake/issues/683) Rules: a look at the clock between an append and its rows counts only the newest row of each series
- [#684](https://github.com/polythings/timelake/issues/684) Rules: a new condition on another series reads too much of the table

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
- 2026-12-25: groups, `count`, `too_often`, `expected`, `min_interval`, occurrences, and commits that a rule failed on
  (#482); D54 to D56. No `missing_data` event is raised for a series with a row from the future any more
- 2026-12-25: after the review of #517: a rule that failed catches up in order, and a start gives rows time to come;
  D62 and D63 (D57 to D61 belong to #484)
- 2026-12-25: a rule whose column is gone is left out, and the events table follows a wider series key (#522)
- 2026-12-25: commits that are lost, beyond 100, hide nothing between them or long after them, and the rows that are kept
  go with a table that is dropped also if it has no marker (second review of #517)
- 2026-12-25: rule sets, settings, `while`, known and retired series, and what a change does (#484); D57 to D61,
  and D64 to D66
- 2026-12-25: rows of a lost commit whose times nobody knows can be up to an hour ahead of it, and a commit that comes
  again is recorded once (review of #573)
- 2026-12-25: after the review of #577: `while` at a change, events that are held, rows sent again, what can't be read,
  and the first rule that looks at rows; D67 to D69
- 2026-12-25: a stream of which no shard was found is lost from its creation on, and a batch that the rules can't look
  at is counted (second review of #544)
- 2026-12-25: batches are acknowledged before the maintenance after them, which is one table at a time (#446)
- 2026-12-25: a process that can't read a stream any more lets another one take over (#554)
- 2026-12-26: one look at a time holds a part's state. Two at once appended its events a second time, which wrote nothing,
  but failed if the events table had been created again in between (found by a test on a busy machine)
- 2026-12-26: after the second review of #577: the first rules about rows judge the newest ones also if a commit comes before
  the clock
- 2026-12-26: metrics of the time that a batch takes in each step, that failed attempts cost, and of the attempts that
  its commit needed ([#615](https://github.com/polythings/timelake/issues/615))
- 2026-12-26: the work of the rules on a batch is a step of its own in these metrics, `rules`
- 2026-12-26: a process writes the events of a stored state once, also if it has to read that state again, and looks by the
  clock leave alone the states of a table that was replaced ([#704](https://github.com/polythings/timelake/issues/704))
- 2026-12-26: rows that were read before a column was dropped, or changed its type, don't stop the pipeline any more:
  their batch is read again ([#701](https://github.com/polythings/timelake/issues/701))
- 2027-01-02: the MQTT input, behind a feature that is off by default
- 2027-01-02: the Kafka input, behind a feature that is off by default
- 2027-01-02: how many files of positions can be left after a stop, and for how long
  ([#827](https://github.com/polythings/timelake/issues/827))
- 2027-01-02: a record behind deleted ones can get an earlier insertion time when its batch is read again
  ([#832](https://github.com/polythings/timelake/issues/832))
