---
number: 2
title: Commits
area: Tables and storage
status: done
updated: 2026-12-26
versions: [0.1.0, 0.2.0, unreleased]
related: [1, 3, 11]
issues: [26, 39, 312, 518, 583, 744]
---

# 2. Commits

**Done** · updated 2026-12-26 · versions 0.1.0, 0.2.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Fast first queries on object storage](milestones/fast-first-queries.md), [Tuned on real data](milestones/real-data.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 1](0001-iceberg-tables.md), [spec 3](0003-object-store-catalog.md), [spec 11](0011-appends.md)
· decision records: [Every commit looks at the list of versions before it reports success](decisions/0008-list-after-each-commit.md), [Commits of one process wait in a queue instead of racing](decisions/0009-commit-queue.md), [Processes that write to one table don't take turns, and don't commit each other's appends](decisions/0010-no-turns-between-processes.md), [Appends of one process that wait for each other go into one commit](decisions/0011-one-commit-for-waiting-appends.md), [A writer gives up after a time, not after a number of attempts](decisions/0012-commit-timeout.md), [Timelake has a commit layer of its own on iceberg-rust's types](decisions/0013-own-commit-layer.md), [Ids of batches are in files of their own, not in the table's metadata](decisions/0014-batch-ids-in-files.md), [The version hint only goes up](decisions/0037-hint-only-goes-up.md), [On R2 and Google Cloud Storage, a process overwrites the hint and the head at most once a second](decisions/0039-one-overwrite-a-second.md), [A writer that comes too late asks the catalog to wait](decisions/0050-a-writer-asks-a-catalog-to-wait.md), [A version is never older than the one before it](decisions/0071-times-that-go-back.md)

## Summary

Every append, compaction and upgrade is one atomic Iceberg commit, made by Timelake's own commit layer on iceberg-rust's
public types. Concurrent writers are safe without a catalog service: a conflicting commit is rebased and retried.
Commits take three steps: everything uploaded in parallel, one conditional write, and a listing that confirms it.

## Design

**Commit layer (D13).** Append, replace, delete, overwrite, branch commits and rewrite-manifests, with manifest merging
and optimistic retry, on iceberg-rust's public types. Iceberg v2 by default.

**Concurrency.** A commit writes `vN+1.metadata.json` with put-if-absent ([spec 3](0003-object-store-catalog.md)). A
writer that loses the race reloads the table, rebases its change onto the new version (reusing its data files) and
tries again.

**Sent once.** The store's client sends the conditional write once and doesn't repeat it. Something else on the way can,
such as a load balancer (nginx sends a PUT to the next server after an error or a timeout by default), or an SDK under a
store of the user's own. So unless the write says that it created `vN+1.metadata.json`, the writer reads that file back:

- Its own bytes: the write landed.
- After "already exists" from the first request:
  - Another file: another writer's. The race is lost, unless the write was doubled on the way, and the first one landed,
    was built on, and was deleted by expiry before a writer as far behind put its own file there. The check below
    decides.
  - No file: it's gone again. If the write was doubled on the way, it was the writer's own, and has expired since. The
    check decides.
- After a write with no clear answer (a server error, a timeout, a lost connection), which may have landed, or may land
  later:
  - No file: it sends the write again after a wait. From here on, "already exists" isn't clear either.
  - Another file: this proves nothing yet, for the same reason. The check decides.
- It can't be read: the check decides.

When the check can't tell either, or there is still no file after the last try, the commit fails as "commit outcome
unknown" and deletes nothing it wrote: orphans only
take space, while deleting files a committed version references breaks the table. Metadata the writer couldn't load itself
is never written.

- Limits: the engine sends it up to 11 times, with waits that grow from 0.1 to at most 15 seconds. It sends none later
  than 3 minutes after the first one if the last answer was a server error, or 30 seconds if there was none. The client
  repeated the write after server errors with these limits, and one request without an answer took up to 30 seconds, the
  default timeout. The shared writer, which may run where time is short, sends it up to 5 times and waits 1.5 seconds in
  all.
- One thing stays open with a write that was doubled on the way. A change without a snapshot counts as lost if another
  writer's file refused it, even if the table's log has an entry of the same millisecond: another writer's can have that,
  too. If the change was in the table all the same, it's made again. That changes nothing, except with a rollback: it
  takes out what others appended since.
- Clients that repeat: `object_store` sends a conditional PUT again after any 5xx (not after a timeout). The engine has a
  second client without that, on the same connections, which also sends the deletes of metadata files, those of expiry
  ([spec 20](0020-maintenance.md)) as well as those of the check below. `write_if_absent` for other objects goes through
  the first.
- The shared writer's stores are the user's code (`Store.putIfAbsent`). The interface says that a conditional write must
  not be repeated, but its error reported. R2 bindings and the store in memory send each once.
- After other answers, such as 403 without permission, or 400 for a token that expired, the engine doesn't send the write
  again. Its client repeats other requests only after 408, 429, and server errors, and the engine keeps to that. The
  shared writer can't tell them apart: a store reports each failure as an error with a text. So it sends the write again
  after a 403, too, up to 5 times in 1.5 seconds, and then fails as "commit outcome unknown", with the store's error.
- Files on a local disk and in memory: one write, no repeats.

**Which metadata files are the table's.** The highest number is the newest version, and no number is used twice under
a name. Versions are created one after the other, expiry always keeps the newest version and the one before it, and a
drop is a commit too: it leaves a marker as `vN+1.metadata.json`, and the next table under the name goes on from N+2
([spec 3](0003-object-store-catalog.md)). So another writer's file is either a version of the table or below its newest
one, where nobody reads it, and no commit has to delete a version other than its own. If the newest file is a marker,
the table was dropped. A marker below a newer version says nothing about that one: it is the end of the table before it.

The marker isn't table metadata, and is at most 512 bytes long:

```json
{"timelake-dropped-ms": 1798092000000, "timelake-dropped-table": "0b2e…"}
```

`timelake-dropped-table` is the `table-uuid` of the table that was dropped. It is missing if that table's metadata
couldn't be read. With `"timelake-files-kept": true`, the table's files stay. With `timelake-reserved-for`, the marker
isn't of a drop: it reserves the place for the table with that `table-uuid`, whose files are being written, and repeats
the marker below it ([spec 3](0003-object-store-catalog.md)).

**Tables dropped without a marker.** Timelake 0.7.0 and older, other engines (`DROP TABLE` in Spark), `aws s3 rm`, and
a lifecycle rule delete the files and leave no marker. The next table starts at version 1 then, and the old one's writers
can put versions above it: one that stops between its put and its check leaves a file, and Timelake 0.7.0, which doesn't
check, one per commit. Nothing in the files tells such a leftover from a table that was created again, so nothing is
deleted:

- A single file without another one right before it, of another `table-uuid` than the head's or the version the process
  knows, is passed over. Otherwise one such file would hide every table it is above.
- Once the new table's versions come to that number, or if the files are two or more in a row, they are the newest
  versions. A writer of the new table gets an error that names the file, and says what to do: load the table again if
  that is the newer one, or else stop the process that writes to the old one, and delete its metadata files by hand. If
  the writer's own version is there, the outcome is unknown, and its files stay.
- A process that only then opens the table opens the old one.

The head of the old table's last commit can come late, too, as it is written in the background. While it has the number of
the new table's newest version, a process that opens the table gets the old one, and doesn't find its data files. The next
commit replaces the head: a stored one of the same version counts as up to date only if it is of the same table. A writer
that opened the table by such a head finds another table's file under its version's number. It ends with a conflict, and
deletes the head, so that loading again works. With a marker, no two tables have a version of the same number.

Until 2026-12-23, writers deleted such files. That was unsafe: between reading a file and deleting it, its number could
become a version of a newer table ([#274](https://github.com/polythings/timelake/issues/274)).

**Confirmed after the write.** `vN+1.metadata.json` is also absent where it was deleted: expiry deletes the oldest
metadata files, and dropping a table deletes all of them but the marker. So a conditional write that succeeds is a commit
only if version N was still the table's newest. Every commit, in both writers, therefore lists the metadata files after
the write, and only then acknowledges it, updates the hint and the head, caches it, or deletes files. M is the newest
version listed beside the one written:

| Version N | M | The write landed | No clear answer |
|---|---|---|---|
| there, unchanged | none after N+1 | N+1 is listed: committed. It isn't: list again, and after four listings unknown. | Lost if another writer's N+1 is there; if there is none, unknown: ours may still land. |
| any | newer | Version M tells. Its metadata log lists N+1 with our `last-updated-ms`, or it has our snapshot: committed. It has another snapshot with our sequence number: lost. Its log lists another N+1: unknown, since someone deleted that one by hand. Neither: committed if M is at most N+2 and N+1 is listed (below), or else unknown. | The same, except that another N+1 in the log is a lost race, and one with our `last-updated-ms` isn't enough: two writers can commit in the same millisecond, so the snapshots decide. If neither tells and M is at most N+2, another N+1 is a lost race. |
| any | a marker | The table was dropped ("not found"). | The same. |
| any | newer, of another table | The table was dropped and created again (a conflict), if the marker right before the first version of the other table is there. Without one: unknown. | The same. |
| gone, or another file | none | The table was dropped without a marker ("not found", or a conflict if other versions are there). A second listing and a read of version N have to agree. | The same if another table's N+1 is there. Otherwise unknown: ours may still land. |

If another writer's file refused the write at once, the last column holds, with one difference: an N+1 in M's log is a
lost race, also with our `last-updated-ms`. And one more thing tells, whatever the answer to the write was: if M has
given no snapshot our sequence number yet (its `last-sequence-number` is lower), the write isn't the table's.

If M doesn't tell, N+2 may, where it hasn't been deleted yet: it was built on the table's N+1, so its log lists that one,
and its snapshots have the one of N+1. Only then is the outcome unknown. It is unknown, too, if the listing or M can't
be read.

A lost race removes the writer's metadata file, if it is there, and tries again on M. A dropped or replaced table
removes it too, and the commit fails: a change is never rebased onto another table.

**A table dropped without its files** ([spec 3](0003-object-store-catalog.md)) is dropped or replaced for a writer, too,
but the version may be among the files that are to stay. All versions of the table are there, below its marker. So the
last one of them is M, and tells as in the table above, whatever is above the marker. For that the writer goes down the
markers until it is at its own table's, or at one that doesn't keep files, below which nothing is to stay. If the version
was committed before the drop, or if M doesn't tell, all that the writer has written stays. The error is "commit outcome
unknown" then, and in the first case it says that the version is one of the files kept. If the version was never the
table's, its files go, as after any drop.

- Why the metadata log proves it: expiry at version V, whose log has l entries, deletes only versions below V - (l+1).
  A log grows by at most one entry per version, so an entry in M's log that is older than V was in V's log too, and V
  didn't delete it. If M's log lists N+1, that name was never deleted, and the write that found it free is the commit.
  Even with an empty log, deleting N+1 takes a version of at least N+3. This holds for every Timelake version that
  expires the table, and for any metadata log setting, changed in between or not.
- A version can be deleted between the listing and reading it, if others commit that fast. The writer then lists again,
  four times in all, and after that the outcome is unknown.
- Version N is compared by `ETag`. A different or missing one leads to a read, and a comparison of `table-uuid`,
  `last-updated-ms`, and current snapshot; it is never by itself a reason to delete anything. Nor is a file missing
  from the listing: with more files than fit one request, a listing isn't one moment.
- A metadata file is removed only after reading it back and finding the writer's own bytes. The DELETE is sent once:
  repeated, it could arrive when another writer has used the number, where a drop left no marker. After an error the
  writer reads the file again, and if it is gone, the DELETE has worked.
- The attempt's other files: a commit keeps them all. A lost race deletes its manifests, manifest list and last-value
  index (the shared writer keeps some for the next attempt, below), and the next attempt uses the data files again,
  unless one of them failed to upload: that is an error for this attempt and every later one. A dropped or replaced
  table: all of them are deleted, data files included; if the metadata file can't be removed, the outcome is unknown
  instead, since that version may be the newest under the table's name. Unknown: all of them stay.
- "Unknown" is a commit outcome unknown (above). It takes a writer whose version N is still there, or was when it
  looked, while others have committed more versions than the metadata log lists, and either every snapshot of that time
  has expired since, or the change adds no snapshot (settings, expiry). And the write has to have landed under a number
  that expiry freed, or its answer was lost. After it, a handle goes on from the newest version of its table (Python,
  `timelake-ingest`; the JavaScript writer loads the table again), so the next commit ends otherwise.
- An idle writer whose version N hasn't been deleted yet: expiry has committed, and versions N, N+1, and N+2 are still
  there until its deletes arrive, or until the next expiry if they failed or the settings keep metadata files longer
  than snapshots. The write is refused, and M says nothing about N+1 any more, but N+2 does: a lost race
  ([#317](https://github.com/polythings/timelake/issues/317)). If the deletes were cut short, and N+2 is gone while N
  and N+1 are left, the outcome is unknown.
- A sequence number belongs to one snapshot. Each commit with a snapshot gives the next one, and `last-sequence-number`
  never goes down: a rollback, which adds no snapshot, and an expiry keep it. A table that was created again starts from
  0, but has another `table-uuid`, which is compared first.
- Considered for that writer: a client that repeats, and a comparison of times. The race is lost if the file that refused
  the write, and all that M knows of, have an older `last-updated-ms` than our version. That is unsafe with clocks that
  differ: a writer ahead of the others would take a commit that landed and expired for lost, write its rows twice, and
  delete manifests in use.
- Files that version N uses may be gone by then, while its metadata file is still there. If the writer can't find one,
  and a listing shows a newer version, it goes on from that one.
- While it uploads, the writer looks whether version N is still there (one HEAD). An idle writer thus goes on from the
  newest version. The check alone would keep the table right, but such a writer would put a version whose number expiry
  had freed long ago, and then often couldn't tell what became of it. The look alone would not be enough: N can go
  right after it.
- Why a listing, and not a look at N alone: an expiry that was cut short can have deleted N+1 and not N, and a drop
  deletes the versions one after the other. In both cases N looks unchanged, and N+1 was free.
- The argument needs a store whose listings show every finished write, as Amazon S3, Cloudflare R2, Google Cloud
  Storage, Azure, and MinIO say of theirs. On one whose listings lag, a commit that isn't listed yet is listed again and
  then unknown. A listing that shows the writer's version and not a later marker, or not a later version, takes a commit
  below them for good: rows reported as written can be missing then, as without the check.
- There is no setting to turn the check off: without it, rows reported as written can be missing, and maintenance can
  delete files the table uses.
- Considered: a marker, "metadata deleted below version X", that expiry writes before it deletes. Writers would read it
  (a GET) instead of listing. It is unsound while an older Timelake maintains the table, so it needs a new table
  format version.

Cost per commit: one HEAD, one LIST, and one round trip. The HEAD runs beside the uploads. The shared writer's store
interface has no `ETag`s, so beside the LIST it also reads version N's metadata file. On S3, an append takes 77 ms at p50
instead of 57 ms, nearly all of it the LIST ([#312](https://github.com/polythings/timelake/issues/312), with the
measurements).

**Idempotency.** An append carries the ID of its batch, or the IDs of several, and commits them with the rows
(`timelake_format::batch_ids`). Each attempt looks for them in the version it builds on: none known, commit; all known,
a duplicate, which does nothing; some known, an error that lists those, and nothing is written, since only the caller
knows which row belongs to which batch.

- **Where they are.** One ID is in the snapshot's summary (`timelake.batch-id`). Several are in a Parquet file of their
  own, `metadata/batch-ids-<uuid>.parquet`, which the summary names (`timelake.batch-ids`): hundreds of IDs in a summary
  would be in the metadata file, and so in every reader's way, for as long as the snapshot is kept. The file goes out
  with the data, so an append with several IDs makes one request more than one with one, and none one after another.
- **After expiry.** An expiry moves the IDs of the snapshots that go to the table's record, a file that a table property
  names (`timelake.batch-id-record`), in the same commit. It keeps an ID for `batch-id-retention` (7 days) after its
  commit, `max-batch-ids` (100,000) at most, and 4 MB of IDs at most: every process that appends with IDs reads it once
  after each expiry. The oldest go first. `batch-id-retention: off` keeps no record.
- **Which count.** Those of the current snapshot and its ancestors. The record has the sequence number of each ID's
  snapshot. The ID counts if that snapshot is in the history, or was when it expired: it isn't among the history's
  numbers and missing there, nor in the rollbacks that the table remembers (`timelake.rolled-back`). So it doesn't matter
  who rolled the table back. The next expiry takes the others out of the record.
- **Only the newest version says that an ID is known.** A writer's version can be from long ago, and another process may
  have dropped the table since, or rolled it back. So before an append ends for a known ID, the writer looks for the
  newest version (one LIST), and if there is a newer one, for the IDs in it. A new ID costs nothing more.
- **Files.** The record before, and the one an expiry is about to write, are on the list of expired files before the
  commit, so an expiry that stops anywhere leaves nothing for good, and forgets nothing. A writer that finds a file of
  IDs missing has an outdated version, and goes on from the newest.
- **A file that another program deleted.** Iceberg's metadata doesn't name these files, so a program that removes orphan
  files takes them. If one is missing in the newest version, too, an append fails with `BatchIdsLost`, which names it,
  unless every batch is known by the other files, or has a number that its input hasn't reached. `Table::maintain` and
  the shared writer's `maintain` (with `expire`) look for such files, one LIST if the table names any, and write an
  empty file under the same name, since the summary of a snapshot can't be changed. They look at the newest version
  after that, as an expiry may have taken the file out of use. The maintenance after an append doesn't
  look.
- **Another engine's expiry, through the REST catalog** ([spec 32](0032-rest-catalog.md)), moves the IDs to the record,
  too, as the catalog commits with the same code. A rollback through it leaves the record of rollbacks and the state of
  the ingestion (below). Without the catalog, another engine's expiry forgets the IDs.
- **Mixed versions.** Timelake 0.7.0 doesn't know the record or the files: its expiry forgets the IDs of the snapshots
  that it removes, and its appends don't find those in files.
- Why files, and not the table's metadata: [decision 14](decisions/0014-batch-ids-in-files.md).

**State that is carried on.** Snapshot summary properties whose names start with `timelake.ingest.` are the state of an
ingestion, such as the offsets of a stream (`timelake_format::ingest_state`). Every commit takes them over from the
snapshots before it: appends, compaction, and retention, of both writers.

- A commit by another engine doesn't have them; the next one of Timelake's takes them from the newest ancestor that has
  any. That one can expire first, whoever runs the expiry, so every commit also puts the state into the table property
  `timelake.ingest-state`, with the sequence number of its snapshot. Other engines keep properties that they don't know.
- The property counts only if no snapshot of the history has a state, and if its snapshot is in the history: a snapshot
  that a rollback took out is above the history's oldest one and missing in it, or in the rollbacks that the table
  remembers, as for the record of IDs.
- A rollback by Timelake writes the property as well, with the state of the snapshot that it goes back to.
- What is left: a rollback to a snapshot of another engine, or one by another engine, once the snapshots below have
  expired. Nothing says then what the version that is left had, so it has no state. If the engine rolls back through the
  REST catalog, only the first of the two is left.

**The number of a batch.** An ID is known for a limited time. A sender that numbers its batches can pass the number with
the name of its input (`BatchId::number`, Python's `batch_number`; the writer for JavaScript runtimes keeps the numbers
and has no option for them yet). The last number of each input is part of the state that is carried on
(`timelake.ingest.batch-number.<input>`), and each attempt looks at it where it looks for the IDs: that number and every
lower one are known, whatever the ID, without a limit.

- **Order.** An input has to append its batches in the order of their numbers, so it has one append on its way at a time,
  and sends the next one when the one before has succeeded. If it doesn't wait, and the first one fails for good while the
  second one is committed, the first one is a duplicate when it is sent again
  ([#621](https://github.com/polythings/timelake/issues/621)).
  A late one with a lower number would be taken for a duplicate, and its rows left out. The table can't tell the two
  apart. It does say the last number after a duplicate (`Table::batch_number`), so a caller can notice.
- **Together with IDs.** A batch counts as known if its ID or its number is. The error for an append of which some
  batches are known names all of those by their IDs.
- **Size.** 35 bytes, the digits, and the name, for each input and snapshot, and once in the property. With 100 inputs
  with names of 20 characters and 100 snapshots, that is about 600 KB in the metadata file.
- **Inputs that are gone stay.** Taking out what hasn't moved for longer than `batch-id-retention` would bring back the
  fault that numbers are there to prevent: an append that stood still for longer than that would be written twice.
- Considered: the numbers in a file of their own, as with the IDs. Every append would read one more file, and the numbers
  are few. Only in the property, not in the summaries: a rollback couldn't take the number back.

### Two-step commit (P4, built 2026-10-13)

A commit uploads everything it already knows (data files, manifest, last-value index, manifest list) in parallel, then
makes the one conditional write of `vN+1.metadata.json`. The version hint is updated afterwards, in the background
(Rust programs call `timelake::flush()` before exiting; the CLI and the Python package do). Commit p50 went 483 →
243 ms on S3 from a laptop, and the whole v0 ingest 1,307 → 795 s
([`bench/results/PERFORMANCE.md`](../bench/results/PERFORMANCE.md)).

**The hint only goes up (2026-12-26, #588).** It used to be written without a condition. If that request was slow, and
another process committed in the meantime, the late one put the older number back, until the table's next commit.
Timelake's readers noticed. DuckDB counted 1 row of 2, and failed once that version's file was gone. Now the hint is
read first, and replaced only if it is unchanged (`If-Match`), as the head is, with up to five tries. One that names a
later version stays, unless a table that was dropped without a marker left it. A lake object remembers the `ETag` of the
hint that it wrote last, and tries with that first. So a single writer reads its table's hint once, and each commit after
one of another process takes a GET more, in the background. Nobody waits for it.
- The shared writer has no such write (#589).

**A host that stops a process between calls,** as AWS Lambda does, stops these writes too. With the storage option
`timelake_background_writes=off`, a commit waits for them, at most for `commit-timeout`, and succeeds in any case:
`Table::unwritten` names what isn't written, and Python warns. `flush` waits for all that a process still writes, and
returns the same. `on` stays the default, since `off` costs time in each commit and gives readers of Timelake nothing.

Tried on S3 with processes that were stopped (SIGSTOP) as soon as `append` had returned. With `on`, the hint was behind on
each of 11 tables during the stop, and with `off` on none of 11. After at least 8 seconds, the process went on, and both
were written. After 17 minutes, the requests of 4 processes out of 6 had failed. The hint of 2 tables stayed behind until
the next commit; for the other 2, another process had committed meanwhile. No late write replaced a newer hint, and all
rows were there each time.

### How long a writer keeps trying (2026-12-25)

Only one writer can commit the version after N. One that lost waits 5 to 50 ms for each attempt so far, at most ten times
that, and tries again on the newest version. It fails with a conflict once `commit-timeout` has passed since the commit
began, a minute by default, and has deleted what it wrote by then. Until 0.7.0 it gave up after ten attempts, which says
little about time. In a simulation with 30 ms per request and 8 writers, each a second after its last append, that was
after 4 to 5.5 seconds, while other appends took up to 14 seconds with their maintenance and were fine. The one that
gave up had only been unlucky ten times, and its caller had to send the rows again.

- **0s** is one attempt, for a caller that would rather try again itself.
- It bounds when an attempt begins, not when it ends: the one under way is finished, so a commit takes up to one attempt
  longer.
- A process with a time limit of its own, such as a serverless function, needs a value well below that. If the process is
  stopped first, its files stay behind.
- It holds for every commit: appends, each step of maintenance, rollup refreshes, changes of settings and columns, and
  the writer for JavaScript runtimes. The maintenance in an append makes commits of its own, which count from their own
  start. None of them gives up earlier. A merge whose files another writer has replaced ends at the next attempt anyway,
  and one that is still of use would throw away the files it has written. In the simulation above, a merge needed 2
  attempts on average, and a minute is enough for about a hundred.
- Dropping a table, and the reads that start over because another process changed what they read, still try ten times.
- Why a time and not a number of attempts: [decision 12](decisions/0012-commit-timeout.md).
- Measured on S3 with 8 and 16 writers, each in a process of its own: a wait that doesn't grow (5 to 50 ms, or 0 to 250),
  and one that shrinks again after four attempts. None was better by more than two rounds of the same shape differ, and
  each sent more requests in at least three of four cases
  ([#557](https://github.com/polythings/timelake/issues/557) has the numbers). So the wait stays as it is.
- Also considered for many processes on one table, in the simulation with 8 of them
  ([#592](https://github.com/polythings/timelake/issues/592) has the numbers). The goal was a longest append below 10
  seconds, and no fewer appends in all. A pause of the winner, and tickets for those that lost, cost a quarter to two
  fifths of the appends. Taking in the finished files of those that lost gives about a third more, but the longest append
  still takes 15 seconds, the median is five times higher, and somebody has to remove what is left lying. So nothing is
  built, and the docs advise few processes with several writers in each, whose appends share a commit.

### What a lost attempt leaves to the next one (2026-12-25)

In the shared writer (`timelake-format`). A commit that merges manifests, or removes files, reads the table's manifests
and writes new ones. With 10,000 files that is 14 MiB. It did so again in each attempt, though the winner of the race had
mostly only added a file.

- **Kept from one attempt to the next:** the manifest of the files added, the manifests written in place of others, with
  the paths of those that they replace, and the paths of the manifests read that have none of the files to remove. That
  is a few paths and list entries per manifest, and never their contents.
- **When they are used again:** if every manifest that they replace is still in the newest snapshot. A manifest never
  changes, and a file is live in one manifest only, so the files in them are then as the attempt before had read them.
  If one is gone, because another writer merged or removed files, the manifests are read again. So they are if a merge
  would leave more than 8 manifests with those added since.
- After losing to an append, an attempt so reads the newest version and its manifest list, and writes one manifest list
  and the metadata file.
- **Sequence numbers** differ between attempts. The files added inherit theirs from the manifest list, as the
  specification of Iceberg has it, so the manifest doesn't name one that is wrong later.
- **One snapshot id for all attempts,** as the manifests' entries name it. An attempt begins only once the one before is
  known to have failed. The check compares the manifest list, too: if the newest version had the snapshot with that of an
  earlier attempt, the outcome would be unknown, and nothing would be deleted.
- **After "already exists",** when the file read back is another writer's, the attempt asks for no listing: the next one
  loads the newest version anyway, and the check judges by that, with the rules above. Only if that one doesn't tell, it
  reads version N+2. If the commit is in the table, it's done. That is the case of a write that was doubled on the way,
  whose version has expired since, and whose number another writer has taken. The commit ends there and then, also if
  its snapshot has expired in the newest version and only N+2 shows it: another attempt would write the rows again, and
  the files that this one left would be deleted though the table uses them. If the time for attempts is up, the writer
  loads the newest version once more for the check, before it reports that. An expiry has no snapshot of its own, so it
  just begins again on the newest version.
- **Files of a lost attempt** that the next one doesn't use are deleted beside the next one, once the newest version is
  known not to have the snapshot, and the rest when the commit ends. If the process stops before that, they stay. No
  snapshot uses them, so they only take space. Nothing deletes such files yet
  ([#50](https://github.com/polythings/timelake/issues/50)).

In a simulation (30 ms ± 50% per request, 60 MiB/s, no pause between appends, 480 appends per cell), together with one
append doing the maintenance ([spec 20](0020-maintenance.md)), p50 is 47 to 56% lower than before both, and p95 21 to 30%
lower with 4 writers and 9 to 18% with 8. The slowest 1% are 7 to 19% slower with 8 writers: that is the append that does
a merge, while others commit. Without what a lost attempt leaves, that one append was so slow with 10,000 files that p95
was 37% higher than with every writer merging.

The engine doesn't keep anything yet: it reads manifests through its cache of metadata files, so it saves the requests,
and not the writes.

### Commits of one process wait in a queue (2026-12-25)

In the engine. Of several writers in one process, such as the threads or tasks of a service, only one could commit the
next version, and the others lost an attempt each time, for a race that the process can settle by itself. Now the commits
that a lake object makes to the same table (by its location and uuid) wait in a queue, first come, first served, and
each starts from the newest version that the lake object has seen.

- **Held during a turn:** the commit only. Data files of 1 MiB and more are uploaded before the commit joins the queue.
  Smaller ones go out with the manifests, as before, or while the commit waits. Maintenance is outside: each of its
  steps waits for a turn only when it commits.
- **The time a commit waits** counts for its `commit-timeout`. When that is up, it makes one attempt without a turn, so
  no commit fails that wouldn't have failed without the queue. The error of one that loses then says how long it waited.
- **The refresh of a rollup** is one commit, so it takes one turn, and it waits for none while it has one. It says which
  files go and what the rollup reflects then, which is only right on the rows that it was made from. So it compares those
  with the newest version after its wait, before the first attempt. If another refresh has finished meanwhile, it gives
  the turn back and starts again.
- **A commit that ends** in any way (an error, a panic, or cancelled by its caller) gives its turn back.
- **A queue that doesn't move for 5 seconds:** the next one gets the turn, and the others keep their places. The commit
  that held them up races with them then. Behind a commit of several appends that is slow it takes 7 seconds: the turn
  comes to the first of them, who looks for 2 more whether the commit still moves. That counts for all of them. A commit loses its place if its runtime hasn't run for 6 seconds, or each of
  those would hold up the queue once more. The commit with the turn may be slow, keep losing to other processes, or
  belong to a runtime that nobody drives any more, as with several runtimes in one process.
- **Not in the queue:** expiry and changes of settings and columns, which build a new version from the newest metadata
  within one round trip, and the last-value index that maintenance builds again, which is of no use once other rows are
  in the table.
- **Switch:** the storage option `timelake_commit_queue`, `on` by default. `one-by-one` is the queue as it's described and
  measured here. With `on`, appends share a commit too (next section). `off` leaves the queue out.
- **Several lake objects** in one process race as several processes do: they don't share the versions they have seen, so
  the next one in a common queue would start from an old one.

On S3 from one EC2 machine in the same region, with a table of 1,000 files and inline maintenance on, without the queue →
with it, times in ms. Each number is of 960 appends in 2 rounds (1,440 in 4 rounds for 2 processes). None failed, and each
table had every row once:

| Processes × writers | p50 | p95 | p99 | Longest | Requests per append | Appends per second |
|---|---|---|---|---|---|---|
| 1 × 1, no pause | 79 → 78 | 244 → 220 | 618 → 612 | 1,098 → 1,133 | 14 → 14 | 8.1 → 8.3 |
| 1 × 8, no pause | 85 → 676 | 2,420 → 1,588 | 12,195 → 2,630 | 32,078 → 4,043 | 34 → 15 | 9.0 → 9.2 |
| 1 × 8, an append a second each | 391 → 264 | 2,391 → 719 | 3,919 → 1,340 | 6,507 → 2,721 | 36 → 14 | 6.3 → 7.7 |
| 1 × 32, an append a second each | 923 → 2,700 | 11,316 → 5,595 | 21,696 → 7,952 | 35,803 → 8,732 | 114 → 15 | 7.7 → 9.3 |
| 2 × 4, no pause | 83 → 312 | 3,282 → 2,404 | 12,537 → 11,939 | 20,559 → 18,204 | 36 → 22 | 8.7 → 9.2 |

And in a simulation (30 ms ± 50% per request, Tokio's paused clock, 20 s, inline maintenance on, means of 3 rounds):

| Processes × writers | Commits | p50 | p95 | p99 | Requests per commit |
|---|---|---|---|---|---|
| 1 × 4, no pause | 150 → 165 | 108 → 381 | 2,441 → 900 | 7,091 → 5,873 | 36 → 23 |
| 1 × 8, no pause | 161 → 170 | 114 → 772 | 4,671 → 1,729 | 8,040 → 5,081 | 55 → 23 |
| 1 × 32, no pause | 198 → 191 | 1,205 → 3,147 | 15,455 → 6,670 | 21,748 → 9,423 | 144 → 30 |
| 1 × 8, an append a second each | 121 → 151 | 686 → 261 | 2,819 → 668 | 3,928 → 5,256 | 49 → 23 |
| 2 × 4, no pause | 157 → 173 | 114 → 378 | 5,633 → 4,564 | 9,456 → 14,126 | 60 → 32 |
| 4 × 8, no pause | 188 → 189 | 819 → 896 | 17,255 → 18,398 | 22,774 → 20,599 | 155 → 50 |
| 8 × 1, no pause | 151 → 149 | 108 → 112 | 7,123 → 6,122 | 11,470 → 11,533 | 67 → 67 |

- Without a pause, the median is higher with the queue. Before, it was that of one lucky writer: one that has just
  committed is ahead of those that wait before they try again, and commits again. With 4 to 8 writers in one process,
  the writer with the fewest commits had 5 to 21 of them in 20 s, and has 14 to 26 with the queue.
- With 32 writers that each want to append once a second, the median rises from 0.9 to 2.7 s, though nothing appends
  without a pause: they ask for more commits than the table takes, about 9 a second, so nearly every append waits for
  most of the others. Only more appends per commit changes that (next section).
- With several processes that append without a pause, a commit whose turn it is can lose to another process many times,
  and those behind it wait as long. So the slowest 1% took longer with 2 processes of 4 writers in the simulation. On S3
  they didn't: 11.9 s instead of 12.5, from 9.8 to 14.0 in the four rounds instead of 11.5 to 15.3.

Why a queue, and what was tried and dropped: [decision 9](decisions/0009-commit-queue.md). Processes don't take turns with each
other, and don't commit each other's appends: [decision 10](decisions/0010-no-turns-between-processes.md).

### Appends that wait go into one commit (#563, 2026-12-25)

In the engine. A table takes about 9 commits a second on S3, however few rows each has, since each has to see the one
before it. In the queue, the appends of a process that come faster wait longer and longer. So an append whose turn it is
takes those that wait right behind it into its commit. (Databases do the same with the log that they flush for each
transaction, as "group commit".) Each append keeps its own data files. Its result has its own number of rows, files, and
bytes, and the version, snapshot, and attempts of the commit.

- **Which go together:** the append whose turn it is and those right behind it, up to the first one that doesn't fit. That one
  has the next turn, so nobody is overtaken. An append fits if:
  - its data files are uploaded, so that nobody waits for another one's upload;
  - it was written with the same schema;
  - it has no batch that one before it has, nor a batch with a number of the same input. The second one is then a
    duplicate in the next commit, or has a number that the table has to look at after the first;
  - it has no property for the summary under a name that one before it uses for another value, such as the state of the
    same ingestion;
  - the commit gets no more than 1,000 batches, as many as one append of an ingestion has, and no more than 1,000 data
    files. Each file is an entry in the manifest that every attempt writes, and a commit that takes long loses its races
    against other processes. An append that alone has more goes alone;
  - none of its rows can have the same insertion time as one of another append, or they wrote to different time
    partitions. Of two rows with the same series and time, the one with the later insertion time counts. If that is
    the same, too, or the table has none, the one in the later file counts, by commit and then by the file's name. For
    two appends in one commit, that would be the order of names, which changes when some of the files are compacted,
    and which the last-value index doesn't know.
- **Insertion times:** by default every append gives its rows its own time, to the microsecond. Rows can also bring
  theirs. So the times that the rows of the two appends really have are compared, up to 1,000 different ones in each.
  Of two appends that wrote to the same partition, the second one waits for the next commit if the table has no insertion
  time (`ingest_time=False`), if either has more times than that, or if both have the same one. A comparison of the
  series in the two appends isn't built. Parallel writers usually have different devices, but it takes a set of series
  for each append.
- **Who gains from it:** programs whose threads or tasks append to a table through one lake object. Several processes
  race for the next version as before. `timelake-ingest` gains nothing: it runs one pipeline in a process, which puts
  the batches that wait into one append already, and makes one at a time. Several pipelines in one process of the
  service aren't built. A Rust program can have them on one lake object (`Pipeline::open_in`). With HTTP inputs, each
  batch has the time of its arrival, so their appends go together. A stream such as Kinesis gives each record a time
  of its own, which can be more than 1,000 in an append, and two shards can give the same one. Then they go one by
  one.
- **What the table has already** is looked up before each attempt, for all batches at once. An append with a batch that
  the table has is taken out, and finds out alone whether it's a duplicate or an error (a part of its batches). The others go
  on. That happens with several processes, or after a lost race.
- **If the commit fails** for a reason that isn't a lost race, nothing of it is in the table, and each append goes on
  alone, so that each gets the error that is its own. They keep their places in the queue: they go on in their old
  order, and before the appends that came after them. Otherwise the older of two rows with the same key could be
  committed last, and count, or a numbered batch come after the next one of its input, and be left out. If the outcome
  isn't known, it isn't known for each, and nothing is deleted.
- **A slow commit has no places to go back to.** If it was overtaken after 7 seconds and fails later, its appends go to
  the end of the queue. Keeping the places wouldn't keep the order either: the append that overtook them is in the table
  by then, as it is when the slow commit succeeds. So whoever needs an order waits for one append before making the next
  ([#621](https://github.com/polythings/timelake/issues/621)). Rows have an insertion time by default, from before the
  commit, so the later of two rows counts also then.
- **After a lost race** the appends try again together, but for those whose `commit-timeout` is up: they get their error.
- **The summary** has the ids of all batches (in one file, if they are several) and the properties of all, so
  `find_batches` finds each. `timelake.appends` is the number of appends, if they are several. Which rows came with which
  isn't in the table. So `rows_of_append` and `rows_of_batch` return nothing for such a commit, and not the rows of the
  others. The rules of an ingestion then take the rows that were sent again ([spec 36](0036-ingest-and-rules.md)).
- **A rollback** goes to a snapshot, so it takes out all appends of a commit or none. `timelake info` and `info()` say how
  many a snapshot has. With `one-by-one` each has its own.
- **Maintenance:** one append does what is due for all, in the partitions that any of them wrote to; the results of the
  others have no report. It's the last one that does maintenance and whose caller still waits: it has waited the
  least. For other writers, the commit is that of one append with maintenance, whose turn comes by its sequence number
  ([spec 20](0020-maintenance.md)).

**A caller that gives up** (a cancelled future) leaves the commit, until its metadata is on its way: the append isn't
committed then, as if it had a commit of its own. If it gives up later, and that attempt loses the race, the next one is
without it, too.

**Before each attempt** the commit looks at the same things as that of one append: whether this version of Timelake may still
write to the table, which another process can have upgraded or partitioned in another way, and which batches the table has.

**Where the commit runs.** In a task of its own on the runtime of the append whose turn it was. It can't be a part of
that append's call: a caller that gives up would then end the commit of the others. A runtime of the engine's own would run
the caller's object store and its connections on another runtime than the one they belong to. But a runtime can end, or
stand still if nobody drives it, such as one that a thread only runs for the length of a call. So the others watch it:

- The task counts up once a second. An append that sees no change for 5 seconds leaves the commit, and goes on alone, at
  its place in the queue.
- Right before the task sends the new version's metadata, it looks whether anybody has left, under the same lock. If so, it
  begins again without them. So an append that has left is never committed by the task, also if the runtime goes on much later.
- Once the metadata is on its way, nobody can leave: it may land at any time. An append that sees no change for 30 seconds
  then ends with "commit outcome unknown". Sent again with its batch id, it's written once.
- If the runtime ends, the others notice at once, and do the same.

A slow commit isn't one that stands still: the task goes on counting while it waits for the store.

**Switch:** `timelake_commit_queue` is `on` by default, and `one-by-one` leaves each append its own commit.

**On S3** from one EC2 machine in the same region, with a table of 1,000 files, appends of 100 rows, and inline
maintenance on, `off` → `one-by-one` → `on`, times in ms. Each number is of 960 appends in 2 rounds. None failed, and each
table had every row once:

| Processes × writers | p50 | p95 | p99 | Longest | Requests per append | Appends per second |
|---|---|---|---|---|---|---|
| 1 × 8, no pause | 80 → 660 → 189 | 3,549 → 1,550 → 452 | 11,026 → 2,273 → 628 | 24,341 → 5,649 → 2,141 | 35 → 15 → 5 | 9.4 → 9.5 → 28.5 |
| 1 × 8, an append a second each | 362 → 241 → 158 | 2,318 → 699 → 520 | 4,012 → 1,103 → 1,005 | 7,405 → 1,879 → 1,537 | 35 → 14 → 11 | 6.4 → 7.8 → 7.9 |
| 1 × 32, no pause | 102 → 2,635 → 321 | 14,221 → 5,490 → 390 | 29,395 → 6,076 → 488 | 45,790 → 8,508 → 613 | 95 → 15 → 2 | 9.2 → 9.7 → 90.5 |
| 1 × 32, an append a second each | 912 → 2,647 → 163 | 10,849 → 5,560 → 338 | 20,006 → 7,649 → 404 | 32,270 → 8,539 → 436 | 115 → 15 → 3 | 8.0 → 9.4 → 30.9 |
| 2 × 4, no pause | 81 → 286 → 160 | 3,278 → 2,841 → 655 | 15,218 → 9,560 → 5,231 | 24,911 → 20,468 → 15,863 | 37 → 23 → 14 | 9.0 → 9.5 → 14.5 |

In one of the two rounds of 1 × 8 with an append a second each, the p99 was higher with `on` than with `one-by-one` (1,025 and
878), and in the other lower (919 and 1,250).

**One writer** must not pay for this. It was measured with two tables for each setting, and one append to each of the six
tables in turns, 4,200 appends for each setting in 3 runs (ms; in brackets, the lowest and the highest of the six tables of
a setting):

| | `off` | `one-by-one` | `on` |
|---|---|---|---|
| p50 | 77.4 (76.9 to 78.1) | 78.1 (77.0 to 79.1) | 77.9 (77.2 to 78.6) |
| p90 | 194 (192 to 195) | 196 (193 to 197) | 196 (194 to 198) |
| p95 | 499 (499 to 522) | 508 (508 to 530) | 503 (503 to 538) |
| p99 | 605 (596 to 612) | 615 (610 to 621) | 614 (609 to 631) |
| Requests per append | 13.4 | 13.4 | 13.4 |

Between `one-by-one` and `on`, append by append, the difference is 0.0 ± 0.3 ms on average. The queue itself, `off` against
both, costs 1.2 ± 0.3 ms. The 95th percentile says little here: 5.0% of the appends do a merge that takes longer than 300 ms, so
it falls right on the edge between them and the others, and small runs had anything from 219 to 270 ms or 500 there.

### A writer asks a catalog to wait (2026-12-26)

A REST catalog that puts appends on top of each other ([spec 32](0032-rest-catalog.md)) has the next version ready as soon
as the last one is there. Those who write to the same table without it need more time for an attempt. An expiry of
snapshots reads the files of all that are kept, which takes a second or more, so it could lose every race for longer than
`commit-timeout`. Now they ask:

- **A request** is a file beside the versions, `metadata/version-wanted-<uuid>`. A writer puts it when it has lost a
  version to such a catalog, during the wait that comes then in any case, and again after each further race that it lost.
  It deletes the file when it has committed or given up.
- **Nobody looks for them.** The listing that ends each commit asks for names that begin with `v`, so the requests are in
  it. As long as nobody asks, this costs no request and no time.
- **The catalog waits** after its commit until the requests in that listing are gone. It looks every 50 ms, for 5 seconds
  at most. Then it deletes those that are left, since their writers have ended or ask again, and goes on from the newest
  version. Who asks meanwhile is waited for after the next commit. So there is at least one version of the catalog between
  two waits, and a writer that was killed holds it up once.
- **Only such a catalog is asked:** its snapshots have `timelake.rebased-manifest-list` in their summary. Writers don't
  look at each other's requests, and catalogs don't ask. Taking turns among equals costs more appends than it brings
  ([decision 10](decisions/0010-no-turns-between-processes.md)).
- **The last-value index,** which maintenance builds again after another engine's commit, is made of the rows that the
  newest version has, so each append is a lost race for it. One request stays for all its attempts.
- **The WebAssembly writer** doesn't ask. It tries again as before.
- **Switch:** the storage option `timelake_commit_requests`, `on` by default. With `off`, a writer doesn't ask, and a catalog
  doesn't wait.

What it brings, and what else was measured: [decision 50](decisions/0050-a-writer-asks-a-catalog-to-wait.md).

### The times of versions, and clocks that disagree (2026-12-26, #744)

A version has a time (`last-updated-ms`), and the version after it logs that (`metadata-log`). A snapshot has one, too,
and `snapshot-log` says when each was current. All come from the clock of the machine that commits. The format asks for no
order before version 4. But `iceberg-rust` and Iceberg for Java refuse a table in which a time is more than a minute
before the one logged in front of it. `iceberg-rust` looks when it reads a version, not when it builds one, so Timelake
0.7.0 could commit a version that it couldn't read.

- **A writer whose clock is behind** gives its version a time one millisecond after that of the version it builds on. That
  goes for every commit, with rows or without, of the engine, of the shared writer, and of the REST catalog. So the times
  never go back, and a machine with a wrong clock can write. Before, `iceberg-rust` refused its snapshots (#583).
- **The same time wouldn't do.** Of snapshots with one time, Iceberg for Java takes the first for a query as of that time or
  any after it, until there is one with a later time. Spark then wouldn't find the newest rows.
- **A table whose times go back** is read with its times put in order: each that is before the one in front of it gets
  that one. No time gets earlier. The snapshots' own times stay, and so does what is in order already, which a test makes
  sure of with the metadata files of all releases.
- **The next commit writes them so**, whichever it is. `maintain` writes a version for it if there is nothing else to do,
  whatever it is told to leave out, and reports it (`times_put_in_order`). That version has everything that the one
  before it had, also all entries of both logs, so rollbacks and queries for an older snapshot by its id work as before.
  A query as of a time can find another snapshot than before, if its time was raised. `info` warns as long as the newest
  version is refused.
- **Such a version gets no new head.** Its head would have the times in order while its metadata file hasn't, and nobody
  would find out any more.
- **Snapshots with the same time** can still be there: 0.7.0's TypeScript writer made them, a time that was put in order is
  the same as the one in front of it, and the catalog commits several together. What goes by their order, such as an expiry
  that keeps the newest ones, goes by their sequence numbers.
- **A clock that is ahead** isn't noticed by the one who writes. Its version is right in itself. The next ones get times
  just after it, until the other clocks have caught up. `info` warns if the last change is more than a minute ahead of its clock.
  What such a time does, how a writer could notice it by the time that the store gives with each answer, and why
  `iceberg-rust`'s limit of a minute isn't followed: [decision 71](decisions/0071-times-that-go-back.md).

### iceberg-rust's write support (Q7, answered 2026-10-11)

Append and read are solid and DuckDB-compatible on v2 and v3. Replace, row-delta, delete writers, branch commits,
manifest merging and file cleanup are missing and can't be added from outside the crate, so Timelake implements its
commit layer on iceberg-rust's public types (D13). Details: `spikes/iceberg-write/README.md`.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D13 | Timelake owns its commit layer (append, replace, row-delta, overwrite, branch commits, rewrite-manifests) on iceberg-rust's public types. Forking and maintaining our own iceberg-rust is acceptable if needed. Upstreaming is welcome but low priority. Iceberg Java, iceberg-cpp, and iceberg-go serve as **reference implementations** to learn from (never to copy) and as **conformance oracles** in tests (Phase 0 finding, `spikes/iceberg-write`) | Accepted ([why](decisions/0013-own-commit-layer.md)) |

## Open questions and issues

- [#39](https://github.com/polythings/timelake/issues/39) Commit: specify how each pair of concurrent operations resolves
- [#589](https://github.com/polythings/timelake/issues/589) Shared writer: a late version hint or head can replace a newer one

## History

- 2026-10-11: commit layer decided (D13, Phase 0)
- 2026-10-12: built in v0
- 2026-10-13: two-step commit (P4)
- 2026-10-19: moved from SPEC.md into spec 3, then into this spec when the specs were regrouped one per feature.
- 2026-10-20: uncertain outcomes: a failed or refused metadata write is read back before anything is deleted (#21,
  #165).
- 2026-10-20: the protocol's rules (summaries, last-value index, manifest plan, read-back, backoff) defined once in
  `timelake_format::commit` for the engine and the WASM writer; the WASM writer loads new metadata before it commits
  it, as the engine does.
- 2026-12-23: a commit is confirmed by a listing after the write, so that a writer that held a version until its
  successor was expired, or its table was dropped, can't go on beside the table (#256). A version missing from the
  listings is no commit. A load that fails keeps no version that it hasn't accepted.
- 2026-12-24: the conditional write is sent once, and again only by the writer, after it has looked for its file. So a
  write refused by another writer's file is a lost race, however far the table is by now, and so is a version whose
  files have expired. An idle writer no longer ends in "commit outcome unknown" each time it tries, while expiry's
  deletes are under way (#317).
- 2026-12-24: a drop is a commit, whose version is a marker, and version numbers of a name are never used twice. Before,
  a table created under the name of a dropped one started at version 1 again, among the numbers of the old one's
  versions. Writers then had to find out which of the files above were the old one's, and deleted them, with a late
  delete hitting the new table (#274), and an old writer's version or head hiding it (#51, #277). Now they delete no
  version but their own.
- 2026-12-25: a commit keeps trying for a time (`commit-timeout`), not ten times.
- 2026-12-25: in the shared writer, an attempt after a lost race uses the manifests of the one before it (#443).
- 2026-12-25: a write that another writer's file refused is a lost race only if something shows it: the metadata log, the
  sequence numbers, or version N+2. Before, it always was one, also if the write had landed the first time and expired
  since. Its manifests were then deleted while the table used them, and an append wrote its rows twice (#518).
- 2026-12-25: tests kill a process at every request of an append, a compaction, a retention, and an expiry (#26).
- 2026-12-25: a writer whose table was dropped without its files leaves its version there if the drop kept it (#507).
- 2026-12-25: an append takes the IDs of several batches, and a table knows them after their snapshots have expired
  (#48). The state of an ingestion is carried on by every commit (#47). A batch can have a number, which a table knows
  without a time limit (#48).
- 2026-12-25: commits of one lake object to the same table wait in a queue instead of racing (`timelake_commit_queue`).
- 2026-12-25: both also hold after another engine's expiry or rollback, if it goes through the REST catalog (#558).
- 2026-12-25: appends that wait in the queue go into one commit (#563). `timelake_commit_queue=one-by-one` leaves each its
  own.
- 2026-12-26: the version hint is written only if it is unchanged, so it never goes back to an older version (#588).
- 2026-12-26: a commit can wait for its version hint and head (`timelake_background_writes=off`), for AWS Lambda.
- 2026-12-26: nothing is added for many processes that append to one table (#592).
- 2026-12-26: a writer that loses to a REST catalog asks it to wait (`timelake_commit_requests`).
- 2026-12-26: a machine whose clock is behind can't make a table unreadable, and can commit (#744, #583).
