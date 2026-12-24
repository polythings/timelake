---
number: 2
title: Commits
area: Tables and storage
status: done
updated: 2026-12-24
versions: [0.1.0, 0.2.0, unreleased]
related: [1, 3, 11]
issues: [26, 39, 47, 48, 51, 274, 312]
---

# 2. Commits

**Done** · updated 2026-12-24 · versions 0.1.0, 0.2.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Fast first queries on object storage](milestones/fast-first-queries.md), [Tuned on real data](milestones/real-data.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 1](0001-iceberg-tables.md), [spec 3](0003-object-store-catalog.md), [spec 11](0011-appends.md)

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
  - Another file: another writer's. The race is lost, however far the table is by now.
  - No file: it's gone again. If the write was doubled on the way, it was the writer's own, and has expired since. The
    check below decides.
- After a write with no clear answer (a server error, a timeout, a lost connection), which may have landed, or may land
  later:
  - No file: it sends the write again after a wait. From here on, "already exists" isn't clear either.
  - Another file: this proves nothing yet. The version can have landed, been built on, and been deleted by expiry before
    the writer read it. The check below decides.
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
- What stays open with a write that was doubled on the way: before the writer reads the file back, others have committed
  so much that expiry has deleted it, and one more writer, as far behind, has put its own version under the number,
  which it hasn't removed yet. The check still looks for the commit's snapshot in the table's newest version, which it
  reads in any case, to go on from it. If that has expired, too, the commit counts as a lost race: its rows are written
  twice, and its manifests, which later snapshots use, are deleted. A change without a snapshot counts as lost even if
  the table's log has an entry of the same millisecond: another writer's can have that, too. A rollback is then made
  again, and takes out what others appended since.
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

**Which metadata files are the table's.** Versions are created one after the other, and expiry always keeps the one
before the newest. So the newest version is the newest listed file that comes right after another one (or version 1). A
file without the one before it was left by a writer that stopped between writing it and checking it. Below the newest
version it can be this table's, as expiry frees names there, and nobody reads it. Above it, it is another table's, or
someone deleted the version before it by hand. So loads and checks read such a file: with the table's `table-uuid` it is
the newest version, with another one they skip it, and if it can't be read, that is an error. If no file comes right after
another, someone deleted files by hand, and the newest file is the newest version.

Nor is a file with the table's `table-uuid` always the table's: a writer of a table that was dropped, and created again
since, may have put it right after the new one's newest version. Whoever goes on from a version it doesn't know makes
sure:

- A check takes a version for the table's if version N is still there, unchanged. Without it, the version before has to
  have the same `table-uuid`; if that one is missing too (deleted by hand), the check reads on downwards until two in a
  row have it, or version 1 does.
- A writer that loads the table again after a lost race, or after its version was deleted, takes a version of its table if
  it is exactly the one the check found, or if the version before it, read after it, is the table's too.
- A load by name compares the `table-uuid` with the head's, or with that of the version the process knows. If they
  differ, it looks for the newest version of that table, and takes the file it found only if that table is gone. If it
  can't tell, the load fails.

**Confirmed after the write.** `vN+1.metadata.json` is also absent where it was deleted: expiry deletes the oldest
metadata files, and dropping a table deletes all of them. So a conditional write that succeeds is a commit only if
version N was still the table's newest. Every commit, in both writers, therefore lists the metadata files after the
write, and only then acknowledges it, updates the hint and the head, caches it, or deletes files. M is the newest
version listed with the table's own `table-uuid`; files of other tables are read and passed over:

| Version N | M | The write landed | No clear answer |
|---|---|---|---|
| there, unchanged | none after N+1 | N+1 is listed: committed. It isn't: list again, and after four listings unknown. | Lost if another writer's N+1 is there; if there is none, unknown: ours may still land. |
| any | newer | Version M tells. Its metadata log lists N+1 with our `last-updated-ms`, or it has our snapshot: committed. It has another snapshot with our sequence number: lost. Its log lists another N+1: unknown, since someone deleted that one by hand. Neither: committed if M is at most N+2 and N+1 is listed (below), or else unknown. | The same, except that another N+1 in the log is a lost race, and one with our `last-updated-ms` isn't enough: two writers can commit in the same millisecond, so the snapshots decide. If neither tells and M is at most N+2, another N+1 is a lost race. |
| gone, or another file | none | The table was dropped ("not found"), or dropped and created again (a conflict). A second listing and a read of version N have to agree. | The same if another table's N+1 is there. Otherwise unknown: ours may still land. |

A write that another writer's file refused is a lost race in every row, unless M has our snapshot. The check then only
finds M, or that the table is gone. If it can't, that isn't an unknown outcome: the writer loads the table again.

A lost race removes the writer's metadata file, if it is there, and tries again on M. A dropped or replaced table
removes it too, and the commit fails: a change is never rebased onto another table.

- Why the metadata log proves it: expiry at version V, whose log has l entries, deletes only versions below V - (l+1).
  A log grows by at most one entry per version, so an entry in M's log that is older than V was in V's log too, and V
  didn't delete it. If M's log lists N+1, that name was never deleted, and the write that found it free is the commit.
  Even with an empty log, deleting N+1 takes a version of at least N+3. This holds for every Timelake version that
  expires the table, and for any metadata log setting, changed in between or not.
- The log alone doesn't show that a table was created again, so version N must also still be in the listing with the
  `ETag` the writer knows, or M must have the table's `table-uuid`. A newer file of another table is no proof that the
  writer's table is gone: a writer of a table dropped earlier may have left it there a moment ago.
- A version can be deleted between the listing and reading it, if others commit that fast. The writer then lists again,
  four times in all, and after that the outcome is unknown. So is one with more than 100 files of other tables. A search
  for the newest version alone, before a retry or for a load, ends at two files in a row of the same other table, unless
  version N is known to be there: nothing is deleted on the strength of that.
- Version N is compared by `ETag`. A different or missing one leads to a read, and a comparison of `table-uuid`,
  `last-updated-ms`, and current snapshot; it is never by itself a reason to delete anything. Nor is a file missing
  from the listing: with more files than fit one request, a listing isn't one moment.
- A metadata file is removed only after reading it back and finding the writer's own bytes, or as a leftover (below).
- The attempt's other files: a commit keeps them all. A lost race deletes its manifests, manifest list and last-value
  index, and the next attempt uses the data files again, unless one of them failed to upload: that is an error for this
  attempt and every later one. A dropped or replaced table: all of them are deleted, data files included; if the
  metadata file can't be removed, the outcome is unknown instead, since that version may be the newest under the
  table's name. Unknown: all of them stay.
- "Unknown" is a commit outcome unknown (above). It takes a writer whose version N is still there, or was when it
  looked, while others have committed more versions than the metadata log lists, and either every snapshot of that time
  has expired since, or the change adds no snapshot (settings, expiry). And the write has to have landed under a number
  that expiry freed, or its answer was lost. After it, a handle goes on from the newest version of its table (Python,
  `timelake-ingest`; the JavaScript writer loads the table again), so the next commit ends otherwise.
- An idle writer whose version N hasn't been deleted yet: expiry has committed, and versions N and N+1 are still there
  until its deletes arrive, or until the next expiry if they failed or the settings keep metadata files longer than
  snapshots. The write is refused, and M says nothing about N+1 any more. As the write was sent once, and the file read
  back is another writer's, that is a lost race. If the file is deleted between the refusal and the read, and M doesn't
  tell, the outcome is unknown.
- Considered for that writer: a client that repeats, and a comparison of times. The race is lost if the file that refused
  the write, and all that M knows of, have an older `last-updated-ms` than our version. That is unsafe with clocks that
  differ: a writer ahead of the others would take a commit that landed and expired for lost, write its rows twice, and
  delete manifests in use.
- Files that version N uses may be gone by then, while its metadata file is still there. If the writer can't find one,
  and a listing shows a newer version, it goes on from that one.
- While it uploads, the writer looks whether version N is still there (one HEAD). An idle writer thus goes on from the
  newest version without a write to take back. This look alone would not be enough: N can go right after it.
- There is no setting to turn the check off: without it, rows reported as written can be missing, and maintenance can
  delete files the table uses.
- Considered: a marker, "metadata deleted below version X", that expiry writes before it deletes. Writers would read it
  (a GET) instead of listing. It is unsound while an older Timelake maintains the table, so it needs a new table
  format version.

Cost per commit: one HEAD, one LIST, and one round trip. The shared writer's store interface has no `ETag`s, so it reads
version N's metadata file twice instead of the HEAD. On S3, an append takes 77 ms at p50 instead of 57 ms, nearly all of
it the LIST ([#312](https://github.com/polythings/timelake/issues/312), with the measurements).

**Leftovers of dropped tables.** A writer of a dropped table that stops between writing a version and checking it (a
crash, a cancelled call) leaves a metadata file above the versions of a table created again under the name. Loads skip
it, until the new table gets to its number. So a writer whose version is confirmed, or whose version N is still there,
deletes the files above its table's newest version, from the last to the first, each only after it has

1. read the file, and found another `table-uuid` in it, and then
2. read its own table's newest version, and found that very version still there.

In this order: the table was there after the file was read, so the file can't be a version of a table created since. A
file that can't be read, or has no `table-uuid`, stays, and loads and commits fail and name it. What
such a file references isn't deleted with it: its writer may still be running and clean up itself, and the rest is for
the orphan cleanup ([#50](https://github.com/polythings/timelake/issues/50)). The delete is sent once. If the store
answers with an error, the file stays until the next commit, which reads both files again: repeated by the store client,
the delete could arrive when another writer has deleted the file and committed its own version under that name. A delete
that is only slow still can. Between step 2 and its arrival, another writer can take the number, or the table can be
dropped and created again. Making the delete conditional is
[#274](https://github.com/polythings/timelake/issues/274).

In three cases a leftover hides the new table from a process that opens it, or that knows it by a version that has
expired, or knows the dropped one:

- The head is the dropped table's, and the leftover is *anywhere above* the new table's versions. The head names it, and
  the listing agrees. Timelake 0.7.0 writes the hint and the head with every version, so one commit with it after the
  drop is enough: dropped at version 500, with the new table at version 3, it writes version 501.
- Two or more leftovers come *in a row*, wherever they are above, and whichever head is there: a process that doesn't
  find the version it knows takes them for a table that is there. It takes a writer with Timelake 0.7.0 or older, which
  doesn't check, or more than one crash.
- There is no head, and the leftover comes *right after* the new table's newest version. In a listing it looks like the
  next one.

What such a process appends is acknowledged, and deleted by the new table's next commit. Its expiry leaves the new
table's metadata files alone, as it reads whose each is ([spec 20](0020-maintenance.md)). All of this ends with a commit
by a process that has the new table open, or by deleting the files by hand. A process records a version as seen, for its
next load to start from, only once it has made sure that the file is the table's.

Versions of a dropped table can also lie *below* the new table's: a process with Timelake 0.7.0 that goes on with the
dropped one finds the numbers free that expiry has deleted, and writes the hint and the head with each version. The
files alone don't tell this from the case above, where the new table is the lower one. So nothing is concluded from
which table has the lowest version, nor from a head whose version is there: taken for the table, the dropped one would
have the new one's versions above its own, and a commit to it would delete them as leftovers. That can still happen in
two ways ([#51](https://github.com/polythings/timelake/issues/51)): with `timelake_version_lookup=hint`, which opens the
version that the dropped table's hint or head names without comparing it with the listing, and for a writer that has the
dropped table open, if its look at the versions fails or it stands still before its put, and the put is refused.

**Idempotency.** A batch can carry an ID that is recorded in the snapshot summary. An append whose ID is in the history
of the current snapshot is a no-op and reports 0 rows. The ID is known as long as that snapshot is kept: by default for
an hour, and at most 100 commits. So after an unknown outcome, a retry with the same ID leaves the rows in the table once
unless the first commit landed and its snapshot has expired by then
([#48](https://github.com/polythings/timelake/issues/48)).

### Two-step commit (P4, built 2026-10-13)

A commit uploads everything it already knows (data files, manifest, last-value index, manifest list) in parallel, then
makes the one conditional write of `vN+1.metadata.json`. The version hint is updated afterwards, in the background
(Rust programs call `timelake::flush()` before exiting; the CLI and the Python package do). Commit p50 went 483 →
243 ms on S3 from a laptop, and the whole v0 ingest 1,307 → 795 s
([`bench/results/PERFORMANCE.md`](../bench/results/PERFORMANCE.md)).

### iceberg-rust's write support (Q7, answered 2026-10-11)

Append and read are solid and DuckDB-compatible on v2 and v3. Replace, row-delta, delete writers, branch commits,
manifest merging and file cleanup are missing and can't be added from outside the crate, so Timelake implements its
commit layer on iceberg-rust's public types (D13). Details: `spikes/iceberg-write/README.md`.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D13 | Timelake owns its commit layer (append, replace, row-delta, overwrite, branch commits, rewrite-manifests) on iceberg-rust's public types. Forking and maintaining our own iceberg-rust is acceptable if needed. Upstreaming is welcome but low priority. Iceberg Java, iceberg-cpp, and iceberg-go serve as **reference implementations** to learn from (never to copy) and as **conformance oracles** in tests (Phase 0 finding, `spikes/iceberg-write`) | Accepted |

## Open questions and issues

- [#26](https://github.com/polythings/timelake/issues/26) Tests: crash at every step of a commit
- [#39](https://github.com/polythings/timelake/issues/39) Commit: specify how each pair of concurrent operations resolves
- [#47](https://github.com/polythings/timelake/issues/47) Commit: carry Timelake state forward on every commit, compaction included
- [#48](https://github.com/polythings/timelake/issues/48) Commit: batch-id idempotency ends when snapshots expire
- [#51](https://github.com/polythings/timelake/issues/51) Lake: a dropped and recreated table can take a commit from a stale writer
- [#274](https://github.com/polythings/timelake/issues/274) Commit: conditional deletes of metadata files, and reading back a refused create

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
  successor was expired, or its table was dropped, can't go on beside the table (#256). The newest version is the newest
  file that comes right after another, and writers remove what writers of dropped tables left above it. No writer goes on
  from a file only because it has its table's `table-uuid`, and a version missing from the listings is no commit.
  A load that fails keeps no version that it hasn't accepted.
- 2026-12-24: the conditional write is sent once, and again only by the writer, after it has looked for its file. So a
  write refused by another writer's file is a lost race, however far the table is by now, and so is a version whose files
  have expired. An idle writer no longer ends in "commit outcome unknown" each time it tries, while expiry's deletes are under way (#317).
