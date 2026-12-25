---
number: 20
title: Maintenance runs, retention and expiry
area: Maintenance
status: in-progress
updated: 2026-12-25
versions: [0.1.0, 0.3.0, 0.5.0, unreleased]
related: [13, 19, 27]
issues: [18, 50, 271, 313, 433, 443]
---

# 20. Maintenance runs, retention and expiry

**In progress** · updated 2026-12-25 · versions 0.1.0, 0.3.0, 0.5.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Tuned on real data](milestones/real-data.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 13](0013-wasm-writes.md), [spec 19](0019-compaction.md), [spec 27](0027-rollups.md)

## Summary

The jobs Timelake replaces Glue with (compaction, rollup refresh, retention, snapshot expiry and file cleanup) run
inline after appends when thresholds are met, or as one stateless `timelake maintain` command. Nothing outside
Timelake has to be scheduled. Orphan-file cleanup and sharded runs are open.

## Design

`timelake-maintain` runs as a set of idempotent, independently schedulable tasks:

| Task | What it does | Status |
|------|-------------|--------|
| Compaction | [spec 19](0019-compaction.md) | Built |
| Rollup refresh | Incremental, from the raw table's changed buckets ([spec 27](0027-rollups.md)) | Built (0.5.0) |
| Retention | Per-table TTL (e.g. raw 90 d, 1-min rollup 2 y, 1-h rollup forever). Drops whole partitions (metadata-only when aligned), after the rollups were refreshed ([spec 27](0027-rollups.md)), by the newest version's retention. The report has how many rows went, and `append` and `import` in the CLI say it (#477) | Built |
| Snapshot expiry | Expires old snapshots and deletes the files only they reference, never one a branch or tag points at; `timelake.keep-snapshots-until` keeps them longer (0.3.0, for upgrades). What the kept snapshots use is read in full first: if a manifest list or manifest of one is missing, expiry stops with an error naming it and deletes nothing; one only expired snapshots used that is already gone is skipped. In the engine it also runs after an earlier step failed, for example because a table's [key can't be told](0004-table-contract.md#key-columns-another-program-renamed) (unreleased) | Built |
| Expired files | Files only expired snapshots used are deleted `timelake.expired-file-retention` (1 h, or `off`) after the last of those snapshots stopped being the current one; see below | Built (unreleased) |
| Orphan cleanup | Deletes files no snapshot references (#50) | Planned |
| Manifest rewrite | Clusters manifests by time so planning stays fast as tables grow | Planned |

**Expired files** (built 2026-12-23, #13). Snapshots expire by count to keep the metadata small, but a query reads the
files of the snapshot it planned against for as long as it runs. When a snapshot stopped being current is in the
metadata's snapshot log. Expiry deletes the files of snapshots replaced longer ago than the setting, and leaves the rest
on a list, `metadata/timelake-expired-<ms>-<uuid>.json` (when they may go, and their URIs, with the table's
`table-uuid`). The time is in the name, so an expiry finds the lists that are due with one LIST and no reads. Readers
never look at the lists, and a Timelake that doesn't know them only leaves the files, so the table format version stays.
With many commits a minute, thousands of files wait in `metadata/`. Object stores list by prefix and don't notice. On the
local disk, a listing reads the names in the directory and looks only at the files whose names match (#433).
- Both kinds are listed before the version without the snapshots is published, those the run deletes itself as well.
  Whatever fails after that, a later run finds the files; a list whose version was never published names files in use,
  which stay. A list is due 10 minutes after it is written at the earliest: a concurrent run that found it earlier, still
  before that version, would drop it.
- When several runs expire at once, one publishes. The others look again, find the snapshots gone, and delete their own
  lists: the files are on the list of the run that published, or in use. A run that has to start over expires only the
  snapshots of its first attempt, so that it doesn't write another list each time others commit.
- A list whose version was never published can end the wait of a file early: after a rollback to a snapshot on it, and a
  later expiry of that snapshot, the file goes when the first list is due, not the second.
- Each list is worked through on its own. One that can't be read, or has a file that can't be deleted, stays; the run
  goes on with the others and the metadata files, and returns the first error at the end. A file that can't be deleted
  keeps none of the others of its list: the shared writer sends a request that failed again in halves, so that it takes
  about 15 for one bad file in 100, and a Worker's limit on requests isn't reached. After three such files, or lists, it
  leaves the rest, or a writer that may not delete would try more of them with every expiry. Each run starts at a random
  list, so a few bad ones don't block the others.
- A list with another `table-uuid` stays, and its files with it: a writer of a dropped table can leave one beside the
  table created in its place, and what of it is in use can only be told from its own table. Each expiry reads it again.
- Files outside the table's store (`add_files` can register them) are never listed or deleted. `objects_outside` counts
  them.
- Counted from when the snapshot was replaced, not from the file's age: a large old file that compaction replaced a
  second ago is what running queries read. Times are those of the writers' clocks, which must roughly agree.
- Considered: keeping the snapshots in the metadata until their files may go. At a commit a second that is 3,600
  snapshots in every `metadata.json`, which `max-snapshots` is there to prevent.
- A query longer than the setting, or one on an older snapshot chosen by hand, still has to be covered by raising it.

**What a run may delete** (built 2026-12-23, #256). A writer can hold a version whose successors expiry has deleted. The
version after it doesn't exist, so it takes its own for the newest. Commits no longer go on from such a version, and
maintenance on one whose metadata file is gone starts from the newest ([spec 2](0002-commits.md)). What was unused
when a run began can still be in use by the time it deletes, so expiry looks for itself:
- Right before a run deletes, it lists the metadata files. Everything a snapshot of the newest version uses stays: the current
  one, those of branches and tags, and older ones. That goes for the files of the snapshots it expired and for those on
  due lists, which another writer may have made. `objects_kept` counts them, and the list is deleted: when the table
  stops using those files, an expiry of its own finds them. If another writer has committed since this run did, what
  the run's own version uses stays too. The list then stays as well when a file on it is used by that version only,
  because nothing else may know the file any more.
- If the newest version isn't known, or a manifest it needs can't be read, nothing is deleted and the run fails. Its
  lists are there, so a later run checks the files again. Several manifests are read at a time, but all of them before
  the first delete.
- A manifest list or manifest is read once per run, however often it has to start over because others commit.
- Between the check and the delete no file comes back into use. A commit has files of the version it is built on and new
  ones. A rollback, a branch or a tag, also from another Iceberg engine, takes a snapshot the metadata has. An engine
  that adds files to the table by their path (Spark's `add_files`) can name one that is about to go; nothing prevents
  that.
- Of the metadata files, expiry deletes only those older than the metadata log of the version it committed
  (`Pruning`, for both writers), so the version before the newest always stays. Commits rely on both to tell
  that they landed where a version was deleted. One that can't be read doesn't end the run: it stays, with all above
  it up to the newest version. The ones below it go, since no other file depends on them.
- A Timelake up to 0.7.0 on the same table does none of the checks: its expiry can still delete files in use when its
  version is outdated, also those of a commit that first landed beside the table and is about to be repeated. It writes
  no lists. It prunes metadata files by the same rule, but whatever table they are of.

**Whose metadata files** (built 2026-12-23, #293; markers 2026-12-24). A metadata file is named by its version alone. The
numbers of a table created under the name of a dropped one go on above the marker that the drop left
([spec 3](0003-object-store-catalog.md)). Without a marker, as after a drop by Timelake 0.7.0, they start from 1 again.
An expiry that listed the files, or was about to, when another process did that deleted those of the new table, and with
0 to 20 commits all of them.
- **The newest marker stays,** since it says that the numbers up to its own are used up. The files below it belong to no
  table that is there, whoever wrote them, so they go without being read: what a drop that was cut short has left, what
  a writer of the dropped table put there since, and older markers.
- The listing has to show the table that the run committed to: its version is there with the `ETag` it was written with
  (the file is read if that says nothing), or a newer one of the same table. Otherwise nothing is deleted.
- That isn't enough. A writer of 0.7.0 can go on beside the new table with the versions of the dropped one, and a newer
  Timelake can go on from there, so files of both tables are listed, in any arrangement. So each file is read before it
  is deleted, and one with another `table-uuid` stays. The engine reads the first KiB, where most writers put it, and
  the whole file if it isn't there; the shared writer reads the whole file. The same rule keeps the new table's files
  where a process opens the dropped one and maintains it. Commits may count on it: a file that names another
  table stays for as long as expiry runs, whatever else it says, and the own ones on both sides of it go.
- **Many files of other tables** cost one expiry at most about 100 reads, and don't keep the table's own from being
  deleted. The files are read from the newest down, until 100 weren't the table's. Those that a run is the first to
  delete were in the table's metadata log until then, so they are its own, and are read first: the files don't pile up.
  Own files below that many others stay, and so do the others: nothing but orphan cleanup (#50) could delete them.
- The oldest are deleted first, so that the versions left still lead up to the newest. A process that sits on an old one
  goes from each to the next: it takes version N for the newest if N is there and N+1 isn't. So a file that can't be
  read or deleted keeps those above it, and the run deletes only the ones below. It reports the error when it has done
  everything else (#313). One case is left: S3 and Azure can delete some files of one request and not others, and then
  there is a gap until the next expiry.
- Right before each request to delete, with at most 250 files, a look (a HEAD) shows whether the version committed is
  still there. A drop deletes it too, before another table can take the names. Where each file takes a request of its own
  (GCS, local files), they go one after the other, with a look before each: side by side, one could fail and those above
  it go. An expiry with the default settings deletes about 20. A request is sent once: the client would repeat one after
  a timeout, and that could arrive after the drop.
- A drop and a create between the look and its DELETE can't harm the new table (#274): its numbers are above those on
  the way. Without a marker they can.
- Considered: reading only the lowest file of each run of consecutive versions, or its two ends, or searching it for the
  place where one table's files end. Files of another table can still lie between two of the own ones. And comparing the
  listed times of the files, which says nothing about a writer that goes on beside the new table.
- Maintenance deletes nothing else by a name that can come again: data files, manifests, manifest lists, indexes, and lists of
  expired files have a UUID in theirs.
- Cost: a GET for each metadata file deleted, so about one per commit, and a HEAD for each DELETE. An expiry already
  reads a manifest list for each snapshot that expires, unless this process wrote it.
- A list of expired files names its table, and a run leaves a list of another one, with its files: a writer of a dropped
  table can still write one, and this run can't tell what of it is in use.

- **Inline:** after an append, `auto-maintain` runs the tasks whose thresholds are met (`compact-min-files`,
  `compact-cold-after`, `rollup-refresh-interval`, …), so small deployments need nothing else.
- **One append does it for all** (unreleased, #443). Every process sees the same files, snapshots, and times. When each
  append did what it found due, eight writers merged the same files at the same time, and one of the merges could be
  committed: of 203 requests for an append, 167 went to maintenance, nearly all of them for merges that lost. Now one
  append does it. Which one follows from the table's metadata, so all writers agree without talking to each other
  (`timelake_format::maintain::Turns`):
  - One commit made it due: the append with the last file that a merge needs, or the first commit after a time had
    passed. That append does it. If that commit wasn't an append, or was one without maintenance, the next append does.
  - Another append takes over while it is still due, since the first one can fail or its process can end: the first one
    after 10 minutes, and the 17th and the 33rd. From the 49th on, each one does it, where it wrote and in cold
    partitions. So a table with one append an hour waits for one append, not for 16.
  - A partition is cold since the first commit with rows that are late enough. The snapshot of an append says how late
    its rows go (`timelake.newest-time`). The files don't: when a partition that others write to is merged, the merged
    file has the number of the newest commit in it, so counted from there, nobody ever takes over.
    - Appends of 0.7.0, of other programs, and those without maintenance don't say it. For them, the number of their file
      counts. Once that is merged, and no snapshot says when data moved on, the count is from the last file of the cold
      partition. That is earlier, so another append can take over sooner, and more than one can do it.
    - Data can have moved on with any commit after the one that added the partition's last file. As long as the table
      lists that one, it lists all later ones, too, and the first of them with later rows is the right one. With the
      defaults, it's never listed by then: a partition becomes cold an hour after its last rows, and a snapshot is kept
      for an hour. Then the first listed commit with later rows counts if 16 appends with earlier rows are listed before
      it. If it expires in turn, and another one becomes the first, 16 appends or more are between the two, and the one
      whose turn it was to take over was among them.
    - If there aren't 16, nobody can tell with which commit data moved on. The first listed one with later rows can be
      another one after each expiry: counted from there, no append takes over in a table that keeps few snapshots. So
      each append that finds the partition merges it, until one of the merges is committed. That costs the merges that
      lose, as before. It happens in a table with less than 16 appends in the time that snapshots are kept, or with
      `max-snapshots` below that, and once the first commit with later rows has expired and nobody has merged.
    - Late rows in a cold partition make it due again: the count is from their commit.
    - A row from the future counts as one of now (unreleased, #531): a partition is cold once the table has later rows
      and that time has come by the clock. Before, one row in 100 years made every partition cold for good, and each
      append rewrote the partition that it wrote to as a whole: in 100 appends of 200 rows, merges read 1,009,800 rows
      instead of 149,800. The count is from the first commit after that time, or from the one with the later rows if
      that came last. The first is known as long as a commit from before that time is listed. `timelake.newest-time`
      stays as it is in the rows: with the time of the commits, it tells when both had come.
    - A process with a clock that is behind finds a partition cold later, and leaves it to another one until then.
    - A table without a time column has no cold partitions, and its snapshots have no such time.
  - The 10 minutes are by the times of the commits. After a commit by a clock that is ahead, the next ones get the same
    time until the others have caught up. Until then, only the count of appends goes on.
  - Only appends that do maintenance count. Their snapshot says so (`timelake.maintains`): `all`, or `files` for the
    shared writer, which leaves rollups to the engine. Appends of 0.7.0 don't say it. They do all that is due, as before,
    and nobody waits for them.
  - The files of a partition are taken in parts, in commit order: each `compact-min-files` small ones are the turn of the
    append that added the last of them. So appends that merge at the same time take other files. Parts next to each other
    that are the turn of one append are merged as one.
  - A merge that stopped at its limit says so (`timelake.more-to-compact`), and the next append goes on.
  - If the commit that made it due isn't among the snapshots any more, each append does it.
  - A branch or a tag keeps its snapshot when all others from that time have expired. An older snapshot in the list then
    says nothing of the commits after it, and the first one after the gap is another one after each expiry: counted from
    there, no append might ever take over. So only the newest snapshot counts as listed here, and those before it whose
    sequence numbers follow each other without a gap. Whatever became due before that is done by each append. For the
    number of snapshots that makes an expiry due, all of them count, as they do for the expiry itself.
  - An append looks at the partitions that it wrote to, at cold ones, and at those that got files in the last 48 appends:
    the one whose turn it is can be one that wrote elsewhere.
  - With one writer nothing changes: the append that makes something due is the next one to look.
  - It goes for merges, cold partitions, retention, expiry, and rollups. `timelake maintain` does all that is due.
  - `auto-maintain-by = every-append` gives the behavior of before. That is of use if most writers end right after
    their appends.
  - `Table::maintain_after` runs the maintenance of appends made with `AppendOptions::maintain_later`, for a program that
    has something else to do between the two, such as an answer to a sender.
  - Considered: a lease, an object that the process that does the maintenance creates and removes. It would cost each
    append requests, and one that a dead process left has to run out.
  - Considered: the first append after a commit whose number is a multiple of 8. It needs nothing in the summaries, but
    then a table has 24 small files where one writer has 8, and a writer without maintenance takes a turn that nobody
    does.
- **How many small files there can be,** in a model of a table (`crates/timelake-format/tests/turns_model.rs`):
  random histories, the same in each run, of writers that append to one partition without a pause. An append takes one
  step, a merge two or four, and any of a merge's steps can fail or be the last of its process. The test fails if a table
  has more than the limit.

  | Writers | p50 | p95 | Most | Limit | Files read per append | Merges lost per append |
  |---|---|---|---|---|---|---|
  | 1 | 6 | 9 | 10 | 12 | 1.1 | 0 |
  | 2 | 9 | 15 | 18 | 24 | 1.2 | 0.01 |
  | 8 | 23 | 36 | 50 | 60 | 2.5 | 0.11 |
  | 8, with `every-append` | 8 | 13 | 16 | 24 | 7.4 | 0.64 |
  | 16 | 38 | 59 | 88 | 90 | 3.9 | 0.16 |
  | 8, half of them without maintenance | 29 | 49 | 63 | 80 | 2.0 | 0.06 |
  | 8, half of them with 0.7.0 | 12 | 20 | 26 | 40 | 5.2 | 0.36 |
  | 1, and 1 of 10 steps fails | 10 | 25 | 49 | 60 | 1.6 | 0 |
  | 8, and 1 of 10 steps fails | 28 | 48 | 65 | 90 | 3.1 | 0.07 |
  | 8 of all three kinds, and 1 of 10 steps fails | 22 | 44 | 65 | 90 | 4.9 | 0.10 |
  | 8, and 1 of 2 steps fails | 56 | 107 | 134 | 200 | 21.3 | 0.01 |

  The numbers are those with merges of four steps. If no append can finish a merge any more, there is no limit, as with
  one writer. One writer that goes on alone after the others merges what they left within its next 60 appends.
- **`timelake maintain`** (`Table.maintain()`) runs a full pass: every partition rewritten into one file, every rollup
  refreshed (`--no-rollups` to skip), retention, a last-value index if the table has none (`--no-index` to skip,
  [spec 6](0006-last-value-index.md)), and expiry. Stateless: a cron job, a Kubernetes CronJob, a Lambda, or
  triggered by commit events (catalog events, S3 notifications).
- **Concurrency:** safe through Iceberg optimistic commits and conflict-aware retries ([spec 2](0002-commits.md)).
  - A run begins with the newest version, whichever one its caller has (#337). Inline maintenance begins with the version
    that the append has just made.
  - If another process has removed files that retention or a compaction works on, the step is planned again on the newest
    version, and goes on with what is left. A compaction then has done its rewrite for nothing, so a run plans a step at
    most four times. After that it's a conflict, and the next run has fewer files to begin with.
  - What a lost plan read counts for the limit below, and in the report's `bytes_rewritten`. The next plan only merges
    what still fits, and if nothing does, the run ends without an error and says that there is more to do.
  - Whether files are missing decides that, not the kind of error: they can also be gone from the store while the step
    reads them. If all are still in the table, the error is another one and stays. If the list of the files is gone too,
    a newer version of the table decides it.
  - If the table was dropped meanwhile, the run ends with an error that says so. It never goes on in another table that has
    the name by then ([spec 3](0003-object-store-catalog.md)), and deletes nothing of it.
- **Rows of another time than their partition.** 0.7.0 chose a row's partition by the name of the time column. If another
  program had given that name to another column, such as the time of arrival, the partition says nothing about the time
  that the table goes by. So retention drops a file only if its partition is past it, and the upper bound of its time
  column too. The bounds are in the manifests. A file without bounds goes by its partition.
  - Other files of such a partition go. The partition counts as dropped only if none stays, but the time of what was
    dropped is recorded for rollups either way.
  - The last-value index keeps the series whose newest row is from after the oldest row of such a file, since the file can
    have older rows of them. So `latest` can show a row that was dropped, rather than miss a series that has rows.
- **Limits per run:** a setting caps the bytes one run rewrites (needed on Workers, where a request has at most 5
  minutes of CPU; useful anywhere inline maintenance shouldn't hold up appends). A run that stops at the cap commits
  what it rewrote; the next run continues. Built in the shared (WASM) maintenance ([spec 13](0013-wasm-writes.md)),
  and `MaintainOptions::max_bytes` in the engine (unreleased).
- **One plan for both writers:** which files compaction merges, which partitions retention drops, which snapshots
  expire and which metadata files go are decided by `timelake_format::maintain` for the engine and the WASM writer
  alike, and both report the same fields. Only the engine refreshes rollups.
- **What compaction plans guarantee,** checked on a model of a table (`crates/timelake-format/tests/compaction_model.rs`):
  500 random histories, the same in each run, of appends of 1 to 39 files, inline and full runs with and without a byte
  limit, and a second process that plans on an older version. In half of them, other engines write files of any size, some
  of them unsorted or with columns that don't match. The rows have no insertion time, so only the order of the files says
  which write is the last. After each step:
  - A read gets the last write of each key.
  - No two files with the same sequence number have a key in common: nothing would tell which is newer.
  - A plan that merges nothing doesn't say that there is more to merge.

  Then full runs alone come to an end. They leave no two small files next to each other, except where the later one is of a
  commit that has other files too and so can't be merged with older ones. The model plans as the writers do and does the
  merges itself. It doesn't cover the writers, their commits, more than one partition, or a key that one commit of another
  engine has twice, for which Iceberg defines no order.

## Open questions and issues

- [#18](https://github.com/polythings/timelake/issues/18) Maintenance: --shard i/n so concurrent runs don't repeat work
- [#50](https://github.com/polythings/timelake/issues/50) Maintenance: delete orphan files
- [#271](https://github.com/polythings/timelake/issues/271) Maintenance: expiry pages through all waiting lists of expired files
- [#563](https://github.com/polythings/timelake/issues/563) Commits: appends that wait in the queue could go into one commit

## History

- 2026-10-11: maintenance tasks (SPEC.md §12)
- 2026-10-12: inline maintenance, retention and expiry built in v0
- 2026-10-14: `keep-snapshots-until` for upgrades
- 2026-10-17: rollup refresh in maintenance; byte cap per run (WASM)
- 2026-10-19: moved from SPEC.md into spec 15, then into this spec when the specs were regrouped one per feature.
- 2026-10-20: expiry reads what the kept snapshots use in full before it changes anything (#46).
- 2026-10-20: expiry keeps snapshots a branch or tag points at.
- 2026-10-20: one plan and one report for both writers; the engine skips manifests an interrupted expiry deleted, as
  the WASM writer did, and lists only `metadata/v` to prune old metadata files. The WASM writer's expiry retries
  with backoff and a limit, as commits do.
- 2026-12-23: files of expired snapshots wait for `expired-file-retention` (#13). Deletion is checked against the
  newest version (#256). Old metadata files are deleted only while the table is there, and only its own (#293).
- 2026-12-24: a metadata file that can't be read or deleted keeps those above it (#313).
- 2026-12-24: the engine expires snapshots also when an earlier step fails (#295).
- 2026-12-24: expiry keeps the newest marker of a dropped table, and deletes all metadata files below it.
- 2026-12-24: a run begins with the newest version, and plans a step again whose files others replaced (#337).
- 2026-12-24: retention goes by the time bounds of the files as well as by their partitions (#347).
- 2026-12-24: files that wait don't slow down commits and loads on the local disk (#433).
- 2026-12-24: one append does the maintenance that several find due (#443).
- 2026-12-25: an append's snapshot says how late its rows go. A cold partition was not taken over while others appended to
  the newest one: the merges there hid since when it was cold (#443).
- 2026-12-25: a row from the future makes no partition cold before its time has come (#531).
- 2026-12-25: the report counts the rows that retention dropped, and a load says so (#477).
