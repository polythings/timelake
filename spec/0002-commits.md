---
number: 2
title: Commits
area: Tables and storage
status: done
updated: 2026-12-23
versions: [0.1.0, 0.2.0, unreleased]
related: [1, 3, 11]
issues: [26, 39, 47, 48, 51]
---

# 2. Commits

**Done** · updated 2026-12-23 · versions 0.1.0, 0.2.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Fast first queries on object storage](milestones/fast-first-queries.md), [Tuned on real data](milestones/real-data.md), [Technical preview](milestones/technical-preview.md)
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

**Uncertain outcomes.** A conditional write can land and still report a failure: the store client retries a request
whose response was lost and gets "already exists" for the file it just created, and a timeout says nothing. After a
failed or refused write the writer reads `vN+1.metadata.json` back. Its own bytes there are the commit; another
writer's mean it lost. When that can't be told (the file can't be read, or is missing after an error, so the write may
still land), the commit fails as "commit outcome unknown" and deletes nothing it wrote: orphans only take space, while
deleting files a committed version references breaks the table. Metadata the writer couldn't load itself is never
written.

**Confirmed after the write.** `vN+1.metadata.json` is also absent where it was deleted: expiry deletes the oldest
metadata files, and dropping a table deletes all of them. So a conditional write that succeeds is a commit only if
version N was still the table's newest. Every commit, in both writers, therefore lists the metadata files after the
write, and only then acknowledges it, updates the hint and the head, caches it, or deletes files. M is the newest
version listed:

| Version N | M | Outcome |
|---|---|---|
| there, unchanged | N+1 or N+2 | Committed: deleting N+1 takes an expiry at N+3 or later (below). |
| any | newer, same table | Version M tells. Its metadata log lists N+1, with our `last-updated-ms`, or it has our snapshot: committed. It lists another N+1, or has another snapshot with our sequence number: the writer lost the race, removes its metadata file and tries again on M. Neither: unknown. |
| another file | any | The newest version other than ours has another `table-uuid`: the table was dropped and created again. The writer removes its metadata file and fails with a conflict. A change is never rebased onto another table. |
| gone | N+1 | The table was dropped. The writer removes its metadata file and fails with "not found". |

- Why the metadata log proves it: expiry at version V, whose log has l entries, deletes only versions below V - (l+1).
  A log grows by at most one entry per version, so an entry in M's log that is older than V was in V's log too, and V
  didn't delete it. If M's log lists N+1, that name was never deleted, and the write that found it free is the commit.
  Even with an empty log, deleting N+1 takes a version of at least N+3, so up to M = N+2 nothing needs to be read. This
  holds for every Timelake version that expires the table, and for any metadata log setting, changed in between or not.
- The log alone doesn't show that a table was created again, so version N must also still be in the listing with the
  `ETag` the writer knows, or M must have the table's `table-uuid`.
- M can be deleted between the listing and reading it, if others commit that fast. The writer then lists again, three
  times in all, and after that the outcome is unknown.
- Version N is compared by `ETag`. A different or missing one leads to a read and a comparison of `table-uuid`; it is
  never by itself a reason to delete anything. Nor is a file missing from the listing.
- A metadata file is removed only after reading it back and finding the writer's own bytes.
- The attempt's other files: a commit keeps them all. A lost race deletes its manifests, manifest list and last-value
  index, and the next attempt uses the data files again. A dropped or replaced table: all of them are deleted, data
  files included; if the metadata file can't be removed, the outcome is unknown instead, since that version may be the
  newest under the table's name. Unknown: all of them stay.
- "Unknown" is a commit outcome unknown (above). It takes a writer that stopped between looking at version N and
  writing N+1 while others committed more versions than the metadata log lists, and either every snapshot of that time
  has expired since, or the change adds no snapshot (settings, expiry).
- While it uploads, the writer looks whether version N is still there (one HEAD). An idle writer thus goes on from the
  newest version without a write to take back. This look alone would not be enough: N can go right after it.
- There is no setting to turn the check off: without it, rows reported as written can be missing, and maintenance can
  delete files the table uses.
- Considered: a marker, "metadata deleted below version X", that expiry writes before it deletes. Writers would read it
  (a GET) instead of listing. It is unsound while an older Timelake maintains the table, so it needs a new table
  format version.

Cost per commit: one HEAD, one LIST, and one round trip.

**Idempotency.** Each batch carries an ID that is recorded in the snapshot summary, so a retried commit is a no-op and
an append of a batch already committed reports 0 rows.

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
  successor was expired, or its table was dropped, can't go on beside the table (#256).
