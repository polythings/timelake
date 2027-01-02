---
number: 61
title: The catalog doesn't announce commits
status: rejected
decided: 2026-12-26
confidence: high
raw-data: none
specs: [32]
issues: [129, 82]
---

# 61. The catalog doesn't announce commits

**Rejected** · decided 2026-12-26 · confidence: high · raw data: none · specs: [32](../0032-rest-catalog.md)

## Question

Should `timelake-catalog` tell other programs about each commit, so that compaction and rollup refreshes start when rows
arrive, and not by a schedule?

## Options

- **No:** maintenance runs after Timelake's own appends (`auto-maintain`), on a schedule (`timelake maintain`), or when
  the bucket says that there is a new `metadata/v<N>.metadata.json`.
- **The catalog calls an address or writes to a queue** after each commit that goes through it.
- **The catalog runs the maintenance itself** after commits. Measured for another question, in
  [decision 50](0050-a-writer-asks-a-catalog-to-wait.md): it doesn't help other writers, and one of its runs failed.
- **New versions, and rows, are pushed to readers** that subscribe. That is another question, and still open
  ([#82](https://github.com/polythings/timelake/issues/82)).

## Measurements

None. What each one can see decides it:

| | Commits through the catalog | Commits of Timelake writers, which go to the bucket |
|---|---|---|
| Events of the catalog | Yes, if the process doesn't stop between the commit and the event | No |
| Notifications of the bucket | Yes | Yes |
| A schedule | Yes, later | Yes, later |

Iceberg's REST API has no events for commits either, in its version of December 2026: clients would need code that is
only for Timelake.

**Raw results:** none, there was no measurement.

**To repeat it:** look for events in Iceberg's `rest-catalog-open-api.yaml`.

## Decision

The catalog doesn't announce commits. Timelake's writers commit to the bucket without it, so it doesn't know of their
commits, and whoever relied on its events would miss those. The bucket sees every one, and S3 can send a notification
for each new metadata file. The catalog would also have to keep events that it couldn't deliver, and it keeps no state.

## How sure we are

High. It follows from how tables are committed ([spec 2](../0002-commits.md)), not from a measurement.

## What the measurements can't show

- Notifications of other stores than S3. Not every S3-compatible store has them, and a local disk has none. A schedule
  works everywhere.
- How long S3's notifications take, and what they cost.

## What would change our mind

- Events for commits in Iceberg's REST API, with clients that use them.
- Warehouses in which every commit has to go through the catalog, for example for access rights.
- A result of #82 that needs the catalog to tell readers.
