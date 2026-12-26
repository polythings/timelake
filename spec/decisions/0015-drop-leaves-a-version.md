---
number: 15
title: A dropped table leaves a last version as its marker
status: accepted
decided: 2026-12-24
confidence: medium
raw-data: none
specs: [3]
issues: [51, 274, 277, 352]
---

# 15. A dropped table leaves a last version as its marker

**Accepted** · decided 2026-12-24 · confidence: medium · raw data: none · specs: [3](../0003-object-store-catalog.md)

## Question

When a table is dropped and another one is created under its name, a writer of the old one can still be at work. How do all of them learn
that the table is gone?

## Options

- **The marker is the table's next version:** a file with the next number that says that the table was dropped. The next table goes on from
  that number.
- **A marker file with a name of its own** beside the versions.
- **One marker for each name,** put only where nothing was.
- **Going by the times** that the store gives each file.
- **Refusing a drop that doesn't ask for its files to be deleted.** No engine asks for that by default, so an ordinary `DROP TABLE` would fail.

## Measurements

Nothing was measured: this is about which orders of events are safe.

- A marker with its own name takes one more request for each commit, create, and read of the hint, and a commit and a drop could still
  cross.
- With one marker for each name, a drop takes the marker of a table that is just being created for its own, and deletes its files.
- Times are in whole seconds on S3, and a table can be created in the second of the drop.

**Raw results:** none, there was no measurement.

**To repeat it:** `uv run timebench orders` tries orders of events around a commit.

## Decision

The marker is the next version. That is the file which every writer and reader looks for anyway, so nobody needs another request, and the
conditional write decides whether a commit or the drop came first.

## How sure we are

Medium. The cases that were found have tests. No proof covers all orders of events.

## What the measurements can't show

- Orders that nobody thought of.
- Programs of others that write to the same place without looking at the marker.

## What would change our mind

- An order of events in which a drop and a commit both succeed.
- A catalog service that all writers go through. It could decide this by itself.
