---
number: 33
title: The version hint only goes up
status: accepted
decided: 2026-12-26
confidence: high
raw-data: none
specs: [2, 3]
issues: [588, 589]
---

# 33. The version hint only goes up

**Accepted** · decided 2026-12-26 · confidence: high · raw data: none · specs: [2](../0002-commits.md), [3](../0003-object-store-catalog.md)

## Question

A commit writes the number of its version to `version-hint.text` in the background. If that request is slow, and another process
commits in the meantime, the older number comes back, until the table's next commit
([#588](https://github.com/polythings/timelake/issues/588)). Timelake notices, but engines that go by the hint read an old version. How is
that prevented?

## Options

- **Read the hint, and replace it only if it is unchanged** (`If-Match`), and only by a later number. A writer remembers the `ETag` of the
  hint it wrote last, and tries with that first.
- **Write it without a condition,** as before.
- **Write it before the commit ends,** so that a commit waits for it. That makes each append longer, and a slow request can still
  be late. Not measured.

## Measurements

**Setup:** no times were measured. What was looked at, in December 2026:

- With the hint of a table set back by hand, DuckDB 2.0.1 counted 1 row of 2 without a warning, and failed once the old version's
  metadata file was gone.
- The count of requests in CI is the same as before for a single writer. After another process has written the hint, a commit needs one
  GET and one refused PUT more, in the background.
- The test `a_late_hint_leaves_a_newer_one` holds one process's write back until another has committed. It failed before the change.

**Raw results:** none in the repository.

**To repeat it:** `cargo test -p timelake --lib hint`.

## Decision

The hint is replaced only if it is unchanged, and only by a later number ([#600](https://github.com/polythings/timelake/pull/600)). It
costs a single writer nothing, and no commit waits for it. Other engines can't be sent back to an old version by a late request any more.

## How sure we are

High. The fault was reproduced in a test, and the new rule follows from what a conditional write guarantees.

## What the measurements can't show

- How often it happened on S3.
- Stores without `ETag`s, and the local disk: there the hint is read and then written, so another process can still get in between.
- The writer for JavaScript, which doesn't have this yet ([#589](https://github.com/polythings/timelake/issues/589)).

## What would change our mind

- A store on which many processes keep each other from writing the hint. After five tries it is left as it is.
- Engines that stop going by the hint.
