---
number: 37
title: The version hint only goes up
status: accepted
decided: 2026-12-26
confidence: high
raw-data: all
specs: [2, 3]
issues: [588, 589]
---

# 37. The version hint only goes up

**Accepted** · decided 2026-12-26 · confidence: high · raw data: in the repository · specs: [2](../0002-commits.md), [3](../0003-object-store-catalog.md)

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

**Setup:** appends of 100 rows on S3 without a pause for 60 seconds, each writer a process of its own, with the engine before
([e02f981a](https://github.com/polythings/timelake/commit/e02f981a8)) and with the change, on 2026-12-26. The lowest and the highest run:

| Writers | | Before | With the change |
|---:|---|---:|---:|
| 1 (8 and 6 runs) | p50 | 73 to 82 ms | 75 to 79 ms |
| 1 | p95 | 219 to 268 ms | 217 to 260 ms |
| 4 (4 and 3 runs) | p50 | 79 to 83 ms | 78 to 84 ms |
| 4 | p95 | 3.0 to 3.1 s | 3.0 to 3.5 s |

These runs show no difference. What else was looked at:

- With the hint of a table set back by hand, DuckDB 2.0.1 counted 1 row of 2 without a warning, and failed once the old version's
  metadata file was gone.
- The count of requests in CI is the same as before for a single writer. After another process has written the hint, a commit needs one
  GET and one refused PUT more, in the background.
- The test `a_late_hint_leaves_a_newer_one` holds one process's write back until another has committed. It failed before the change.

**Raw results:** [`bench/results/experiments/2026-12-26/hint.md`](../../bench/results/experiments/2026-12-26/hint.md).

**To repeat it:** `cargo test -p timelake --lib hint`.

## Decision

The hint is replaced only if it is unchanged, and only by a later number ([#600](https://github.com/polythings/timelake/pull/600)). It
costs a single writer no requests, appends take as long as before, and no commit waits for it. Other engines can't be sent back to an
old version by a late request any more.

## How sure we are

High. The fault was reproduced in a test, and the new rule follows from what a conditional write guarantees.

## What the measurements can't show

- How often it happened on S3.
- A small difference with four writers: their p95 comes from lost races, and differs a lot from run to run.
- Stores without `ETag`s, and the local disk: there the hint is read and then written, so another process can still get in between.
- The writer for JavaScript, which doesn't have this yet ([#589](https://github.com/polythings/timelake/issues/589)).

## What would change our mind

- A store on which many processes keep each other from writing the hint. After five tries it is left as it is.
- Engines that stop going by the hint.
