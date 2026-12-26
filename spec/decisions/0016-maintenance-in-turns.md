---
number: 16
title: One append does the maintenance that several writers find due
status: accepted
decided: 2026-12-24
confidence: medium
raw-data: none
specs: [20]
issues: [443]
---

# 16. One append does the maintenance that several writers find due

**Accepted** · decided 2026-12-24 · confidence: medium · raw data: none · specs: [20](../0020-maintenance.md)

## Question

Appends also maintain the table. With several writers, all of them see the same files and find the same work due, and all but one do it for
nothing. Who does it?

## Options

- **The append that made it due.** Snapshots say which commit that was, so nobody needs a request to find out. If it doesn't do it, others
  take over after 16 appends or 10 minutes.
- **Every append does what it finds,** as before. `auto-maintain-by = every-append` still does.
- **A lease:** an object that says who does the maintenance. It costs each append requests, and one that a dead process left has to run
  out. Not measured.
- **The first append after every eighth commit.** It needs nothing in the snapshots. But a table then has 24 small files where one writer
  has 8, and a writer that does no maintenance takes a turn that nobody uses.

## Measurements

**Setup:** December 2026, a model of a table with random histories, the same in each run. Writers append to one partition without a pause. An
append takes one step, a merge four, and in some cases steps fail.

| Writers | Small files: p50 | p95 | Most | Files read per append | Merges lost per append |
|---|---:|---:|---:|---:|---:|
| 1 | 6 | 9 | 10 | 1.1 | 0 |
| 8 | 23 | 36 | 50 | 2.5 | 0.11 |
| 8, every append does it | 8 | 13 | 16 | 7.4 | 0.64 |
| 16 | 38 | 59 | 88 | 3.9 | 0.16 |
| 8, and 1 of 10 steps fails | 28 | 48 | 65 | 3.1 | 0.07 |

Before, 167 of the 203 requests for an append were for maintenance, nearly all of them for merges that lost.

**Raw results:** none in the repository. [Spec 20](../0020-maintenance.md) has more rows of this table.

**To repeat it:** `cargo test -p timelake-format --test turns_model`.

## Decision

One append does it: the one that made it due. With 8 writers, that reads a third of the files and loses a sixth of the merges. The price is
more small files in between, 23 instead of 8 at the median.

## How sure we are

Medium. The model shows what each rule does to the number of files. What that means for the time of appends and queries was only simulated for
appends, together with another change ([spec 2](../0002-commits.md)).

## What the measurements can't show

- How much slower queries are with 23 small files than with 8.
- Writers that end right after an append. They may never take their turn.
- Real times, since each step of the model takes the same.

## What would change our mind

- Queries over the newest data that suffer from the small files.
- Maintenance in a process of its own as the usual way. Then no append needs turns.
