---
number: 21
title: A rollup that another program rewrote is out of use until it is created again
status: accepted
decided: 2026-12-24
confidence: high
raw-data: none
specs: [27]
issues: [409]
---

# 21. A rollup that another program rewrote is out of use until it is created again

**Accepted** · decided 2026-12-24 · confidence: high · raw data: none · specs: [27](../0027-rollups.md)

## Question

Retention drops old partitions of the raw table, and rollups keep what they computed from them. If another program rewrites a rollup's files,
Timelake's record of what it reflects is gone. Can a refresh go on?

## Options

- **No refresh and no use of the rollup,** with an error that says why, unless its record can still be found for certain.
- **Compute what the raw table has, and leave the rest,** as in 0.7.0. Buckets with dropped rows lose their history without a word.
- **Tell from the raw table whether partitions are missing,** by the age of the files, or by the rollup's counts of rows.

## Measurements

**Setup:** December 2026, a model with random orders of commits by all kinds of programs, among them retention, late readings, and
compactions by others.

| Rule | Orders in which buckets were lost |
|---|---|
| By the age of the files | Some |
| By the rollup's counts | Some |
| The one that was chosen | None in 30,000, and none in 12,000 with rollbacks |

How many orders the first two rules failed in wasn't written down.

**Raw results:** none in the repository, and the model isn't there either. The numbers are from [spec 27](../0027-rollups.md).

**To repeat it:** the model would have to be written again. `uv run timebench compat --tables rewritten-history-week` has the case that
[#409](https://github.com/polythings/timelake/issues/409) is about.

## Decision

The rollup is out of use until it is created again, or rolled back to its version from before the other program. Files of late readings can
look like all others, and copies of a reading can make up for dropped ones in a count, so no look at the raw table is certain. An error is
better than a rollup that lost rows and doesn't say so.

## How sure we are

High that the two other rules lose rows, since one example is enough. High for the chosen one, within what the model has.

## What the measurements can't show

- Orders that the model doesn't have.
- How often users let other programs rewrite rollups. The error may be in the way of some.

## What would change our mind

- A record that other programs keep when they rewrite the files.
