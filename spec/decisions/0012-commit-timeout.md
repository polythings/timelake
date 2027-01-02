---
number: 12
title: A writer gives up after a time, not after a number of attempts
status: accepted
decided: 2026-12-25
confidence: medium
raw-data: none
specs: [2]
issues: [557]
---

# 12. A writer gives up after a time, not after a number of attempts

**Accepted** · decided 2026-12-25 · confidence: medium · raw data: none · specs: [2](../0002-commits.md)

## Question

A writer that loses the race for the next version tries again. When does it give up and tell its caller?

## Options

- **After a time,** a minute by default (`commit-timeout`).
- **After ten attempts,** as in 0.7.0.
- **After more attempts,** or with longer waits once several races are lost. Longer waits let others go first, and don't say when to give
  up.

## Measurements

**Setup:** December 2026, a simulation of 8 writers, each with an append a second after its last one, 30 ms for each request.

| | |
|---|---:|
| A writer gave up after ten attempts, which was after | 4 to 5.5 s |
| Appends that were fine took, with their maintenance, up to | 14 s |
| Attempts that a merge needed on average | 2 |

In the comparison on S3 with the writer for JavaScript, 0.7.0 gave up 13 times with 8 writers and 98 times with 16, and main never
([#592](https://github.com/polythings/timelake/issues/592)).

**Raw results:** none in the repository. The numbers are in [spec 2](../0002-commits.md) and #592.

**To repeat it:** `cargo test -p timelake --lib contention -- --ignored --nocapture` has the simulation, with today's rule.

## Decision

A commit goes on until `commit-timeout` has passed since it began. Ten lost races say little: the writer that gave up had only been
unlucky, and its caller had to send the rows again. A minute is enough for about a hundred attempts, and `0s` is there for callers that
would rather try again themselves.

## How sure we are

Medium. That ten attempts are too few was seen on S3. The minute is a round number, not a measured one.

## What the measurements can't show

- Which limit is best. No other times were compared.
- Processes that are stopped before the minute is over, such as serverless functions. They need a smaller value.

## What would change our mind

- Callers that would rather hear of a conflict early. Then the default is wrong, not the rule.
- Commits that no longer race, so that hardly any gets near the limit.
