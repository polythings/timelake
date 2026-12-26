---
number: 10
title: Processes that write to one table don't take turns, and don't commit each other's appends
status: rejected
decided: 2026-12-26
confidence: medium
raw-data: some
specs: [2]
issues: [557, 563, 592, 611]
---

# 10. Processes that write to one table don't take turns, and don't commit each other's appends

**Rejected** · decided 2026-12-26 · confidence: medium · raw data: partly · specs: [2](../0002-commits.md)

## Question

When several processes append to one table without a pause, a writer that has just won tends to win again. Others then
waited up to 31 s on S3, measured with the TypeScript client's writer ([#592](https://github.com/polythings/timelake/issues/592)). Can the longest one get below 10 s, with no fewer
appends in total, and no more requests for a single writer?

## Options

- **As now:** a writer that lost waits 5 to 50 ms, times the number of its attempts, up to ten times that.
- **Another wait:** none, one that shrinks with each attempt, or one that grows up to 1 s.
- **The winner pauses** before its next append.
- **Tickets:** a writer that lost puts an object beside the table, and the others let it go first.
- **Taking in others' appends:** a writer that lost leaves a note about its finished files, and whoever commits next commits them,
  too.

## Measurements

**Setup:** 2026-12-26, a simulation of the engine's writer on a paused clock. Each request takes 30 ms, one process for each writer, 60
seconds, maintenance in the appends, no pause between them. Medians of 3 runs. These numbers compare the options with each other. Times on
S3 are different.

Waits, pauses, and tickets, with 8 writers:

| | Appends | p50 | p95 | p99 | Longest |
|---|---:|---:|---:|---:|---:|
| As now | 399 | 110 ms | 7.1 s | 12.7 s | 20.2 s |
| No wait | 394 | 114 ms | 6.4 s | 13.9 s | 17.0 s |
| A wait that shrinks | 395 | | 6.6 s | 11.1 s | 17.1 s |
| A wait that grows, up to 1 s | 393 | 109 ms | 7.4 s | 14.0 s | 25.3 s |
| The winner pauses for 150 ms | 290 | | | | 19.2 s |
| for 300 ms | 256 | | | | 22.9 s |
| for 600 ms | 243 | | | | 18.3 s |
| Tickets | 241 to 265 | | | | 12.7 to 16 s |

Taking in others' appends, 8 processes with a writer each. "Waits" is how often the writers that lost let the first of them go ahead, and
for how long:

| | Appends | p50 | p95 | p99 | Longest | Requests per append |
|---|---:|---:|---:|---:|---:|---:|
| Without | 390 | 0.11 s | 7.2 s | 13.2 s | 18.3 s | 70 |
| After 1 lost attempt, up to 10 waits of 60 ms | 523 | 0.55 s | 4.2 s | 9.9 s | 17.4 s | 57 |
| After 1, up to 10 waits of 30 ms | 527 | 0.59 s | 3.7 s | 9.2 s | 15.1 s | 57 |
| After 1, no waits | 559 | 0.60 s | 3.8 s | 9.9 s | 20.1 s | 56 |
| After 2, up to 10 waits of 60 ms | 485 | 0.49 s | 4.0 s | 10.0 s | 15.2 s | 62 |

On S3, other waits were also measured with the TypeScript client's writer: no shape was better than today's by more than two rounds of
the same shape differ ([#557](https://github.com/polythings/timelake/issues/557)).

What several writers in one process bring instead, on S3 with 100 rows for each append: 8 processes with a writer each made 8.5 appends
a second (p95 6.1 s, longest 25.6 s), and one process with 8 writers 28.5 (0.45 s, 2.1 s). The second number is from the branch of #563,
which isn't in `main`.

**Raw results:** [#661](https://github.com/polythings/timelake/pull/661) adds the output of the simulations to
`bench/results/experiments/2026-12-26/`, with 4 processes of 8 writers and with 16 writers as well. The numbers above are also in the
comments on [#592](https://github.com/polythings/timelake/issues/592). None for #557.

**To repeat it:** `cargo test -p timelake --lib contention -- --ignored --nocapture` has today's wait. The other options are patches in
#661, prototypes without tests, with the commits that they apply to.

## Decision

None of these is built, since none gets the longest append below 10 s. A pause and tickets cost a quarter to two fifths of all appends.
Taking in others' appends is the best of them: a quarter to two fifths more appends, and about half the p95. But the longest still
takes 15 s or more, and the median rises from 0.1 to over 0.4 s. It would also have to check the files of others, clean up after processes
that ended, and could commit an append that nobody waits for any more. What helps instead is few processes with several writers in
each ([decision 9](0009-commit-queue.md)), and larger, fewer appends.

## How sure we are

Medium. The simulation showed the same order of things as S3 for the queue, but its times aren't those of S3. That pauses and
tickets cost appends is certain enough. How much taking in others' appends would bring on S3 isn't known.

## What the measurements can't show

- S3's varying times for a request, and what it does with many requests to one key.
- Appends with pauses between them, for which 0.7.0 and main were compared, but not these options.
- A mix, such as tickets only after many lost attempts.

## What would change our mind

- A user who needs many processes on one table, and whose appends can't be larger.
- A goal for p95 or the total instead of the longest append: taking in others' appends reaches that.
- A place where small batches land first ([#611](https://github.com/polythings/timelake/issues/611)). Then the question is another one.
