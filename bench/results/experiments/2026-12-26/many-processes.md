# Experiments of 2026-12-26: a fair turn for many processes, simulated (#592)

**The question:** processes that append to one table race for its next version, and one that has just won tends to win
again. On S3, 8 Python processes without a pause made 8.5 appends a second. The median took 0.08 s, but the longest 25.6
s ([writers.md](writers.md)). Can the longest get below 10 s with no fewer appends in all?

**The decision: nothing is built** ([spec 2](../../../../spec/0002-commits.md)). No variant reaches the goal. The docs
advise few processes with several writers in each: their appends share a commit (#563).

**How sure:** this is a simulation, on a paused clock that jumps, so only the comparison between variants counts. Each
request takes 30 ms, and the store has no other limit. S3's times differ, and so may the winners. Nothing was measured
on S3. Each number is a median of 3 rounds of 60 s, and the longest append varies by several seconds between rounds.

**What would change it:** a way for a losing process to be next without a request more for the others, a store that
queues conditional writes, or users for whom fewer processes and larger appends aren't possible and
[#611](https://github.com/polythings/timelake/issues/611) (small batches land somewhere else first) isn't enough either.

**How to repeat it:** `runs/many-processes/waits.patch` applies to 54045b273 (#600, `refs/pull/600/head`), and
`offers.patch` to 6b80a3159 (#582, `refs/pull/582/head`). They are prototypes, without tests or cleanup. Then
`TL_SECONDS=60 cargo test --release -p timelake --lib commit::contention::measure -- --ignored --nocapture`, with the
variables that stand above each group of the raw results (`runs/many-processes/*.txt`).

## Other waits, a pause, and tickets

One writer in each process, without a pause between appends, inline maintenance on. Not all numbers are in the table;
the raw results have them.

| Variant | Writers | Appends | p50 | p95 | p99 | Longest |
|---|---|---|---|---|---|---|
| **As now:** wait 5–50 ms × attempt, at most ten times that | 4 | 368 | 107 ms | 3.9 s | 8.5 s | 13.0 s |
| | 8 | 399 | 110 | 7.1 | 12.7 | 20.2 |
| | 16 | 384 | 122 | 12.2 | 17.6 | 26.6 |
| **No wait** | 8 | 394 | 114 | 6.4 | 13.9 | 17.0 |
| | 16 | 400 | 120 | 11.5 | 15.9 | 22.9 |
| **A wait that shrinks with each attempt** | 8 | 395 | | 6.6 | 11.1 | 17.1 |
| | 16 | | | | | 20.6 |
| **A wait that grows, up to 1 s** | 8 | 393 | 109 | 7.4 | 14.0 | 25.3 |
| | 16 | | | | | 34.7 |
| **The winner pauses** for 150 ms | 8 | 290 | | | | 19.2 |
| for 300 ms | 8 | 256 | | | | 22.9 |
| for 600 ms | 8 | 243 | | | | 18.3 |
| **Tickets:** a writer that lost puts an object there, and the others let it go first | 8 | 241–265 | | | | 12.7–16 |

- **Other waits** move the longest append by a few seconds, in either direction, and none gets it below 10.
- **A pause of the winner** costs a quarter to two fifths of all appends, and the longest one takes as long as before.
- **Tickets** shorten the longest append the most, and cost a third of all appends.

## Taking in the finished appends of others

A writer that lost leaves an object beside the metadata that names its data files. Whoever commits next takes them into
its commit. The first line of each group is without it. "Waits": how often the writers that lost let the first of them
go ahead, and for how long. The engine is the one of #582, where the writers of a process share a commit.

| Processes × writers in each | Variant | Appends | p50 | p95 | p99 | Longest | Requests per append |
|---|---|---|---|---|---|---|---|
| 8 × 1 | without | 390 | 0.11 s | 7.2 s | 13.2 s | 18.3 s | 70 |
| | after 1 lost attempt, waits up to 10 × 60 ms | 523 | 0.55 | 4.2 | 9.9 | 17.4 | 57 |
| | after 1, up to 10 × 30 ms | 527 | 0.59 | 3.7 | 9.2 | 15.1 | 57 |
| | after 1, no waits | 559 | 0.60 | 3.8 | 9.9 | 20.1 | 56 |
| | after 2, up to 10 × 60 ms | 485 | 0.49 | 4.0 | 10.0 | 15.2 | 62 |
| 4 × 8 | without | 1,258 | 0.23 | 7.3 | 38.2 | 51.6 | 26 |
| | after 1, up to 10 × 60 ms | 1,332 | 0.24 | 7.0 | 32.2 | 55.6 | 24 |
| | after 1, up to 10 × 30 ms | 1,338 | 0.23 | 5.9 | 29.0 | 44.4 | 23 |
| | after 1, no waits | 1,328 | 0.24 | 5.9 | 31.3 | 59.7 | 23 |
| | after 2, up to 10 × 60 ms | 1,330 | 0.24 | 9.4 | 30.7 | 49.7 | 25 |

A single writer pays nothing for it (282 appends, the same percentiles).

- With 8 processes, there are a quarter to two fifths more appends, and p95 is about half. But the longest append still
  takes 15 s or more, and half of all appends take over 0.4 s instead of 0.1.
- Each committer would have to check the files of others as it checks its own: schema, partitions, batch ids and
  numbers, and whether the table is still the same.
- Somebody would have to remove the objects of processes that ended.
- If a process ends while its object lies there, its append can be committed later, though nobody asked again.
