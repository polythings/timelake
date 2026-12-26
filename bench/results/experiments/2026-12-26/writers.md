# Experiments of 2026-12-26: many Python and Rust writers on S3

Appends of 100 rows to one table with 1,000 data files, from a c8gd.2xlarge in the bucket's region that did nothing else,
2026-12-25 and 26. The versions or settings take turns, and each round begins with another one. Times in ms. Every table
was counted afterwards: "all" means that each row of each append that succeeded is there once. The writer of the
TypeScript client is in [README.md](README.md). The harnesses differ, so the two don't compare.

## The Python package: 0.7.0 against main

**Method:** `Table.append` of the package from PyPI and of main at
[3c81f17cb](https://github.com/polythings/timelake/commit/3c81f17cb). Each writer is a process of its own with a device of
its own and keeps its table open. They append for 60 s, right after the last append, or every 4 s. Medians of the rounds,
with the lowest and the highest in brackets. Runs: `runs/writers-py/`, one line per case and round.

**Without a pause:**

| Writers | Version | Rounds | Appends | Gave up | Rows in the table | p50 | p95 | p99 | Longest |
|--:|---|--:|--:|--:|---|--:|--:|--:|--:|
| 1 | 0.7.0 | 4 | 482 (469–490) | 0 | all | 58 (57–59) | 181 (175–210) | 1,164 (1,132–1,214) | 1,571 (1,481–1,607) |
| 1 | main | 4 | 505 (492–512) | 0 | all | 77 (76–78) | 235 (224–246) | 600 (569–630) | 1,081 (1,067–1,119) |
| 4 | main | 4 | 514 (502–518) | 0 | all | 79 (79–82) | 3,079 (2,881–3,193) | 7,216 (6,233–7,753) | 13,149 (10,409–20,349) |
| 8 | main | 4 | 508 (501–519) | 0 | all | 82 (82–85) | 6,108 (5,187–6,674) | 15,949 (13,627–17,362) | 25,637 (19,954–42,314) |
| 16 | main | 4 | 499 (494–514) | 0 | all | 94 (87–101) | 11,947 (10,594–14,047) | 23,611 (19,226–26,175) | 36,357 (29,670–54,904) |

**0.7.0 lost rows with several writers,** so it has no times here. One round of each:

| Writers | Appends reported as done | Of these in the table | Gave up |
|--:|--:|--:|--:|
| 4 | 1,043 | 674 | 8 |
| 8 | 1,850 | 648 | 344 |
| 16 | 2,345 | 673 | 551 |

**Every 4 s,** four rounds each. All rows are there with both versions, and nobody gave up:

| Writers | p50, 0.7.0 → main | p95 | p99 | Longest |
|--:|--:|--:|--:|--:|
| 1 | 59 → 80 | 162 → 196 | 162 → 196 | 162 → 196 |
| 4 | 305 → 399 | 472 → 530 | 491 → 568 | 491 → 568 |
| 8 | 290 → 404 | 515 → 565 | 2,127 → 2,017 | 2,329 → 2,586 |
| 16 | 463 → 569 | 1,981 → 3,306 | 2,418 → 4,764 | 3,213 → 7,580 |

- **A table takes 8 to 9 commits a second,** however many processes append to it. With more of them, the median stays, and
  the slowest appends take longer: they lose the race for the next version again and again.
- **An append takes about 20 ms longer than with 0.7.0** when nobody else writes. After each commit, main lists the
  table's versions to make sure that its own is the table's. Without that, 0.7.0 reported appends as done that aren't in
  the table.
- **p99 of one writer without a pause** went from 1.2 to 0.6 s.
- With 16 writers every 4 s, main's slowest appends are slower than those of 0.7.0 (p95 2.0 → 3.3 s).

What was tried against the long waits of several processes, in a simulation, and why none of it is built:
[#592](https://github.com/polythings/timelake/issues/592).

## Several writers in one process, with and without a shared commit (#563)

**Method:** the Python package from the branch of [#582](https://github.com/polythings/timelake/pull/582) at e472fb7c, with
each value of `timelake_commit_queue`. Threads append through one lake object. 960 appends for each number, in 2 rounds.
None failed, and all rows are there. Later commits of that branch change what happens when a commit stands still, and
weren't measured. Runs: `runs/shared-commits/j3*.jsonl.gz`.

`off` → `one-by-one` → `on`:

| Processes × threads | Appends | p50 | p95 | p99 | Longest | Appends a second | Requests per append |
|---|---|--:|--:|--:|--:|--:|--:|
| 1 × 8 | without a pause | 80 → 660 → 189 | 3,549 → 1,550 → 452 | 11,026 → 2,273 → 628 | 24,341 → 5,649 → 2,141 | 9.4 → 9.5 → 28.5 | 35 → 15 → 5 |
| 1 × 8 | one a second | 362 → 241 → 158 | 2,318 → 699 → 520 | 4,012 → 1,103 → 1,005 | 7,405 → 1,879 → 1,537 | 6.4 → 7.8 → 7.9 | 35 → 14 → 11 |
| 1 × 32 | without a pause | 102 → 2,635 → 321 | 14,221 → 5,490 → 390 | 29,395 → 6,076 → 488 | 45,790 → 8,508 → 613 | 9.2 → 9.7 → 90.5 | 95 → 15 → 2 |
| 1 × 32 | one a second | 912 → 2,647 → 163 | 10,849 → 5,560 → 338 | 20,006 → 7,649 → 404 | 32,270 → 8,539 → 436 | 8.0 → 9.4 → 30.9 | 115 → 15 → 3 |
| 2 × 4 | without a pause | 81 → 286 → 160 | 3,278 → 2,841 → 655 | 15,218 → 9,560 → 5,231 | 24,911 → 20,468 → 15,863 | 9.0 → 9.5 → 14.5 | 37 → 23 → 14 |

**One writer** pays 1.2 ± 0.3 ms for the queue, and nothing for the shared commit (0.0 ± 0.3 ms): 4,200 appends for each
setting, one in turn to each of six tables. The medians are 77.4, 78.1, and 77.9 ms. Runs:
`runs/shared-commits/one*.jsonl.gz`.

## Writes after the commit, and a process that is stopped

With `timelake_background_writes=on`, a commit returns before its version hint and head are written. With `off`, it waits
for them. One Python writer without a pause, runs in `runs/background-writes.jsonl.gz`:

| | p50 | p95 | Requests per append |
|---|--:|--:|--:|
| `on` | 80 | 508 | 13.4 |
| `off` | 150 | 636 | 13.4 |

**Stopped for 17 minutes right after an append,** which is longer than S3 accepts a request's signature, as a serverless
host may do. Six tables for each setting, SIGSTOP and SIGCONT, runs in `runs/stopped.jsonl`:

| | Hint behind while stopped | Hint behind afterwards, until the next commit | Rows |
|---|--:|--:|---|
| `on` | 6 of 6 | 2 of 6 | all |
| `off` | 0 | 0 | all |

With `on`, the requests of 4 of the 6 processes had failed. For 2 of these 4, another process had written the hint
meanwhile. No late write put an older version into the hint.
