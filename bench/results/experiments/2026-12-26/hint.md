# Experiments of 2026-12-26: a version hint that only goes up (#588)

**The question:** since #600, a commit replaces the version hint only if it is unchanged, and only by a later number. That can
take one GET and one refused PUT more, in the background, after another process has committed. Do appends take longer?

**The answer:** no difference that these runs can show ([decision 37](../../../../spec/decisions/0037-hint-only-goes-up.md)).

**Method:** the engine through its Python package, release builds: main at e02f981a, which the change was merged onto, and
the change's branch at 09f876e1, which didn't have the last changes of main yet. The TypeScript client's writer wasn't
measured, since it doesn't have the change. Each writer is a process of its own and appends 100 rows at a time without a pause
for 60 s, to a table on S3 with 1,000 data files. An EC2 machine in the bucket's region that did nothing else. Three
rounds, in the order before, after, after, before, before, after. The lowest and the highest run:

| Writers | | Before | After |
|--:|---|--:|--:|
| 1 | runs | 8 | 6 |
| 1 | p50 | 73 to 82 ms | 75 to 79 ms |
| 1 | p95 | 219 to 268 ms | 217 to 260 ms |
| 1 | p99 | 554 to 676 ms | 582 to 623 ms |
| 4 | runs | 4 | 3 |
| 4 | p50 | 79 to 83 ms | 78 to 84 ms |
| 4 | p95 | 3.0 to 3.1 s | 3.0 to 3.5 s |
| 4 | p99 | 6.6 to 8.6 s | 6.7 to 10.8 s |

- Every row was there once at the end of all runs.
- **One more round of the version before,** without one of the other beside it, isn't in the table: 1 writer with p50 77 and
  84 ms, p95 246 and 336, p99 676 and 767; 4 writers with 81 ms, 2.9 s, and 7.0 s.
- With 4 writers, p95 and p99 come from appends that lose races to other processes (#592), and differ a lot from run to run.
- How often a commit needed the two requests more wasn't counted here.

**Runs:** `runs/hint/`, one line for each run, with the milliseconds and the attempts of each append. `eng.py.txt` is the program.
