# Experiments of 2026-12-26: stores that take one write a second to an object (#469)

**The question:** every commit overwrites the version hint and the table's head. Cloudflare R2 and Google Cloud Storage
take about one write a second to the same object, and answer more with 429. What does that cost, and what helps?

**The decision** ([spec 3](../../../../spec/0003-object-store-catalog.md)): on these two, a process writes each of the two objects
at most once a second (`timelake_overwrite_interval`), always for its newest commit. On every store, a 429 for one of
them, or for a version's metadata file, doesn't lower the request rate.

**Method:** RustFS behind a small server that takes one write a second to the same key, as R2 documents it, and answers
more with 429. It adds 20 ms to each request. Main at 4518afad, and the branch of #513 at 2b2d2f47. Each writer is a
lake object of its own, like a process, and appends one row at a time without a pause for 15 seconds, in turns, on a
build machine (32 cores) that other jobs were using too. 3 runs each, and 9 with interval `0s`: with the option set,
and with the default for a store that isn't known. All rows are there in all runs, and nobody gave up. The version hint
named the newest version at the end in all but one, where it was one behind.

| | writers | appends a second | p50 | p95 | longest | 429 per run |
|---|---|---|---|---|---|---|
| main | 1 | 0.5 | 2.1 to 2.7 s | 3.5 to 4.3 s | 3.5 to 4.3 s | 9 to 11 |
| interval `0s` (only the rate is left alone) | 1 | 6.6 to 9.8 | 79 to 132 ms | 167 to 396 ms | 0.6 to 0.9 s | 127 to 142 |
| interval `1s` (the default there) | 1 | 8.9 to 9.3 | 81 to 90 ms | 187 to 204 ms | 0.8 s | 1 to 2 |
| main | 4 | 0.4 | 9.2 to 10.0 s | 16 to 20 s | 16 to 20 s | 42 to 43 |
| interval `0s` | 4 | 5.6 to 8.7 | 83 to 101 ms | 0.2 to 1.0 s | 13 to 19 s | 215 to 261 |
| interval `1s` | 4 | 7.6 to 8.5 | 84 to 96 ms | 0.2 to 0.3 s | 15 to 16 s | 111 to 125 |

- Leaving the rate alone is what makes the difference in speed. The interval saves refused requests, about 130 per run
  with one writer.
- **With 4 writers, one append takes as long as the run,** with and without the interval. It lost the race for the next
  version 23 to 30 times. That is what many processes do to each other on any store (#592), and not a question of these
  two objects.
- Without the exception for new versions, an earlier run with 4 writers made 5 to 6 appends a second, and one of them
  waited more than 20 seconds: each lost race lowered its own rate.

**How sure:** the effect is large and the same in every run. The numbers are those of a simulated limit: nothing was
measured on R2 or Google Cloud Storage, whose limit may allow short bursts, or count in another way.

**What would change it:** a measurement on R2 or Google Cloud Storage that shows another limit, or readers there that
go by the version hint alone and can't take it a second old.

**How to repeat it:** `runs/overwrites/` has the server (`server.go.txt`), the writers (`r2_sim.rs.txt`, a test of the
engine crate), and the script (`run.sh.txt`), with the results of each run.
