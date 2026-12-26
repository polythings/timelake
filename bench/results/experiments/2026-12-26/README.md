# Experiments of 2026-12-26: many TypeScript writers on S3, and requests that weren't counted (#585)

## Writers from TypeScript on one table

`TableWriter` of `@timelake/client`, 0.7.0 against main at [a467aa747](https://github.com/polythings/timelake/commit/a467aa747)
(#568). `timebench writers` ([`../../../README.md`](../../../README.md)) measures the Python package instead, so the two
don't compare. The Python package, several writers in one process, and a stopped process: [writers.md](writers.md).

**Method:** 1 to 16 writers, each a process of its own (Bun) with a device of its own, append 100 rows at a time to one
table on S3 for 60 s. They begin the next append right after the last one ("none"), or 2 to 6 s after its start ("4 s").
Each append opens the table anew, as a serverless function does. At the start, the table has 1,000 or 10,000 data files,
one for each of as many days. The two versions take turns, and each round begins with the other one: four rounds with
1,000 files, and two with 10,000. A c8gd.2xlarge in the bucket's region that did nothing else, 2026-12-25. The tables have
no deduplication, so a row that was written twice would show. Runs: `runs/writers-ts.jsonl`, one line per case and round,
with the milliseconds and the attempts of each append (no attempts: it gave up).

**The TypeScript client's writer, 0.7.0 → main.** The engine (Python, the command line, `timelake-ingest`) wasn't
measured. Times in ms, of the appends that didn't give up, over all rounds:

| Files | From start to start | Writers | Appends per second | p50 | p95 | p99 | Gave up | Requests per append | $ per 1,000 appends |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1,000 | none | 1 | 1.8 → 3.1 | 363 → 212 | 943 → 704 | 7,422 → 1,768 | 0 → 0 | 34 → 37 | 0.046 → 0.063 |
| 1,000 | none | 4 | 3.3 → 4.2 | 1,053 → 665 | 2,247 → 2,748 | 7,828 → 4,186 | 0 → 0 | 84 → 70 | 0.097 → 0.117 |
| 1,000 | none | 8 | 4.1 → 4.6 | 1,609 → 1,181 | 3,352 → 4,989 | 9,052 → 6,751 | 13 → 0 | 136 → 105 | 0.151 → 0.171 |
| 1,000 | none | 16 | 5.0 → 5.0 | 2,306 → 2,163 | 4,266 → 9,144 | 10,427 → 14,898 | 98 → 0 | 213 → 161 | 0.231 → 0.255 |
| 1,000 | 4 s | 1 | 0.3 → 0.3 | 376 → 216 | 1,012 → 689 | 1,079 → 703 | 0 → 0 | 25 → 21 | 0.045 → 0.054 |
| 1,000 | 4 s | 4 | 1.0 → 1.1 | 392 → 229 | 1,280 → 884 | 1,532 → 1,111 | 0 → 0 | 39 → 27 | 0.057 → 0.061 |
| 1,000 | 4 s | 8 | 2.0 → 2.0 | 563 → 279 | 1,708 → 1,077 | 2,677 → 1,943 | 0 → 0 | 64 → 37 | 0.080 → 0.071 |
| 1,000 | 4 s | 16 | 3.5 → 3.9 | 1,527 → 680 | 3,149 → 2,854 | 8,516 → 4,421 | 2 → 0 | 131 → 70 | 0.144 → 0.119 |
| 10,000 | none | 8 | 2.6 → 3.3 | 2,556 → 1,669 | 4,481 → 7,673 | 12,972 → 11,060 | 1 → 0 | 152 → 103 | 0.168 → 0.172 |
| 10,000 | 4 s | 8 | 2.0 → 1.9 | 1,703 → 388 | 3,395 → 1,815 | 8,872 → 2,726 | 0 → 0 | 91 → 39 | 0.105 → 0.074 |

- **Every row** of every append was there once at the end, with both versions.
- **Appends that gave up:** 114 with 0.7.0 (113 after the last attempt to commit, one because a connection was closed),
  and none with main.
- **Better with main:** the median everywhere, and with a pause of 4 s p95 and p99 as well.
- **Worse with main:** without a pause, p95 is higher with 4, 8, and 16 writers (2.2 → 2.7 s, 3.4 → 5.0, 4.3 → 9.1; with
  10,000 files 4.5 → 7.7), and p99 with 16 (10.4 → 14.9 s). The times of 0.7.0 don't have the appends that gave up in them.
  Issue: #592.
- **Requests:** main sends fewer per append in all cases but one (one writer without a pause). Their price is higher in
  seven of the ten cases, by up to 37% in that one, since more of them are writes and
  listings, which cost more than reads. That isn't intended: #591.

## Requests that weren't counted (#585)

A commit of Timelake returns before its version hint and head are written. After every tenth arrival, and at the end of a
stage, the harness stops counting to look at the table, and it missed the requests that were still to come then: PUTs of
hints and heads, and GETs of heads. HEAD, LIST, and POST were right.

**Method:** `iiot tiny` on RustFS in CI, every request logged, four runs of each version in turns.

| | Before #570 (9a3d9f74) | Main (edbf425f) |
|---|--:|--:|
| Ingest requests sent | 4,799 | 4,799 |
| Counted | 4,777 to 4,783 | 4,763 to 4,767 |
| Not counted | 16 to 22 | 32 to 36 |
| Uploaded, counted | 142.89 to 143.01 MB | 142.24 to 142.46 MB |

- With the fix: 4,799 requests and 143.63 MB (one run). So up to 0.75% of the requests and 1.0% of the bytes were
  missing here. Other workloads weren't measured, and whether other lakes send requests after a commit wasn't checked.
- #570 made the harness's look at the table longer, from about 1 to 2 ms, so more requests fell into it. It sends no
  fewer.
- Runs with Timelake 0.7.0 or older still miss them: those versions have no way to wait for them.

## Footers in turns, and a share of the cache for each scan (#671, #636)

An export of one customer from 365 files on S3. The setup and the conclusions are in
[record 47](../../../../spec/decisions/0047-footers-in-turns.md). "First byte" is the time until a request was answered, "segments sent again" and
"lost SYNs" are the machine's TCP counters, and lines with "start" are the times of a run that took longer than 1.4 s.

- [`limit.txt`](runs/footers/limit.txt): how many footers at once, 40 runs of each case. "main" has everything in the cache, "share" a share for the scan.
- [`limit-and-files.txt`](runs/footers/limit-and-files.txt): the same with more files at once than partitions, 30 runs. "as it is" has a share and no
  limit.
- [`distance.txt`](runs/footers/distance.txt): ranges up to 16 KiB, 64 KiB, 256 KiB, or 1 MiB apart in one request ("gap"), with 8, 32, and 64
  partitions, 7 runs, medians.
- [`partitions.txt`](runs/footers/partitions.txt): with 64 partitions instead of 32, 60 runs. This build didn't log requests, so its "errors 0"
  says nothing.
