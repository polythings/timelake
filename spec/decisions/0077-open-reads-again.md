---
number: 77
title: The limit of 64 open reads stays, though most of the 5 s it saved came after the answer
status: accepted
decided: 2026-12-30
confidence: high
raw-data: all
specs: [22]
issues: [671, 708, 713]
---

# 77. The limit of 64 open reads stays, though most of the 5 s it saved came after the answer

**Accepted** · decided 2026-12-30 · confidence: high · raw data: in the repository · specs: [22](../0022-block-cache.md)

## Question

[Record 47](0047-open-reads.md) says that a sum over six large files took 0.81 s instead of 5.24 with at most 64 open reads, and the slowest export
0.66 instead of 5.21. Its clock ran until the process of the command line had ended. When only the answer was timed, the same sum took about 1.1 s
without a limit. How much faster is the answer, and what were the other 4 s?

## Options

- **Keep the limit of 64,** and correct what is said about it.
- **Take it out,** if only the end of the process gains from it.
- **Let the process end without waiting for look-ups** ([#708](https://github.com/polythings/timelake/issues/708)): not measured. It doesn't replace
  the limit, since the answers gain from that too.

## Measurements

**Setup:** the commit before the limit (`7c469cb2a`) and the one that brought it (`8244e6571`), release builds of the command line, each with a target
folder of its own; their sha256 are in the raw results. S3 directly from a c8gd.2xlarge in the same region that did nothing else. Tables of the shape in
record 47, made anew. 20 runs of each case in turns, each a new process, 30 December 2026. "Answer" is the time from the start of the process to the last
byte that it printed. Median (least to most), in seconds.

| | | Answer | From the answer to the end of the process | Whole process |
|---|---|---:|---:|---:|
| Sum of 3 columns, 6 files of 189 MB | no limit | 1.09 (0.96 to 1.27) | 4.17 (4.00 to 4.33) | 5.25 (5.16 to 5.34) |
| | **64 open reads** | 0.77 (0.71 to 1.31) | 0.03 (0.03 to 0.04) | 0.81 (0.75 to 1.34) |
| Export of one customer, 365 files of 1.1 MB | no limit | 0.81 (0.75 to 0.94) | 0.04 (0.03 to 4.39) | 0.84 (0.79 to 5.23) |
| | **64 open reads** | 0.58 (0.53 to 0.91) | 0.03 (0.03 to 0.04) | 0.61 (0.56 to 0.94) |

Without a limit, all 20 sums and 2 of the 20 exports waited for 4 s or more after the answer. With it, none did.

**What the process waits for,** looked at with a debugger a second after the answer: 33 threads were in `getaddrinfo`, waiting for the DNS server. The main
thread had finished, and waited for those threads, as tokio does when its runtime ends. With `RES_OPTIONS=timeout:1`, which makes the
system ask again after 1 s instead of 5, the process ended 1.2 to 1.3 s after its start instead of 5.2 to 5.3, in 5 runs of each.

**Raw results:** [`runs/process-end`](../../bench/results/experiments/2026-12-30/runs/process-end), described in
[the README of the day](../../bench/results/experiments/2026-12-30/README.md).

**To repeat it:** `ends.py.txt` there, with the two builds. `tables.py.txt` makes the tables.

## Decision

**The limit of 64 open reads stays.** The answers come about 30% sooner: the sum in 0.77 s instead of 1.09, the export in 0.58 instead of 0.81. The 5 s in
record 47 were real, but they were the time until the command had ended, not until the answer. The process waited for name look-ups that got lost, for
connections that nobody needed any more. Whoever runs the command line for each query, as a script does, saves that time too.

What else record 47 measured, such as other limits, larger requests, and a share of the cache, also includes the end of the process. Where a time there
is about 5.2 s, most of it can be this wait. Its other times are hardly affected, since the end takes 0.03 to 0.04 s without it.

## How sure we are

High that most of the 5 s came after the answer: 20 runs of each, the stacks of the process, and the change of the resolver's time agree. High that the
answers are faster, too: the medians differ by far more than the runs of one case usually do.

## What the measurements can't show

- How often an answer itself waits for a lost look-up. In 33 sums without a limit on this day, none did, but it is possible.
- A program that goes on running, such as a service. By the cause, it has nothing to wait for after an answer. That wasn't measured.
- Where the look-ups of the two slow exports got lost. The counter `linklocal_allowance_exceeded`, which explains the slow sums, stayed at 0 in them,
  although more questions were sent than usual.

## What would change our mind

- What record 47 names: a client that keeps the store's addresses for some seconds, a DNS cache on the machine, or a faster network.
