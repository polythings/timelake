---
number: 57
title: Functions on incoming data read the table's commits
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [50]
issues: [642]
---

# 57. Functions on incoming data read the table's commits

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [50](../0050-functions-on-incoming-data.md)

## Question

Users want to run their own code on data as it arrives: metrics, detectors, and control loops. Where does that code run,
and what does it read?

## Options

- **After the commit:** `timelake-ingest` calls a function with the rows of each commit, which it still has in memory.
  The function has a position of its own in the table's history.
- **Before the commit,** as a step of the pipeline. A result is there up to one commit earlier. But rows are stored only
  once the function is done, so one that is slow or fails holds up storage, and it never sees rows of other writers. Not
  built.
- **A scheduled job** that queries the table every 10 or 60 s. It needs nothing new. It has to find out itself which
  rows are new, and it reads the rows before them again each time.

And for how Python is called:

- **A call for each series and arrival,** which is simple to write.
- **One call for all series,** with NumPy arrays. More work for whoever writes the function.

## Measurements

**Setup:** `functions_speed` at 31209e6da, a release build, on a machine with 8 cores (arm64, Amazon Linux 2023) that
did nothing else, 2026-12-26. Made-up values, one a second from each series, a commit every second, tables on a local
disk. One run of each case.

| From the arrival of a row to the commit of its result, p50 / p99 (s) | 1,000 series | 10,000 | 100,000 |
|---|---:|---:|---:|
| The rows themselves | 0.50 / 1.00 | 0.51 / 1.01 | 0.55 / 1.05 |
| A mean over 5 minutes for each reading, after the commit | 0.52 / 1.02 | 0.66 / 1.16 | falls behind |
| The same in SQL, a job every 10 s | 5.6 / 10.6 | 6.3 / 11.5 | 10.9 / 17.7 |
| Every 60 s | 27.9 / 59.4 | 28.6 / 60.2 | 31.5 / 56.0 |
| Processors for the function | 0.02 | 0.15 | 1.3 |
| For the job every 10 s | 0.05 | 0.44 | 3.3 |

A call of a function in Python takes 10 to 12 µs, so one process ends at 80,000 to 95,000 calls a second.

**Raw results:** [`runs/functions/`](../../bench/results/experiments/2026-12-26/runs/functions), described in
[functions.md](../../bench/results/experiments/2026-12-26/functions.md)

**To repeat it:** `cargo run --release -p timelake-ingest --example functions_speed -- mean --series 10000 --seconds 70`

## Decision

After the commit. The commit is most of the time from a reading to its result: with up to 10,000 rows/s, the function
adds 0.02 to 0.2 s. Running it before the commit would save that commit, at most `max_age`, and make storage depend on
users' code. A job takes ten times as long, and three times the processor time.

A function is called for each series and arrival, so that its results don't depend on how rows were cut into commits.
For more series than one process can call it for, a function can ask for all series at once.

## How sure we are

Medium. The difference to a job is large. Everything was measured once, on one machine, and with a local disk.

## What the measurements can't show

- An object store, where each step of a function writes one more file.
- Several functions on one table, and functions with many rows for each call.
- What it is worth to a control loop to have a result one commit earlier. `max_age` can be 250 ms, with which half of
  the results were there after 0.22 s.

## What would change our mind

- A use that needs results within some tens of milliseconds. Then a function needs the rows before they are stored, with
  the [log of an input](https://github.com/polythings/timelake/issues/643) as what makes them safe.
