---
number: 39
title: On R2 and Google Cloud Storage, a process overwrites the hint and the head at most once a second
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [2, 3]
issues: [469]
---

# 39. On R2 and Google Cloud Storage, a process overwrites the hint and the head at most once a second

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [2](../0002-commits.md), [3](../0003-object-store-catalog.md)

## Question

Every commit overwrites two objects of its table, the version hint and the head. Cloudflare R2 and Google Cloud Storage take about one
write a second to the same object, and answer more with 429. Such an answer lowered the request rate of the whole lake. How does a table
take several commits a second there?

## Options

- **At most one write a second to each of the two,** always for the newest commit (`timelake_overwrite_interval`, `1s` on these stores
  and `0s` elsewhere), and a 429 for them, or for a version's metadata file, doesn't lower the request rate.
- **Only the second half:** a 429 for these objects doesn't lower the rate, and each commit still writes both (`0s`).
- **As before:** every 429 lowers the rate.
- **No hint and no head on these stores.** Not measured: Timelake's readers would need more requests, and programs that go by the hint
  alone couldn't find the newest version.

## Measurements

**Setup:** RustFS behind a small server that takes one write a second to the same key and answers more with 429, 20 ms more for each
request. Main at 4518afad, and [#513](https://github.com/polythings/timelake/pull/513) at 2b2d2f47. Each writer is a lake object of its
own and appends one row at a time without a pause for 15 seconds. 3 runs for each number, 9 for `0s`: the lowest and the highest run.
2026-12-26, on a build machine that other jobs were using too.

| Writers | | As before | `0s` | `1s` |
|---:|---|---:|---:|---:|
| 1 | appends a second | 0.5 | 6.6 to 9.8 | 8.9 to 9.3 |
| 1 | p95 | 3.5 to 4.3 s | 0.17 to 0.40 s | 0.19 to 0.20 s |
| 1 | 429 answers in a run | 9 to 11 | 127 to 142 | 1 to 2 |
| 4 | appends a second | 0.4 | 5.6 to 8.7 | 7.6 to 8.5 |
| 4 | p95 | 16 to 20 s | 0.2 to 1.0 s | 0.2 to 0.3 s |
| 4 | 429 answers in a run | 42 to 43 | 215 to 261 | 111 to 125 |

All rows were there in all runs.

**Raw results:** [`bench/results/experiments/2026-12-26/overwrites.md`](../../bench/results/experiments/2026-12-26/overwrites.md), with the
server, the writers, and each run.

**To repeat it:** `runs/overwrites/run.sh.txt` there puts the parts together.

## Decision

Both. Leaving the rate alone lets one writer append more than ten times as often, and the interval saves the refused requests, about 130 in
15 seconds. The price is that the hint and the head can be a second old while commits go on. Timelake's readers find the newest version
anyway.

## How sure we are

Medium. The difference is large and the same in each run, but the limit is a simulated one.

## What the measurements can't show

- How R2 and Google Cloud Storage count: they may allow short bursts, or refuse later than after one write a second.
- Whether `1s` is faster than `0s`: the runs lie too close together, on a machine that did other things too.

## What would change our mind

- A measurement on R2 or Google Cloud Storage that shows another limit.
- Engines there that go by the hint alone, and can't take it a second old.
