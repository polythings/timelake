---
number: 50
title: Functions on incoming data
area: Services
status: in-progress
updated: 2026-12-26
versions: [unreleased]
related: [14, 36, 37, 39]
issues: [642, 638, 639, 487, 577]
---

# 50. Functions on incoming data

**In progress** · updated 2026-12-26 · versions unreleased · milestone: [Seconds-fresh data and ingestion](milestones/fresh-data.md)
· related: [spec 14](0014-hot-tier.md), [spec 36](0036-ingest-and-rules.md), [spec 37](0037-data-to-events.md), [spec 39](0039-computed-metrics.md)
· decision records: [Functions on incoming data read the table's commits](decisions/0057-functions-read-commits.md)

## Summary

Users' own code on data as it arrives: a metric, a detector, or a control loop. A program in Python defines functions.
Timelake decides when each runs and with which rows, keeps what it remembers, and stores what it returns. The same
function over the table's history comes to the same results, so it can be tried on last year's data before it is
switched on.

## Design

The built-in rules ([spec 36](0036-ingest-and-rules.md)) cover conditions that a line of SQL can say. This is for the rest.

```python
import timelake_functions as tl

@tl.function(per=["room"], reads=["value"], state={"level": float}, recent="5m")
def too_warm(rows, state, out):
    for value in rows["value"].tolist():
        state.level = value if state.level is None else 0.9 * state.level + 0.1 * value
    out.incident(state.level > 30, value=state.level)
```

```yaml
functions:
  - {name: too_warm, program: rooms.py}
```

A complete example with a metric, a detector, and a control loop with a set point is in
[`examples/functions/rooms.py`](../crates/timelake-ingest/examples/functions/rooms.py).

### Where it belongs
- **A part of `timelake-ingest`, beside the pipeline.** The engine doesn't know about it.
- **A function is a reader of the table's commits, with a position of its own**, and not a step of the pipeline (D73).
  So storing never waits for a function, one that is slow or fails holds up nothing but itself, and how far it is behind
  is a number of commits. It sees rows of other writers, too.
- **The rows come from memory** if this process has committed them just now, up to 128 MiB of them, and otherwise from
  the files of the commit. Those of a commit that several appends share are always read from its files, since nobody
  has all of them in memory. The position is the last snapshot and the time at which its newest row arrived. If the
  table's history doesn't go back to the snapshot any more, the function goes on with the rows that arrived after that
  time, and a warning says so.
- **Carrying out an action stays with the application.** A function only asks for one.

### Two kinds
| | `@tl.function` | `@tl.metric` |
|---|---|---|
| Remembers | what it declares, for each group | nothing |
| Sees | each row once, in the order in which rows arrived | the rows of `lookback` before each result, by time |
| A late or corrected row | comes after those before it, or not at all if it is older than `max_age` (10 minutes by default) when it arrives | computes the results again that it changes |
| For | detectors, control loops, counters | rolling means, rates, efficiencies |

- **`per`** names columns of the series key: the function has a state for each of their values, and its calls for one
  group are in order.
- **A call is about the rows of one group that arrived together** (D74). A flush can have rows of several arrivals, and
  a function that is behind gets many flushes at once: it is called for each arrival by itself all the same. So what it
  sees never depends on how rows were cut into commits, and a replay cuts them in the same way.
- **The clock is an input:** `out.now` is when the rows arrived, or the time that the function asked for. One that reads
  the machine's clock, or a service, has other results in a replay.
- **`recent`** gives a function the rows of the last minutes in the order of their times, with those that are new.
- **`out.wake(at)`** asks for a call without rows at a time, one for each group: "nothing for 30 seconds" is a wake that
  each row moves. It comes before rows that arrived later, and after those that arrived until then: a function is called
  for a time only once everything that this pipeline had accepted by then is committed, and `settle` (1 s) later, for
  rows of other processes. With a stream as input, that also holds for all that the stream had by then, so a call
  doesn't come too early while the pipeline catches up. Schedules, windows, and missing data for a whole table are kinds
  of rules ([#577](https://github.com/polythings/timelake/pull/577)), whose events a function can read as rows.

### Results
- **Rows** go to a table of the function's own (`<output>_<function>` by default) with the columns of `per`, the time,
  and what it declares. `dedup` is on: a result that is computed again takes the place of the one before.
- **`out.incident(is_open, …)`** stores an event when the answer changes: `raised`, and later `cleared`.
  **`out.event(…)`** is one without an end. Both go to the events table of the rules ([spec 37](0037-data-to-events.md))
  with the function's name as `rule`, so sinks deliver them in the same way.
- **`out.request(target, valid_for=…, **params)`** asks for an action. It is an event `fired` with `target`, `params`,
  and the time until which it is valid (in `params` until the events table has a column for it, see below). Its `id` is
  made from what it is about, so it is the same if it is found again. It is stored before it is delivered, and delivered
  at least once: the application leaves out ids that it has seen, and requests that are too old.
- **Without a sink nothing is sent.** So a function on trial is one whose events no sink takes
  ([D46](0037-data-to-events.md)).

### Stored together
- **One file has how far the function is, what it remembers, and the results that aren't in their tables yet** (D75):
  `<table>/ingest/<pipeline>/functions/<table id>/<function>/v<n>.parquet`. It is created only if it isn't there, like a
  table's version. Then the rows and the events are appended under an id from the file, and only then can the next file
  be written. A process that starts writes the results of the last file first; the tables know the id if they have
  them. So nothing is repeated or left out after a crash, and rows and events of one call are stored both or not at all.
- **A function begins with the rows that are committed after a pipeline was first opened with it.** A small file beside
  the others, `v0.json`, says so before the pipeline takes anything in. So nothing is left out if the program takes
  long to start, or if the process ends before that. A replay has the rows before.
- **Two processes with one pipeline's name:** of two that write the same number, one is refused. It stands by, and takes
  over when the other hasn't written for 30 s.
- **The process that reads the pipeline's streams runs its functions, too.** The others wait: they can't know what is
  still in the stream.
- **What a function remembers has declared columns** (D76), so it can be read with any Parquet reader, and never runs
  code when it is loaded, as pickled objects would. If a function's columns change, its state is refused: another name
  begins anew.
- The whole state is written each time: 1.2 MB for 100,000 groups with 6 columns. Writing only what changed is open.

### The program's process
- **Each function runs in a Python process of its own** (D77), which `timelake-ingest` starts with the interpreter from
  the configuration. It needs `pyarrow` and `numpy`. If it hangs (`timeout`, 30 s), ends, or raises an error, it is
  ended, started again, and gets the same rows again with growing waits. The reason is in the log and in the function's
  status.
- **One call of the process has rows of many groups** (up to `max_rows`, 50,000), as Arrow IPC streams over its standard
  input and output. What the program prints is in the log.
- **One group that fails stops its function** for now. Better is to leave out that group, and to let it catch up from
  the table: [#642](https://github.com/polythings/timelake/issues/642).

### Replay
- `timelake-ingest functions replay` and `Replay` in the library call a function with the rows that the table has, from
  the first one on, with nothing remembered, and stores the results in tables that it is given, or returns them. It uses
  the same code as the live function. The live function and its state aren't touched, and nothing is sent: these tables
  have no sinks.
- **Two orders, by name** (D78). `arrival`: what the function would have done then. `event_time`: what it would have
  done had every row come in time; its clock is the time of the rows.
- **What a replay by arrival can't know:** the table has only the last copy of a row that was sent twice, with the
  arrival of that copy; and rows of several writers are ordered by their clocks, not by their commits. An exact order
  needs a record of changes that survives compaction ([#638](https://github.com/polythings/timelake/issues/638)), or the
  messages as they came ([#643](https://github.com/polythings/timelake/issues/643)). This won't get a second one.

### What it costs
From the arrival of a row to the commit of its result, with one row a second from each series and a commit every second
(8 cores, arm64, one run of each case, 2026-12-26;
[method and raw results](../bench/results/experiments/2026-12-26/functions.md)):

| | 1,000 series, p50 / p99 | 10,000 | 100,000 | Processors at 10,000 rows/s |
|---|---:|---:|---:|---:|
| The rows themselves | 0.50 / 1.00 s | 0.51 / 1.01 s | 0.55 / 1.05 s | 0.02 |
| Smoothing with a state, a row for each reading | 0.53 / 1.03 s | 0.69 / 1.19 s | falls behind | + 0.21 |
| A mean over the last 5 minutes for each reading | 0.52 / 1.02 s | 0.66 / 1.16 s | falls behind | + 0.15 |
| The same mean with SQL over the table every 10 s | 5.6 / 10.6 s | 6.3 / 11.5 s | 10.9 / 17.7 s | + 0.44 |
| Every 60 s | 27.9 / 59.4 s | 28.6 / 60.2 s | 31.5 / 56.0 s | + 0.10 |

**The loop over the series in Python is the limit:** 80,000 to 95,000 calls a second for one function. The rest takes a
fifth of that. A function that gets all series at once as columns doesn't have this loop, see below.

**The parts.** Handing the rows to another process costs little beside the loop in Python. One process, an Apple
M-series laptop, Python 3.14, NumPy 2.5.5, pyarrow 26.0.1, best of several runs, 2026-12-26:

| | 1,000 series, 1 row each | 10,000 | 100,000 | 100,000, 10 rows each |
|---|---:|---:|---:|---:|
| Encode and decode the rows as Arrow IPC | – | – | 0.2 ms | 2.9 ms |
| A call for each series that smooths with a state, on views of the columns | 0.5 ms | 4.7 ms | 82 ms | 122 ms |
| The same calls that do nothing | – | – | 20 ms | 47 ms |
| Arrow slices for each series instead of views | – | – | 62 ms | 86 ms |
| All series in one step of NumPy | – | – | 1.4 ms | 29 ms |

What is remembered of 100,000 groups in 6 columns, as a file:

| | Size | Write |
|---|---:|---:|
| Parquet, zstd (chosen) | 1.22 MB | 10.7 ms |
| Parquet, LZ4 | 2.05 MB | 8.3 ms |
| Arrow, zstd | 2.03 MB | 3.9 ms |
| Arrow, uncompressed | 4.93 MB | 0.4 ms |
| JSON lines | 12.8 MB | 260 ms |

### Not built yet
- Functions that get the rows of all groups that arrived together as columns, for tens of thousands of series.
- Functions in Rust and SQL. A function gets a batch of groups and returns three batches, so another kind has only to
  implement that.
- Before the commit: faster by the time of the commit, but the results are about rows that may never be stored. It has
  to be a setting that says so.
- Rows of other tables, results of other functions, and settings for each group as of the time of the data. Until then,
  a set point is a row of the table.
- Results of a metric for late rows of any age without keeping them in memory: with the record of changes of
  [#638](https://github.com/polythings/timelake/issues/638), as computed metrics ([spec 39](0039-computed-metrics.md)).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D73 | A function follows the table's commits with a position of its own. Alternative: a step of the pipeline, which is faster by a commit, but lets a slow function hold up storage, and doesn't see rows of other writers | Accepted ([why](decisions/0057-functions-read-commits.md)) |
| D74 | A function is called for each group and arrival by itself, however many of them are handed over at once. Alternative: one call for all rows that are there, which makes the result depend on how rows were cut into commits | Accepted |
| D75 | Position, state, and results are one file that is created only if it isn't there; the tables get the results from it. Alternative: the results first and the state after them, which repeats actions after a crash | Accepted |
| D76 | What a function remembers has declared columns, and is stored as Parquet. Alternative: pickled objects, which run code when somebody loads them, and which no other program can read | Accepted |
| D77 | Python runs in a process for each function, over Arrow IPC. Alternative: inside the service (PyO3), where a function that hangs can't be ended, and the service needs the Python version that it was built for | Accepted |
| D78 | A replay names its order: by arrival or by the rows' own times. Alternative: one order and a note that results can differ | Accepted |

## Open questions and issues

- [#642](https://github.com/polythings/timelake/issues/642) What is left of functions on incoming data

## History

- 2026-12-26: proposed, with a first version in Python: metrics, functions with a state, timers, requests, and replay
  ([#642](https://github.com/polythings/timelake/issues/642)).
