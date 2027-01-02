---
number: 86
title: The benchmarks keep readings in Cassandra in two layouts
status: accepted
decided: 2027-01-02
confidence: medium
raw-data: all
specs: [44]
issues: [771]
---

# 86. The benchmarks keep readings in Cassandra in two layouts

**Accepted** · decided 2027-01-02 · confidence: medium · raw data: in the repository · specs: [44](../0044-timebench.md)

## Question

Cassandra answers what its tables are laid out for. Which tables do the benchmarks give it, and who does what it can't?

## Options

- **A row for each value** (default): partitions by device, measurement, and month, as IoT platforms keep any device's data
  without knowing what it measures. A column for each type of value, a table with the newest value of each measurement,
  and one that lists the partitions of each series.
- **A row for each reading** (tuned): all its values together, partitions by device and day, the newest first, with
  time-window compaction by day, and the same two helper tables for devices.
- **Only the queries that CQL can answer alone.** Not measured: CQL has no joins, and groups only by the columns of the
  primary key, so few queries of the workloads would be left. Applications do the rest themselves.
- **Spark beside Cassandra.** Not measured: a second system with its own memory and start time.

## Measurements

**Setup:** 2 January 2027, Cassandra 5.0.9, one node, a heap of 4 GB, on a c8gd.2xlarge (8 cores, 16 GB) that did nothing else.
20% of the rows are up to 6 hours late. In TSBS IoT 2% of them arrive twice, and in the industrial workload gateways send some again.
One run. The queries are the best of 3, the small reads the median.

| | For each value (default) | For each reading (tuned) |
|---|---:|---:|
| **TSBS IoT, 2.38 million rows:** load, seconds | 47.9 | 9.1 |
| size after flush and compaction, MB | 146.7 | 68.8 |
| `last-loc`, ms | 30 | 30 |
| `one-truck-last-hour`, ms | 10 | 6 |
| `one-truck-hourly-avg`, ms | 80 | 43 |
| `avg-daily-driving-duration`, ms | 352 | 527 |
| `daily-activity`, ms | 1021 | 392 |
| **Industrial, 12.39 million rows of 2 values:** load, seconds | 99.1 | 20.8 |
| size after flush and compaction, MB | 300.3 | 145.2 |
| `latest-area`, ms | 64 | 61 |
| `trend-30d`, ms | 344 | 198 |
| `daily-stats`, ms | 653 | 596 |
| `time-above-limit`, ms | 1111 | 1010 |
| `gaps`, ms | 1058 | 988 |
| newest value of one tag, ms | 3.8 | 3.0 |
| newest value of every tag, ms | 12.2 | 9.3 |
| one tag, an hour, ms | 5.4 | 4.4 |
| one tag, a day, ms | 7.5 | 6.5 |
| one tag, all its 2 days, ms | 8.9 | 9.8 |

All answers of the four runs equal the reference. The small reads aren't compared with it.

Each value of the industrial workload takes about 12 bytes in the default layout, in one copy.
[Issue #771](https://github.com/polythings/timelake/issues/771) counted with about 35.

**Raw results:** [`bench/results/experiments/2027-01-02/cassandra-layouts`](../../bench/results/experiments/2027-01-02/cassandra-layouts/README.md).

**To repeat it:** the README there has the commands.

## Decision

Both layouts. The one for each reading loads about 5 times faster here and takes half the space. The one for each
value is ahead where a query reads one of many columns, such as `avg-daily-driving-duration`. It's what IoT platforms have to
use, and a row for each reading is what Cassandra's docs lead to if the measurements are known: [a table for each query](https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/index.html),
and [time-window compaction](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/twcs.html) for time series. We show both.

- **Who answers:** each `[cassandra]` query is a plan. It says what to ask of each partition, and the SQL over what comes back,
  which DuckDB runs in the client. Cassandra filters, and it groups within a partition if it can. All of it is in the
  query's time. No query is left out as not supported.
- **Loading:** the Java driver, with prepared statements and 1,000 requests at a time. The tuned layout puts up to 50 rows of
  one partition into an unlogged batch; the default has a request for each value.
- **Known partitions:** the loader remembers every partition that it has listed, without a limit, so it never lists one twice.
  A platform with a smaller cache would write more.
- **Rows that arrive twice** replace each other, by the primary key. Nothing has to be merged for a right answer.
- **The time of a write** in the tuned layout is the newest time of the data that has come so far. Time-window compaction
  goes by the time of the write, and a load of 30 days in minutes would otherwise be one window.
- **The newest values** are written with the time of the reading as the time of the write, so a late reading doesn't
  replace a newer one, and nothing has to be read first.
- **Settings:** default is `cassandra.yaml` as shipped, and tuned `cassandra_latest.yaml`. Both have `auto_snapshot` off:
  otherwise, dropped tables would stay on the disk. Both have the same heap.
- **One node, one copy.** Production has three copies as a rule, so we give the cost of both.

## How sure we are

High that the answers are right: each is compared with the reference, also with late rows and rows that arrive twice. Medium for the
numbers here: one run.

## What the measurements can't show

- Several nodes, and what three copies cost at a write and at a read.
- Data that doesn't fit into memory, and months of retention.
- A client in Java for the reads. Ours is the Python driver, and decodes the rows with NumPy.

## What would change our mind

- Cassandra's docs recommending another layout or compaction for time series.
- Joins or wider groups in CQL: the client would then do less.
