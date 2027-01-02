---
number: 85
title: The benchmarks use IoTDB's table model
status: accepted
decided: 2027-01-02
confidence: high
raw-data: all
specs: [44]
issues: [770]
---

# 85. The benchmarks use IoTDB's table model

**Accepted** · decided 2027-01-02 · confidence: high · raw data: in the repository · specs: [44](../0044-timebench.md)

## Question

Apache IoTDB has two ways to see its data: a tree of devices with measurements, and tables with SQL. Which one do the
benchmarks load and ask, and how?

## Options

- **The table model:** a table with the device as `TAG`, what describes it as `ATTRIBUTE`, and what it measures as `FIELD`. It
  has joins, subqueries, and window functions.
- **The tree model:** a path for each measurement of each device, such as `root.plant.M00007.pressure`. It groups by time
  and by level of the path, and has the newest value as `SELECT LAST`. It has no joins and no window functions over rows.
- **Both, as two systems.** Not measured beyond the numbers here: of the industrial workload's 11 queries, 10 need what describes a
  tag or compare a row with the next one, so the client would do most of the work.

## Measurements

**Setup:** 2 January 2027, IoTDB 2.0.12 with 8 GB for its DataNode on 8 cores of a shared Graviton machine, 12.55 million rows of 500 tags
over 2 days, one Python client. One run. The reads are medians of 20.

| | Table model, rows by time | Table model, rows by device | Tree model |
|---|---:|---:|---:|
| load, seconds | 21.6 | 12.7 | 9.7 |
| CPU time of the client, seconds | 3.3 | 4.7 | 4.1 |
| size of the files, MB | | 85.4 | 85.4 |
| newest value of one tag, ms | | 22.2 | 6.7 |
| newest value of every tag, ms | | 36.4 | 33.4 |
| one tag, an hour, ms | | 16.2 | 6.5 |
| one tag, a day, ms | | 19.1 | 13.4 |
| one tag, hourly means, ms | | 16.7 | 11.6 |

With the rows by time and 1,000 rows in a request, the load took 39.3 s, and with 100,000 rows 18.9 s.

**Raw results:** [`bench/results/experiments/2027-01-02/iotdb-models`](../../bench/results/experiments/2027-01-02/iotdb-models/README.md).
The loads with other request sizes are only here.

**To repeat it:** the README there has the commands.

## Decision

The table model. All queries of both workloads can be written in it, and the server answers all of each. The tree model
loads a quarter faster here, answers small reads 5 to 16 ms sooner, and takes the same space, but it can't express most of
the queries. We say so beside the results. The loader sends the rows of a device beside each other, 10,000 in a request.

- **Default:** the workload's tables as they are, with the series key as the tag.
- **Tuned:** what describes a device is also in the tables of its readings, as attributes, as
  [the docs model it](https://iotdb.apache.org/UserGuide/latest-Table/Background-knowledge/Data-Model-and-Terminology_apache.html),
  so queries need no join. The table model has no continuous queries or materialized views, so nothing is precomputed.
- **Client:** the docs recommend tablets over the native sessions, and not JDBC. We send the requests of the
  [Python client](https://iotdb.apache.org/UserGuide/latest-Table/API/Programming-Python-Native-API_apache.html) with the same bytes, which we build from Arrow
  without a Python object for each value.

## How sure we are

High that the table model is the right one for these queries. Medium for the differences of the two: one run on a shared machine.

## What the measurements can't show

- Loads from many clients, more devices, and data that doesn't fit into memory.
- IoTDB's own Java client. Ours used 4.7 of the 12.7 seconds of the load, so a faster one would load at most that much sooner.
- Queries of the tree model that have no counterpart here, such as groups by level.

## What would change our mind

- Joins and window functions in the tree model.
- A workload of only small reads and loads, which the tree model would win over the table model.
- Continuous queries in the table model: the tuned setup would then have rollups.
