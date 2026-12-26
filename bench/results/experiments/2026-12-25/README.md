# Experiments of 2026-12-25: exact values (#463, #464), sorting appends (#515), and the clock (#560)

Since [#463](https://github.com/polythings/timelake/pull/463), `timelake import` reads a file with the types of the table
and checks that every value stays as it is. [#464](https://github.com/polythings/timelake/issues/464) does the same for
rows from JavaScript objects, which arrive as JSON and are decoded in WebAssembly.

**Machine and method:** c8gd.2xlarge (8 cores, 16 GB) that did nothing else, release builds, data and lake on the local
NVMe disk. The builds take turns, and each round begins with another one. The order made no difference. Medians, with
the fastest and the slowest run in brackets.

## Loads

`timelake import a.b FILE --time-column time --series-key device` into a new lake, six runs of each. The files have a time,
a name of 1,000, and four doubles a row. `big.csv`: 5 million rows, 338 MB. `big.parquet`: 10 million rows, 93 MB.
`folder`: the same 10 million rows in 10 files. Runs: `runs/loads.jsonl`.

| Build | `big.csv` | `big.parquet` | `folder` |
|---|---:|---:|---:|
| `before`: right before #463 (`50c7f39d`) | 3.01 s (2.95 to 3.09) | 6.08 s (5.99 to 6.23) | 6.21 s (6.15 to 6.54) |
| `after`: with #463 (`f27ef8e8`) | 3.35 s (3.26 to 3.41), +11% | 6.39 s (6.31 to 6.58), +5% | 6.51 s (6.37 to 6.75), +5% |
| `exact`: with #464 as well (`572c2c83`) | 3.37 s (3.23 to 3.42), +12% | 6.37 s (6.29 to 6.39), +5% | 6.45 s (6.33 to 6.68), +4% |

Peak memory: 1,048 → 1,078 → 1,071 MiB for CSV, 2,152 → 2,027 → 2,028 MiB for Parquet. #464 adds nothing measurable: it
moved the code that reads text.

Decision: the difference is accepted. Before #463, a file could be stored with other values than it has.

## Appends of JavaScript objects

Appends of 50,000 objects to a store in memory, without maintenance, in Bun: a time, a whole number for a `bigint`, a
`decimal(12,3)`, a `double`, and a name. Six processes of each build, each with the median of seven appends after three to
warm up. The table has the median of the six. Runs: `runs/objects.jsonl`.

| Client | Times as numbers | Times as ISO strings |
|---|---:|---:|
| `before`: right before #464 (`5bcd1c75`) | 116.9 ms (116.1 to 118.3) | 119.3 ms (118.6 to 120.4) |
| `exact`: with #464 (`572c2c83`) | 127.6 ms (126.3 to 128.3), +9% | 133.0 ms (131.9 to 135.0), +11% |

That is 0.2 to 0.3 µs a row. Whole numbers, decimals, and times are decoded as text first now, and read from it. The first
version read all of them with 128-bit arithmetic, which is slow in WebAssembly, and added twice as much. Numbers of
up to 19 digits are read with 64 bits since then.

Decision: accepted. Before, `1.7` was stored as 1 in a `bigint`, and `1.239` as 1.23 in a `decimal(10,2)`.

The merged version of #464 (`42757645`) also looks for numbers in quotes in time columns, if a time came as a number. In
the run for #515 below, it took 137.2 ms with times as numbers, and 133.2 ms with ISO strings.

## Sorting an append (#515)

[#515](https://github.com/polythings/timelake/issues/515) replaces the sort of an append's rows. The new one numbers the
partitions and the series, puts the rows into buckets by these numbers, and only sorts the times in a bucket. The rows
and their order stay the same: the program for the first two tables compared both orders for each kind of rows.

**The step alone** (`sort_and_split`): readings with ten doubles, a name, and a time, 10 seconds apart, daily partitions,
and only the last reading of a series and time kept. Median in ms, before → after (`222f46d0`). Runs:
`runs/sort-steps.jsonl`.

| Rows as they come | 1,000 rows | 100,000 | 1 million | 10 million |
|---|---:|---:|---:|---:|
| 1,000 series, in turns | 0.04 → 0.03 | 26.6 → 5.4 | 357 → 57.5 | 6,766 → 1,814 |
| 60,000 series, in turns | 0.04 → 0.03 | 22.1 → 9.8 | 276 → 58.1 | 3,892 → 1,350 |
| 1,000 series, 10% up to an hour late | 0.12 → 0.09 | 26.9 → 6.6 | 363 → 72.1 | 6,472 → 2,036 |
| 1,000 series, random order | 0.13 → 0.10 | 33.6 → 9.2 | 607 → 124 | 12,716 → 2,716 |
| 1,000 series, 7 days per million rows | 0.04 → 0.03 | 26.6 → 5.3 | 284 → 54.5 | 3,525 → 1,166 |
| In order already | 0.04 → 0.03 | 6.2 → 3.8 | 66.7 → 38.4 | 3,805 → 1,691 |
| One series, in order | 0.04 → 0.03 | 6.5 → 3.5 | 67.7 → 38.5 | 1,785 → 1,312 |
| A series for every row | 0.12 → 0.09 | 28.8 → 10.6 | 563 → 118 | 9,317 → 2,914 |
| Three texts as key, 1,000 series | 0.07 → 0.05 | 45.7 → 8.1 | 685 → 71.7 | 13,408 → 2,217 |

**Only finding the order,** without copying the columns:

| Rows as they come | 1,000 rows | 100,000 | 5 million |
|---|---:|---:|---:|
| 1,000 series, in turns | 8 → 8 µs | 19.8 → 1.5 ms | 2,282 → 124 ms |
| 60,000 series, in turns | 8 → 8 µs | 16.1 → 5.7 ms | 1,233 → 109 ms |
| 1,000 series, 10% up to an hour late | 84 → 39 µs | 20.5 → 2.3 ms | 2,274 → 209 ms |
| 1,000 series, in another order each turn | 98 → 35 µs | 27.4 → 4.1 ms | 4,428 → 303 ms |
| 1,000 series, random order | 99 → 50 µs | 27.7 → 5.4 ms | 4,427 → 387 ms |
| 1,000 series, 7 days per million rows | 8 → 8 µs | 19.7 → 1.4 ms | 1,116 → 106 ms |
| 100 series, in turns | 100 → 22 µs | 20.7 → 1.4 ms | 1,752 → 117 ms |
| In order already | 8 → 8 µs | 0.87 → 1.0 ms | 60.6 → 53.6 ms |
| One series, in order | 9 → 10 µs | 0.86 → 1.0 ms | 60.4 → 52.6 ms |
| One series, random order | 108 → 31 µs | 24.5 → 3.7 ms | 4,408 → 269 ms |
| A series for every row | 92 → 39 µs | 21.9 → 6.4 ms | 3,938 → 553 ms |
| A series for every row, in order | 8 → 8 µs | 0.73 → 0.81 ms | 910 → 497 ms |
| Two rows for every key | 98 → 67 µs | 23.1 → 9.7 ms | 3,852 → 948 ms |
| A series for every row, long common beginning | 104 → 48 µs | 23.8 → 7.1 ms | 3,995 → 560 ms |
| Three texts as key, 1,000 series | 18 → 19 µs | 35.4 → 3.2 ms | 5,461 → 190 ms |
| Three texts as key, a series for every row | 127 → 42 µs | 40.9 → 6.1 ms | 6,807 → 631 ms |
| Number as key, 1,000 series | 5 → 5 µs | 13.3 → 1.2 ms | 1,312 → 112 ms |
| Number as key, 60,000 series | 5 → 5 µs | 9.9 → 1.4 ms | 813 → 96.1 ms |
| Large number as key, 1,000 series | 5 → 5 µs | 13.4 → 1.4 ms | 1,356 → 124 ms |
| Number as key, a series for every row | 57 → 21 µs | 13.0 → 4.4 ms | 1,602 → 348 ms |
| UUID as key, 1,000 series | 93 → 24 µs | 23.5 → 1.5 ms | 3,171 → 134 ms |

Rows that come in order take up to 17% longer here (0.15 ms for 100,000 rows), since the new sort looks at them once more
to see whether they are. As they aren't copied after that, the step as a whole takes about 40% less. Fewer than 128 rows are
compared as before, and take up to 0.8 µs longer.

**Small appends, the step alone:** median in µs, before (`43e52e43`) → after, with ten doubles a row. Six rounds of 4,500
calls for each build. Runs: `runs/sort-small.jsonl`.

| Rows as they come | 1 | 10 | 50 | 100 | 127 | 128 | 200 | 500 | 1,000 | 2,000 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| a reading of each series | 8.2 → 5.1 | 9.7 → 6.6 | 11.1 → 7.6 | 13.6 → 8.7 | 14.6 → 9.4 | 14.5 → 9.4 | 17.4 → 11.3 | 27.3 → 18.3 | 43.6 → 29.8 | 99.7 → 53.0 |
| each series once, random order | 8.3 → 5.1 | 9.7 → 10.2 | 13.4 → 13.7 | 18.3 → 18.5 | 21.1 → 21.3 | 21.2 → 19.8 | 29.5 → 25.3 | 63.0 → 47.5 | 129.4 → 84.1 | 305.2 → 185.2 |
| 10 series, in turns | 8.3 → 5.1 | 9.6 → 6.6 | 13.5 → 13.8 | 18.8 → 19.1 | 21.6 → 22.0 | 21.5 → 16.7 | 30.5 → 19.9 | 68.8 → 31.9 | 135.7 → 50.9 | 315.9 → 111.4 |
| one series, in order | 8.3 → 5.1 | 9.6 → 6.6 | 11.2 → 7.9 | 13.7 → 9.1 | 14.8 → 9.9 | 14.8 → 9.8 | 17.9 → 11.9 | 28.4 → 19.4 | 45.5 → 31.9 | 101.9 → 56.7 |
| random series and times | 8.3 → 5.1 | 9.8 → 10.2 | 13.1 → 13.5 | 18.0 → 18.3 | 21.8 → 22.0 | 21.4 → 20.5 | 29.2 → 26.7 | 74.5 → 65.2 | 180.1 → 120.8 | 417.7 → 243.5 |
| two days | 8.3 → 5.1 | 12.0 → 12.4 | 15.4 → 15.8 | 21.2 → 21.6 | 23.7 → 24.1 | 24.0 → 19.8 | 32.4 → 23.5 | 67.2 → 36.5 | 138.3 → 57.3 | 315.4 → 122.1 |

- From 128 rows on, the new sort takes less time for all six kinds of rows. Fewer rows are compared as before. If they
  aren't in order, that takes up to 0.4 µs longer (5% for 10 rows).
- In a first measurement, rows that weren't in order took 13 µs longer up to 127 rows, and up to 10 µs longer for 200
  (`runs/sort-small-first.jsonl`). The step asked for the number of cores before it looked at the number of rows. On Linux,
  that reads files and takes 12 µs. Now it only asks from 32,768 rows on.

**Small appends, whole:** 200 rows with ten doubles each to a table on the local disk, from Python and without maintenance.
Before is the main that this version of the branch contains (`ece65886`), measured as two builds in turns with it to show
the noise. Medians of 24 rounds, each the median of 350 appends. Runs: `runs/sort-appends.jsonl`, the last group.

| Order of the series | Before | The same build again | After |
|---|---:|---:|---:|
| in order | 5.32 ms (5.16 to 5.90) | 5.31 ms (5.09 to 5.76) | 5.26 ms (4.96 to 5.46), −1% |
| random | 5.35 ms (4.97 to 6.12) | 5.37 ms (5.08 to 5.67) | 5.30 ms (5.03 to 5.70), −1% |

So small appends aren't slower. The four groups before it in the file have fewer rounds and compare with `43e52e43`. The
last two of them also have three other changes from main in the later build. Their medians for 10 to 1,000 rows are between
3% less and 4% more time.

**Whole loads:** the files and the command from above, six runs of each. An idle QuestDB container was on the machine by
mistake during these runs (1% of one core, 0.5 GB). Runs: `runs/sort-loads.jsonl`.

| Build | `big.csv` | `big.parquet` | `folder` |
|---|---:|---:|---:|
| `before` (`e677d59e`) | 3.64 s (3.57 to 3.82) | 7.64 s (7.37 to 8.07) | 7.36 s (7.24 to 8.36) |
| `sorted`: with #515 (`2bd4672f`) | 1.34 s (1.32 to 1.47), −63% | 1.84 s (1.81 to 1.88), −76% | 1.88 s (1.82 to 1.89), −74% |

The time of all cores went from 5.14 to 2.99 s for CSV, and from 8.89 to 3.39 s for Parquet. Peak memory: 1,068 → 993 MiB
for CSV, 2,028 → 1,933 MiB for Parquet.

**Appends of JavaScript objects,** as above, against the client before #464 and the one before #515, which has it. Runs:
`runs/sort-objects.jsonl`.

| Client | Times as numbers | Times as ISO strings |
|---|---:|---:|
| `main`: before #464 (`1feae1d4`) | 118.1 ms (116.4 to 118.8) | 119.3 ms (118.0 to 120.6) |
| `before`: with #464 (`42757645`) | 137.2 ms (136.4 to 138.6), +16% | 133.2 ms (132.4 to 134.7), +12% |
| `sorted`: with #515 as well (`3ad7459a`) | 122.7 ms (122.0 to 126.6), +4% | 118.1 ms (116.6 to 119.4), −1% |

The memory of a Worker stays the same, for instance 97.9 MiB for an append of 10,000 rows of 100 numbers.

## The clock (#560)

Until 2026-12-26, the time of a query also had the check of its answer in it, and in some first runs the loading of a
Python library ([`../../faults.json`](../../faults.json)). What does the change of the clock do to the times by itself? The
first weekly run with the new clock is also the first with Lance 15 and DataFusion 55, so it can't tell.

**Method:** the tables of three workloads after maintenance (`iiot` tiny, `tsbs-iot` small, and `tsbs-devops` small), read by the
harness of main (`old`, f36e8879) and by the new one (`new`), each query in a new process of each, in turns, and the
other one first in every second round. Three rounds, for the servers after one more that doesn't count, and with a limit
of 60 s per query. Both have the same packages (Lance 14.0.3, DataFusion 54.1.0, DuckDB
2.0.1), the same Timelake, and the same tables. For each query, the medians of its first runs and of its best repeats; for
each reader, their geometric means, in ms. All answers are equal. Runs: `runs/clock-*.jsonl`. "Limit" is what
`faults.json` says for that query: an upper limit, so what was measured here is less.

| Reader | Workload | Queries | First runs | Repeats | Largest change of a first run (limit) | Largest change of a repeat (limit) |
|---|---|--:|--:|--:|--:|--:|
| `timelake+duckdb` | `iiot` | 11 | 47.6 → 39.6 | 27.3 → 27.4 | -125.7 (141.7), `trend-30d` | +8.0 (1.7), `time-above-limit` |
| `timelake+duckdb` | `tsbs-iot` | 17 | 40.9 → 23.7 | 15.8 → 14.9 | -127.4 (141.7), `one-truck-all-history` | -1.6 (1.7), `one-truck-last-hour` |
| `timelake+duckdb` | `tsbs-devops` | 15 | 139 → 20.6 | 14.8 → 14.2 | -123.8 (176.7), `double-groupby-5` | -3.7 (1.7), `lastpoint` |
| `timelake+timelake` | `iiot` | 11 | 45.2 → 36.5 | 23.6 → 22.6 | -120.4 (141.7), `trend-30d` | +7.4 (1.7), `time-above-limit` |
| `timelake+timelake` | `tsbs-iot` | 17 | 29.5 → 16.0 | 8.4 → 7.8 | -137.6 (141.7), `one-truck-hourly-avg` | -2.4 (1.7), `breakdown-frequency` |
| `timelake+timelake` | `tsbs-devops` | 15 | 131 → 13.8 | 6.7 → 6.2 | -127.4 (176.7), `single-groupby-5-8-1` | -1.4 (1.7), `double-groupby-all` |
| `iceberg+duckdb` | `iiot` | 11 | 52.1 → 51.2 | 38.9 → 38.9 | -4.8 (1.7), `energy` | -7.1 (1.7), `gaps` |
| `iceberg+duckdb` | `tsbs-iot` | 17 | 38.2 → 37.8 | 28.9 → 28.7 | -4.2 (1.7), `one-truck-latest` | -2.0 (1.7), `high-load` |
| `iceberg+duckdb` | `tsbs-devops` | 15 | 42.0 → 40.6 | 33.4 → 33.1 | -2.9 (1.7), `cpu-max-all-8` | +1.2 (1.7), `single-groupby-1-1-1` |
| `lance+duckdb` | `iiot` | 11 | 80.5 → 79.2 | 56.7 → 55.4 | -10.7 (1.7), `gaps` | -34.4 (1.7), `uptime` |
| `lance+duckdb` | `tsbs-iot` | 17 | 23.8 → 22.9 | 14.6 → 14.4 | -5.1 (1.7), `avg-vs-projected-fuel-consumption` | -3.9 (1.7), `avg-vs-projected-fuel-consumption` |
| `lance+duckdb` | `tsbs-devops` | 15 | 22.6 → 21.0 | 13.1 → 13.1 | -5.8 (1.7), `lastpoint` | +3.2 (1.7), `lastpoint` |
| `lance+datafusion` | `iiot` | 11 | 91.4 → 89.9 | 67.0 → 66.9 | +11.1 (1.7), `time-above-limit` | -13.0 (1.7), `gaps` |
| `lance+datafusion` | `tsbs-iot` | 17 | 31.3 → 30.8 | 21.2 → 21.1 | +6.4 (1.7), `low-fuel` | +4.7 (1.7), `avg-vs-projected-fuel-consumption` |
| `lance+datafusion` | `tsbs-devops` | 15 | 32.1 → 30.5 | 19.3 → 18.9 | -4.5 (1.7), `double-groupby-all` | -8.7 (1.7), `lastpoint` |
| `parquet+duckdb` | `iiot` | 11 | 44.3 → 36.3 | 31.3 → 30.7 | -115.3 (141.7), `trend-30d` | +3.1 (1.7), `gaps` |
| `parquet+duckdb` | `tsbs-iot` | 17 | 29.8 → 16.1 | 12.7 → 12.7 | -140.9 (141.7), `one-truck-all-history` | -1.2 (1.7), `avg-load` |
| `parquet+duckdb` | `tsbs-devops` | 15 | 139 → 21.1 | 18.1 → 17.6 | -123.2 (176.7), `single-groupby-1-8-1` | -1.2 (1.7), `high-cpu-1` |
| `parquet+datafusion` | `iiot` | 11 | 46.8 → 46.0 | 42.3 → 41.9 | +3.0 (1.7), `recent-machines` | -2.8 (1.7), `latest-area` |
| `parquet+datafusion` | `tsbs-iot` | 17 | 16.6 → 15.8 | 12.4 → 12.3 | -3.4 (1.7), `low-fuel` | -3.1 (1.7), `high-load` |
| `parquet+datafusion` | `tsbs-devops` | 15 | 25.8 → 24.6 | 21.7 → 21.2 | +4.8 (1.7), `lastpoint` | -6.7 (1.7), `lastpoint` |
| `reference+duckdb` | `iiot` | 11 | 242 → 219 | 88.0 → 87.6 | -159.7 (141.7), `trend-30d` | +13.6 (1.7), `daily-stats` |
| `timescaledb+postgres` | `iiot` | 11 | 57.5 → 49.8 | 32.5 → 24.1 | -21.4 (25.3), `alarm-window` | -20.5 (25.3), `alarm-window` |
| `timescaledb+postgres` | `tsbs-iot` | 17 | 42.4 → 38.5 | 24.5 → 20.2 | -74.6 (83.8), `one-truck-all-history` | -75.3 (83.8), `one-truck-all-history` |
| `timescaledb+postgres` | `tsbs-devops` | 15 | 22.9 → 18.5 | 9.6 → 6.5 | -251.7 (264.6), `high-cpu-all` | -249.9 (264.6), `high-cpu-all` |
| `clickhouse+clickhouse` | `iiot` | 11 | 32.7 → 31.7 | 30.2 → 29.5 | -6.0 (1.7), `time-above-limit` | -4.3 (1.7), `latest-area` |
| `questdb+questdb` | `iiot` | 11 | 42.2 → 28.0 | 38.1 → 24.2 | -22.8 (25.3), `alarm-window` | -23.3 (25.3), `alarm-window` |
| `influxdb3+influxdb3` | `iiot` | 7 | 353 → 99.4 | 105 → 91.4 | -138.6 (166.7), `gaps` | +37.2 (1.7), `daily-stats` |

- Timelake's command line isn't in the table: its clock was right before, and hasn't changed. `timelake+timelake` is Timelake
  in Python, as the probes while ingesting and the concurrent dashboards read it.
- Only the queries in `faults.json` changed by more than the noise, by up to 141 ms where its limits
  add up to 142, and by up to 127 ms where they add up to 177. For TimescaleDB and QuestDB it said too little for small
  answers and for 115,730 values (`one-truck-all-history`: 75 ms, not 65). Its limits now come
  from the table of sizes below.
- **The reference** (DuckDB on the plain files, whose answers the others are compared with; the pages don't show its times)
  has five queries outside of the limits. So
  it ran ten more rounds, old against new, and ten with the old clock on both sides (`runs/clock-reference.jsonl`). In
  `trend-30d`, the first run took 130 ms less in the median, and less in all ten rounds: the library. In the other ten
  queries, old minus new is 8.6 ms on average, with a standard error of 3.0 between rounds; the same clock on both sides
  gives -1.0 ms, with 4.0. Two first runs of one query differ by about 30 ms in the median, and by up to 115 ms, with
  either. An effect of some milliseconds on these ten can't be ruled out.
- TimescaleDB and QuestDB also take their answer in another form since then, PostgreSQL's binary format, and InfluxDB
  over Arrow Flight instead of Parquet over HTTP. Both are in the difference.
- **The servers' means** (first runs, `iiot`): InfluxDB 353 → 99.4 ms, QuestDB 42.2 → 28.0, TimescaleDB 57.5 → 49.8, and
  ClickHouse 32.7 → 31.7.
- **InfluxDB** has 7 of the 11 queries: `time-above-limit`, `time-weighted-avg`, `uptime`, and `energy` gave no answer
  within 60 s at least once when asked over HTTP. Over Arrow Flight they took 1.4 to 4.0 s every time. So
  these four were asked in four ways, in turns, three times each, with a limit of 20 s (`runs/clock-influxdb.jsonl`; the
  seconds include the start of the client):

  | Asked by | Answered | Seconds |
  |---|--:|--:|
  | the old harness: HTTP, Parquet | 7 of 12 | 1.7 to 4.3 |
  | `curl`: HTTP, Parquet | 12 of 12 | 1.4 to 3.9 |
  | `curl`: HTTP, JSON | 12 of 12 | 1.4 to 4.0 |
  | the new harness: Arrow Flight | 12 of 12 | 1.7 to 4.3 |

  All in the same minutes, on the same tables. So the harness's way of asking was the reason, and not that the server is
  slow. Which side waited for what isn't known: all five were the first to ask their query in that round, and `curl` never
  was. Whether the published
  timeouts (scale `small`, 600 s) have the same reason will show in the first run at that scale with the new clock.
- The time before the clock starts is shorter by up to 530 ms for Iceberg, since the libraries are loaded earlier. It
  isn't in any result.

**Answers of several sizes** from TimescaleDB, the best repeat of each process, medians of three rounds, in ms
(`runs/clock-sizes.jsonl`): invented rows with 4 or 13 columns, almost all of them doubles, and the rows of
`high-cpu-all` of TSBS DevOps, once and repeated to the size of the published answer (whole numbers mostly).

| Values | Old | New | Difference per 1,000 values |
|--:|--:|--:|--:|
| 2,000 | 1.8 | 0.5 | 0.66 |
| 8,000 | 6.9 | 1.7 | 0.65 |
| 56,000 | 48.7 | 10.8 | 0.68 |
| 340,000 | 293 | 64.8 | 0.67 |
| 580,000 | 506 | 110 | 0.68 |
| 21,500,000 | 19,669 | 4,914 | 0.69 |
| 463,294, `high-cpu-all` | 286 | 34.4 | 0.54 |
| 21,436,337, `high-cpu-all` repeated | 12,776 | 904 | 0.55 |

With 13 columns it's 0.64 to 0.71. So `faults.json` says 0.5 ms and 0.72 ms per 1,000 values, and 0.57 for `high-cpu-all`.
