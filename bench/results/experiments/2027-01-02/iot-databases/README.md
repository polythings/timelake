# Apache IoTDB and Apache Cassandra beside Timelake

Results of the profile [`iot-databases.toml`](../../../../profiles/iot-databases.toml) (#770, #771), with what the charts of the
website leave out: small reads, memory, sizes per reading, costs, and the parts that were lost. IoTDB loads late rows 1.9 to 3.9 times as fast
as Timelake, and tuned Cassandra 1.4 to 2.5 times. Cassandra with default settings takes longer than Timelake: 47 to 93 seconds against 20 to 28. Why
Timelake is slow there is known: [#66](https://github.com/polythings/timelake/issues/66).

**Method:** one c8gd.2xlarge (8 cores, 15.7 GB of memory, its own NVMe disk) in AWS, with one system working at a time. IoTDB 2.0.12 and
Cassandra run as one node with one copy of the data. Each query has 300 seconds, and every answer is checked against the
reference. "Tuned" and "default" are described in [the specification](../../../../../spec/0044-timebench.md), and the two models in
decisions [85](../../../../../spec/decisions/0085-iotdb-table-model.md) and [86](../../../../../spec/decisions/0086-cassandra-layouts.md).

**Which runs:** the run files are in [`results/runs`](../../../runs), named `20270102T…iot-databases…`. TSBS IoT ran twice. In the first
runs (until 11:40 UTC) Cassandra's query `fleet-last-hour-avg` gave "not a number" for a mean of no values, and its answers are marked as wrong.
The query is corrected, and the later runs replace them. The tables below use the later ones. The `commit` of each file is the pushed one with the
same code: the runs were of a temporary commit that had only two unused scripts more.

## Loading

Seconds spent in commits:

| Workload | Rows | Tuning | Timelake | IoTDB | Cassandra |
| --- | ---: | --- | ---: | ---: | ---: |
| TSBS IoT `standard` | 23.8 million | tuned | **20.6** | 36.6 | 50.1 |
| | | default | **19.6** | 30.2 | 477.8 |
| Industrial `small`, 30 days | 188.4 million | tuned | **55.1** | 153.3 | 240.0 |
| | | default | **51.5** | 151.5 | 1,571.9 |
| TSBS IoT `small`, 2% late | 2.4 million | tuned | 19.7 | **6.1** | 7.8 |
| | | default | 19.8 | **5.4** | 49.2 |
| TSBS IoT `small`, 20% late | 2.4 million | tuned | 21.4 | **6.2** | 8.6 |
| | | default | 21.5 | **5.4** | 47.3 |
| Industrial `tiny`, 2% late | 12.5 million | tuned | 26.2 | **13.5** | 18.9 |
| | | default | 27.3 | **12.6** | 93.0 |
| Industrial `tiny`, 20% late | 12.4 million | tuned | 28.4 | **13.4** | 21.0 |
| | | default | 28.4 | **11.9** | 93.0 |

With late rows, IoTDB loads 1.9 to 3.9 times as fast as Timelake. Most of Timelake's time goes into merging: a late row for a day that
was merged already makes the next commit write the whole day again.
[The profile in #66](https://github.com/polythings/timelake/issues/66#issuecomment-8305924886) has the parts.

**How soon a row can be read:** during the live day of the industrial workload, a new reader asked every 15 seconds. None
of the three missed a finished commit.

## Queries after maintenance

Geometric mean of the medians in milliseconds, over the queries that all three answered:

| Workload | Tuning | Queries | Timelake | IoTDB | Cassandra |
| --- | --- | ---: | ---: | ---: | ---: |
| TSBS IoT `standard` | tuned | 17 | 10.1 | 66.5 | 331 |
| Industrial `small` | tuned | 11 | 17.1 | 53.5 | 153 |
| | default | 10 | 32.0 | 263 | 122 |

Timelake isn't the fastest in all of them. In the tuned runs IoTDB is faster in `one-truck-last-hour` (4.9 against 7.1 ms), `alarm-window`
(14.7 against 19.3), `shift-report` (24.5 against 31.0), `uptime` (11.5 against 15.8), and `energy` (27.2 against 43.6).

Queries per second of several clients at once, a mix of dashboard queries, tuned:

| Workload | Clients | Timelake | IoTDB | Cassandra |
| --- | ---: | ---: | ---: | ---: |
| TSBS IoT `standard` | 1 | 170 | 57 | 8.1 |
| | 16 | 622 | 312 | 30 |
| Industrial `small` | 1 | 166 | 30 | 4.0 |
| | 16 | 1,039 | 221 | 4.6 |

With default settings on the industrial workload, two systems refused queries. A client that gets an error leaves that query out from then
on, so their rates with errors are of an easier mix and don't compare:

- IoTDB refused 5 queries of 16 clients with "not enough memory for Query" (error 719). The server has half of the machine's
  memory, its default, and shares it between writing and reading. `IOTDB_MEMORY` in `infra/servers.sh` changes it.
- Cassandra's `trend-30d` went over its own limit for reads (`ReadTimeout`, error 1200) in every client when 4 or 16 asked at once.

## Small reads

Time of one read in milliseconds, median / 90th percentile, in a process that stays open. Industrial workload `small` with 500 series for 30
days, 400 reads to each system, after 300 to warm up the two servers. All answers agree.

Tuned:

| Read | Timelake | IoTDB | Cassandra | IoTDB, tree model (the other model) |
| --- | ---: | ---: | ---: | ---: |
| newest value of one series | 1.0 / 1.2 | 3.9 / 5.1 | 2.3 / 2.7 | 1.1 / 1.6 |
| newest value of all 500 series | 0.9 / 1.1 | 8.2 / 8.9 | 6.6 / 7.4 | 7.9 / 8.7 |
| one series, last hour | 3.0 / 3.4 | 4.2 / 5.8 | 3.3 / 7.9 | 1.4 / 1.8 |
| one series, last day | 3.1 / 4.5 | 4.3 / 8.0 | 5.8 / 72.5 | 1.6 / 5.7 |
| one series, 30 days | 10.8 / 66.3 | 7.8 / 160.2 | 20.8 / 575.8 | 4.7 / 158.5 |
| one series, a long range | 10.3 / 11.1 | 10.3 / 24.9 | 21.5 / 171.3 | 5.6 / 15.1 |
| a machine's last 10 alarms | 26.9 / 29.1 | 4.7 / 6.7 | 15.7 / 19.9 | 1.9 / 2.8 |

Default:

| Read | Timelake | IoTDB | Cassandra |
| --- | ---: | ---: | ---: |
| newest value of one series | 1.0 / 1.3 | 3.5 / 4.6 | 2.4 / 2.9 |
| newest value of all 500 series | 0.9 / 1.2 | 12,615.5 / 12,653.6 (*) | 11.1 / 11.6 |
| one series, last hour | 3.0 / 3.5 | 3.9 / 5.1 | 3.4 / 7.1 |
| one series, last day | 3.1 / 4.5 | 4.1 / 7.2 | 6.1 / 61.7 |
| one series, 30 days | 10.5 / 64.7 | 7.1 / 160.2 | 70.3 / 3,782.9 |
| one series, a long range | 11.5 / 17.8 | 8.0 / 18.0 | 78.8 / 468.1 |
| a machine's last 10 alarms | 26.4 / 28.5 | 4.3 / 5.2 | 4.4 / 6.1 |

(*) This is our statement, not a limit of the server. Default runs send every system the same plain SQL, here `ROW_NUMBER()` over each series'
rows, newest first. IoTDB computes it over all 188 million rows. Tuned runs ask with `last` and `last_by`, as its docs recommend, and it
can answer these from its cache of last values: 8.2 ms. The server and its settings are the same in both, so a query written that way should take
about as long as the tuned one, which was not measured on the default tables. It is also why other queries for the newest rows, such as `last-loc`, take IoTDB seconds in the default runs.

- **The tree model** is IoTDB's older one. The same rows are loaded into it, by another client
  ([`small_reads.py.txt`](../iotdb-models/small_reads.py.txt)), and the same reads are sent in the same order. Its numbers are in [`small-reads-iotdb-tree.jsonl`](small-reads-iotdb-tree.jsonl), and the benchmark's other
  results are of the table model.
- **Where Timelake is slower:** a machine's last alarms against both, and the median of 30 days of one series against IoTDB.
- **Where the time goes:** Timelake reads files in the asking process, and has no server to cross. The servers answer
  over a local connection.
- **In a new process,** the newest value of one series took 7.7 ms with Timelake, 5.7 with IoTDB, and 38.7 with Cassandra
  (median of 5 reads, tuned).
- The files are in [`results/reads`](../../../reads), named `20270102T…iiot-small-local`. Those of 09:34 and 11:26 are of Timelake beside the reference.

## Size

After maintenance, with one copy. Timelake's replaced files, which it deletes an hour later, are left out: 761 MB for TSBS and 835 MB
for the industrial workload. Anyone who sizes a disk has to add them.

| Workload | Tuning | Timelake | IoTDB | Cassandra |
| --- | --- | ---: | ---: | ---: |
| TSBS IoT `standard`, MB | tuned | 381 | **321** | 675 |
| | default | 375 | **321** | 1,470 (before maintenance) |
| Industrial `small`, MB | tuned | **431** | 1,284 | 2,022 |
| | default | **381** | 1,284 | 4,496 |
| Industrial `small`, bytes per reading | tuned | 2.3 | 6.8 | 10.7 |
| | default | 2.0 | 6.8 | 23.9 |

A reading of the industrial workload is a time, a value, and a quality. In TSBS, whose rows have several values, Cassandra's default layout
needs about 12 bytes for each. A value of about 35 bytes, which #771 expected from reports about IoT platforms, didn't show here:
the names of the devices are short, and the table is compressed.

Tuned Timelake has its rollups in this size.

## Memory

[`memory.txt`](memory.txt) has the servers' resident memory for each minute, in MB (time in UTC, process, MB). IoTDB's data node had 3.3 to 3.4 GB for most
of the time and 7.5 GB at most, and its config node up to 1.2 GB. Cassandra had 9.2 GB in the middle and 10.3 GB at most.
Timelake has no server: its memory is that of the process that writes or asks.

## Cost of a month

The machine costs $0.39192 an hour on demand in us-east-2, so $286 for 730 hours. Its disk is included.

| | Nodes | Machines | Data, tuned industrial workload |
| --- | ---: | ---: | ---: |
| IoTDB or Cassandra, one copy | 1 | $286 | 1.3 or 2.0 GB |
| IoTDB or Cassandra, three copies | 3 | $858 | 3.9 or 6.1 GB |
| Timelake, files on S3 | 1 | $286 | 0.4 GB, $0.01 |

One copy on a machine's own disk is lost with the machine, which is why three are common. Three copies weren't measured: the price is that of three such
machines, and writes that wait for two copies take longer than the ones above. S3 keeps its own copies, but these runs had Timelake's files
on the local disk. Reads from S3 are slower, requests cost money ([results on S3](https://timelake.dev/benchmarks/industrial-iot)), and the machine is
needed only while something writes or asks.

## What was lost

All of it because the machine's memory ran out. It has no swap.

- **Cassandra with default settings on TSBS IoT `standard`:** the kernel stopped the server during
  `avg-vs-projected-fuel-consumption`, right after loading, when it had 9.1 GB. It happened in both runs, so it is a result and not an accident:
  the query reads all rows out of the server, into a client on the same machine. The 10 queries after it, the maintenance, and all queries after
  that are missing.
- **Cassandra with default settings on the industrial workload:** `daily-stats` went over the server's own limit for reads, twice.
- **The reference's `daily-stats`** right after loading the industrial workload with default settings: stopped at 13.3 GB, so
  the other answers to it are unchecked there.
- **The first try of the small reads** of IoTDB and Cassandra: the reference ran beside the servers, and took the memory they needed. They
  ran again without it, with Timelake's answers as the check.

`Timelake tables + DuckDB` gives wrong answers before maintenance in some queries. That is known: DuckDB reads rows that arrived twice as two.
