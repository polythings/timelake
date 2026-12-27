# Experiments of 2026-12-26: a landing place for new rows, and a cache that machines share (#611, #88)

Does it pay to collect new rows somewhere first and move them to the long-term table later? And does a shared cache help?
The decisions: [record 41](../../../../spec/decisions/0041-landing-objects.md) and
[record 42](../../../../spec/decisions/0042-no-shared-cache-service.md).

- **Rows may be a minute old:** append once a minute. $0.0010 per million rows, nothing to build, and every engine sees them.
- **Rows must be readable after seconds:** one object per 5 s, moved into the table after 15 minutes: $0.0014, against
  $0.0102 for the cheapest way with a commit every 5 s. **DuckDB, Spark, and all other engines see such rows only after
  the move,** so for them the data is up to 15 minutes old.
- **A second table as the landing place** saves 18% at best ($0.0084): an append to it is a commit too.
- **The default settings are expensive when rows come late** ([#66](https://github.com/polythings/timelake/issues/66)):
  $0.0425 with a commit every 5 s, against $0.0116 with `compact-cold-after = 8h`.
- **A shared cache** makes scans over a day three times faster for a new process. So does a warm local disk.

Nothing of this is in the engine. The script ([`landing.py`](../../../timebench/landing.py)) uses the Python package,
ordinary tables, and a job that moves rows.

## Method

- **Rows:** made-up readings of 10,000 devices, 1,000 a second. The delays are chosen, not taken from any real stream:
  30 s in the median, 90% within 5 minutes. In `few-late`, another 2% come up to 6 hours late, in `many-late`, 20%.
- **Price:** the replay of a day (18:00 to 18:00, after 18 hours that are loaded at once) on RustFS, on a shared machine with 32
  cores. It counts requests, rows, files, and CPU time, one run each. Prices of us-east-2: S3 $5 per million PUT and LIST,
  $0.40 per million GET and HEAD; a function on AWS Lambda (Arm) with one vCPU, for the CPU time of the replay plus the
  time that the same step waited for S3 in the query runs. Storage comes on top: $0.0001 a month per million rows, the
  same for all.
- **Queries:** on S3, from a c8gd.2xlarge in the bucket's region that did nothing else, while a writer goes on at the
  stream's speed. Medians of 3 to 8 rounds. The tables are copies of the replay's at 08:38, so 3 to 38 minutes after a move.
- **Engine:** main at [cb6f1ce1b](https://github.com/polythings/timelake/commit/cb6f1ce1b).
- **All options end with the same rows:** count, devices, and sums over two columns are equal.
- **Shortened:** where each append rewrites the day before, the replay does the first 2 minutes of the hour and counts
  them 30 times. `direct-1s` runs for 3 hours without a midnight, so #66 isn't in its numbers.
- **Not in the numbers:** what a merge replaces is deleted at once here. By default, such files stay for an hour.

Runs: `runs/landing/`: a file of replays per stream with a line per option, `queries.jsonl`, `postgres.jsonl`, and `kills.jsonl`.
`python -m timebench.landing report FILE...` prints the tables. `objects-15m-cold8h` was replayed twice with equal counts; one
of them is kept. Two replays failed at first, because the store on the shared machine refused uploads, and were repeated.

## What it costs

Dollars per million rows, `few-late`, 1,000 rows/s. "8 h" is `compact-cold-after = 8h`, which avoids #66 for this stream.

| Way | Requests | Function | Both | Requests per batch | Rows written per row |
|---|--:|--:|--:|--:|--:|
| commit every 1 s, defaults, no midnight | 0.0508 | 0.0043 | 0.0552 | 13.6 | 12.8 |
| **commit every 5 s, defaults (today)** | 0.0285 | 0.0140 | 0.0425 | 112.1 | 3,602 |
| commit every 5 s, maintenance once an hour | 0.0091 | 0.0011 | 0.0102 | 15.9 | 22 |
| commit every 5 s, 8 h | 0.0107 | 0.0009 | 0.0116 | 14.3 | 6.8 |
| commit every 10 s, defaults | 0.0141 | 0.0073 | 0.0214 | 110.7 | 1,804 |
| commit every 60 s, defaults | 0.0023 | 0.0012 | 0.0035 | 109.6 | 304 |
| **commit every 60 s, 8 h** | 0.0009 | 0.0001 | 0.0010 | 15.2 | 5.4 |
| commit every 5 min, defaults | 0.0005 | 0.0003 | 0.0007 | 110.0 | 64 |
| landing table, every 5 s, moved after 1 min | 0.1112 | 0.0047 | 0.1158 | 207.2 | 305 |
| landing table, every 5 s, moved after 15 min | 0.0101 | 0.0011 | 0.0112 | 14.2 | 25 |
| landing table, every 5 s, moved after 1 h | 0.0096 | 0.0009 | 0.0105 | 12.9 | 10.2 |
| landing table, every 5 s, moved after 1 day | 0.0096 | 0.0009 | 0.0105 | 12.8 | 5.7 |
| landing table, every 5 s, 1 h, 8 h | 0.0096 | 0.0009 | 0.0105 | 12.8 | 6.2 |
| landing table without partitions or merges, 1 h | 0.0075 | 0.0009 | 0.0084 | 10.4 | 8.4 |
| landing table, every 60 s, moved after 1 h | 0.0009 | 0.0002 | 0.0010 | 15.1 | 9.2 |
| object every 5 s, moved after 1 min, 8 h | 0.0024 | 0.0014 | 0.0038 | 5.8 | 6.4 |
| object every 5 s, moved after 5 min, 8 h | 0.0014 | 0.0005 | 0.0018 | 2.8 | 5.6 |
| object every 5 s, moved after 15 min, defaults | 0.0013 | 0.0004 | 0.0016 | 2.8 | 24 |
| object every 5 s, moved after 15 min, 8 h | 0.0012 | 0.0003 | 0.0015 | 2.3 | 5.3 |
| object every 5 s, moved after 1 h, defaults | 0.0011 | 0.0003 | 0.0014 | 2.2 | 8.4 |
| object every 5 s, moved after 1 h, 8 h | 0.0011 | 0.0002 | 0.0014 | 2.1 | 4.4 |
| rolling object every 5 s, moved after 5 min, 8 h | 0.0013 | 0.0005 | 0.0018 | 1.9 | 5.6 |
| **rolling object every 5 s, moved after 15 min, 8 h** | 0.0011 | 0.0003 | 0.0014 | 1.4 | 5.3 |
| rolling object every 5 s, moved after 1 h, 8 h | 0.0010 | 0.0003 | 0.0013 | 1.2 | 4.4 |

- At 1,000 rows/s, a dollar per million rows is $86.40 a day. So today's way costs $3.67 a day, the cheapest commits
  every 5 s $0.88, and the objects $0.12.
- **The price follows the number of batches, not of rows.** For a stream with fewer rows, the cost per day stays about
  the same, and so do the differences.
- A machine that runs all the time (c8g.medium, one vCPU) costs $0.95 a day instead of the function.

**Other streams:**

| Stream | Way | Both | Rows written per row |
|---|---|--:|--:|
| `many-late`, 1,000 rows/s | commit every 5 s, 8 h | 0.01162 | 6.6 |
| `many-late`, 1,000 rows/s | commit every 60 s, defaults | 0.00374 | 302 |
| `many-late`, 1,000 rows/s | commit every 60 s, 8 h | 0.00101 | 5.3 |
| `many-late`, 1,000 rows/s | landing table, every 5 s, moved after 1 h | 0.01054 | 10.1 |
| `many-late`, 1,000 rows/s | object every 5 s, moved after 1 h, defaults | 0.00139 | 8.4 |
| `many-late`, 1,000 rows/s | rolling object every 5 s, moved after 15 min, 8 h | 0.00145 | 5.3 |
| `few-late`, 5,000 rows/s | commit every 60 s, 8 h | 0.00023 | 4.0 |
| `few-late`, 5,000 rows/s | landing table, every 5 s, moved after 1 h | 0.00215 | 5.2 |
| `few-late`, 5,000 rows/s | rolling object every 5 s, moved after 15 min, 8 h | 0.00033 | 4.0 |

## The three kinds of landing places

- **`landing`:** a second table. Rows move with one append, and the table is dropped. A commit is about 7 PUTs and a LIST
  wherever it goes.
- **`objects`:** a Parquet object per batch, and no commit: one PUT. The long-term table's batch number says which
  objects have been moved: it is written in the same commit as their rows.
- **`rolling`:** the same, but each object holds all rows of its minute so far, and in a second row group the newest row
  of every device since the last move or longer. Still one PUT. A reader needs one object per minute for the rows, and only the
  last object for the newest values. An object has 0.18 to 0.74 MB instead of 0.06: about 0.13 MB for the newest rows of
  10,000 devices, and 0.05 MB per batch.

## What a query takes

Milliseconds and, in brackets, requests to S3. The landing place and the table are read together. "New" is a process with
empty caches, "stays open" one that keeps what it has read.

| Way | Newest value of one device, new | Stays open | Newest value of all, new | Last hour of one device, new | A day of all, new |
|---|--:|--:|--:|--:|--:|
| **commit every 5 s, defaults (today)** | 41 (2) | 2 (0) | 41 (2) | 149 (26) | 8,055 (622) |
| commit every 5 s, maintenance once an hour | 57 (2) | 3 (0) | 49 (2) | 321 (492) | 8,201 (1,077) |
| commit every 60 s, defaults | 48 (2) | 2 (0) | 41 (2) | 147 (20) | 7,971 (593) |
| landing table, every 5 s, moved after 15 min | 64 (4) | 23 (2) | 74 (4) | 185 (38) | 4,697 (654) |
| landing table, every 5 s, moved after 1 h | 69 (4) | 20 (2) | 71 (4) | 134 (38) | 3,143 (621) |
| landing table, every 5 s, moved after 1 day | 70 (4) | 17 (2) | 69 (4) | 126 (36) | 2,479 (650) |
| object every 5 s, moved after 5 min, 8 h | 190 (60) | 88 (4) | 207 (60) | 284 (77) | 5,984 (631) |
| object every 5 s, moved after 15 min, 8 h | 283 (122) | 81 (4) | 304 (122) | 385 (130) | 5,430 (686) |
| object every 5 s, moved after 1 h, defaults | 951 (480) | 106 (5) | 971 (480) | 1,002 (486) | 6,153 (1,040) |
| rolling object every 5 s, moved after 5 min, 8 h | 101 (4) | 85 (4) | 110 (4) | 238 (26) | 5,951 (579) |
| **rolling object every 5 s, moved after 15 min, 8 h** | 121 (4) | 90 (4) | 120 (4) | 257 (22) | 5,348 (576) |
| rolling object every 5 s, moved after 1 h, 8 h | 152 (4) | 93 (4) | 160 (4) | 329 (47) | 5,576 (616) |

- An append takes 0.16 s in the median with a commit, and 0.03 to 0.05 s as one PUT.
- **The newest values from a view over both tables** take 6.8 to 7.7 s for all devices, not 0.07 s: the last-value index isn't used
  through a `UNION ALL`. The numbers above ask each table by itself. The engine has to do that
  ([#610](https://github.com/polythings/timelake/issues/610)).
- `landing-1d` and `landing-1h` alone, without the landing place, aren't in the table: they answer without the newest rows.

## Crashes

`kills` stops the writer and the move and starts them again. Every row has a number, a reader looks meanwhile, and in the
end every row must be there exactly once, also in the files. Some batches are sent twice. The store is an S3 server in memory.

| | Stopped at each request | Stopped at random | Reads meanwhile | Wrong |
|---|--:|--:|--:|--:|
| Landing tables | 260 | 63 | 510 | 0 |
| Objects | 74 | 80 | 810 | 0 |
| Rolling objects | 58 | 134 | 936 | 0 |

"At each request" stops the move at its first request, its second, and so on, once before the request is served, and once
after it without an answer. For the rolling objects, the newest rows were compared as well.

**The first version of the rolling objects failed:** a batch was sent again after its rows had been moved, and the writer
stopped, because the object before it was gone. Such a batch is left out now, and a test does the same.

## A row that is in both places

- **The same batch, sent again:** never counted twice. It takes the same object, or it is behind the seam.
- **The same reading in another batch,** when a device sends it again: the prototype counts it twice until the move. Three
  copies in objects and one in the table gave 160 rows instead of 40, and 40 after the move. An engine has to put the
  landed rows through the same merge as the files.
- **Rollups** know what is committed. Their newest buckets lack the landed rows, and older ones lack those that came late.
  Not built and not measured here.

## The shared cache

A read-through cache in front of S3 (`tools/s3proxy -cache-mib 3072`), for data files and manifests, which never change.
Table with an append every 60 s, a new process each time, in ms:

| Query | Empty caches | Warm local disk | Shared cache | A process that stays open |
|---|--:|--:|--:|--:|
| Newest value of one device | 48 | 37 | 41 | 2 |
| Last hour of one device | 147 | 55 | 54 | 7 |
| A day of all devices, 600 MB | 7,971 | 2,411 | 2,580 | 7,660 |
| Hourly average of a day | 7,576 | 2,261 | 2,423 | 7,494 |

- **The cache ran on the reader's own machine,** with 0.5 ms added to each hit. A network between them wasn't measured. The
  day needs 600 MB: at 10 Gbit/s that is another 0.5 s if nothing else limits it (computed).
- **A process that stays open gains nothing for a day:** its cache in memory has 256 MiB by default, and the day has 600 MB.
- **It hardly saves money.** The 593 GETs of a day's scan cost $0.0002. A machine for the cache costs $0.95 a day, as much as
  4,000 such scans.

## Rows in PostgreSQL instead of objects

[`landing_postgres.py`](../../../timebench/landing_postgres.py) writes the same stream into PostgreSQL 18.7, a transaction per
batch, and moves it into the same table with the same kind of commit. Same machine type, S3, and queries as above, 4 minutes,
10 rounds, about 8 minutes of rows in the database, one move in the middle. **The database ran on the writer's machine,** so
no network is in the times. ms:

| | Rolling object every 5 s | PostgreSQL, every 5 s | PostgreSQL, every 1 s |
|---|--:|--:|--:|
| Store a batch, median | 50 | 39 | 12 |
| Newest value of one device, new process | 121 | 69 | 66 |
| Newest value of one device, stays open | 90 | 44 | 39 |
| Newest value of all, new process | 120 | 337 | 335 |
| Last hour of one device, new process | 257 | 173 | 176 |
| A day of all devices, new process | 5,348 | 5,139 | 5,162 |

- **Every row was counted once** in 24 checks beside the writer and the move, and after them. No kills were tried here.
- **Price a day (computed):** the smallest managed PostgreSQL (db.t4g.micro with 20 GB, list price of us-east-2 on 2026-12-26) is
  $0.46, or $0.92 with a standby in another zone. The objects' PUTs cost $0.09 a day for a batch every 5 s, and $0.43 for one
  every second. So for one table and 5 s, the objects are cheaper. A database pays for a batch every second or more often, or for
  about five to ten tables that share it.
- **It is a small load:** 0.05 of a CPU core with all the queries, and 94 MB of write-ahead log for 240,000 rows.
- The newest values of all devices are slow because the query sorts all landed rows. A table with one row per device would
  help. Not tried.

## Beside DuckLake, which keeps small inserts in its catalog

Measured by `timebench run small-inserts` on the same type of machine, 10 rows per commit, one run each, so preliminary.
DuckLake 8 ms (PostgreSQL) and 13 ms (DuckDB file) per commit, Timelake 79 ms, medians. DuckLake's catalog was on the
writer's own machine, without a network in between. If that machine is lost, so are the catalog and the rows that aren't in S3 yet. A landed
object is one PUT (33 to 50 ms, for 5,000 rows, another harness), needs no server, and is in S3 when the call returns. A
PostgreSQL server on another machine, or with a replica, wasn't measured.

## What this can't show

- One run per replay, on a machine that others used: counts are exact, CPU times are rough. The queries have few rounds.
- One kind of data, and 10,000 devices. The newest rows of a million devices would be about 13 MB per object (computed):
  too much for every 5 s.
- One writer. Several need a folder and a number each. Not tried.
- S3 Express One Zone, other clouds, and a cache on another machine.
