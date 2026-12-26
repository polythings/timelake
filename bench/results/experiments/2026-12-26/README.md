# Experiments of 2026-12-26: TypeScript writers on S3 (#585), and values as whole numbers (#608, #55, #609)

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

## Sensor values and counters as whole numbers (#608, #55, #609)

A value such as 21.57 can be stored as a `double`, or as a whole number of hundredths, a `decimal(p,s)` of up to 18
digits. Parquet has delta encoding for whole numbers: the difference of each value to the one before. Is that smaller and
faster than a dictionary, which every column but the time has had until now?

**Machine and method:** c8gd.2xlarge (8 cores, 16 GB) that did nothing else, release build at `165f9122`. Each column is
sorted as Timelake sorts it and written alone by Timelake's own writer: ZSTD 3, pages of 20,000 rows, row groups of
1,048,576 rows. Bytes are those of the column chunks for each value. Times are the best of five reads with one thread,
nanoseconds for each value until it is a `double`.

**The data:** TSBS IoT (1.5 million rows), TSBS DevOps (864,000), and the industrial benchmark, IIoT (3.7 million), one
day of each, and appends of five minutes. Three sets are made up: `meters`, counters of energy; `repeats`, 200 series of
300 levels with 2 decimals, once with a level that holds for 12 readings on average, once with any level at any time;
and `calibrated`, below. Runs: `runs/encodings.jsonl`.

### Values that have few decimals

Every value column of the benchmarks has 0 to 5 decimals: TSBS DevOps 0; TSBS IoT 0 or 1, and 5 for the coordinates;
IIoT 3 (11% of its values fit into 2). Bytes for each value, and nanoseconds to read it, as the mean of all columns:

| Data | `double`, as now | `double`, byte-stream-split | decimal, dictionary | decimal, delta | decimal, the smaller of both |
|---|---:|---:|---:|---:|---:|
| TSBS DevOps | 0.80 (1.8) | 0.58 (5.3) | 0.80 (2.3) | 0.36 (2.1) | 0.36 (2.1) |
| TSBS IoT, readings | 2.36 (3.8) | 2.39 (7.0) | 1.51 (5.8) | 0.92 (3.9) | 0.92 (3.9) |
| TSBS IoT, diagnostics | 0.68 (3.1) | 0.70 (6.2) | 0.68 (3.7) | 0.75 (4.1) | 0.68 (3.7) |
| IIoT | 1.88 (3.5) | 5.83 (7.1) | 1.81 (4.2) | 1.31 (2.1) | 1.31 (2.1) |
| IIoT, five minutes | 3.05 (5.9) | 6.11 (7.4) | 2.55 (6.3) | 2.38 (2.5) | 2.38 (2.5) |
| meters | 1.30 (6.6) | 0.81 (5.1) | 1.47 (10.1) | 0.36 (2.1) | 0.36 (2.1) |
| repeats, levels that hold | 0.29 (2.7) | 0.44 (4.6) | 0.29 (3.6) | 0.24 (3.3) | 0.24 (3.3) |
| repeats, any level | 1.57 (2.0) | 2.28 (7.0) | 1.57 (2.9) | 1.63 (2.1) | 1.57 (2.9) |

- The first measurement in #608, with made-up data, had delta at a half to a third of the dictionary. On the benchmarks'
  data it is less: 28% smaller for IIoT, 7% in small appends of it, and larger for the diagnostics.
- A dictionary that falls back to delta instead of plain numbers changes little: most columns never outgrow the
  dictionary. Byte-stream-split of decimals is smaller in small appends (1.44 instead of 2.38 for IIoT), but takes twice
  as long to read, and compaction soon writes these rows again.
- Encoding both ways and keeping the smaller one costs 36 ns for each IIoT value instead of 25.
- ALP, outside of a file and with ZSTD, is between the two: 1.70 for IIoT, 0.74 for DevOps, 1.54 for TSBS IoT.

### Whole numbers that aren't measurements

Columns made for the rows of IIoT. Bytes for each value. Runs: `runs/integers.jsonl`.

| Column | Dictionary, as now | Delta | The smaller of both |
|---|---:|---:|---:|
| a number that counts up in each series | 1.912 | 0.004 | 0.004 |
| the time a reading was received | 3.675 | 2.717 | 2.717 |
| ids of 64 random bits, 200 different ones | 1.004 | 8.057 | 1.004 |
| ids of 64 random bits, all different | 8.281 | 8.057 | 8.057 |
| a state of 0 to 5 | 0.319 | 0.406 | 0.319 |
| a quality code, nearly always the same | 0.009 | 0.022 | 0.009 |

Neither is good for all: delta alone makes the 200 ids eight times as large, and a dictionary alone makes the counter 480
times as large.

### Queries

14.8 million rows of IIoT in one file, local disk, milliseconds, median, first with Timelake and then with DuckDB
(which reads the Parquet file). Runs: `runs/queries.jsonl`, with two more columns.

| Query | `double` | decimal, dictionary | decimal, delta |
|---|---:|---:|---:|
| Size of the column | 54.9 MB | 52.8 MB | 39.0 MB |
| `sum` | 10.8, 24.9 | 15.0, 26.2 | 8.1, 16.8 |
| `avg` | 12.5, 27.9 | 12.0, 29.1 | 9.1, 17.0 |
| `min`, `max` | 15.7, 45.0 | 17.6, 28.5 | 12.8, 14.6 |
| filter that keeps 1% | 7.2, 12.3 | 7.9, 12.2 | 5.5, 7.2 |
| one series | 3.8, 5.2 | 3.9, 6.4 | 2.9, 5.8 |
| `avg`, `min`, `max` by hour, as a rollup computes them | 79.4, 268 | 79.3, 247 | 73.1, 228 |
| last value of each series | 50.5, 65.2 | 51.0, 68.5 | 46.2, 54.3 |
| `lag` | 411, 628 | 438, 639 | 443, 629 |
| `time_weighted_mean` (Timelake only) | 85.3 | 93.4 | 85.6 |
| `rolling_mean` (Timelake only) | 403 | 428 | 421 |
| `stddev` | 24.5, 68.3 | 33.1, 84.3 | 29.3, 70.1 |
| `quantile` | 40.0, 265 | 49.1, 267 | 43.6, 254 |

Functions that compute with a `double` convert each decimal first, which costs up to 5 ms here. None of the functions that
were tried refuses a decimal. `sum` of decimals is exact, and `avg` has 4 digits more than the column.

### Values with a calibration

Many sensors send whole numbers, and a program multiplies them and adds an offset. The result is a full `double`. Few of
these are exact decimals, so without rounding there is nothing to store as whole numbers. But a series often has few
different values, and a dictionary stores those well.

`calibrated` is made up like that: 200 series of 21,000 readings, 1 to 1,000 levels, each series with its own factor of
0.001 to 0.1 and its own offset. `walk`: a level holds for a few readings and moves by up to 2. `noise`: the levels scatter
around a slow wave. Bytes for each value. Runs: `runs/calibrated.jsonl` (its times are of a machine that was busy).

| Rounded to | walk: `double`, dictionary | decimal, dictionary | decimal, delta | noise: `double`, dictionary | decimal, dictionary | decimal, delta |
|---|---:|---:|---:|---:|---:|---:|
| not rounded | 0.40 | | | 1.07 | | |
| 4 decimals | 0.39 | 0.38 | 0.33 | 1.05 | 1.04 | 1.30 |
| 3 decimals | 0.39 | 0.38 | 0.28 | 1.05 | 1.04 | 0.99 |
| 2 decimals | 0.30 | 0.30 | 0.19 | 0.87 | 0.86 | 0.65 |
| 1 decimal | 0.11 | 0.11 | 0.07 | 0.47 | 0.47 | 0.31 |

- A `double` that is only rounded gains 2% until the rounding merges levels, and that loses readings: a factor of 0.001
  needs 3 decimals. As whole numbers, 3 decimals take 30% less for `walk` and 7% less for `noise`.
- A precision for each series instead of the finest one for all: 0.86 instead of 0.89 bytes for IIoT, 3% less.

**Fewer series in a row group,** without rounding and with the same encoding:

| Series in a row group | walk | noise |
|---|---:|---:|
| 1 (21,000 rows) | 0.34 | 0.79 |
| 4 | 0.37 | 0.91 |
| 8 | 0.39 | 0.97 |
| 16 | 0.41 | 1.01 |
| 50 (1,048,576 rows, as now) | 0.40 | 1.07 |

These are sizes of the whole file. A dictionary for fewer series is smaller, so its numbers take fewer bits: 15% to 26%
less with one series in each row group. It costs more row groups to plan and read, which isn't measured yet.

### Appends and merges: both ways, everywhere

Files of small appends are merged soon. Is it worth it to encode their whole numbers twice, too, or is a dictionary enough
until the merge?

**Method:** the same machine, release build at `e1937f061`, local disk, no store. Made-up tables of up to 1,000 series with
1 or 8 `decimal(18,2)` columns that walk by up to 0.40. Ten appends, then a merge of their files, four rounds with the
settings in turns. Median milliseconds for an append and for the merge, and the size of the ten files. Runs:
`runs/appends.jsonl`.

| Columns, rows in an append | dictionary | delta | both, as chosen |
|---|---:|---:|---:|
| 1, 1,000 | 1.3, 3.6, 47 kB | 1.2, 3.6, 35 kB | 1.3, 3.9, 35 kB |
| 1, 10,000 | 2.2, 11, 277 kB | 2.1, 11, 189 kB | 2.4, 12, 189 kB |
| 1, 100,000 | 5.7, 43, 1.8 MB | 5.1, 41, 1.2 MB | 7.9, 56, 1.2 MB |
| 1, 1,000,000 | 40, 362, 16.7 MB | 35, 308, 9.7 MB | 51, 486, 9.7 MB |
| 8, 1,000 | 1.8, 5.4, 244 kB | 1.8, 4.8, 148 kB | 2.0, 5.3, 148 kB |
| 8, 10,000 | 3.3, 18, 1.9 MB | 3.1, 14, 1.2 MB | 3.8, 20, 1.2 MB |
| 8, 100,000 | 9.1, 82, 13.7 MB | 7.4, 68, 8.7 MB | 10.6, 100, 8.7 MB |
| 8, 1,000,000 | 58, 711, 132.2 MB | 49, 633, 75.8 MB | 73, 947, 75.8 MB |

**Decision:** both ways in appends as well as in merges. Next to a dictionary alone, that takes up to 0.5 ms more for an
append of 10,000 rows, and 11 to 15 ms more for a million. The files are 26% to 43% smaller, 0.7 to 5.6 MB for each append
of a million rows, which has to be uploaded and read until the merge. Merges take up to 34% longer.

**Rejected:** a dictionary only, until the merge: it saves less time than the larger files are likely to cost on object
storage. Delta only in appends: the fastest and as small here, but 200 different ids of 64 bits take eight times the bytes.
`integer-encoding` chooses either for a table that wants it. **How sure:** this data suits delta, and columns with few
different values gain nothing for the same time. The upload wasn't measured. **What would change it:** an append on object
storage that is faster with the larger files.

### ALP in Parquet (#74): put off

ALP stores doubles that are short decimals as whole numbers, and keeps the exact bits. arrow-rs 60 can write and read it.
Timelake is on an older version.

**Method:** a program on arrow and parquet 60.3, same machine and columns as above, one file for each column: ZSTD 3 (or
none), pages of 20,000 rows, row groups of 1,048,576. Every file was read back and compared bit by bit. Times are the
best of seven reads with one thread. Decimals are read as `Decimal128`, not converted to a `double`. The filter keeps the
largest 1% of the values. Numbers are the mean of a set's columns: bytes for each value, nanoseconds to decode, and
nanoseconds to read with the filter. Runs: `runs/alp.jsonl`, with byte-stream-split, too.

| Data | `double`, as now | ALP, ZSTD | ALP alone | decimal, delta |
|---|---:|---:|---:|---:|
| TSBS DevOps | 0.80, 1.8, 3.3 | 0.69, 1.5, 2.8 | 0.76, 0.6, 1.2 | 0.36, 2.1, 4.1 |
| TSBS IoT, readings | 2.36, 3.9, 4.7 | 1.30, 2.9, 3.4 | 1.32, 2.5, 2.8 | 0.92, 3.7, 4.7 |
| TSBS IoT, diagnostics | 0.68, 3.1, 4.4 | 0.69, 3.2, 4.4 | 0.90, 2.7, 3.6 | 0.75, 4.0, 6.3 |
| IIoT | 1.90, 3.5, 5.3 | 1.98, 2.9, 4.4 | 2.47, 0.9, 1.4 | 1.31, 1.7, 2.9 |
| meters | 1.30, 6.6, 7.9 | 1.92, 2.9, 3.3 | 2.55, 0.9, 1.1 | 0.36, 2.0, 2.8 |
| repeats, both | 0.93, 2.4, 3.3 | 0.81, 1.8, 2.6 | 1.26, 0.7, 1.2 | 0.93, 2.3, 3.7 |
| calibrated, walk | 0.40, 3.4 | 0.75, 5.5 | 8.55, 1.5 | |
| calibrated, noise | 1.07, 2.5 | 1.73, 8.8 | 7.40, 1.3 | |

- For values that are decimals, a `decimal` column is smaller than ALP, in all sets but the diagnostics and `repeats`.
- ALP helps where a column has short decimals that nobody declared: 45% smaller for the TSBS IoT readings. For IIoT, the
  diagnostics, and `meters` it is larger than the dictionary of today.
- Values with a calibration get larger, 62% to 86% with ZSTD. So it could only ever be a choice for each column chunk.
- ALP without ZSTD decodes up to four times as fast as today's encoding.

**Decision:** not now. The version of arrow-rs that Timelake is on can't write it, and DuckDB can't read it, so a table
with it would be closed to a tool that Timelake promises to work with. **What would change that:** Timelake on arrow-rs 60
and a DuckDB release that reads ALP. Then measure a third way in the choice for each chunk of a `double` column, on
decoding time as well as size. **How sure:** the sizes are exact. The times are of one machine and one thread, without
object storage.

### Row groups with fewer series (#635): rejected

A dictionary for fewer series is smaller, so smaller row groups make full doubles smaller. What do they cost?

**Method:** made-up tables like `calibrated`: a time, a device, `walk` and `noise` as doubles, a counter, and a state, in one
file for a day. Release build at `e1937f061`. Queries read without a cache.

**On S3** (us-east-2, from a c8gd.2xlarge in the region): 24 rounds with the sizes in turns, a new `Lake` for each query.
Median milliseconds, requests, and MB read of `noise`. Runs: `runs/row-groups-s3.jsonl`, with p90, all columns of one
series, and one hour of all.

| Table | Rows in a row group | File | 1 series | 10 series | 100 series | all series |
|---|---:|---:|---:|---:|---:|---:|
| 200 series of 21,000 | 1M, as now | 10.4 MB | 67, 3, 1.1 | 157, 6, 5.1 | 189, 7, 6.9 | 197, 7, 5.1 |
| | 512k | 10.1 MB | 67, 3, 0.5 | 213, 8, 4.0 | 303, 11, 6.6 | 303, 11, 4.7 |
| | 256k | 10.0 MB | 68, 3, 0.3 | 254, 10, 2.4 | 489, 19, 6.4 | 497, 19, 4.7 |
| | 128k | 9.8 MB | 62, 3, 0.2 | 304, 12, 1.5 | 871, 35, 6.0 | 896, 35, 4.5 |
| 2,000 of 10,500 | 1M, as now | 55.4 MB | 69, 3, 1.2 | 90, 11, 10.0 | 108, 22, 33.2 | 104, 23, 27.3 |
| | 512k | 54.4 MB | 64, 3, 0.8 | 88, 11, 5.7 | 119, 39, 27.8 | 122, 43, 26.8 |
| | 256k | 53.1 MB | 64, 3, 0.5 | 100, 11, 3.2 | 143, 62, 20.7 | 152, 83, 25.0 |
| | 128k | 52.6 MB | 65, 3, 0.3 | 111, 12, 1.8 | 182, 83, 13.7 | 215, 163, 25.0 |
| 100,000 of 210 | 1M, as now | 139.8 MB | 109, 5, 4.0 | 126, 23, 14.2 | 148, 52, 53.0 | 156, 24, 84.2 |
| | 512k | 124.9 MB | 109, 4, 4.4 | 132, 12, 18.8 | 177, 40, 76.3 | 170, 44, 65.5 |
| | 256k | 120.9 MB | 106, 4, 3.5 | 136, 12, 10.6 | 187, 61, 56.6 | 194, 84, 63.6 |
| | 128k | 123.1 MB | 104, 4, 3.0 | 139, 13, 6.9 | 223, 79, 37.8 | 259, 164, 65.8 |

- With 256k rows, one series reads 12% to 71% less, but takes from 7% less to 1% more time, at most 5 ms: the requests
  decide, and there are about as many.
- All series take 9% to 17% longer with 512k rows, and 24% to 46% with 256k, in the two larger tables.
- The table of 200 series loses more, since its file is under 10 MiB. Such a file isn't split over partitions, so its
  row groups are read one after another. That is a fault of its own
  ([#675](https://github.com/polythings/timelake/issues/675)).

**One, 4, and 16 series in a row group,** on an S3 emulator, for the sizes only. Runs: `runs/row-groups.jsonl`, with footers,
requests, and merges for 200, 2,000, 20,000, and 100,000 series. The file of 200 series shrinks by 15% with one series in
each group, and by 10% with 4. A query for all of them then sends 202 or 52 requests instead of 7. With 2,000 series, one
in each group makes the footer 1.7 MB, the file larger than with 4, and the merge 18 instead of 0.9 seconds.

**Neighbouring chunks of a column side by side,** in 256k groups, four at a time: arrow-rs writes a row group's columns one
after another, so this was computed from the chunk sizes of real files, with gaps of up to 1 MiB read along. Runs:
`runs/row-groups-layout.jsonl`. A query for all series would need 5 requests instead of 17, as with 1M rows now. One series
with all columns would need 3 or 4 instead of 1. It takes a Parquet writer of our own, and a reader that joins ranges of
several row groups.

**Decision:** row groups stay at 1,048,576 rows, and no automatic choice. **Rejected:** fewer series in a row group, since
files get only 4% to 14% smaller with 256k rows, a query for one series gains 5 ms at most, and scans of all series get
slower. Chunks side
by side, since they only repair what smaller groups cost, and those bring nothing measurable. `row-group-rows` remains for a
table that is only ever read by single series. **How sure:** the order of the sizes was the same in all tables. One file a
day, one machine, and queries one at a time: many at once, where bytes count for more, weren't measured. **What would change
it:** a workload that is limited by the bytes that it reads, not by its requests.

### Decisions

1. Whole numbers, decimals of up to 18 digits, and times other than the time column are encoded both ways, and each column
   chunk keeps the smaller one: setting `integer-encoding`, `dictionary-or-delta` by default.
2. `double` columns stay as they are. Decimals are for values that are decimals, and for exact sums. They aren't smaller in
   general.
3. Declared rounding (#609) is a `decimal` column that rounds what it gets, not a `double` that is rounded before it is
   stored. It is off unless declared. There is no precision for each series: 3% isn't worth it.
4. Row groups stay at 1,048,576 rows. Fewer series in each make files smaller, but cost scans more than they save.
