# All data of one customer

Runs of `timebench export` ([how it works](../../README.md#all-data-of-one-customer), [#612](https://github.com/polythings/timelake/issues/612)).
Each run has a file, and `-load` the run that made its tables. All are kept, also those that failed:

- 26 December 2026, 04:36 to 05:50 UTC: the three layouts for the first time, engine from main b42378466.
- 05:51 to 05:55: the layout `customer` with other sizes of the block cache ([#636](https://github.com/polythings/timelake/issues/636)).
- 08:02 to 09:02: the three layouts again, with counted appends and drops, engine from main 4518afadc. The numbers below are
  from these.
- 08:25: the layout `tables` didn't load: S3 asked for fewer requests while the files of the run before were deleted.
- 08:28: ClickHouse. Its `needed_bytes` are wrong: they took the replaced parts away twice. 09:37: the same with the fix.
- 09:02: Parquet files, plain Iceberg, and Lance. Lance's maintenance ended with an error: the sort for its index had too
  little memory with Lance's own limit, so nothing was exported from it. 12:58: Lance again, with 4 GiB for sorts.
- 13:06 to 13:26: Timelake's two shared layouts for the third time, engine from main f9f689b15.
- 13:39: QuestDB. TimescaleDB and InfluxDB follow.

**Timelake's three layouts** (c8gd.2xlarge, S3, 105.12 million rows; medians of three exports, every file right)

| Customer | Format | Customer first in the key: Timelake / DuckDB | Customer an ordinary column: Timelake / DuckDB | A table per customer: Timelake / DuckDB |
|---|---|--:|--:|--:|
| small (210,240 rows) | Parquet | 1.00 / 0.55 s | 1.10 / 0.57 s | 0.21 / 0.22 s |
| small | CSV | 2.00 / 0.78 s | 1.37 / 0.78 s | 0.41 / 0.42 s |
| middle (420,480 rows) | Parquet | 1.03 / 0.57 s | 1.82 / 0.59 s | 0.19 / 0.22 s |
| middle | CSV | 1.12 / 0.74 s | 1.31 / 0.83 s | 0.41 / 0.48 s |
| largest (21,024,000 rows) | Parquet | 1.51 / 1.51 s | 1.72 / 1.55 s | 1.05 / 1.66 s |
| largest | CSV | 2.75 / 2.26 s | 3.53 / 2.44 s | 2.37 / 3.04 s |

- **With one table for all customers, Timelake is slower than DuckDB on the same tables in 11 of 12 cases, by up to 3.1 times, and as fast in one.** In the first and the third run of the same cases it was slower in all 12. For the largest customer it takes 46% to 61% of DuckDB's memory.
- With one table for all, both read the whole table even for the small customer, who needs 0.9 MB: DuckDB 448 MB, Timelake 575 to 608 MB in about 2.6 times as many requests. The extra bytes are blocks that the block cache dropped and fetched again (#636). That isn't what makes Timelake slower: with a larger cache, or none, the times stay about the same, and the cause isn't known yet.
- Of Timelake's exports to Parquet out of the shared table, 26 of 72 took 0.7 to 1.0 s longer than the quickest of the same three, with the same requests. That happened only with the block cache's default blocks of 1 MiB, in none of 36 with smaller blocks or without the cache ([#671](https://github.com/polythings/timelake/issues/671)). DuckDB has no such runs. So a median here can have that second in it or not.
- With a table per customer, each reads only what the customer has.

**What each layout costs** (Timelake)

| | Customer first in the key | Customer an ordinary column | A table per customer |
|---|--:|--:|--:|
| Loading the year | 21 s | 17 s | 604 s |
| Objects after it | 680 | 680 | 21,301 |
| In the bucket after maintenance (the tables' current data) | 459 MB (448) | 459 MB (448) | 967 MB (452) |
| Appending one reading of all devices (24 measured) | 0.09 s, 14 requests | 0.09 s, 14 requests | 9.5 s, 1,647 requests |
| Requests per day, a reading every 10 minutes | 2,022 | 2,016 | 237,204 |
| Their price for 30 days | $0.21 | $0.21 | $24.31 |
| Latest value of one device of a customer, no export running (median) | 1.4 ms | 82 ms | 5.8 ms |
| Exporting the small customer reads | 582 to 585 MB | 575 to 591 MB | 1.1 MB |
| Deleting a customer | not built yet | not built yet | a drop: 3.7 to 3.8 s, 431 to 439 requests |

The requests per day and the price are calculated from the 24 measured appends. The benchmark appends to the 100 tables one after another; the 9.5 s would be shorter with several writers, the requests wouldn't be fewer.

**When a table per customer pays off**
- **Not by the price of exports.** An export out of the shared table costs about $0.0004 in requests. The 100 tables cost $24 more every 30 days at this rate.
- The extra cost comes from the number of commits: one per customer and append, instead of one. It falls with fewer, larger appends: by calculation, to about $4 for 30 days with one an hour.
- It pays off if customers are exported or deleted often enough that a second or the whole table read each time matters, or if they have to be apart anyway: each in its own directory, with its own retention or access.
- **A drop deletes all data of the customer's table and its rollup.** A marker and a version hint of each stay, so the table's name does too. A name that tells who the customer is stays in the bucket with it. Its time comes from the number of tables in the lake, not from the customer's size (#353).
- What deleting one customer out of a shared table costs isn't known before it's built. In both shared layouts the customer has rows in every one of the 365 day files.

**The other systems** (one table for all customers; the same machine, medians of three, every file right)

| System | Tables | Small: Parquet / CSV | Middle: Parquet / CSV | Largest: Parquet / CSV | Peak memory, largest | Table on storage |
|---|---|--:|--:|--:|--:|--:|
| ClickHouse | its own, local disk | 0.21 / 0.29 s | 0.24 / 0.31 s | 0.83 / 2.13 s | 193 / 873 MB, without the server | 1,474 MB |
| QuestDB | its own, local disk | 0.29 / 0.44 s | 0.36 / 0.49 s | 6.85 / 12.69 s | 169 / 190 MB, without the server | 7,871 MB |
| DuckDB on Timelake's tables | S3 | 0.55 / 0.78 s | 0.57 / 0.74 s | 1.51 / 2.26 s | 1,586 / 2,011 MB | 448 MB |
| Parquet files, read by DuckDB | S3 | 0.71 / 0.97 s | 0.97 / 0.97 s | 1.86 / 2.63 s | 1,271 / 1,774 MB | 470 MB |
| **Timelake** | S3 | 1.00 / 2.00 s | 1.03 / 1.12 s | 1.51 / 2.75 s | 728 / 982 MB | 448 MB |
| Plain Iceberg, read by DuckDB | S3 | 2.28 / 2.24 s | 2.03 / 2.41 s | 3.03 / 3.89 s | 1,641 / 2,189 MB | 447 MB |
| Lance, read by DuckDB | S3 | 2.42 / 2.57 s | 2.46 / 2.51 s | 11.80 / 12.87 s | 8,252 / 8,389 MB | 3,743 MB |

- **ClickHouse is the fastest in all six cases,** though only just for the largest customer as CSV. It and QuestDB read from the disk of the same machine, and their servers were running already. The lakes read from S3 in a new process for each export. So this compares how one would use each, not only the engines.
- For the small customer, the lakes read as much as their whole table and more: DuckDB 448 MB of Timelake's, 450 MB of plain Iceberg, 470 MB of Parquet, and 2,744 MB of Lance; Timelake itself 582 to 585 MB. What the servers read isn't measured.
- Lance's table takes about eight times the space of Timelake's.
- The time that loading and maintenance took is in the raw files. Plain Iceberg's maintenance by PyIceberg took 757 s.
