---
number: 43
title: Customers share a table, with the customer first in the series key
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [5, 18, 35]
issues: [612]
---

# 43. Customers share a table, with the customer first in the series key

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [5](../0005-file-layout.md), [18](../0018-gdpr-erasure.md), [35](../0035-multitenancy.md)

## Question

A company keeps the data of many customers. Do they share a table, and where does the customer go in it, or does each get a
table? It decides what every append costs, how fast one customer's data is read, and how it's exported and deleted.

## Options

- **One table, the customer first in the series key:** each file has the customers' rows one after the other.
- **One table, the customer an ordinary column:** rows are sorted by device.
- **A table per customer.**
- **One table, partitioned by customer:** not measured. Timelake partitions by time only.

## Measurements

**Setup:** 2026-12-26, engine at main 4518afadc, c8gd.2xlarge in the bucket's region, S3. 100 customers with 2,000 devices, the largest with a
fifth of them; a reading of each device every 10 minutes for a year, 105.12 million rows; partitions of a day, and of a
month where each customer has a table; one rollup for each table; compacted.
Times of exports are medians of three, each in a new process, while appends and queries went on; appends are the median of 24.

| | Customer first in the key | Customer an ordinary column | A table per customer |
|---|---:|---:|---:|
| Loading the year | 21 s | 17 s | 604 s |
| Objects after loading | 680 | 680 | 21,301 |
| Data after compaction | 448 MB | 448 MB | 452 MB |
| Appending one reading of all devices | 0.09 s | 0.09 s | 9.5 s |
| Requests for it | 14 | 14 | 1,647 |
| Price of the requests for 30 days (calculated) | $0.21 | $0.21 | $24.31 |
| Latest value of one device of a customer | 1.4 ms | 82 ms | 5.8 ms |
| Exporting a small customer (210,240 rows) to Parquet | 1.00 s | 1.10 s | 0.21 s |
| Bytes read for it | 582 to 585 MB | 575 to 591 MB | 1.1 MB |
| Exporting the largest customer (21 million rows) to Parquet | 1.51 s | 1.72 s | 1.05 s |
| Deleting a customer | not built | not built | a drop: 3.7 to 3.8 s, 431 to 439 requests |

**Raw results:** [`bench/results/exports/`](../../bench/results/exports/README.md), with the exports to CSV and by DuckDB.

**To repeat it:** `timebench run tenants` and then `timebench export --appends 24` (with `--drop` for `tables`), both with `--param layout=customer`, `device`, or
`tables` ([how](../../bench/README.md#all-data-of-one-customer)).

**What an export of the small customer reads** (added on 2026-12-26, engine at main 9dc3d632b, counted by a store in memory, no times):

| Block cache | Customer first in the key | Customer an ordinary column |
|---|---:|---:|
| Blocks of 1 MiB, the default | 483 MB | 477 MB |
| Blocks of 16 KiB | 189 MB | 463 MB |
| Blocks of 16 KiB, footers read with 64 instead of 512 KiB | 102 MB | 449 MB |

So the order in the files saves an export nothing with the default blocks, and 2.4 times the bytes with small ones. A gain in time isn't shown: on S3, exports that
read 102 MB took as long as those that read 461 MB ([times](../../bench/results/exports/README.md)). Requests cost the same whatever they return, so within a region the
order doesn't make exports cheaper either. The decision rests on the latest values and on appends, not on exports.

## Decision

Customers share a table, and the customer comes first in the series key. Appends then cost the same for one customer as for a hundred, while a
table for each multiplies commits, and with them requests, by the number of customers. The customer as an ordinary column gains
little when loading, and reading one device's latest value takes far longer. A table per customer is right where customers are exported or deleted
often, or have to be apart: with their own retention, access, or region. Its names then mustn't tell who the customer is, since they stay in
the bucket after a drop ([spec 18](../0018-gdpr-erasure.md)).

## How sure we are

Medium. The number of commits and requests follows from how appends work, and the differences are far above the noise. The times are
from one machine, one size, and one kind of data.

## What the measurements can't show

- What deleting one customer out of a shared table costs: it isn't built. In both shared layouts, the customer has rows in every one of the
  365 day files.
- Other numbers of customers, and tables large enough that the shared one has many files for each day. A file's statistics could then rule out
  whole files for a customer that is first in the key.
- Fewer, larger appends: the price of a table per customer falls with their number, by calculation to about $4 for 30 days with one an hour.
- Several writers: the benchmark appends to the 100 tables one after another. In parallel it would take less time, with as many requests.

## What would change our mind

- Deletes in a shared table ([#612](https://github.com/polythings/timelake/issues/612) has the benchmark for them) that take much longer than a drop,
  for companies that have to delete often.
- Partitions by customer, which would give exports and deletes files of their own without a commit for each customer.
- Commits over several tables at once, which would take away most of the extra requests.
