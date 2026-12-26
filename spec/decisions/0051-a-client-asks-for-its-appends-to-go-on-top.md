---
number: 51
title: The catalog puts an append on top of others only if its client asks for it
status: accepted
decided: 2026-12-26
confidence: high
raw-data: all
specs: [32]
issues: [129]
---

# 51. The catalog puts an append on top of others only if its client asks for it

**Accepted** · decided 2026-12-26 · confidence: high · raw data: in the repository · specs: [32](../0032-rest-catalog.md)

## Question

The REST catalog can put an append on top of what others committed first, so that its client doesn't have to load the
table and try again ([spec 32](../0032-rest-catalog.md)). For whose appends should it do that? If it does so for one
that only makes sense on top of the snapshot it was made of, the table has wrong rows, and nobody is told.

## Options

- **Those of clients that say so, with a header:** `Timelake-Rebase-Appends: true`, which isn't part of the Iceberg REST
  API. The catalog's flag `--rebase-appends` is `asked` by default. `none` and `all` are the two options below.
- **Nobody's:** every append that others came before gets 409, as in other catalogs.
- **Everybody's:** all commits that only add rows go on top.
- **By what the commit looks like:** everybody's, without the commits that replace rows. Not possible: see below.
- **By the client's name and version,** which it sends as its user agent. Not measured. It would have to know each
  version of each client, and one program does both kinds of statements with one client.
- **A setting of the table.** Not measured. It is about what clients do, and one table can have both kinds of them.

## Measurements

**Setup:** what clients are told, and what is in the table afterwards. Two writers both write rows of device 7 for the
same day, and the table had none of it. The second one has loaded the table, and the first one commits before it. The
rows have different times, so that Timelake doesn't take one for a newer version of the other. PyIceberg 0.12.0 and
DuckDB 2.0.1, as tests that run in CI. Spark was a one-off experiment on a Linux machine, with RustFS as the store:
Spark 4.1.4 with Iceberg 1.12.0, and Spark 4.0.5 with Iceberg 1.10.1. A proxy let the first writer commit just before
Spark's commit got to the catalog. Both versions did the same. Behaviour, not speed, so each case ran once.

| The second writer | Refused (`none`, or `asked` without the header) | On top (`all`, or `asked` with the header) |
|---|---|---|
| PyIceberg `append` | 409, makes it again. Both rows | Both rows |
| **PyIceberg `overwrite`** of the day | 409, looks again, and **stops with an error**. The first row | **Both rows, no error** |
| Spark `INSERT` | 409, makes it again. Both rows | Both rows |
| **Spark `MERGE`** that updates or inserts | 409, looks again, and **stops with an error**. The first row | **Both rows, no error** |
| Spark `MERGE` that only inserts | 409, makes it again without a look. Both rows | Both rows |
| Spark `overwrite` of the day | 409, makes it again. Only the second row | The same: its commit says `overwrite` |
| DuckDB `INSERT` | 409, makes it again. Both rows | With the header: both rows. With `all`: 409, and it makes it again |
| **DuckDB `MERGE`** that only inserts | 409, and **stops with an error**. The first row | With the header: **both rows, no error**. With `all`: 409, and it stops |
| **DuckDB `MERGE`** into an empty table | 409, and **stops with an error**. The first row | **Both rows, no error** |

- **Nothing in the commit tells them apart.** A plain append and an `overwrite` or `MERGE` that found nothing to replace
  assert the same two things, the table's UUID and `main`'s snapshot, and call their snapshot `append`.
- **DuckDB** asserts the table's columns as well, also with a `MERGE`. So the catalog puts such a commit on top only if
  the client asked for it, and not for `all`. In an empty table, DuckDB doesn't assert them.
- **Double rows come without any error.** Neither the client nor the catalog can tell that something went wrong.
- **PyIceberg's `upsert`** is like Spark's `MERGE` that only inserts, by its code: it doesn't look again after a 409.

What a client that asks for it gains: PyIceberg 0.12 in a process for each writer, which appends one row after the other
for 45 seconds, without anybody beside them. RustFS on the same machine, behind a proxy that answers after 20 ms. A c8g
machine with 32 cores that others used at the same time, one run for each line. "Gave up" is an append for which
PyIceberg used up its four more tries, after which the program begins it again:

| Writers | | Appends a second | p50 | p90 | Longest | 200 | 409 | Gave up |
|--:|---|--:|--:|--:|--:|--:|--:|--:|
| 1 | refused | 2.0 | 0.5 s | 0.5 s | 0.7 s | 93 | 0 | 0 |
| | on top | 2.2 | 0.5 s | 0.5 s | 0.6 s | 99 | 0 | 0 |
| 2 | refused | 1.9 | 0.5 s | 2.4 s | 9.3 s | 89 | 62 | 1 |
| | on top | 4.1 | 0.5 s | 0.5 s | 0.6 s | 187 | 0 | 0 |
| 8 | refused | 2.0 | 2.6 s | 7.7 s | 17.9 s | 102 | 403 | 37 |
| | on top | 12.5 | 0.6 s | 0.8 s | 0.9 s | 572 | 0 | 0 |
| 16 | refused | 2.0 | 5.9 s | 16.0 s | 30.0 s | 107 | 805 | 113 |
| | on top | 21.7 | 0.7 s | 0.9 s | 1.2 s | 1,000 | 0 | 0 |

A run before that one, with 2, 8, and 16 writers, had 2.0, 1.9, and 1.7 appends a second where they are refused, and
3.1, 9.4, and 18.9 on top. Each row was in the table once in every run, and nobody got a 500.

What it costs: an engine that deletes or overwrites rows through the catalog gets no turn beside such clients. In 45
seconds, PyIceberg got no delete done beside one of them and maintenance, and two where appends are refused if others
came first ([decision 50](0050-a-writer-asks-a-catalog-to-wait.md)).

**Raw results:** the tests `test_two_load_the_same_day`, `test_two_load_the_same_day_on_top_of_each_other`,
`test_inserts_after_another_commit`, `test_doesnt_merge_again_itself`, `test_a_merge_is_put_on_top_if_it_asks`, and
`test_merges_into_an_empty_table` in
[`crates/timelake-catalog/tests/clients`](../../crates/timelake-catalog/tests/clients), and Spark's output in
[`runs/catalog-appends/spark.txt`](../../bench/results/experiments/2026-12-26/runs/catalog-appends/spark.txt). The
writers are in `alone.jsonl` and `alone.txt` there, and in `alone-1.txt` for the run before, described in
[`catalog-appends.md`](../../bench/results/experiments/2026-12-26/catalog-appends.md).

**To repeat it:** `uv run pytest crates/timelake-catalog/tests/clients`, and `spark_on_top.py.txt` beside Spark's
output. It needs Java 21, PySpark, RustFS, and debug builds of `timelake` and `timelake-catalog`. The writers:
`bench/scripts/catalog_writers.py s3://… --writers 1 2 8 16`, with and without `"--catalog-args=--rebase-appends none"`.

## Decision

A client has to ask for it. Whether an append may go on top of others depends on what the client did before it, and a
commit doesn't say that: PyIceberg's `overwrite` and Spark's `MERGE` send the same as an `INSERT` if they find no rows
to replace. After a 409 they look again. If the catalog had put them on top, two programs that load the same day at once
would both have their rows in the table, without an error. A header is something that PyIceberg, DuckDB, and all that
uses Iceberg for Java can send by configuration alone. The catalog never hands it out itself. `all` is there for
warehouses whose clients only add rows and can't send a header, and the docs name the statements that it breaks. With 16
writers that ask for it, there are 11 times as many appends a second as without, and nobody gives up. What it means for
those that write without the catalog, and for deletes, is [decision 50](0050-a-writer-asks-a-catalog-to-wait.md).

## How sure we are

High. The wrong rows were seen with three real clients, and the tests keep the default from being changed by mistake.
Other versions of the clients can send something else: by the code of Iceberg for Java, such commits have been called
`append` since 1.6 for `OverwriteFiles`, and since 1.11 for `RowDelta`.

## What the measurements can't show

- Flink, Kafka Connect, Trino, and other engines weren't tried. Those that use Iceberg for Java send what it sends.
- Spark's `MERGE` as merge-on-read (`RowDelta`): Timelake tables don't take the deletes that it writes otherwise.
- How many clients replace rows this way, and how often they meet.

## What would change our mind

- A field in the Iceberg REST API by which a client says that its append doesn't depend on what came before.
- Engines that assert something else when they have looked at the table, as DuckDB does with the columns.
