# timelake-catalog

An [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/) for [Timelake](https://timelake.dev) tables,
for engines that find tables through a catalog and not by a path. It is optional: Timelake reads and writes the same
tables without it, at the same time. It serves namespaces and tables: listing, loading, creating, and dropping them, and
commits.

It keeps no state. Object storage holds everything, so any number of catalogs can serve one warehouse. Each load of a
table asks the store for a newer version. `--max-age 10s` leaves that out if there was such a look less than 10 seconds
ago, and clients see others' commits that much later. The next version is always committed on the newest one.

```bash
timelake-catalog --warehouse s3://bucket/warehouse        # http://127.0.0.1:8181, for programs on this machine
```

If other machines can reach the address (`--listen 0.0.0.0:8181`), clients need a token, which the catalog takes from
`TIMELAKE_CATALOG_TOKEN` or `--token-file`. `--allow-anonymous` leaves the check to something in front of it. The token is
for the whole warehouse, and is sent in the clear, so put TLS in front of the catalog. Clients get no credentials for the
bucket: they read data files with their own.

```python
from pyiceberg.catalog.rest import RestCatalog

RestCatalog("timelake", uri="http://127.0.0.1:8181").load_table("iot.readings").scan().to_arrow()
```

```sql
-- DuckDB. With a token: CREATE SECRET catalog (TYPE iceberg, TOKEN '…'), and SECRET catalog in place of the type 'none'.
ATTACH '' AS lake (TYPE iceberg, URI 'http://127.0.0.1:8181', AUTHORIZATION_TYPE 'none');
SELECT count(*) FROM lake.iot.readings;
```

## Commits

A commit through the catalog and one that a Timelake writer makes in the bucket create the same file, the table's next
metadata version, and the store lets only one of them. The other client gets 409 and tries again on top, as it would
with any catalog. If nobody can tell whether a commit went through, the answer is 500 (`CommitStateUnknownException`),
after which clients keep their files.

With many writers, an engine can lose several times in a row and give up. A client that only adds rows can say so with
the header `Timelake-Rebase-Appends: true` (`header.Timelake-Rebase-Appends` in the configuration of PyIceberg, Spark,
and Flink, and `EXTRA_HTTP_HEADERS` in DuckDB's `ATTACH`). The catalog then puts its appends to a Timelake table on top
of what came before them, and commits those that wait for the same table together. A Timelake writer that comes too late
each time asks it to wait. The header isn't for a client that replaces rows: a `MERGE` or an `overwrite` that finds none
to replace sends an append, too, and looks again after a 409. On top of what came first, both have their rows in the
table, and neither gets an error. `--rebase-appends` changes for whom the catalog does this.

What Timelake couldn't read or write afterwards is refused with 400 and the reason:

- row-level deletes (merge-on-read), which DuckDB writes for `DELETE` and `UPDATE`. Set
  `write.delete.mode=copy-on-write` in engines that have a choice;
- other partitioning, other sorting, or a changed series key or time column;
- losing files of the table without saying that they are removed, as if the list of files was made from an older
  version;
- in a table with `dedup`, rewriting or removing a file while others may have versions of its rows. Run
  `timelake maintain` first;
- writing to a rollup, which only Timelake does.

Rows that another engine deletes or overwrites are gone from the answers that rollups give, too: queries read the table
itself until the next refresh, which computes those buckets again.

Tables have a column `_ingest_ts` unless they were created with `--no-ingest-time`. Other engines have to write it: the
time of the insert, by which the latest version of a row is told.

Another engine's commit has no last-value index, so queries for the newest row of each series read the data files after
it, until `timelake maintain` builds an index again.

## Planning scans

An engine can ask the catalog which files it has to read for a query (`POST …/plan`), and doesn't need to read the table's
manifests from the bucket for it. The catalog leaves out files by the lowest and highest values of their columns. The
engine still filters the rows of the others. PyIceberg asks with `scan-planning-mode="server"` among the catalog's
properties.

## Creating tables

With Timelake's settings among its properties, a new table is a Timelake table, as `timelake create` makes one:

```sql
CREATE SCHEMA lake.iot;
CREATE TABLE lake.iot.readings (time TIMESTAMPTZ, device BIGINT, value DOUBLE)
  WITH ('timelake.time-column' = 'time', 'timelake.series-key' = 'device');
CREATE TABLE lake.iot.copy PARTITIONED BY (day(time)) WITH ('timelake.time-column' = 'time')
  AS SELECT * FROM lake.iot.readings;
```

```python
catalog.create_table("iot.readings", schema, properties={"timelake.time-column": "time", "timelake.series-key": "device"})
```

- The partitioning and the sort order follow from the settings. A `PARTITIONED BY` that says something else is an error.
  In DuckDB, `CREATE TABLE … AS SELECT` needs the right one: `day(time)`, or what `timelake.chunk-interval` says. Without
  it, DuckDB 2.0 stops with an internal error.
- The time column becomes a required one.
- Add a column `_ingest_ts` (a timestamp with a time zone) if every engine that writes to the table fills it: then the
  latest insertion of a row wins, and otherwise the latest commit.

Without a setting it is a plain Iceberg table, partitioned and sorted as the engine says. Timelake reads it, and writes
to it if it has no partitions. There is no last-value index, dedup, or retention, and settings can't make a Timelake
table of it later. `timelake info` says which kind a table is.

If an engine stops between writing the first files of a table and creating it, as in `CREATE TABLE … AS SELECT`, its files
stay in the bucket. They are in nobody's way, and are deleted as after a drop that left them (below).

A namespace has to be there before a table can be created in it through the catalog. Each directory of the warehouse is
one, and `CREATE SCHEMA` makes one without tables.

## Dropping tables

`DROP TABLE` in DuckDB and Spark, and `drop_table` in PyIceberg, leave the table's files in the bucket: they ask for
that. The name can be used again, but the data still costs storage, and whoever has access to the bucket can read it. To
delete it for good, before or after such a drop, use one of these:

| With | Deletes the files |
|---|---|
| Timelake | `timelake drop iot.readings`, or `drop_table` in Python |
| PyIceberg | `catalog.purge_table("iot.readings")` |
| DuckDB | `DROP TABLE`, in a catalog attached with `PURGE_REQUESTED true` |

Each deletes everything in the table's directory. If the name has a new table by then, that one goes, too, so delete the
old files first. A bucket with versioning or soft delete keeps deleted files for as long as it is set to.

## As a library

```rust
use timelake::Lake;
use timelake_catalog::{Catalog, router};

let catalog = Catalog::new(Lake::open("s3://bucket/warehouse", Default::default())?);
let app = router(catalog); // an axum::Router, without the token check that `serve` adds
```

- Design: [spec 32](https://timelake.dev/spec/0032-rest-catalog)
- Source: [github.com/polythings/timelake](https://github.com/polythings/timelake)

Licensed under the Apache License 2.0.
