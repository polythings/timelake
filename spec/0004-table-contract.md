---
number: 4
title: Time-series table contract
area: Tables and storage
status: in-progress
updated: 2026-12-25
versions: [0.1.0, 0.5.0, unreleased]
related: [5, 9, 10, 12]
issues: [130, 291, 295, 318]
---

# 4. Time-series table contract

**In progress** · updated 2026-12-25 · versions 0.1.0, 0.5.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Data lifecycle](milestones/data-lifecycle.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 5](0005-file-layout.md), [spec 9](0009-settings.md), [spec 10](0010-supplemental-timestamps.md), [spec 12](0012-late-data-and-dedup.md)
· decision records: [No hidden column with an id of the series](decisions/0004-no-hidden-series-id.md)

## Summary

Users define their own schema; a table becomes a Timelake table by declaring a time column and, optionally, a series
key, dedup and a chunk interval, stored as `timelake.*` table properties. The contract drives the layout, dedup,
retention and rollups. Creating tables with a contract is built; adopting existing Iceberg tables is planned.

## Design

### Timelake tables: a time-series table contract (D5)

| Element | Required? | Meaning |
|---------|-----------|---------|
| `time_column` | **Required**, exactly one | `timestamp` / `timestamptz` (µs; ns on Iceberg v3). Drives partitioning, retention, rollups, late-data detection. |
| `series_key` | Optional (strongly recommended) | One or more columns identifying a series, e.g. `(device_id, metric)`. Drives sort order, dedup, series indexes, bucket partitioning. If absent, the table is treated as a single stream (e.g. an event log). |
| `dedup_key` | Optional | Defaults to `series_key + time_column`. Set to none to disable dedup. |
| `chunk_interval` | Optional | Time partition granularity. Auto-chosen from expected volume if omitted. |
| `_ingest_ts` | Added automatically (opt-out) | Insertion time, set by the writer per append (built 2026-10-16, table format 0.3.0, [spec 12](0012-late-data-and-dedup.md)). Decides which copy of a row is the latest write; powers late-data detection and freshness metrics. |
| Supplemental time columns | Optional | Other times a sample carries (server, gateway, sent, corrected), declared so Timelake understands them ([spec 10](0010-supplemental-timestamps.md), proposed). |
| All other columns | Free-form | Any Iceberg type, including `variant` on v3. Evolves via Iceberg schema evolution (add / rename / widen / drop). |

Tables without a time column (dimensions, e.g. device metadata) are allowed. The contract's elements are settings fixed
at creation ([spec 9](0009-settings.md)); setting them later as properties is an error.

**Creating a table:**
```sql
CREATE TABLE iot.sensor (
  device_id STRING, metric STRING, ts TIMESTAMPTZ,
  value DOUBLE, quality SMALLINT
) WITH (time_column = 'ts', series_key = ('device_id', 'metric'), chunk_interval = '1 day');
```
```python
lake.create_table("iot.sensor", schema=arrow_schema,
                  time_column="ts", series_key=["device_id", "metric"])
```

**Adopting existing tables (planned, #130):** `timelake adopt <table>` turns an existing Iceberg table (e.g. one in S3
Tables) into a Timelake table. It validates the contract, sets `timelake.*` properties, and lets compaction gradually
re-lay out the data. This is the main migration path from "S3 Tables + Glue".

**Internal series ID:** Timelake computes a stable 64-bit hash of `series_key` for indexing and bucketing, kept in
indexes only, not as a column (Q4, [decision 4](decisions/0004-no-hidden-series-id.md)).

### Partitions another program changed

A partition spec that isn't the one the settings mean stops appends, compaction, and every other commit with files, in
both writers (`Contract::check_partitioning`, #318). It means one field, the chunk of the time column by its field id, or
none without a time column. In any other spec, Timelake would write a file with a value that isn't its own there, such as
a day as the number of a bucket, and readers that skip files by partition would leave out its rows. The same goes for a
manifest of another spec, whatever the current one is: merged with others, its files would be listed in the current one.
Reading isn't stopped, and neither are changes of settings.

Two versions of a row can then be in files whose partition values have nothing to do with each other: 20455 is a day,
672 a month, and 7 a device. So for a table with such a spec in its metadata (`Contract::other_partitionings`), queries,
rollups, and `timelake info` don't go by the values, but by the files' time bounds, which have field ids (#528, [spec
21](0021-reader.md)). They do so also after the partitioning was set back, since the metadata keeps old specs, and a
merged manifest doesn't tell which of its files were written with one.

### Key columns another program renamed

The properties hold column names, and Iceberg knows columns by field id. So the names of the time column, the series key,
and the insertion-time column are resolved once, when a table version is loaded (`timelake_format::keys`), and
everything else uses the names the columns have now. A swap of two names would otherwise make different readings
duplicates, and an append would lose one of them (#295).

The first of these that is there decides. Stored field ids that aren't those of such a first sort order, or that can't
be read, are an error:

1. The property `timelake.key-field-ids`, as JSON: `{"series-key":[2],"time-column":1,"ingest-time-column":5}`. It is
   written when a table is created, by `upgrade`, and when `set_properties` changes one of the three settings.
   Timelake 0.7.0 ignores properties it doesn't know, so this is a patch of the table format, 0.3.1
   ([spec 8](0008-format-versions.md)).
2. The first sort order in the metadata, if its last column is the first partition spec's time column. Every release
   since 0.1.0 has created tables sorted by their key and partitioned by its time. Another engine can add sort orders
   and partition specs, but not before these.
3. The oldest schema that has the names, if no schema before it is missing.

The insertion-time column is in no sort order, so without the property only the schemas have it. Timelake makes it
`required`. So of several columns that have had the name, the first `required` one counts, and if the first schema is
gone, only a `required` one does: a nullable one may have taken over the name.

If the settings of the series key or the time named other columns before `set_properties` set them back, the property
also has `"settings-changed":true`, for good. Timelake 0.7.0 and older may have written by those columns meanwhile, so
queries and compaction only go by the order of a data file whose footer names the columns, and the last-value index
isn't read, as after a name has moved ([spec 21](0021-reader.md)). If another program sets them back, nothing shows it
(#342). An insertion time that was set back isn't recorded: no order and no index depends on it, only which copy of a
reading counts. The ids are those of the version that the change goes on, not of the one that a process has open.

The names only confirm the ids: each column must have had the name of its setting in some schema, and a setting that is
missing, or has more or fewer names, is wrong. If a schema is gone, an earlier name may not show. Then stored ids still
count, and those of the sort order do unless another column has the name. Otherwise, or if a column was dropped, the key
is unknown, and queries, appends, and compaction stop with an error that names the property, the columns, and the way out.
`set_properties` takes the names that the same columns have now, never others: with another number of key columns, or
another time column, different readings would become duplicates. Only the insertion-time column can be replaced or
unset, once it is dropped or can't be told. For a dropped key column there is no way out but a new table. The same goes
for a table that another engine created with a sort order that ends with the partition's time but isn't the series key
plus time, until there is a command that adopts such tables (#130).

Not covered: schema ids can't show everything. If names are swapped and swapped back, Iceberg's Java library uses the
first schema's id again, and once the one in between is removed, nothing says that it existed. A file that another program
wrote meanwhile without field ids is then read by the wrong names. Files with field ids aren't affected.

Timelake 0.7.0 and older go by the names. On a table whose key columns were swapped, their appends and compaction remove
readings that aren't duplicates, also those that a newer version wrote. Nothing stops them: a patch of the format
version lets them read and write ([spec 8](0008-format-versions.md)).

Data files are matched with the table's columns by field id as well (`timelake_format::columns`): the footer of a file
gets the names of today, and code that goes by name reads the right columns. In a file without field ids, a name is the
column that Iceberg's name mapping says, else the one that has had it, if there was only one and every schema is known.
The fields of a struct inside a column follow the same rule, each struct by its own fields, whatever has ids around it.
If only some of a struct's fields have ids, its column is unclear. The element of a list, and the key and value of a
map, are known by their place, also in the older forms of lists in Parquet. A mapping that leaves out their level
tells nothing about the fields below. Queries and the browser reader ([spec 21](0021-reader.md)) and compaction
([spec 19](0019-compaction.md)) do so. A rollup's definition names columns too; it goes with their field ids
([spec 27](0027-rollups.md)).

### Documented schema templates (not mandatory)
| Template | Example schema | Best for |
|----------|----------------|----------|
| **Narrow** | `device_id, metric, ts, value, quality` | Heterogeneous devices, thousands of metric types, sparse data |
| **Wide** | `device_id, ts, temp, pressure, rpm, …` | Homogeneous fleets, metrics sampled together |
| **Event** | `device_id, ts, event_type, payload (variant/JSON)` | Alarms, state changes, logs |
| **Series metadata** (dimension) | `device_id, site, asset_type, unit, firmware, …` | Tags kept out of the hot table and joined at query time |

IoT tip: include a `quality` column (OPC-UA-style good/uncertain/bad flag). It is common in industrial data and
supported by the function library.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D5 | User-defined schemas with a time-series table contract | Accepted |

## Open questions and issues

- [#130](https://github.com/polythings/timelake/issues/130) `timelake adopt`: turn an existing Iceberg table into a Timelake table
- [#291](https://github.com/polythings/timelake/issues/291) Older data files are read by column name: a rename gives nulls, and compaction after a swap writes values into the wrong columns
- [#295](https://github.com/polythings/timelake/issues/295) Key columns are found by name: after another program swaps two names, an append loses readings without an error
- [#318](https://github.com/polythings/timelake/issues/318) The engine panics or writes a wrong partition value after another program changed the partition spec
- [#528](https://github.com/polythings/timelake/issues/528) Reading a table that another program partitioned in another way returns replaced rows, too

## History

- 2026-10-11: contract and templates (SPEC.md §7)
- 2026-10-12: built in v0
- 2026-10-16: `_ingest_ts` (table format 0.3.0)
- 2026-10-18: internal series ID decided (Q4)
- 2026-10-19: moved from SPEC.md into spec 6, then into this spec when the specs were regrouped one per feature.
- 2026-12-24: key columns found by field id after another program renamed them, and stored in the table (#295); a key
  that was set back is remembered (#342); the names inside structs, lists, and maps tell their fields in files without
  field ids there (#349).
- 2026-12-25: a table that is partitioned in another way than its settings say isn't written to (#318).
- 2026-12-25: queries find older versions of a row in any partitioning (#528).
