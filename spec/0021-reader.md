---
number: 21
title: Timelake reader
area: Reading
status: in-progress
updated: 2027-01-02
versions: [0.1.0, unreleased]
related: [1, 6, 12, 22, 27, 33]
issues: [17, 32, 36, 56, 62, 285, 286, 291, 541, 785]
---

# 21. Timelake reader

**In progress** · updated 2027-01-02 · versions 0.1.0, unreleased · milestone: [v0: a maintenance-free time-series table on S3](milestones/v0.md)
· related: [spec 1](0001-iceberg-tables.md), [spec 6](0006-last-value-index.md), [spec 12](0012-late-data-and-dedup.md), [spec 22](0022-block-cache.md), [spec 27](0027-rollups.md), [spec 33](0033-duckdb-extension.md)
· decision records: [DataFusion is the engine inside Timelake, not DuckDB](decisions/0002-datafusion-inside.md), [The threshold for giving up partial aggregation stays](decisions/0028-partial-aggregation-threshold.md), [Files are split among cores only from 10 MiB on](decisions/0030-file-splits-ten-mebibytes.md), [The reader has a table provider of its own, not iceberg-datafusion](decisions/0032-own-table-provider.md), [Temporary files of queries are closed between writing and reading](decisions/0080-temporary-files-are-closed.md), [A temporary file is open only for one block, and a process reads 64 at once](decisions/0082-open-files-of-the-process.md), [Whether anything has arrived is answered from the last-value index](decisions/0087-what-needs-no-older-rows.md)

## Summary

The Timelake reader (CLI, Rust, Python, and a WebAssembly reader for JavaScript) runs SQL on DataFusion over Timelake
tables, and uses what a generic engine doesn't know: dedup on read, the last-value index, rollup routing, series-aware
scans, time-series functions, and I/O tuned for object storage. Plain DuckDB still reads the same tables
([spec 1](0001-iceberg-tables.md)).

## Design

We don't try to beat DuckDB as a general engine. We win by using knowledge a generic engine doesn't have:

| What | Status |
|---|---|
| Pruning by Iceberg column bounds, Parquet row-group and page statistics | Built (v0) |
| **Last-value index:** "current state of every device" without scanning ([spec 6](0006-last-value-index.md)) | Built (v0) |
| **Dedup on read** before compaction ([spec 12](0012-late-data-and-dedup.md)) | Built (0.5.0) |
| **Automatic rollup routing** ([spec 27](0027-rollups.md)) | Built (0.5.0) |
| **I/O tuned for object storage:** one-request table state ([spec 7](0007-table-head.md)), a block cache ([spec 22](0022-block-cache.md)), the scan settings ([spec 23](0023-filter-pushdown.md), [spec 24](0024-in-list-pruning.md), [spec 25](0025-newest-first.md)) | Built (0.3.0–0.7.0) |
| **Sort-order awareness:** no re-sorting for per-series windows and signal aggregates ([spec 26](0026-series-order.md)) | Built (0.7.0); ASOF joins planned |
| **Series-level pruning** from a series index, beyond min/max statistics (#36) | Planned |
| **Hot-tier merge** for instant freshness ([spec 14](0014-hot-tier.md)) | Planned |

**NaN and bounds:** floats are compared in Arrow's total order: NaN above every number, or below them with its sign bit
set. Bounds leave NaN out, so a float column's bounds are used only where the manifest says the file has no NaN in it
(`nan_value_counts` of 0; Timelake's writers record it, up to 0.7.0 only in tables without nested columns). Otherwise
both count as unknown, for skipping files and for telling whether two files can share a series key, and the footer a scan
gets has no statistics for that column. A head still carries the file's own footer: what a scan must not trust is a rule
of the scan. Whether to change NaN when writing is open (#286).

**Columns by field id:** another engine can rename columns, swap their names, or give a new column the name of a dropped
one. DataFusion finds columns, statistics, page indexes, and bloom filters by name, so a scan gives it each file's
footer with the names that the table has now (`TableColumns::fit`, once per file and schema, kept in the metadata
cache). A file without field ids has the columns its names have meant, also in the table's name mapping, and a struct
whose fields have no ids has those that the names in it have meant ([spec 4](0004-table-contract.md)). If a name has
meant several, or the metadata has lost a schema, each of the columns it may mean is unclear in the file
(`Fitted::unclear`), and a query that uses one stops with an error; a query that doesn't goes on. The bounds in a
manifest have field ids, so they can still rule such a file out. While the key itself isn't known
(`Contract::unknown_keys`), every query stops, `latest` included: going by the names could leave out readings of other
series as duplicates, and the last-value index can lack series.

Timelake 0.7.0 and older go by the names. If a name of a key column, now or before, has also been another column's,
their files can be in the order of that one and hold copies of a reading, though they name the key's sort order. So
queries on such a table sort each file and remove its copies, except those whose footer has the key's field ids
(`Contract::in_key_order`, [spec 19](0019-compaction.md)). They also choose a row's partition by the time column's name,
so two copies can lie in two partitions (#344, see below). If a name of any column has been another's, their last-value
index can be wrong, and queries find the newest rows in the data files (`Contract::index_counts`, [spec
6](0006-last-value-index.md)). All of this also holds if the metadata has lost a schema and can't tell, and if the
settings of the key named other columns until `alter` set them back ([spec 4](0004-table-contract.md), #342). Not yet:
the default value of an added column for older rows, which are null instead (#291).

**Decimals and numbers in a query (#541):** DataFusion reads `1234567.89` as a `double`, and casts that and the decimal
that it's compared with to `decimal(30, 15)`. A `double` has 15 to 17 digits, so the last ones are noise, and an equal
row is missed. Before types are matched, a rule (`query/decimal_literals.rs`) makes such a literal the decimal with the
fewest digits that is read as the same `double`, which is what was written if that has up to 15. The literal keeps its
digits (`price > 1.005`), and both sides are compared with as many as both have, in 256 bits if 38 digits aren't enough.
What has more than 76 stays a `double`. Only a literal that is compared with a decimal changes. DataFusion's
`parse_float_as_decimal` would make every literal a decimal, and then a filter such as `value > 9.5` on a `double`
column fails on a NaN and takes almost twice as long. The rule can go once DataFusion has a fix
([#28053](https://github.com/apache/datafusion/issues/28053)).

**`EXISTS` among the columns:** DataFusion only runs it in a condition, and refuses `SELECT EXISTS (SELECT 1 FROM …)`. A
rule (`query/exists.rs`) makes it a scalar subquery, `(SELECT max(1) FROM …) IS NOT NULL`, before the optimizer. One that
refers to the outer query and aggregates or has a limit is still refused: as a join, it would miss the rows that an aggregate
has for no rows.

**Copies in two partitions:** two copies of a reading have the same time, so in a table that only Timelake 0.8.0 and
newer write they are in the same partition. They needn't be if a name of the time column has moved (#344), or if another
program has partitioned the table in another way (#528, [spec 4](0004-table-contract.md)). Then
(`Table::partitions_tell_times`), queries tell by the files' time and key bounds which files can hold copies of the same
readings, and read the newest rows first in steps of files that share no time with the others. A file without time
bounds can share a time with every other one, so then there is one step. Where a partition's value is read as a time
(what retention dropped, `timelake info`), a file counts as in that partition only if its bounds lie in it
(`Table::partition_of`), and otherwise as in none. All other tables are planned by partition, as before.

Bounds leave nulls out, and nulls are equal in a key. So two files that may both have nulls in a column can share a key,
whatever their bounds on it are. If the time can be null, the files that may have rows without one are in one step. A
file with NaN in a float column counts as having no bounds on it.

**Files that aren't sorted by the key:** a scan takes a file as sorted if the order it names is by the key, not if it is
the table's default one, which another program can change (#305), and if its footer says that Timelake wrote it: a sort
order doesn't say which copy of a reading comes first ([spec 5](0005-file-layout.md)). A scan has these footers before it
decides which files to merge. Any other file is sorted before it is merged, always
with `merge`, and can hold a reading more than once. The last copy in the file counts, as in compaction: the sort goes by
the row's number in the file after the key, the insertion time, and the commit (#315). `keys-first` lists older copies by
file and row, so it leaves out exactly these, also if a file that says it is sorted holds a reading twice.

**Fields inside columns:** DataFusion casts a file's column to the table's type and finds the fields of a struct by
name, also in a list. But a map, and a list of another kind (large, or of a fixed size), it leaves to Arrow, which goes
by position if the file lacks one of the table's fields. So `query/nested.rs` takes over the columns that would be cast
like that, with the cast that the browser reader and compaction use (`timelake_format::nested`). It casts a single field
only after reading it, since the scan filters rows while decoding only by conditions on `column['field']` itself, and
leaves out any other that it has taken over. All other columns stay with DataFusion, and a table without structs gets no
adapter.

**Entries of maps inside structs:** `s['m']['k']` reaches the scan as two accesses, to `s['m']` and to its entry
(`query/map_entries.rs`). DataFusion makes one of them, for which the scan looks for a column of the file with the path
`s.m.k`, and reads nothing (#377).

**Two zeros in the key:** files and merges are in the order of a float's bits, `-0.0` before `0.0`, while DataFusion's
groups and filters take the two for equal. So a scan and the dedup merge declare their order only up to the first float
column of the key: after it, time would start again inside a group, and an aggregation over sorted input would return
the group twice. The merge itself still goes by the whole order, also where a filter (`level = 0`) makes DataFusion take
the column for constant (#302). So does the sort of a file that isn't in the order of the key: without the column, the
copies of a reading wouldn't come one after the other (#343). Queries by series on such a key therefore sort or hash.

**Counters:** a query counts what it read (`timelake sql --stats`, `Lake.sql_with_stats()`, `Session::sql_with_stats`):
data files considered, pruned by the metadata's bounds, and opened, row groups read and pruned by statistics and bloom
filters, bytes, metadata and block cache hits, and requests by kind. Files and row groups are the query's own (its
physical plan's metrics). Caches and requests are the lake's counters, compared before and after, since a request often serves several
queries. Requests are counted where `object_store` sends HTTP, so listings, retries and throttled answers are in.

**Concurrent queries (#56):** queries that need a table this process hasn't seen, or the same manifest, last-value
index, or footer, at the same time read it once (`flights.rs`). A load goes on while any query waits for it, so it
doesn't matter whether the one that started it is dropped. If it fails, that one gets the error, and each of those that
joined loads on its own. So an outage costs each query at most two loads, and an error is always that of a load of one's
own: a commit or maintenance can tell from it that a file is gone. A load that began before a query can have
looked up the version before another process's commit, so a query that joined one longer ago than
`version-check-interval` allows checks for a newer version again. Data pages are shared by the block cache already. No
setting turns this off: it changes no answer, and leaves out only requests that repeat one another.

**Limits** are session settings ([spec 9](0009-settings.md)), and a query past one fails with an error that names it:
- `memory-limit` (default none) is one DataFusion memory pool for the session's queries (`FairSpillPool`), so queries that
  run together share it. Sorts and aggregations spill to the temporary directory (`spill-to-disk`, default on). The
  files are our own (`query/spill.rs`), since DataFusion's stay open until they are deleted: these are open for
  one read or write of about 128 KB at a time. All queries of the process together have 64 such reads at once at most, and each
  read has a task of its own, so that none waits for a stream that nobody asks for more
  ([decision 82](decisions/0082-open-files-of-the-process.md)). `max-merged-spill-files` (default 256) divided by the
  partitions is how many one merge takes at once (`max_spill_merge_fan_in`), since each needs a buffer; with more, it takes
  several rounds ([decision 80](decisions/0080-temporary-files-are-closed.md)). If the disk is full, the query fails with
  an error that says so, and a refresh tries again with fewer buckets in each query. A query
  gets at most one partition per 16 MiB of the limit, since each needs a sort buffer before it can spill. The ASOF join
  counts the right side it collects, and can't spill. Not counted: the rows of the `PARTITION BY` group that a window
  function works on, since DataFusion's window operators don't ask the pool, and what `time_buckets` makes (8 bytes per
  bucket).
- `query-timeout` (default off) counts loading tables, planning, optimizing, and running. At the deadline the plan's root stops
  polling its input and drops it, which cancels requests and tasks. A query that is planned again, because another program
  changed its columns meanwhile ([spec 7](0007-table-head.md)), has one timeout for both plans.
- `max-time-buckets` (default none) is checked on the optimized plan: the range of the time filters and of the files they
  leave, divided by the bucket width, and at most the files' rows. Counting what can exist rather than what was asked for
  keeps sparse tables and open-ended filters working. The series per bucket aren't counted; the memory limit covers them.
  With several widths in one `GROUP BY`, the narrowest counts. A query for the newest k buckets stops reading after them,
  so it is checked only if k is above the cap.
  The count is an upper bound: for a filter on one of many series, the rows of all count. So a default would refuse
  queries that return few rows. Rollup refreshes have no cap.
- `max-query-depth` (default 500, 100 in a debug build) is on, since a thread without stack left ends the whole process.
  - The parser reads a chain of operators in a loop, and makes a tree as deep as the chain is long. It's parsed and planned
    on a stack of the size it needs (`stacker`), and so are DataFusion's optimizer rules that go down a plan by themselves.
    DataFusion's own `recursive_protection` is on, and covers the other rules and all visitors.
    A step of planning gets 64 KB in a debug build, and 16 KB in a release build, about four times what it takes. So an
    ordinary query stays on the stack of its thread, since a new one costs time.
  - For the parser, only the operators and keywords in each other count, not those of the items of a list, of which there
    can be millions. More than 65,536 in each other (256 MB of stack) aren't parsed.
  - Everything else works with the stack of the thread that asks for the result: copying, printing, and dropping the plan,
    and running it. So the limit is half of what runs with 2 MB, and a test runs the deepest queries that it lets through
    with 1 MB, each in a process of its own.
  - It counts the plan that DataFusion gets, before it optimizes it. Views and common table expressions that read each other
    are in each other there. The plan that runs would be a later place: by then, DataFusion has gone down the first one on
    the caller's stack, and `EXPLAIN` makes a row of an error.
  - An operator in an expression is a level, and a node of the plan is four, since running it takes about that much more.
    `UNION`s, projections, and aliases are a quarter: the optimizer makes one of many. Long chains of `OR` in conditions are
    made into a tree of a few levels.

**Engine:** a DataFusion `TableProvider` per table, optimizer rules (rollup routing, latest-row rewrites, newest-first,
series order) and the function library ([spec 28](0028-function-library.md)); why DataFusion is in
[embedded engine](engine.md), and why the provider is ours rather than `iceberg-datafusion` in its D24. v0's reader
lessons, now defaults: load all of a query's tables concurrently before planning, read each Parquet footer once, and use
more scan partitions on object storage.

**Python:**
```python
import timelake as tl
lake = tl.Lake("s3://bucket/warehouse")
lake.sql("SELECT … time_weighted_mean(…) …")   # full SQL via DataFusion, a pyarrow.Table
lake.latest("iot.sensor")                      # from the last-value index
```
Results are Arrow, so Polars, pandas and DuckDB take them zero-copy.

**In the browser** (`timelake-wasm`), a file belongs to its table: opening one takes the table's schema and history,
gives the file's footer the names of today (`timelake_format::columns`, [spec 4](0004-table-contract.md)), and every
batch then gets the table's columns, a missing one as nulls. A column is planned with all of its Parquet leaves, so a
struct comes whole; only a column that is a leaf itself has statistics to skip row groups by. The rules above hold here
too: a query that needs a column that is unclear in a file stops with an error, `latest()` reads the data files where
the last-value index can be wrong (`Contract::index_counts`), as for a table without one, and every query stops while
the key isn't known. The reader leaves out no copies of a reading, so it needs the key columns only for `latest()`.
Structs, also in lists and maps, get the fields the table has now, a missing one as null (`timelake_format::nested`).

## Open questions and issues

- [#17](https://github.com/polythings/timelake/issues/17) Metrics: scan counters, table health in info, last maintenance time
- [#32](https://github.com/polythings/timelake/issues/32) Query: read string columns as Utf8View
- [#36](https://github.com/polythings/timelake/issues/36) Reader: a series index that covers some files, with statistics pruning for the rest
- [#62](https://github.com/polythings/timelake/issues/62) Permissions: re-apply row filters that the scan only uses for pruning
- [#285](https://github.com/polythings/timelake/issues/285) Skip files at run time by bounds that cover the values, not exact ones
- [#286](https://github.com/polythings/timelake/issues/286) NaN on write: keep, clear the sign bit, or store one NaN
- [#291](https://github.com/polythings/timelake/issues/291) Older data files are read by column name: a rename gives nulls, and compaction after a swap writes values into the wrong columns

## History

- 2026-10-11: reader design (SPEC.md §9)
- 2026-10-12: built in v0
- 2026-10-19: moved from SPEC.md into spec 17, then into this spec when the specs were regrouped one per feature.
- 2026-10-20: links D24, the reason the table provider is Timelake's own rather than `iceberg-datafusion`.
- 2026-12-23: scan counters (#17); bounds of float columns with NaN are unknown (#284).
- 2026-12-23: limits on a query's memory, time and time buckets (#14's reader half, #59).
- 2026-12-24: scans declare their order only up to the first float column (#302); columns are found by field id, by
  queries (#291) and by the browser reader (#287), which also reads nested columns whole (#303); fields inside maps and
  lists of any kind are cast by name (#371).
- 2026-12-24: copies are found in other partitions after the time column's name moved (#344).
- 2026-12-24: concurrent queries load a table once (#56).
- 2026-12-24: only files in the key's own sort order count as sorted (#305); the last copy in a file counts (#315).
- 2026-12-25: files in no order are sorted by all of it, also past a float column (#343).
- 2026-12-25: copies are found in other partitions if another program partitioned the table in another way (#528).
- 2026-12-25: copies with a null in the series key are found whatever the other series of their files are.
- 2026-12-25: a limit on the depth of a query (#559).
- 2026-12-25: decimals are compared with the numbers in a query as they are written (#541).
- 2027-01-01: temporary files are open only while they are written or read, 256 at once at most (#785).
- 2027-01-02: they are closed between two blocks as well, with a limit for the whole process, and a full disk is named (#792).
- 2027-01-02: `EXISTS` can be selected (decision 87).
