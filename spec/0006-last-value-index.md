---
number: 6
title: Last-value index
area: Tables and storage
status: in-progress
updated: 2027-01-02
versions: [0.1.0, 0.5.0, unreleased]
related: [4, 7, 12, 19, 21]
issues: [19, 57, 119, 120, 288, 290, 361, 366, 481, 555, 618]
---

# 6. Last-value index

**In progress** · updated 2027-01-02 · versions 0.1.0, 0.5.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Millions of series](milestones/millions-of-series.md)
· related: [spec 4](0004-table-contract.md), [spec 7](0007-table-head.md), [spec 12](0012-late-data-and-dedup.md), [spec 19](0019-compaction.md), [spec 21](0021-reader.md)
· decision records: [The last-value index is one Parquet file, written anew by every append](decisions/0003-last-value-index-per-append.md), [The newest row of some series comes from the last-value index](decisions/0063-newest-row-from-the-index.md), [Whether anything has arrived is answered from the last-value index](decisions/0087-what-needs-no-older-rows.md)

## Summary

The latest row of every series, kept in a small Parquet file per snapshot, so "the current state of every device" is
answered in a few requests instead of a scan. Latest-row queries are rewritten onto it automatically. It works at
hundreds of thousands of series; making its cost per commit independent of the series count is open.

## Design

- **Storage:** a Parquet sidecar per snapshot, referenced from the snapshot summary (`timelake.last-value-index`), not
  a Puffin blob: any engine can read it. The head carries it inline while it fits the inline budget
  ([spec 7](0007-table-head.md)).
- **Maintenance:** each append extends the previous index with the newest rows of its batch. Since 2026-10-19 the
  two sorted inputs are merged (k-way, keeping the latest of each series) instead of concatenated and sorted: a
  100,000-row append to a table of 1,000,000 series 264 → 171 ms
  ([`bench/results/PERFORMANCE.md`](../bench/results/PERFORMANCE.md), P10). Among rows with the same series, the latest
  insertion time wins, then the later commit ([spec 12](0012-late-data-and-dedup.md)).
- **The first index.** An append starts an index only in a table without rows, since it would lack the series of rows
  that are there. The snapshot's `total-records` isn't enough to tell. Iceberg makes it optional, its Rust library goes
  on without it after a snapshot that lacks it, and PyIceberg and Timelake 0.7.0 can count on from 0. So if it isn't a
  number above 0, both writers add up the row counts of the manifest list, which a commit reads anyway. If that has files
  without a row count, the table counts as having rows, and the new snapshot has no total (#366).
- **Built from the data** by `timelake upgrade` and `timelake maintain` for a table that has none, and by a refresh for a
  rollup that starts over with some of its buckets ([spec 27](0027-rollups.md)): the newest row of every series, from a scan, sorted as the
  merge needs it. Of a row written twice it has the later write, also if `read-dedup` or `dedup` is off (#308). An
  index is only right for the rows it was made from. If others commit first, the newest rows of the files appended since
  are added, or, after anything but appends and compactions, the table is scanned again. The commit goes on only on
  top of a version with the same rows (#308). Up to 0.7.0 the index that `upgrade` built wasn't sorted, and
  the appends after it could leave a series in it twice. So the merge looks whether an index is sorted, with the keys
  it has encoded anyway. If not, the index and the new rows are sorted together, and the newest row of each series is
  kept (#361). Until that append, `latest` can still give a series twice.
- **A deleted index (#555).** Iceberg's metadata doesn't name the index file, so a program that removes orphan files takes
  it, as Spark's `remove_orphan_files` does after three days, and the head with it. Up to 0.7.0 every append then failed.
  - An append whose index file is gone goes on without one, and so does a retention. If the table has a newer version, the
    file may only have expired: the append starts over from that version, and extends its index.
  - Readers scan the data files, as for a table without an index. That holds for `latest`, the rewritten queries, and the
    TypeScript client. If the head is still there and has the index inline, it's read from there. A session looks for the
    index before it plans a query. A query on its DataFusion context (`Session::context`) fails once instead, and says to
    run it again.
  - It costs speed, not rows, so it's a warning and not an error: once per table and process in the log of the CLI and the
    ingestion, `index_deleted` in what an append returns, and `warnings` in `timelake info`.
  - A missing file of batch ids stays an error ([spec 11](0011-appends.md)), since going on could double rows.
- **`maintain` builds a missing index** (#481), after compaction, so that it reads the merged files. To know whether the
  index is there, each run sends one request more, also one that has nothing else to do. It has the bytes read in its
  report (`index_built`, `index_bytes_read`), and is switched off by `--no-index`. It reads the keys and times of the
  whole table, and then the newest rows, so the maintenance in an append leaves it alone. It does so too if the head
  still has the index inline, from which the next append would write the file: that is slow, but right. Where another
  engine commits often, each scheduled run does that again. If others commit before the index is there, or data files
  expire before they are read, it goes on from the newest version, at most 10 times. Then the run ends with an error
  once its expiry is done, and the table stays without an index. Going on from the last snapshot with an index, and
  reading only the files added since, is open.
- **Size.** The index has one row per series that has rows in the table. When retention drops partitions, the series
  whose newest row was in them leave the index in the same commit, so with a retention the index is bounded by the
  series seen within it, however many come and go. Without one it grows with every series ever seen, as the table does.
  A maximum age for the index alone is not built: `latest` would miss series that a scan finds.
- **Schema changes:** an index has the columns the table had when it was written. Reading and extending it fits it to
  the table's schema by Iceberg field id: a renamed column keeps its values, a dropped one is left out, and a new one
  is null. The same goes for the index in a head, whose metadata can be newer than its index: a Timelake up to 0.7 that
  commits on top of a schema change can write such heads. Only top-level columns are fitted (#288).
- **An index with another column's values (#291):** Timelake 0.7.0 and older take the columns of the last index by
  name. Once a name has gone to another column, they go on with values under the wrong one for series that send
  nothing. If it was a name of the key, the index has the newest rows by that column, and lacks series. A cast between
  structs goes by name or position, so fields inside a column move the same way. Even without an append, such a
  version can write the wrong values into a head, beside an index file that is still right. Nothing in either says so.
  So latest-row queries read the data files if any name has belonged to two columns, if the fields inside a column
  have changed in more than added or dropped ones, or if the metadata has lost a schema (`Contract::index_counts`). The
  same if the key's settings named other columns until Timelake set them back
  ([spec 4](0004-table-contract.md), #342). If another program sets them back itself, the metadata doesn't show it, and
  an index that Timelake 0.7.0 extended meanwhile still counts. If it can't be told which columns the key is, `latest`
  stops with the same error as other queries. `timelake duckdb` names the index only if it counts. One more history can't
  be seen: names are swapped, 0.7.0 appends, the names are swapped back (for which Iceberg's Java library uses the first
  schema again), and a cleanup removes the schema in between. Nothing in the metadata says then that it existed, so the
  wrong index counts ([spec 19](0019-compaction.md) has the like for compaction). A mark that says that an index is by
  this key and these columns comes with #57.
- **Reads:** the Timelake reader rewrites latest-row queries (`ROW_NUMBER() … = 1`, `ORDER BY time DESC LIMIT 1` per
  series, `timelake latest`) onto the index, also for some of the series (#618, below). v0: 12 requests instead of 1,700–3,600 on S3; with the head, a cold
  `latest` takes one round trip.
- **The newest rows of some series (#618).** The index can stand in for the table wherever a query needs only the newest
  row of each series, and what is between leaves that row out only together with all others of its series. So these may
  be there: filters and join conditions on the series key and on values of other tables, inner, semi, and anti joins by
  them, and a lower bound for the time, except in an anti join, which keeps the rows that don't meet it. The rule
  (`query/rewrite.rs`) follows each column from the scan up through projections, aliases, and joins, and gives up at
  anything else. The filters are then applied to the rows of the index, a scan in memory. If a join can have a row more
  than once, the window stays above it, to pick one. Before, any filter in the subquery led to a scan that grows with the
  table: for 100 of 1,000 series in 17 million rows, 100 ms instead of 1.8
  ([measured](../bench/results/PERFORMANCE.md#the-newest-row-of-some-series-from-the-index-2026-12-26-618)).
  Aggregates of other columns with the same meaning (`last_value` or `last` per series, `DISTINCT ON`) still scan. An
  upper bound for the time needs older rows (#72).
- **Whether anything has arrived, and for which series** (#57). Some results stay the same if older rows of a series are
  left out: which series there are, how many, `max(time)` of all or for groups of series, whether there is any row
  (`LIMIT 1`), and the side of a semi, anti, or mark join in which it only looks for a row (`EXISTS`, `IN`, `NOT IN`).
  These queries read the index too, with the same conditions as above
  ([decision 87](decisions/0087-what-needs-no-older-rows.md)).
  - **Only an index that has every series counts.** Before, these queries read the data files, and they must not lose the
    series that Timelake 0.7.0 or older left out (#281, #366). `timelake.by-field-id-after` in the snapshot's summary says
    since which commit no such version has done more than append. If it is 0, the index has always been right. Otherwise
    these queries scan.
  - **No commit may leave a gap either.** If others have appended rows that are as old as those a retention drops, it is planned
    again, or the index would lack a series that has no others. A load gives the index its newest row of each series, also if the
    table has a newer one: a rollback or a retention can take that away before the load is published.
  - **An upper bound for the time** may be there. When the scan is planned, the index shows whether that leaves out the
    newest row of a series that meets the other conditions. If it does, that series can have an older row in time, and the
    scan reads the data files.
  - **The setting `last-value-index-queries`** (table and session, on by default) turns this off, and the rewrites
    above.
- **Scale** (measured 2026-10-18, [the milestone "Millions of series"](milestones/millions-of-series.md)): 1.8 MB and
  0.15 s of a 4.5 s commit at 400k series, 3.4 s at 10M in memory. After the merge, what remains (~80 ms at 1M series)
  is encoding the whole index, about 1.5 s a commit at 10M series. Options: index deltas per commit, merged by readers
  and folded into the base by maintenance (#119); or shards by series hash, which don't help a writer whose batches
  touch every shard.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D18 | The last-value index is a per-snapshot **Parquet sidecar** referenced from the snapshot summary (`timelake.last-value-index`), not a Puffin blob: any engine can read it, and it is rewritten incrementally on each append (previous index ⊕ newest rows of the batch). | Accepted ([why](decisions/0003-last-value-index-per-append.md)) |

## Open questions and issues

- [#57](https://github.com/polythings/timelake/issues/57) Query: answer "list the series" from the last-value index
- [#119](https://github.com/polythings/timelake/issues/119) Last-value index: deltas per commit instead of rewriting the whole index
- [#120](https://github.com/polythings/timelake/issues/120) Last-value index for mostly idle series
- [#288](https://github.com/polythings/timelake/issues/288) Last-value index: fit fields added inside a struct column by another engine
- [#290](https://github.com/polythings/timelake/issues/290) Last-value index: rebuild it in tables that lost series to retention
- [#481](https://github.com/polythings/timelake/issues/481) Maintenance: build the last-value index again after another engine's commit
- [#618](https://github.com/polythings/timelake/issues/618) Query: the newest row of some series doesn't use the last-value index
- [#361](https://github.com/polythings/timelake/issues/361) An index that timelake upgrade built isn't sorted, so latest gives a series twice after an append

## History

- 2026-10-12: built in v0 (D18)
- 2026-10-16: insertion time decides the latest row
- 2026-10-19: extended by merging sorted indexes; moved from SPEC.md (spec 6, spec 26) into this spec when the specs
  were regrouped one per feature.
- 2026-12-23: read and extended after another program changed the table's schema
- 2026-12-24: not read once the key was set back (#342)
- 2026-12-23: retention takes out exactly the series whose rows it drops (#281, #19); before, also those whose newest
  row was past the retention in a partition that stayed.
- 2026-12-24: an upgrade's index has the rows that others append while it is built (#308), and is sorted. One that isn't
  is put right by the next append (#361).
- 2026-12-24: not begun in a table whose newest snapshot has no `total-records`, or a wrong 0 (#366); before, the index
  had only the rows from then on.
- 2026-12-25: appends and queries go on without an index that another program deleted (#555), and `maintain` builds one
  that is missing (#481).
- 2026-12-26: queries for the newest rows of some series, or of those with rows since some time, read it too (#618).
- 2027-01-02: so do queries for the newest time, the series, their number, and whether there is any row; setting
  `last-value-index-queries` (#57, decision 87).
- 2027-01-02: a retention is planned again if others have appended rows as old as those it drops, and a published load adds
  its newest rows even if the table has newer ones (decision 87). Before, a series could be missing until its next row.
