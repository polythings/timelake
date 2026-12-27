---
number: 15
title: Backfill
area: Writing
status: in-progress
updated: 2026-12-26
versions: [unreleased]
related: [2, 14, 16, 19, 27]
issues: [679, 680]
---

# 15. Backfill

**In progress** · updated 2026-12-26 · versions unreleased · milestones: [Data lifecycle](milestones/data-lifecycle.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 2](0002-commits.md), [spec 14](0014-hot-tier.md), [spec 16](0016-import.md), [spec 19](0019-compaction.md), [spec 27](0027-rollups.md)
· decision records: [History is written beside the table and published at once](decisions/0048-staged-loads.md)

## Summary

Load months or years of history into a table that is in use: written in the final layout beside the table, published in one commit, resumable, with rollups refreshed afterwards. Existing rows win on conflict by default. What it costs should depend on the rows that are loaded, not on the size of the table.

## Design

Backfill means loading historical data (months to years) into a table, usually *while live ingestion continues*. Common IoT cases:
- Onboarding a site that already has a historian (PI, Ignition, …)
- Migrating from TimescaleDB, InfluxDB, or S3 Tables + Glue
- An edge gateway flushing days of buffered data after an outage
- Reprocessing a range after a calibration fix

**Goals:**
- One command.
- No small files.
- No disruption to live ingestion or queries.
- All-or-nothing visibility.
- Resumable.
- Rollups correct afterwards.
- No false alarms.

### A staged load

`Table::load(id)` begins a load or goes on with it. Its state is in objects under `<table>/ingest/<hash of the id>/load/<table id>/`, a folder that dropping the table deletes:

1. **Add.** `Load::add(name, rows)` sorts the rows, splits them by time partition, and writes them to data files where the table's own are. No snapshot names them. An object with the newest row of each series follows, and then `parts/<hash of the name>/v1.json`, which names the files. Only that object makes the part count, and it is written if absent. So a part is there completely or not at all, and once. Any number of processes can add parts.
2. **Close.** `Load::publish` writes `publish/v1.json`, if absent, with the list of the parts and the choice for conflicts. From then on, the load takes no more parts, and any process can go on with publishing. A part that is added meanwhile finds that object after its own, and takes itself back.
3. **Merge.** The files of each time partition are merged into one, up to the target size. A partition with one file keeps it.
4. **Commit.** One append commits all files, with the batch id `load:<id>`. A run that comes later finds the id and commits nothing, as long as the table keeps batch ids (`batch-id-retention`).
5. **Rollups and cleaning up.** The table's rollups are refreshed. Then the merged files and the state are deleted, `publish/v1.json` last: while it is there and parts are missing, nobody publishes what is left.

A live append has no commit of the load to compete with until step 4, and nothing of it to compact.

**Rejected: an Iceberg branch.** The first plan staged the files on a branch. Each part would then be a commit to the table's metadata, which competes with the live appends as a plain append does. Expiry, compaction, and other engines would have to know the branch, and publishing would still have to merge the files. Objects of their own cost no commit ([record 48](decisions/0048-staged-loads.md)).

### Rows that the table has too

| `on-conflict` | Which row counts | For |
|---|---|---|
| `existing` (default) | the table's | history, catching up after an outage |
| `loaded` | the loaded one | corrections |

"The table's" are the rows that it has when the load is committed, not when it was begun. So rows that another program deletes while the load is written, by writing files anew without them, are loaded if the load has them. Rows that arrive later replace loaded ones, as after any append. Rows that are appended while the load is being published are decided by their insertion time, so they count; in a table without that column, by the order of the commits. Of two rows within a load, the one with the later insertion time counts, which is the one that was added last. Without `dedup`, both rows stay.

- **Where rows can meet:** in a live file whose times overlap those of the loaded files of a partition, and only for series of which the last-value index has a time at or after the first loaded one. New series, and rows newer than all of their series, meet nothing: their files are committed as they are, and no data is read for that.
- **`existing`:** the merge reads the keys of those series in the live files too, and leaves out loaded rows that have an equal. A live file whose rows were all inserted after the loaded ones isn't read, since its rows count anyway.
- **`loaded`:** if a live file has a later insertion time than the loaded rows, they are rewritten with the time of publishing as theirs. Nothing of the table is read. Without an insertion-time column the later commit counts, and that is the load's.
- **While it commits:** if another writer commits first, the load looks at what is new. Only files that can have the same series and time, and don't count anyway by their insertion time, make it merge those partitions again. After a rollback or a delete by another engine, it begins again with all partitions that met rows.
- The last-value index gets a loaded row only if the table has none of that series as new.

### Loads that nobody ends

`Table::loads` lists them, from one listing of `<table>/ingest/`. `Load::discard` writes the object that ends the load, and then deletes its files. A process that still adds parts gets an error, at the latest when it publishes: parts that it added or saw are missing. `Table::discard_loads(idle)` does it for all that got no part for that long. Maintenance doesn't delete them by itself, and a program that removes orphan files has to leave the files that a load names ([#50](https://github.com/polythings/timelake/issues/50)). Once publishing has begun, a load can only be published, since its commit may be in the table.

### Interactions with the rest of the system

- **Rules and alarms:** rules look at rows that come through `timelake-ingest`, so a load raises nothing.
- **Retention:** a load doesn't apply it. The next maintenance drops partitions that are past it, loaded ones too.
- **Compaction:** the files are compacted already. A partition that had live files gets one more.
- **Delete files:** Timelake doesn't write to a table that has some, and so doesn't load into it either.

### Interfaces

```bash
timelake load iot.sensor history/*.parquet
timelake loads iot.sensor --discard-idle 7d
```
```python
load = lake.table("iot.sensor").load("pump-7")
load.add("2024", rows)
load.publish()
```

### Not built

- **Refresh of long ranges.** The rollups are refreshed a day at a time after a load, or after their definition changed. Measured, windows of several days are faster, and their size has to follow the memory (#679).
- **Dry run:** row count, time range, overlap with existing data, rows that fall outside retention, and estimated cost.
- **Publishing chunk by chunk** for very large jobs, such as a month at a time.
- **`replace`** for a series and a range of time: reprocessing that also removes rows. It needs [deletes](0017-deletes.md).
- **`fill_gaps`:** only into spans of a series that have no data.
- **Columns and time zones** mapped by the command, and **sources** other than files: see [import](0016-import.md).
- **SQL**, and bulk data from live senders that `timelake-ingest` recognizes and stages by itself.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D9 | Backfill is a first-class operation: one command, final layout on write, staged beside the table, atomic publish; existing rows win on conflict by default ([spec 15](0015-backfill.md), [record 48](decisions/0048-staged-loads.md)) | Accepted |

## Open questions and issues

[#679](https://github.com/polythings/timelake/issues/679): the refresh of rollups over long ranges, and the limit of what a live append does.
[#680](https://github.com/polythings/timelake/issues/680): adding a rollup to a table with history.

## History

- 2026-10-11: D9 accepted (SPEC.md §8.4); Q14 and Q15 resolved
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 10; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-26: staged loads built (#679), with their state in objects of their own instead of an Iceberg branch.
