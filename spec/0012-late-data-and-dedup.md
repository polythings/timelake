---
number: 12
title: Late data and dedup on read
area: Writing
status: done
updated: 2027-01-02
versions: [0.5.0, unreleased]
related: [4, 19, 27, 30]
issues: [38, 66, 106]
---

# 12. Late data and dedup on read

**Done** · updated 2027-01-02 · versions 0.5.0, unreleased · milestone: [Exact answers before compaction](milestones/exact-before-compaction.md)
· related: [spec 4](0004-table-contract.md), [spec 19](0019-compaction.md), [spec 27](0027-rollups.md), [spec 30](0030-signal-aggregates.md)
· decision records: [No hidden column with an id of the series](decisions/0004-no-hidden-series-id.md), [New rows can land in objects before they are committed, off by default](decisions/0041-landing-objects.md), [Files that are merged to remove copies are read in parts](decisions/0088-large-files-merged-in-parts.md), [Late rows wait beside the file of their day](decisions/0097-late-files-wait.md)

## Summary

Late data is normal: it lands in its time partition and each commit records the ranges it touched. Copies of a row are removed by compaction and on read (the latest write wins by insertion time, then commit order); cold partitions compact sooner so dedup on read only touches recent data.

## Design

### Late and out-of-order data, dedup

- **Late data is normal**, not an error. It is written to its correct time partition. Each commit records the **time ranges it touched** (per partition, optionally per series bucket) in the snapshot summary.
- **Small-file control:** Late data scattered across old partitions creates small files. The compactor prioritizes partitions by *small-file count × query heat*.
- **Rollup invalidation:** The rollup refresher diffs snapshots since its last processed snapshot and recomputes only the affected buckets ([spec 27](0027-rollups.md)). No separate change log is needed.
- **Duplicates and corrections:** IoT devices resend data. Per-table policy:
  - `append` (default for raw): Duplicates are removed at compaction and at read time by the Timelake reader, using `dedup_key` and keeping the latest `_ingest_ts`.
  - `upsert`: Same as `append`, but exposed as a first-class semantic for corrections.
- **Trade-off:** Plain DuckDB may see duplicates in recently written, not-yet-compacted partitions. The Timelake DuckDB extension removes them on read. *Open question Q3 ([#106](https://github.com/polythings/timelake/issues/106)).*

**Built so far (2026-10-16).** The key is `(series…, time)`. The latest write wins: the higher Iceberg data sequence number (commit order), and within one append the later row. An append keeps only the last of equal keys, so every file is free of duplicates on its own. The Timelake reader removes copies on read (*merge* below); compaction merges only runs of files next to each other in commit order, and a merged file keeps the newest data sequence number it replaces. The first version cost 1–4.6× on not-yet-compacted IIoT data ([spec 45](0045-iiot-benchmark.md)), because there nearly every file of a day overlaps every other; see the measurements below for where it stands now.

**Insertion time, `_ingest_ts` (built 2026-10-16, table format 0.3.0).**
- Tables created with a time column get a `_ingest_ts` column (timestamp with time zone, µs, not null) unless created with `ingest_time = false` (`--no-ingest-time`). The table records it in `timelake.ingest-time-column`.
- The writer sets it once per append, to the time the append started, for every row. An input that already has the column (an import keeping the original arrival times) keeps its values.
- The latest write is the highest `(_ingest_ts, commit order)`; tables without the column use commit order alone. Writers with skewed clocks can therefore order copies by their clocks rather than by commit; commit order breaks ties.
- Other engines can dedup with it: `QUALIFY row_number() OVER (PARTITION BY <series…>, <time> ORDER BY _ingest_ts DESC) = 1`. Arrival delay (`_ingest_ts - time`) measures store-and-forward lateness per row.
- It costs little storage (one value per append, run-length encoded). Adding it needs table format 0.3.0: older Timelakes can't open such tables. Existing tables can't gain the column until schema evolution exists.

**Dedup on read strategies** (setting `read-dedup-strategy`, [spec 9](0009-settings.md)):
- **merge** (built): files that may share a key are read with their commit rank, split by a hash of the key, merged in key order per slice, and the last row of each key kept. Only filters on key columns may apply before the merge, so filters on other columns can't prune those files.
- **keys-first** (built 2026-10-16): pass 1 reads only the key columns (and `_ingest_ts` or the rank) of the files that may share keys, restricted by key filters, merges them and lists the older copies as `(file rank, row number in the file)`. Pass 2 is the normal parallel scan with every filter pushed down, anti-joined against that list. Pass 1 reads two or three columns instead of every projected one; pass 2 prunes as freely as a scan without dedup, because the list was built from all rows.
  Until 0.7.0 the list had the key instead of the row's number. A file that holds a reading twice then lost both copies
  (#305). Files that aren't sorted by the key are merged instead (#291).
- **Measured (2026-10-16, IIoT 50 machines × 9 days, before maintenance, laptop):** keys-first was slower on every query (1.3–6×; pass 2's anti-join probe costs more than merging the value columns), so merge is the default and keys-first stays a setting.
- **What made merge cheap:** splitting by the series hash inside the dedup operator (DataFusion otherwise re-sorts each slice), keeping each series whole in one slice so windows and groups by series need no new sort, filtering rows by key filters and a join's runtime filters before the merge, and comparing neighbouring keys column by column instead of row by row. Window queries (`gaps`, `time-above-limit`) then cost the same with and without dedup; scans of every row (`daily-stats`) still cost 2.6×, which cold-partition compaction removes (1.1×), leaving only the newest day to merge.
- **Large files in parts** (setting `read-dedup-in-parts`; by default only without a `memory-limit`, as they take more memory): several partitions read the row groups of a file, each
  an input of the merge, so that they are asked for at the same time. A scan gets at most about as many more inputs as it has
  partitions. Only if no file can have several rows of a key, whose order the merge wouldn't keep. On S3, first queries take 31 to
  68% less time ([decision 88](decisions/0088-large-files-merged-in-parts.md)).

**Cold partitions compact sooner (built 2026-10-16, setting `compact-cold-after`).** Inline maintenance rewrites a partition into one sorted, duplicate-free file once its time range ended longer ago than the setting (default 1 hour) and it has more than one file. Dedup on read then only touches the current partitions, and DuckDB sees copies for a shorter time.

**Late files wait in tiers of their own (unreleased, #66, setting `compact-late-percent`).** Until 0.7.0, every second small file in a cold partition rewrote all of it, so with steady late data each commit wrote the whole day before again. Now the files that come later are merged with each other in size tiers, like those of a current partition. All of them go into the partition's largest file when they have 25 percent of its size, or when no file has come to the partition for `compact-cold-after`. The time is that of the commits, not of the rows. A commit whose snapshot has expired counts as long ago, and so does one with 68 others after it (32 fewer than `max-snapshots`, or half of them if that is more): in a table with many commits an hour, one writer can still be told from the others then. In a partition of more than two target sizes, late files only go into each other, as before. Files not in the order of the key are rewritten at once. Among the appends of several writers, one does it ([spec 20](0020-maintenance.md)). `timelake maintain` still rewrites each partition that has two small files. Options and measurements: [decision 97](decisions/0097-late-files-wait.md).

## Open questions and issues

- [#38](https://github.com/polythings/timelake/issues/38) Reader: deduplicate only files that may overlap, flagged at write time
- [#66](https://github.com/polythings/timelake/issues/66) Maintenance: keep late data for a closed slot in its own tier
- [#106](https://github.com/polythings/timelake/issues/106) Question: may plain DuckDB readers see duplicates before compaction

## History

- 2026-10-16: dedup on read (merge and keys-first), `_ingest_ts`, cold-partition compaction built
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-24: files that aren't sorted by the key are merged with `keys-first` too (#291); it lists older copies by row
  number (#305)
- 2027-01-02: several partitions read a large file that is merged (decision 88)
- 2027-01-02: late files of a cold partition wait in tiers of their own (#66)
