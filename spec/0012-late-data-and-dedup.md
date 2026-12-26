---
number: 12
title: Late data and dedup on read
area: Writing
status: done
updated: 2026-12-25
versions: [0.5.0, unreleased]
related: [4, 19, 27, 30]
issues: [38, 66, 106]
---

# 12. Late data and dedup on read

**Done** · updated 2026-12-25 · versions 0.5.0, unreleased · milestone: [Exact answers before compaction](milestones/exact-before-compaction.md)
· related: [spec 4](0004-table-contract.md), [spec 19](0019-compaction.md), [spec 27](0027-rollups.md), [spec 30](0030-signal-aggregates.md)
· decision records: [No hidden column with an id of the series](decisions/0004-no-hidden-series-id.md), [New rows can land in objects before they are committed, off by default](decisions/0041-landing-objects.md)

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

**Cold partitions compact sooner (built 2026-10-16, setting `compact-cold-after`).** Inline maintenance rewrites a partition into one sorted, duplicate-free file once its time range ended longer ago than the setting (default 1 hour) and it has more than one file. Backfill into a cold partition triggers the same rewrite after `compact-min-files` new files, not after every append. Dedup on read then only touches the current partitions, and DuckDB sees copies for a shorter time.

**Times ahead of the clock (#532).** A row from the future is an ordinary row: a forecast has them. One from a device with
a wrong clock isn't, and it does harm: it is the newest row of its series in the last-value index until its time has come,
and no retention drops it before.
- **Setting `max-time-ahead`** of the table, off by default for appends: a duration that the time of an appended row may be ahead of
  the writer's clock. Off, since a limit would break tables of forecasts and appends that work today.
- **Both writers** refuse an append with a later row as a whole, with the row's time and the setting in the error. Leaving
  the row out and storing the others would lose data without a word. The rows are checked before the batch ids, as with
  all other errors about them: a batch that the table has, sent again after the limit was lowered, can end with this
  error instead of as a duplicate.
- **The ingest pipeline** ([spec 36](0036-ingest-and-rules.md)) has a place for such a record, the dead-letter table, and
  stores the others. Without the setting it has a limit of one day, since nothing is refused or lost by it: a wrong clock is
  the more common case, and the record can be sent again. The setting of the table wins, whether it is less, more, or
  `off`. The records have a counter of their own (`rejected_ahead_records_total`), so that a table of forecasts whose
  owner doesn't know of the limit is noticed. If the processors need every record of a batch, only a limit that the table
  sets counts: the pipeline's own would reject the data of all devices for the clock of one.
- **The clock** is the one of the machine that ingests, or the stream's, if that says when it got a record. The pipeline
  checks when it reads a batch, against the time of its arrival, and tells the append that it has
  (`AppendOptions::times_checked`). An append that checked again could refuse a row that passed, after a change of the
  setting or of the clock, and it would do so each time it's tried.
- **Rollups** take the buckets of all rows that their raw table has.
- Rows that are in the table stay, and so does what they do to the index. Taking them out is for row deletes
  ([spec 17](0017-deletes.md)).
- Timelake 0.7.0 doesn't know the setting and takes every time.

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
- 2026-12-25: a table can refuse rows that are too far ahead of the clock, with `max-time-ahead` (#532)
