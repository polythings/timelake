---
number: 5
title: File layout and encodings
area: Tables and storage
status: in-progress
updated: 2026-12-26
versions: [0.1.0, 0.6.0, 0.7.0, unreleased]
related: [4, 12, 19, 21, 23]
issues: [33, 44, 74, 76, 131, 608]
---

# 5. File layout and encodings

**In progress** · updated 2026-12-26 · versions 0.1.0, 0.6.0, 0.7.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Fast first queries on object storage](milestones/fast-first-queries.md)
· related: [spec 4](0004-table-contract.md), [spec 12](0012-late-data-and-dedup.md), [spec 19](0019-compaction.md), [spec 21](0021-reader.md), [spec 23](0023-filter-pushdown.md)
· decision records: [Data files stay Parquet, and Vortex waits until Iceberg has it](decisions/0001-vortex-waits-for-iceberg.md), [ZSTD at level 3 is the default codec](decisions/0005-zstd-level-3.md), [Floats are written with a dictionary, and with byte-stream-split where it gets too large](decisions/0006-floats-in-dictionaries.md), [Tables are partitioned by day unless told otherwise](decisions/0007-day-partitions.md)

## Summary

How a Timelake table's data sits in Parquet: time partitions from the contract, files sorted by (series…, time),
1M-row row groups with page indexes, delta-encoded times, dictionary-encoded values (floats falling back to
byte-stream-split) and ZSTD. Parquet stays the format; Vortex was measured and kept for places Timelake owns the read
path.

## Design

### Physical layout defaults (derived from the contract; all overridable)
- **Partitioning:** `<chunk_interval>(time_column)` plus optional `bucket(N, series_id)` or `identity(tenant)`, chosen
  automatically from expected volume.
- **Tiered partition granularity (planned, #131):** Recent data is partitioned by `hour(ts)`. After compaction, older
  data moves to `day(ts)` or `month(ts)`. This uses Iceberg partition evolution plus a rewrite.
- **Sort order:** `(series_key…, time_column)` within each file. This gives excellent compression (delta-encoded
  timestamps, similar adjacent values) and tight row-group statistics for series pruning. The sort order is declared
  in the table metadata only when there are enough files to keep scans parallel (a v0 lesson).
- **File sizing:** Target 128–512 MB files with row groups sized for selective reads. Tunable per table. Row groups
  of 1M rows: page indexes keep single-series reads selective (v0).
- **Pages:** `data-page-rows` rows per data page (default 20,000; 8,192 for files written from JavaScript, where
  compaction holds a page per column of each file it merges, [spec 13](0013-wasm-writes.md)). Built 0.6.0.
- **Writer:** Timelake writes Parquet with its own writer, shared with the WebAssembly writer, encoding each row
  group's columns on threads of their own (0.6.0: the same files byte for byte, compaction of TSBS IoT 2.37 → 1.17 s).
- **Codec:** the codec in Iceberg's `write.parquet.compression-codec` and `write.parquet.compression-level` (ZSTD 3 by
  default; `lz4`, `snappy`, `gzip`, `brotli`, `uncompressed`). Built 0.7.0. A level the codec doesn't have fails the
  write rather than falling back to the default, and creation and `alter` reject an unknown codec or such a level
  (unreleased).
- **Encodings:** Parquet `DELTA_BINARY_PACKED` for the time column, dictionaries for the other columns (floats
  falling back to `BYTE_STREAM_SPLIT` once the dictionary outgrows its page; setting `float-encoding`), and ZSTD.
  Measured 2026-10-19 against `BYTE_STREAM_SPLIT` for floats: IIoT readings a third of the size (366 → 119 MB for 5
  days) at equal or better speed, TSBS DevOps 38% larger but scans up to twice as fast (`high-cpu-all` 274 →
  136 ms), random doubles +5% size and +6% scan time. The dictionary size limit stays Parquet's 1 MiB: 128 KiB was a
  few percent faster on TSBS IoT and made IIoT data three times larger.
- **Whole numbers:** int, long, decimal columns of up to 18 digits, and times other than the time column are encoded
  twice, with a dictionary and as `DELTA_BINARY_PACKED`. Each column chunk keeps the smaller one, the dictionary if they
  are equal (setting `integer-encoding`; `dictionary` and `delta` skip the choice). The series key always has a
  dictionary. Neither is good for all columns: a number that counts up takes 1.9 bytes with a dictionary and 0.004 as
  differences, and 200 different ids of 64 bits take 1.0 and 8.1. IIoT values as decimals take 1.31 bytes instead of
  1.81, and 1.88 as doubles. Encoding takes 36 instead of 25 ns for each value. Appends do it, too, not only merges: up
  to 0.5 ms more for 10,000 rows, for files that are 26% to 43% smaller. Measured 2026-12-26
  ([results](../bench/results/experiments/2026-12-26/README.md)).
- **Row groups with fewer series: rejected** (#635). With 256k instead of 1M rows, files of made-up sensors with a
  calibration are 4% to 14% smaller, but on S3 a query for one series takes about as long, and one for all 24% to 46%
  longer. Chunks of one column side by side would only save the additional requests
  ([results](../bench/results/experiments/2026-12-26/README.md#row-groups-with-fewer-series-635-rejected)).
- **ALP for doubles: put off** (#74). In Parquet since arrow-rs 60, it makes undeclared short decimals smaller (TSBS IoT
  readings 45%), and values with a calibration 62% to 86% larger. A declared `decimal` is smaller in most columns. DuckDB
  can't read ALP yet. To be measured again as a third way for each column chunk once it can
  ([results](../bench/results/experiments/2026-12-26/README.md#alp-in-parquet-74-put-off)).

### What a file says about its order

A data file says in two places what its rows are sorted by:

- **The manifest** names one of the table's Iceberg sort orders (`sort_order_id`). Timelake names the newest one whose
  columns are, by field id, those of the series key and the time, whichever order is the table's default. If the
  metadata has no such order, it names none.
- **The Parquet footer** has the entry `timelake.sorted-by` in its key-value metadata: the field ids of the same
  columns, and of the insertion time if the table has one, written as in the table property `timelake.key-field-ids`,
  such as `{"series-key":[2],"time-column":1,"ingest-time-column":5}`. Every Timelake writer after 0.7.0 adds it to a
  file that it sorted (appends, compaction, and the WebAssembly writer), and leaves it out if the table's metadata
  doesn't tell the field ids. It takes about 80 bytes. The footer's own `sorting_columns` are written as well, for other
  readers.
- **Beside it, `timelake.one-row-per-key`** is `true` if the table had `timelake.dedup` on when the file was written, so
  that no two of its rows have the same series and time, and else `false`.

**What a reader does.** A file is in the order of the key if its manifest entry names an order by the key and its footer
has `created_by` beginning with `timelake `, which every version has written. Copies of a reading are then in the order of
their insertion times. An Iceberg sort order doesn't say that: it has the series and the time only, and another engine
that sorts by it, as Iceberg's Spark writer does since 1.11, can write the newer copy first. The footer is one that a
query reads anyway.

Timelake 0.7.0 and older sort by whatever columns have the names in the settings, and still name the key's order in the
manifest. So the footer also has to name the key's columns, by field id: in `timelake.sorted-by`, or, in a file without that
entry, in the footer's own `sorting_columns`, which these versions number by the columns of the table. That shows a file
from a time when another program had set the key to another column, also after it has set it back (#342).

If a name of a key column has also been another column's, `sorting_columns` aren't enough: after a swap back, 0.7.0 merges
files in the wrong order as if they were sorted, and names the right columns. So in such a table, a file needs the entry
`timelake.sorted-by`.

**Copies of a reading go by the insertion time.** A file from a time with `timelake.dedup` off can have several, the
latest one last. If `timelake.ingest-time-column` names another column by now, as it can after the old one was dropped, the
last one needn't be the latest. So a file with `timelake.one-row-per-key` `false` also needs the insertion time that the
table has now. In a file with one row per key, it doesn't matter. Files of 0.7.0 and older say neither.

Any other file counts as unsorted: queries sort it and remove copies within it, and so does a merge
([spec 19](0019-compaction.md)). A sorted file with `timelake.one-row-per-key` `false` isn't sorted again, but queries
remove the copies in it (#360). Nothing is lost if another program drops the entries; the file is only read more slowly.

### Vortex (Q8, measured 2026-10-11)

Keep a file-format abstraction from day one, for when Iceberg supports pluggable formats. Measured
([`bench/results/VORTEX.md`](../bench/results/VORTEX.md)), via DuckDB and via DataFusion with `vortex-datafusion`:
on local disk Vortex is 20–45% faster, 2.4–4× on single-device queries; on object storage at parity to 1.5× slower with
DataFusion (more requests), 1.3–3× slower with DuckDB (no cache); and its files are larger in our sorted layout. Hence
D16.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D16 | Parquet stays the lake's source of truth (Iceberg-compatible). Vortex is used where Timelake owns the read path and data is local: reader SSD cache, hot tier, edge. Re-evaluate when Iceberg supports Vortex files or Vortex object-store I/O matures (`bench/results/VORTEX.md`). | Proposed ([why](decisions/0001-vortex-waits-for-iceberg.md)) |

## Open questions and issues

- [#33](https://github.com/polythings/timelake/issues/33) Write: bloom filters on high-cardinality tag columns
- [#44](https://github.com/polythings/timelake/issues/44) Write: check whether time-ordered file names concentrate S3 load
- [#74](https://github.com/polythings/timelake/issues/74) Write: ALP encoding for float columns once Parquet and arrow-rs support it
- [#76](https://github.com/polythings/timelake/issues/76) Spike: a time-series file format of our own (research)
- [#131](https://github.com/polythings/timelake/issues/131) Tiered partition granularity: hour for recent data, day or month after compaction

## History

- 2026-10-11: layout defaults; Vortex measured (D16)
- 2026-10-12: built in v0, with its reader lessons (1M-row row groups, sort order declared only with enough files)
- 2026-10-17: own Parquet writer, columns encoded in parallel; `data-page-rows`
- 2026-10-18: codec from Iceberg's write properties
- 2026-10-19: dictionary-encoded floats (`float-encoding`); moved from SPEC.md into spec 6 and spec 20, then into this
  spec when the specs were regrouped one per feature.
- 2026-10-20: a compression level the codec doesn't have is an error, at creation and `alter` too
- 2026-12-24: files record the field ids of the columns that they are sorted by (`timelake.sorted-by`, #305), and whether
  they have one row per key (`timelake.one-row-per-key`, #360). The insertion time is among them, because the setting can
  name another column later.
- 2026-12-26: whole numbers with a dictionary or as differences, whichever is smaller (`integer-encoding`, #55, #608)
