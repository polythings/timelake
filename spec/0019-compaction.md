---
number: 19
title: Compaction
area: Maintenance
status: done
updated: 2026-12-24
versions: [0.1.0, 0.5.0, 0.6.0, 0.7.0, unreleased]
related: [5, 12, 13, 20]
issues: [12, 49, 52, 61, 66, 68, 69, 70, 77, 135, 291]
---

# 19. Compaction

**Done** · updated 2026-12-24 · versions 0.1.0, 0.5.0, 0.6.0, 0.7.0, unreleased · milestones: [v0: a maintenance-free time-series table on S3](milestones/v0.md), [Exact answers before compaction](milestones/exact-before-compaction.md), [Writes from JavaScript](milestones/javascript-writes.md)
· related: [spec 5](0005-file-layout.md), [spec 12](0012-late-data-and-dedup.md), [spec 13](0013-wasm-writes.md), [spec 20](0020-maintenance.md)

## Summary

Compaction merges small files into large ones sorted by (series…, time), removing copies of rows (the latest write
wins), so tables stay fast without Glue or Spark jobs. It is a streaming k-way merge with memory of one batch per input,
shared by the engine and the WebAssembly writer. Inline compaction is size-tiered; cold partitions are rewritten into
one file.

## Design

- **What it does:** merges small files, re-sorts by `(series_key…, time_column)`, applies dedup, and (planned)
  coarsens partitions for old data ([spec 5](0005-file-layout.md)).
- **Size-tiered (D19):** inline compaction merges at least `compact-min-files` files of a similar size within a
  partition, keeping write amplification logarithmic under micro-batches. Explicit `timelake maintain` rewrites each
  partition into one sorted, deduplicated file.
- **Commit order (fixed 0.5.0):** compaction merges only runs of files next to each other in commit order, and a merged
  file keeps the data sequence number of the newest file it replaces, so an older write can never win over a newer one
  ([spec 12](0012-late-data-and-dedup.md)). For the same reason, a commit's files in a partition are merged with older
  files all together or not at all, also where a large group is cut into parts (unreleased, #362): a file left beside
  the merged one would have the same sequence number, and could have the later write of a key. Files that stay for that
  reason are merged with each other: those of one commit of Timelake have no key in common. Those of another engine can,
  and no order is defined among such rows ([spec 12](0012-late-data-and-dedup.md)).
- **Cold partitions (0.5.0, setting `compact-cold-after`):** once newer data is that far (default 1 hour) past a
  partition's end, inline maintenance rewrites it into one sorted, duplicate-free file when it has more than one file.
  Dedup on read then only touches the current partitions.
- **Not past the retention (unreleased):** files that retention is about to drop, or keeps for a rollup, are left as they
  are ([spec 27](0027-rollups.md)). That is a whole partition, unless other files in it have later rows (#347): those
  are merged with each other, but not across a file that is past the retention.
- **Columns by field id (unreleased, #291):** another program may have renamed, swapped, dropped, or added columns since
  a file was written. Compaction gives the file's footer the names of today by field id (`timelake_format::columns`),
  reads the columns the table has, and leaves out dropped ones. It rewrites a file only if every value ends up in its
  column for certain. These files stay, and the report lists them in `files_unmatched`:
  - without field ids, or without any on the fields of a struct, if a name there has meant more than one column or
    field, unless Iceberg's name mapping tells;
  - with field ids on some columns only, if a column without one has a name that a column of the table has or had;
  - with field ids on some fields of a struct only, whatever the names of the others are;
  - without a column that isn't null in older rows (required, or with an `initial-default`);
  - with a struct whose fields differ from the table's (#288), or a type that has no conversion that keeps every value.

  Nothing is merged across a file that stays, so the commit order of copies holds: the files before and after it are
  merged on their own. In a table whose columns never changed, no footer is read for this while planning. If a group
  there turns out to hold such a file, the other groups are merged, and the rest is planned again with the footers, or
  by the next run if this one has a limit of bytes and has used some. `timelake upgrade` always plans with the
  footers, so a group that stays is no step of it.

  **Not detected:** a column that was renamed and renamed back, or added, dropped, and added again, after which the
  schema in between was removed. Iceberg's Java library uses that schema's id again, so the history looks complete. A
  file without field ids from in between is then matched by name.
- **Which files are in the order of the key (unreleased, #305):** a table can have several sort orders, and another
  program can make one the default that isn't the key's. A file is in order only if the order it names has exactly the
  key's columns, by field id, ascending with nulls first, and if Timelake wrote it (`Contract::in_key_order`,
  [spec 5](0005-file-layout.md)). A merge looks at the footer of each file that it reads, which it has anyway, and any
  other input is checked, and sorted if it has to be (streaming compaction, below). Queries go by the same
  function ([spec 21](0021-reader.md)). Files that Timelake writes name the newest order by the key, not the table's
  default. If the metadata has none, they name none, and compaction then rewrites no file only for being unsorted: the
  new one couldn't say that it is sorted either.

  **The plan goes by the manifest** (`MaintainOptions::takes_for_sorted`), so that it needs no footers. An unsorted file
  that is alone in its partition is rewritten by a full compaction, but not one of another engine that names the key's
  order, nor one written while `timelake.dedup` was off: only their footers would tell. Queries remove the copies in them
  each time.

  **An append rewrites no file for its order alone.** Timelake 0.7.0 and older name the table's default order in every
  file. If another program changed the default, each of them counts as unsorted, and since a cold partition is rewritten
  whole, the first append after the upgrade would rewrite the whole table. So the compaction of an append goes by sizes
  only, and takes every file for sorted until a merge reads its footer.
- **Sort order after a rename (unreleased, #291, #305):** Timelake 0.7.0 and older sort by the names. After a swap, their
  files are sorted by the wrong column and still name the key's sort order. After a swap back, they merge such files as if
  they were sorted, and the result looks right in everything it records. So newer versions write the field ids of the
  columns they sort by into the Parquet footer (`timelake.sorted-by`). If a name of a key column, now or
  before, has also been another column's, or if the metadata no longer has every schema and can't tell, only a file with
  the key's ids there counts as sorted. The plan of a full compaction (`maintain`, `upgrade`) then reads the footers, and
  each older file is rewritten once. Without the ids no file of such a table could count, and each run would rewrite all
  of them. An append reads no footers for its plan, as above. When it merges older files because of their size, their
  footers say that they have to be sorted first. A plain rename isn't such a case: 0.7.0 doesn't find the column then,
  and stops with an error. After the two renames that aren't detected, a file from in between counts as sorted.

### Streaming compaction (decided 2026-10-17, built in the engine 2026-10-17)

**Status:** the engine compacts by streaming merge (`timelake_format::merge`, `maintain.rs`). Full compaction of TSBS
IoT, 72 hourly files into 3 days: 3.65 → 2.37 s, peak memory 1.95 → 0.53 GB, identical output
([`bench/results/PERFORMANCE.md`](../bench/results/PERFORMANCE.md)). Per open input about 10 MB (its row group).
Writing was 80% of the time on one thread; the shared file writer (`timelake_format::file`) now encodes columns in
parallel: 2.37 → 1.17 s, byte-identical files. The shared maintenance (WASM) adds the byte cap per run and page-window
reads by the offset index ([spec 13](0013-wasm-writes.md)). Both writers merge at most 24 files at once (a larger group
in balanced parts, which the next run merges; unreleased in the engine), planned by the same function
(`timelake_format::maintain::compaction_plan`), so a table compacts to the same files whichever writer runs it. On inputs that alternate
series by series (5-minute batches of every device), gathering rows in one pass and galloping over runs made the merge
up to 5× faster (10 M rows of two inputs 13.9 → 2.6 s, 0.7.0).

**Why.** Compaction read every file of a run into memory, concatenated, sorted, and deduplicated it, so its memory
grew with the partition: fine on a server, too much for a 128 MB Cloudflare Worker, and wasteful everywhere.

**Design.** Every data file Timelake writes is sorted by the write order `(series…, time, insertion time)` and free of
duplicates on its own ([spec 12](0012-late-data-and-dedup.md)). Compaction becomes a k-way merge of its input files:
- Each input is read as a stream of small batches; the merge keeps the next batch of each input and emits rows in
  write order. Inputs are taken in commit order. Among rows with the same `(series…, time)`, the one with the
  later insertion time wins, then the later commit, as before.
- Duplicates are dropped as they meet: the last row of each `(series…, time)` is kept when dedup is on.
- Outputs larger than an upload part go up as multipart uploads.
- An input that isn't known to be in the key's order (from another engine, or from an older version after a name moved)
  is read twice (`timelake_format::sort`, unreleased). First only its key columns: if they are in order, the file is
  streamed like any other. Most files of a table whose key was renamed are. If not, its rows are sorted: in one go if
  they fit into memory, and otherwise in runs of 128 MiB in Arrow's format (16 MiB in WebAssembly), which are merged.

**Memory (unreleased, #448).** What a merge holds of its files is counted, and limited by `compact-memory`: by default
three times `target-file-size-bytes`. The merges of a run share the limit. What counts:
- **Of a file in order: a compressed row group, some rows, and some open readers** (`timelake_format::windows`). Rows are
  read in windows of 20,000 in the engine and 8,192 in WebAssembly, or a half, a quarter, or an eighth of that where rows
  are wide. The engine holds three windows of a file, since it reads ahead, and the shared writer two. The footer tells
  the size of all of this. Rows are counted in the types that the table's columns have in Arrow: a decimal of a few
  digits has 16 bytes there and 4 in the file, and a column that the file lacks is as large as any other. Before, each file had a Parquet reader of all its columns, and each of these holds a
  decompressor, a page, and a dictionary, whatever the size of the file: with 24 files of 100 columns, that is 2,400 of
  each, and far more than the rows. Now columns are decoded one after the other. Without a reader that stays open, a page
  that is larger than a window is decompressed again for each window, and so is the dictionary. The engine keeps up to
  16 MiB of readers open per file, which saves that for all but very wide files; WebAssembly keeps none. The shared
  writer also fetched each page with a request of its own, thousands for a merge of wide files; now it fetches a row
  group with one.
- **Of a file that has to be sorted: all its rows.** If the rows of all these files fit in Arrow's format, going by their
  footers, they stay like that, and the engine sorts the files side by side. If not, the runs are held as compressed
  Parquet, which mostly takes one to two times the size of the file, and files are sorted one after the other. That is
  why the limit is three times the target size: one file of that size fits. Texts that repeat take more, up to five
  times, since the runs have no dictionaries.

What comes on top is the same for any number of files: the rows being sorted, and the row group being written. Its rows
wait in Arrow's format, up to 16 MiB in WebAssembly, and are then encoded one column after the other, since each open
encoder holds a compressor and a dictionary, too.

**Measured** (c8gd.2xlarge, 8 cores, local disk, one full `timelake maintain`, CPU time and peak of the process):

| Files, rows of each, and numbers in a row | Before | Now |
|---|---|---|
| 24 not in order, 160,000 × 102, 180 MB | 3.2 s, 12.9 s CPU, 5.5 GB | 4.6 s, 15.7 s CPU, 1.5 GB |
| 24 not in order, 50,000 × 7, 5 MB | 0.18 s, 0.55 s CPU, 204 MB | 0.16 s, 0.51 s CPU, 170 MB |
| 1 not in order, 400,000 × 102, 18 MB | 0.84 s, 1.47 s CPU, 1.1 GB | 0.79 s, 1.43 s CPU, 0.9 GB |
| 1 not in order, 4,000,000 × 3, 4 MB | 1.43 s, 1.69 s CPU, 584 MB | 1.41 s, 1.67 s CPU, 452 MB |
| 24 in order, 160,000 × 102, 206 MB | 2.4 s, 9.6 s CPU, 1.2 GB | 2.4 s, 10.0 s CPU, 1.0 GB |
| 24 in order, 50,000 × 7, 16 MB | 0.14 s, 0.36 s CPU, 168 MB | 0.15 s, 0.38 s CPU, 187 MB |
| 4 in order, 1,000,000 × 20, 60,000 different values, 164 MB | 1.02 s, 4.20 s CPU, 547 MB | 0.99 s, 4.16 s CPU, 583 MB |

The first row is the case in which the rows don't fit into the limit as they are. It takes 1.2 times the CPU for less than
a third of the memory. The codec of the runs decides both how much CPU that takes and how many files fit:

| Runs of 128 MiB, first row | CPU | Peak | Size of a run, by the size of its file |
|---|---|---|---|
| ZSTD level 1, batches of 8,192 rows (chosen) | 1.23 × | 1.5 GB | 0.8 to 1.8 times, up to 4.8 if few texts repeat |
| ZSTD level 1, batches of 4,096 rows | 1.32 × | 1.4 GB | the same |
| LZ4, batches of 8,192 rows | 1.07 × | 1.4 GB | 1.0 to 3.5 times, up to 11.7 if few texts repeat |
| LZ4, batches of 4,096 rows | 1.10 × | 1.3 GB | the same |

ZSTD it is, since more files fit into a merge, and a file that fits doesn't stay behind. ZSTD with runs of 64 MiB took 1.4
times the CPU and 1.8 GB, and with 192 MiB 1.3 times and 1.4 GB.

A lower limit lowers the peak by less than the difference, since the limit is only the files' share. Most of what is left
is memory that the process has freed: glibc keeps it for each thread. Measured with 2 cores of an m8gd.8xlarge, 24 files
of 160,000 × 102, not in order and in order, CPU time and peak:

| | Not in order | Not in order, `MALLOC_ARENA_MAX=1` | In order | In order, `MALLOC_ARENA_MAX=1` |
|---|---|---|---|---|
| Before | 12.7 s, 5.0 GB | 12.1 s, 2.6 GB | 9.4 s, 1.3 GB | 10.2 s, 1.1 GB |
| Now, 768 MiB (default) | 15.6 s, 1.6 GB | 16.7 s, 0.9 GB | 10.0 s, 1.1 GB | 10.9 s, 1.0 GB |
| Now, 128 MiB | 17.5 s, 1.4 GB | 17.8 s, 0.6 GB | 9.6 s, 1.0 GB | 10.1 s, 0.7 GB |

Row groups of 131,072 instead of 1,048,576 rows made no difference.

With `0`, nothing is merged. The TypeScript writer has a limit of its own, 24 MiB, since a Worker has 128 MB for
everything.

**A merge in pieces** (`timelake_format::maintain::Pieces`, both writers). Nobody knows how much a compressed run takes
before it is there, so the plan can't tell how many files fit. Files are taken in commit order. When the next one doesn't
fit any more, the ones so far are merged, up to the last commit that is complete, and the rest goes on in the next piece.
The pieces are merged one after the other and committed together. If there is more than one, `more_to_compact` is set: the
next run merges them. A file stays if it doesn't fit on its own, or if no two files next to each other fit. Nothing is
merged across it, and the report names it (`files_too_large`), so that somebody can merge it where there is more memory.
A merge doesn't notice that an input is out of order: it would keep older copies of readings, in a file that says that
it's sorted. So a file that had to be sorted and comes to its merge without its sorted rows is an error, and debug builds
check the order of every input.
An append is answered either way. The next append looks at the footers of these files again, and reads no rows of them if
they are in order.

The merge is a state machine with no I/O (it says which input needs its next batch, and takes batches as they come),
  so the engine (async, object store) and the WASM writer (JS store) run the same code.

**Optimizations to try, kept if measured faster:**
- Runs, not rows: where the current batch of one input ends before the next key of every other input, the whole run
  is emitted as a slice, without comparing rows one by one (found by binary search on row-encoded keys). Time-series
  files mostly cover different series or times, so most of a merge should be runs.
- Copy without decoding (#135): a whole row group, or a whole file, whose key range overlaps no other input is copied
  to the output as encoded column chunks. This needs each file's (or row group's) first and last composite key; the
  per-column bounds in Iceberg metadata are too weak for a multi-column series key. If it pays off, the format gains
  them (below).
- Parallel decoding of inputs on native targets.
- Smaller read batches and row groups where memory is tight (WASM), as settings.

**Format extensions considered** (added to the table format only if a measurement needs them; readers that don't know
them ignore them):
- In each data file's Parquet key-value metadata: `timelake.sort` (the write order) and `timelake.unique = true` (no
  two rows share `(series…, time)`), so compaction and dedup on read can trust a file without the table's history.
- Per data file in the head (and per row group in the footer metadata): the first and last composite key, for copying
  non-overlapping inputs without decoding.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D19 | Inline maintenance uses **size-tiered compaction** (merge ≥ N files of similar size within a partition) to keep write amplification logarithmic under micro-batches. Explicit `maintain` rewrites each partition into one sorted, deduplicated file. | Accepted |

## Open questions and issues

- [#12](https://github.com/polythings/timelake/issues/12) Maintenance: compact partitions whose files overlap, not only small files
- [#49](https://github.com/polythings/timelake/issues/49) Maintenance: check a rewrite before committing it
- [#52](https://github.com/polythings/timelake/issues/52) Maintenance: commit compaction per group, with a byte budget
- [#61](https://github.com/polythings/timelake/issues/61) Tests: property tests for compaction planning, merge and dedup
- [#66](https://github.com/polythings/timelake/issues/66) Maintenance: keep late data for a closed slot in its own tier
- [#68](https://github.com/polythings/timelake/issues/68) Maintenance: rewrite each byte at most once in routine compaction
- [#69](https://github.com/polythings/timelake/issues/69) Maintenance: rewrite only the large files a small file overlaps
- [#70](https://github.com/polythings/timelake/issues/70) Maintenance: grow the default target file size with table size
- [#77](https://github.com/polythings/timelake/issues/77) Research: compaction, layout and encodings: tracking issue
- [#135](https://github.com/polythings/timelake/issues/135) Compaction: copy row groups that overlap no other input without decoding
- [#291](https://github.com/polythings/timelake/issues/291) Older data files are read by column name: a rename gives nulls, and compaction after a swap writes values into the wrong columns

## History

- 2026-10-12: size-tiered inline compaction built in v0 (D19)
- 2026-10-16: merges only files next to each other in commit order; cold partitions compact sooner
- 2026-10-17: streaming compaction, columns encoded in parallel
- 2026-10-18: merge up to 5× faster on interleaved inputs
- 2026-10-19: moved from SPEC.md into spec 15, then into this spec when the specs were regrouped one per feature.
- 2026-10-20: one compaction plan for both writers; the engine merges at most 24 files at once too.
- 2026-12-23: a file's columns are found by field id; a file that can't be matched stays (#291).
- 2026-12-24: partitions past the retention are left as they are; a commit's files are merged with older ones all together
  or not at all (#362).
- 2026-12-25: what a merge holds of its files is limited by `compact-memory`. Files are read a row group at a time and
  decoded column by column; those that aren't in order are sorted in runs (#448).
- 2026-12-24: a file is sorted if the order it names is the key's, and, once a name of a key column has moved, if its
  footer has the key's field ids (#305).
