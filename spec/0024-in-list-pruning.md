---
number: 24
title: Pruning with long IN lists
area: Reading
status: done
updated: 2027-01-02
versions: [0.7.0, unreleased]
related: [4, 21]
issues: [103, 121]
---

# 24. Pruning with long IN lists

**Done** · updated 2027-01-02 · versions 0.7.0, unreleased · milestones: [Fast first queries on object storage](milestones/fast-first-queries.md), [Millions of series](milestones/millions-of-series.md)
· related: [spec 4](0004-table-contract.md), [spec 21](0021-reader.md)
· decision records: [No hidden column with an id of the series](decisions/0004-no-hidden-series-id.md), [Long lists of series skip pages, and those from joins do so only on object storage](decisions/0025-long-in-lists.md), [Queries of many series find the rows of these series first](decisions/0081-rows-of-series-first.md), [Files that are merged to remove copies are read in parts](decisions/0088-large-files-merged-in-parts.md)

## Summary

`column IN (…)` filters of more than 20 values skip row groups and pages whose range holds none of the values, which
DataFusion's pruning leaves alone. On object storage the same pruning uses a join's runtime filter, so a dashboard
over a list of devices reads only their pages. Where many rows are left in those pages, the scan finds the rows of the
series first and reads only these of the other columns.

## Design

- **Setting `in-list-pruning`** (on by default; table and session). Literal lists of more than 20 values, and on
  object storage a join's runtime filter, prune row groups and pages by their bounds (#103).
- **Measured** (2026-10-18, IIoT, compacted, local disk): a 100-tag list 54 → 31 ms, a 21-tag list 53 → 26 ms. IIoT
  `energy` on local S3 (20 ms per request): 54 → 26 ms repeated, 204 → 183 ms first run.
- **Setting `series-row-lookup`** (on by default; table and session). For `tag = 'a'` and `tag IN (…)` on columns of the
  series key, the scan reads these columns first, as the numbers of the file's dictionary, and checks each text of the
  dictionary once. Of the other columns, it then reads only the rows it found. Conditions on the time that hold for the
  whole file by its footer aren't checked again. `EXPLAIN` shows `rows_by=[tag]`, and `EXPLAIN ANALYZE` how many
  `series_row_lookups` there were.
- **When it looks up:** if 1,000,000 rows of a file are left after its pages are pruned by series and time, or 50,000 in a
  file of up to 2 MiB behind the block cache. Otherwise the scan works as without the setting, since a lookup waits for the
  store once more ([decision 81](decisions/0081-rows-of-series-first.md)).
- **No hidden `_series_id` column** with the hash of the series, so that lists prune on one integer (Q4):
  [decision 4](decisions/0004-no-hidden-series-id.md).
- **Limit:** DataFusion builds a join's runtime filter list for at most 150 keys
  (`hash_join_inlist_pushdown_max_distinct_values`); past that, a dashboard over thousands of devices prunes by bounds
  only (#121, [the milestone "Millions of series"](milestones/millions-of-series.md)).

## Open questions and issues

- [#103](https://github.com/polythings/timelake/issues/103) Reader: prune row groups and pages for series-key sets of more than 20 values (IN-lists, join filters)
- [#121](https://github.com/polythings/timelake/issues/121) Pruning for dashboards over thousands of devices: join runtime filters cap at 150 keys

## History

- 2026-10-18: built and measured (P8, #103)
- 2026-10-19: moved from SPEC.md into spec 20, then into this spec when the specs were regrouped one per feature.
- 2027-01-02: `series-row-lookup`, for charts of many series.
