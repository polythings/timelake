---
number: 8
title: Table format versions and upgrades
area: Tables and storage
status: done
updated: 2026-12-24
versions: [0.3.0, 0.4.0, 0.5.0, unreleased]
related: [2, 7, 44]
issues: [25]
---

# 8. Table format versions and upgrades

**Done** · updated 2026-12-24 · versions 0.3.0, 0.4.0, 0.5.0, unreleased · milestone: [Installable, upgradable, switchable](milestones/upgrades-and-settings.md)
· related: [spec 2](0002-commits.md), [spec 7](0007-table-head.md), [spec 44](0044-timebench.md)

## Summary

Tables record a table format version, a semantic version of its own separate from Timelake's, so a Timelake refuses
tables it can't read or write correctly. `timelake upgrade` brings tables to the current format without data loss, as
ordinary commits that `timelake rollback` can undo.

## Design

- **Table format version** `timelake.format-version`, separate from the software version and a semantic version of
  its own, so compatible changes don't run the number up. A patch bump is compatible both ways. From 1.0, a minor
  bump breaks older writers (they refuse to write) and a major bump older readers (they refuse to read); before 1.0,
  as in Cargo, a minor bump breaks both. Every Timelake reads and writes older formats. The integer `N` written by
  Timelake 0.3.0 reads as `0.N.0`; tables without the property are 0.1.0. Decided 2026-10-14, after 0.3.0 had
  shipped integers. Refusing to read is the simple rule for now; reading a newer format as plain Iceberg (ignoring
  the head and index) is the alternative if refusals get in the way.
- **History:** format 0.2.0 (Timelake 0.3.0/0.4.0: the head), 0.3.0 (Timelake 0.5.0: the insertion-time column), 0.3.1
  (unreleased: the field ids of the key columns, [spec 4](0004-table-contract.md)).
  The format version is managed by Timelake (create, upgrade) and can't be set by hand.
- **`timelake upgrade`** (`Table.upgrade()` in Python and Rust) records the format version, writes down what retention
  dropped before there was a record of it ([spec 27](0027-rollups.md)), builds a missing last-value index, rewrites
  unsorted or small files and writes the head. Each step is an ordinary commit, older snapshots stay for 7 days
  (`--keep-snapshots`, table property `timelake.keep-snapshots-until`), and `--dry-run` shows the plan. **`timelake
  rollback <table> <snapshot>`** (`Table.rollback()`) brings back the rows and files from before. The properties stay,
  and what they say about retention is true of the earlier snapshot, too. Upgrading doesn't add columns
  (`_ingest_ts`): a table's columns are fixed at creation until schema evolution exists.
- **Beside the last release:** an upgrade doesn't reach every process at once, so two versions use the same tables for a
  while. `timebench compat` ([spec 44](0044-timebench.md)) lets this version and the last release append to, maintain, and
  read the same tables in turns, for 16 kinds of tables and each form of the head, and compares every answer with the
  rows (those of rollups with the same query of the table itself, by this version). A part of it runs in CI, all of it
  before a release. A format version says what is meant to work; this checks what does.
- **Releases** follow the same semantic-versioning rules; how they are cut and published is in
  [releases](releases.md).

## Open questions and issues

- [#25](https://github.com/polythings/timelake/issues/25) CI: declare compatibility on changes to persisted formats. A test beside the last release checks it since 2026-12-24; whether commits should also declare it is open.

## History

- 2026-10-14: format version and `timelake upgrade` (0.3.0); semantic format versions (0.4.0)
- 2026-10-17: format 0.3.0, the insertion-time column (0.5.0)
- 2026-10-19: moved from SPEC.md into spec 30, then into this spec when the specs were regrouped one per feature.
- 2026-12-23: a lake written by each release since 0.1.0 is read, upgraded, and maintained in the tests (#24)
- 2026-12-24: format 0.3.1, `timelake.key-field-ids` (#295)
- 2026-12-24: this version and the last release use the same tables in a test (#25)
