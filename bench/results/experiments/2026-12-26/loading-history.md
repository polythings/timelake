# History loaded into a live table: four ways (#679)

What it costs to load a year of history that comes in 1,000 batches, in a random order, into a table that another process
appends to every second. For [record 48](../../../../spec/decisions/0048-staged-loads.md).

**Method:** `timebench backfill --cases many-batches` ([`../../../README.md`](../../../README.md)). The table has 2,000
series with a reading every 10 minutes for a year (105 million rows), and an hourly and a daily rollup. Each batch has a
week of 5 new series, 5.0 million rows in all. The live process appends a reading of every series, 1 s after its last
append ended. A c8gd.2xlarge in the bucket's region that did nothing else, S3, 2026-12-26. The data is made up.

- **`inline`:** 1,000 appends, each with its maintenance. That is the default.
- **`deferred`:** 1,000 appends without maintenance, one maintenance at the end. The live appends do theirs.
- **`staged`:** 1,000 parts of one load (`Table.load`), published at the end.
- **`once`:** all rows in one append. They have to fit into memory.

The code was that of the branch for #679 on main at f9f689b15, before a load had a choice for conflicts and before it
looked for rows that the table has too. The loaded series were new, so there were none.

| | `inline` | `deferred` | `staged` | `once` |
|---|--:|--:|--:|--:|
| Runs | 1 | 5 | 4 | 1 |
| Until queries see all rows, s | 800 | 142–143 | 94–100 | 1.4 |
| Until the rollups have them, s | 821 | 197–211 | 145–154 | 48 |
| Until everything is compacted, s | 823 | 234–257 | 148–155 | 49 |
| Requests of the loading process | 58,543 | 28,904–33,991 | 15,310–15,357 | 1,891 |
| Their price, $ | 0.18 | 0.080–0.082 | 0.051 | 0.004 |
| Peak memory of the loading process, MB | 1,802 | 1,934–2,382 | 1,335–1,401 | 1,419 |
| Data files before the maintenance | 376 | 4,754–7,308 | 367–374 | 366 |
| Rows written again by the loading process, million | 2,088 | 113, or 0.1 where a live append did it | 0.4 | 0 |
| Live appends during the load | 571 | 2 (one run) | 138–147 | 46 |
| Their median, s | 0.40 | 120 | 0.10 | 0.13 |
| The slowest live append, s | 28.4 | 177 | 9.3–10.0 | 9.6 |
| **Runs in which a live append failed** | 0 of 1 | **4 of 5** | 0 of 4 | 0 of 1 |

In every run, the table and both rollups had each loaded reading once, and the rollups were equal to ones computed anew.

- **`deferred` starves the live writer.** The loading process commits without a pause, and the live process loses each
  race for the next version until it gives up after 60 s with a `ConflictError`: those rows aren't in the table
  ([#715](https://github.com/polythings/timelake/issues/715)). In the first four runs, the error ended the live process,
  so they have no times of it. The benchmark records failed appends since. In the fifth, both live appends came through,
  after 177 s for the slower one, and the maintenance of one failed.
- **`staged` has two parts:** 90 to 96 s for writing the 1,000 parts one after the other, and about 4 s for publishing.
  The refresh of the rollups then takes 51 to 53 s, a day at a time.
- **The slowest live append with `staged`** is the first one after publishing. It merges the loaded files with the
  table's by itself, 113 million rows: 9.0 of its 9.3 s in the run that was looked at.

**Not measured here:** loaded rows that the table has too, a store that isn't S3, several loading processes, and larger
batches.

Runs: `runs/loading-history/`, one file per run, named by its start (UTC) and way. `141029Z-staged` and the runs `inline`
and `once` had other cases in the same file.
