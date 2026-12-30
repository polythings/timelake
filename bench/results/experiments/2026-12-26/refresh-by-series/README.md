# What a refresh of a rollup computes again (#638)

The numbers behind [decision 49](../../../../../spec/decisions/0049-refresh-by-series.md), of 2026-12-26.

**Method:** a table of made-up readings on S3, sorted and compacted, with a rollup for each of 1 minute, 1 hour, and 1 day
(count, sum, min, max, avg of two columns, max of a third). Then one of these happens, and the three rollups are
refreshed one after the other, by each way from the same state. A c8gd.2xlarge (8 cores, 16 GB) in the bucket's region
that did nothing else, optimized build. Each refresh begins with nothing in memory.

| Scenario | What came since the last refresh |
|---|---|
| `now` | a minute of readings in 6 appends, none late |
| `late`, `late20` | the same with 2% or 20% of the readings up to 6 hours old, all from a twentieth of the devices |
| `late-merged` | `late`, and a compaction before the refresh |
| `each` | one reading of each device, up to 6 hours old |
| `day` | `now`, and one reading of the day before |
| `copies` | an hour of readings that the table has already |
| `machine` | 50 new devices with a reading a minute for the whole time |
| `delete` | another program deletes one device: it writes all files again without it |
| `shareN` | in each minute of an hour, N% of the devices have a late reading |

## What was built

Three runs for each way, in changing order. `time` is the way of 0.7.0, and `auto` the default. Columns as below, without
the rows written.

- `built-10000.md` and `built-100000.md`: the refresh as it is.
- `built-delete.md`: nine runs of `delete`. After these, `auto` goes by time in that case, so it computes all rows of the
  time then. In the `delete` of the files above, `auto` compared the files as well.
- `built-many-files.md`: a new hour in 2,000 files that aren't compacted.
- `memory.md`: the peaks of memory, measured again on 2026-12-30, with a process for each run. `spread` is there: 2% late
  readings from any of the devices.
- **The column `MB` in the `built-*` files can include the check of the result,** and what the process still held from
  the runs before. Use `memory.md` for memory.
- `built-first-10000.md` and `built-first-100000.md`: the state before several changes. It read the keys of all new files,
  also if whole buckets were computed then (`expired`, `copies`). In `delete` with 10,000 series, more rows were written
  than its limit for finding copies, so all counted as changed. `time` was slower as well.

## The prototype

`prototype-1000.md` and `prototype-10000-100000.md`: one run for each way, and two for `times`, the way of 0.7.0 (`times2`
is the second). The ways are switches of a prototype whose last state isn't kept, so they can't be repeated from its
code. It failed 13 of the rollup tests, so these numbers compare ideas. They don't say what Timelake does.

- **`delete` is wrong for all ways but `times`.** The prototype took the files that the delete wrote for new rows, and
  computed all series.
- `buckets`: whole buckets that have a new row. `bounds`: by the bounds of time and keys of each file. `series`: the time
  that `times` finds, for the series that changed. `spans`: as if each file had an index of its series with the first
  and last time of each. `files`: the keys and times of new files that are live. `lineage`: the same of the files as
  they were appended, before compactions. `ingested`: rows with a later insertion time than the last refresh. `record`:
  as if each commit had kept a list of its series and buckets. `pairs` is `lineage` without a limit from which whole
  buckets are computed. `+diff` writes only rows that differ from the stored ones.
- Columns: seconds, rows computed, rows written, KB read and written, requests, the peak of memory in MB, and `right`:
  whether the number of the rollup's rows and the sums over them are what the readings give, some of them weighted by
  device and bucket (`-`: not checked; `NO` in some, where the last digits of sums differ). That doesn't check each row:
  the random histories in the tests do.
