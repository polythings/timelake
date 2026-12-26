# Experiments of 2026-12-26: days in a time zone, from rollups (#596)

What a report by local days costs from rollups in UTC, beside the raw rows and beside UTC days, and whether queries
without a time zone became slower. The decision is in [record
40](../../../../spec/decisions/0040-local-days-from-utc-rollups.md).

**Method:** [`bench/scripts/local_days.py`](../../../scripts/local_days.py) on a c8gd.2xlarge (8 cores) that did nothing
else, on its local disk. Made-up readings of 1,000 series, one a minute for 32 days (46 million rows, 32 files), and
rollups of 1 hour and 15 minutes. Each report has the count, average, minimum, maximum, first, and last value of each
day. The queries take turns, and the first round doesn't count. Medians of 8 rounds. The answers from the rollups and
from the raw rows were compared in each round, without the average, whose last digit depends on the order of adding.

## From rollups and from the raw rows

| Days | From rollups, ms | Of that, the plan | Read | From the raw rows, ms | Of that, the plan | Read |
|---|--:|--:|--:|--:|--:|--:|
| in UTC, 1 series | 10.5 | 9.03 | 1.3 MB, 4 files | 8.2 | 4.53 | 1.8 MB, 32 files |
| from 6:00 in Chicago, 1 series | 11.4 | 10.25 | 1.2 MB, 4 files | 8.0 | 4.14 | 1.8 MB, 32 files |
| in UTC, 10 series | 13.6 | 10.57 | 4.4 MB, 4 files | 19.0 | 5.28 | 12.0 MB, 32 files |
| from 6:00 in Chicago, 10 series | 14.9 | 11.58 | 3.7 MB, 4 files | 19.7 | 5.03 | 12.0 MB, 32 files |
| in UTC, 1,000 series | 41.9 | 8.23 | 13.4 MB, 4 files | 256.2 | 4.25 | 77.3 MB, 32 files |
| from 6:00 in Chicago, 1,000 series | 36.8 | 9.17 | 8.6 MB, 4 files | 316.9 | 3.94 | 77.3 MB, 32 files |
| in UTC, joined with 1,000 sites | 40.5 | 10.99 | 8.6 MB, 5 files | 298.6 | 5.22 | 77.3 MB, 33 files |
| from 6:00 in Chicago, from the table of sites | 52.4 | 22.79 | 8.6 MB, 7 files | 413.8 | 5.13 | 77.3 MB, 33 files |
| in three zones with three starts, from the table of sites | 68.0 | 22.42 | 39.8 MB, 41 files | 416.4 | 4.94 | 77.3 MB, 33 files |

The plan was timed by itself, with `EXPLAIN`, so its time can be a little more than that of the whole query.

- **For one series, the raw rows are faster,** for UTC days as for local ones: they are 1.8 MB, and a plan with a rollup
  takes 5 to 6 ms longer.
- **Zones in columns** cost 11 to 12 ms more in the plan, which has a branch for each rollup and one for the raw rows.
  The three zones need the rollup of 15 minutes, too, since 8:00 in Kolkata is 2:30 in UTC. It has a file for each day.
- **The raw rows aren't read** if a rollup fits every site: three zones open 41 files, which are the two rollups and the
  table of sites. With more sites than readings they were read, for nothing, until the plan hid their number from the
  optimizer. A test holds that.

## Queries without a time zone, before and after

Main at `f9f689b15` against [#687](https://github.com/polythings/timelake/pull/687) at `d064ff9d8`, on the same tables.
The plans are the same, byte for byte. Two measurements: the time in turns (main, PR, PR, main, and again), each with
200 runs a query, and the instructions in user space, whose median of 50 runs differed by less than 0.1% from turn to
turn.

| Query | main, ms | PR, ms | main, million instructions | PR |
|---|--:|--:|--:|--:|
| UTC days, 10 series | 14.1 to 14.8 | 14.0 to 14.4 | 149.4 | 148.5 |
| UTC days, 1,000 series | 44.1 to 44.3 | 43.9 to 46.3 | 1,450.0 | 1,449.0 |
| The newest 10 rows of a series | 5.2 to 5.5 | 5.5 to 5.9 | 28.3 | 28.3 |

- **No added work.** The newest rows took 0.3 ms longer, with the same instructions: none of the new code runs for them.
  The likely cause is where the linker puts the code, which any change can move either way. That wasn't tested.
- **Days in UTC, joined with a table of sites,** come from the rollup now: 298 → 41 ms, and 24.9 → 1.0 billion
  instructions. Main reads the raw rows for them.

Runs: `runs/local-days/`, `times.txt` for the first table, `turns.txt` and `instructions.txt` for the second, and
`plain.txt` for the join.