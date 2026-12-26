---
number: 48
title: Days in a time zone
area: Reading
status: done
updated: 2026-12-26
versions: [unreleased]
related: [27, 28, 29]
issues: [596]
---

# 48. Days in a time zone

**Done** · updated 2026-12-26 · versions unreleased · milestone: [Time-series SQL](milestones/time-series-sql.md)
· related: [spec 27](0027-rollups.md), [spec 28](0028-function-library.md), [spec 29](0029-gap-filling.md)
· decision records: [Local days come from rollups in UTC](decisions/0040-local-days-from-utc-rollups.md)

## Summary

A site's day often starts at a time of its own, such as 6:00 or 8:00, when the first shift begins, in its time zone, and
has 23 or 25 hours when the clock changes. `time_bucket` takes a time zone and the start of the day for that, as
constants or as columns of a table of sites, so that one query covers many sites. The answer comes from an ordinary
rollup, such as an hourly one, if none of its buckets has rows of two of these days. No rollup per start of the day is
needed, and a site can change its start.

## Design

**Functions.** The zone is a name of the IANA database. `day_start` is a number of minutes after midnight, 0 to 1439, or
an interval; without it, a day starts at midnight.

| Function | Gives |
|---|---|
| `time_bucket(width, time, zone [, day_start])` | When the bucket of `time` starts, in the type of `time` |
| `local_date(time, zone [, day_start])` | The date on which the day of `time` starts |
| `time_buckets(width, start, end, zone [, day_start])` | All buckets of a range: a table for constants, and a list for `unnest` if a site's zone is a column |

The other forms of `time_bucket` are as before: without a zone, buckets are aligned to the Unix epoch or an origin, and
don't know of a clock. A constant string in the third place is a zone, or else an origin.

**The clock.** The day of a date starts when the clock shows `day_start` on it:

- If the clock shows that time twice, the day starts at the first.
- If a change skips it, the offset from before the change counts: a day that would start at 2:30 starts when the clock
  shows 3:30. Python's `zoneinfo` does the same with `fold=0`.
- A day lasts until the next one starts.

A width is a number of days, a number of months, or a part of a day that divides 24 hours:

- **Weeks start on Mondays** and months on the 1st, at `day_start`. Numbers of days are counted from Monday, 3 January
  2000, and numbers of months from January 2000, as DuckDB does.
- **Without a zone,** seven days start on Thursdays, as 1 January 1970 was one. That stays, since rollups are stored so.
- **Parts of a day** are counted from the start of the day, on the clock. A time that comes twice starts a bucket twice,
  so an hour stays an hour. Shifts of 8 hours from 6:00 have 9 or 7 in the night of a change.

A null zone or start gives a null bucket. An unknown zone is an error that names it.

**The rules of the zones** are compiled in, from the `jiff-tzdb` crate, so an answer doesn't depend on the machine. A
test with two zones whose rules changed in 2026 fails if they are older than that. `AT TIME ZONE` is DataFusion's, which
has rules of its own ([#629](https://github.com/polythings/timelake/issues/629)).

**From rollups.** The readings are aggregated by the rollup's buckets first, in mergeable form. That is the query that
[spec 27](0027-rollups.md) routes, with raw rows for what the rollup doesn't have. The query's joins and groups then
apply to those rows instead of the readings. Two things have to hold:

- **No bucket of the rollup is cut.** Every start of a day, week, or shift in the time that the query reads has to be a
  multiple of the rollup's width. That follows from the offsets of the zone in that time: 6:00 in Chicago fits an hourly
  rollup, 8:00 in Kolkata (UTC+5:30) a half-hourly one, and 6:15 a rollup of 15 minutes.
- **The joins and filters need only series-key columns** of the readings, or their time for a bucket or date on the same
  clock as the query's: a report's filter by date is applied to the rollup's rows. Joins are inner joins. First and last
  values also need the groups to have one series each, as in spec 27.

If zone and start are constants, the widest rollup that fits is known when the query is planned. If they are columns,
each site has its own. The plan then has a branch for every rollup and one for the raw rows, and each row of the sites
goes to one of them, by the function `fitting_rollup(zone, day_start)`. A site with a null zone goes to the widest
rollup, and one with an unknown zone to the raw rows, where it's an error if it has readings. The raw rows aren't read
if no site needs them: their branch reads its sites first, and the join ends there if it has none. So the optimizer
isn't told how many readings there are, or it would read them first if there are fewer of them than sites. The setting
`rollup-routing` turns all of this off. Buckets with an origin come from a rollup in the same way, and so do plain ones
for the joins and filters that [spec 27](0027-rollups.md) leaves to the raw rows.

`max-time-buckets` counts these buckets too. If the zone is a column of the readings' own table, they are counted as if
in UTC; if it is a column of a joined table, they aren't counted.

**Not built:** newest-first scans for buckets with a zone (they come from the rollup), raw rows only for the buckets
that a day's start cuts (all of them are read then), and calendar buckets in a rollup's definition.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D70 | Days with a zone are answered from rollups in UTC, so the start of a day is part of the query, not of the rollup | Accepted ([why](decisions/0040-local-days-from-utc-rollups.md)) |

## Open questions and issues

- [#596](https://github.com/polythings/timelake/issues/596) Days that start at another time than midnight UTC
- [#629](https://github.com/polythings/timelake/issues/629) `AT TIME ZONE` and the functions of this spec use two
  databases

## History

- 2026-12-26: built.
