---
number: 40
title: Local days come from rollups in UTC
status: accepted
decided: 2026-12-26
confidence: high
raw-data: all
specs: [27, 48]
issues: [596]
---

# 40. Local days come from rollups in UTC

**Accepted** · decided 2026-12-26 · confidence: high · raw data: in the repository · specs: [27](../0027-rollups.md), [48](../0048-local-days.md)

## Question

Reports go by days that start at 6:00 in one site's time zone and at 8:00 in another's. Where do the zone and the start
of the day belong: into the rollup, or into the query?

## Options

- **Into the query.** Rollups stay in UTC. A query for local days reads the widest one of which no bucket is cut by a
  day's start, and the raw rows if there is none.
- **Into the rollup:** a rollup of local days for each zone and start. Not measured. It would have one row a day instead
  of 24, but sites that differ would need several rollups, a site that changes its start a new one, and each refresh
  would write all of them. Days of 23 and 25 hours would need new rules for which buckets are complete, dropped, and
  merged.
- **Raw rows for the cut buckets only,** and the rollup for the others. Not measured. It would help days that start at
  6:15 with an hourly rollup. But a rollup of 15 minutes answers them without raw rows.

## Measurements

**Setup:** [#687](https://github.com/polythings/timelake/pull/687) on main at `837a7c85f`, a c8gd.2xlarge (8 cores) that
did nothing else, local disk. Made-up readings of 1,000 series, one a minute for 32 days (46 million rows), rollups of 1
hour and 15 minutes. Count, average, minimum, maximum, first, and last of each day. Medians of 8 runs in ms.

| Days of 1,000 series | From rollups | From the raw rows |
|---|---:|---:|
| in UTC | 42 | 256 |
| from 6:00 in Chicago, as constants | 37 | 317 |
| in UTC, joined with a table of sites | 41 | 299 |
| from 6:00 in Chicago, from the table of sites | 52 | 414 |
| in three zones with three starts, from the table of sites | 68 | 416 |

The last one reads both rollups, since 8:00 in Kolkata needs the one of 15 minutes. For 1 and 10 series, a local day
costs as much as one in UTC, within 1.4 ms. For one series, the raw rows are faster than either (8 ms against 11).

What the planner does more: 11 to 12 ms if the zones are columns (22 to 23 instead of 11 ms), 1 ms for a constant zone.
**Queries without a zone do no more work than before:** their plans are the same, and so are their instructions (28.3
million for the newest rows of a series before and after, 1,450 and 1,449 million for UTC days of 1,000 series). In
milliseconds, the difference is noise for UTC days, and 0.3 ms for the newest rows, which run none of the new code. The
likely cause is where the code lies in the binary.

**Raw results:** [local-days.md](../../bench/results/experiments/2026-12-26/local-days.md).

**To repeat it:** `uv run python bench/scripts/local_days.py WAREHOUSE`, with a release build.

## Decision

The zone and the start belong to the query. One rollup in UTC then serves sites with any zones and starts, a change of
the start needs no new rollup, and the answer is the one of the raw rows. It costs up to 1.7 times a day in UTC, and a
sixth to a ninth of reading the raw rows.

## How sure we are

High for one rollup for all sites: the answers are tested against a model over 12 zones, and the measured difference to
the raw rows is six times or more. That the rollup of local days would be more work in each refresh is reasoned, not
measured.

## What the measurements can't show

Object storage, where more requests cost more time than here, years of data, and thousands of different clocks in one
query.

## What would change our mind

- Many readers of long ranges by day, for whom 24 times fewer rows matter. A rollup of rollups by local day would serve
  them.
- Zones with offsets that don't fit 15 minutes. Today's all do.
