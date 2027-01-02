---
number: 41
title: New rows can land in objects before they are committed, off by default
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: some
specs: [14, 12, 11, 27]
issues: [611, 107, 66, 610, 53, 40]
---

# 41. New rows can land in objects before they are committed, off by default

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: partly · specs: [14](../0014-hot-tier.md), [12](../0012-late-data-and-dedup.md), [11](../0011-appends.md), [27](../0027-rollups.md)

## Question

A commit is about 7 PUTs and a LIST, whatever it holds. Does it pay to collect new rows in a cheaper place first and move them to
the table later, and who can read them until then?

**What it costs in any case:** DuckDB, Spark, and all other engines see such rows only once they are moved. With the
choice below, their data is up to 15 minutes old.

## Options

- **Commit less often:** once a minute, for example. Nothing to build.
- **A second table** for new rows, moved by a job after 1 minute to 1 day.
- **One Parquet object per batch, no commit.** The commit that moves the rows also writes the number of the last batch
  into the table, so a reader knows which objects to add.
- **Rolling objects, chosen:** the same, and each object also holds the batches of its minute so far, and the newest row of
  every device. A new reader then needs few of them.
- **Rows in a database:** new rows go into PostgreSQL and are moved from there, as DuckLake keeps small inserts in its
  catalog. It needs a database that somebody runs, pays, and backs up.
- **Rows only in a shared cache:** gone if its machine fails. Not measured.
- **Maintenance once an hour** instead of after appends. Nothing to build.

## Measurements

**Setup:** made-up readings of 10,000 devices, 1,000 rows/s, 2% of them up to 6 hours late. Prices: the replay of a day on
RustFS (counts, one run each), at the S3 and Lambda prices of us-east-2. Queries: S3, from a c8gd.2xlarge in the same region,
while a writer goes on, medians of 3 to 8 rounds. Engine: main at cb6f1ce1b.

| | $ per million rows | Newest value of one device, new reader | Last hour of one device, new reader | Other engines see rows after |
|---|---:|---:|---:|---:|
| Commit every 5 s, defaults | 0.0425 | 41 ms, 2 requests | 149 ms, 26 requests | 5 s |
| Commit every 5 s, `compact-cold-after = 8h` | 0.0116 | not measured | not measured | 5 s |
| Commit every 5 s, maintenance once an hour | 0.0102 | 57 ms, 2 | 321 ms, 492 | 5 s |
| Landing table, every 5 s, 1 h | 0.0105 | 69 ms, 4 | 134 ms, 38 | 5 s, as a second table |
| Object every 5 s, 1 h | 0.0014 | 951 ms, 480 | 1,002 ms, 486 | 1 h |
| Object every 5 s, 5 min | 0.0018 | 190 ms, 60 | 284 ms, 77 | 5 min |
| **Rolling object every 5 s, 15 min** | **0.0014** | **121 ms, 4** | **257 ms, 22** | **15 min** |
| Commit every 60 s, defaults | 0.0035 | 48 ms, 2 | 147 ms, 20 | 1 min |
| Commit every 60 s, `compact-cold-after = 8h` | 0.0010 | not measured | not measured | 1 min |

**The defaults are a fair baseline only until [#66](https://github.com/polythings/timelake/issues/66) is fixed:** each append with
a late row rewrites the day before. `compact-cold-after = 8h` avoids that for this stream, and shows about what a fix would
bring. Against that, the objects are 8 times cheaper, not 30.

**Other streams give the same picture:** with 20% late rows, $0.0116 for a commit every 5 s with `8h` and $0.0014 for the
objects. With 5,000 rows/s, the objects cost $0.0003 per million rows, and so nearly the same per day.

**Crashes:** the writer and the move were stopped at every request (58 times for the rolling objects) and at random (134
times), with 936 reads in between. No row was lost or there twice, and the newest rows were right. The first version stopped
with an error when a batch was sent again after its rows had been moved. That is fixed and has a test.

**The same reading in an object and in the table:** the prototype counts it twice until the move, which removes the copy. A
batch that is sent again is never counted twice.

**Rows in PostgreSQL beside rows in objects.** The same stream, the same move, on the same type of machine. PostgreSQL 18.7
ran on the writer's own machine, so no network was in between.

| | Rolling object, 5 s | PostgreSQL, 5 s | PostgreSQL, 1 s |
|---|---:|---:|---:|
| Store a batch, median | 50 ms | 39 ms | 12 ms |
| Newest value of one device, new reader | 121 ms | 69 ms | 66 ms |
| Newest value of all devices, new reader | 120 ms | 337 ms | 335 ms |
| Last hour of one device, new reader | 257 ms | 173 ms | 176 ms |
| New rows, $ a day (computed) | 0.09 | 0.46, or 0.92 with a standby | the same |

The price of PostgreSQL is that of the smallest managed one in us-east-2 with 20 GB. The objects' price is that of their
PUTs: a batch every second would cost $0.43. The moves cost about the same for both.

**DuckLake itself** (10 rows per commit, one run, preliminary, from another harness): 8 ms with PostgreSQL and 13 ms with a
DuckDB file, both on the writer's machine, against 79 ms for a commit of Timelake.

**What a crash can cost:** a landed object is in S3 when the call returns. Rows in a database are as safe as its disk and its
last backup or replica (from the design, not tested). And if a database is restored to an earlier moment, it can be behind the
table, so the move has to notice that.

**Raw results:** [landing.md](../../bench/results/experiments/2026-12-26/landing.md) and `runs/landing/` beside it. For
DuckLake, none in the repository yet.

**To repeat it:** `python -m timebench.landing` with `sim`, `live`, `kills`, and `report`
([bench/README.md](../../bench/README.md)).

## Decision

**If rows may be a minute old, commit once a minute.** That is the cheapest way, every engine sees the rows, and it stays the
advice and the default. #66 comes first, since it helps everybody. **For rows that must be readable within seconds, build
rolling objects,** as mode B of [spec 14](../0014-hot-tier.md): a setting per table, off by default, moved after 15 minutes. It is for
tables that Timelake reads, get rows all the time, and have up to some ten thousand series. It saves about $0.88 a day per
table against a commit every 5 s with #66 avoided, at any rate of rows, since the price follows the number of batches. A
landing table isn't built: its appends are commits too, and it saves 18% at best.

**Rows in a database: not now.** For one table with a batch every 5 s, a database costs 5 to 10 times what the PUTs cost, and
somebody has to run it and back it up, while Timelake needs only a bucket. A reader without access to it doesn't see the new
rows, a browser for example. It is the better choice for a batch every second or more often, or for five to ten tables or more
that share a database which is there anyway. The question stays open in [#107](https://github.com/polythings/timelake/issues/107):
if it is built, then as another place for the same landing step, off by default, and `timelake-catalog` keeps no state without it.

What the engine needs for it:

- the move as a part of `maintain`, and of an append when it is due
- a read that takes the table and the objects after its seam at one moment, and puts the landed rows through the same merge
  as the files, so that a copy counts once ([#610](https://github.com/polythings/timelake/issues/610))
- each part asked for its newest rows by itself: through a `UNION ALL`, the last-value index isn't used, and the newest
  value of all devices takes 7 s instead of 0.07 s
- rollups: a bucket with landed rows, also an old one with late rows, is computed from the rows, not read from the rollup. Not tried.
- a folder and a number for each writer, if there are several. Not tried.

## How sure we are

Medium. High that a PUT per batch is far cheaper than a commit: the requests were counted, and the difference is 8 times. Medium
for the readers: few rounds, one kind of data, and a prototype outside the engine.

## What the measurements can't show

- Rollups, several writers, and a reader in the browser.
- Many series. Each object holds the newest row of each: 0.13 MB for 10,000 devices, so about 13 MB for a million (computed).
- S3 Express One Zone, other clouds, and a PostgreSQL server on another machine or with a standby: each batch then waits for
  the network as well. No kills were tried with PostgreSQL.
- Commits with #66 fixed. `compact-cold-after = 8h` only stands in for it.

## What would change our mind

- A commit that needs one or two requests, for example through a catalog. Then the landing place saves little.
- Users with many tables that need rows within a second: then rows in a database.
- Nobody who needs rows within seconds, or those who do read with other engines.
- A stream in front of the table that keeps the rows anyway, whose readers can take the last seconds from it.
