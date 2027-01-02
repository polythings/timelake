---
number: 60
title: The catalog plans a scan for a client that asks, and doesn't tell clients to ask
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: all
specs: [32]
issues: [129]
---

# 60. The catalog plans a scan for a client that asks, and doesn't tell clients to ask

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: in the repository · specs: [32](../0032-rest-catalog.md)

## Question

For each query, an engine reads the manifests of a table from the bucket to find the data files that it needs. The
catalog has them in memory. Does it save enough to let the catalog make that list, and should it tell all clients to
use that?

## Options

- **On request:** `POST …/plan` is there, and a client uses it if its own configuration says so
  (`scan-planning-mode=server` in PyIceberg).
- **For everybody:** the catalog sends `scan-planning-mode=server` in the configuration of each table. By the REST API,
  a client then must use it, and one that can't has to fail.
- **Not at all:** clients plan by themselves, as with catalogs that don't have the endpoint.

## Measurements

**Setup:** 2026-12-26, M1 Pro laptop with other work, debug builds of Timelake's programs, RustFS behind a proxy that
answers after 20 ms. PyIceberg 0.12.0 on the same machine as the catalog. Tables with a file for each of 30 days in
each commit, 20 series: merged by Timelake after its appends, as by default, or left as they were
(`append --no-maintain`). The time is that from the loaded table to the list of files, the median of 5. The requests are
those of the client and the catalog to the store together, the same in all 5 rounds.

| Table | Filter | Files in the list | PyIceberg: time, requests | The catalog | After a commit | Just started |
|---|---|--:|--:|--:|--:|--:|
| 1 commit, merged | no filter | 30 | 96 ms, 4 | 26 ms | 27 ms | 28 ms |
|  | one day | 1 | 97 ms, 4 | 27 ms | 31 ms | 30 ms |
|  | a series that isn't there | 0 | 107 ms, 14 | 27 ms | 27 ms | 31 ms |
| 100 commits, merged | no filter | 32 | 110 ms, 10 | 31 ms | 34 ms | 31 ms |
|  | one day | 1 | 103 ms, 4 | 27 ms | 32 ms | 28 ms |
|  | a series that isn't there | 0 | 99 ms, 8 | 29 ms | 33 ms | 32 ms |
| 20 commits, as committed | no filter | 600 | 114 ms, 14 | 39 ms | 43 ms | 50 ms |
|  | one day | 20 | 111 ms, 4 | 31 ms | 36 ms | 34 ms |
|  | a series that isn't there | 0 | 126 ms, 6 | 30 ms | 31 ms | 31 ms |
| 100 commits, as committed | no filter | 3,000 | 205 ms, 6 | 115 ms | 107 ms | 110 ms |
|  | one day | 100 | 159 ms, 6 | 52 ms | 50 ms | 52 ms |
|  | a series that isn't there | 0 | 170 ms, 12 | 41 ms | 50 ms | 47 ms |

- **The catalog needs 2 requests each time,** both for the look whether there is a newer version. With `--max-age` it
  needs none until that time is over. PyIceberg needs 4 to 14, for the manifest list and the manifests.
- **"After a commit":** the catalog has planned a scan of the version before, and another one was committed since.
- **Both find as many files** in every line. That they are the right ones is for the tests: with filters at random, each
  file with a row for the filter is in the catalog's list.

**Raw results:** [`catalog-plans.md`](../../bench/results/experiments/2026-12-26/catalog-plans.md) and
`runs/catalog-plans/` beside it.

**To repeat it:** `bench/scripts/catalog_plans.py s3://… --commits 1 20 100`, also with `--no-maintain`.

## Decision

The catalog plans scans, and a client uses that if its configuration says so. It saves a client the requests for the
manifests, and about 70 to 130 ms for a query here, most of what it takes to find the files. That is worth an endpoint,
since the code that leaves out files is the one that Timelake's own queries use. The catalog doesn't tell clients to
ask: by the REST API, they then must not plan by themselves, and a client without the code for it has to stop. It would
also be wrong for a table with row-level deletes, which the catalog doesn't plan (406).

## How sure we are

Medium. The requests are counted, and the same in each round. The times are those of one client on a busy laptop, with
programs that weren't built for speed, which only makes the catalog look slower.

## What the measurements can't show

- S3, where a request takes longer than 20 ms at times, so that the difference should be larger.
- Whole queries. Reading the data takes the same time either way.
- Spark, Trino, and other engines, which plan in other ways. DuckDB 2.0 doesn't ask a catalog for it.
- Tables with tens of thousands of files. The answer has all of them at once, and took about
  30 ms for each 1,000 files here.

## What would change our mind

- A way in the REST API to offer planning without demanding it. Then the catalog could tell everybody.
- Planning with the last-value index or Bloom filters, which clients can't do by themselves. Then it saves data files,
  and not only the time to find them.
