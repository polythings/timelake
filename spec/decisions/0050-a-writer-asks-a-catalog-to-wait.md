---
number: 50
title: A writer that comes too late asks the catalog to wait
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: some
specs: [2, 32]
issues: [129]
---

# 50. A writer that comes too late asks the catalog to wait

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: partly · specs: [2](../0002-commits.md), [32](../0032-rest-catalog.md)

## Question

A REST catalog that puts the appends of many clients on top of each other ([decision
51](0051-a-client-asks-for-its-appends-to-go-on-top.md)) has the next version of the table ready as soon as the last one
is there. Whoever writes to the same table without the catalog then loses nearly every race. An expiry of snapshots
takes a second or more for each attempt, and gave up after 60 seconds. A table that maintenance never gets to is worse
than appends that have to be tried again. How can both get through?

## Options

- **They ask for it:** a writer that has lost a version to such a catalog puts a small file beside the versions. The
  catalog sees it in the listing that ends each commit, waits until it is gone, for 5 seconds at most, and goes on
  ([spec 2](../0002-commits.md)).
- **Appends aren't put on top of others:** the engine gets 409 and tries again, as in other catalogs.
- **They are, and the catalog never waits.**
- **A fixed pause after each version:** 250 or 500 ms.
- **A pause as long as the commit before it took.**
- **The catalog does the maintenance itself,** between two of its versions. That doesn't help other writers.
- **Appends wait after a 409,** so that a delete through the catalog gets its turn. Not measured: PyIceberg reads all
  manifests for each attempt, which takes tens of seconds here.

## Measurements

**Setup:** 16 processes with PyIceberg 0.12 that append one row after the other for 45 seconds, and beside them a
program that writes to the store without the catalog: `timelake maintain`, 5 seconds after its last run, or `timelake
append` with one row, again and again. RustFS on the same machine, behind a proxy that answers after 20 ms, a c8g
machine with 32 cores that others used at the same time. One run for each line. "Gave up" is an append for which
PyIceberg used up its four more tries, after which the program begins it again. In every run, each row was in the table
once.

With a prototype of each option, in which the appends of all clients went on top, beside maintenance:

| | Appends a second | p50 | p90 | Answers | Maintenance: runs, p50, longest |
|---|--:|--:|--:|---|---|
| Not on top of others | 1.5 | 6.3 s | 21.4 s | 737 × 409, 107 gave up | 8, 0.7 s, 1.6 s |
| On top, the catalog never waits | 10.2 | 1.4 s | 2.3 s | all 200 | 2, 19.1 s, 32.8 s |
| 250 ms | 10.2 | 1.5 s | 1.9 s | all 200 | 2, 19.1 s, 35.9 s |
| 500 ms | 9.5 | 1.5 s | 2.2 s | all 200 | 5, 4.4 s, 8.8 s |
| As long as the last commit | 8.2 | 1.6 s | 2.4 s | all 200 | 5, 5.7 s, 8.7 s |
| **They ask for it** | 9.3 | 1.5 s | 2.2 s | all 200 | 5, 6.1 s, 6.8 s |
| Inside the catalog | 10.7 | 1.4 s | 1.9 s | all 200 | 6, 1.2 s, 16.4 s, and one failed |

And beside a writer that doesn't use the catalog:

| | Appends a second | p50 | p90 | Answers | The writer: appends, p50, longest |
|---|--:|--:|--:|---|---|
| Not on top of others | 0.4 | 47.5 s | 55.0 s | 772 × 409, 146 gave up | 137, 0.3 s, 2.6 s |
| On top, the catalog never waits | 12.2 | 1.1 s | 1.8 s | all 200 | 3, 0.4 s, 48.3 s |
| 250 ms | 10.0 | 1.3 s | 3.0 s | all 200 | 39, 0.3 s, 28.6 s |
| 500 ms | 8.4 | 1.6 s | 2.4 s | all 200 | 59, 0.4 s, 3.7 s |
| As long as the last commit | 7.4 | 0.9 s | 5.8 s | all 200 | 95, 0.3 s, 17.3 s |
| **They ask for it** | 16.2 | 0.9 s | 1.4 s | all 200 | 38, 0.5 s, 3.1 s |

What was built, with clients that ask for their appends to go on top (`Timelake-Rebase-Appends`). The first three lines
are two rounds each:

| Beside the 16 clients | | Appends a second | p50 | p90 | Maintenance: runs, p50, longest | The writer: appends, p50, longest |
|---|---|--:|--:|--:|---|---|
| Both | Not on top of others | 0.5, 0.4 | 34.4 s, 40.4 s | 50.9 s, 54.9 s | 6, 2.2 s, 4.2 s, and 6, 1.5 s, 4.8 s | 171, 0.2 s, 1.6 s, and 149, 0.2 s, 1.8 s |
| | On top, the catalog never waits | 15.4, 13.8 | 0.9 s, 1.0 s | 1.7 s, 1.3 s | 2, 18.7 s, 35.9 s, and 2, 19.0 s, 35.8 s | 26, 0.2 s, 40.1 s, and 19, 0.3 s, 32.6 s |
| | **They ask for it** | 14.5, 12.1 | 0.9 s, 1.3 s | 1.5 s, 1.7 s | 5, 3.7 s, 4.6 s, and 5, 4.6 s, 5.3 s | 49, 0.2 s, 3.7 s, and 27, 0.9 s, 4.9 s |
| Maintenance | On top, the catalog never waits | 13.2 | 1.2 s | 1.5 s | 1, 43.5 s: it gave up | |
| | **They ask for it** | 13.9 | 1.1 s | 1.5 s | 5, 4.7 s, 5.6 s | |
| The writer | On top, the catalog never waits | 14.9 | 1.0 s | 1.4 s | | 20, 0.3 s, 40.5 s |
| | **They ask for it** | 15.2 | 0.7 s | 1.1 s | | 76, 0.2 s, 2.9 s |

**Two catalogs for one warehouse:** the 16 clients got 16.9 appends a second through without anybody beside them, and
12.1 beside both. A run of maintenance took 3.6 seconds at most there, and an append of the writer 3.4. In a run before
that one, it was 11.2 and 10.9 appends a second, 5.3 seconds, and 5.0.

**A delete through the catalog,** by a PyIceberg client that appends a row and deletes it again, over and over. Beside
it, for 45 seconds, 1, 4, or 16 clients that append, and maintenance:

| Clients that append | | Appends a second | p50 | 409 | Gave up | Deletes done | Maintenance: runs, longest |
|--:|---|--:|--:|--:|--:|--:|---|
| 1 | Not on top of others | 1.6 | 0.5 s | 12 | 0 | 2 | 8, 0.7 s |
| | On top | 1.8 | 0.5 s | 0 | 0 | none | 8, 0.9 s |
| 4 | Not on top of others | 1.4 | 1.9 s | 177 | 11 | 4 | 8, 0.8 s |
| | On top | 7.4 | 0.5 s | 0 | 0 | none | 6, 2.9 s |
| 16 | Not on top of others | 2.1 | 3.9 s | 895 | 130 | none | 7, 1.6 s |
| | On top | 20.8 | 0.7 s | 0 | 0 | none | 5, 4.7 s |

Such a delete is made for one version of the table, so it gets 409 if others came first, whatever its client sends. Each
attempt reads the table's manifests and rewrites a file, and by then there are newer versions. It doesn't ask the
catalog to wait: only Timelake's own writers do. In a first version of what was built, beside 16 clients, one delete was
done after 180 and 259 seconds, long after the clients had stopped.

Three answers weren't 409. Beside 16 clients whose appends go on top, one delete got 500: the catalog couldn't tell
whether the commit was in the table. The snapshot that came first had expired while the client was still at work, since
the table keeps 100, which are 5 seconds there. The delete wasn't in the table. Beside 4 clients (on top) and beside 16
(not on top), one each got 400: it would have rewritten a file while others may have versions of its rows, which isn't
allowed in a table with `dedup` ([spec 32](../0032-rest-catalog.md)).

**Raw results:** [`catalog-appends.md`](../../bench/results/experiments/2026-12-26/catalog-appends.md) and
`runs/catalog-appends/` beside it.

**To repeat it:** `bench/scripts/catalog_writers.py` measures what was built, also with other stores and clients. The
prototypes of the other options are the patch in that folder. It is for a draft of this change, so it shows how they
worked, and doesn't apply to `main`.

## Decision

Those who come too late ask. Without that, maintenance took 33 to 43 seconds for a run or failed, and another writer
waited for up to 48 seconds. With it, a run of maintenance took 5.6 seconds at most, and an append of the other writer
4.9. It costs nothing while nobody asks, since the catalog finds the requests in a listing that it does anyway. A fixed
pause slows down every version of every table, and 250 ms weren't enough for an expiry. Maintenance inside the catalog
doesn't help other writers, and one of its runs failed as well.

## How sure we are

Medium. The difference between waiting and not waiting is far above the noise. That between the fixed pause of 500 ms
and the requests isn't, except for the rate of the appends beside a writer. Each line is one run, on a machine with
other work.

## What the measurements can't show

- S3. RustFS behind a proxy with a fixed delay has no slow requests of its own, and no limit for requests to a prefix.
- Larger tables. An expiry that needs more than the 5 seconds for one attempt can still lose.
- Several programs that ask at once: the catalog waits for all whose requests are in the same listing, and they race
  with each other.
- Whether deletes and overwrites through the catalog could get through as well. Beside clients whose appends go on top,
  none did, not even beside one such client. What could be done is in
  [#740](https://github.com/polythings/timelake/issues/740).

## What would change our mind

- A run on S3 in which maintenance gives up beside a busy catalog.
- Tables whose expiry takes longer than 5 seconds for an attempt. Then a request could say how long it needs.
- A catalog that does the maintenance of its warehouse anyway. Then only other writers have to ask.
