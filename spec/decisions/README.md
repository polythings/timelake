# Decision records

Why an idea was accepted, rejected, or put off, with what was measured. One file per decision.

**A record explains, it doesn't bind.** A measurement can have a mistake, the code changes, and other data can give
another answer.

- **Read the record before you try the same idea again.** It says what was tried, and what wasn't.
- **If you have a reason to doubt it, measure again.** A mistake in the measurement, changed code, other data, and another
  machine or store are all good reasons. Nobody has to be asked first.
- **Then write a new record,** whatever comes out. If it decides otherwise, it supersedes the old one, which gets
  `superseded-by: N` in its front matter. If it confirms the old one, it supersedes it as well, with the better numbers.
- **Old records aren't rewritten,** only marked. Typing mistakes and dead links may be fixed. A number that turns out to
  be wrong stays, and the new record says so.

## Specs and records

They don't say the same thing twice:

| Where | What |
|---|---|
| [Spec](../README.md) | How it works now, or is planned to |
| Decisions in a spec (D1, D2, …) | The rules that the design keeps, one sentence each. Code and docs cite them by number. |
| Record | Why: the question, the options, the numbers, and how sure we are |

- **A D-number** is for a rule that is in effect. If its reasons were measured, or other ways were seriously considered, its
  status links the record: `Accepted ([why](decisions/0001-….md))`. If one sentence says enough, the row has it, and no
  record is needed.
- **An idea that was rejected or put off** has a record and no D-number. The spec mentions it in a sentence with a link, or
  not at all: the line under a spec's title lists its records in any case.
- **Paragraphs in specs** that say "considered", "rejected", or "tried, and dropped" are from before the records. They count
  as they are. Move one into a record when you measure its question again, or change that part of the spec.
- **A record that is superseded** changes the spec and its D-number in the same pull request.

## When to write one

When an idea that was measured or seriously considered is accepted, rejected, or put off: in the pull request that
builds it, or in one of its own if nothing else changes. A comment on an issue isn't enough, and neither is the
description of a pull request. A bug fix, or a choice that nobody would question, needs none.

## How to write one

Copy [TEMPLATE.md](TEMPLATE.md) to `NNNN-short-name.md` with the next free number. If another pull request takes the number
first, the one that is merged later takes the next. The title says the decision, not the topic: "Day partitions by
default", not "Partitions".

- **`status`:** `accepted`, `rejected`, or `put-off` (nobody has decided against it, and something has to happen first).
- **`superseded-by`:** the number of the later record, added when there is one. The status stays as it was.
- **`confidence`:** `high` (measured where it counts, with a difference far above the noise), `medium`, or `low` (one run,
  a simulation, or data of one kind).
- **`raw-data`:** `all`, `some`, or `none` of the results behind the numbers are in the repository. Put them into
  `bench/results/experiments/<date>/`, with a line in its README, and link them. Where there are none, the record says so
  next to the numbers.
- **`specs`** and, if there are any, **`issues`:** numbers.
- **Numbers** are copied from a result in the repository or in a public issue, never from memory or a private deployment. Say what they are: a median, one run, a simulation.
- **Benchmarks may name any product.** An idea is only credited to open-source projects
  ([CONTRIBUTING.md](../../CONTRIBUTING.md), "Credit").

Then run `uv run python scripts/spec_index.py`: it writes the title and the line under it, the list below, the lines in the
specs, and the website's [list](https://timelake.dev/spec/decisions). A pre-commit hook checks it, and that no section is
missing.

## Records

<!-- decisions:start -->

| # | Decision | Status | Decided | Confidence | Raw data |
|---:|---|---|---|---|---|
| 1 | [Data files stay Parquet, and Vortex waits until Iceberg has it](0001-vortex-waits-for-iceberg.md) | Put off | 2026-10-11 | High | In the repository |
| 2 | [DataFusion is the engine inside Timelake, not DuckDB](0002-datafusion-inside.md) | Accepted | 2026-10-12 | Medium | In the repository |
| 3 | [The last-value index is one Parquet file, written anew by every append](0003-last-value-index-per-append.md) | Accepted | 2026-10-19 | Medium | Partly |
| 4 | [No hidden column with an id of the series](0004-no-hidden-series-id.md) | Rejected | 2026-10-18 | Medium | Partly |
| 5 | [ZSTD at level 3 is the default codec](0005-zstd-level-3.md) | Accepted | 2026-10-18 | Low | In the repository |
| 6 | [Floats are written with a dictionary, and with byte-stream-split where it gets too large](0006-floats-in-dictionaries.md) | Accepted | 2026-10-19 | High | Partly |
| 7 | [Tables are partitioned by day unless told otherwise](0007-day-partitions.md) | Accepted | 2026-10-19 | Low | None |
| 8 | [Every commit looks at the list of versions before it reports success](0008-list-after-each-commit.md) | Accepted | 2026-12-23 | High | Partly |
| 9 | [Commits of one process wait in a queue instead of racing](0009-commit-queue.md) | Accepted | 2026-12-25 | High | Partly |
| 10 | [Processes that write to one table don't take turns, and don't commit each other's appends](0010-no-turns-between-processes.md) | Rejected | 2026-12-26 | Medium | Partly |
| 11 | [Appends of one process that wait for each other go into one commit](0011-one-commit-for-waiting-appends.md) | Accepted | 2026-12-26 | High | Partly |
| 12 | [A writer gives up after a time, not after a number of attempts](0012-commit-timeout.md) | Accepted | 2026-12-25 | Medium | None |
| 13 | [Timelake has a commit layer of its own on iceberg-rust's types](0013-own-commit-layer.md) | Accepted | 2026-10-11 | High | None |
| 14 | [Ids of batches are in files of their own, not in the table's metadata](0014-batch-ids-in-files.md) | Accepted | 2026-12-25 | Medium | None |
| 15 | [A dropped table leaves a last version as its marker](0015-drop-leaves-a-version.md) | Accepted | 2026-12-24 | Medium | None |
| 16 | [One append does the maintenance that several writers find due](0016-maintenance-in-turns.md) | Accepted | 2026-12-24 | Medium | None |
| 17 | [Appends merge files of similar size](0017-size-tiered-compaction.md) | Accepted | 2026-10-12 | Medium | Partly |
| 18 | [Compaction merges sorted files as a stream](0018-streaming-merge.md) | Accepted | 2026-10-17 | High | None |
| 19 | [Loads check every value, though that takes longer](0019-exact-values.md) | Accepted | 2026-12-25 | High | In the repository |
| 20 | [Appends sort rows by numbered series](0020-numbered-series-sort.md) | Accepted | 2026-12-25 | High | In the repository |
| 21 | [A rollup that another program rewrote is out of use until it is created again](0021-rollup-out-of-use.md) | Accepted | 2026-12-24 | High | None |
| 22 | [The REST catalog is a crate of its own, not an extension of another one](0022-own-rest-catalog.md) | Accepted | 2026-12-23 | High | None |
| 23 | [Filters are applied while decoding on local disk, and not on object storage](0023-filter-pushdown-by-store.md) | Accepted | 2026-10-17 | High | Partly |
| 24 | [The block cache is in memory, with blocks and requests of 1 MiB](0024-block-cache-one-mebibyte.md) | Accepted | 2026-10-18 | Medium | In the repository |
| 25 | [Long lists of series skip pages, and those from joins do so only on object storage](0025-long-in-lists.md) | Accepted | 2026-10-18 | High | Partly |
| 26 | [Connections aren't opened early](0026-no-early-connections.md) | Rejected | 2026-10-14 | Medium | None |
| 27 | [Queries don't read ahead](0027-no-read-ahead.md) | Rejected | 2026-12-23 | Medium | None |
| 28 | [The threshold for giving up partial aggregation stays](0028-partial-aggregation-threshold.md) | Rejected | 2026-12-23 | Medium | None |
| 29 | [Windows over each series read in series order only within one partition](0029-windows-in-series-order.md) | Accepted | 2026-10-19 | Medium | Partly |
| 30 | [Files are split among cores only from 10 MiB on](0030-file-splits-ten-mebibytes.md) | Accepted | 2026-10-21 | Medium | Partly |
| 31 | [Queries for the newest rows read the newest partitions first, more of them at a time](0031-newest-first.md) | Accepted | 2026-12-24 | High | None |
| 32 | [The reader has a table provider of its own, not iceberg-datafusion](0032-own-table-provider.md) | Accepted | 2026-10-20 | Medium | None |
| 37 | [The version hint only goes up](0037-hint-only-goes-up.md) | Accepted | 2026-12-26 | High | In the repository |
| 38 | [Within a process, one look at a time holds what the rules remember](0038-one-look-at-a-part.md) | Accepted | 2026-12-26 | High | None |
| 39 | [On R2 and Google Cloud Storage, a process overwrites the hint and the head at most once a second](0039-one-overwrite-a-second.md) | Accepted | 2026-12-26 | Medium | In the repository |
| 41 | [New rows can land in objects before they are committed, off by default](0041-landing-objects.md) | Accepted | 2026-12-26 | Medium | Partly |
| 42 | [No cache service for several machines yet, the disk cache first](0042-no-shared-cache-service.md) | Put off | 2026-12-26 | Low | In the repository |
| 43 | [Customers share a table, with the customer first in the series key](0043-customer-first-in-the-key.md) | Accepted | 2026-12-26 | Medium | In the repository |
| 44 | [Distributions in bins of one width, that merge exactly](0044-distribution-bins.md) | Accepted | 2026-12-26 | High | Partly |
| 47 | [A lake has at most 64 reads of data open at the same time](0047-open-reads.md) | Superseded by [77](0077-open-reads-again.md), was accepted | 2026-12-26 | Medium | In the repository |
| 48 | [History is written beside the table and published at once](0048-staged-loads.md) | Accepted | 2026-12-26 | Medium | In the repository |
| 49 | [A refresh computes only the series that changed](0049-refresh-by-series.md) | Accepted | 2026-12-26 | Medium | In the repository |
| 50 | [A writer that comes too late asks the catalog to wait](0050-a-writer-asks-a-catalog-to-wait.md) | Accepted | 2026-12-26 | Medium | Partly |
| 51 | [The catalog puts an append on top of others only if its client asks for it](0051-a-client-asks-for-its-appends-to-go-on-top.md) | Accepted | 2026-12-26 | High | In the repository |
| 52 | [A batch that doesn't fit a changed table is read again](0052-batches-read-again.md) | Accepted | 2026-12-26 | Medium | None |
| 60 | [The catalog plans a scan for a client that asks, and doesn't tell clients to ask](0060-the-catalog-plans-scans-if-asked.md) | Accepted | 2026-12-26 | Medium | In the repository |
| 61 | [The catalog doesn't announce commits](0061-the-catalog-announces-no-commits.md) | Rejected | 2026-12-26 | High | None |
| 63 | [The newest row of some series comes from the last-value index](0063-newest-row-from-the-index.md) | Accepted | 2026-12-26 | High | In the repository |
| 67 | [A long refresh is saved in steps, and its memory is limited by query](0067-refreshes-in-steps.md) | Accepted | 2026-12-30 | Medium | In the repository |
| 68 | [The first read of a footer is as long as the footer is likely to be](0068-first-read-of-a-footer.md) | Accepted | 2026-12-26 | High | In the repository |
| 70 | [Rules of our own around DataFusion's wrong answers to joins](0070-rules-around-join-faults.md) | Accepted | 2026-12-26 | High | Partly |
| 71 | [A version is never older than the one before it](0071-times-that-go-back.md) | Accepted | 2026-12-26 | High | In the repository |
| 77 | [The limit of 64 open reads stays, though most of the 5 s it saved came after the answer](0077-open-reads-again.md) | Accepted | 2026-12-30 | High | In the repository |
| 78 | [A rollup is listed before it is computed](0078-creations-that-stop.md) | Accepted | 2026-12-31 | High | In the repository |
| 79 | [A refresh reads each file once](0079-refreshes-read-files-once.md) | Accepted | 2027-01-01 | High | In the repository |
| 80 | [Temporary files of queries are closed between writing and reading](0080-temporary-files-are-closed.md) | Accepted | 2027-01-01 | High | In the repository |
| 81 | [Queries of many series find the rows of these series first](0081-rows-of-series-first.md) | Accepted | 2027-01-02 | Medium | Partly |
| 82 | [A temporary file is open only for one block, and a process reads 64 at once](0082-open-files-of-the-process.md) | Accepted | 2027-01-02 | High | In the repository |
| 83 | [Only keys that are true reach the rules that rely on them](0083-only-true-keys.md) | Accepted | 2027-01-02 | High | Partly |
| 85 | [The benchmarks use IoTDB's table model](0085-iotdb-table-model.md) | Accepted | 2027-01-02 | High | Partly |
| 86 | [The benchmarks keep readings in Cassandra in two layouts](0086-cassandra-layouts.md) | Accepted | 2027-01-02 | Medium | In the repository |
| 87 | [Whether anything has arrived is answered from the last-value index](0087-what-needs-no-older-rows.md) | Accepted | 2027-01-02 | High | In the repository |
| 88 | [Files that are merged to remove copies are read in parts](0088-large-files-merged-in-parts.md) | Accepted | 2027-01-02 | High | In the repository |
| 89 | [Narrower rollups come before the one that has waited longest](0089-narrower-rollups-first.md) | Accepted | 2027-01-02 | High | In the repository |
| 90 | [Joins whose partitions can be skipped give no filter to scans](0090-joins-without-a-wait.md) | Accepted | 2027-01-02 | High | Partly |
| 91 | [A join is sorted by one side only](0091-one-order-after-a-join.md) | Accepted | 2027-01-02 | High | Partly |
| 92 | [Columns that NULL is put into don't count as constants](0092-constants-below-outer-joins.md) | Accepted | 2027-01-02 | High | Partly |
| 93 | [A bucket isn't put together from narrower buckets and rows](0093-no-mixed-buckets.md) | Rejected | 2027-01-02 | Medium | In the repository |
| 97 | [Late rows wait beside the file of their day](0097-late-files-wait.md) | Accepted | 2027-01-02 | Medium | In the repository |

<!-- decisions:end -->

Decisions from before 26 December 2026 that have no record yet are listed in
[#652](https://github.com/polythings/timelake/issues/652).
