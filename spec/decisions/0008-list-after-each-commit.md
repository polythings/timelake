---
number: 8
title: Every commit looks at the list of versions before it reports success
status: accepted
decided: 2026-12-23
confidence: high
raw-data: some
specs: [2]
issues: [256, 312, 591]
---

# 8. Every commit looks at the list of versions before it reports success

**Accepted** · decided 2026-12-23 · confidence: high · raw data: partly · specs: [2](../0002-commits.md)

## Question

A commit creates the file of the next version, and fails if it exists. But cleaning up deletes the files of old versions. A writer
that was idle for long can so create a file whose number was used and freed long ago. It is told that its rows are written, and
nobody will read them ([#256](https://github.com/polythings/timelake/issues/256)). How does a commit find out, and what may that cost?

## Options

- **List the versions after the write,** and report success only if the new one belongs to the table: one LIST for each commit, and
  a HEAD beside the uploads.
- **No check,** as in 0.7.0.
- **A HEAD of the version before, instead of the LIST:** cheaper, and not safe. Old versions are deleted in one request without an
  order, so this one can still be there when the next is already gone.
- **A LIST that starts while the write is still under way.** It is safe if it shows the new version, and has to be sent again if not.
- **A marker, "deleted below version X",** that cleaning up writes first. Not safe as long as older Timelakes maintain the table.
  Not measured.

## Measurements

**What is lost without it.** Python, one process per writer, no pause, 100 rows for each append, 60 s on S3. Appends that were
reported as written, and how many were in the table ([#591](https://github.com/polythings/timelake/issues/591)):

| Writers | 0.7.0: reported | In the table | With the check |
|---:|---:|---:|---|
| 4 | 1,043 | 674 | all |
| 8 | 1,850 | 648 | all |
| 16 | 2,345 | 673 | all |

**What it costs.** One writer without a pause, a table of 1,000 files, 4 rounds of 60 s for each version, main at `3c81f17cb`, from an EC2
machine in the same region. Medians of the rounds:

| | 0.7.0 | With the check |
|---|---:|---:|
| Appends in 60 s | 482 | 505 |
| p50 | 58 ms | 77 ms |
| p95 | 181 ms | 235 ms |
| p99 | 1,164 ms | 600 ms |
| Price of 1,000 appends (one round) | $0.046 | $0.051 |

Other changes are in there, too. Measured right before and after the check alone, p50 went from 57.3 to 76.8 ms
([#312](https://github.com/polythings/timelake/issues/312)).

**A LIST that starts early.** Write and LIST together, 300 times each on S3:

| The LIST starts | p50 | p95 | Shows the new version |
|---|---:|---:|---:|
| after the write | 40.6 ms | 48.5 ms | |
| 10 ms after it began | 41.2 ms | 49.2 ms | 8% |
| 15 ms | 32.7 ms | 50.4 ms | 71% |
| 20 ms | 35.6 ms | 46.4 ms | 93% |
| 25 ms | 39.9 ms | 43.7 ms | 57% |
| 30 ms | 44.8 ms | 48.7 ms | 7% |

**Raw results:** `runs/writers-py/` beside [`writers.md`](../../bench/results/experiments/2026-12-26/writers.md) for what is lost and what it costs. Two other
runs, with 5,000 rows for each append, show the loss as well:
[`20261224T053058Z`](../../bench/results/writers/20261224T053058Z-aws-s3.jsonl) (0.7.0) and
[`20261224T053505Z`](../../bench/results/writers/20261224T053505Z-aws-s3.jsonl) (with the check). None in the repository for the price,
the check alone, and the LIST that starts early: their numbers are from the issues.

**To repeat it:** `uv run timebench writers` ([`bench/README.md`](../../bench/README.md)), once with each version. For the early LIST, a
script would have to be written.

## Decision

Every commit lists the versions after its write, and there is no setting to turn that off. It costs about 19 ms and a tenth of
the price of an append, and without it, rows that were reported as written are missing. Starting the LIST early saves 8 ms at most, and only
if the start fits the store's speed to within a few milliseconds.

## How sure we are

High. The loss was seen in several runs and is explained, and [spec 2](../0002-commits.md) has the reasoning why the check is enough.

## What the measurements can't show

- Stores other than S3. The check relies on listings that show every finished write.
- Tables with more metadata files than fit into one listing.
- That no cheaper proof exists. Only the ones above were looked at.

## What would change our mind

- A request that is cheaper than a LIST and proves the same. #312 has the rules that it must keep.
- Version numbers that are never freed, for example with a new table format in which a marker is safe.
