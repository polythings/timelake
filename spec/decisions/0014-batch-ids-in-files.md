---
number: 14
title: Ids of batches are in files of their own, not in the table's metadata
status: accepted
decided: 2026-12-25
confidence: medium
raw-data: none
specs: [2]
issues: []
---

# 14. Ids of batches are in files of their own, not in the table's metadata

**Accepted** · decided 2026-12-25 · confidence: medium · raw data: none · specs: [2](../0002-commits.md)

## Question

An append can carry the ids of its batches, so that sending it again doesn't write the rows twice. The table has to know the ids for longer
than it keeps snapshots. Where are they?

## Options

- **One id in the snapshot's summary, several in a small Parquet file** that the summary names. When snapshots expire, their ids move to a
  record, one more file that a table property names.
- **All in table properties,** or in the summary of each snapshot, carried on from one to the next.
- **The numbers of batches** (not the ids) in a file as well. They are few: one for each input.

## Measurements

Nothing was measured. The sizes were worked out:

- Properties and summaries are in the metadata file, which every open reads and every commit writes. The record holds up to 100,000 ids or
  4 MB, and would be in each of them.
- The number of an input takes 35 bytes, its digits, and its name. With 100 inputs with names of 20 characters and 100 snapshots, that is
  about 600 KB in the metadata file.
- An append with several ids makes one request more than one with a single id, beside the upload of the data.

**Raw results:** none, there was no measurement.

**To repeat it:** append with thousands of ids both ways, and compare the time to open the table and to commit.

## Decision

Ids go into files, so that a table with many batches doesn't become slower to open and to commit. The numbers of batches stay in the
metadata: every append has to look at them, and a file would be one more request each time.

## How sure we are

Medium. The reasoning is simple, but nobody measured from how many ids on it matters.

## What the measurements can't show

- How many ids in the metadata would still be fine.
- Programs that delete files which Iceberg's metadata doesn't name. They take these files, too, and an append then fails with an error.

## What would change our mind

- Tables with hundreds of inputs, for which 600 KB of numbers slow each commit.
- A place in Iceberg's own metadata for such data that isn't read with every open.
