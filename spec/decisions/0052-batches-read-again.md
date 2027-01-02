---
number: 52
title: A batch that doesn't fit a changed table is read again
status: accepted
decided: 2026-12-26
confidence: medium
raw-data: none
specs: [36]
issues: [701]
---

# 52. A batch that doesn't fit a changed table is read again

**Accepted** · decided 2026-12-26 · confidence: medium · raw data: none · specs: [36](../0036-ingest-and-rules.md)

## Question

`timelake-ingest` reads records into rows of the table's schema, and commits them up to ten seconds later. If another
program drops a column meanwhile, or changes its type, rows with a value for it can't be appended any more. What happens
to them, and to the pipeline?

## Options

- **Read the batch again:** the reader of a stream still has its records, and every other sender is told that nothing was
  stored and sends the batch once more. Its records are then judged by the new schema.
- **Keep each batch's records until its commit,** so that the pipeline can read them again without asking anybody.
- **Stop the pipeline with the reason,** as before. Its senders send again whatever wasn't acknowledged.
- **Make a dead letter from each row.** Not measured.

## Measurements

**Setup:** `timelake-ingest` at c74ad2db6, a debug build on Linux with ARM, 2026-12-26. Made-up readings as NDJSON: a
time, one of 1,000 fans, and a value, and the same with two more values and two short texts. One run: the sizes don't
depend on the machine.

| Bytes for each record, in a batch of 100,000 | Three fields | Seven fields |
|---|---:|---:|
| The record as JSON | 75 | 148 |
| Its row in memory, which is what a batch holds until its commit | 36 | 73 |
| Both, if the records were kept | 111 | 221 |

With batches of 1,000 records, the numbers differ by less than 2%.

**Raw results:** None in the repository.

**To repeat it:** push such a batch, and compare the length of its text with `Committed::bytes`.

## Decision

The batch is read again. Dropping a column is an ordinary change, and a pipeline that stands still is an outage, so it
can't stop. Keeping the records would take three times the memory for every batch that waits, so a pipeline with the
same limit would hold a third of the records, for something that happens a few times in a table's life. A dead letter
that is made from a row has what the decoder and the processors made of the record, and not what was sent, so nobody
could correct it and send it again.

Only the batches that don't fit are left out of a commit. A sender without a copy of its batch loses it, so the docs say
what a sender has to do: the same as when the pipeline is full or stops.

## How sure we are

Medium. The behaviour is tested for streams, HTTP, and the library, with the change made at the worst moment on purpose.
How often tables change while data arrives, and how many senders don't keep their batches, is an assumption.

## What the measurements can't show

- Records in other formats: a compressed or binary record is smaller, so keeping it would cost less.
- How long a sender that is refused needs to send a large batch again.

## What would change our mind

- An input whose senders can't send again, such as devices that send each reading once without waiting for an answer.
  [The log of an input](https://github.com/polythings/timelake/issues/643) would keep their messages anyway.
- Tables whose columns change type or are dropped many times a day.
