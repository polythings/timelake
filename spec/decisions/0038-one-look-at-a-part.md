---
number: 38
title: Within a process, one look at a time holds what the rules remember
status: accepted
decided: 2026-12-26
confidence: high
raw-data: none
specs: [36]
issues: [484]
---

# 38. Within a process, one look at a time holds what the rules remember

**Accepted** · decided 2026-12-26 · confidence: high · raw data: none · specs: [36](../0036-ingest-and-rules.md)

## Question

A commit's rows, the clock, and the store of a first state can all look at the same part of a source at once. Do they need a lock for
the events to be right?

## Options

- **A lock for each part, held from reading its state until the new one is stored,** and once more while its events are
  written.
- **No lock:** a state's file is created once, by a conditional write, and the one that comes second looks again. Its events
  carry the same batch id, so that the table takes them once. Between processes it is like that in any case.

## Measurements

**Setup:** 2026-12-26, commit a580a1ab9, release build, objects in memory. Random histories of two processes that store a part's
first state, commit, look at the clock, and end between the steps. The events are compared with those of one look at each row.

| | With the lock | Without it for the first state | Without it anywhere |
|---|---:|---:|---:|
| Random histories | 1,500 | 1,500 | 1,000 |
| … in which a process ended | 2,254 times | 2,016 times | 1,537 times |
| … with other events than expected | 0 | 0 | 0 |

Without it, the clock reads the state's file while another look holds that state, in each of the steps up to the store of
the first one (test `the_first_state_is_stored_once_and_replaces_none`).

**Raw results:** none in the repository.

**To repeat it:** take `hold` out of `Rules::prepare`; that test then fails at its count of requests, and at nothing else.

## Decision

A lock for each part. The store alone keeps the events right. The lock saves the second look its reads and an append of events
that the table has already. That append also failed if the events table had been dropped and created again in between, which a test
on a busy machine found.

## How sure we are

High that nothing depends on the lock for being right: conditional writes and batch ids have to do that between processes,
where there is no lock.

## What the measurements can't show

How much work the lock saves in a service under load. Only that there is some was measured.

## What would change our mind

- Looks at one part that wait for each other for long, for instance on a slow store. Then the clock could skip its turn.
