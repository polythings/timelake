---
number: 42
title: No cache service for several machines yet, the disk cache first
status: put-off
decided: 2026-12-26
confidence: low
raw-data: all
specs: [22]
issues: [88, 611]
---

# 42. No cache service for several machines yet, the disk cache first

**Put off** · decided 2026-12-26 · confidence: low · raw data: in the repository · specs: [22](../0022-block-cache.md)

## Question

Each new process starts with an empty cache. Should Timelake have a cache that several machines share, and would it make landed
rows ([record 41](0041-landing-objects.md)) as fast as committed ones?

## Options

- **The caches of today, chosen for now:** memory in each process, and optionally the local disk, which processes on one
  machine share.
- **A read-through cache as a small service** that speaks S3's GET, for files that never change.
- **S3 Express One Zone** as the cache. Not measured.
- **An existing caching proxy.** Not measured.

## Measurements

**Setup:** a table with an append every 60 s and 600 MB for a day of 10,000 devices, on S3, read from a c8gd.2xlarge in
the same region while a writer goes on. Engine: main at cb6f1ce1b. Medians of 5 rounds. The cache is a prototype of 100 lines in
`bench/tools/s3proxy` with 3 GiB of memory, **on the reader's own machine,** with 0.5 ms added to each hit.

| New process each time | Empty caches | Warm local disk | Shared cache |
|---|---:|---:|---:|
| Newest value of one device | 48 ms | 37 ms | 41 ms |
| Last hour of one device | 147 ms | 55 ms | 54 ms |
| A day of all devices | 7,971 ms | 2,411 ms | 2,580 ms |
| Hourly average of a day | 7,576 ms | 2,261 ms | 2,423 ms |

- **Landed rows:** 121 ms for the newest value without the cache, 120 ms with it. The new objects have to be read anyway.
- **Price:** a day's scan sends 593 GETs, for $0.0002. The smallest machine for a cache costs $0.95 a day, as much as 4,000 such
  scans. So it is about time, not money.

**Raw results:** [landing.md](../../bench/results/experiments/2026-12-26/landing.md) and `runs/landing/` beside it.

**To repeat it:** `python -m timebench.landing live` ([bench/README.md](../../bench/README.md)).

## Decision

We don't build a cache service now. It makes long scans of a new process three times faster, but a warm local disk does the same
without a service, and for the newest values and landed rows it gains nothing that counts. It would help processes that have
neither a disk nor a life long enough to fill it, such as functions that scan days of data. Whoever has these can put any
read-through proxy for S3 in front, since the files never change.

## How sure we are

Low. High that it does nothing for the newest values: these take two small requests. Low for the scans, since no
network was in between.

## What the measurements can't show

- **What a network adds.** 600 MB take 0.5 s at 10 Gbit/s (computed). A cache on another machine in the same zone wasn't measured.
- A function on AWS Lambda, where it would help most, and many readers at once.
- A larger cache in memory: the default of 256 MiB doesn't hold this day, so a process that stays open is as slow as a new one.

## What would change our mind

- Functions that scan days of data and miss their target time.
- A measurement with the cache on another machine that is still twice as fast as S3.
