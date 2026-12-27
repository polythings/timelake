---
number: 12
title: Seconds-fresh data and ingestion
status: in-progress
updated: 2026-12-26
description: New rows visible within a second, before they are committed; MQTT, HTTP, and Kafka in, with rules and alerts as data arrives.
specs: [14, 36, 37, 50]
---

# Seconds-fresh data and ingestion

**In progress** · updated 2026-12-26

## Summary

Data visible to readers within a second of being written, through an object-store WAL or a managed hot store, and an
ingestion pipeline that takes MQTT, HTTP and Kafka, evaluates rules as data arrives, calls users' own functions with it,
and turns data into events on any stream.

<!-- specs:start -->

## Specs

| # | Spec | Status | Versions |
|---:|---|---|---|
| 14 | [Hot tier and seconds-fresh reads](../0014-hot-tier.md) | Planned | – |
| 36 | [Ingestion and rules](../0036-ingest-and-rules.md) | In progress | unreleased |
| 37 | [Data to events](../0037-data-to-events.md) | In progress | unreleased |
| 50 | [Functions on incoming data](../0050-functions-on-incoming-data.md) | In progress | unreleased |

<!-- specs:end -->

## History

- 2026-10-19: milestone written when the specs were regrouped one per feature.
- 2026-12-23: started: the ingestion library ([spec 36](../0036-ingest-and-rules.md)).
- 2026-12-26: added functions on incoming data ([spec 50](../0050-functions-on-incoming-data.md)).
