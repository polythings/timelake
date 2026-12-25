---
number: 37
title: Data to events
area: Services
status: in-progress
updated: 2026-12-25
versions: [unreleased]
related: [36, 39]
issues: [109, 110, 113]
---

# 37. Data to events

**In progress** · updated 2026-12-25 · versions unreleased · milestones: [Seconds-fresh data and ingestion](milestones/fresh-data.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 36](0036-ingest-and-rules.md), [spec 39](0039-computed-metrics.md)

## Summary

Typed events produced from data (rules, SQL definitions, pass-through) and published at least once to any event system, in-stream or triggered by commits, with the events table as the durable record.

## Design

Turn incoming data into events and publish them into whatever event system the user already runs. This generalizes the rule outputs in [spec 36](0036-ingest-and-rules.md).

- **Events are defined, not hard-coded:** an event is a typed record produced from data by a built-in rule (threshold, flatline, heartbeat, …), a SQL definition (state change, "batch arrived", a derived condition), or pass-through of rows (change-data-capture style). Its payload schema is declared (JSON Schema or Zod).
- **Any sink:** pluggable outputs for Kafka/Redpanda, NATS JetStream, MQTT, Kinesis, SQS/SNS, EventBridge, Google Pub/Sub, Azure Event Hubs, Redis Streams, and webhooks. CloudEvents is the default envelope.
- **Two triggers:** in-stream inside `timelake-ingest` for the lowest latency, or commit-driven: a function triggered per commit reads the snapshot diff, so any writer (CLI, Python, Spark) can produce events without running the ingest service.
- **What is built:** the events of the rules in [spec 36](0036-ingest-and-rules.md), in a table of their own. An incident
  has two rows, `raised` and `cleared`. `id` is different for each, so a consumer that leaves out ids it has seen gets
  both; `incident` is the same. Both are version 5 UUIDs of the pipeline, the table, the rule, the series, and the time
  since which the condition held, `id` with the state added. The series key of the events table has the rule and the
  state, so removing copies never removes `cleared` because it has the time of a `raised`. The table's name is a
  setting, and a table with other columns is an error.
- **Delivery:** at least once. Every event carries a deterministic ID (table, series, time, rule), so consumers can deduplicate. Events are emitted only after the commit succeeds and are also written to the `events` Iceberg table, which is the durable record and the replay source after a crash (a commit-driven outbox). The events of rules are stored with the rules' state before that, so that several processes with one state raise an incident once ([spec 36](0036-ingest-and-rules.md)).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D36 | An incident is two events with ids of their own and an `incident` in common; the ids are made from what the event is about, never from when it was found | Accepted |

## Open questions and issues

- [#113](https://github.com/polythings/timelake/issues/113) Question: commit-driven event trigger, object-store notification, catalog event or poll
- [#109](https://github.com/polythings/timelake/issues/109) Question: rule engine scope, a rules DSL or YAML presets with a SQL escape hatch
- [#110](https://github.com/polythings/timelake/issues/110) Question: rule state on Lambda, and the sweep cadence for heartbeat rules

## History

- 2026-10-13: planned (F3, SPEC.md §21.3)
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 38; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-24: the events table of the rules (spec 36), with ids and incidents
- 2026-12-25: D36 accepted
