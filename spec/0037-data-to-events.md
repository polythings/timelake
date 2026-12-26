---
number: 37
title: Data to events
area: Services
status: in-progress
updated: 2026-12-25
versions: [unreleased]
related: [36, 39]
issues: [109, 110, 113, 487, 489]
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

### The events table, part 2
Built with [#482](https://github.com/polythings/timelake/issues/482), except for what the new kinds of rules fill:
`setting`, `target`, and `params` are null so far. `raised` and `cleared` remain, and a third `state`, `fired`, is for
rules without an end. The columns besides the first ones:

| Column | |
|---|---|
| `setting` | The `key` of the setting that applied, if a rule has several for a series |
| `reason` | Why now: `rows`, `overdue`, `delay`, `aborted`, `window`, `schedule`, `repeat`, `change`, or `forgotten` |
| `until` | With `since`, the span that the event covers: rows with `since <= time < until`. A window or tick ends where the next one begins. A span that ends with a row ends a microsecond after it. In a group whose rows come out of order, a row that counts can be outside: the state has no times for that alone, two for each group and rule |
| `rows` | How many rows the rule counted |
| `periods` | How many windows, ticks, or incidents the event stands for, mostly 1 |
| `target`, `params` | From the rule or the setting: a name, and JSON as text. Never read by the engine |
| `part`, `seq` | The part of the source, and a number that grows with each of its events |

- `seq` is kept in the rules' state. A state that begins anew starts with the time in microseconds, so that its numbers
  are higher than all before, also if somebody removed the files.
- The columns of the series key that a group doesn't have are null.
- **No event replaces another** (D50). The table keeps one row for each series key and time. `setting` and `part`
  join the key, since each part has a state of its own (D67).
  And each event of a rule, setting, and group is later than the one before it: if its `time` isn't, it gets the next
  microsecond. The state has the time of the last one. That matters for two occurrences with the same time, for one
  that arrives late, and for a limit that moves twice on the same newest row. `since` and `until` keep the times of the
  rows, which can come in any order in a group: `since` is before `until` all the same.
- `incident` is made from the pipeline, the table, the part, the rule, `setting`, the group, and the time of its event `raised`:
  two incidents of a group can have one `since`. `id` is made from it and `state`, and that of a repeat from its `time`
  too, since a repeat has the incident of the first event.
- **The columns of the series key have the widest type** that Iceberg lets their own become: `long` for `int`, `double`
  for `float`, and 38 digits for a decimal. So the events table still fits when another engine widens one.
- **All of these columns are there from the start,** null where nothing fills them yet. An events table without one of
  them is an error, since Timelake can't add columns to a table. A kind of rule that comes later has
  to do with these columns, or needs a new events table until that is possible.
- The events table has the events of all rules, also of those without a sink. Such a rule is a trial.

### Delivery
Not built yet.

```yaml
outputs:
  sinks:
    jobs: { sqs: { queue_url: "https://sqs.us-east-2.amazonaws.com/123456789012/jobs.fifo" } }
    hook: { webhook: { url: "https://example.com/events", secret: "${WEBHOOK_SECRET}" } }
```

- **The events table is the outbox.** The state says that an event exists, the table keeps it, and then it is sent. A
  batch of rows is acknowledged once its events are in the table, and doesn't wait for a sink.
- **How far a sink got** is a numbered file for each sink and part,
  `<table>/ingest/<pipeline>/sinks/<table-id>/<sink>/<part>/`: the `seq` up to which everything was sent, and later
  ones that were sent, too. It is written after sending, at most once a second. A process that ends before that sends
  some events again, with the same `id`. The folder has the table's id, as that of the rules' state has: a table that
  is created again must not believe that its events were sent.
- **One process sends** the events of a part to a sink, or two would send everything twice and mix the order. It holds
  the file as the Kinesis input holds its positions, and another one takes over when it falls silent. One that was only
  slow and comes back finds that out: it checks before each round that it still holds the file, and stops sending if
  not. A round that was under way meanwhile can send events that the other one sends too. The worst is a doubled event
  with the same `id`; none is left out.
- **From memory or from the table.** New events are sent from memory. After a start, or if more than `max_unsent`
  (10,000) wait, they are read from the table by `part` and `seq`. The limit is about memory: rules and rows go on.
  Events that the table's retention removes before they were sent are lost, and the log says so before that.
- **Failures** are tried again with growing waits. An event waits for the earlier ones of its series or group, but not
  for those of others. What the target refuses for good, such as a message that is too large, goes to the dead-letter
  table with the reason, and later events of the series follow. A missing queue or a wrong password isn't such a
  refusal: every event would end up there because of a mistake in the configuration.
- **Order** holds within a part of the source. When a series moves to another part ([spec
  36](0036-ingest-and-rules.md), D41), its last events from the old part can arrive after the first from the new.
- **SQS:** in a FIFO queue, the message group is the rule's series or group as a hash, since a group id has at most 128
  characters, and the deduplication id is the event's `id`. SQS forgets it after 5 minutes, so a consumer still has to
  leave out ids that it has seen.
- **Webhook:** an HTTP POST with the headers and the HMAC-SHA256 signature of the [Standard
  Webhooks](https://www.standardwebhooks.com) specification. Status 2xx is success, and 400, 413, and 422 are refusals.
  Anything else, no answer included, is tried again. Redirects are not followed, and count as a failure: the signed
  event would go to another host.
- **CloudEvents** in JSON is the envelope: `id` is the event's, `source` the pipeline and table, `type`
  `dev.timelake.rule.raised` or the other states, `subject` the series or group, and `data` the event's row.
- **How long it takes.** Rules look at rows after their commit. So an event is out after up to `buffer.max_age` (10 s
  by default), the commit, the state, the events table, and the sending. A shorter `max_age` makes that faster and
  costs more commits. The docs are to give the measured times, and what a shorter one costs.
- **On AWS Lambda** nothing runs between two calls. So a function waits for `Pipeline::deliver()` before it returns,
  and a scheduled sweep sends what is left.
- **Sinks that need a cloud's SDK** are features of the crate, off by default.

### Health of each series
Planned as a query function on the last-value index and the table, not as a part of the rules: live, delayed, or silent
by how often a series usually sends, with its rate and its gaps. Where it goes is open
([#489](https://github.com/polythings/timelake/issues/489)).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D36 | An incident is two events with ids of their own and an `incident` in common; the ids are made from what the event is about, never from when it was found | Accepted |
| D43 | One events table for incidents and for rules that fire once, with a third state, `fired`. Alternative: a table of their own, which every sink and every query would have to join | Accepted |
| D44 | An event covers `since <= time < until`, so windows and ticks touch without a gap or an overlap. Alternative: both ends included, which gives a window the end `12:59:59.999999` | Accepted |
| D45 | The events table is the outbox, and each sink remembers how far it got by part and number. Alternative: a queue of files for each sink, which stores every event twice | Accepted |
| D46 | A rule names its sinks. Without one, its events are only in the table. Alternative: all sinks by default, which starts jobs for a rule that somebody only wants to try | Accepted |
| D50 | The events of a rule, setting, and group have times that differ by at least a microsecond, so none replaces another. Alternative: the `id` in the series key, which gives the last-value index an entry for every event | Accepted |

## Open questions and issues

- [#113](https://github.com/polythings/timelake/issues/113) Question: commit-driven event trigger, object-store notification, catalog event or poll
- [#109](https://github.com/polythings/timelake/issues/109) Question: rule engine scope, a rules DSL or YAML presets with a SQL escape hatch
- [#110](https://github.com/polythings/timelake/issues/110) Question: rule state on Lambda, and the sweep cadence for heartbeat rules
- [#487](https://github.com/polythings/timelake/issues/487) Events: send them to Amazon SQS and webhooks
- [#489](https://github.com/polythings/timelake/issues/489) Health of each series: live, delayed, or silent, with its gaps

## History

- 2026-10-13: planned (F3, SPEC.md §21.3)
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 38; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-24: the events table of the rules (spec 36), with ids and incidents
- 2026-12-25: D36 accepted
- 2026-12-25: the design of delivery, and of events that fire once and cover a span (rules, part 2)
- 2026-12-25: the events table has spans, counts, reasons, and numbers (#482)
- 2026-12-25: `part` belongs to the key of the events table and to the ids (D67 in spec 36)
