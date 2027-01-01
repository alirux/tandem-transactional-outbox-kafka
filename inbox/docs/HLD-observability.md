# Tandem Inbox: Observability

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#5-observability).

Metrics, logs and traces follow Tandem's rules: ports in core with a no-op default, adapters in opt-in
modules, nothing imposed on the application, and never a payload.

## 1. Metrics

An `InboxMetrics` port in core, no-op by default; the `tandem-inbox-micrometer` module binds it to a
Micrometer `MeterRegistry`. Every metric is tagged with the consumer name and `ce_source`, never with
the aggregate id.

| Metric | Type | Description | Priority |
|---|---|---|---|
| `tandem.inbox.applied` | Counter | Events applied. | High |
| `tandem.inbox.duplicates` | Counter | Events discarded by the mark. | Medium |
| `tandem.inbox.order_violation.count` | Counter | Probable ordering violations: an event below the mark, at a new offset (or on RabbitMQ), outside the last N ids and the skipped ids ([HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer)). A redelivery at an offset already passed is never counted. Under the `fail` policy ([HLD §4.1](HLD.md#41-the-api)) every retry of the held record counts again. | **Critical** |
| `tandem.inbox.handler.failures` | Counter | Attempts that failed, each counted once, tagged with the exception class: the handler threw, or the transaction did not commit after the handler returned ([HLD §5.2](HLD.md#52-what-apply-does)). | High |
| `tandem.inbox.stuck.age_seconds` | Gauge | Inline mode: per partition, seconds since the record it is retrying first failed; 0 when not stuck. Only for partitions the instance owns: 0 once another instance takes the partition ([LLD-observability §7](LLD-observability.md#7-a-partition-that-moves-to-another-instance)). | **Critical** |
| `tandem.inbox.unrecorded_skip.count` | Counter | Records whose last attempt failed (the handler threw, or the transaction did not commit) and that the framework then passed over without the recorded skip (§1.1). | **Critical** |
| `tandem.inbox.skipped` | Counter | Events skipped by an operator, counted by the process that performs the skip ([HLD-recovery §2](HLD-recovery.md#2-operations)). | High |
| `tandem.inbox.handle.latency` | Timer (histogram) | The transaction of one event: mark, handler, commit. | High |
| `tandem.inbox.end_to_end.latency` | Timer (histogram) | From the event's `ce_time`, when present, to the commit. An approximation across two clocks. | Medium |

The durable mode adds the gauges of its table, as Tandem's outbox does: pending count, age of the
oldest pending message, failed count, messages blocked behind a failed one.

Consumer lag (offsets behind the end of the partition) is Kafka's own metric and is not duplicated.

### 1.1 Unrecorded skips

Common to every integration, in core ([HLD §5.2](HLD.md#52-what-apply-does)). Per partition (or
queue), in memory, the library remembers the record whose last attempt failed: the handler threw, or
the transaction completed without committing (a failure at flush or commit, after the handler
returned, seen through `afterCompletion`). When the next record
it sees there is a different one, at a higher offset, it reads the mark of the failed record: if the
mark is still below its id and the id is not among the skipped ids, the framework skipped it. Counted in `unrecorded_skip.count` and logged
(§2).

- A mark at or above the id means the record was applied by another instance; its id among the skipped ids
  means the recorded skip of [HLD-recovery §2](HLD-recovery.md#2-operations): nothing is reported. A rebalance
  needs no special case here.
- A record held by the `fail` policy on an ordering violation ([HLD §4.1](HLD.md#41-the-api)) is
  remembered too. Its id is already below the mark, so the check reads the last N ids instead: the id
  among them means a recorded skip, and a mark now below the id means a reset; anything else is an
  unrecorded skip.
- A detection, not a prevention: the effect is already lost when it fires.
- Lost on restart. ([Why](background.md#63-why-the-error-handler-matters))

## 2. Logs

- `tandem-inbox-core` and `tandem-inbox-jdbc` log through `System.Logger` (no dependency); the
  transport modules through SLF4J, already present with their broker clients. No logging
  configuration is shipped.
- Logged: structural ids only (consumer name, `ce_source`, `ce_id`, `ce_subject`, topic, partition,
  offset), counts, timings, exception classes. Never the payload, never header values beyond those
  ids.
- Levels: a duplicate at `DEBUG`; a handler failure at `WARN` with the attempt number; an ordering
  violation at `ERROR`, under either policy, as Tandem logs its twin signal; an unrecorded skip at `WARN`, with the structural ids of the skipped record; an operator operation (reset, skip, delete) at `INFO`, with operator and reason.
- Around the handler, the transport module puts `ce_id`, `ce_subject`, `ce_source` and, when present,
  the correlation id and trace id in the SLF4J MDC, so the application's own log lines carry them.

## 3. Traces

- Off by default, zero cost when off. A tracing port in core; the `tandem-inbox-tracing-otel` module
  implements it with the application's OpenTelemetry propagator, so the format it reads is the one
  the application configured.
- One span per record, child of the context in the record's headers (Tandem's `traceparent`). Its
  attributes are the structural ids of §2 and the outcome: `applied`, `duplicate`, `order_violation`,
  `failed`.
- The handler runs inside that span: an event the handler writes to its own Tandem outbox continues
  the same trace.
- Traces are sampled, so they are never the evidence that the consumer keeps up: that is the metrics'
  job.
