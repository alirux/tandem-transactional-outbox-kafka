# Observability

How to see that the consumer keeps up and applies every event once: the metrics and the alerts on them,
the traces that join the consumer to the producer, and the ids in your log lines.

!!! question "The question this page answers"
    **What do I put on the dashboard, what do I alert on, and how do I follow one event across services?**

Nothing is on by default in plain Java, and nothing is imposed: each piece is an adapter you add. Never
the payload: metrics, spans and log context carry structural ids only.

## 1. The metrics

| Metric | Type | Tags | Priority | What it says |
|---|---|---|---|---|
| `tandem.inbox.applied` | Counter | `consumer`, `source` | High | Events applied, counted on commit. |
| `tandem.inbox.duplicates` | Counter | `consumer`, `source` | Medium | Events discarded by the mark: redeliveries and republishes. |
| `tandem.inbox.order_violation.count` | Counter | `consumer`, `source` | **Critical** | Events below the mark at a new offset and outside the last ids and the skipped ids: a probable loss ([Errors](errors.md#4-ordering-violations)). |
| `tandem.inbox.handler.failures` | Counter | `consumer`, `source`, `exception` | High | Failed attempts, each counted once. |
| `tandem.inbox.stuck.age_seconds` | Gauge | `consumer`, `stream`, `partition` | **Critical** | Seconds since the record a partition is retrying first failed; 0 when it moves or, **Since 0.2**, when another instance takes the partition. |
| `tandem.inbox.unrecorded_skip.count` | Counter | `consumer`, `source` | **Critical** | Failed records passed over without a recorded skip: lost effects ([Errors](errors.md#6-unrecorded-skips)). |
| `tandem.inbox.skipped` | Counter | `consumer`, `source` | High | Events skipped by an operator or by the `InboxSkipRecoverer` ([Recovery](recovery.md)). |
| `tandem.inbox.handle.latency` | Timer, histogram | `consumer`, `source` | High | The transaction of one event: mark, handler, commit. |
| `tandem.inbox.end_to_end.latency` | Timer, histogram | `consumer`, `source` | Medium | From the event's `ce_time` to the commit, across two clocks. |

Consumer lag is Kafka's own metric (`records-lag-max`, or your exporter's): Tandem Inbox does not repeat
it. Lag and `stuck.age_seconds` together tell a slow consumer from a stopped partition.

Each counter grows in the process where the thing happened. For `tandem.inbox.skipped` that is the process
that performed the skip: the consumer for the `InboxSkipRecoverer` and for an Admin API embedded in it. A skip
through the [standalone server](admin-api.md#3-standalone) does not show in the consumer's metrics, and that
server publishes none of its own: the [record of the operations](recovery.md#9-the-record-of-the-operations)
has every skip, whoever performed it.

The latencies publish histogram buckets, so compute a percentile across instances in your time series
database (`histogram_quantile` in Prometheus) rather than averaging percentiles.

### 1.1 Plain Java

Add `tandem-inbox-micrometer` and give the inbox, and the admin, your `MeterRegistry`:

```java
InboxMetrics metrics = new MicrometerInboxMetrics(meterRegistry);

Inbox inbox = MarkInbox.builder("billing", store, transactions).metrics(metrics).build();
InboxAdmin admin = MarkAdmin.builder(adminStore, transactions).metrics(metrics).build();
```

Any other metrics system implements `InboxMetrics` itself: every method has a no-op default.

**Since 0.2**, subscribe with an `InboxRebalanceListener` (`tandem-inbox-kafka`):

```java
consumer.subscribe(List.of("invoices"), new InboxRebalanceListener(inbox));
```

It tells the inbox which partitions this instance lost in a rebalance. Without it, an instance that loses a
stuck partition goes on reporting it as stuck, with a growing age, after the new owner has moved past the
event. If you read the events under a stream name of your own, pass it as the second argument (it is used for
every topic of the consumer); if you have a
rebalance listener already, call `inbox.released(stream, partition)` from it for each partition revoked or lost.
A loop that applies its records on other threads waits for them first, then calls it: a failure that arrives
later would report the partition as stuck again.

### 1.2 Spring Boot

Add `tandem-inbox-micrometer` next to Spring Boot's actuator. When the application has a `MeterRegistry`,
the autoconfiguration binds the metrics to it; an `InboxMetrics` bean of your own takes precedence.

**Since 0.2** every container factory tells the inboxes the partitions lost in a rebalance, and your own
rebalance listener is still called. Three cases are left to you, by calling `Inboxes.released(stream, partition)`
from your listener for each partition revoked or lost: a container built without a container factory, a listener
set by a container customizer or on the container itself (it replaces ours, so release the topic and every
stream name you gave its events), and the plain tier reading events under a stream name of its own.

## 2. Alerts

The three critical signals each mean a lost or stopped effect. In Prometheus, with Micrometer's naming
(dots become underscores, counters gain `_total`), for example:

| Alert | Expression | Why |
|---|---|---|
| Ordering violation | `increase(tandem_inbox_order_violation_count_total[5m]) > 0` | An event arrived after a later one of its aggregate and was discarded. Find the cause ([Prerequisites](prerequisites.md)), then the [runbook](recovery.md#7-runbook-the-producers-ids-went-back) if many aggregates of one source are hit at once. |
| Unrecorded skip | `increase(tandem_inbox_unrecorded_skip_count_total[5m]) > 0` | A framework passed over a failed record. Its effect is lost: replay it from the producer's outbox and fix the error handler. |
| Stuck partition | `max by (consumer, stream, partition) (tandem_inbox_stuck_age_seconds) > 600` | A poison event is stopping a partition. Follow the [poison event runbook](recovery.md#3-runbook-a-poison-event). |
| Skips | `increase(tandem_inbox_skipped_total[1h]) > 0` | Informational: someone, or the recoverer, skipped an event in a process you scrape. Check the [record](recovery.md#9-the-record-of-the-operations). |

Pick the stuck threshold above your normal retry time: with the default back off, a transient failure
recovers in seconds. What the alert does not say:

- After a rebalance the age can read 0 until the next attempt fails, one back off at most; it then counts from
  the first failure seen by that instance, not from the rebalance. On Spring the rebalance can be of another
  consumer of the same application that reads the same topic. The age already measures the duration, so leave
  `for` out of this alert: a single 0 would start it again.
- An instance that never saw the event fail, or was restarted, counts from its own first failure.
- A consumer whose thread hangs in your handler learns that it lost the partition only at its next poll, and
  reports it as stuck until then.
- A stopped listener container owns no partition, so it reports 0. If your error handler stops the container,
  alert on the consumer lag too.

## 3. Traces

One span per record, child of the trace context the producer propagated (Tandem's `traceparent`). Its
attributes are the structural ids and the outcome:

| Attribute | Value |
|---|---|
| `tandem.inbox.consumer`, `tandem.inbox.source`, `tandem.inbox.stream` | The consumer name, `ce_source`, the stream. |
| `tandem.inbox.event_id`, `tandem.inbox.subject` | `ce_id`, `ce_subject`. |
| `tandem.inbox.partition`, `tandem.inbox.offset` | The record's position, when the transport has one. |
| `tandem.inbox.correlation_id` | The `correlation-id` header, when present. |
| `tandem.inbox.outcome` | `applied`, `duplicate`, `order_violation` or `failed`. |
| `exception.type` | The class of a failure; never its message. |

Traces are sampled: they show what happened to one event, never that the consumer keeps up. That is the
metrics' job.

### 3.1 Plain Java, with OpenTelemetry

Add `tandem-inbox-tracing-otel` and give the inbox your `OpenTelemetry`:

```java
Inbox inbox = MarkInbox.builder("billing", store, transactions)
        .spans(new OtelInboxSpanRecorder(openTelemetry))
        .build();
```

- The span is named `tandem.inbox.apply`, of kind `CONSUMER`. Its parent is read with your application's
  propagator, so the format is the one you configured (W3C by default).
- The handler runs inside the span: an event the handler writes to its own Tandem outbox continues the
  same trace, from the producer's request to your effect and beyond.
- **An event with no trace context gets no span**, rather than a trace of its own holding one consumer
  span. Turn on trace propagation on the producer (Tandem captures the context on insert) to have them.

### 3.2 Spring Boot

Turn on Spring Kafka's listener observation, with a tracing bridge (Micrometer Tracing) in the
application:

```yaml
spring:
  kafka:
    listener:
      observation-enabled: true
```

Spring Kafka then opens a span per record, and Tandem Inbox adds its outcome and ids to that observation
instead of opening a second span: the outcome, consumer, source and stream as low cardinality key values
(also tags of the observation's own timer), the ids as high cardinality ones. Without the observation,
nothing is added.

To have the inbox's own span instead, as in plain Java, define an `OtelInboxSpanRecorder` bean.

## 4. The ids in your logs

Around the handler, the ids of the event are put in the SLF4J MDC, so your own log lines carry them:

| MDC key | Value |
|---|---|
| `ce_id`, `ce_subject`, `ce_source` | The event's id, aggregate and producer. |
| `correlation_id` | The `correlation-id` header, when present. |
| `trace_id` | The trace id of the record's `traceparent`, when present. |

The values the keys had before are put back afterwards. Add them to your log pattern, for example
`%X{ce_source} %X{ce_id}` with Logback.

`ce_subject` is the aggregate's id. If yours identifies a person (an email address, a tax code), whatever writes
the whole MDC, as most JSON log encoders do, puts it on every line of the handler: leave the key out of the
encoder, or turn the MDC off.

On Spring this is on by default; `tandem.inbox.logging.mdc=false` turns it off. In plain Java, add the
recorder of `tandem-inbox-kafka`, combined with a tracing one if you have it:

```java
Inbox inbox = MarkInbox.builder("billing", store, transactions)
        .spans(InboxSpanRecorder.composite(new MdcInboxSpanRecorder(), new OtelInboxSpanRecorder(openTelemetry)))
        .build();
```

The library's own log lines, their loggers and levels are in [Errors](errors.md#7-logs).
