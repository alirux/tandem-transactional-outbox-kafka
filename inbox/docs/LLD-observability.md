# Tandem Inbox: observability LLD

**Version:** 0.1 (draft)  
**Modules:** `tandem-inbox-micrometer` · package `com.codingful.tandem.inbox.micrometer`;
`tandem-inbox-tracing-otel` · package `com.codingful.tandem.inbox.tracing.otel`; and the parts of
increment 4 in `tandem-inbox-core`, `tandem-inbox-kafka` and `tandem-inbox-spring`  
**Depends on:** `tandem-inbox-micrometer`: `tandem-inbox-core`, `micrometer-core` (api).
`tandem-inbox-tracing-otel`: `tandem-inbox-core`, `opentelemetry-api` (api).  
**Increment:** 4 ([HLD §6](HLD.md#6-increments))  
**Implements:** [HLD-observability](HLD-observability.md), [HLD-spring §4](HLD-spring.md#4-configuration-and-observability)

Decisions only; the reasoning is in [background.md §24](background.md#24-the-low-level-design-of-increment-4).
Modelled on Tandem's `tandem-micrometer` and `tandem-tracing-otel` (`../docs/LLD-micrometer.md`).

## 1. Build

- Two new published modules under `libs/`, each with its README. Neither depends on Spring.
- The catalog gains `micrometer` 1.13.15 and `opentelemetry` 1.38.0, the versions Spring Boot 3.3.13
  manages, as Tandem's; `micrometer-core`, `micrometer-observation`, `opentelemetry-api`, the
  OpenTelemetry BOM, SDK and SDK testing (test only).
- `tandem-inbox-micrometer` and `tandem-inbox-tracing-otel` bring their library as `api`: it is the
  reason the module exists, and its types are in the public constructors.
- `tandem-inbox-kafka` gains `slf4j-api` as `implementation`, for the MDC (§5); `kafka-clients` already
  brings it to every application.
- `tandem-inbox-spring` gains `compileOnly` `tandem-inbox-micrometer`, `micrometer-core` and
  `micrometer-observation`, and the matrix tasks put them on their runtime classpaths.

## 2. `tandem-inbox-core`

### 2.1 `InboxSpanRecorder` (SPI, no-op default)

In `core.port`, on the model of `InboxMetrics` and of Tandem's `TandemSpanRecorder`:

```java
public interface InboxSpanRecorder {
    InboxSpanRecorder NOOP = new InboxSpanRecorder() { };
    default boolean isEnabled() { return false; }
    default Span start(String consumer, InboxEvent event) { return Span.NOOP; }
    static InboxSpanRecorder composite(InboxSpanRecorder... recorders) { ... }

    interface Span {
        Span NOOP = new Span() { };
        default Scope makeCurrent() { return () -> { }; }
        default void end(Outcome outcome) { }
        default void fail(Throwable failure) { }
    }
    interface Scope extends AutoCloseable { @Override void close(); }
}
```

- `start` is called once per `apply`, after `requireActive()`; `makeCurrent` wraps the conditional write
  and the handler, so the handler runs inside the span ([HLD-observability §3](HLD-observability.md#3-traces));
  `end` or `fail` is called once, when `apply` returns or throws, before the transaction ends.
- `composite` skips the disabled recorders, returns `NOOP` when none is left, and the one recorder when
  one is left. A failure of a recorder is logged at `WARN` and never reaches `apply`.
- With `NOOP` (the default of `MarkInbox`, `isEnabled()` false), `apply` calls nothing: zero cost when
  off.
- `MarkInbox.Builder` gains `spans(InboxSpanRecorder)`.

### 2.2 `InboxSpanAttributes`

The span name and attribute keys, a frozen contract ([HLD-api-stability §1](HLD-api-stability.md#1-what-100-freezes)),
as constants of a public final class in `core`:

| Constant | Value | From |
|---|---|---|
| `SPAN_NAME` | `tandem.inbox.apply` | |
| `CONSUMER` | `tandem.inbox.consumer` | The consumer name. |
| `SOURCE` | `tandem.inbox.source` | `ce_source`. |
| `EVENT_ID` | `tandem.inbox.event_id` | `ce_id`. |
| `SUBJECT` | `tandem.inbox.subject` | `ce_subject`. |
| `STREAM` | `tandem.inbox.stream` | The stream. |
| `PARTITION`, `OFFSET` | `tandem.inbox.partition`, `tandem.inbox.offset` | The position, when present. |
| `CORRELATION_ID` | `tandem.inbox.correlation_id` | The `correlation-id` header, when present. |
| `OUTCOME` | `tandem.inbox.outcome` | `applied`, `duplicate`, `order_violation`, `failed`. |
| `EXCEPTION_TYPE` | `exception.type` | The class of the failure, never its message. |

`Outcome` gains no method: the recorders map it with `InboxSpanAttributes.outcome(Outcome)`, which
returns the lower case values above.

### 2.3 The stuck gauge

`InboxMetrics` gains two default methods ([HLD-observability §1](HLD-observability.md#1-metrics),
`stuck.age_seconds`):

```java
default void stuck(String consumer, String stream, int partition, Instant since) { }
default void unstuck(String consumer, String stream, int partition) { }
```

- `stuck` when the failure memory of `MarkInbox` ([LLD-core §5.4](LLD-core.md#54-failurememory-unrecorded-skips))
  takes a new entry for a partition, with the time of its first failure: a record failed, or is held by
  the `FAIL` policy. A retry of the same record does not call it again.
- `unstuck` when the entry leaves: the record committed, the offset went back, or a later record passed
  it (a skip, recorded or not). Also when the instance loses the partition (§7): the gauge speaks only of
  partitions this instance owns.
- After a release, `stuck` is called again at the next failed attempt on that partition, with the time the
  record first failed, not the time of the release.
- Per partition, so tagged with the stream and the partition rather than the source. Records with no
  position are not remembered, so they never make a partition stuck.

### 2.4 Tests

| Class | Covers |
|---|---|
| `MarkInboxSpanTest` | Each outcome ends the span with it; a failure ends it with `fail`; the handler runs inside the scope; a recorder that throws changes nothing; `NOOP` is never called. |
| `InboxSpanRecorderTest` | `composite`: disabled recorders dropped, one left returned as is, every one called in order, a failing one isolated. |
| `FailureMemoryTest` | `stuck` on the first failure and on a held record, not on a retry; `unstuck` on commit, on a rewind, on a recorded and on an unrecorded skip, and on a release, once; `stuck` again with the first time when the same record fails after a release, and no second `unstuck` when it commits instead; a release of an unknown partition does nothing. |

## 3. `tandem-inbox-micrometer`

`MicrometerInboxMetrics`, public final, implements `InboxMetrics`:

```java
InboxMetrics metrics = new MicrometerInboxMetrics(meterRegistry);
```

| Port method | Meter | Type | Tags |
|---|---|---|---|
| `applied` | `tandem.inbox.applied` | Counter | `consumer`, `source` |
| `duplicate` | `tandem.inbox.duplicates` | Counter | `consumer`, `source` |
| `orderViolation` | `tandem.inbox.order_violation.count` | Counter | `consumer`, `source` |
| `handlerFailed` | `tandem.inbox.handler.failures` | Counter | `consumer`, `source`, `exception` |
| `unrecordedSkip` | `tandem.inbox.unrecorded_skip.count` | Counter | `consumer`, `source` |
| `skipped` | `tandem.inbox.skipped` | Counter | `consumer`, `source` |
| `stuck`, `unstuck` | `tandem.inbox.stuck.age_seconds` | Gauge | `consumer`, `stream`, `partition` |
| `handleLatency` | `tandem.inbox.handle.latency` | Timer, percentile histogram, at most 1 minute | `consumer`, `source` |
| `endToEndLatency` | `tandem.inbox.end_to_end.latency` | Timer, percentile histogram, at most 1 hour | `consumer`, `source` |

- `isEnabled()` is `true`.
- The meters are built on first use per tag set and kept in a concurrent map, so the hot path is a map
  lookup.
- The gauge reads, at each scrape, the seconds since `since`, or 0 once `unstuck`: a partition that
  recovered stays visible at 0. Its state lives in the adapter, the strong reference Micrometer's weak
  gauge needs.
- The histograms publish buckets, not precomputed percentiles, so a percentile across instances is
  computed by the TSDB. Their ceilings are fixed; a constructor that takes them comes when a user needs
  it.
- Never the aggregate id as a tag ([HLD-observability §1](HLD-observability.md#1-metrics)).

| Test | Covers |
|---|---|
| `MicrometerInboxMetricsTest` | On a `SimpleMeterRegistry`: each row with its name, type and tags; the gauge's age growing and back to 0; the same meter reused across calls; the counters after a run of each outcome through `MarkInbox` on the in memory store. |

## 4. `tandem-inbox-tracing-otel`

`OtelInboxSpanRecorder`, public final, implements `InboxSpanRecorder`:

```java
InboxSpanRecorder spans = new OtelInboxSpanRecorder(openTelemetry);
```

- The tracer of the instrumentation scope `com.codingful.tandem.inbox`; the application's propagator
  (`openTelemetry.getPropagators().getTextMapPropagator()`), so the format read is the one configured.
- `start`: extracts the parent from the event's `traceparent` and `tracestate`, from `Context.root()`.
  **No valid parent, no span**: an event with no trace context, or one the propagator cannot read, gets
  `Span.NOOP`, as Tandem's relay does, rather than a root trace holding one consumer span. Otherwise a
  span `tandem.inbox.apply` of kind `CONSUMER`, child of that parent, with the attributes of §2.2.
- `makeCurrent`: the span's own `Scope`, so a span the handler opens (an event it writes to its own
  Tandem outbox) continues the trace.
- `end(outcome)`: sets `tandem.inbox.outcome`, ends the span. `fail(e)`: sets the outcome `failed`,
  `exception.type`, the status `ERROR` with no description, ends the span. Never the exception's
  message, never a header value beyond the ids, never the payload.

| Test | Covers |
|---|---|
| `OtelInboxSpanRecorderTest` | On the SDK with an in memory exporter: the span is a child of the record's `traceparent`, with every attribute; no span without a parent or with an unreadable one; each outcome; a failure with its type and no message; a span opened by the handler is a child of the inbox's. |

## 5. The MDC, in `tandem-inbox-kafka`

`MdcInboxSpanRecorder`, public final, implements `InboxSpanRecorder`
([HLD-observability §2](HLD-observability.md#2-logs)):

```java
Inbox inbox = MarkInbox.builder("billing", store, transactions)
        .spans(InboxSpanRecorder.composite(new MdcInboxSpanRecorder(), otelSpans))
        .build();
```

- `makeCurrent` puts in the SLF4J MDC, for the time of the scope, `ce_id`, `ce_subject`, `ce_source` and,
  when present, `correlation_id` (from the `correlation-id` header) and `trace_id` (the second field of
  `traceparent`); `close` puts back the values those keys had before, or removes them.
- `start`, `end` and `fail` do nothing else; `isEnabled()` is `true`.
- A logging concern placed with the transport, as the HLD places it, and shaped as a span recorder so
  that the core runs it around the handler on every tier.

| Test | Covers |
|---|---|
| `MdcInboxSpanRecorderTest` | The keys present inside the scope and as before after it, a previous value restored, the optional keys absent without their headers, through `MarkInbox` on the in memory store. |

## 6. Spring

### 6.1 Metrics

`TandemInboxMicrometerAutoConfiguration`, in `tandem-inbox-spring`, on the model of Tandem's
`TandemMicrometerAutoConfiguration`:

- `@ConditionalOnClass` on `MeterRegistry` and `MicrometerInboxMetrics`, after Spring Boot's
  `CompositeMeterRegistryAutoConfiguration` (both generations by name), before
  `TandemInboxAutoConfiguration`, and when a single `DataSource` candidate exists.
- One bean, `@ConditionalOnBean(MeterRegistry.class)` and `@ConditionalOnMissingBean(InboxMetrics.class)`:
  `new MicrometerInboxMetrics(registry)`. `Inboxes` and `InboxAdmin` already take the application's
  `InboxMetrics`.

### 6.2 Traces and MDC

- `ObservationInboxSpanRecorder`, package private in `tandem-inbox-spring`: when an observation is
  current on the listener thread (Spring Kafka's listener observation, `observation-enabled`), `end`
  adds to it the low cardinality `tandem.inbox.outcome` and the high cardinality ids of §2.2, and `fail`
  adds the outcome `failed` and `exception.type`. It opens no span of its own, and does nothing when no
  observation is current ([HLD-spring §4](HLD-spring.md#4-configuration-and-observability)). A bean when
  an `ObservationRegistry` bean exists, after Spring Boot's `ObservationAutoConfiguration` (both
  generations by name).
- `TandemInboxKafkaAutoConfiguration` adds the `MdcInboxSpanRecorder` bean, unless
  `tandem.inbox.logging.mdc=false`.
- `MarkInboxes` builds each inbox with `InboxSpanRecorder.composite` of every `InboxSpanRecorder` bean,
  in their order. An application that wants a span of its own instead of the observation's defines an
  `OtelInboxSpanRecorder` bean.

| Property | Type | Default | Meaning |
|---|---|---|---|
| `tandem.inbox.logging.mdc` | boolean | `true` | Put the ids of the event in the SLF4J MDC around the handler. |

### 6.3 Tests

| Module | Class | Covers |
|---|---|---|
| spring | `TandemInboxMicrometerAutoConfigurationTest` | The bean with a `MeterRegistry`, none without, none when the application has an `InboxMetrics`. |
| spring | `ObservationInboxSpanRecorderTest` | The key values added to the current observation for each outcome and a failure; nothing without one. |
| spring | `TandemInboxAutoConfigurationTest` | The recorder bean with an `ObservationRegistry`; the inboxes built with every recorder bean. |
| spring-kafka | `TandemInboxKafkaAutoConfigurationTest` | The MDC bean, and none with the property false. |
| spring-kafka | `SpringKafkaEndToEndIT` | With Spring Kafka's observation on and an `ObservationRegistry` that keeps what it observed: the outcome and ids on the listener's observation, and the MDC the annotated listener sees, for events produced by a released Tandem. |

## 7. A partition that moves to another instance

The failure memory cannot see a rebalance: the instance that loses a stuck partition receives no later record
of it, so its gauge would grow until a restart while the new owner has moved on. The transport tells the
inbox, through `Inbox.released` ([LLD-core §5.4](LLD-core.md#54-failurememory-unrecorded-skips)).

### 7.1 A consumer that owns its loop

`InboxRebalanceListener`, public final in `tandem-inbox-kafka`, implements Kafka's
`ConsumerRebalanceListener`:

```java
consumer.subscribe(List.of("invoices"), new InboxRebalanceListener(inbox));
new InboxRebalanceListener(inbox, "billing-invoices");   // the stream given to KafkaDelivery.of
```

- `onPartitionsRevoked` and `onPartitionsLost` call `released` for each partition, with the topic as the
  stream, or with the stream given. `onPartitionsAssigned` does nothing.
- Kafka calls them on the thread that polls, so in a loop that applies its records on that thread no record
  is in progress. A loop that applies on other threads waits for them first; a failure that arrives after the
  release would report the partition stuck again.
- An application with a listener of its own calls `inbox.released` from it.

### 7.2 Spring Kafka

- `Inboxes` gains `void released(String stream, int partition)`, which calls every inbox built so far. It
  does not tell the consumer names apart; §7.3 says what that costs.
- `InboxContainerRebalanceListener`, package private in `tandem-inbox-spring-kafka`, a
  `ConsumerAwareRebalanceListener` that calls the listener it wraps, if any, with the same method the
  container would have called (the consumer aware one when the wrapped listener is consumer aware, else the
  plain one), then releases each partition revoked or lost. It releases after, before and after the commit
  alike, because the application's listener may wait there for records applied on other threads, and one that
  fails meanwhile reports its partition stuck. It releases also when that listener throws, and a release that
  fails is logged at `WARN` and never stops the rebalance.
- The container calls lost and then revoked for the same partitions: `released` is idempotent.
- With no listener to wrap, it logs the partitions assigned, revoked and lost at `INFO` with the group, on the
  module's own logger, because setting a listener removes the one of Spring Kafka that logged them.
- `RebalanceListenerPostProcessor`, package private, a `BeanPostProcessor` from a static bean method of
  `TandemInboxKafkaAutoConfiguration`, sets it on the container
  properties of every `AbstractKafkaListenerContainerFactory` bean, Spring Boot's and the application's own,
  around the listener found there. It resolves `Inboxes` at a rebalance, not when it is created, so
  that it initialises no bean early. No rebalance listener bean: Spring Boot takes one only when it is
  unique, so a second would silently remove the application's.
- **Streams.** A rebalance names topics, and the memory is keyed by stream. `KafkaListenerBinder` keeps, per
  topic, the streams its listeners gave to it (`@TransactionalInbox(stream = ...)`), and the listener releases
  the topic and those streams. The plain tier with a stream of its own calls `Inboxes.released` from the
  application's rebalance listener.

### 7.3 Limits

- **A release can silence a partition that is still stuck here**, until its next failed attempt: the
  partition came back to this instance, moved to another thread of it, or is read by another consumer name of
  the same application whose group did not rebalance. The next attempt reports it again with its first age. The
  gap is at most the back off in progress.
- **A stopped container reports 0.** It gives its partitions back, and nobody retries the record there. A
  container stopped by the application, or by an error handler that stops it, is seen by the consumer lag and
  by Spring's container events, not by this gauge.
- **Not covered**: a container the application builds without a factory, and a rebalance listener set by a
  container customizer or on the container itself, which replaces the one of the factory. Both can call
  `Inboxes.released`. An inbox built with `MarkInbox.builder` instead of `Inboxes` is released by the
  application.
- **A consumer whose thread hangs in a handler** learns that it lost its partitions only at its next poll, and
  reports them stuck until then.
- **The age is of this instance.** One that never saw the record fail, or was restarted, counts from its own
  first failure.
- Manually assigned partitions never rebalance: nothing changes.

### 7.4 Tests

| Module | Class | Covers |
|---|---|---|
| core | `FailureMemoryTest` | §2.4, through `MarkInbox`. |
| micrometer | `MicrometerInboxMetricsTest` | The gauge at 0 after a release, and back at the age since the first failure. |
| kafka | `InboxRebalanceListenerTest` | Revoked and lost partitions released under the topic and under a given stream; assigned ones not. |
| spring | `TandemInboxAutoConfigurationTest` | `Inboxes.released` reaches every inbox built, whatever its consumer name and policy. |
| spring-kafka | `InboxContainerRebalanceListenerTest` | A consumer aware and a plain listener each called once per event with the method the container uses; the release after it, and also when it throws; a release that fails; the listener wrapped by a plain one; events read under a stream of their own; no inboxes. |
| spring-kafka | `KafkaListenerBinderTest` | The streams the listeners of a topic gave to it. |
| spring-kafka | `TandemInboxKafkaAutoConfigurationTest` | The listener on Spring Boot's factory and on one of the application, with the application's listener kept, on every Boot line. |
| spring-kafka | `RebalanceIT` | On a real broker, on Spring Boot 4 too (`bootFourIntegrationTest`), two instances of one group: a partition stuck on the first moves to the second, which applies the record; the first is no longer stuck on it, and still is, with the same age, on the one it kept. Then a record that fails on both, its partition back on the first: the age counts from its first failure there. |
