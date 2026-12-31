# Tandem Inbox: `tandem-inbox-kafka` LLD

**Version:** 0.1 (draft)  
**Module:** `tandem-inbox-kafka` · package `com.codingful.tandem.inbox.kafka`  
**Depends on:** `tandem-inbox-core`, `kafka-clients` (api)  
**Increment:** 1 (the mapping of a record); the library's own consumer loop later ([HLD-modes §2](HLD-modes.md#2-parallel-per-aggregate-later))  
**Implements:** [HLD §5](HLD.md#5-modules-and-ports) ([Why](background.md#196-why-the-kafka-mapping-comes-with-increment-1))

Decisions only; the reasoning is in [background.md §20](background.md#20-the-low-level-design-of-increment-1).
The other modules of increment 1: [LLD-core](LLD-core.md), [LLD-jdbc](LLD-jdbc.md), [LLD-test](LLD-test.md).

## 1. `KafkaDelivery`

A public final class of static methods, no state:

```java
Delivery KafkaDelivery.of(ConsumerRecord<?, ?> record);                          // stream = topic
Delivery KafkaDelivery.of(ConsumerRecord<?, ?> record, String stream);           // configured stream
Delivery KafkaDelivery.fromRetryTopic(ConsumerRecord<?, ?> record, String originStream);
```

| `Delivery` field | From the record |
|---|---|
| `stream` | The topic, or the name given. |
| `key` | A `String` key as is; a `byte[]` key decoded as UTF-8; `null` for a missing key or any other type. |
| `headers` | Each header decoded as UTF-8; for a repeated name the last one wins, as `Headers.lastHeader` reads it; a header with a `null` value is left out. |
| `position` | `Position(partition, offset)`; `null` from `fromRetryTopic` ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)). |

The value is never read.

- `slf4j-api` joins the module's dependencies with increment 4, for `MdcInboxSpanRecorder`, the MDC
  around the handler ([LLD-observability §5](LLD-observability.md#5-the-mdc-in-tandem-inbox-kafka)).

`InboxRebalanceListener`, the `ConsumerRebalanceListener` of a consumer that owns its loop, is in
[LLD-observability §7.1](LLD-observability.md#71-a-consumer-that-owns-its-loop).

## 2. Tests

| Class | Covers |
|---|---|
| `KafkaDeliveryTest` | Each row of §1: the three factories, keys of each type, repeated and `null` headers. Unit, no broker. |
| `EndToEndIT`, `MySqlEndToEndIT` | `@Tag("integration")`, with the marks on PostgreSQL and on MySQL. A released Tandem (`tandem` in the version catalog, from Maven Central) writes events with its outbox and its relay publishes them; a plain poll loop with `JdbcTransactions`, `JdbcMarkStore` and `MarkInbox` applies them to an effect table (§2.1). |

The test classpath adds `tandem-inbox-jdbc`, `tandem-inbox-test` and Tandem's own modules; none of
them reaches the published POM.

### 2.1 End to end scenarios

On `TandemInboxTestContainer` ([LLD-test §6](LLD-test.md#6-tandeminboxtestcontainer)), with
`RecordingMetrics`. Each asserts that every effect is applied exactly once, in id order per aggregate.

| Scenario | Driven by | Also asserts |
|---|---|---|
| Steady consumption | Events of several aggregates through Tandem's relay. | `applied` equals the events. |
| Offset rewind | The consumer seeks to the beginning and reads everything again. | Every record a duplicate; `order_violation` zero. |
| Crash after the effect, before the commit | The handler throws once for one event. | The record retried in place; `handler.failures` one. |
| Crash between the commit and the offset commit | The loop stops without committing the offsets; a new consumer of the group resumes. | Duplicates only. |
| Unrecorded skip | The loop passes over a failed record. | `unrecorded_skip` one. |
| Unserialized producer | Records written straight to the topic with `ce_id` out of order for one aggregate, at new offsets. | `order_violation` equal to the reorders injected; the late events not applied. |

## 3. Open questions

- None of its own.
