# Tandem Inbox: High-Level Design

Status: draft.

The design records decisions only. The reasoning, examples and prior art behind them are in
[background.md](background.md).

This file holds the core of the design and the plan of increments. Each topic has its own file:

| Document | Content |
|---|---|
| [HLD-modes.md](HLD-modes.md) | Inline, parallel per aggregate and durable modes. |
| [HLD-recovery.md](HLD-recovery.md) | Recovery scenarios and the operations on the marks. |
| [HLD-admin.md](HLD-admin.md) | The REST Admin API, its OpenAPI contract, the standalone server and the CLI. |
| [HLD-observability.md](HLD-observability.md) | Metrics, logs, traces. |
| [HLD-spring.md](HLD-spring.md) | Spring Boot integration. |
| [HLD-quarkus.md](HLD-quarkus.md) | Quarkus integration. Direction only. |
| [HLD-rabbitmq.md](HLD-rabbitmq.md) | The RabbitMQ transport. Direction only. |
| [HLD-stores.md](HLD-stores.md) | The stores of the mark: relational, document, key value. |
| [HLD-documentation.md](HLD-documentation.md) | Javadoc, user guide, site, adoption skill. |
| [HLD-benchmark.md](HLD-benchmark.md) | Benchmarks of the inbox alone and end to end with Tandem. |
| [HLD-data-model.md](HLD-data-model.md) | The tables, their columns and the schema management. |
| [HLD-api-stability.md](HLD-api-stability.md) | Frozen contracts, evolution rules, gates, supported versions. |
| [HLD-testing.md](HLD-testing.md) | The library's tests and the `tandem-inbox-test` module. |
| [HLD-tandem.md](HLD-tandem.md) | Boundaries with Tandem, its projection inbox, changes to propose to it. |
| [HLD-examples.md](HLD-examples.md) | Runnable examples that use Tandem and Tandem Inbox together. |
| [HLD-trust.md](HLD-trust.md) | What the inbox trusts, signatures, the personal data it holds, erasure. Direction only. |

The decisions of the LLDs still to confirm, with their status, are in [decisions.md](decisions.md).

## 1. Goal

Turn Tandem's at-least-once delivery into an effect applied exactly once. **The effect and the
progress marker are written in the same transaction** of the consumer's database; the broker's
progress (the Kafka offset, the AMQP acknowledgement) is committed after it. ([Why](background.md#1-why-the-consumer-needs-its-own-deduplication))

## 2. Event identity

| Attribute | Kafka | AMQP | Use |
|---|---|---|---|
| Producer | `ce_source` header | `cloudEvents_source` header | Part of the identity. |
| Event id | `ce_id` header | `cloudEvents_id` header | The outbox row id: unique per producer database, increasing, with gaps. Parsed as a `long`. |
| Aggregate | `ce_subject` header | `cloudEvents_subject` header | The aggregate id. |
| Stream | A logical name: the record's topic by default | A logical name: the queue by default | Part of the key of the mark (§3), not of the identity. Configurable per listener or consumer. |

The identity is `(source, id)`. `seq` is not used: in Tandem it is optional. The core works on the
attributes, not on header names.

The mark relies on `ce_id` being numeric and increasing per aggregate under serialized writers.
Tandem states that `ce_id` is stable and is the outbox row id, but does not freeze that property: it
is a change to propose to Tandem ([HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem)).

### 2.1 Envelope readers

Tandem publishes CloudEvents by default, and any other envelope through its `MessageEncoder` port. The
consumer side has the symmetric port: an `EnvelopeReader` (SPI) turns a broker record into the
attributes above. ([Why](background.md#14-envelopes))

| Reader | Reads | Notes |
|---|---|---|
| CloudEvents (default) | The binary binding of each transport: `ce_*` on Kafka, `cloudEvents_*` on AMQP. | |
| Tandem raw | Tandem's raw passthrough envelope: the event id from the `tandem-id` header, the aggregate from the Kafka record key. | No source on the wire: it comes from configuration. Not usable on AMQP, which does not carry the key. |
| Custom | Whatever the application's own encoder writes. | Must pass `EnvelopeReaderContract` ([HLD-testing §2](HLD-testing.md#2-tandem-inbox-test)). |

- A reader must yield an id that is stable across republishes of the same event and increasing per
  aggregate, as Tandem's row id is.
- The stream is never read from the envelope: the transport supplies it (the topic or queue, or the
  configured name of §3), whatever the reader.
- A record whose attributes cannot be read is a permanent failure, handled as a poison event
  ([HLD-recovery §2](HLD-recovery.md#2-operations)), never skipped silently.

## 3. High-water mark on `ce_id`

The consumer keeps one number per `(consumer, ce_source, stream, aggregate_id)`: the last `ce_id`
applied. The stream is in the key because `ce_subject` is the aggregate id alone, without its type.
([Why](background.md#24-why-the-mark-key-includes-the-stream))

- `ce_id <= mark`: duplicate, discarded.
- `ce_id > mark`: applied, and the mark advanced in the same transaction, unless that id was skipped
  ([HLD-recovery §2](HLD-recovery.md#2-operations)): then a duplicate, discarded.

The mark is a record of its own in the store of the effect (the separate shape), written with a
conditional write ([HLD-stores](HLD-stores.md), [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)).

- **The stream is a logical name**: by default the topic or the queue, configurable per listener or
  consumer. Decided now because the key is a frozen contract from the first release. A renamed topic,
  a MirrorMaker prefixed topic, or the queues of a consistent-hash exchange keep their marks under a
  configured name.
- **A record read from a retry or dead letter topic carries the stream of its origin topic**, and no
  partition or offset for the diagnosis of §3.2. A late event then falls below the mark and is
  reported, never applied out of order. Non blocking retries stay refused
  ([HLD-spring §3](HLD-spring.md#3-errors), [HLD-quarkus §3](HLD-quarkus.md#3-errors)).
  ([Why](background.md#24-why-the-mark-key-includes-the-stream))

### 3.1 Prerequisite: serialized writers

The producer must serialize the writes on each aggregate (Tandem's `lockedWrite()` or an explicit
flush on the aggregate root), and the outbox `id` column must be an identity with cache 1. Tandem
Inbox states this as a requirement, as the relay already does.
([Why](background.md#21-why-the-mark-needs-serialized-writers))

### 3.2 Diagnosing an unserialized producer

Besides the mark, the consumer keeps for each aggregate the partition and offset of the last record
applied, and the last N `ce_id` applied or skipped by an operator
([HLD-recovery §2](HLD-recovery.md#2-operations)). An event with `ce_id <= mark`, or whose id is
among the skipped ids, is discarded, and classified:

- Same partition, offset lower than or equal to the stored one: a certain redelivery (an offset
  rewind, a rebalance). An ordinary duplicate, never reported.
- A new offset, and among the last N or the skipped ids: an ordinary duplicate (a republish by the relay,
  or a record already skipped).
- A new offset, and among neither: a probable ordering violation. Counted and reported.

The remaining false positive is an operator's replay from the outbox of an event older than the
window; the replay header of [HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem) would
remove it. On RabbitMQ there is no offset: the window alone decides
([HLD-rabbitmq §2](HLD-rabbitmq.md#2-prerequisite-one-consumer-at-a-time-per-aggregate)).
([How it works, with an example](background.md#22-how-the-diagnosis-tells-a-redelivery-from-a-lost-event))

### 3.3 Limits

- No gap detection: ids have gaps by nature, so "no event lost" stays a guarantee of the outbox.
- A replay republishes the same `ce_id` and is discarded: reprocessing needs an explicit reset of the
  mark ([HLD-recovery](HLD-recovery.md)).
- The marks are never removed: one row per aggregate ever seen
  ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)).

### 3.4 Prerequisite: one consumer at a time per aggregate

The consumer side has the twin of §3.1: the events of an aggregate must reach one consumer at a time,
in order.

- Kafka consumer groups give it through the partition, provided **the partition count of a topic is
  not increased while any consumer of it has lag on the old partitions**: drain first. Otherwise the
  later events of an aggregate, on its new partition, can be applied before its earlier ones, which
  are then discarded: a loss. ([Why](background.md#25-why-partitions-are-added-only-after-a-drain))
- RabbitMQ needs a topology that gives it ([HLD-rabbitmq §2](HLD-rabbitmq.md#2-prerequisite-one-consumer-at-a-time-per-aggregate)).
- **Kafka share groups (KIP-932) never give it, and are not supported.** Every integration that can
  see a share consumer refuses it at startup (Spring, [HLD-spring §2](HLD-spring.md#2-usage-tiers)),
  or at build time (Quarkus), instead of letting `order_violation.count` report the loss afterwards.
  ([Why](background.md#23-why-share-groups-cannot-carry-the-mark))

### 3.5 Prerequisite: the producer's ids never go back

A restore of the producer's database from a backup, a failover of it to a replica with asynchronous
replication that lost the last transactions, or a recreated outbox table or identity sequence, makes
new events reuse ids below the consumer's marks: they are discarded. Most are reported as ordering
violations; a reused id that is among the last N ids of the same aggregate is classified as a
republish, a loss counted as a duplicate. It needs an operator's action on the consumer, which also brings back the
new events discarded before it ([HLD-recovery §4](HLD-recovery.md#4-a-regression-of-the-producers-ids)).
([Why](background.md#45-a-regression-of-the-producers-ids))

### 3.6 Limit: the mark trusts the ids it reads

The mark is raised only by an applied event. Nothing checks that the id came from the producer's
sequence: an applied record whose `ce_id` is above it **poisons the mark** of its aggregate. Every later event of that aggregate falls
below the mark and is reported as an ordering violation: discarded under the `discard` policy (a loss
until recovered), held under `fail` (the partition stops).

- **Causes are mostly bugs and human errors**, not attacks: a test or hand written message on a
  production topic, two producers configured with the same `ce_source`, an envelope reader or encoder
  that reads or writes the wrong attribute. A deliberate forgery is the same case.
- **A skip never poisons the mark**: it records the skipped id beside the mark and leaves the mark where it
  is ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)). A foreign record the handler rejects is
  skipped, by an operator or by `InboxSkipRecoverer`, and the producer's events go on being applied.
- **The blast radius is the stream**: the stream is in the key of the mark, so a record can poison only
  the marks of the stream it was read from, whatever `ce_source` it carries. On a stream written by one
  producer only, the producer can harm only its own marks; on a stream with several writers (a topic of
  commands) a writer can poison the marks of another.
- **Not silent**: the violations are counted and logged at `ERROR`, and the mark keeps the partition
  and offset of the record that raised it. Recovery is a reset and a replay
  ([HLD-recovery §5](HLD-recovery.md#5-a-mark-raised-above-the-producers-ids)).
- The further defenses are not implemented yet, and are listed in
  [background §4.6](background.md#46-a-mark-raised-above-the-producers-ids); the verification of a
  producer's signature, which needs an id the producer can sign, is direction
  ([HLD-trust §2](HLD-trust.md#2-what-the-inbox-trusts)).
  ([Why](background.md#46-a-mark-raised-above-the-producers-ids))

## 4. Contract with the application

Designed on the separate shape of the mark only; the embedded shape is a distinct, later API
([HLD-stores §2](HLD-stores.md#2-two-shapes-of-mark)).

### 4.1 The API

```java
public interface Inbox {                                    // provided, one instance per consumer name
    Outcome apply(InboxEvent event, InboxHandler handler);
}
public interface InboxHandler { void handle() throws Exception; }   // SPI, the application's effect
public enum Outcome { APPLIED, DUPLICATE, ORDER_VIOLATION }
```

- **The transaction is the caller's, and ambient.** `apply` is called inside a transaction of the
  store of the effect, current on the calling thread. The library takes no transaction parameter and
  hands none to the handler. With no transaction it fails fast, before touching the mark.
  ([Why](background.md#191-why-the-transaction-is-ambient))
- **Mark first, then the handler.** `apply` advances the mark and runs the handler only for a new
  event. On `DUPLICATE` and `ORDER_VIOLATION` the handler does not run and no data is written (the
  conditional write still takes the row lock, [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)):
  the caller commits and acknowledges as usual.
- **The policy on an ordering violation** is a setting of the `Inbox`: `discard` (the default) returns
  `ORDER_VIOLATION`, and the event is acknowledged; `fail` marks the transaction rollback only and
  throws, so the record is retried and its partition stops until an operator resets the mark or skips
  the event ([HLD-recovery §2](HLD-recovery.md#2-operations)). Either way the violation is counted and
  logged at `ERROR`. ([Why](background.md#51-the-critical-signals))
- **The handler takes no argument.** It is a closure over the caller's record; the library never
  holds the payload. ([Why](background.md#192-why-the-handler-is-a-closure))
- **Any exception from the handler, checked included, marks the transaction rollback only** and
  reaches the caller: unchanged when unchecked, wrapped in `InboxHandlerException` otherwise. The mark
  goes back with the effect, even if the caller catches the exception.
  ([Why](background.md#193-why-a-failure-marks-the-transaction-rollback-only))
- The library does not classify exceptions as retriable or permanent: every failure is a failed
  attempt, and a skip is a recorded decision ([HLD-recovery §2](HLD-recovery.md#2-operations)).
- A transaction may carry several events: they commit or roll back together.
- The broker's progress stays with the caller, or with its framework: committed after the
  transaction ([HLD §1](#1-goal)).
- An event the application does not care about may be filtered before `apply`: the mark only counts
  what was applied.

### 4.2 Three rules for the handler

1. **All the state it changes goes through the current transaction**: the same database, the same
   connection. A write elsewhere (another datasource, a new transaction, a cache) is outside the
   guarantee.
2. **An effect outside the database** (an HTTP call, an email, another broker) goes through the
   consumer's own outbox in the same transaction, or carries an idempotency key derived from the
   identity `(source, id)`.
3. **It does not manage the transaction**: no commit, no rollback, no failure swallowed to go on. To
   fail, it throws.

### 4.3 What stays with the application

- Business duplicates: two different events that mean the same thing.
- A handler that tolerates being applied again after a reset of the mark
  ([HLD-recovery §2](HLD-recovery.md#2-operations)): it sets state, it does not increment it.
- Order between aggregates: the mark orders one aggregate, nothing across them.

## 5. Modules and ports

| Module | Content | Increment |
|---|---|---|
| `tandem-inbox-core` | Event identity, the built in envelope readers, the deduplication decision, the ports, the handler contract, the plain tier (`Inbox.apply`). JDK only, `java.base` alone. | 1 |
| `tandem-inbox-jdbc` | The mark store, the plain JDBC transactions and the operations on PostgreSQL; other dialects later. | 1, 7 |
| `tandem-inbox-kafka` | The mapping of a Kafka record to a `Delivery` (increment 1); the library's own consumer loop, for applications without a framework: inline and parallel per aggregate ([HLD-modes §2](HLD-modes.md#2-parallel-per-aggregate-later)) (increment 6). | 1, 6 |
| `tandem-inbox-test` | Test support for applications and adapter authors ([HLD-testing](HLD-testing.md)). | 1 |
| `tandem-inbox-spring`, `tandem-inbox-spring-kafka` | Spring Boot integration ([HLD-spring](HLD-spring.md)). | 2 |
| `tandem-inbox-micrometer`, `tandem-inbox-tracing-otel` | Observability adapters ([HLD-observability](HLD-observability.md)). | 4 |
| `tandem-inbox-sample`, `tandem-inbox-sample-spring` | Examples with Tandem on the producer side, not published ([HLD-examples](HLD-examples.md)). | 1, 2 |
| `tandem-inbox-benchmark` | Benchmarks, not published ([HLD-benchmark](HLD-benchmark.md)). | 5 |
| `tandem-inbox-bom` | The bill of materials, no code. | 5 |
| `tandem-inbox-admin` | The REST Admin API on Spring MVC, embedded or standalone ([HLD-admin](HLD-admin.md)). | 12 |
| `tandem-inbox-admin-server`, `tandem-inbox-cli` | The standalone Admin API server (image and jar) and the command line, not on Maven Central ([HLD-admin](HLD-admin.md)). | 12 |
| `tandem-inbox-rabbitmq`, `tandem-inbox-spring-rabbit` | The RabbitMQ transport ([HLD-rabbitmq](HLD-rabbitmq.md)). | 8 |
| `tandem-inbox-quarkus` | Quarkus extension, Kafka and RabbitMQ ([HLD-quarkus](HLD-quarkus.md)). | 9 |
| `tandem-inbox-mongodb`, `tandem-inbox-dynamodb` | Document and key value stores ([HLD-stores](HLD-stores.md)). | 11 |

### 5.1 Ports

Defined by `tandem-inbox-core`, in its `port` package. Each states its kind in its Javadoc
([HLD-api-stability §2](HLD-api-stability.md#2-interfaces-and-evolution)).

| Port | Kind | Implemented in | Purpose |
|---|---|---|---|
| `Inbox` | Provided | core | The plain tier of §4.1; every other tier calls it. |
| `InboxHandler` | SPI | The application | The effect of one event. |
| `EnvelopeReader` | SPI | core (CloudEvents, Tandem raw), the application | A `Delivery` to an `InboxEvent` (§2.1). |
| `MarkStore` | SPI | `tandem-inbox-jdbc`, `InMemoryMarkStore` | The conditional write of the mark, in the caller's transaction. |
| `TransactionContext` | SPI | `tandem-inbox-jdbc` (plain JDBC), `tandem-inbox-spring`, later Quarkus | What the library needs to know of the caller's transaction. |
| `InboxMetrics` | SPI, no-op default | `tandem-inbox-micrometer`, `RecordingMetrics` | [HLD-observability §1](HLD-observability.md#1-metrics). |
| `InboxSpanRecorder` | SPI, no-op default | `tandem-inbox-tracing-otel`, `tandem-inbox-spring`, `tandem-inbox-kafka` (the MDC) | [HLD-observability §2, §3](HLD-observability.md#3-traces) (increment 4). |
| `InboxAdmin` | Provided | core (`MarkAdmin`) | The operations of [HLD-recovery §2](HLD-recovery.md#2-operations) (increment 3). |
| `MarkAdminStore` | SPI | `tandem-inbox-jdbc`, `InMemoryMarkStore` | The store side of the operations, in the caller's transaction (increment 3). |

```java
public interface MarkStore {
    Advance advance(String consumer, InboxEvent event, int window);
    Optional<Mark> find(String consumer, MarkKey key);
}
public interface TransactionContext {
    void requireActive();
    void setRollbackOnly();
    void afterCompletion(Consumer<Boolean> committed);
}
```

- **Values**: a `Delivery` is the neutral view of a broker record (stream, key, headers, partition
  and offset when the transport has them), built by the transport. An `InboxEvent` is what the core
  decides on: source, id, aggregate id, stream, partition and offset, and when present the event time
  and the trace headers. Neither carries the payload.
- **The store reports, the core decides.** `advance` writes the mark, the last `window` ids and the
  position when the id is above the mark and not skipped; otherwise it writes no data and returns the mark it found,
  with its row locked ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)).
  The classification of §3.2 is pure logic in core. ([Why](background.md#194-why-the-store-reports-and-the-core-decides))
- `MarkStore` works in the caller's transaction and never commits. How an adapter reaches that
  transaction is its own business: `tandem-inbox-jdbc` asks a `ConnectionSource` (its own SPI) for the
  connection of the current transaction.
- `find` serves the detection of unrecorded skips
  ([HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips)). The store side of the
  operations is an interface of its own, `MarkAdminStore` ([LLD-core §12](LLD-core.md#12-operations-increment-3)).
- `TransactionContext` holds three questions and no more: is a transaction active, mark it rollback
  only, tell me how it ended. `applied` and `handle.latency` are recorded on commit, not when the
  handler returns. ([Why](background.md#195-why-the-library-watches-the-end-of-the-transaction))
- **Opening a transaction is not a core port yet.** Without a framework, `JdbcTransactions`
  (`tandem-inbox-jdbc`) runs a unit of work on a connection it binds to the thread, and is the
  `TransactionContext` and the `ConnectionSource` of the plain tier. A core port to run a unit of work
  comes with the library's own loop (increment 6).

### 5.2 What `apply` does

1. `requireActive()`; then the check for an unrecorded skip, if a failed record is remembered for the
   event's partition.
2. `advance()`. Not advanced: classify (§3.2), count, log, return `DUPLICATE` or `ORDER_VIOLATION`;
   under the `fail` policy (§4.1), an ordering violation instead calls `setRollbackOnly()`, remembers
   the record as held, and throws.
3. Advanced: run the handler inside the span. On an exception: `setRollbackOnly()`, remember the
   record as failed, count the failure in `handler.failures`, rethrow.
4. Return `APPLIED`. On completion of the transaction (`afterCompletion`): count `applied` and record
   the latency if it committed. If it did not, and step 3 has not already counted this attempt,
   remember the record as failed and count the failure: a failure at flush or commit, after the
   handler returned.

- An attempt is counted as failed once: by step 3 when the handler throws, by step 4 otherwise.
- A record held by the `fail` policy is below the mark by definition, so the check for an unrecorded
  skip cannot compare its id with the mark: it looks for the id among the last N ids, where only a
  recorded skip puts it ([HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips)).

- The window N is a setting of the `Inbox`, 8 by default.
- The policy on an ordering violation is a setting of the `Inbox`, `discard` by default (§4.1).

## 6. Increments

The detailed design covers the increments up to the first release (1 to 5). Each increment ends with
something usable on its own, tested against events produced by a real Tandem release. Following
Tandem's convention, each starts with its LLD, one file per module, which later increments extend:
[LLD-core](LLD-core.md), [LLD-jdbc](LLD-jdbc.md), [LLD-kafka](LLD-kafka.md), [LLD-test](LLD-test.md),
[LLD-spring](LLD-spring.md), [LLD-observability](LLD-observability.md), [LLD-benchmark](LLD-benchmark.md),
[LLD-release](LLD-release.md).
([Why](background.md#18-why-the-design-stops-at-the-first-release))

**Done means**, for every increment: its LLD, its tests, the Javadoc of its public types, its chapter
of the user guide ([HLD-documentation §2](HLD-documentation.md#2-user-guide)), a benchmark
scenario when it touches the path of an event, and its example when it adds an integration tier
([HLD-examples §2](HLD-examples.md#2-the-modules)).

| # | Increment | Design | Usable when |
|---|---|---|---|
| 1 | **Plain tier on PostgreSQL**: core and `tandem-inbox-jdbc` (mark store, separate shape, conditional write), `Inbox.apply` inside the application's transaction, plain JDBC transactions, the mapping of a Kafka record, diagnosis of §3.2, metrics port (no-op) and logs, `tandem-inbox-test`, the plain example with Tandem (`tandem-inbox-sample`). | §1 to §5, [HLD-modes §1](HLD-modes.md#1-inline-default), [HLD-stores §2](HLD-stores.md#2-two-shapes-of-mark), [HLD-data-model](HLD-data-model.md), [HLD-testing](HLD-testing.md), [HLD-observability §2](HLD-observability.md#2-logs), [HLD-examples](HLD-examples.md) | A plain Java consumer, with its own poll loop and `JdbcTransactions`, applies Tandem's events once by calling `Inbox.apply`, through redelivery and crashes. |
| 2 | **Spring Kafka**: both usage tiers, the transaction join, the default error handler, the detection of unrecorded skips, the Spring example with Tandem (`tandem-inbox-sample-spring`). | [HLD-spring](HLD-spring.md), [HLD-observability §1](HLD-observability.md#1-metrics), [HLD-examples](HLD-examples.md) | A Spring Boot listener gets deduplication with one annotation. |
| 3 | **Operations** as a Java API: get, reset, skip, delete; the skip record; `InboxSkipRecoverer` for Spring. | [HLD-recovery §2, §3](HLD-recovery.md#2-operations) | A poison event can be skipped and a range reprocessed without hand written SQL. |
| 4 | **Observability adapters**: Micrometer, OpenTelemetry, MDC. | [HLD-observability](HLD-observability.md) | The critical signals reach dashboards and traces. |
| 5 | **First release**: the guide on Read the Docs, the benchmarks alone and end to end with Tandem, the adoption skill, the site section prepared for Tandem's site. | [HLD-documentation](HLD-documentation.md), [HLD-benchmark](HLD-benchmark.md) | A team can adopt Tandem Inbox from the guide or the skill, with measured costs; the stability gates of [HLD-api-stability](HLD-api-stability.md) start; the changes of [HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem) are proposed to Tandem. |

Increments 1 to 4 are the minimum for production use: without 3, a poison event can only be fixed by
redeploying or by editing the marks by hand; without 4, a stuck partition or an ordering violation
goes unseen. Increment 5 makes it a release.

The framework tier (increment 2) comes before the library's own Kafka loop (increment 6), whose reason
to exist is the parallel mode. ([Why](background.md#61-why-on-spring-kafka-not-on-our-own-loop))

### 6.1 Roadmap after the first release

Not designed yet, direction only: each item gets its design when it becomes the next increment, and
its topic file is marked as direction until then.

| # | Direction | Topic |
|---|---|---|
| 6 | The library's own Kafka loop (`tandem-inbox-kafka`), for parallelism per aggregate inside a partition. | [HLD-modes §2](HLD-modes.md#2-parallel-per-aggregate-later) |
| 7 | More relational DBMS: MySQL 8.4 (done: [LLD-mysql](LLD-mysql.md)), then Oracle and SQL Server, as dialects of `tandem-inbox-jdbc`. | [HLD-stores §3](HLD-stores.md#3-supported-stores) |
| 8 | RabbitMQ: Spring AMQP and the plain consumer. | [HLD-rabbitmq](HLD-rabbitmq.md) |
| 9 | Quarkus: the extension on SmallRye Reactive Messaging, imperative model. | [HLD-quarkus](HLD-quarkus.md) |
| 10 | Durable mode on relational stores, for slow handlers and reordering strategies. | [HLD-modes §3](HLD-modes.md#3-durable-opt-in-later) |
| 11 | Document and key value stores (MongoDB, then DynamoDB), with the embedded shape as a distinct API. | [HLD-stores](HLD-stores.md) |
| 12 | REST Admin API, its standalone server and the CLI. Done: [LLD-admin](LLD-admin.md), [LLD-cli](LLD-cli.md). | [HLD-admin](HLD-admin.md) |
| 13 | The adaptive conditional write on relational stores: the plain form by default, the guarded form on a partition after a duplicate until the next new event, so that a replay or a re read after a crash does not wait for the disk on every duplicate (about 35% faster on a full re read with durable commits) and new events keep the cheaper plain form. | [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark) |
| 14 | The read position per partition: the consumer keeps, per consumer name, stream and partition, the last offset it read and when, duplicates included, written at most every few seconds outside the effect's transaction (a cost bound by the partitions, not the traffic; a failure never fails an event). The summary and the CLI dashboard then show the read offset beside the applied one: a re read of duplicates (read moving, applied still), a held partition (read stopped on the record) and a stopped consumer (both ageing) told apart without Kafka. Only "nothing arrives" still needs Kafka's lag. A new table by an additive changeset, fields added within `/v1`; designed with increment 13, which optimises the same duplicate path. | [HLD-admin](HLD-admin.md), [LLD-cli §2.2](LLD-cli.md#22-marks-summary-and-its-dashboard) |

## 7. Open questions

Blocking increment 1: none at this level. The contract of §4 and the ports of §5 are designed; their
signatures are settled in the LLD of increment 1, before any other topic is extended.

To confirm with measurements on a reference host (the first release's, on a laptop, settled the plain
form of the conditional write and measured a mark at about 240 bytes with its index,
[HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)):

- The default of N (8): the row size it costs, against the republishes it must cover.
- The growth of the marks with short lived aggregates, and whether they need a retention
  ([HLD-data-model §5](HLD-data-model.md#5-open-questions), [HLD-benchmark §2](HLD-benchmark.md#2-the-inbox-alone)).

Later:

- Replay header from the relay, and a `lockedWrite()` marker the consumer can check.
- The aggregate type in the key of the mark, if Tandem adopts a header carrying it
  ([HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem)).
- Share groups through reordering: the durable mode draining in `ce_seq` order, for producers that
  emit it ([HLD-tandem §2](HLD-tandem.md#2-the-projection-inbox-of-tandems-design)). Out of scope for now.

Each topic file lists its own open questions.
