# Tandem Inbox: Spring Integration

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#6-spring-integration).

## 1. Modules

Split by transport, as Tandem splits its Spring modules by role, so that no application gets a broker
client it does not use. Each is one artifact for Spring Boot 3 and 4, tested on the same lines as
Tandem's Spring modules.

| Module | Depends on | Content |
|---|---|---|
| `tandem-inbox-spring` | core, jdbc, `spring-tx` | The transaction join, `@TransactionalInbox`, properties, metrics. No broker. |
| `tandem-inbox-spring-kafka` | `tandem-inbox-spring`, `spring-kafka` | Integration with Spring Kafka's listener containers. |
| `tandem-inbox-spring-rabbit` | `tandem-inbox-spring`, `spring-rabbit` | Integration with Spring AMQP's listener containers ([HLD-rabbitmq §4](HLD-rabbitmq.md#4-spring-amqp)). Later. |

They build on the listener containers the application already uses, not on the consumer loops of
`tandem-inbox-kafka` and `tandem-inbox-rabbitmq`.

## 2. Usage tiers

As in `tandem-spring-producer`, from the lowest abstraction to the highest:

| Tier | API | How it works |
|---|---|---|
| **Plain** | Inject `Inbox`, call it in a `@Transactional` `@KafkaListener` | `inbox.apply(event, handler)` ([HLD §4.1](HLD.md#41-the-api)) updates the mark and runs the handler only for a new event. |
| **Annotation** | `@TransactionalInbox` on a `@KafkaListener` method | A composed annotation meta-annotated with `@Transactional`. An aspect updates the mark before the method and skips the method on a duplicate. |

- The mark joins the Spring transaction: it is written through the transaction manager's `DataSource`
  (`DataSourceUtils`), so it commits with JDBC, JPA or jOOQ writes on the same database.
- No active transaction: fail fast, never an update under autocommit.
- Any exception from the handler rolls the transaction back, checked ones included, in both tiers
  ([HLD §4.1](HLD.md#41-the-api)).
- `tandem-inbox-spring` supplies the `TransactionContext` and the `ConnectionSource` of
  [HLD §5.1](HLD.md#51-ports) from Spring's transaction synchronization.
- A `@TransactionalInbox` listener on a share container (`ShareKafkaListenerContainerFactory`): fail at
  startup. A share group cannot keep the order of an aggregate ([HLD §3.4](HLD.md#34-prerequisite-one-consumer-at-a-time-per-aggregate)).
- The consumer name defaults to the listener's group id; the annotation can override it. The marks of
  two topics read under one name stay apart, since the stream is in their key ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)).
- The stream defaults to the record's topic; the annotation can set a logical name instead. A record
  re-driven from a dead letter topic is read under the stream of its origin topic (from the
  configuration, or from the original topic header that Spring's `DeadLetterPublishingRecoverer`
  sets), so it falls below the mark and is reported, never applied out of order.
- Record listeners only at first. The offset is committed by the container after the method returns,
  hence after the database commit; no Kafka transaction is needed.

## 3. Errors

Spring Kafka's default error handler retries a few times and then skips the record with a log line:
a silent loss, and an ordering break for the aggregate.

- If the application defines no `CommonErrorHandler`, the autoconfiguration provides one that retries
  without limit, with exponential backoff: the inline behaviour of
  [HLD-modes §1](HLD-modes.md#1-inline-default). Only the partition of the failed record waits; the other
  partitions of the same thread keep moving ([LLD-spring §3.4](LLD-spring.md#34-the-wait-before-a-retry)).
- Skipping after N attempts is opt-in, through an `InboxSkipRecoverer`: it performs the skip of
  [HLD-recovery §2](HLD-recovery.md#2-operations) (id refused from then on, skip recorded) and can delegate to
  Spring's `DeadLetterPublishingRecoverer`, as a bean that the default error handler uses.
- Non blocking retries (`@RetryableTopic`, retry topics) are not supported on a `@TransactionalInbox`
  listener: startup fails. The later events of the aggregate are applied on the main topic first, so
  the retried record could only come back below the mark, as an ordering violation.
- An application's own error handler is never replaced. What makes that safe to state is the
  detection of unrecorded skips ([HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips)):
  a handler that skips silently raises `unrecorded_skip.count`, a critical metric, and a `WARN` log.
  ([Why](background.md#63-why-the-error-handler-matters))

## 4. Configuration and observability

- Properties under `tandem.inbox.*`, with IDE metadata, as in Tandem. Among them
  `tandem.inbox.order-violation-policy`, `discard` (default) or `fail`
  ([HLD §4.1](HLD.md#41-the-api)), overridable per listener by the annotation.
- Metrics bind to the application's `MeterRegistry` when Micrometer is present.
- When Spring Kafka's observation is enabled, it already opens the listener span: Tandem Inbox adds its
  attributes and outcome to it instead of opening a second span.
- The REST Admin API is a module of its own, `tandem-inbox-admin` ([HLD-admin](HLD-admin.md)). Later, as a
  separate increment (direction only): the durable mode's worker as a `SmartLifecycle` bean.

## 5. Open questions

- Batch listeners: one transaction per batch, or per record inside the batch.
