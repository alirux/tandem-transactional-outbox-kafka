# tandem-inbox-spring-kafka

Tandem Inbox on Spring Kafka: the `@KafkaListener` side of the annotation tier, the record to delivery
mapping that knows Spring's dead letter headers, and a default error handler.

- **Artifact**: `com.codingful:tandem-inbox-spring-kafka`.
- **Dependencies**: `tandem-inbox-spring` and `tandem-inbox-kafka`. `spring-kafka` is compile only: the
  application brings its own, on Spring Boot 3 or 4.
- **Design**: [LLD-spring](../../docs/LLD-spring.md) §3, [HLD-spring](../../docs/HLD-spring.md).

## What is inside

| Type | Role |
|---|---|
| `SpringKafkaDelivery` | A `ConsumerRecord` to a `Delivery`. A record from a retry or dead letter topic that Spring published is read under the stream of its origin topic. |
| `KafkaListenerBinder` | Recognises `@KafkaListener` and `@KafkaHandler` methods for `@TransactionalInbox`, and refuses at startup what the inbox cannot serve. |
| `InboxSkipRecoverer` | A `ConsumerRecordRecoverer` that performs the recorded skip of a record the error handler gives up on, after an optional delegate such as a `DeadLetterPublishingRecoverer`. Defined as a bean, the default error handler uses it. |
| `TandemInboxKafkaAutoConfiguration` | The binder, the `MdcInboxSpanRecorder` of [tandem-inbox-kafka](../tandem-inbox-kafka/README.md) unless `tandem.inbox.logging.mdc` is false, and, unless the application has its own, a `CommonErrorHandler` that retries a failed record in place with the back off of `tandem.inbox.retry.*`, while the other partitions keep moving, and skips it with an `InboxSkipRecoverer` after `tandem.inbox.retry.skip-after-attempts` when that is set. Every container factory also tells the inboxes the partitions lost at a rebalance, and keeps the application's own rebalance listener. |

## How it is used

Both tiers are shown in [Getting started with Spring](../../guide/getting-started-spring.md); the
`tandem.inbox.*` properties are in the [configuration reference](../../guide/configuration.md).

## Tests

The unit tests run on three Spring Boot lines, as in [tandem-inbox-spring](../tandem-inbox-spring/README.md).
`SpringKafkaEndToEndIT` starts a Spring Boot context against Kafka and PostgreSQL through Testcontainers,
with events produced by a released Tandem from Maven Central; `MySqlSpringKafkaEndToEndIT` does the same with the
marks on MySQL. `PartitionRetryIT` and `RebalanceIT` run against Kafka alone, on Spring Boot 4 too. They need Docker.

```bash
./gradlew :tandem-inbox-spring-kafka:check
```
