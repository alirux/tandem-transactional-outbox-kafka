# tandem-inbox-spring

The Spring integration of Tandem Inbox: the mark joins Spring's transaction, an annotation applies an
event's effect once, and Spring Boot wires the rest.

- **Artifact**: `com.codingful:tandem-inbox-spring`.
- **Dependencies**: `tandem-inbox-core` and `tandem-inbox-jdbc`. Spring is compile only: the application's
  Spring Boot 3 or 4 is bound at runtime, the same artifact serves both. `tandem-inbox-micrometer`,
  Micrometer and its observation API are compile only too: used when the application has them.
- **Design**: [LLD-spring](../../docs/LLD-spring.md), [HLD-spring](../../docs/HLD-spring.md).

## What is inside

| Type | Role |
|---|---|
| `SpringTransactions` | The `TransactionContext` and `ConnectionSource` on a Spring transaction: the mark is written on the connection Spring bound for the `DataSource`. |
| `TransactionalInbox` | The annotation tier: the annotated listener method runs once per event, in a transaction. |
| `ListenerBinder`, `ListenerBinding` | The SPI a transport module implements to recognise its listener methods and read the record from their arguments. |
| `Inboxes` | The inboxes of the application, one per consumer name and policy, and the partitions this instance lost. |
| `TandemInboxProperties` | The `tandem.inbox.*` properties, listed in the [configuration reference](../../guide/configuration.md). |
| `TandemInboxMicrometerAutoConfiguration` | The metrics on the application's `MeterRegistry`, when `tandem-inbox-micrometer` is present. |
| `TandemInboxObservationAutoConfiguration` | The outcome and ids of each event on Spring Kafka's listener observation, when the application has an `ObservationRegistry`. |
| `TandemInboxAutoConfiguration` | The beans, when the application has a single `DataSource`, the `InboxAdmin` of the operations among them; each one backs off for a bean of its own. |

The transport comes from another module, for Kafka [tandem-inbox-spring-kafka](../tandem-inbox-spring-kafka/README.md).
At startup the context refuses a `@TransactionalInbox` method that would be bypassed in silence, and a
missing or old schema.

## How it is used

Add the module and a transport, set `tandem.inbox.consumer` for the plain tier, or annotate a listener
for the annotation tier. The steps are in [Getting started with Spring](../../guide/getting-started-spring.md);
the properties in the [configuration reference](../../guide/configuration.md).

## Tests

The unit tests run on three Spring Boot lines: 3.3 (`test`), the latest 3.x (`bootLatestThreeTest`) and
4.x (`bootFourTest`). The integration tests run on PostgreSQL (`SpringTransactionsIT`) and on MySQL (`MySqlSpringTransactionsIT`) through
Testcontainers and need Docker. `ConfigurationReferenceTest` checks that the guide's table matches the
generated metadata; after a change of a property, rewrite it with `-Ptandem.inbox.updateReference=true`.

```bash
./gradlew :tandem-inbox-spring:check
```
