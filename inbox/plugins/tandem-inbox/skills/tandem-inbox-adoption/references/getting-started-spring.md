<!-- Generated from guide/getting-started-spring.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Getting Started with Spring

This page takes a Spring Boot application that reads Tandem's events with `@KafkaListener` to
exactly-once effects on PostgreSQL. Spring owns the poll loop, the transaction and the retries; you add
one annotation, or one call. **Since 0.2** the same steps work on MySQL 8.4 and 9.7, with the differences in
[On MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/). The plain Java version of the same steps is in
[Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/), and what the library does with each event is the same.

!!! question "The question this page answers"
    **What do I add to a Spring Boot Kafka listener so that each event's effect is applied once?**

## 1. Before you start

- Everything in the [plain page's list](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#1-before-you-start), with Spring Boot 3 or 4
  instead of your own poll loop. One artifact serves both lines.
- A single `DataSource` for the application (or one marked `@Primary`), and a transaction manager for
  it. Spring Boot configures both when you use `spring-boot-starter-jdbc` or JPA.
- Record listeners. A batch listener is refused (see [section 7](#7-what-is-refused-at-startup)).

## 2. Add the dependencies

Import the BOM of the release ([the version and where it comes from](https://tandem-inbox.readthedocs.io/en/latest/#adding-it-to-your-build)) and declare the modules without a version.

=== "Gradle"

    ```kotlin
    dependencies {
        implementation(platform("com.codingful:tandem-inbox-bom:0.1.0"))
        implementation("com.codingful:tandem-inbox-spring-kafka")
        runtimeOnly("org.postgresql:postgresql:42.7.12")
    }
    ```

`tandem-inbox-spring-kafka` brings `tandem-inbox-spring`, `tandem-inbox-kafka`, the core and the JDBC
store. Spring itself is not brought: the application's Spring Boot, Spring Kafka and `DataSource` are the
ones used. There is nothing to enable; the autoconfiguration finds the `DataSource` and the transaction
manager and builds the rest.

## 3. Create the schema

Exactly as in [the plain page](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#3-create-the-schema): Liquibase, Flyway or plain SQL,
applied by you. At startup the context checks that the tables exist and are recent enough, and refuses to
start otherwise. A database that cannot be reached at that moment is logged at `WARN` and checked on the
first record.

## 4. The annotation tier

One listener, one annotation. The method is the effect of one event:

```java
import com.codingful.tandem.inbox.spring.TransactionalInbox;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class InvoiceListener {

    private final Invoices invoices;                   // your code, writing through the DataSource

    InvoiceListener(Invoices invoices) {
        this.invoices = invoices;
    }

    @KafkaListener(topics = "invoices", groupId = "billing")
    @TransactionalInbox
    public void on(ConsumerRecord<String, byte[]> record) {
        invoices.record(record.value());               // runs once per event
    }
}
```

`@TransactionalInbox` is a `@Transactional`: the method runs in a transaction, and before it the inbox
writes the mark in that same transaction.

- A new event: the method runs and the transaction commits with the mark and your writes together.
- A duplicate or an [ordering violation](https://tandem-inbox.readthedocs.io/en/latest/errors/#4-ordering-violations): the method does **not** run
  and returns `null`; the transaction commits and the container acknowledges the record as usual. So the
  method returns `void` or a reference type, never a primitive.
- A failure of any kind, checked exceptions included, rolls back the mark and your writes. The exception
  reaches Spring Kafka's error handler unchanged, so the record is retried (see
  [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka)).
- The Kafka offset is committed by the container after the method returns, hence after the database
  commit. No Kafka transaction is involved.

Your writes join the transaction by the usual Spring means: `JdbcTemplate`, jOOQ on the same
`DataSource`, or JPA. Read [The Handler Contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/) before you write anything else in
the method.

The method takes **exactly one** `ConsumerRecord` parameter, from which the inbox reads the event; other
parameters (an `Acknowledgment`, say) are allowed. `@KafkaHandler` methods under a class-level
`@KafkaListener` work the same way.

Settings on the annotation, all optional:

| Attribute | Default | Meaning |
|---|---|---|
| `consumer` | the listener's consumer group | The [consumer name](#6-consumer-name-and-stream). |
| `stream` | the record's topic | The [stream name](#6-consumer-name-and-stream). |
| `orderViolationPolicy` | `DEFAULT` | `DEFAULT` takes `tandem.inbox.order-violation-policy`; `DISCARD` or `FAIL` override it for this listener. |
| `transactionManager`, `isolation`, `timeout` | those of `@Transactional` | Passed to the transaction. |

`consumer` and `stream` accept `${...}` placeholders.

## 5. The plain tier

When you prefer to see the call, inject the inbox and call it yourself, in a `@Transactional` listener.
Set the consumer name in the configuration, and an `Inbox` bean exists:

```yaml
tandem:
  inbox:
    consumer: billing
```

```java
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.spring.kafka.SpringKafkaDelivery;
import org.springframework.transaction.annotation.Transactional;

@Component
class InvoiceListener {

    private final Inbox inbox;
    private final EnvelopeReader reader;               // a bean of the autoconfiguration
    private final Invoices invoices;

    InvoiceListener(Inbox inbox, EnvelopeReader reader, Invoices invoices) {
        this.inbox = inbox;
        this.reader = reader;
        this.invoices = invoices;
    }

    @KafkaListener(topics = "invoices", groupId = "billing")
    @Transactional
    public void on(ConsumerRecord<String, byte[]> record) {
        InboxEvent event = reader.read(SpringKafkaDelivery.of(record));
        inbox.apply(event, () -> invoices.record(record.value()));
    }
}
```

- **`SpringKafkaDelivery.of(record)`** is `KafkaDelivery.of(record)` that also understands the dead
  letter headers Spring publishes (see [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka)). Pass a stream as the second
  argument, `SpringKafkaDelivery.of(record, "invoices")`, to name it yourself.
- **`@Transactional` is required.** `apply` called with no active transaction fails with an
  `IllegalStateException`, before anything is written, never under autocommit.
- **`apply` returns an `Outcome`** (`APPLIED`, `DUPLICATE`, `ORDER_VIOLATION`), as in the plain page.
  A checked exception from the handler comes out wrapped in `InboxHandlerException`, an unchecked one, so
  `@Transactional`'s default rules roll back for it too.
- **Do not catch the inbox's exception** and return normally: the transaction is already rollback only,
  so the commit fails with `TransactionRolledBackException` and the record is retried. A failure is
  never acknowledged with its effect undone.

For several consumer names, or a policy that differs per call, inject `Inboxes` instead:

```java
Inbox billing = inboxes.named("billing");
Inbox strict = inboxes.named("billing", OrderViolationPolicy.FAIL);   // com.codingful.tandem.inbox.core.OrderViolationPolicy
```

It builds one inbox per name and policy, on first use, and keeps it. Both tiers can live in one
application, on different listeners.

## 6. Consumer name and stream

The two names that key a mark behave as in the plain page ([wiring](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#4-wire-the-pieces)),
with these defaults:

| Name | Annotation tier | Plain tier |
|---|---|---|
| **Consumer** | The listener's consumer group (`groupId`, else `spring.kafka.consumer.group-id`). `consumer` on the annotation overrides it. | `tandem.inbox.consumer`, or the name you pass to `Inboxes.named`. |
| **Stream** | The record's topic. `stream` on the annotation overrides it. | The record's topic, or the second argument of `SpringKafkaDelivery.of`. |

Two topics read under one consumer name keep separate marks, since the stream is part of the key.
Choose the names once: changing one starts over, with no marks.

A record that comes back from a dead letter topic is read under the stream of the topic it came from, so
it is compared with the marks of that topic (see [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka)).

Other `tandem.inbox` settings (the window, the policy, the back off of the default error handler) are in
the [configuration reference](https://tandem-inbox.readthedocs.io/en/latest/configuration/). To count what the inbox does, add
`tandem-inbox-micrometer` next to the actuator, or define a bean of type `InboxMetrics`; without either
the default costs nothing. Metrics, traces and the ids in your logs are in
[Observability](https://tandem-inbox.readthedocs.io/en/latest/observability/).

## 7. What is refused at startup

The context fails to start, with a message that names the bean and the method, rather than run with an
inbox that does nothing:

| Refused | Why |
|---|---|
| A `@TransactionalInbox` method that is `private`, `static` or `final`, or on a bean Spring does not proxy (a `final` class) | The call would bypass the inbox in silence. |
| A transaction manager missing, so the transaction advice is not in the proxy | The inbox would run outside a transaction. |
| A return type that is a primitive other than `void` | A duplicate returns `null`. |
| No `ConsumerRecord` parameter, or more than one | The inbox reads the event from it. |
| `@RetryableTopic` on the method or its class | Retried records come back after later events of the same aggregate: an ordering violation by construction. See [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka). |
| A batch listener (`batch = "true"`, or a batch container factory) | Record listeners only: the inbox is per record. |
| A share group container factory (`ShareKafkaListenerContainerFactory`) | A share group cannot keep the order of an aggregate (see [Prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/)). |
| The schema missing or older than the library needs | See [section 3](#3-create-the-schema). |

Retry topics configured with a `RetryTopicConfiguration` bean instead of the annotation are not detected;
their records reach the listener with the dead letter headers and are discarded as below the mark, and
reported as ordering violations. Do not use them with the inbox.

## 8. The default error handler

Spring Kafka's own default error handler tries a record a few times and then **skips** it with a log
line. For an inbox that is a loss: the effect never happens, and the later events of the aggregate are
applied after it.

So, when the application defines no `CommonErrorHandler` of its own, Tandem Inbox provides one that
retries the failed record **in place, without limit**, with exponential back off: 1 second, doubled each
time, up to 1 minute (`tandem.inbox.retry.*`). Every exception is retried, a poison record included, so
its partition stays stopped and its lag grows until a person acts, while the other partitions keep moving: see
[Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka). Spring Boot sets it on its `kafkaListenerContainerFactory`, so it
applies to every listener of that factory, with the inbox or without.

To keep your own, define a `CommonErrorHandler` bean: the default steps aside and yours is used.
Spring Boot picks it up as before, and if you build your own container factory you set it there. Your
handler is never replaced. The library cannot stop it from skipping, but it notices when it did: a skipped
record whose mark never advanced is reported as an
[unrecorded skip](https://tandem-inbox.readthedocs.io/en/latest/errors/#6-unrecorded-skips), a counter to alert on and a `WARN` log.

## 9. Several DataSources and JPA

The autoconfiguration builds the inbox on the application's single `DataSource`. With several, mark one
`@Primary` or define the two beans that bind the inbox to the database of your effects, and name that
database's transaction manager where the transaction starts:

```java
@Bean
SpringTransactions billingTransactions(@Qualifier("billingDataSource") DataSource dataSource) {
    return new SpringTransactions(dataSource);
}

@Bean
MarkStore billingMarkStore(@Qualifier("billingTransactions") SpringTransactions transactions) {
    return new JdbcMarkStore(transactions);
}
```

```java
@KafkaListener(topics = "invoices", groupId = "billing")
@TransactionalInbox(transactionManager = "billingTransactionManager")
public void on(ConsumerRecord<String, byte[]> record) { ... }
```

(`@Transactional("billingTransactionManager")` in the plain tier.) The mark is written on the connection
the transaction bound for the `DataSource`; a transaction that belongs to another `DataSource` is refused
with an `IllegalStateException`, never written to the wrong database.

**JPA.** `JpaTransactionManager` configured with the `DataSource` (as Spring Boot does) binds a JDBC
connection the mark is written on, so the mark commits with your entities. The JPA path is supported by
the design but, at this release, tested only with JDBC.

## 10. Check it works

As in [the plain page](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#7-check-it-works): apply some events, stop, move the group's
offsets back, start again; every event is read again and none is applied twice. To prove it in a test,
publish the same events twice to [your real listener](https://tandem-inbox.readthedocs.io/en/latest/testing/#6-testing-that-your-consumer-uses-the-inbox).
[`Redelivery`](https://tandem-inbox.readthedocs.io/en/latest/testing/#5-the-redelivery-kit) with a Spring `TransactionTemplate` then tries the effect
alone through crashes and republishes.

## 11. Next

- [Errors and Poison Events](https://tandem-inbox.readthedocs.io/en/latest/errors/): what each failure does, and the
  [Spring Kafka specifics](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka).
- [Configuration Reference](https://tandem-inbox.readthedocs.io/en/latest/configuration/): every `tandem.inbox` property.
- [The Handler Contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/): the rules for the effect.
- [Tandem and Tandem Inbox Together](https://tandem-inbox.readthedocs.io/en/latest/with-tandem/): the whole chain on a runnable example. With Docker
  running, `examples/tandem-inbox-sample-spring/run.sh` starts the Spring one (`run.cmd` on Windows).
