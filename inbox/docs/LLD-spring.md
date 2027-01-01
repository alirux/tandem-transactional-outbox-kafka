# Tandem Inbox: `tandem-inbox-spring` and `tandem-inbox-spring-kafka` LLD

**Version:** 0.1 (draft)  
**Modules:** `tandem-inbox-spring` · package `com.codingful.tandem.inbox.spring`;
`tandem-inbox-spring-kafka` · package `com.codingful.tandem.inbox.spring.kafka`  
**Depends on:** `tandem-inbox-spring`: `tandem-inbox-core`, `tandem-inbox-jdbc` (api), Spring
`compileOnly`. `tandem-inbox-spring-kafka`: `tandem-inbox-spring`, `tandem-inbox-kafka` (api),
`spring-kafka` `compileOnly`.  
**Increment:** 2 ([HLD §6](HLD.md#6-increments)); the operations and `InboxSkipRecoverer` with increment 3 (§8);
metrics, observation and MDC with increment 4 ([LLD-observability §6](LLD-observability.md#6-spring))  
**Implements:** [HLD-spring](HLD-spring.md), [HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips)

Decisions only; the reasoning is in [background.md §22](background.md#22-the-low-level-design-of-increment-2).
The other pieces of increment 2: `Redelivery` in [LLD-test §5](LLD-test.md#5-redelivery), the example
in [HLD-examples](HLD-examples.md).

## 1. Build

- **One artifact for Spring Boot 3 and 4**, as Tandem's Spring modules
  (`../docs/LLD-spring-config.md` §1.1): compiled once against the lowest supported line, Spring
  `compileOnly` so that no Spring version reaches the published POM, the application's Boot bound at
  runtime. Tandem's two rules hold: autoconfigurations of the other generation are named by
  `afterName`/`beforeName` with both coordinates, never by class literal; optional types are named as
  strings in conditions, on `@Bean` methods, never on a nested configuration.
- **The matrix of the same three lines as Tandem**, in the build: `test` on Boot 3.3.13 (the
  baseline), `bootLatestThreeTest` on the latest 3.x (3.5.16), `bootFourTest` on the latest 4.x
  (4.1.1). Both extra tasks rerun the compiled unit tests with Spring swapped on the runtime
  classpath, and `check` depends on them. The integration tests run on the baseline.
- The catalog gains the three Boot BOMs and the version-less Spring coordinates, as Tandem's.
  `spring-kafka` comes from the BOM of each line.
- `spring-boot-configuration-processor` generates the configuration metadata
  (`META-INF/spring-configuration-metadata.json`).

## 2. `tandem-inbox-spring`

| Type | Kind | Content |
|---|---|---|
| `SpringTransactions` | Public final class, implements `TransactionContext` and `ConnectionSource` | The join with Spring's transaction (§2.1). |
| `TransactionalInbox` | Public annotation | The annotation tier (§2.3). |
| `ListenerBinder`, `ListenerBinding` | SPI | What a transport tells the annotation tier about a listener method (§2.4). |
| `Inboxes` | Provided | The inboxes of the application, one per consumer name and policy (§2.2). |
| `TandemInboxProperties` | Public class | `tandem.inbox.*` (§2.6). |
| `TandemInboxAutoConfiguration` | Public final class | The beans (§2.7). |
| `TransactionalInboxInterceptor`, `TransactionalInboxValidator`, `TransactionalInboxAdvisor`, `MarkInboxes` | Package private | The annotation tier's machinery. |

Logger `com.codingful.tandem.inbox.spring`, through SLF4J (always present with Spring Boot,
`compileOnly`).

### 2.1 `SpringTransactions`

```java
SpringTransactions transactions = new SpringTransactions(dataSource);
```

| Method | Does |
|---|---|
| `requireActive()` | `TransactionSynchronizationManager.isActualTransactionActive()` and `isSynchronizationActive()`, else `IllegalStateException`. |
| `setRollbackOnly()` | Registers once per transaction a synchronization whose `beforeCommit` throws `TransactionRolledBackException` (from `tandem-inbox-jdbc`): a commit after a failed attempt never succeeds, whatever the transaction manager. |
| `afterCompletion(callback)` | Registers a synchronization whose `afterCompletion` calls `callback` with `status == STATUS_COMMITTED`; a callback that throws is logged at `WARN`. |
| `withConnection(work)` | `DataSourceUtils.getConnection(dataSource)`, the work, then `DataSourceUtils.releaseConnection`. Before the work, an `IllegalStateException` when no transaction is active, or when it belongs to another `DataSource`: nothing is bound for this one (checked before a connection is taken), or the connection bound is in auto commit. |

- Works with any transaction manager that binds a JDBC connection for the `DataSource`:
  `DataSourceTransactionManager`, `JdbcTransactionManager`, `JpaTransactionManager` given the
  `DataSource` (as Spring Boot configures it).
- The bound resource decides, not auto commit alone: a pool may hand out connections with auto commit off. A mark
  written on one of them outside its transaction is rolled back when the connection returns to the pool, while the effect
  commits elsewhere. A `TransactionAwareDataSourceProxy` counts as the `DataSource` behind it.
- Not detected: auto commit off in the pool, the transaction of another `DataSource`, and the application already used
  this one inside it. Spring binds a connection for that use too, and does not tell it from a transaction manager's.
- A caller that catches the inbox's exception and returns normally gets a rollback and a
  `TransactionRolledBackException` from the commit, as with `JdbcTransactions`: the record is retried,
  never acknowledged with its effect undone.

### 2.2 `Inboxes`

```java
public interface Inboxes {
    Inbox named(String consumer);                                   // the configured policy
    Inbox named(String consumer, OrderViolationPolicy policy);
    void released(String stream, int partition);                    // a partition this instance lost
}
```

- One `MarkInbox` per `(consumer, policy)`, built on first use and kept: window, metrics and default
  policy from the properties, the store and transactions of §2.7. Thread safe.
- The plain tier injects `Inbox` (built from `tandem.inbox.consumer`) or `Inboxes`; the annotation
  tier asks `Inboxes` on each record.
- `released` reaches every inbox built so far
  ([LLD-observability §7.2](LLD-observability.md#72-spring-kafka)).

### 2.3 `@TransactionalInbox`

```java
@Target(ElementType.METHOD) @Retention(RUNTIME) @Documented
@Transactional
public @interface TransactionalInbox {
    String consumer() default "";                       // default: the listener's consumer group
    String stream() default "";                         // default: the transport's (the topic)
    Policy orderViolationPolicy() default Policy.DEFAULT;
    @AliasFor(annotation = Transactional.class, attribute = "transactionManager") String transactionManager() default "";
    @AliasFor(annotation = Transactional.class, attribute = "isolation") Isolation isolation() default Isolation.DEFAULT;
    @AliasFor(annotation = Transactional.class, attribute = "timeout") int timeout() default -1;

    enum Policy { DEFAULT, DISCARD, FAIL }              // DEFAULT: tandem.inbox.order-violation-policy
}
```

- `consumer` and `stream` resolve `${...}` placeholders against the environment.
- No `propagation`, `readOnly` or rollback rules: the method always runs in a read write transaction
  of its own or of its caller, and every failure rolls back (§2.5).

### 2.4 `ListenerBinder` and `ListenerBinding` (SPI)

A transport recognises a listener method and reads the record from its arguments:

```java
public interface ListenerBinder {
    Optional<ListenerBinding> bind(Method method, Class<?> targetClass);  // empty: not this transport's
}
public interface ListenerBinding {
    String consumer();                                  // the default consumer name, on the listener thread
    Delivery delivery(Object[] arguments, String stream);   // stream null: the transport's default
}
```

- `bind` runs at startup and throws `IllegalStateException` for a method the transport recognises but
  refuses (§3.2). `tandem-inbox-spring-kafka` provides the only binder of increment 2;
  `tandem-inbox-spring-rabbit` adds its own with the RabbitMQ transport.

### 2.5 The interceptor

A Spring AOP advisor (`TransactionalInboxAdvisor`: an annotation pointcut on `@TransactionalInbox`,
role infrastructure, so it needs no AspectJ), ordered inside the transaction advisor. For each call:

1. The binding of the method (§2.4, resolved at startup), the consumer (`consumer()` or the binding's),
   the policy, the delivery (with `stream()` when set).
2. `reader.read(delivery)`: an `EnvelopeException` marks the transaction rollback only and propagates.
3. `inboxes.named(consumer, policy).apply(event, () -> invocation.proceed())`. Before it, with `DEBUG` on, a method that
   joined an open transaction is named once when the database is MySQL and the level `REPEATABLE READ` (LLD-mysql §7).
   It never fails the event, and with `DEBUG` off it asks the database nothing.
4. `APPLIED`: returns what the method returned. `DUPLICATE`, `ORDER_VIOLATION`: returns `null`, the
   method has not run.
5. On any exception: the current `TransactionStatus` is marked rollback only, then the method's own
   exception is rethrown unchanged (an `InboxHandlerException` is unwrapped to its cause, which the
   method declared). The transaction interceptor then rolls back without a second exception, checked
   exceptions included.

### 2.6 Properties

| Property | Type | Default | Meaning |
|---|---|---|---|
| `tandem.inbox.consumer` | String | none | The consumer name of the `Inbox` bean of the plain tier. No bean without it. |
| `tandem.inbox.window` | int | `8` | The recent ids kept per mark ([HLD §5.2](HLD.md#52-what-apply-does)). |
| `tandem.inbox.order-violation-policy` | `discard` or `fail` | `discard` | [HLD §4.1](HLD.md#41-the-api). |
| `tandem.inbox.retry.initial-interval` | Duration | `1s` | The first pause of the default error handler (§3.3). |
| `tandem.inbox.retry.multiplier` | double | `2.0` | Its growth. |
| `tandem.inbox.retry.max-interval` | Duration | `1m` | Its longest pause. Only the partition of the failed record waits (§3.4). |

The `retry` group is bound here and read by `tandem-inbox-spring-kafka` (and later the Rabbit module).

### 2.7 Autoconfiguration

`TandemInboxAutoConfiguration`, after the `DataSource` and transaction autoconfigurations (both
generations by name), when a single `DataSource` candidate exists. Every bean is
`@ConditionalOnMissingBean`:

| Bean | Built from |
|---|---|
| `SpringTransactions` | The `DataSource`. |
| `MarkStore` | `new JdbcMarkStore(springTransactions)`. |
| `EnvelopeReader` | `new CloudEventsReader()`. |
| `Inboxes` | The above, the properties, the application's `InboxMetrics` bean if any, else `NOOP`. |
| `Inbox` | `inboxes.named(tandem.inbox.consumer)`, only when the property is set. |
| `TransactionalInboxAdvisor` | `ObjectProvider`s of the above, resolved on first call, so that it is created early without pulling them in. |
| `TransactionalInboxValidator` | Runs at the end of the context's startup (§2.8). |

An application with several `DataSource`s defines its own `SpringTransactions` and `MarkStore`.

### 2.8 Startup checks

`TransactionalInboxValidator` (`SmartInitializingSingleton`) fails the context with an
`IllegalStateException` that names the bean and the method when:

- a `@TransactionalInbox` method is private, static or final, or its bean is not proxied with the
  advisor of §2.5, or the transaction advisor is not before it in the proxy's chain: the inbox would be
  bypassed in silence;
- its return type is a primitive other than `void`;
- no `ListenerBinder` recognises it, or the one that does refuses it (§3.2);
- on both tiers, with or without a `@TransactionalInbox` method, the schema is missing or older than this release needs: `JdbcMarkStore.checkSchema()` (added,
  public) in a transaction of the `TransactionTemplate` on the `DataSource`'s transaction manager. A
  database that cannot be reached is logged at `WARN` and left to the first use.

The bindings it resolves are the ones §2.5 uses.

## 3. `tandem-inbox-spring-kafka`

| Type | Kind | Content |
|---|---|---|
| `SpringKafkaDelivery` | Public final class, static methods | A `ConsumerRecord` to a `Delivery`, aware of Spring's dead letter headers (§3.1). |
| `KafkaListenerBinder` | Public final class, implements `ListenerBinder` | §3.2. |
| `TandemInboxKafkaAutoConfiguration` | Public final class | §3.3. |

### 3.1 `SpringKafkaDelivery`

```java
Delivery SpringKafkaDelivery.of(ConsumerRecord<?, ?> record);                 // stream: origin topic or topic
Delivery SpringKafkaDelivery.of(ConsumerRecord<?, ?> record, String stream);  // stream: as given
```

- A record that carries `kafka_dlt-original-topic` (set by Spring's `DeadLetterPublishingRecoverer`,
  retry topics included) is read with `KafkaDelivery.fromRetryTopic`: the stream is the one given, else
  that header's value; no position ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)).
- Any other record: `KafkaDelivery.of(record, stream)`, the topic when no stream is given.
- The plain tier calls it in its listener; the annotation tier through the binder.

### 3.2 `KafkaListenerBinder`

Recognises a method annotated `@KafkaListener`, or `@KafkaHandler` in a class annotated
`@KafkaListener`. Refuses it, at startup, when:

| Condition | Why |
|---|---|
| Not exactly one parameter of type `ConsumerRecord` | The binding reads the record from it. |
| `@RetryableTopic` on the method or its class | Non blocking retries break the order ([HLD-spring §3](HLD-spring.md#3-errors)). |
| `batch = "true"` on the listener, or its container factory is a batch listener | Record listeners only ([HLD-spring §2](HLD-spring.md#2-usage-tiers)). |
| Its container factory (the named one, else `kafkaListenerContainerFactory`) is, by class name, a `org.springframework.kafka.config.ShareKafkaListenerContainerFactory` | Share groups cannot keep an aggregate's order ([HLD §3.4](HLD.md#34-prerequisite-one-consumer-at-a-time-per-aggregate)). |

The binding: `consumer()` is `KafkaUtils.getConsumerGroupId()`, the group of the listener thread
(`IllegalStateException` when none); `delivery(arguments, stream)` is `SpringKafkaDelivery.of` on the
`ConsumerRecord` argument. The binder keeps, per topic, the streams its listeners named, since a rebalance
names the topic only.

### 3.3 Autoconfiguration

`TandemInboxKafkaAutoConfiguration`, after `TandemInboxAutoConfiguration` and before Spring Boot's
Kafka autoconfiguration (both generations by name), when `KafkaTemplate` is on the classpath:

| Bean | Condition | Built from |
|---|---|---|
| `KafkaListenerBinder` | Missing bean | The bean factory, to read container factories. |
| `RebalanceListenerPostProcessor` | Always | Every container factory tells `Inboxes` the partitions its containers lose, around the application's own rebalance listener ([LLD-observability §7.2](LLD-observability.md#72-spring-kafka)). |
| `LastAttempt` | Always | An `InboxSpanRecorder` that keeps, per thread, the consumer name and the event of the last `apply`, for the recoverer of §8.2. |
| `CommonErrorHandler` | `@ConditionalOnMissingBean(CommonErrorHandler.class)` | A `PartitionRetryErrorHandler` (§3.4), a `DefaultErrorHandler`, with an `ExponentialBackOff` from `tandem.inbox.retry.*`, no limit on attempts or elapsed time, every exception retryable (`setClassifications(Map.of(), true)`). Spring Boot sets it on its `kafkaListenerContainerFactory`. |

- The error handler applies to every listener of that factory, with the inbox or not: in the inline
  mode a failed record stops its partition until it succeeds or an operator acts
  ([HLD-modes §1](HLD-modes.md#1-inline-default)). An application that defines its own handler keeps
  it; a silent skip by it is then reported by the detection of unrecorded skips
  ([HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips)).
- No `stuck.age_seconds` gauge, no `InboxSkipRecoverer`, no span attributes, no MDC: increments 3
  and 4.

### 3.4 The wait before a retry

`PartitionRetryErrorHandler`, package private, extends `DefaultErrorHandler` and replaces only how it waits.
`DefaultErrorHandler` puts the consumer's thread to sleep, and that thread serves every partition assigned to
it. The records read with the failed one are read again at each retry, the failed one first, so an event that
keeps failing stops all of them, not its partition alone.

- **Pause the partition, not the thread.** After the failure the handler seeks back as `DefaultErrorHandler`
  does, pauses the partition of the failed record on the container, and returns. The next poll reads the other
  partitions. When the back off ends, a timer resumes the partition and wakes the consumer, and the failed
  record is the first one read from it: the order within the partition does not change.
- **No retry within a second of the thread's last failure.** A failure discards what the thread read of the
  other partitions, and reading it again may first wait for a read already at the broker (`fetch.max.wait.ms`,
  500 ms by default). A partition whose back off ends in that second waits for the end of it, so the others are
  read at least once between two rounds of retries, however many partitions are failing. A back off shorter
  than a second is therefore a second in practice; a `fetch.max.wait.ms` of a second or more is not covered.
- **The attempts are counted per partition**, by `DefaultErrorHandler` itself, so several partitions each wait
  for their own record, and `skip-after-attempts` (§8.3) works unchanged.
- **The thread keeps polling**, so a back off longer than `max.poll.interval.ms` does not cost the consumer its
  place in the group.
- **A rebalance during the wait**: a new owner of the partition retries the record at once, with its back off
  started again. If the partition comes back to the same consumer, it stays paused until the timer.
- **A container the application paused** stays paused when the back off ends. A partition the application pauses
  by itself while a retry of the same partition is pending is resumed when that back off ends: the container
  keeps one request per partition and does not say who made it.
- **The thread sleeps, as before, in three cases**: a batch listener, whose failure names no single partition; a
  pause the container refuses with an exception, logged at `WARN`; and a container being stopped, which holds the lock that
  a pause needs until the thread ends. The sleep returns at once for a stopped container.
- **A stop between the failure and the pause does not wait.** The pause is asked for by a thread of its own, and the
  consumer's thread stops waiting for it once the container is no longer running; the pause granted after the stop is
  taken back, so the container started again reads the partition. Asked for by the consumer's thread, it would wait
  for the stop, and the stop for that thread, until `shutdownTimeout` (10 seconds).
- **An application's own handler keeps its own wait.**

## 4. Usage

Plain tier:

```java
@KafkaListener(topics = "orders")
@Transactional
public void on(ConsumerRecord<String, byte[]> record) {
    InboxEvent event = reader.read(SpringKafkaDelivery.of(record));
    inbox.apply(event, () -> balances.credit(record));
}
```

Annotation tier:

```java
@KafkaListener(topics = "orders", groupId = "billing")
@TransactionalInbox
public void on(ConsumerRecord<String, byte[]> record) {
    balances.credit(record);                          // runs once per event
}
```

## 5. Tests

Unit tests run on the three lines of §1; `@Tag("integration")` tests on the baseline, with
`TandemInboxTestContainer`.

| Module | Class | Covers |
|---|---|---|
| spring | `SpringTransactionsTest` | Each row of §2.1 on a `DataSourceTransactionManager` over an in memory `DataSource` stub: no transaction, rollback only through a commit that throws, callbacks with `true` and `false`, a transaction of another `DataSource` refused, with auto commit on or off in the pool and after a read of the application; the pool with auto commit off and the transaction aware proxy accepted. |
| spring | `TandemInboxAutoConfigurationTest` | `ApplicationContextRunner`: the beans of §2.7, each replaceable; no `Inbox` without `tandem.inbox.consumer`; the properties bound with their defaults; no `DataSource`, no beans. |
| spring | `TransactionalInboxValidatorTest` | Each refusal of §2.8 with a fake `ListenerBinder`, and the advisor ordered inside the transaction advisor on each line. |
| spring | `ConfigurationReferenceTest` | `guide/configuration.md` holds the table rendered from the generated metadata. |
| spring | `JoinedTransactionNoticeIT` | The hint of §2.5 on MySQL: once per method; nothing for a transaction of its own, at `READ COMMITTED`, or on PostgreSQL; still given when `DEBUG` is turned on later; the event handled when the isolation cannot be read. |
| spring | `SpringTransactionsIT`, `MySqlSpringTransactionsIT` | On PostgreSQL and on MySQL: the mark and a `JdbcTemplate` write commit and roll back together; a caller that swallows the inbox's exception gets `TransactionRolledBackException` and no trace; a transaction on another `DataSource` refused, also with auto commit off in the pool. |
| spring-kafka | `SpringKafkaDeliveryTest` | Each case of §3.1. |
| spring-kafka | `KafkaListenerBinderTest` | Each refusal of §3.2, the group id read on the listener thread. |
| spring-kafka | `TandemInboxKafkaAutoConfigurationTest` | The error handler present, absent when the application has one, its back off from the properties. |
| spring-kafka | `SpringKafkaEndToEndIT`, `MySqlSpringKafkaEndToEndIT` | With the marks on PostgreSQL and on MySQL, a Spring Boot context with both tiers, events produced by a released Tandem (relay in process): steady consumption, a redelivery after the offsets are moved back, a handler failure retried in place by the default error handler, a checked exception rolling back, Spring Kafka's own `DefaultErrorHandler` skipping a record counted as an unrecorded skip, a record from a dead letter topic read under its origin stream, each effect applied once. |
| spring-kafka | `PartitionRetryIT` | §3.4 on a real broker with one thread for every partition, on Spring Boot 4 too (`bootFourIntegrationTest`): the other partitions move while one waits, the order within the partition, two partitions waiting at once, another that moves while two are retried in quick succession, a back off longer than the poll interval, a rebalance during the wait, a container paused by the application, a prompt stop, also when it comes between the failure and the pause. |

## 7. Open questions

- Batch listeners ([HLD-spring §5](HLD-spring.md#5-open-questions)) stay refused.
- JPA is supported by §2.1 but tested only with JDBC: a JPA test joins when an example needs it.

## 8. Operations (increment 3)

### 8.1 The `InboxAdmin` bean

`TandemInboxAutoConfiguration` adds, each `@ConditionalOnMissingBean`:

| Bean | Built from |
|---|---|
| `MarkAdminStore` | `new JdbcMarkAdminStore(springTransactions)`. |
| `InboxAdmin` | `MarkAdmin` on it and `SpringTransactions`, the window of `tandem.inbox.window`, the metrics of `Inboxes`. |

Its methods run in the caller's Spring transaction, as `Inbox.apply` does: an application's endpoint
calls it from a `@Transactional` method or a `TransactionTemplate`. The startup check of §2.8 reads the
schema version through `JdbcMarkStore.checkSchema()`, so a database below version 3 stops the context.

### 8.2 `InboxSkipRecoverer`

In `tandem-inbox-spring-kafka`: a Spring Kafka `ConsumerRecordRecoverer` that performs the recorded skip
of [HLD-recovery §2](HLD-recovery.md#2-operations) when the error handler gives up on a record
([HLD-spring §3](HLD-spring.md#3-errors)).

```java
InboxSkipRecoverer recoverer = InboxSkipRecoverer.builder(inboxAdmin, transactionOperations)
        .reader(envelopeReader)                 // default: new CloudEventsReader()
        .consumer("billing")                    // default: the refusing inbox's, else the group
        .stream("orders")                       // default: the refusing inbox's, else the record's
        .operator("billing-error-handler")      // default: "InboxSkipRecoverer"
        .delegate(deadLetterPublishingRecoverer) // optional, runs before the skip
        .build();
```

Defined as a bean it is the recoverer of the default error handler (§8.3). An application's own error handler takes it too,
with a back off that ends: one without a limit of attempts never gives up on a record.

For each record the error handler gives up on, on the listener thread:

1. An event held by `OrderViolationPolicy.FAIL` (an `OrderViolationException` among the causes) is refused with
   an `IllegalStateException`: nothing is published or skipped, and the error handler retries the record. That
   policy stops the partition for a person to decide, and a number of attempts is no decision.
2. The delegate, when there is one. It fails: the exception propagates, nothing is skipped, and the
   error handler retries the record.
3. The event, read with `SpringKafkaDelivery.of(record, stream)` and the reader. An unreadable record
   (`EnvelopeException`) has no mark to raise: it is logged at `WARN` with its topic, partition and
   offset, and passed over.
4. The mark: the configured consumer and stream; for one not configured, that of the last `apply` of this thread
   when it was of the same event (`LastAttempt`, §3.3); else `KafkaUtils.getConsumerGroupId()` and the stream
   of step 3. No consumer name is an `IllegalStateException`.
5. `admin.skip(consumer, key, event.id(), audit)` in a new transaction of
   `transactionOperations`, the audit's reason `skipped after failed attempts: <exception class>`, the
   class of the cause the listener threw, never a message.

- The delegate runs first: a dead letter record published and then a skip that fails gives a second
  dead letter record at the retry, never a skip without its dead letter record.
- After the skip the record's id is among the skipped ids of its mark, so the next record of its partition
  finds the skip recorded and reports nothing ([LLD-core §12.5](LLD-core.md#125-how-the-operations-keep-the-diagnosis-right)).
- The names a listener gave its inbox (`consumer` and `stream` of `@TransactionalInbox`, `tandem.inbox.consumer`,
  `Inboxes.named`) are not in the record, so the recoverer takes them from the inbox itself: a skip on another
  mark would leave the event refused by nobody and be reported as an unrecorded skip. An inbox built without the
  span recorders of the application reports none, and needs both set on the recoverer.

### 8.3 The property

| Property | Type | Default | Meaning |
|---|---|---|---|
| `tandem.inbox.retry.skip-after-attempts` | Integer | none | When set, the default error handler of §3.3 stops after that many attempts in all and performs the recorded skip with the `InboxSkipRecoverer` bean of the application; without one, with an `InboxSkipRecoverer` on the `InboxAdmin` bean, a `TransactionTemplate` on the application's transaction manager, the `EnvelopeReader` bean and the defaults of §8.2. Unset: retried without limit. At least 1. |

An event held by `OrderViolationPolicy.FAIL` keeps the back off without a limit: its attempts never end.

Meant for the occasional poison event: a service the handler needs, down for longer than the attempts last,
has its events skipped one after another. A handler that fails on every event of an aggregate has them all skipped
and recorded one by one, and the skipped ids of its mark grow with them
([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)).

**An application that wants the dead letter topic as well defines the recoverer as a bean**, with its delegate, and
keeps the default error handler: the wait of §3.4, the back off of the properties, every exception retried, an ordering violation
held. The recoverer is used as it was built: its own transactions, reader, consumer and stream.

- **The bean without the property stops the startup**: without a limit of attempts the recoverer never runs, and the
  dead letter topic would stay empty in silence.
- **Two such beans and no `@Primary`** stop the startup.
- **The bean method declares `InboxSkipRecoverer`.** Under `ConsumerRecordRecoverer` Spring does not find it.
- **An application's own `CommonErrorHandler` is never replaced**, and then neither rule applies: the default handler
  does not exist.
- No public factory of the handler of §3.4. An application that needs another back off, exceptions that are not
  retried, or a handler per container factory builds a `DefaultErrorHandler`, which puts the thread to sleep.

### 8.4 Tests

| Module | Class | Covers |
|---|---|---|
| spring | `TandemInboxAutoConfigurationTest` | The two beans of §8.1, each replaceable. |
| spring-kafka | `InboxSkipRecovererTest` | Each step of §8.2 on `InMemoryMarkStore`: the skip recorded under the group of the thread or the configured consumer, the stream given or the origin topic's, the delegate first and a failing delegate leaving no skip, an unreadable record passed over, no consumer refused, the names of the refusing inbox taken when none is configured, an ordering violation neither published nor skipped. |
| spring-kafka | `TandemInboxKafkaAutoConfigurationTest` | The handler with the recoverer and the attempts of §8.3, and without it when unset; the application's recoverer used, the primary of two, and each startup refused. |
| spring-kafka | `SpringKafkaEndToEndIT`, `MySqlSpringKafkaEndToEndIT` | A poison record with `skip-after-attempts`: skipped and recorded after the attempts, no unrecorded skip, the later records of its partition applied; the same under a consumer name and a stream of the listener's own; an ordering violation under `fail` held past the attempts; the dead letter topic of §8.3, with another partition of the same thread moving during the pause. |
