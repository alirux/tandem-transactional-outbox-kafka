<!-- Generated from guide/testing.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Testing

Everything here lives in the `tandem-inbox-test` module. Use it in test scope only.

```kotlin
dependencies {
    testImplementation(platform("com.codingful:tandem-inbox-bom:0.1.0"))
    testImplementation("com.codingful:tandem-inbox-test")
}
```

Real collaborators, no mocks, and no test framework needed: the contract kits throw `AssertionError`.

## 1. Testing a handler without a database

`InMemoryTransactions` and `InMemoryMarkStore` replace PostgreSQL. They keep the semantics of the real
ones: rollback on an exception, rollback only, no nesting, a new transaction per unit of work.

```java
InMemoryTransactions transactions = new InMemoryTransactions();
InMemoryMarkStore store = new InMemoryMarkStore(transactions);
Inbox inbox = MarkInbox.builder("billing", store, transactions).build();

Outcome first = transactions.call(() -> inbox.apply(event, handler));
Outcome again = transactions.call(() -> inbox.apply(event, handler));

assertThat(first).isEqualTo(Outcome.APPLIED);
assertThat(again).isEqualTo(Outcome.DUPLICATE);
```

Transactions run one at a time, so a test cannot show a race. For that, use a real database.

Helpers on `InMemoryMarkStore`, called outside any transaction:

| Method | Use |
|---|---|
| `marks()` | Assert on the marks held. |
| `failNext(exception)` | Make the next store call fail, to test your handling of a `MarkStoreException`. |
| `skip(consumer, key, id, window)` | Reproduce an operator's skip: the id refused, the mark left where it is. |
| `reset(consumer, key, mark)` | Reproduce an operator's reset of a mark, which also undoes the skips above it. |
| `operations()` | Assert on the operations recorded by `InboxAdmin` on this store. |

The store is also a `MarkAdminStore`, so the real operations run on it, in a transaction like the
inbox:

```java
InboxAdmin admin = MarkAdmin.builder(store, transactions).build();
transactions.run(() -> admin.skip("billing", key, 42, new Audit("test", "poison event")));
```

Build an `InboxEvent` directly (it is a record), or read one from a `Delivery` with the reader you use in
production.

## 2. Metrics in tests

`RecordingMetrics` is an `InboxMetrics` that keeps what it is told. Thread safe.

```java
RecordingMetrics metrics = new RecordingMetrics();
Inbox inbox = MarkInbox.builder("billing", store, transactions).metrics(metrics).build();
...
assertThat(metrics.applied()).isEqualTo(3);
assertThat(metrics.duplicates()).isEqualTo(1);
assertThat(metrics.orderViolations()).isZero();
assertThat(metrics.handlerFailures()).isZero();
assertThat(metrics.unrecordedSkips()).isZero();
```

`handlerFailures(String exceptionClass)` counts by exception class, and `handleLatencies()` and
`endToEndLatencies()` list the durations.

## 3. The contract kits

For authors of a mark store adapter or of an envelope reader.

**`MarkStoreContract`** checks that a `MarkStore` behaves as the port states: first event, higher id,
duplicates, the window, rollback leaving no trace, the key parts separating marks, an unknown key, and
ids and keys at their bounds.

```java
MarkStoreContract.of(store, contractTransactions).verify();
```

`contractTransactions` is your store's own way to run work in a new transaction: `commit(Supplier)` and
`rollback(Supplier)`. One `AssertionError` lists every violation. The kit does not check the row lock;
that needs concurrency only your adapter's own tests can drive.

**`MarkAdminStoreContract`** checks the store side of the [operations](https://tandem-inbox.readthedocs.io/en/latest/recovery/#2-the-operations), a
`MarkAdminStore`: the skip above, below and with no mark, a skipped id refused and the ids around it applied, the reset of
one aggregate and in bulk with its dry run, the reset that undoes a skip, the delete with its dry run, and no trace of a rolled back
operation. It seeds and reads the marks through the `MarkStore` of the same database:

```java
MarkAdminStoreContract.of(adminStore, store, contractTransactions).verify();
```

**`EnvelopeReaderContract`** checks a reader (a custom `EnvelopeReader`):

```java
EnvelopeReaderContract.of(reader)
        .events(deliveries)          // one aggregate's events, in the producer's order
        .republished(first, again)   // optional: two deliveries of one event at different positions
        .unreadable(malformed)       // optional: deliveries the reader must refuse
        .verify();
```

It checks that every delivery reads, that the stream and position are the delivery's, that ids strictly
increase, that a republish reads to one identity, and that every unreadable delivery (and one with no
headers and no key) throws `EnvelopeException`, never another exception and never `null`.

## 4. A real database: `TandemInboxTestContainer`

For integration tests, with Testcontainers (Docker required).

```java
DataSource dataSource = TandemInboxTestContainer.dataSource();     // PostgreSQL, schema applied
String bootstrap = TandemInboxTestContainer.bootstrapServers();    // a Kafka broker
```

- `postgres()` starts a PostgreSQL container on first use, shared by the JVM, with
  `tandem-inbox-baseline.sql` already applied. `dataSource()` points to it.
- `mysql()` is the same on MySQL 8.4, **Since 0.2**: see [On MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/#7-testing).
- `kafka()` starts a Kafka container (KRaft) on first use. `bootstrapServers()` is its address.
- The PostgreSQL image is `postgres:16-alpine` unless the system property `tandem.inbox.test.postgres.image` names
  another. Set it in the `Test` task to run your suite against another PostgreSQL major.

**When the test starts your application with its own migrations** (Flyway or Liquibase at startup), give it
a database of its own in that container. The default one already holds the tables of the inbox, so your
migrations would find them there and fail:

```java
@DynamicPropertySource
static void containers(DynamicPropertyRegistry registry) throws Exception {
    var postgres = TandemInboxTestContainer.postgres();
    try (var connection = postgres.createConnection(""); var statement = connection.createStatement()) {
        statement.execute("CREATE DATABASE billing");      // empty: your migrations fill it
    }
    registry.add("spring.datasource.url", () -> "jdbc:postgresql://" + postgres.getHost() + ":"
            + postgres.getMappedPort(5432) + "/billing");
    registry.add("spring.datasource.username", postgres::getUsername);
    registry.add("spring.datasource.password", postgres::getPassword);
    registry.add("spring.kafka.bootstrap-servers", TandemInboxTestContainer::bootstrapServers);
}
```

A test of the whole path wires `JdbcTransactions`, `JdbcMarkStore` and `MarkInbox` on that data source,
applies the same events twice, and asserts that the effect table holds each effect once.

## 5. The redelivery kit

`Redelivery` answers one question about a handler: **is it correct when events come again?** It drives
your handler, through a real inbox on the store you give it, through the five situations that make the
inbox necessary, and reports how often your effect ran and how often it committed. Plain Java, no test
framework, any store.

!!! warning "It does not test that your consumer uses the inbox"
    The kit builds an inbox of its own around the effect you hand it. It passes just the same if your
    listener or your loop never calls the inbox. [Section 6](#6-testing-that-your-consumer-uses-the-inbox)
    has the test for that: write both.

| # | What it simulates | A correct handler |
|---|---|---|
| 1 | Every event once, its first attempt failing after the handler returned (a crash before the commit), then retried. | Commits each event once. |
| 2 | Every event again at the same positions (an offset rewind, a rebalance). | Commits nothing; the state is unchanged. |
| 3 | Every event again at new offsets (the producer republished). | Commits nothing; no ordering violation; the state is unchanged. |
| 4 | One event per aggregate with an id below its first (an unserialized producer). | Is not applied; one ordering violation each. |
| 5 | Every mark lowered below its first id, then every event again (a reprocessing after an operator's reset). | Commits each event once more; the state equals the one after step 1. |

You give it the store and its transaction context, how to run work in a new transaction of that store,
your handler, and the events:

```java
Redelivery.Report report = Redelivery.of(store, transactions, unitOfWork)
        .handler(event -> () -> balances.credit(event))   // your effect for one event
        .events(events)                                   // InboxEvents with positions, in the producer's order
        .state(() -> balances.snapshot())                 // optional: a copy of what the effect writes
        .reset(store::reset)                              // optional: lowers a mark, for step 5
        .run();
report.assertCorrect();
```

- **The events** need a position (`InboxEvent.of("billing", id, aggregateId, "invoices", new Position(0, offset))`),
  and an aggregate may have at most 8, the window of the inbox the kit builds (consumer name
  `redelivery`). Its own `RecordingMetrics` count what happened.
- **The handler** is called at every invocation, so it is built from the event each time. Write it as
  you would in production, through the transaction's connection.
- **`state`** is optional. It must return a **copy**, not a live view, because the kit compares
  snapshots with `equals` between the steps. Without it the kit still checks the commits and the
  outcomes, not the state.
- **`reset`** is optional. Without it, step 5 does not run. Leave it out when your effect adds to the state
  instead of setting it (see [5.4](#54-reading-the-report)). The in memory store has one
  (`InMemoryMarkStore::reset`); on PostgreSQL, run the reset of `InboxAdmin` in a transaction of its
  own, as in 5.2.

### 5.1 With the in memory collaborators

No database, instant. Good for a first run and for handlers that write to an in memory structure:

```java
InMemoryTransactions transactions = new InMemoryTransactions();
InMemoryMarkStore store = new InMemoryMarkStore(transactions);

Redelivery.of(store, transactions, transactions::run)
        .handler(event -> () -> balances.put(event.aggregateId(), event.id()))
        .events(events)
        .state(() -> new HashMap<>(balances))
        .reset(store::reset)
        .run()
        .assertCorrect();
```

### 5.2 With JdbcTransactions

Against the real store and a real PostgreSQL ([section 4](#4-a-real-database-tandeminboxtestcontainer)),
with a handler that writes through the connection of the transaction:

```java
JdbcTransactions transactions = new JdbcTransactions(dataSource);
MarkStore store = new JdbcMarkStore(transactions);
InboxAdmin admin = MarkAdmin.builder(new JdbcMarkAdminStore(transactions), transactions).build();
Audit audit = new Audit("test", "Redelivery reprocessing step");

Redelivery.of(store, transactions, work -> transactions.run(connection -> work.run()))
        .handler(event -> () -> invoices.record(transactions, event))   // uses transactions.withConnection
        .events(events)
        .state(() -> invoices.snapshot(dataSource))
        .reset((consumer, key, mark) -> transactions.run(connection ->     // the kit gives the new mark,
                admin.reset(MarkSelector.aggregate(consumer, key), mark + 1, audit)))  // reset takes fromId
        .run()
        .assertCorrect();
```

### 5.3 With a Spring TransactionTemplate

For a handler that writes with `JdbcTemplate`, jOOQ or JPA. The transaction context is `SpringTransactions`
and the unit of work is a `TransactionTemplate` on the same transaction manager your listener uses:

```java
SpringTransactions transactions = new SpringTransactions(dataSource);
MarkStore store = new JdbcMarkStore(transactions);
TransactionTemplate template = new TransactionTemplate(transactionManager);

Redelivery.of(store, transactions, work -> template.executeWithoutResult(status -> work.run()))
        .handler(event -> () -> invoices.record(event))
        .events(events)
        .state(() -> invoices.snapshot())
        .run()                                            // no reset here: step 5 does not run
        .assertCorrect();
```

In a Spring Boot test, the `DataSource`, the transaction manager and the beans are the application's own.

### 5.4 Reading the report

`assertCorrect()` throws one `AssertionError` that lists every departure from the table above, naming the
step and the event's ids, never a value of the state. Rather than asserting, you can read the `Report`:
`steps()` holds, per step, the outcome and the counts of every event and whether the state changed;
`invocations(event)` and `committed(event)` total them over the run; `metrics()` is what the inbox
reported.

The two counts differ on purpose. An **invocation** is a call of your handler; a **commit** is a call
whose transaction committed. Step 1 fails each event once before the commit, so every event has one
invocation that did not commit. For a handler whose whole effect is in the database that is harmless: the
rollback undid it.

When your handler does something **outside** the transaction (an HTTP call, an email, a message to
another broker), that effect is not undone by the rollback. Count it in the test (an `AtomicInteger`
incremented by the effect) and compare it with `committed(event)`: if the effect ran more often than the
event committed, the effect happens once per rolled back attempt, and a crash in production does the same.
`assertCorrect()` does not fail for it, because the kit cannot know whether your effect tolerates it. Read
it as the signal for [rule 2 of the handler contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/#1-the-three-rules): send it
through your own outbox, written in the transaction, or give it an idempotency key derived from the
event's identity.

**When only step 5 fails**, with every event committed once and a state that differs, the effect **adds** to
what it finds (`amount = amount + ?`) instead of setting it (`status = ?`). It is safe under redelivery,
which steps 1 to 4 have just shown. It is not safe under an operator's reset: the reprocessed events are
added a second time. If you can, write the effect so that it sets the state. If you cannot, as with a
running balance, leave `reset` out of the test and write down for whoever operates the consumer that its
marks are reset only together with the state they produced.

The kit does not drive framework behaviour, such as Spring Kafka's error handler skipping a record: that
is the framework's, not the handler's. [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka) covers it.

## 6. Testing that your consumer uses the inbox

This is the test that fails when the inbox is missing: the call forgotten, the annotation lost in a
refactoring. Hand the same records twice to the **real entry point** of your consumer, and assert that the
effect is there once.

**Plain Java.** Call the method your loop calls for each record, on a real PostgreSQL:

```java
InvoiceHandler handler = new InvoiceHandler(dataSource);   // yours, with the inbox inside
for (int delivery = 0; delivery < 2; delivery++) {
    for (ConsumerRecord<String, byte[]> record : records) {
        handler.handle(record);
    }
}
assertThat(invoices.snapshot(dataSource)).isEqualTo(expected);   // each effect once
```

**Spring.** The inbox is in the proxy and the container, so publish to Kafka and let the listener of the
started application read. Publish the events twice, then one more event with a new id for an aggregate of
the test, as a marker, on the **same partition** as the others (the same key, or a topic with one
partition). When its effect is there, the duplicates before it have been read, and the assertion does not
pass only because it ran too early:

```java
publish(events);
publish(events);          // the same ce_id, at new offsets
publish(marker);          // a new ce_id, on the same partition

await().untilAsserted(() -> assertThat(invoices.contains(marker)).isTrue());   // Awaitility
assertThat(invoices.snapshot()).isEqualTo(expected);    // each event once, the marker included
```

Give the events an effect that shows when it is applied twice, such as a row inserted or an amount added.
An effect that sets the same value again looks correct with no inbox at all: for one of those, count the
calls instead. Then check the test itself once: take the inbox out, see it fail, and put the inbox back.
