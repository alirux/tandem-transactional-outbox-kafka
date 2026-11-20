# Testing

Everything here lives in the `tandem-inbox-test` module. Use it in test scope only.

```kotlin
dependencies {
    testImplementation("com.codingful:tandem-inbox-test:x.y.z")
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
| `skip(consumer, key, id, window)` | Reproduce an operator's skip. |
| `reset(consumer, key, mark)` | Reproduce an operator's reset of a mark. |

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
- `kafka()` starts a Kafka container (KRaft) on first use. `bootstrapServers()` is its address.
- The image is `postgres:16-alpine` unless the system property `tandem.inbox.test.postgres.image` names
  another. Set it in the `Test` task to run your suite against another PostgreSQL major.

A test of the whole path wires `JdbcTransactions`, `JdbcMarkStore` and `MarkInbox` on that data source,
applies the same events twice, and asserts that the effect table holds each effect once.
