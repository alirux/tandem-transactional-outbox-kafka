# Tandem Inbox: `tandem-inbox-test` LLD

**Version:** 0.1 (draft)  
**Module:** `tandem-inbox-test` · package `com.codingful.tandem.inbox.test`  
**Depends on:** `tandem-inbox-core`, `tandem-inbox-jdbc`, Testcontainers (`postgresql`, `kafka`),
`kafka-clients` and the PostgreSQL driver, all `api` or `implementation`: the module is meant for test
scope only ([HLD-testing §2](HLD-testing.md#2-tandem-inbox-test))  
**Increment:** 1 (`Redelivery` with increment 2)  
**Implements:** [HLD-testing §2](HLD-testing.md#2-tandem-inbox-test)

Decisions only; the reasoning is in [background.md §20](background.md#20-the-low-level-design-of-increment-1).
The other modules of increment 1: [LLD-core](LLD-core.md), [LLD-jdbc](LLD-jdbc.md), [LLD-kafka](LLD-kafka.md).

Real collaborators, never mocks. The contract kits throw `AssertionError` and need no test framework,
as Tandem's `MessageEncoderContract`.

## 1. `InMemoryMarkStore` and `InMemoryTransactions`

Unit tests of a handler, and of the core, without a database.

- `InMemoryTransactions` implements `TransactionContext`: `run(Runnable)` and `call(Supplier<T>)` open a
  transaction bound to the thread, with the steps of `JdbcTransactions`
  ([LLD-jdbc §5](LLD-jdbc.md#5-jdbctransactions)): rollback on an exception, rollback only, callbacks,
  no nesting. **One transaction at a time**: a global lock held from begin to end, so its transactions
  are serial by construction. ([Why](background.md#203-why-the-in-memory-store-serializes-its-transactions))
- `InMemoryMarkStore(InMemoryTransactions)` implements `MarkStore` as [LLD-core §3.4](LLD-core.md#34-markstore-spi)
  states it, outside a transaction an `IllegalStateException`. It writes through and keeps an undo log
  per transaction, replayed on rollback.
- Test affordances, outside any transaction: `skip(consumer, key, id)` and `reset(consumer, key, mark)`
  with the effects of [HLD-recovery §2](HLD-recovery.md#2-operations), `marks()` for assertions, and
  `failNext(RuntimeException)` to make the next store call fail.

## 2. `RecordingMetrics`

An enabled `InboxMetrics` (`isEnabled()` is `true`) that keeps what it is told: counters per method,
consumer, source and exception class; latencies as lists. Thread safe.

## 3. `MarkStoreContract`

```java
MarkStoreContract.of(store, transactions).verify();
```

`transactions` is `ContractTransactions`, the store's own way to run work in a new transaction:
`<T> T commit(Supplier<T>)` and `<T> T rollback(Supplier<T>)`. One `AssertionError` lists every
violation, naming the check and the key, never a value beyond the ids.

| # | Check |
|---|---|
| 1 | The first event of a key advances; `find` then reports `mark = id`, `recentIds = [id]`, the position. |
| 2 | A higher id advances; the window is newest first and trimmed to `window`; the position follows the last event, `null` included. |
| 3 | An equal or lower id does not advance and reports the row as it stands; the row is unchanged afterwards, `updatedAt` included. |
| 4 | A smaller `window` trims at the next advance, not on a duplicate. |
| 5 | An advance in a rolled back transaction leaves no trace. |
| 6 | Consumer, source, stream and aggregate each separate the marks. |
| 7 | `find` of an unknown key is empty. |
| 8 | Ids at the bounds of `long` and keys of 255 code points round trip. |

The row lock is not checked: it needs concurrency that only the adapter's own tests can drive.

## 4. `EnvelopeReaderContract`

```java
EnvelopeReaderContract.of(reader)
        .events(deliveries)          // one aggregate's events, in the producer's order
        .republished(first, again)   // optional: two deliveries of one event at different positions
        .unreadable(malformed)       // optional: deliveries the reader must refuse
        .verify();
```

| # | Check |
|---|---|
| 1 | Every delivery of `events` reads, and two reads of one delivery are equal. |
| 2 | The event's stream and position are the delivery's. |
| 3 | The ids of `events` strictly increase; their source and aggregate are one. |
| 4 | `republished` read to one identity: equal source, id and aggregate. |
| 5 | Every `unreadable` delivery, and a built in one with no headers and no key, throws `EnvelopeException`, never another exception and never `null`. |

The built in readers run it in core's tests.

## 5. Not in increment 1

`Redelivery` (increment 2), with the Spring tier it drives.

## 6. `TandemInboxTestContainer`

- `postgres()`: a PostgreSQL container started on first use and shared by the JVM, with
  `tandem-inbox-baseline.sql` applied from `tandem-inbox-jdbc`'s classpath; `dataSource()` on it.
- `kafka()`: a Kafka container (KRaft) started on first use; `bootstrapServers()`.
- `postgresImage()`: the `tandem.inbox.test.postgres.image` system property, else
  `postgres:16-alpine`. The integration tests of `tandem-inbox-jdbc` use this container, so one
  property moves every suite to another major. The root build declares the image an input of every
  `Test` task, as Tandem's does, so a cached run on one major never stands in for another.

## 7. Tests

`InMemoryMarkStoreContractTest` runs §3 on §1; `TandemInboxTestContainerIT` checks the schema version
of the started database. The kits are exercised by every adapter and reader that runs them.

## 8. Open questions

- None of its own.
