# Tandem Inbox: `tandem-inbox-test` LLD

**Version:** 0.1 (draft)  
**Module:** `tandem-inbox-test` · package `com.codingful.tandem.inbox.test`  
**Depends on:** `tandem-inbox-core`, `tandem-inbox-jdbc`, Testcontainers (`postgresql`, `kafka`),
`kafka-clients` and the PostgreSQL driver, all `api` or `implementation`: the module is meant for test
scope only ([HLD-testing §2](HLD-testing.md#2-tandem-inbox-test))  
**Increment:** 1; `Redelivery` with increment 2; the operations with increment 3 (§9)  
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

## 5. `Redelivery`

Increment 2. Answers the question of [HLD-testing §2](HLD-testing.md#2-tandem-inbox-test): is my
handler correct under redelivery and reset, including its effects outside the transaction. Plain Java,
no test framework, any store.

```java
Redelivery.Report report = Redelivery.of(markStore, transactionContext, unitOfWork)
        .handler(event -> () -> balances.credit(event))   // the application's effect for one event
        .events(events)                                  // InboxEvents with positions, producer order
        .state(() -> balances.all())                     // optional: the state the effect writes
        .reset(markStore::reset)                         // optional: lowers a mark, for the last step
        .run();
report.assertCorrect();
```

- `UnitOfWork` is its own functional interface, `void inTransaction(Runnable work) throws Exception`:
  runs `work` in a new transaction of the store (`InMemoryTransactions::run`, a `JdbcTransactions` unit
  of work, a Spring `TransactionTemplate`). A `MarkResetter` is `void reset(String consumer, MarkKey key,
  long mark) throws Exception`: a real reset is a transaction that can fail, and a checked exception stops
  the run as the cause of an `IllegalStateException`.
- It builds its own `MarkInbox` (consumer `redelivery`, the window 8, `RecordingMetrics`) on the given
  store and context, and runs the steps below in order, on one store. The handler's invocations are
  counted per event, and those whose transaction committed.

| # | Step | Expected of a correct handler |
|---|---|---|
| 1 | Every event once, the first attempt of each one failing after the handler returned (a crash before the commit), then retried. | Each event committed once. |
| 2 | Every event again at the same positions (an offset rewind). | Nothing committed; the state unchanged. |
| 3 | Every event again at new offsets (a republish). | Nothing committed; no ordering violation; the state unchanged. |
| 4 | One event per aggregate with an id below its first, at a new offset (an unserialized producer). | Not applied; an ordering violation each. |
| 5 | With `reset`: every mark lowered below its first id, every event again (a reprocessing). | Each event committed once more; the state equal to the one after step 1. |

- `Report` holds per event the invocations and the committed applications, per step the outcomes and
  whether the state changed, and the metrics. `assertCorrect()` throws one `AssertionError` listing
  every departure from the table, naming the step and the event's ids, never a value of the state.
- An invocation that did not commit (step 1) is the sign of an effect outside the transaction: the
  report counts it, and the guide says what it means
  ([HLD §4.2](HLD.md#42-three-rules-for-the-handler)). It is not a failure of `assertCorrect()`.
- It tries the effect, not the wiring: the inbox is its own, so it passes for a consumer that never calls
  one. The guide pairs it with a test that delivers the same records twice to the consumer's real entry
  point.
- Step 5 with `reset` fails for an effect that adds to the state instead of setting it: correct under
  redelivery, not under a reset. The message says so, and such a handler runs without `reset`.
- Framework skips are not driven by `Redelivery`: they are the framework's behaviour, not the
  handler's, and the integration tests of each tier cover them.

## 6. `TandemInboxTestContainer`

- `postgres()`: a PostgreSQL container started on first use and shared by the JVM, with
  `tandem-inbox-baseline.sql` applied from `tandem-inbox-jdbc`'s classpath; `dataSource()` on it.
- `mysql()`: the same on MySQL ([LLD-mysql §8](LLD-mysql.md#8-tests)), of `mysqlImage()`: the
  `tandem.inbox.test.mysql.image` system property, else `mysql:8.4`. The driver is the caller's.
- `kafka()`: a Kafka container (KRaft) started on first use; `bootstrapServers()`.
- `postgresImage()`: the `tandem.inbox.test.postgres.image` system property, else
  `postgres:16-alpine`. The integration tests of `tandem-inbox-jdbc` use this container, so one
  property moves every suite to another major. The root build declares the image an input of every
  `Test` task, as Tandem's does, so a cached run on one major never stands in for another.

## 7. Tests

`InMemoryMarkStoreContractTest` runs §3 on §1; `TandemInboxTestContainerIT` checks the schema version
of the started database; `RedeliveryTest` runs §5 on the in memory store with a correct handler, one
that increments without the inbox's protection on reset, and one with an effect outside the
transaction, and with a reset that fails. The kits are exercised by every adapter and reader that runs them.

## 8. Open questions

- None of its own.

## 9. `MarkAdminStoreContract`

Increment 3. The suite a `MarkAdminStore` runs ([LLD-core §12.3](LLD-core.md#123-markadminstore-spi)),
ours or a third party's, on the model of §3:

```java
MarkAdminStoreContract.of(adminStore, markStore, transactions).verify();
```

`markStore` is the `MarkStore` of the same database, which seeds the marks and reads them back.

| # | Check |
|---|---|
| 1 | A skip above the mark leaves it, puts the id first in the window and among the skipped ids, keeps the position. |
| 2 | A skip below the mark leaves it and puts the id in the window only; a skip of an id already there changes nothing but `updatedAt`. |
| 3 | A skip with no mark inserts one with no position, the id in the window and among the skipped ids: at 0 for an id above 0, at the id less one for 0 and for a negative id, and the next id then advances. A skip of `Long.MIN_VALUE` inserts the mark at that id with no skipped id. In every case the skipped id does not advance. |
| 4 | After a skip, an advance of the skipped id does not advance, also once more ids than the window were applied or skipped after it; an advance of an id between the mark and the skipped one, and of one above it, does. |
| 5 | A reset of one aggregate lowers its mark, keeps in the window only the ids at or below it (possibly none), clears the position; a reset at or above the mark with no skipped id above it changes nothing and counts 0. |
| 6 | A reset by source, and by source and stream, changes exactly the selected marks above the new mark, or with a skipped id above it, and counts them; `countAbove` reports the same count before, and writes nothing. |
| 7 | A delete removes every mark of the consumer name and no other; `count` reports the same count before. |
| 8 | Every operation rolled back leaves no trace, no record included. |
| 9 | Increment 12 ([LLD-admin §1](LLD-admin.md#1-the-java-api-grows-by-the-reads-the-contract-needs)): the records read back newest first, with their fields, below a given id, at most a limit, of one consumer name only. |
| 10 | Increment 12: the latest write over a consumer name and over each selector shape, empty with no mark. |
| 11 | A reset from a skipped id above the mark leaves the mark and the position, removes the id from both lists and counts 1; the id then advances. |
| 12 | Once an advance has passed a skipped id, `find` and the row a duplicate reports no longer list it, and list the skipped ids still above the mark. |
| 13 | Increment 12: the summary of a consumer name per source, stream and partition ([LLD-admin §1.5](LLD-admin.md#15-the-summary-of-a-consumer-name)). |

`InMemoryMarkStore` implements `MarkAdminStore` too, keeps the records of the operations
(`operations()`, for assertions) and runs the suite in `InMemoryMarkAdminStoreContractTest`. Its
`skip` and `reset` outside a transaction stay, for `Redelivery` and the tests that use them; its reset
no longer puts the new mark in an emptied window, as `Mark` now accepts one empty
([LLD-core §12.1](LLD-core.md#121-values)).
