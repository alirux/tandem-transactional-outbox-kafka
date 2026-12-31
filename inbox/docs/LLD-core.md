# Tandem Inbox: `tandem-inbox-core` LLD

**Version:** 0.1 (draft)  
**Module:** `tandem-inbox-core` · package `com.codingful.tandem.inbox.core`  
**Depends on:** nothing but `java.base` ([HLD §5](HLD.md#5-modules-and-ports))  
**Increment:** 1 ([HLD §6](HLD.md#6-increments)); the operations with increment 3 (§12); the span
recorder and the stuck gauge with increment 4 ([LLD-observability §2](LLD-observability.md#2-tandem-inbox-core))  
**Implements:** [HLD §2 to §5](HLD.md#2-event-identity), [HLD-modes §1](HLD-modes.md#1-inline-default),
[HLD-observability §1.1, §2](HLD-observability.md#11-unrecorded-skips),
[HLD-recovery §2, §3](HLD-recovery.md#2-operations)

The design records decisions only; the reasoning behind the choices made at this level is in
[background.md §20](background.md#20-the-low-level-design-of-increment-1). The other modules of
increment 1: [LLD-jdbc](LLD-jdbc.md), [LLD-kafka](LLD-kafka.md), [LLD-test](LLD-test.md).

## 1. Packages

| Package | Content |
|---|---|
| `com.codingful.tandem.inbox.core` | The values (§2), the exceptions (§4), `MarkInbox` (§5). |
| `com.codingful.tandem.inbox.core.port` | The ports (§3). |
| `com.codingful.tandem.inbox.core.envelope` | The built in envelope readers (§6). |

Package private: `Diagnosis` (§5.3), `FailureMemory` (§5.4). Logger name
`com.codingful.tandem.inbox.core`, through `System.Logger` (§7).

## 2. Values

All records validate in their compact constructor and copy their collections (`List.copyOf`,
`Map.copyOf`). A string bounded by a `VARCHAR(255)` column is checked in code points, not empty, not
blank, at most 255: an `IllegalArgumentException` otherwise.

```java
public record Position(int partition, long offset) { }                       // partition >= 0, offset >= 0

public record Delivery(String stream, String key, Map<String, String> headers, Position position) { }

public record InboxEvent(String source, long id, String aggregateId, String stream,
                         Position position, Instant time, Map<String, String> traceHeaders) { }

public record MarkKey(String source, String stream, String aggregateId) { }

public record Mark(long mark, List<Long> recentIds, List<Long> skippedIds, Position position, Instant updatedAt) { }

public record Advance(boolean advanced, Mark found) {
    public static final Advance ADVANCED = new Advance(true, null);
    public static Advance notAdvanced(Mark found) { ... }
}

public enum Outcome { APPLIED, DUPLICATE, ORDER_VIOLATION }
public enum OrderViolationPolicy { DISCARD, FAIL }
```

| Type | Rules |
|---|---|
| `Position` | The transport's place of a record. Absent (`null`) on RabbitMQ and for a record read from a retry or dead letter topic ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)). |
| `Delivery` | The neutral view of a broker record, built by the transport ([LLD-kafka §1](LLD-kafka.md#1-kafkadelivery)). `stream` bounded; `key` the record key as text, `null` when absent; `headers` decoded to text, at most one value per name; `position` nullable. No payload. |
| `InboxEvent` | What the core decides on. `source`, `aggregateId`, `stream` bounded. `id` any `long`. `position` and `time` (`ce_time`) nullable. `traceHeaders` holds only `traceparent`, `tracestate` and `correlation-id` when present, empty otherwise. `key()` returns its `MarkKey`. No payload. |
| `MarkKey` | The key of a mark within one consumer name: `(consumer, source, stream, aggregate_id)` of [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark) less the consumer, which every port call passes on its own. |
| `Mark` | One row of the mark: `recentIds` newest first, empty only after a reset that removed every id (§12.1); `skippedIds` the ids skipped above the mark, ascending, empty when none: the compact constructor drops those at or below `mark`, which a store may still hold; `position` nullable. |
| `Advance` | What the conditional write reports: `advanced` and no `found`, or not advanced and the row `found`, read under its lock. The compact constructor enforces that exactly one holds. |

Equality of `Delivery` and `InboxEvent` is the record's, by value: two reads of one record are equal.

## 3. Ports

In `core.port`. Each states its kind in its Javadoc, with the closing paragraph Tandem uses
([HLD-api-stability §2](HLD-api-stability.md#2-interfaces-and-evolution)); every method of a port has
`@param`, `@return` and `@throws`.

### 3.1 `Inbox` (provided)

```java
public interface Inbox {
    Outcome apply(InboxEvent event, InboxHandler handler);
    void released(String stream, int partition);
}
```

`released` says that this instance no longer owns a partition (§5.4). It needs no transaction, touches no
store, and does nothing for a partition it knows nothing about or already released, so calling it twice is harmless.

The contract of `apply` is [HLD §4.1](HLD.md#41-the-api); the steps are §5. Thread safe: one instance per consumer
name, shared by every thread that consumes for it.

### 3.2 `InboxHandler` (SPI)

```java
@FunctionalInterface
public interface InboxHandler {
    void handle() throws Exception;
}
```

The three rules of [HLD §4.2](HLD.md#42-three-rules-for-the-handler) are its Javadoc.

### 3.3 `EnvelopeReader` (SPI)

```java
public interface EnvelopeReader {
    InboxEvent read(Delivery delivery);   // throws EnvelopeException when the record cannot be read
}
```

- The event's `stream` and `position` are the delivery's, copied unchanged ([HLD §2.1](HLD.md#21-envelope-readers)).
- Pure and thread safe: the same delivery always yields an equal event.
- Any failure to read is an `EnvelopeException`, never `null` and never another exception type: the
  caller treats it as a poison event.

### 3.4 `MarkStore` (SPI)

```java
public interface MarkStore {
    Advance advance(String consumer, InboxEvent event, int window);
    Optional<Mark> find(String consumer, MarkKey key);
}
```

`advance`, in the caller's transaction:

| Row of `(consumer, event.key())` | Effect | Returns |
|---|---|---|
| None | Inserts `mark = id`, `recentIds = [id]`, `position` of the event. | `ADVANCED` |
| `mark < id`, `id` not in `skippedIds` | Sets `mark = id`, puts `id` first in `recentIds` and keeps the newest `window` ids, sets `position` to the event's (`null` included), sets `updatedAt`, leaves `skippedIds`. | `ADVANCED` |
| `mark >= id`, or `id` in `skippedIds` | Writes nothing; the row stays locked until the caller's transaction ends. | `notAdvanced(row)` |

- `window` is at least 1. A smaller `window` than the stored ids trims them at the next advance, never
  on a duplicate.
- `find` reads one row, without locking it, in the caller's transaction.
- Never commits, never rolls back, never opens a transaction of its own. A failure is a
  `MarkStoreException` and leaves the transaction to the caller, which marks it rollback only (§5.1).
- An adapter proves all of it with `MarkStoreContract` ([LLD-test §3](LLD-test.md#3-markstorecontract)),
  except the row lock, which its own concurrency tests prove ([LLD-jdbc §6](LLD-jdbc.md#6-tests)).

### 3.5 `TransactionContext` (SPI)

```java
public interface TransactionContext {
    void requireActive();                                  // IllegalStateException when none
    void setRollbackOnly();
    void afterCompletion(Consumer<Boolean> committed);
}
```

- All three refer to the transaction current on the calling thread.
- `afterCompletion` runs the callback once, after the commit (`true`) or the rollback (`false`),
  outside the transaction. A callback that throws is logged by the implementation and changes nothing.

### 3.6 `InboxMetrics` (SPI, no-op default)

Modelled on Tandem's `TandemMetrics`: every method `default` and empty, a `NOOP` constant, and
`isEnabled()` (default `false`) so the core skips the timing work when nothing listens.

```java
public interface InboxMetrics {
    InboxMetrics NOOP = new InboxMetrics() { };
    default boolean isEnabled() { return false; }
    default void applied(String consumer, String source) { }
    default void duplicate(String consumer, String source) { }
    default void orderViolation(String consumer, String source) { }
    default void handlerFailed(String consumer, String source, String exceptionClass) { }
    default void unrecordedSkip(String consumer, String source) { }
    default void handleLatency(String consumer, String source, Duration latency) { }
    default void endToEndLatency(String consumer, String source, Duration latency) { }
}
```

- The names of [HLD-observability §1](HLD-observability.md#1-metrics) are bound by the adapter
  (increment 4), not here.
- `exceptionClass` is the fully qualified class name of the exception, or `none` when the transaction
  ended without committing and no exception passed through the inbox (§5.2).
- `stuck.age_seconds` and `skipped` are added as default methods with increments 4 and 3. The span
  recorder port (`InboxSpanRecorder`) comes with increment 4: increment 1 has no tracing.

## 4. Exceptions

All unchecked, in `core`.

| Exception | Extends | Thrown when |
|---|---|---|
| `InboxException` | `RuntimeException` | Base of the others. |
| `InboxHandlerException` | `InboxException` | The handler threw a checked exception: it is the cause. |
| `OrderViolationException` | `InboxException` | An ordering violation under the `FAIL` policy. Carries the event's identity and the `Mark` found. |
| `EnvelopeException` | `InboxException` | A reader cannot read a delivery. Names the missing or malformed attribute, never a header value. |
| `MarkStoreException` | `InboxException` | A store failed. The cause is the store's own exception (`SQLException` on JDBC), so the caller can read its SQL state. |

No transaction at `apply` is an `IllegalStateException`, thrown by `requireActive()`: a programming
error, not a failed attempt. The handler's unchecked exceptions and `Error`s reach the caller
unchanged ([HLD §4.1](HLD.md#41-the-api)).

## 5. `MarkInbox`

The implementation of `Inbox`, public and final, built by its builder:

```java
Inbox inbox = MarkInbox.builder("billing", markStore, transactionContext)
        .window(8)                                         // default 8, at least 1
        .orderViolationPolicy(OrderViolationPolicy.DISCARD) // default DISCARD
        .metrics(InboxMetrics.NOOP)                        // default NOOP
        .build();
```

The consumer name is bounded like the other keys (§2).

### 5.1 `apply`

The steps of [HLD §5.2](HLD.md#52-what-apply-does), in this order:

1. `requireActive()`. Then, when the event has a position, the check of §5.4 for its partition.
2. `advance(consumer, event, window)`.
3. Not advanced: `Diagnosis.classify(event, found)` (§5.3).
   - Redelivery or republish: log at `DEBUG`, `duplicate`, watch the completion, return `DUPLICATE`.
   - Ordering violation: log at `ERROR`, `orderViolation`. Under `DISCARD`: watch the completion,
     return `ORDER_VIOLATION`. Under `FAIL`: `setRollbackOnly()`, remember the record as held (§5.4),
     throw `OrderViolationException`.
4. Advanced: run the handler. On any `Throwable`: `setRollbackOnly()`, remember the record as failed,
   `handlerFailed` with the exception's class, log at `WARN`, rethrow (a checked exception wrapped in
   `InboxHandlerException`).
5. Watch the completion, return `APPLIED`.

A `MarkStoreException` from steps 1 or 2 is handled as step 4 handles a handler failure: rollback
only, remembered, counted, rethrown. Every attempt that ends in an exception is therefore counted once,
at the point it fails.

### 5.2 Watching the completion

`afterCompletion` is registered on every `apply` that returns normally, whatever the outcome:

- Committed: the failure memory of the record's partition is cleared if it holds this record. For
  `APPLIED`, also `applied`, `handleLatency` (from the start of `apply`) and, when the event has a
  `time`, `endToEndLatency`.
- Not committed: the attempt failed after `apply` returned (a later event of the same transaction, a
  flush, the commit). Remember the record as failed and `handlerFailed` with `none`.

### 5.3 `Diagnosis`

A pure function of the event and the row found, tested without a database:

| Condition, in order | Classification | Outcome |
|---|---|---|
| Both positions present, same partition, event offset `<=` stored offset | Redelivery | `DUPLICATE` |
| `found.recentIds` or `found.skippedIds` contains the event id | Republish | `DUPLICATE` |
| Otherwise | Ordering violation | `ORDER_VIOLATION` |

This is [HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer) with "a new offset" read as anything
but the first row: another partition, or no position on either side.

### 5.4 `FailureMemory`: unrecorded skips

[HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips), in memory, per `MarkInbox`:

- At most one entry per `(stream, partition)`: the record's `MarkKey`, id, offset, kind (`FAILED` or
  `HELD`), the time of its first failure and its attempt count. A concurrent map; lost on restart.
- **Remember**: a record with no position is not remembered. An entry at the same offset is updated
  (kind, attempts + 1); an entry at a lower offset is kept; otherwise the record replaces the entry.
  Keeping the lowest offset makes a transaction of several records remember the one the transport
  will redeliver first. ([Why](background.md#202-why-the-failure-memory-keeps-the-lowest-offset))
- **Check**, at step 1, against the entry of the event's partition:

| Event offset vs entry | Action |
|---|---|
| Equal | A retry: keep the entry, its attempt count numbers the next `WARN`. |
| Lower | A rewind: drop the entry, report nothing. |
| Higher, entry `FAILED` | `find` its mark. Absent, or `mark < id` with `id` not in `skippedIds`: an unrecorded skip. Drop the entry. |
| Higher, entry `HELD` | `find` its mark. `id` in `recentIds` (a recorded skip) or `mark < id` (a reset): nothing. Otherwise an unrecorded skip. Drop the entry. |

- An unrecorded skip: `unrecordedSkip`, log at `WARN` with the structural ids of the skipped record.
- **Release**, when the instance loses the partition (`Inbox.released`): the entry stays and is marked
  released, and the partition is reported as no longer stuck
  ([LLD-observability §2.3](LLD-observability.md#23-the-stuck-gauge)). The checks above do not change.
  - The next failure or hold on that partition clears the mark and reports the partition stuck again. The same
    record still failing after the partition came back keeps its age, whoever owned the partition in between.
    A later record that fails before the entry's mark could be read is reported since now: another instance
    may have applied the remembered one.
  - An entry that leaves while released is not reported a second time.
  - A release can come from another thread while a record is in progress. An entry is therefore dropped by the
    record it remembers, released or not, and `stuck` and `unstuck` are called while the entry is locked, so
    that they arrive in the order of the changes.
  - The entry is not dropped: with an eager assignor every rebalance takes all the partitions from every
    instance, and most come back. A dropped entry would start the age again at each one, and a poison event
    that itself causes rebalances would never grow old enough to raise an alert.
- Detection is per partition and remembers one record: when a transaction of several records is
  skipped whole, only the earliest is reported.

## 6. Envelope readers

In `core.envelope`, public and final, stateless.

### 6.1 `CloudEventsReader`

The Kafka binary binding of [HLD §2](HLD.md#2-event-identity), the prefix `ce_`:

| Attribute | Header | Missing or malformed |
|---|---|---|
| `source` | `ce_source` | `EnvelopeException` |
| `id` | `ce_id`, `Long.parseLong` | `EnvelopeException` |
| `aggregateId` | `ce_subject` | `EnvelopeException` |
| `time` | `ce_time`, RFC 3339 (`OffsetDateTime.parse`) | Ignored: `time` is `null` |
| `traceHeaders` | `traceparent`, `tracestate`, `correlation-id` | Left out |

Constructor `new CloudEventsReader()`. The AMQP binding (`cloudEvents_`) is added with the RabbitMQ transport.
The other `ce_` attributes are ignored (tolerant reader).

### 6.2 `TandemRawReader`

Tandem's raw passthrough envelope: `id` from the `tandem-id` header, `aggregateId` from the record key,
`source` from the constructor (`new TandemRawReader(String source)`, bounded), the trace headers as
above, no `time`. A missing key or `tandem-id`, or an id that is not a `long`, is an
`EnvelopeException`.

A `ConsumerRecord` key that is not text is out of reach of this reader
([LLD-kafka §1](LLD-kafka.md#1-kafkadelivery)).

## 7. Logs

Through `System.Logger`, logger `com.codingful.tandem.inbox.core`, structural ids only
([HLD-observability §2](HLD-observability.md#2-logs)): consumer, `ce_source`, `ce_id`, `ce_subject`,
stream, partition, offset, the mark found, the classification, the attempt number when known, the
exception class. Messages are not frozen.

| Event | Level |
|---|---|
| Duplicate (redelivery or republish) | `DEBUG` |
| Handler or store failure | `WARN`, with the attempt number from §5.4 when the record has a position |
| Ordering violation, either policy | `ERROR` |
| Unrecorded skip | `WARN` |

## 8. Tests

JUnit and AssertJ, no mocks, no database: the collaborators are `InMemoryMarkStore`,
`InMemoryTransactions` and `RecordingMetrics` of [LLD-test](LLD-test.md).

| Class | Covers |
|---|---|
| `DiagnosisTest` | Every row of §5.3, both positions absent, one absent, another partition, the offset equal and above. |
| `MarkInboxTest` | Each outcome of §5.1 and what it writes; no transaction fails before the store is touched; checked, unchecked and `Error` from the handler, each marking rollback only; the `FAIL` policy; metrics only on commit; a failure at commit counted once, a handler failure counted once. |
| `FailureMemoryTest` | Every row of §5.4 through `MarkInbox`: a framework skip reported, a recorded skip and a reset not reported, a rewind not reported, a record with no position never remembered, the lowest offset kept across a transaction of several records; an unrecorded skip still reported after a release. |
| `CloudEventsReaderTest`, `TandemRawReaderTest` | Each row of §6, and `EnvelopeReaderContract` ([LLD-test §4](LLD-test.md#4-envelopereadercontract)). |
| Value tests | The bounds of §2, the invariant of `Advance`. |

## 9. Increment 1 as a whole

What [HLD §6](HLD.md#6-increments) asks of the increment beyond the four module LLDs:

- **Build**: the module `tandem-inbox-test` under `libs/`; the javadoc jar of every module that has a
  public type, with a javadoc error failing `check`; Liquibase on a build-only configuration of
  `tandem-inbox-jdbc` ([LLD-jdbc §7](LLD-jdbc.md#7-schema)); the PostgreSQL image an input of every
  `Test` task ([LLD-test §6](LLD-test.md#6-tandeminboxtestcontainer)).
- **User guide**: `guide/` with MkDocs Material and the build rules of
  [HLD-documentation §2](HLD-documentation.md#2-user-guide), and its chapters of increment 1: getting
  started with plain Java, the prerequisites, the handler contract, errors, poison events and
  unrecorded skips.
- **Benchmark scenario**: the module `tandem-inbox-benchmark` belongs to increment 5. Increment 1 ships
  no harness; its scenarios are the rows of [HLD-benchmark §2](HLD-benchmark.md#2-the-inbox-alone) on
  the inline mode, run first with increment 5. To confirm.
- **Order of work**: core with its tests on the in-memory collaborators, then `tandem-inbox-test`, then
  the store and the schema with the concurrency tests moved onto it, then the Kafka mapping and the end
  to end test, then the guide.

## 11. Open questions

- The memory of §5.4 and the diagnosis of §5.3 key the partition by stream. A consumer that maps two
  physical topics to one stream (a mirror read beside the original, for instance) can compare the
  offsets of different topics: a violation then passes for a redelivery, a loss of signal, not of
  events. A topic in `Position` would remove it, at the price of a column in the mark.

## 12. Operations (increment 3)

[HLD-recovery §2](HLD-recovery.md#2-operations) as a Java API: the first layer of
[HLD-recovery §3](HLD-recovery.md#3-layers). The store reports and the core decides, as for `apply`: the
core holds the provided `InboxAdmin` and its implementation, the store holds the writes behind an SPI
of its own ([HLD §5.1](HLD.md#51-ports)). The reasoning is in
[background.md §23](background.md#23-the-low-level-design-of-increment-3).

### 12.1 Values

In `core`, validated in their compact constructors as §2 states:

```java
public record MarkSelector(String consumer, String source, String stream, String aggregateId) {
    public static MarkSelector aggregate(String consumer, MarkKey key) { ... }
    public static MarkSelector source(String consumer, String source) { ... }
    public static MarkSelector stream(String consumer, String source, String stream) { ... }
    public boolean isAggregate() { ... }
}

public record Audit(String operator, String reason) { }
```

| Type | Rules |
|---|---|
| `MarkSelector` | One aggregate `(consumer, source, stream, aggregate)`, or a bulk selector `(consumer, source)` optionally narrowed to a stream. `consumer` and `source` bounded; `stream` and `aggregateId` bounded or `null`; an aggregate without a stream is refused. |
| `Audit` | Who performs an operation and why, written in the operation's record. `operator` bounded; `reason` not blank, at most 1000 code points. |

`Mark.recentIds` may be empty: a reset that lowers the mark below every recent id removes them all.
An empty window classifies every id at or below the mark as an ordering violation, which is what an
event at a new offset below a reset mark is ([HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer)).

### 12.2 `InboxAdmin` (provided)

```java
public interface InboxAdmin {
    Optional<Mark> mark(String consumer, MarkKey key);
    Mark skip(String consumer, MarkKey key, long id, Audit audit);
    long reset(MarkSelector selector, long fromId, Audit audit);
    long resetDryRun(MarkSelector selector, long fromId);
    long deleteMarks(String consumer, Audit audit);
    long deleteMarksDryRun(String consumer);
}
```

Every method runs in the caller's transaction, as `apply` does ([HLD §4.1](HLD.md#41-the-api)): with
no transaction it throws `IllegalStateException` before touching the store.

| Method | Effect | Returns |
|---|---|---|
| `mark` | Reads the mark, its last ids, its skipped ids and its position. | The mark, empty when none. |
| `skip` | Puts `id` first among the recent ids unless it is already there, keeping the newest `window`; when `id` is above the mark, adds it to the skipped ids; drops the skipped ids at or below the mark. Leaves the mark and the position. With no mark, inserts one with no position, at the starting value: 0 when `id` is above 0, else `id - 1` (`Long.MIN_VALUE` stays itself). Records the operation. | The mark after the skip. |
| `reset` | Changes every selected mark that is above `fromId - 1` or has a skipped id above it: lowers the mark to `fromId - 1` when above it, clearing its position; removes from the recent and the skipped ids those above `fromId - 1`. Never raises a mark. Records the operation, also when it changes nothing. | How many marks it changed. |
| `resetDryRun` | Writes nothing. | How many marks `reset` would change. |
| `deleteMarks` | Removes every mark of the consumer name. Records the operation. | How many marks it removed. |
| `deleteMarksDryRun` | Writes nothing. | How many marks `deleteMarks` would remove. |

- The starting value stands for "nothing applied": Tandem's ids start at 1, and `InboxEvent.id` may be any
  `long` ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark), with its limit). `Long.MIN_VALUE` has no
  value below it: its skip inserts the mark at that id, with no skipped id, and the mark refuses it.
- `fromId` is the first id to apply again: `Long.MIN_VALUE` is refused, since no mark can sit below it.
- Each operation is logged at `INFO` with the consumer, the selector or key, the ids, the count, the
  operator and the reason ([HLD-observability §2](HLD-observability.md#2-logs)); a dry run at `DEBUG`.
- A failure of the store marks the transaction rollback only and propagates, as in `apply`.
- Thread safe. Reprocessing runs with the consumer stopped
  ([HLD-recovery §2](HLD-recovery.md#2-operations)): the API does not check it, the guide's runbook
  says it.

### 12.3 `MarkAdminStore` (SPI)

The store side of the operations, in `core.port`, beside `MarkStore`:

```java
public interface MarkAdminStore {
    Optional<Mark> find(String consumer, MarkKey key);
    Mark skip(String consumer, MarkKey key, long id, int window, Audit audit);
    long reset(MarkSelector selector, long mark, Audit audit);
    long countAbove(MarkSelector selector, long mark);
    long delete(String consumer, Audit audit);
    long count(String consumer);
}
```

- `skip`, `reset` and `delete` make the writes of §12.2, `reset` taking the new mark rather than
  `fromId`, and each records its operation in the same transaction
  ([HLD-data-model §3](HLD-data-model.md#3-tandem_inbox_operation)). `skip` and a `reset` of one aggregate
  lock the row before reading it, so the marks before and after that they record are the ones
  replaced.
- `countAbove` and `count` are the dry runs: `countAbove` counts the marks a reset would change, those with
  the mark or a skipped id above the value.
- Works in the caller's transaction, never commits; a failure is a `MarkStoreException`; with no
  transaction an `IllegalStateException`. As for `MarkStore`.
- An adapter proves it with `MarkAdminStoreContract` ([LLD-test §9](LLD-test.md#9-markadminstorecontract)).

### 12.4 `MarkAdmin`

The implementation of `InboxAdmin`, public and final:

```java
InboxAdmin admin = MarkAdmin.builder(markAdminStore, transactionContext)
        .window(8)                    // default 8, the inbox's: the recent ids a skip keeps
        .metrics(InboxMetrics.NOOP)   // default NOOP
        .build();
```

- `requireActive()`, then the validation of the arguments, then the store, then the log; `skip`
  also calls `skipped(consumer, source)` on the metrics once the transaction has committed.
- `InboxMetrics` gains `default void skipped(String consumer, String source)`: an event skipped by an
  operator ([HLD-observability §1](HLD-observability.md#1-metrics)). Counted on commit,
  through `afterCompletion`, as the counters of the events are: a skip rolled back with its caller's
  transaction is not counted.

### 12.5 How the operations keep the diagnosis right

The operations write what the diagnosis and the failure memory read.

| After | The retried or rewound record | Why |
|---|---|---|
| A skip of a failed record | `DUPLICATE`, never reported | Its id is among the skipped ids: refused by the conditional write (§3.4), a republish for §5.3, a recorded skip for §5.4. |
| A skip of a record held by `FAIL` | `DUPLICATE`, never reported | Its id is in the window, by the skip. |
| A skip, then the mark past the skipped id | As an applied event read again: a redelivery or, within the window, a republish; past the window at a new offset, `ORDER_VIOLATION` | Its id is no longer among the skipped ids, so §5.3 has only the position and the window. |
| A skip of a foreign record, whose id is above the producer's | `DUPLICATE`; the producer's later events `APPLIED` | The mark stays at the last id applied; the skipped id is refused on its own, also once it has left the window. |
| A reset, then the offsets moved back | `APPLIED` for every id from `fromId` on | The mark is below them; no id above it stays in the window or among the skipped ids. |
| A reset, a record held by `FAIL` passed by its partition | Not reported | Its mark is now below its id (§5.4). |

### 12.6 Tests

| Class | Covers |
|---|---|
| `MarkAdminTest` | Each row of §12.2 on `InMemoryMarkStore`: no transaction refused before the store; the validation of the arguments; the store failure marking rollback only; `skipped` counted on a skip only; the dry runs writing nothing. Each row of §12.5 through `MarkInbox` on the same store. |
| Value tests | The bounds of `MarkSelector` and `Audit`; an empty window accepted by `Mark`; the skipped ids at or below the mark dropped by `Mark`. |
