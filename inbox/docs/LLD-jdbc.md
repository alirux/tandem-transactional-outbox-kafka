# Tandem Inbox: `tandem-inbox-jdbc` LLD

**Version:** 0.1 (draft)  
**Module:** `tandem-inbox-jdbc` · package `com.codingful.tandem.inbox.jdbc`  
**Depends on:** `tandem-inbox-core` and `java.sql`. The JDBC driver is the application's.  
**Increment:** 1 (PostgreSQL); dialects with increment 7, operations with increment 3  
**Implements:** [HLD §5.1](HLD.md#51-ports), [HLD-data-model](HLD-data-model.md),
[HLD-stores §3](HLD-stores.md#3-supported-stores)

Decisions only; the reasoning is in [background.md §20](background.md#20-the-low-level-design-of-increment-1).
The other modules of increment 1: [LLD-core](LLD-core.md), [LLD-kafka](LLD-kafka.md), [LLD-test](LLD-test.md).

## 1. Types

| Type | Kind | Content |
|---|---|---|
| `ConnectionSource` | SPI | How the store reaches the connection of the caller's transaction (§2). |
| `JdbcMarkStore` | Public final class, implements `MarkStore` | The conditional write and the read of the mark on PostgreSQL (§3, §4). |
| `JdbcTransactions` | Public final class, implements `TransactionContext` and `ConnectionSource` | Plain JDBC transactions bound to the thread (§5). |
| `TransactionRolledBackException` | Public, extends `InboxException` | A unit of work of `JdbcTransactions` ended rolled back although it returned normally (§5). |
| `PostgresStatements` | Package private | The SQL of §4, as constants. |

Logger `com.codingful.tandem.inbox.jdbc`, through `System.Logger`.

## 2. `ConnectionSource`

```java
public interface ConnectionSource {
    <T> T withConnection(SqlWork<T> work) throws SQLException;

    @FunctionalInterface
    interface SqlWork<T> { T run(Connection connection) throws SQLException; }
}
```

- Runs `work` on the connection of the transaction current on the calling thread, then releases it as
  its framework requires (`JdbcTransactions` keeps it open; Spring's `DataSourceUtils` releases it, in
  increment 2). The store never closes the connection, never commits, never changes its auto commit.
- No current transaction: `IllegalStateException`.

## 3. `JdbcMarkStore`

```java
MarkStore store = new JdbcMarkStore(connectionSource);
```

- `advance`: the plain upsert of §4.1 with `RETURNING`. A row returned: `ADVANCED`. No row: the read of
  §4.3 on the same connection, which returns the row the upsert locked: `notAdvanced(row)`. A missing row
  there cannot happen and is a `MarkStoreException`.
- `find`: the read of §4.3.
- Every `SQLException` becomes a `MarkStoreException` with it as the cause.
- **Schema check on first use.** The first `advance` or `find` of an instance reads `schema_version`
  from `tandem_inbox_meta` (§4.4) in the caller's transaction, once. A missing table or a version below
  1 is an `IllegalStateException` naming the version found and the one needed, before any write.
  ([Why](background.md#205-why-the-schema-is-checked-on-first-use))
- Thread safe; one instance serves every consumer name on its database.
- **The guarded form** of [HLD-data-model §5](HLD-data-model.md#5-open-questions) exists only behind a
  package private constructor, for the tests and, later, the benchmark that chooses between the two.
  The public constructor always builds the plain form, the current decision.

## 4. SQL

PostgreSQL 14 and later. The statements are those verified by the concurrency tests before this LLD,
with the consumer, source, stream and window bound as parameters instead of fixed.

### 4.1 The conditional write (plain form)

```sql
INSERT INTO tandem_inbox_mark AS m
  (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at)
VALUES (?, ?, ?, ?, ?, ARRAY[?]::bigint[], ?, ?, now())
ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE
   SET mark = excluded.mark,
       recent_ids = (excluded.recent_ids || m.recent_ids)[1:?],
       last_partition = excluded.last_partition,
       last_offset = excluded.last_offset,
       updated_at = now()
 WHERE m.mark < excluded.mark
RETURNING mark
```

Parameters: consumer, source, stream, aggregate id, id, id, partition (`NULL` as `INTEGER` when
absent), offset (`NULL` as `BIGINT`), window.

### 4.2 The conditional write (guarded form, not the default)

```sql
WITH cur AS (
  SELECT mark FROM tandem_inbox_mark
   WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?),
up AS (
  INSERT INTO tandem_inbox_mark AS m
    (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at)
  SELECT ?, ?, ?, ?, ?, ARRAY[?]::bigint[], ?, ?, now()
   WHERE NOT EXISTS (SELECT 1 FROM cur WHERE mark >= ?)
  ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE
     SET mark = excluded.mark,
         recent_ids = (excluded.recent_ids || m.recent_ids)[1:?],
         last_partition = excluded.last_partition,
         last_offset = excluded.last_offset,
         updated_at = now()
   WHERE m.mark < excluded.mark
  RETURNING mark)
SELECT mark FROM up
```

A duplicate takes no lock under this form, so its read (§4.3) is not under a lock either.

### 4.3 The read

```sql
SELECT mark, recent_ids, last_partition, last_offset, updated_at FROM tandem_inbox_mark
 WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?
```

`recent_ids` through `java.sql.Array` as `Long[]`; `updated_at` as `OffsetDateTime`, then `Instant`.

### 4.4 The schema version

```sql
SELECT value FROM tandem_inbox_meta WHERE key = 'schema_version'
```

The version this release needs: 1.

## 5. `JdbcTransactions`

The plain tier's transactions ([HLD §5.1](HLD.md#51-ports)): the `TransactionContext` and the
`ConnectionSource` of an application without a framework.

```java
JdbcTransactions transactions = new JdbcTransactions(dataSource);

transactions.run(connection -> { ... });                 // void
T result = transactions.call(connection -> { ... });     // returns a value
```

`run` takes a `JdbcTransactions.Work` (`void run(Connection) throws SQLException`), `call` a
`ConnectionSource.SqlWork<T>`. Both declare `throws SQLException`, and the work may throw
`SQLException` or any unchecked exception.

1. Fails with `IllegalStateException` if a transaction is already bound to the thread: no nesting.
2. Takes a connection from the `DataSource`, sets auto commit off, binds it to the thread.
3. Runs the work with that connection.
4. The work threw: roll back, then rethrow it unchanged.
5. The work returned but `setRollbackOnly()` was called: roll back, then throw
   `TransactionRolledBackException`.
6. Otherwise commit. A failure of the commit is rethrown as the `SQLException` it is.
7. Runs the `afterCompletion` callbacks in registration order with `true` only after a successful
   commit; a callback that throws is logged at `WARN` and the next one still runs.
8. Unbinds and closes the connection, whatever happened.

- The isolation level is the `DataSource`'s. READ COMMITTED is the expected one; above it, a race on a
  mark ends in a serialization failure (`40001`) that the caller retries
  ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)).
- `requireActive()` and `withConnection` outside a unit of work: `IllegalStateException`.

## 6. Tests

All `@Tag("integration")`, on the PostgreSQL container of `TandemInboxTestContainer`
([LLD-test §6](LLD-test.md#6-tandeminboxtestcontainer)), with the baseline of §7 applied. The suite
runs on 16 by default and on 14 and 18 through `-Ptandem.inbox.test.postgres.image`.

| Class | Covers |
|---|---|
| `JdbcMarkStoreContractIT` | `MarkStoreContract` ([LLD-test §3](LLD-test.md#3-markstorecontract)) on `JdbcMarkStore` and `JdbcTransactions`. |
| `ConditionalWriteConcurrencyIT` | The interleavings of [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark), now through `JdbcMarkStore` on two connections, each driven by a `ConnectionSource` fixed to one connection. The duplicate is reported from the row it locked. The update followed by an insert, kept as the counterexample, and the skip and reset of increment 3 keep their own SQL in the test class until `InboxAdmin` exists. |
| `ConditionalWriteLoadIT` | Many clients on few aggregates, on both forms (§4.1, §4.2) through the package private constructor: no effect twice, effects in id order, each mark the highest id applied, each window the last ids applied. |
| `JdbcTransactionsIT` | Each step of §5: commit, rollback on an exception, rollback only, a commit that fails (a deferred constraint), the callbacks with `true` and `false`, no nesting, nothing bound after the unit of work. |
| `SchemaIT` | The baseline applies to an empty database; the store refuses a database without the tables and one whose version is below the one it needs. |

`MarkSql`, the test-only holder of the statements, is removed: the statements live in
`PostgresStatements`.

## 7. Schema

Laid out as Tandem's `schema/postgres/` ([HLD-data-model §4](HLD-data-model.md#4-schema-management)):

| File | Role |
|---|---|
| `schema/postgres/changelog/db.changelog-master.xml` | Liquibase master changelog, the source of truth: one `include` per schema version. |
| `schema/postgres/changelog/v1-baseline.sql` | Liquibase formatted SQL, schema version 1. Immutable once released. |
| `schema/postgres/changelog/baseline-header.sql` | The preamble of the generated baseline, not a changeset. |
| `schema/postgres/tandem-inbox-baseline.sql` | Generated, never edited: the whole schema for an empty database. |

- `v1-baseline.sql` creates `tandem_inbox_mark` as [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)
  states it, and:

```sql
CREATE TABLE tandem_inbox_meta (
    key         TEXT         PRIMARY KEY,
    value       TEXT         NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
INSERT INTO tandem_inbox_meta (key, value) VALUES ('schema_version', '1');
```

  Each later version raises `schema_version` in its own changeset.
- Changeset ids `tandem-inbox:v1-<what>`, author `tandem-inbox`.
- The changelog files are plain SQL to any other tool, since Liquibase's directives are comments: they
  are the Flyway scripts, which an application copies into its own migrations under its own version
  numbers. No second copy is kept. ([Why](background.md#204-why-the-changelog-doubles-as-the-flyway-scripts))
- On the classpath of `tandem-inbox-jdbc`, a frozen location: `tandem/inbox/schema/postgres/changelog/`
  (the changelog, without the header) and `tandem/inbox/schema/postgres/tandem-inbox-baseline.sql`.
- Build tasks taken from Tandem's `tandem-jdbc`: `generateBaselineSql` renders the changelog offline
  with Liquibase, on a configuration of its own that never reaches a published POM; `checkBaselineSql`
  fails `check` when the committed baseline drifts from it.

## 8. Wiring without a framework

```java
JdbcTransactions transactions = new JdbcTransactions(dataSource);
Inbox inbox = MarkInbox.builder("billing", new JdbcMarkStore(transactions), transactions).build();
EnvelopeReader reader = new CloudEventsReader();

for (ConsumerRecord<String, byte[]> record : consumer.poll(timeout)) {
    InboxEvent event = reader.read(KafkaDelivery.of(record));
    transactions.run(connection -> inbox.apply(event, () -> invoices.record(connection, record.value())));
}
consumer.commitSync();
```

The guide's getting started chapter completes it: a failed record seeks its partition back to itself
and the offsets of the records before it are committed, so it is retried in place.

## 9. Open questions

- None of its own beyond [HLD-data-model §5](HLD-data-model.md#5-open-questions).
