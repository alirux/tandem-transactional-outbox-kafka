# Tandem Inbox: `tandem-inbox-jdbc` LLD

**Version:** 0.1 (draft)  
**Module:** `tandem-inbox-jdbc` · package `com.codingful.tandem.inbox.jdbc`  
**Depends on:** `tandem-inbox-core` and `java.sql`. The JDBC driver is the application's.  
**Increment:** 1 (PostgreSQL); MySQL with increment 7 ([LLD-mysql](LLD-mysql.md)), operations with increment 3  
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
| `MarkEngine` | Package private interface | What differs from one database to another: the schema check and one method per operation of the two stores. The stores check the arguments, map the exceptions and decide what is recorded; no SQL and no `ResultSet` crosses it. |
| `PostgresEngine` | Package private, implements `MarkEngine` through `SqlEngine` | The statements of §4 and §10 on PostgreSQL, the engine of every store unless the database is MySQL ([LLD-mysql §2](LLD-mysql.md#2-the-engine)). |
| `PostgresStatements`, `SharedStatements` | Package private | The SQL of §4 and §10, as constants; in the second, what is the same on every database. |
| `JdbcMarkAdminStore` | Public final class, implements `MarkAdminStore` | The operations on PostgreSQL (§10), increment 3. |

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
  from `tandem_inbox_meta` (§4.4) in the caller's transaction, once. A missing table, one the
  database user may not read (SQL state class 42) or a version below the one needed is an
  `IllegalStateException` naming the version needed, and the one found if any, before any write. Any other
  `SQLException` says nothing about the schema: it is a `MarkStoreException`, and the next use checks again.
  ([Why](background.md#205-why-the-schema-is-checked-on-first-use))
- Thread safe; one instance serves every consumer name on its database.
- **The guarded form** of [HLD-data-model §5](HLD-data-model.md#5-open-questions) exists only behind a
  package private constructor, for the tests and, later, the benchmark that chooses between the two.
  The public constructor always builds the plain form, confirmed by the benchmark of the first release
  ([LLD-benchmark](LLD-benchmark.md), `I3`).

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
   AND (excluded.mark = ANY(m.skipped_ids)) IS NOT TRUE
RETURNING mark
```

`IS NOT TRUE` because the comparison with a `NULL` array is `NULL`, and an aggregate with no skipped id is
the normal case.

Parameters: consumer, source, stream, aggregate id, id, id, partition (`NULL` as `INTEGER` when
absent), offset (`NULL` as `BIGINT`), window.

### 4.2 The conditional write (guarded form, not the default)

```sql
WITH cur AS (
  SELECT mark, skipped_ids FROM tandem_inbox_mark
   WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?),
up AS (
  INSERT INTO tandem_inbox_mark AS m
    (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at)
  SELECT ?, ?, ?, ?, ?, ARRAY[?]::bigint[], ?, ?, now()
   WHERE NOT EXISTS (SELECT 1 FROM cur WHERE mark >= ? OR ? = ANY(skipped_ids))
  ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE
     SET mark = excluded.mark,
         recent_ids = (excluded.recent_ids || m.recent_ids)[1:?],
         last_partition = excluded.last_partition,
         last_offset = excluded.last_offset,
         updated_at = now()
   WHERE m.mark < excluded.mark
     AND (excluded.mark = ANY(m.skipped_ids)) IS NOT TRUE
  RETURNING mark)
SELECT mark FROM up
```

A duplicate takes no lock under this form, so its read (§4.3) is not under a lock either.

### 4.3 The read

```sql
SELECT mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at FROM tandem_inbox_mark
 WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?
```

`recent_ids` and `skipped_ids` through `java.sql.Array` as `Long[]`, a `NULL` `skipped_ids` as an empty list (`Mark` drops the ids the mark has passed); `updated_at` as `OffsetDateTime`, then `Instant`.

### 4.4 The schema version

```sql
SELECT value FROM tandem_inbox_meta WHERE key = 'schema_version'
```

The version this release needs: 3 (§10.6).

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
| `ConditionalWriteConcurrencyIT` | The interleavings of [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark), now through `JdbcMarkStore` on two connections, each driven by a `ConnectionSource` fixed to one connection. The duplicate is reported from the row it locked. The update followed by an insert, kept as the counterexample, keeps its own SQL in the test class; the skip and the reset go through `JdbcMarkAdminStore` (§10). |
| `ConditionalWriteLoadIT` | Many clients on few aggregates, on both forms (§4.1, §4.2) through the package private constructor: no effect twice, effects in id order, each mark the highest id applied, each window the last ids applied. |
| `JdbcTransactionsIT` | Each step of §5: commit, rollback on an exception, rollback only, a commit that fails (a deferred constraint), the callbacks with `true` and `false`, no nesting, nothing bound after the unit of work. |
| `SchemaIT` | The baseline applies to an empty database; the store refuses a database without the tables and one whose version is below the one it needs. |

One more test runs outside this suite: `schemaCompatTest`, the previous release on the current schema
([LLD-release §3.1](LLD-release.md#31-schema-compatibility-test)).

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
  fails `check` when the committed baseline drifts from it. Both also cover the MySQL schema
  ([LLD-mysql §6](LLD-mysql.md#6-schema)).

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

## 10. Operations (increment 3)

`JdbcMarkAdminStore` implements `MarkAdminStore` ([LLD-core §12.3](LLD-core.md#123-markadminstore-spi))
on PostgreSQL, through a `ConnectionSource` as `JdbcMarkStore` does:

```java
MarkAdminStore adminStore = new JdbcMarkAdminStore(connectionSource);
InboxAdmin admin = MarkAdmin.builder(adminStore, transactions).build();
```

- Same rules as §3: the caller's connection, never a commit, every `SQLException` a
  `MarkStoreException`, the schema checked on first use (the check is shared by both stores).
- Thread safe; one instance serves every consumer name of its database.

### 10.1 Skip

1. The read of §4.3 with `FOR UPDATE`: the mark before, locked when the row exists.
2. One upsert, which also covers an aggregate with no mark yet:

```sql
INSERT INTO tandem_inbox_mark AS m
  (consumer, source, stream, aggregate_id, mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at)
VALUES (?, ?, ?, ?, ?, ARRAY[?]::bigint[], CASE WHEN ? > ? THEN ARRAY[?]::bigint[] END, NULL, NULL, now())
ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE
   SET recent_ids = CASE WHEN excluded.recent_ids[1] = ANY(m.recent_ids) THEN m.recent_ids
                         ELSE (excluded.recent_ids || m.recent_ids)[1:?] END,
       skipped_ids = NULLIF(ARRAY(SELECT DISTINCT x FROM unnest(m.skipped_ids || excluded.recent_ids) x
                                   WHERE x > m.mark ORDER BY x), '{}'),
       updated_at = now()
RETURNING mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at
```

   The skipped id is read from `excluded.recent_ids`, which holds it alone: the row proposed for insertion has
   the starting value as its mark. Parameters: consumer, source, stream, aggregate id, starting value, id, id,
   starting value, id, window. The store computes the starting value ([LLD-core §12.2](LLD-core.md#122-inboxadmin-provided)).

3. The record of §10.3, kind `SKIP`, with the marks before (`NULL` when there was none) and after: equal
   when there was one, since a skip leaves it. A skip that waits for the insert of the aggregate's first event
   records no mark before, since step 1 found no row to lock, and that event's mark after.

### 10.2 Reset and delete

The reset is one update, its `WHERE` built from the selector's shape (three constants: aggregate,
stream, source):

```sql
UPDATE tandem_inbox_mark
   SET mark = LEAST(mark, ?),
       recent_ids = ARRAY(SELECT x FROM unnest(recent_ids) WITH ORDINALITY u(x, o) WHERE x <= ? ORDER BY o),
       skipped_ids = NULLIF(ARRAY(SELECT x FROM unnest(skipped_ids) x WHERE x <= ? ORDER BY x), '{}'),
       last_partition = CASE WHEN mark > ? THEN NULL ELSE last_partition END,
       last_offset = CASE WHEN mark > ? THEN NULL ELSE last_offset END,
       updated_at = now()
 WHERE consumer = ? AND source = ? [AND stream = ? [AND aggregate_id = ?]]
   AND (mark > ? OR ? < ANY(skipped_ids))
```

Every parameter of the `SET` and of the last line is the new mark, `fromId - 1`.

- For one aggregate, the read of §4.3 with `FOR UPDATE` comes first, for the mark before.
- The dry run is `SELECT count(*)` with the same `WHERE`.
- The delete is `DELETE FROM tandem_inbox_mark WHERE consumer = ?`; its dry run counts the same rows.
- Each records its operation (§10.3): kind `RESET` with `fromId`, `fromId - 1` as the mark after and the
  count; for one aggregate the mark before, and as the mark after the one the row has, which stays below
  `fromId - 1` when the reset only undid skips; kind `DELETE` with the count.

### 10.3 The operation record

```sql
INSERT INTO tandem_inbox_operation
  (kind, consumer, source, stream, aggregate_id, event_id, mark_before, mark_after, marks_changed, operator, reason)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
```

### 10.4 Schema version 2

A new changeset file, `v2-operation.sql`, included after the baseline; `v1-baseline.sql` is not
touched. It creates the table of [HLD-data-model §3](HLD-data-model.md#3-tandem_inbox_operation) and
raises `schema_version` to `2`:

```sql
CREATE TABLE tandem_inbox_operation (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind          VARCHAR(16)  NOT NULL,   -- SKIP, RESET, DELETE
    consumer      VARCHAR(255) NOT NULL,
    source        VARCHAR(255),            -- NULL for DELETE
    stream        VARCHAR(255),            -- NULL when the selector names none
    aggregate_id  VARCHAR(255),            -- NULL for a bulk operation
    event_id      BIGINT,                  -- SKIP: the skipped id; RESET: the first id to apply again
    mark_before   BIGINT,                  -- one aggregate only; NULL when it had no mark
    mark_after    BIGINT,                  -- SKIP, RESET: the mark after
    marks_changed BIGINT       NOT NULL,
    operator      VARCHAR(255) NOT NULL,
    reason        TEXT         NOT NULL,
    performed_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
UPDATE tandem_inbox_meta SET value = '2', updated_at = now() WHERE key = 'schema_version';
```

- No index beyond the primary key and no retention: the table grows by one row per operation
  ([HLD-data-model §5](HLD-data-model.md#5-open-questions)).
- Both stores need the same version (§4.4): one number, checked at startup on Spring, so an
  application that upgrades without the migration fails when it starts, not when an operator needs the
  operations during an incident.

### 10.5 Tests

| Class | Covers |
|---|---|
| `JdbcMarkAdminStoreContractIT` | `MarkAdminStoreContract` ([LLD-test §9](LLD-test.md#9-markadminstorecontract)) on `JdbcMarkAdminStore` and `JdbcTransactions`. |
| `OperationRecordIT` | The row of §10.3 for each kind and selector, written in the operation's transaction and gone with its rollback. |
| `ConditionalWriteConcurrencyIT` | The skip and the reset through the store; a skip that waits for an advance holding the row lock, then applies to the row that advance left; an advance of the same id that waits for a skip, then does not advance. With no row yet: an advance of a lower id that waits for a skip, then advances and keeps the skipped id; an advance of the skipped id that waits for a skip rolled back, then advances; a skip that waits for the first advance, then leaves its mark and adds the id. |
| `SkippedIdsColumnIT` | The column itself, read with SQL, since `Mark` hides the ids the mark has passed: an advance leaves it as it is; the next skip above the mark removes the passed ids and keeps the others; a skip below the mark, with only passed ids left, and a reset that removes every id set it to `NULL`. |
| `SchemaIT` | The baseline at version 3; a database at version 1 or 2 refused by both stores. |

### 10.6 Schema version 3

A new changeset file, `v3-skipped-ids.sql`, included after `v2-operation.sql`, which is not touched:

```sql
ALTER TABLE tandem_inbox_mark ADD COLUMN skipped_ids BIGINT[];
UPDATE tandem_inbox_meta SET value = '3', updated_at = now() WHERE key = 'schema_version';
```

- A nullable column with no default: the table is not rewritten, and the lock is held for an instant.
- Both stores need version 3: the conditional write and the read name the column. The comment of
  the changeset says what `mark`, `recent_ids` and `skipped_ids` hold from this version on, since the comments of
  v1 cannot change ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)).
