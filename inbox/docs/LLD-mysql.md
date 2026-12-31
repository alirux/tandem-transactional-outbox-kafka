# Tandem Inbox: MySQL LLD

**Version:** 0.1. Built, and in the first release after 0.1.0.  
**Module:** `tandem-inbox-jdbc` · package `com.codingful.tandem.inbox.jdbc`  
**Depends on:** what [LLD-jdbc](LLD-jdbc.md) depends on. The JDBC driver is the application's.  
**Increment:** 7 (MySQL)  
**Implements:** [HLD-mysql](../../docs/HLD-mysql.md) §4 and §5 of the outbox's documents, called "HLD-mysql" below;
[HLD-data-model](HLD-data-model.md)

Only what differs from PostgreSQL. What is not named here is as in [LLD-jdbc](LLD-jdbc.md): `ConnectionSource`,
`JdbcTransactions`, the rules of the stores, the outcomes.

Every statement of §4 and §5 ran on MySQL 8.4.13. §10 says what was verified and what was not.

## 1. Types

| Type | Kind | Content |
|---|---|---|
| `JdbcMarkStore`, `JdbcMarkAdminStore` | Public, unchanged signatures | Resolve the engine at the first use (§2), then pass each operation to it. |
| `MarkEngine` | Package private interface | The seam of [LLD-jdbc §1](LLD-jdbc.md#1-types). The conditional write receives the store's schema check and runs it in its own order (§4.3). MySQL adds the time of the record (§5.1). |
| `SqlEngine` | Package private, abstract | The operations that both databases run the same way: the counts, the delete, the audit trail, the last write; and the reset and the summary, whose SQL differs but not the parameters and the columns. |
| `PostgresEngine` | Package private, extends `SqlEngine` | The rest, on PostgreSQL. |
| `MySqlEngine` | Package private, extends `SqlEngine` | §3 to §5. |
| `DetectedEngine` | Package private | One per store: the engine of §2 and the schema check, each once. |
| `MySqlStatements`, `SharedStatements` | Package private | The SQL of §4 and §5, as constants; in the second, what is the same on PostgreSQL. |

- The methods of `MarkEngine` take the connection and the arguments of the operation, and return the types of the core.
  No SQL text and no `ResultSet` crosses the seam: a skip is one statement on PostgreSQL and up to four here.
- `JdbcMarkAdminStore` keeps what is common: the checks of the arguments, the mapping of the exceptions, the record of
  the operation (§5.3 gives its statement).
- The guarded form of LLD-jdbc §4.2 exists on PostgreSQL only.

## 2. The engine

Read once per store instance from the connection's metadata (product name and version), which both drivers answer from
what the server told them when the connection was opened: no statement runs, so `advance` still starts with its write
(§4.3).

| Product name | Version | Engine |
|---|---|---|
| `MySQL` | contains `MariaDB` | Refused |
| `MySQL` | below 8.4 | Refused |
| `MySQL` | 8.4 | `MySqlEngine` |
| `MySQL` | above 8.4 | `MySqlEngine`, and one `WARN`: `MySQL version not verified, 8.4 is the supported one version:<found>` |
| `MariaDB` | any | Refused |
| anything else | any | `PostgresEngine`, as today |

A refusal is an `IllegalStateException` that names the product, the version found and the one needed. It is not cached,
so the next use reads the metadata again.

## 3. Keys

`source` and `stream` are `latin1` columns (HLD-mysql §5.3). Before any statement that binds one of them, in both stores,
the engine refuses with an `IllegalArgumentException` that names the field:

- a character that `windows-1252`, the charset MySQL calls `latin1`, cannot encode;
- a trailing space.

An invalid value is refused by the reads too, and not answered with "no mark": the database would fail (error 1267), and a
typing error in a selector is better reported than hidden. `tandem-inbox-admin` answers it with `400 invalid-parameter`.

A message whose `source` is refused is a failed attempt, retried in place like one whose `source` is longer than the column.

## 4. The mark

### 4.1 The conditional write

```sql
INSERT INTO tandem_inbox_mark
  (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at, write_token)
VALUES (?, ?, ?, ?, IF(LAST_INSERT_ID(1) = 1, ?, NULL), JSON_ARRAY(?), ?, ?, UTC_TIMESTAMP(6), ?) AS n
ON DUPLICATE KEY UPDATE
  recent_ids     = IF(LAST_INSERT_ID(2) = 2,
                      IF(<new>, JSON_EXTRACT(JSON_ARRAY_INSERT(tandem_inbox_mark.recent_ids, '$[0]', n.mark), ?),
                         tandem_inbox_mark.recent_ids),
                      tandem_inbox_mark.recent_ids),
  last_partition = IF(<new>, n.last_partition, tandem_inbox_mark.last_partition),
  last_offset    = IF(<new>, n.last_offset, tandem_inbox_mark.last_offset),
  updated_at     = IF(<new>, n.updated_at, tandem_inbox_mark.updated_at),
  write_token    = IF(<new>, n.write_token, tandem_inbox_mark.write_token),
  mark           = IF(<new>, n.mark, tandem_inbox_mark.mark)
```

`<new>` stands for the same text in each line:

```sql
tandem_inbox_mark.mark < n.mark AND NOT COALESCE(n.mark MEMBER OF(tandem_inbox_mark.skipped_ids), 0)
```

- **`mark` is the last assignment** (HLD-mysql §4.7): written earlier, it makes `<new>` false for the lines after it.
- `COALESCE`, because `MEMBER OF` a `NULL` column is `NULL`, and an aggregate with no skipped id is the normal case.
- Parameters: consumer, source, stream, aggregate id, id, id, partition, offset (both `NULL` when absent), the token, the
  path of the window. The path is text, `$[0 to N-1]`: `$[0 to 0]` for a window of one, which still gives an array.
- The token is 16 random bytes, new at each call.

- `LAST_INSERT_ID(x)` returns `x`, and the server sends it back with the count, as the generated key: 1 when the statement
  created the row, 2 when it found one. The table has no `AUTO_INCREMENT` column, so nothing else sets it.
- `LAST_INSERT_ID(2)` has an `IF` of its own. In an `AND` with `<new>` it could be skipped, since MySQL promises no order
  for the terms of an `AND`, and a duplicate would report 1 and be applied.

The answer of the statement gives the outcome, with no further round trip for a new event:

1. A count of `2`: `ADVANCED`.
2. A generated key of 1: `ADVANCED`, the first event of the aggregate.
3. Any other: the read of §4.2 with `FOR UPDATE`. Its `write_token` equal to the one just sent: `ADVANCED`. Different:
   `notAdvanced(row)`.

- The key is a positive signal: when something between the application and the server loses it, step 3 still gives the
  right outcome, one read later. A duplicate is never taken for a new event.
- The rule does not depend on `useAffectedRows`, which only changes the count of a duplicate (1 or 0).
- The value of `LAST_INSERT_ID()` in the session changes. An application reads it after an insert of its own, which sets it
  again.

### 4.2 The read

```sql
SELECT mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at, write_token,
       UTC_TIMESTAMP(6)
  FROM tandem_inbox_mark
 WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?
```

- The last column is the database's clock, which the skip needs (§5.1).
- The two arrays come as text, `[3, 2, 1]`, and are parsed by the adapter: a list of integers needs no JSON library.
- Times are read as `LocalDateTime` and taken as UTC, never as `Timestamp` or `OffsetDateTime`.

### 4.3 The schema check

On PostgreSQL the check comes before the first write. Here, in `advance`, it comes after, since a read before the write
would fix the snapshot the handler reads from (HLD-mysql §5.2):

1. The write runs.
2. It succeeded: the check runs. A schema it refuses is an `IllegalStateException`, so the handler does not run and the
   caller rolls back.
3. It failed with a SQL state of class 42: the check runs, and its `IllegalStateException` is thrown with the write's
   exception as suppressed. If the check finds nothing wrong, or cannot run, the write's exception is thrown as usual.
4. It failed for another reason: a `MarkStoreException`, and the next use checks again.

Every other operation checks before its first statement, as on PostgreSQL. `checkSchema()`, which an application calls at
startup and Spring's tiers call for it, makes the check of the first `advance` unnecessary.

The check reads the version (`` SELECT value FROM tandem_inbox_meta WHERE `key` = 'schema_version' ``), then the
collations:

```sql
SELECT table_name, column_name, collation_name FROM information_schema.columns
 WHERE table_schema = DATABASE()
   AND table_name IN ('tandem_inbox_mark', 'tandem_inbox_operation')
   AND column_name IN ('consumer', 'source', 'stream', 'aggregate_id')
```

It expects `latin1_bin` for `source` and `stream`, and `utf8mb4_0900_bin` for the other two. The message of a refusal
names the table, the column, and the two collations. `information_schema` leaves out a table on which the user has no
grant, so the check also requires the four columns of `tandem_inbox_mark`: a missing table or a forgotten grant is
refused at startup, not at the first event. It does not require those of `tandem_inbox_operation`, on which the user of a
consumer that runs no operation needs no grant.

## 5. Operations

### 5.1 Skip

The arrays are computed in Java, on a locked row. **The first statement is a write that creates the row when it is
missing**: a locking read of a row that does not exist would lock the gap around it, and two skips could deadlock.

1. The row, created or locked:

```sql
INSERT INTO tandem_inbox_mark
  (consumer, source, stream, aggregate_id, mark, recent_ids, skipped_ids, updated_at, write_token)
VALUES (?, ?, ?, ?, ?, JSON_ARRAY(?), ?, UTC_TIMESTAMP(6), ?)
ON DUPLICATE KEY UPDATE consumer = tandem_inbox_mark.consumer
```

   Parameters: the key, the starting value, the id, `[id]` when it is above the starting value and `NULL` otherwise, a new token.

2. The read of §4.2 with `FOR UPDATE`. The token just sent: the row is new, there was no mark before, and step 3
   does not run.
3. Otherwise the new arrays, by the rules of [HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark): the id first in
   `recent_ids` unless it is there already, cut to the window; in `skipped_ids` the ids above the mark, ascending, with no
   repetition, `NULL` when none is left.

```sql
UPDATE tandem_inbox_mark SET recent_ids = ?, skipped_ids = ?, updated_at = ?
 WHERE consumer = ? AND source = ? AND stream = ? AND aggregate_id = ?
```

4. The record of §5.3.

**The time of steps 3 and 4 is one value**, read in step 2: the row's `updated_at` when it is new, the clock
otherwise. The skip returns it as the mark's `updatedAt`, which the store passes to the record.
The summary tells a skip from an event by that equality (§5.4), which PostgreSQL gets from `now()`.

A skip that waits for the first event of its aggregate records that event's mark as the mark before; on PostgreSQL it
records none (LLD-jdbc §10.1).

### 5.2 Reset, delete and counts

One statement for the three shapes of the selector, as on PostgreSQL:

```sql
UPDATE tandem_inbox_mark
   SET recent_ids     = COALESCE(<kept(recent_ids)>, JSON_ARRAY()),
       skipped_ids    = <kept(skipped_ids)>,
       last_partition = IF(mark > ?, NULL, last_partition),
       last_offset    = IF(mark > ?, NULL, last_offset),
       updated_at     = UTC_TIMESTAMP(6),
       mark           = LEAST(mark, ?)
 WHERE consumer = ? AND source = ? [AND stream = ? [AND aggregate_id = ?]]
   AND (mark > ? OR CAST(skipped_ids->>'$[last]' AS SIGNED) > ?)
```

`<kept(column)>` is the array without the ids above the new mark, in the same order, `NULL` when none is left:

```sql
(SELECT JSON_ARRAYAGG(x) OVER (ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
   FROM JSON_TABLE(column, '$[*]' COLUMNS (o FOR ORDINALITY, x BIGINT PATH '$')) ids
  WHERE x <= ? LIMIT 1)
```

- The window gives `JSON_ARRAYAGG` the order that it does not have as an aggregate; every row of the window holds the whole
  array, so one is taken.
- `skipped_ids` is ascending, so its last element answers "is any above".
- Every parameter outside the selector is the new mark. `mark` is assigned last here too.
- For one aggregate, the read with `FOR UPDATE` comes first, for the mark before.
- The dry run is `SELECT COUNT(*)` with the same `WHERE`. The delete, its count and the last write are those of PostgreSQL.

### 5.3 The operation record

The statement of LLD-jdbc §10.3 with one more column, `performed_at`, bound as `COALESCE(?, UTC_TIMESTAMP(6))`: the time
of §5.1 for a skip, `NULL` for the others.

The list of the operations is the statement of PostgreSQL.

### 5.4 The summary

```sql
SELECT c.at, g.source, g.stream, g.last_partition, g.marks, g.recent, g.last_write, g.highest_offset, g.last_applied
  FROM (SELECT UTC_TIMESTAMP(6) AS at) c
  LEFT JOIN (SELECT m.source, m.stream, m.last_partition, COUNT(*) AS marks,
                    COUNT(CASE WHEN m.updated_at > UTC_TIMESTAMP(6) - INTERVAL ? SECOND THEN 1 END) AS recent,
                    MAX(m.updated_at) AS last_write, MAX(m.last_offset) AS highest_offset,
                    MAX(CASE WHEN s.performed_at IS NULL THEN m.updated_at END) AS last_applied
               FROM tandem_inbox_mark m
               LEFT JOIN (SELECT DISTINCT source, stream, aggregate_id, performed_at
                            FROM tandem_inbox_operation WHERE consumer = ? AND kind = 'SKIP') s
                 ON s.source = m.source AND s.stream = m.stream AND s.aggregate_id = m.aggregate_id
                AND s.performed_at = m.updated_at
              WHERE m.consumer = ?
              GROUP BY m.source, m.stream, m.last_partition) g ON TRUE
```

## 6. Schema

`schema/mysql/`, laid out as `schema/postgres/` (LLD-jdbc §7): `changelog/db.changelog-master.xml`,
`changelog/v3-baseline.sql`, `changelog/baseline-header.sql`, and the generated `tandem-inbox-baseline.sql`.

```sql
CREATE TABLE tandem_inbox_mark (
    consumer        VARCHAR(255) NOT NULL,
    source          VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL,
    stream          VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL,
    aggregate_id    VARCHAR(255) NOT NULL,
    mark            BIGINT       NOT NULL,
    recent_ids      JSON         NOT NULL,
    skipped_ids     JSON,
    last_partition  INT,
    last_offset     BIGINT,
    updated_at      DATETIME(6)  NOT NULL,
    write_token     BINARY(16)   NOT NULL,   -- the call that last advanced the mark or created the row (§4.1)
    PRIMARY KEY (consumer, source, stream, aggregate_id)
) ENGINE = InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

CREATE TABLE tandem_inbox_operation (
    id             BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    kind           VARCHAR(16)  NOT NULL,
    consumer       VARCHAR(255) NOT NULL,
    source         VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin,
    stream         VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin,
    aggregate_id   VARCHAR(255),
    event_id       BIGINT,
    mark_before    BIGINT,
    mark_after     BIGINT,
    marks_changed  BIGINT       NOT NULL,
    operator       VARCHAR(255) NOT NULL,
    reason         TEXT         NOT NULL,
    performed_at   DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6))
) ENGINE = InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

CREATE TABLE tandem_inbox_meta (
    `key`       VARCHAR(255) NOT NULL PRIMARY KEY,
    value       TEXT         NOT NULL,
    updated_at  DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6))
) ENGINE = InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

INSERT INTO tandem_inbox_meta (`key`, value) VALUES ('schema_version', '3');
```

- **The first version is 3**, that of the PostgreSQL schema it mirrors: one number means the same on both engines. From
  then on a version adds a changeset to both.
- `TEXT` holds 65,535 bytes, enough for the 1,000 characters of a reason.
- In the jar of `tandem-inbox-jdbc` at `tandem/inbox/schema/mysql/`, a frozen location with the same content as its
  sibling. `checkShippedMysqlChangesets` covers it from the first release that carries it
  ([LLD-release §3](LLD-release.md)).
- `generateBaselineSql` and `checkBaselineSql` cover both databases, each with its own tasks
  (`generateMysqlBaselineSql`, `checkMysqlBaselineSql` and their PostgreSQL siblings). Liquibase renders the MySQL
  changelog offline too.

- **The changelog's files are the Flyway scripts**, as on PostgreSQL. Their Liquibase directives are written
  `-- liquibase` and `-- changeset`, with a space after the dashes: without it MySQL does not read a comment and answers
  with a syntax error. A test runs every file of the changelog as plain SQL.

## 7. Failures and isolation

| Failure | What the caller sees |
|---|---|
| Deadlock (1213) | `MarkStoreException`. MySQL has rolled the transaction back: a failed attempt, retried. |
| Lock wait timeout (1205, 50 seconds by default) | `MarkStoreException`. MySQL undoes only the statement; the caller rolls back, as for any exception. |
| Engine or version refused, schema missing, old or with another collation | `IllegalStateException`. |
| `source` or `stream` outside `windows-1252`, or with a trailing space | `IllegalArgumentException`. |

- The stores never set the isolation level: the transaction is the caller's. They are correct at `READ COMMITTED` and at
  `REPEATABLE READ`, MySQL's default.
- **At `REPEATABLE READ` the inbox must be the first to use the transaction**, or the handler may read a state older than
  the mark (HLD-mysql §5.2). Unlike on PostgreSQL, no error reports it. The guide
  ([On MySQL](../guide/mysql.md)) says so: the inbox first, else `READ COMMITTED` on that transaction, and on the pool
  only as the last choice.

## 8. Tests

The suites of LLD-jdbc §6 and §10.5 on the marks are abstract (`AbstractConditionalWriteConcurrencyIT`,
`AbstractConditionalWriteLoadIT`, `AbstractSkippedIdsColumnIT`, `AbstractOperationRecordIT`), with one subclass per
database; on MySQL the first two run at both isolation levels. An `InboxDatabase` gives them what differs: the connections,
how a blocked connection is found (`performance_schema` instead of `pg_stat_activity`), the errors.
`ConditionalWriteConcurrencyIT` adds what only PostgreSQL does.

`TandemInboxTestContainer.mysql()` starts the container with the baseline applied. The image is
`-Ptandem.inbox.test.mysql.image`, else `mysql:8.4`, and the server runs with its own defaults, not with those of
Testcontainers, which MySQL 9 refuses. `tandem-inbox-test` does not bring the driver, which is GPLv2 with an
exception: without it on the classpath, `mysql()` says which artifact to add. A suite that starts it carries `@Tag("mysql")`.

| Class | Covers, on MySQL only |
|---|---|
| `MySqlBaselineIT` | The baseline by itself, without the stores: its version, keys kept apart by case, accent and trailing space, the characters refused, the longest key, times in UTC on a session in another time zone. |
| `MySqlKeysIT` | Aggregates and consumers that differ by case, accent or trailing space keep separate marks. A `source` or `stream` outside the set, or with a trailing space, refused by every operation, also on a server without strict mode; `qualità` and `€` accepted. |
| `MySqlMarkStoreContractIT` | The contract suites of the two stores with the driver's defaults, with `useAffectedRows=true`, with server side prepared statements, and with a session time zone that is not UTC: outcomes do not change. The time of a mark and that of a skip's record are right whatever the zones of the JVM and of the session, equal or different. |
| `MySqlFirstEventIT` | A first and a later event cost no read, a duplicate and a late one cost one, under several driver settings, cached server side statements included, and at both isolation levels. A skipped id is not taken for new. The ids stored are the ones sent, at the two ends of `BIGINT` too. The same outcomes on a connection that loses the generated key, and after a value left in the session. Consumers racing on a first event: one winner with the same id, and a lower id never applied after a higher one. A first event rolled back leaves the next consumer to apply it. |
| `MySqlConditionalWriteIT` | Added to the common suite, at both isolation levels: a consumer that waited for another one's mark and reads that one's effects in its handler, on the first use of the store. |
| `MySqlSchemaIT` | Refused: a missing table, a missing grant on the marks, a missing column, an older version, a wrong collation; on the first `advance` the handler does not run and nothing stays written; a skip is refused before its first statement. Accepted: a user with grants only on what a consumer uses. A session the server drops is a store failure, not a refused schema. |
| `DetectedEngineTest` | The table of §2, from product name and version, without a database. |
| `OperationsParityIT` | The same random sequence of advances, skips and resets of the three shapes on both databases gives the same outcomes, rows, records and summary, with negative ids and the two ends of `BIGINT`. |

The modules above the stores run their integration suites on both databases too, from an abstract suite each: the
Admin API (`MySqlAdminIT`), the join with Spring's transaction (`MySqlSpringTransactionsIT`), and the end to end tests
with a plain poll loop (`MySqlEndToEndIT`) and with Spring Kafka's two tiers (`MySqlSpringKafkaEndToEndIT`). In the end
to end tests a released Tandem publishes from an outbox on PostgreSQL, and the marks and the effects are on MySQL.

- The driver, `mysql-connector-j`, is on the test classpath only.

## 9. Order of work

1. The seam of §1, with PostgreSQL alone.
2. The schema of §6 with its build tasks, and the container.
3. `MySqlEngine`: the mark, then the operations.
4. The detection of §2, which opens the engine to applications, with the schema in the jar and the container in
   `tandem-inbox-test`.
5. The Admin API's `400` for a refused key, the Spring tiers and an end to end test on MySQL.
6. The guide: installation, isolation, the limits on `source` and `stream`, the table of supported databases. The
   READMEs with it, their notes on the tests included.

## 10. Verified, and not

Run on MySQL 8.4.13 with Connector/J 9.4, by a prototype of the statements above, at both isolation levels:

- **Same result as PostgreSQL 16**: 2,880 random operations (advance, skip, reset of the three shapes, with negative ids and
  the two ends of `BIGINT`) left the same rows and gave the same outcomes, with the default driver settings,
  server side prepared statements, `useAffectedRows=true` and a session in another time zone.
- **Interleavings**: a skip against an advance in each order, with a commit and with a rollback, on an aggregate with no
  row: the second waits for the first and leaves the expected row.
- **Load**: 8 threads, 4,000 deliveries and skips on 40 aggregates, 10% rolled back: no effect twice, none out of
  order, no skipped event applied, no deadlock. Deadlocks remain possible (HLD-mysql §5.2).
- **The charset**: the 250 characters that Java encodes in `windows-1252`, below the surrogates and without `NUL`, all come back
  unchanged.
- **A bulk reset** of 20,000 marks with ten ids each: 0.7 seconds on a laptop.

Run on the stores, by the suites of §8 or once by hand:

- **The refusals of §2**: MySQL 8.0.46, and MariaDB 11.8 through MySQL's driver, which calls it `MySQL` with the version
  `11.8.10-MariaDB-ubu2404`.
- **MySQL 9.7.4**: the suites of the table in §8 pass, with the `WARN` of §2. The suites on concurrency, load, skipped ids
  and records, common to the two databases, were not run on it. It stays not supported: no build runs on it.

- **The Spring tiers and the Admin API** on Spring Boot 3.3, by the suites of §8.

- **The three ways to install of the guide**, by hand: Liquibase and Flyway 11 on an empty database, and the baseline with
  the `mysql` client.

- **Spring Boot 4.1**, once by hand: the suites of Spring's transactions and of Spring Kafka's two tiers pass on MySQL. The
  build runs them on 3.3 only.
- **The isolation set on the pool**, once by hand on Spring Boot 3.3 and 4.1: with
  `spring.datasource.hikari.transaction-isolation` the transactions run at `READ COMMITTED`, and without it at
  `REPEATABLE READ`, where a read does not see what another transaction committed since the first one.

- **The isolation set on one transaction**, once by hand on Spring Boot 3.3 and 4.1. A handler that runs after a read and
  another transaction's commit sees the old data by default, and the new with `@Transactional(isolation = READ_COMMITTED)`;
  inside a transaction already open the attribute has no effect. With the inbox first it sees the new at the default level.
  `@TransactionalInbox` passes its own `isolation` to the same attribute.
- **JPA's `@Version` after an early read**, once by hand on Spring Boot 3.3 and 4.1, at `REPEATABLE READ`. The handler that
  changes a stale entity fails with an optimistic locking exception, the mark is rolled back and the redelivery is applied;
  without the field the other transaction's change is lost. An entity that is only read is not protected.

## 11. Decisions to confirm

With their status in [decisions.md](decisions.md#lld-mysql-11).
