# tandem-inbox-jdbc

The JDBC adapter of Tandem Inbox: it stores the high-water mark of each aggregate in PostgreSQL and
advances it in the same transaction as the handler's effect.

- **Artifact**: `com.codingful:tandem-inbox-jdbc`.
- **Dependencies**: `tandem-inbox-core` and `java.sql`. The JDBC driver is the application's.
- **Database**: PostgreSQL 14 or later. Other dialects come with later increments.
- **Design**: [LLD-jdbc](../../docs/LLD-jdbc.md), [data model](../../docs/HLD-data-model.md),
  [stores](../../docs/HLD-stores.md).

## What is inside

| Type | Role |
|---|---|
| `JdbcMarkStore` | The `MarkStore` port: one conditional upsert per event, and the read of the mark it found when the event is a duplicate. `checkSchema()` runs the schema check at once, so an application can fail at startup. |
| `JdbcMarkAdminStore` | The `MarkAdminStore` port: the skip, the reset and the delete of the marks, each recorded in `tandem_inbox_operation`. |
| `JdbcTransactions` | The `TransactionContext` port on a plain `DataSource`: it opens the transaction in which the mark and the effect are written, and hands its connection to the handler. |
| `ConnectionSource` | Where the store takes the connection of the current transaction; `JdbcTransactions` is one. |
| `TransactionRolledBackException` | A transaction that completed without committing. |

## Schema

The library never creates or alters a table at runtime. The schema is in
[schema/postgres](../../schema/postgres) and on the classpath of this module:

- a baseline script for an empty database: `tandem/inbox/schema/postgres/tandem-inbox-baseline.sql`;
- a Liquibase changelog: `tandem/inbox/schema/postgres/changelog/db.changelog-master.xml`.

The baseline is generated from the changelog. After a change to the changelog:

```bash
./gradlew :tandem-inbox-jdbc:generateBaselineSql
```

## How it is used

```java
JdbcTransactions transactions = new JdbcTransactions(dataSource);   // your pool
MarkStore store = new JdbcMarkStore(transactions);
```

Both go to the builder of the inbox, described in [tandem-inbox-core](../tandem-inbox-core/README.md).
For the operations on the marks, `new JdbcMarkAdminStore(transactions)` goes to the builder of
`MarkAdmin`: see [Recovery and Operations](../../guide/recovery.md).

## Tests

Integration tests only, on a real PostgreSQL through Testcontainers: the store against the contract
suite, the operations against theirs and the record they write, the schema, the transactions, and the
conditional write under concurrency and under load.
They need Docker.

```bash
./gradlew :tandem-inbox-jdbc:integrationTest
```

On another PostgreSQL major, add `-Ptandem.inbox.test.postgres.image=postgres:18-alpine`. The image
comes from the container helper of [tandem-inbox-test](../tandem-inbox-test/README.md).
