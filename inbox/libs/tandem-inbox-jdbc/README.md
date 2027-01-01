# tandem-inbox-jdbc

The JDBC adapter of Tandem Inbox: it stores the high-water mark of each aggregate in PostgreSQL or MySQL and
advances it in the same transaction as the handler's effect.

- **Artifact**: `com.codingful:tandem-inbox-jdbc`.
- **Dependencies**: `tandem-inbox-core` and `java.sql`. The JDBC driver is the application's.
- **Database**: PostgreSQL 14 or later and, **Since 0.2**, MySQL 8.4 and 9.7, recognised from the connection
  ([On MySQL](../../guide/mysql.md)). Other dialects come with later increments.
- **Design**: [LLD-jdbc](../../docs/LLD-jdbc.md), [LLD-mysql](../../docs/LLD-mysql.md), [data model](../../docs/HLD-data-model.md),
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
[schema/postgres](../../schema/postgres) and [schema/mysql](../../schema/mysql), and on the classpath of this module
under `tandem/inbox/schema/postgres/` and `tandem/inbox/schema/mysql/`, each with:

- a baseline script for an empty database: `tandem-inbox-baseline.sql`;
- a Liquibase changelog: `changelog/db.changelog-master.xml`.

The baselines are generated from the changelogs. After a change to a changelog:

```bash
./gradlew :tandem-inbox-jdbc:generateBaselineSql :tandem-inbox-jdbc:generateMysqlBaselineSql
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

Mostly integration tests, on a real PostgreSQL and a real MySQL through Testcontainers: the store against the contract
suite, the operations against theirs and the record they write, the schema, the transactions, and the
conditional write under concurrency and under load; and that the same operations leave the same marks on both
databases. They need Docker.

```bash
./gradlew :tandem-inbox-jdbc:integrationTest
```

On another PostgreSQL major, add `-Ptandem.inbox.test.postgres.image=postgres:18-alpine`; for MySQL the property is
`tandem.inbox.test.mysql.image`. The images
come from the container helper of [tandem-inbox-test](../tandem-inbox-test/README.md).
