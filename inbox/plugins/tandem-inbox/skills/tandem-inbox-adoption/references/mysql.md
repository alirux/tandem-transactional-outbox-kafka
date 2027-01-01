<!-- Generated from guide/mysql.md by `./gradlew generateSkillReferences`. Do not edit. -->

# On MySQL

**Since 0.2.** Tandem Inbox runs on MySQL 8.4 and 9.7 as it does on PostgreSQL: the same modules, the same code, the
same guarantee. This page holds only what differs.

!!! question "The question this page answers"
    **What do I install, set and watch when my effects are on MySQL?**

You configure nothing to choose the database: the store recognises it from the connection. The producer does not matter
either. Tandem publishes from its own database, which is PostgreSQL: its outbox does not run on MySQL. Only the database of
**your effects** has to be the one that holds the marks.

## 1. Which MySQL

| Server | What happens |
|---|---|
| MySQL 8.4 and 9.7 (LTS), InnoDB | Supported. |
| Any other MySQL newer than 8.4, the Innovation releases included | Runs, and logs one `WARN` per store: no build tests it. |
| MySQL older than 8.4, 8.0 included | Refused at the first use, at startup on Spring, with an `IllegalStateException`. |
| MariaDB | Refused the same way, also through MySQL's driver. |

The [standalone Admin API image](https://tandem-inbox.readthedocs.io/en/latest/admin-api/#3-standalone) does not carry MySQL's driver, so it reaches PostgreSQL
only. On MySQL, use the [embedded](https://tandem-inbox.readthedocs.io/en/latest/admin-api/#2-embedded) Admin API or [`InboxAdmin`](https://tandem-inbox.readthedocs.io/en/latest/recovery/#2-the-operations).

## 2. Install

Everything in [Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/), or [its Spring version](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/), holds, with
two changes.

**The driver.** Replace PostgreSQL's with MySQL's, which Tandem Inbox does not bring:

```kotlin
runtimeOnly("com.mysql:mysql-connector-j:9.7.0")
```

**The schema.** The same three tables, from `tandem/inbox/schema/mysql/` in the `tandem-inbox-jdbc` jar. Pick one:

- **Liquibase.** Include the changelog:

    ```xml
    <include file="tandem/inbox/schema/mysql/changelog/db.changelog-master.xml"/>
    ```

- **Flyway.** Copy `tandem/inbox/schema/mysql/changelog/v3-baseline.sql` into your migrations, under your own version
  number. Later schema versions arrive as new files; copy each one the same way, never edit one you have applied.
- **Plain SQL.** Run `tandem/inbox/schema/mysql/tandem-inbox-baseline.sql` once.

The first version of this schema is 3, the same number as the PostgreSQL schema with the same content. Do not create the
tables by hand, and do not convert them to another character set: the comparison of the names is part of what keeps two
marks apart, and the store refuses a schema that changed it.

## 3. Call the inbox before you read

**In the transaction of an event, call the inbox before anything else.** With that order MySQL needs no setting: its
default isolation is fine. A `@TransactionalInbox` method that opens its own transaction already does it.

The reason is MySQL's default, `REPEATABLE READ`. The first read of a transaction fixes what it sees of the **whole
database**, not only of the table it read. A read of the tenant before the inbox is enough for this:

1. Your transaction for event 2 of an order reads the tenant. The order's total is 100.
2. Another consumer applies event 1 of the same order, and commits a total of 150.
3. Your handler for event 2 reads the total, sees 100, and writes a result computed from it.

The mark is right, the effect of event 1 is lost, and **no error says so**. It is rare: it takes two consumers on the same
aggregate at the same moment, as in a rebalance, and a handler that computes from what it reads. An update such as
`SET total = total + 30` is not affected, since MySQL applies it to the latest value.

**When something must read first**, run that transaction at `READ COMMITTED`:

```java
@TransactionalInbox(isolation = Isolation.READ_COMMITTED)      // or @Transactional, on the plain tier
```

The level counts only on the method that **opens** the transaction. Inside one already open, Spring ignores it without
an error: put it on the outer method.

To find the `@TransactionalInbox` methods that join a transaction already open at `REPEATABLE READ`, set the logger
`com.codingful.tandem.inbox.spring` to `DEBUG`: each is named once. It is a hint, since the inbox cannot know whether
something was read before it.

Without Spring, or in a service that only consumes events, you can set the level on the whole pool instead. It then holds
for every transaction of the application that uses the pool:

```properties
spring.datasource.hikari.transaction-isolation=TRANSACTION_READ_COMMITTED
```

The marks are correct at both levels.

**With JPA, a `@Version` field already turns the lost effect into an error.** A handler that changes an entity it read too
early fails with an optimistic locking exception, the mark is rolled back with it, and the next delivery applies the event
to the current data. It protects only the entity the handler **writes**: a total read from one entity and copied into
another table is still old, without an error. For that, use one of the settings above.

## 4. The names of the producer and of the stream

`ce_source` and the stream (the topic, unless you name it) are stored in one byte per character. On MySQL they accept:

- every ASCII character, and the Western European ones of `windows-1252`, such as `à`, `ñ` and `€`;
- no other alphabet, and no space at the end.

A topic name is always ASCII, and `ce_source` is a URI reference, which is ASCII too, so most applications never
meet this limit. The consumer name and the aggregate id accept any text.

Nothing is stored in another form: a name outside the set is refused, with an `IllegalArgumentException` that names it.

| Where | What you see |
|---|---|
| An event with such a `ce_source` | A failed attempt. The record is retried in place and its partition stops. Fix the producer's `ce_source`. |
| `InboxAdmin` | The `IllegalArgumentException`, and nothing is changed. |
| The Admin API | `400` [`invalid-parameter`](https://tandem.codingful.com/inbox/problems/invalid-parameter). |

## 5. Failures of MySQL

Both surface as a `MarkStoreException`, like [any failure of the store](https://tandem-inbox.readthedocs.io/en/latest/errors/#3-store-failures), and are retried in
place.

| Failure | Cause |
|---|---|
| Deadlock (error 1213, SQL state `40001`) | Two transactions locked rows in opposite order. MySQL rolled one of them back. A few under load are normal. |
| Lock wait timeout (error 1205) | Another transaction held the mark for longer than `innodb_lock_wait_timeout`, 50 seconds by default. Look for a handler that keeps its transaction open. |

## 6. Cost

**The inbox costs the same statements as on PostgreSQL**: one for a new event, two for a duplicate.

The statement changes what `LAST_INSERT_ID()` returns in the session. It matters only to a handler that calls it before an
insert of its own.

**Try `innodb_log_writer_threads=OFF`.** A transaction of a consumer is short, and MySQL spends most of it on the commit.
By default MySQL writes its redo log through threads of its own, which help a server with many concurrent
transactions and [slow down one with few](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_log_writer_threads),
as a server that mostly serves consumers often is. It changes nothing in the durability of a commit, and can be set while
the server runs:

```sql
SET PERSIST innodb_log_writer_threads = OFF;
```

It holds for the whole server, so measure your own load before and after, and turn it back on if other applications slow down.

**Keep the settings that make a commit durable**: `innodb_flush_log_at_trx_commit=1` and `sync_binlog=1`, the defaults.
Other values are faster, and lose committed marks and effects when the machine stops. The binary log, on by default, costs
one more wait for the disk at each commit: keep it if you use replicas or point in time recovery.

The figures of [Performance](https://tandem-inbox.readthedocs.io/en/latest/performance/) are from PostgreSQL. There are none for MySQL yet.

## 7. Testing

`TandemInboxTestContainer.mysql()` starts a MySQL 8.4 container on first use, with the schema applied; the system
property `tandem.inbox.test.mysql.image` names another image, such as `mysql:9.7`. Add the driver to
your tests: `tandem-inbox-test` does not bring it.

```java
var mysql = TandemInboxTestContainer.mysql();
MysqlDataSource dataSource = new MysqlDataSource();      // com.mysql.cj.jdbc
dataSource.setUrl(mysql.getJdbcUrl());
dataSource.setUser(mysql.getUsername());
dataSource.setPassword(mysql.getPassword());
```

- `TandemInboxTestContainer.dataSource()` points to PostgreSQL, always.
- The system property `tandem.inbox.test.mysql.image` names another image, as its PostgreSQL sibling does.
- When your application runs its own migrations in the test, give it an empty database, created as `root`:

    ```java
    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) throws Exception {
        var mysql = TandemInboxTestContainer.mysql();
        try (var connection = DriverManager.getConnection(mysql.getJdbcUrl(), "root", mysql.getPassword());
                var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE billing");      // empty: your migrations fill it
        }
        registry.add("spring.datasource.url", () -> "jdbc:mysql://" + mysql.getHost() + ":"
                + mysql.getMappedPort(3306) + "/billing");
        registry.add("spring.datasource.username", () -> "root");
        registry.add("spring.datasource.password", mysql::getPassword);
        registry.add("spring.kafka.bootstrap-servers", TandemInboxTestContainer::bootstrapServers);
    }
    ```

The rest of [Testing](https://tandem-inbox.readthedocs.io/en/latest/testing/) holds unchanged, the redelivery kit included.
