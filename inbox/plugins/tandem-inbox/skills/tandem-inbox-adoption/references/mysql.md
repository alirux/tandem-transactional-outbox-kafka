<!-- Generated from guide/mysql.md by `./gradlew generateSkillReferences`. Do not edit. -->

# On MySQL

**Since 0.2.** Tandem Inbox runs on MySQL 8.4 as it does on PostgreSQL: the same modules, the same code, the
same guarantee. This page holds only what differs.

!!! question "The question this page answers"
    **What do I install, set and watch when my effects are on MySQL?**

You configure nothing to choose the database: the store recognises it from the connection. The producer does not matter
either. Tandem publishes from its own database, which is PostgreSQL: its outbox does not run on MySQL. Only the database of
**your effects** has to be the one that holds the marks.

## 1. Which MySQL

| Server | What happens |
|---|---|
| MySQL 8.4 (LTS), InnoDB | Supported. |
| MySQL newer than 8.4 | Runs, and logs one `WARN` per store: no build tests it. |
| MySQL older than 8.4, 8.0 included | Refused at the first use, at startup on Spring, with an `IllegalStateException`. |
| MariaDB | Refused the same way, also through MySQL's driver. |

The [standalone Admin API image](https://tandem-inbox.readthedocs.io/en/latest/admin-api/#3-standalone) does not carry MySQL's driver, so it reaches PostgreSQL
only. On MySQL, use the [embedded](https://tandem-inbox.readthedocs.io/en/latest/admin-api/#2-embedded) Admin API or [`InboxAdmin`](https://tandem-inbox.readthedocs.io/en/latest/recovery/#2-the-operations).

## 2. Install

Everything in [Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/), or [its Spring version](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/), holds, with
two changes.

**The driver.** Replace PostgreSQL's with MySQL's, which Tandem Inbox does not bring:

```kotlin
runtimeOnly("com.mysql:mysql-connector-j:9.4.0")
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

## 3. Isolation: use `READ COMMITTED`

MySQL's default is `REPEATABLE READ`: a transaction reads the data as it was at its **first read**. If your code reads
a table before it calls the inbox, and another consumer applies an earlier event of the same aggregate in the meantime,
your handler works on data from before that event. The mark is right, the effect may not be, and **no error says so**.

Either of these avoids it:

- **Set `READ COMMITTED`** on your pool. This is the recommended one. With Spring Boot:

    ```properties
    spring.datasource.hikari.transaction-isolation=TRANSACTION_READ_COMMITTED
    ```

- **Call the inbox first**: nothing reads from the database, in that transaction, before `apply`. A
  `@TransactionalInbox` method does this by itself, unless something else opened the transaction and read before it.

The marks are correct at both levels.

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

**The first event of an aggregate costs one more statement** than on PostgreSQL. Every later event costs one
statement, as there. A duplicate costs two on both.

The figures of [Performance](https://tandem-inbox.readthedocs.io/en/latest/performance/) are from PostgreSQL. There are none for MySQL yet.

## 7. Testing

`TandemInboxTestContainer.mysql()` starts a MySQL 8.4 container on first use, with the schema applied. Add the driver to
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
