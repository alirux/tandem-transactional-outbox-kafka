<!-- Generated from guide/getting-started.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Getting Started

This page takes a plain Java Kafka consumer from nothing to exactly-once effects on PostgreSQL, one
step at a time. **Since 0.2** the same steps work on MySQL 8.4 and 9.7, with the differences in [On MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/). There is no framework: you own the poll loop.

!!! question "The question this page answers"
    **What do I add to my consumer, in what order, so that each event's effect is applied once?**

## 1. Before you start

- Java 17 or later.
- PostgreSQL 14 or later, or [MySQL 8.4 or 9.7](https://tandem-inbox.readthedocs.io/en/latest/mysql/), and its JDBC driver on your classpath (Tandem Inbox does not bring
  one).
- A Kafka consumer reading events published by Tandem, with the CloudEvents headers (`ce_source`,
  `ce_id`, `ce_subject`).
- The handler's effect must be a write to the **same database** as the marks.
- The [prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/) hold on the producer and on your consumer group.

## 2. Add the dependencies

Import the BOM of the release ([the version and where it comes from](https://tandem-inbox.readthedocs.io/en/latest/#adding-it-to-your-build)) and declare the modules without a version.

=== "Gradle"

    ```kotlin
    dependencies {
        implementation(platform("com.codingful:tandem-inbox-bom:0.1.0"))
        implementation("com.codingful:tandem-inbox-core")
        implementation("com.codingful:tandem-inbox-jdbc")
        implementation("com.codingful:tandem-inbox-kafka")
        runtimeOnly("org.postgresql:postgresql:42.7.12")
    }
    ```

The core module needs nothing but the JDK. The Kafka module expects `kafka-clients`, which you already
have.

## 3. Create the schema

The library never migrates your database. It ships the schema and you apply it with the tool you
already use. Three tables are created: `tandem_inbox_mark` (the marks), `tandem_inbox_meta` (the
schema version, checked on the first use of the store) and `tandem_inbox_operation` (the record of the
[operations](https://tandem-inbox.readthedocs.io/en/latest/recovery/) on the marks).

Pick one. On MySQL the files are others: see [On MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/#2-install).

**Liquibase.** Include the changelog from the classpath of `tandem-inbox-jdbc`:

```xml
<include file="tandem/inbox/schema/postgres/changelog/db.changelog-master.xml"/>
```

**Flyway.** The changelog's SQL files are plain SQL to Flyway. Copy
`tandem/inbox/schema/postgres/changelog/v1-baseline.sql`, `v2-operation.sql` and `v3-skipped-ids.sql` from
the `tandem-inbox-jdbc` jar into your migrations, in that order, under **your own version numbers** (for
example `V12__tandem_inbox.sql`, `V13__tandem_inbox_operation.sql` and `V14__tandem_inbox_skipped_ids.sql`). Later schema
versions arrive as new files; copy each one the same way, never edit one you have applied.

**Plain SQL.** Run `tandem/inbox/schema/postgres/tandem-inbox-baseline.sql` (from the same jar) once.
The schema may hold your own tables, but not the ones of Tandem Inbox.

If the tables are missing, or their version is older than the library needs, the first call of the store
fails with an `IllegalStateException` that names both versions, before your handler runs, and nothing stays written.

## 4. Wire the pieces

Four objects, created once and shared:

```java
// com.codingful.tandem.inbox.core.port.{Inbox, EnvelopeReader, MarkStore}
DataSource dataSource = ...;                       // your pool

JdbcTransactions transactions = new JdbcTransactions(dataSource);
MarkStore store = new JdbcMarkStore(transactions);
Inbox inbox = MarkInbox.builder("billing", store, transactions).build();
EnvelopeReader reader = new CloudEventsReader();
```

- `"billing"` is the **consumer name**. Every consumer of the same topics that must apply the events on
  its own has its own name, and its own marks. A new name starts with no marks and applies everything.
  Choose it once: renaming it later starts over.
- `JdbcTransactions` opens a transaction on a connection from your pool and binds it to the thread. It
  is both the transaction context and the source of the connection the store writes on.
- `MarkInbox` is thread safe. One instance per consumer name serves every thread.

Optional settings on the builder:

```java
Inbox inbox = MarkInbox.builder("billing", store, transactions)
        .window(8)                                          // ids kept per aggregate, default 8
        .orderViolationPolicy(OrderViolationPolicy.DISCARD) // or FAIL, see Errors
        .metrics(metrics)                                   // default: no-op
        .build();
```

## 5. Write the handler

The handler is the effect of one event. It writes through the connection of the current transaction,
which `JdbcTransactions` hands to your code:

```java
void record(Connection connection, byte[] payload) throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement(
            "UPDATE invoice SET status = ? WHERE id = ?")) {
        ...
        statement.executeUpdate();
    }
}
```

Read [The Handler Contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/) before you write anything else in it.

## 6. The poll loop

Read the records, apply each one in its own transaction, and commit the Kafka offsets **after** the
transactions. If a record fails, go back to it and try it again, after a short pause, before anything after it.

```java
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.kafka.InboxRebalanceListener;
import com.codingful.tandem.inbox.kafka.KafkaDelivery;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

public final class InvoiceConsumer {

    private static final System.Logger LOG = System.getLogger(InvoiceConsumer.class.getName());
    private static final Duration RETRY_PAUSE = Duration.ofSeconds(1);

    private final Consumer<String, byte[]> consumer;   // enable.auto.commit=false
    private final JdbcTransactions transactions;
    private final Inbox inbox;
    private final EnvelopeReader reader = new CloudEventsReader();
    private final Invoices invoices;                   // your code
    private final Map<TopicPartition, Long> paused = new HashMap<>();   // when each one failed

    public InvoiceConsumer(Consumer<String, byte[]> consumer, DataSource dataSource, Invoices invoices) {
        this.consumer = consumer;
        this.transactions = new JdbcTransactions(dataSource);
        this.inbox = MarkInbox.builder("billing", new JdbcMarkStore(transactions), transactions).build();
        this.invoices = invoices;
    }

    public void run() throws Exception {
        consumer.subscribe(List.of("invoices"), new InboxRebalanceListener(inbox));
        while (!Thread.currentThread().isInterrupted()) {
            resumePaused();
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(1));
            Map<TopicPartition, OffsetAndMetadata> done = new HashMap<>();

            for (TopicPartition partition : records.partitions()) {
                for (ConsumerRecord<String, byte[]> record : records.records(partition)) {
                    try {
                        handle(record);
                        done.put(partition, new OffsetAndMetadata(record.offset() + 1));
                    } catch (Exception failure) {
                        LOG.log(System.Logger.Level.WARNING,
                                "record failed, retrying it in place: " + partition + "@" + record.offset(),
                                failure);
                        // Retry in place: this partition starts again at this record, after a pause.
                        consumer.seek(partition, record.offset());
                        consumer.pause(List.of(partition));
                        paused.put(partition, System.nanoTime());
                        break;   // never go past a failed record of this partition
                    }
                }
            }

            // The offsets of the records applied, committed after their transactions.
            // The failed record and the ones after it are not in the map.
            if (!done.isEmpty()) {
                consumer.commitSync(done);
            }
        }
    }

    private void resumePaused() {
        paused.keySet().retainAll(consumer.assignment());   // a rebalance may have taken some away
        paused.entrySet().removeIf(entry -> {
            if (System.nanoTime() - entry.getValue() < RETRY_PAUSE.toNanos()) {
                return false;
            }
            consumer.resume(List.of(entry.getKey()));
            return true;
        });
    }

    private void handle(ConsumerRecord<String, byte[]> record) throws Exception {
        InboxEvent event = reader.read(KafkaDelivery.of(record));
        transactions.run(connection ->
                inbox.apply(event, () -> invoices.record(connection, record.value())));
    }
}
```

What the loop does, and why each part is there:

- **`KafkaDelivery.of(record)`** turns the record into a neutral view (topic, key, headers, partition
  and offset). The payload is never read by the library. The topic is used as the **stream** name, part
  of the mark's key. To use another name (a renamed topic, a mirrored one), call
  `KafkaDelivery.of(record, "invoices")`, and keep that name stable.
- **`reader.read(...)`** extracts `ce_source`, `ce_id` and `ce_subject`. A record it cannot read throws
  `EnvelopeException`; see [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#2-an-unreadable-record).
- **`transactions.run(...)`** opens the transaction, runs the work, commits, and releases the
  connection. `inbox.apply` runs inside it.
- **`apply` returns an `Outcome`**: `APPLIED`, `DUPLICATE` or `ORDER_VIOLATION`. For all three the loop
  does the same thing: the transaction commits and the offset moves on. Check the outcome only if you
  want to log or count it.
- **A failure leaves the offset where it was.** The loop seeks the partition back to the failed record
  and commits only the records before it, so the failed record is retried before any later one of the
  same partition. Records of other partitions continue.
- **The failed partition is paused, the thread is not.** Without the pause a record that keeps failing is
  retried as fast as the loop turns. A sleep would hold back the healthy partitions too. The loop keeps
  polling, so the consumer keeps its place in the group.
- **`InboxRebalanceListener`** (**Since 0.2**) tells the inbox which partitions a rebalance took away, so that
  the [metrics](https://tandem-inbox.readthedocs.io/en/latest/observability/#11-plain-java) no longer report them as stuck here. On 0.1 subscribe without it.
- **The offset commit comes last.** If the process dies after a transaction commits and before the
  offsets are committed, the record is delivered again and the mark discards it.

!!! warning "Do not skip a failed record"
    A record passed over without a recorded decision is lost: its effect is never applied, and later
    events of the same aggregate are applied after it. The library detects this and reports it (see
    [unrecorded skips](https://tandem-inbox.readthedocs.io/en/latest/errors/#6-unrecorded-skips)), but cannot undo it. To pass over a poison event,
    skip it with `InboxAdmin`: a [recorded skip](https://tandem-inbox.readthedocs.io/en/latest/recovery/#3-runbook-a-poison-event).

## 7. Check it works

1. Start the consumer and let it apply some events.
2. Stop it, move the group's offsets back (`kafka-consumer-groups.sh --reset-offsets`), start it again.
3. Every event is read again, none is applied twice: your effect table is unchanged.

[Testing](https://tandem-inbox.readthedocs.io/en/latest/testing/#6-testing-that-your-consumer-uses-the-inbox) shows how to prove the same thing in a test, with a
real PostgreSQL.

## 8. Next

- [Getting Started with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/): the same, on Spring Boot and `@KafkaListener`.
- [Tandem and Tandem Inbox Together](https://tandem-inbox.readthedocs.io/en/latest/with-tandem/): the whole chain on a runnable example. With Docker
  running, `examples/tandem-inbox-sample/run.sh` starts it (`run.cmd` on Windows).
- [Prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/): what must hold outside your code.
- [The Handler Contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/): the rules for the handler.
- [Errors and Poison Events](https://tandem-inbox.readthedocs.io/en/latest/errors/): failures, retries and what to watch.
