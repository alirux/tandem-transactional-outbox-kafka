<!-- Generated from guide/recovery.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Recovery and Operations

What to do when something has gone wrong: a poison event that stops a partition, a handler bug whose
effects must be applied again, a database restored from a backup, a producer whose ids went back. Most of
it needs no tool from Tandem Inbox; the rest uses four operations on the marks.

!!! question "The question this page answers"
    **Something went wrong: which runbook do I follow, and which operation does it need?**

Every operation acts on the marks of one consumer name, never on your business data. Every write is
recorded with who made it and why.

## 1. What needs no tool

| Situation | What to do | Why it is safe |
|---|---|---|
| Redelivery: offsets moved back, a rebalance, the relay republishing from its outbox | Nothing. | The mark discards what was applied and applies the rest. |
| Your consumer's database restored from a backup | Move the group's offsets back to before the backup (`kafka-consumer-groups.sh --reset-offsets --to-datetime`), then start the consumer. | Effects and marks went back together; the events after the backup are applied again, once. |
| A projection rebuilt from scratch | Start it under a new consumer name, from the beginning of the topic. | A new name has no marks and applies everything. Delete the old name's marks afterwards (section 8). |

Offsets are moved with Kafka's own tools; Tandem Inbox does not wrap them.

## 2. The operations

`InboxAdmin` holds them:

| Operation | Method | Use |
|---|---|---|
| Read a mark | `mark(consumer, key)` | Investigation: the mark, its last ids, its skipped ids, the partition and offset of its last applied record. |
| Skip an event | `skip(consumer, key, id, audit)` | A poison event (section 3), an event held by the `FAIL` policy (section 4). |
| Reset marks | `reset(selector, fromId, audit)`, `resetDryRun(selector, fromId)` | Reprocessing (section 5), a regression of the producer's ids (section 7), undoing a skip (section 3.2). |
| Delete marks | `deleteMarks(consumer, audit)`, `deleteMarksDryRun(consumer)` | Cleanup after a rebuild under a new name (section 8). |

They are reachable three ways, the same operations with the same record:

- **The Java API**, `InboxAdmin`, below: from your own endpoint, job or test.
- **The [Admin API](https://tandem-inbox.readthedocs.io/en/latest/admin-api/)**, over HTTP, embedded in your application or as a standalone server.
- **The [command line](https://tandem-inbox.readthedocs.io/en/latest/cli/)**, `tandem-inbox-cli`, over the Admin API. The runbooks below show it beside
  the Java code.

Like `Inbox.apply`, every operation of the Java API runs **in the caller's transaction**, and fails fast
without one.

In plain Java, build it on the same `JdbcTransactions` as the inbox:

```java
JdbcTransactions transactions = new JdbcTransactions(dataSource);
InboxAdmin admin = MarkAdmin.builder(new JdbcMarkAdminStore(transactions), transactions).build();

transactions.run(connection -> admin.skip("billing", key, 42,
        new Audit("alice", "INC-1234: payload rejected by the tax service")));
```

On Spring Boot the autoconfiguration provides the `InboxAdmin` bean. Call it from a `@Transactional`
method, or a `TransactionTemplate`, of your own endpoint or job:

```java
@Transactional
public Mark skipPoisonEvent(String aggregate, long id, String operator, String reason) {
    MarkKey key = new MarkKey("orders-service", "orders", aggregate);
    return admin.skip("billing", key, id, new Audit(operator, reason));
}
```

- **The key** of a mark is `(source, stream, aggregate)`: the event's `ce_source`, the stream (the topic,
  unless your listener sets a logical name) and its `ce_subject`. The consumer name is passed on its own.
- **A selector** picks the marks of a reset: `MarkSelector.aggregate(consumer, key)` for one aggregate,
  `MarkSelector.stream(consumer, source, stream)` or `MarkSelector.source(consumer, source)` for many.
- **`Audit`** names the operator and the reason. Both are written in the record of the operation and in
  the `INFO` log line: never put a secret or a payload in them.
- **Dry runs** count what a reset or a delete would change and write nothing. Run them first.

The library needs the schema at version 3: apply every file of the changelog, up to `v3-skipped-ids.sql`
(on MySQL, where the schema starts at version 3, its one [baseline](https://tandem-inbox.readthedocs.io/en/latest/mysql/#2-install))
([Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#3-create-the-schema)) before you upgrade. The library checks the version
and refuses an older database: at startup on Spring, on first use in plain Java.

## 3. Runbook: a poison event

A record that always fails stops its partition: the inline mode retries it in place, and the lag of that
partition grows ([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#1-handler-failures)). The other partitions keep moving. It is your decision to pass over it.

1. **Find it.** The `WARN` log of the failed attempts names its `ce_source`, `ce_id`, `ce_subject`,
   stream, partition and offset.
2. **Decide.** Can the handler be fixed and redeployed? Then do that: the retry applies the event and
   nothing is lost. Skip only an event that will never be applied.
3. **Keep the event** if you will need it: publish it to a dead letter topic, or copy it from the topic
   before its retention ends. The skip keeps its ids, not its payload.
4. **Skip it**, while the consumer runs:

    ```java
    admin.skip("billing", new MarkKey("orders-service", "orders", "order-17"), 42,
            new Audit("alice", "INC-1234: payload rejected by the tax service"));
    ```

    Or with the command line:

    ```bash
    tandem-inbox-cli marks skip --consumer billing --source orders-service --stream orders \
      --aggregate-id order-17 --event-id 42 --reason "INC-1234: payload rejected by the tax service"
    ```

    The skip refuses that one id from now on and leaves the mark where it is: the events of the aggregate
    below and above it are applied as before.

5. **Watch the partition move on.** The next retry of the record finds its id among the skipped ids of the
   mark: an ordinary duplicate, acknowledged. No unrecorded skip is reported, and `tandem.inbox.skipped` counts one. The next
   retry comes after the back off, up to `tandem.inbox.retry.max-interval` (a minute by default) on Spring:
   the partition may stay still that long after the skip.

### 3.1 After a number of attempts, on Spring

To skip automatically after a number of attempts instead of retrying for ever, set:

```yaml
tandem:
  inbox:
    retry:
      skip-after-attempts: 5
```

The default error handler then makes 5 attempts in all, with its back off, and performs the same
recorded skip through an `InboxSkipRecoverer`: operator `InboxSkipRecoverer`, reason
`skipped after failed attempts: <exception class>`. It is still a decision: you took it once, for every
record, so alert on `tandem.inbox.skipped`.

**A service that is down has its events skipped too.** The attempts end by count, whatever the cause. With the
default back off, 5 attempts last about 15 seconds (1, 2, 4 and 8 seconds of pauses): if the handler calls a
service that stays down for longer, every event read meanwhile is skipped, one after another, until someone
notices. Choose the attempts so that they outlast the outages you expect, or do not set the property.

**An ordering violation is never skipped.** Under `OrderViolationPolicy.FAIL` the held event is retried without
limit, whatever the number of attempts: [section 4](#4-runbook-an-event-held-by-the-fail-policy) is the way out.

It is meant for the occasional poison event. A handler that fails on every event of an aggregate has them all
skipped, one by one, and the skipped ids of its mark grow with them: a steady rise of `tandem.inbox.skipped` is a
handler to fix.

**To publish the record to a dead letter topic as well** (**Since 0.2**), set `skip-after-attempts` and define the
recoverer as a bean, with a delegate. The default error handler uses it, so the other partitions keep moving between
the attempts ([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka)). The delegate runs first, so a skip never happens without its dead
letter record:

```java
@Bean
InboxSkipRecoverer skipRecoverer(InboxAdmin admin, PlatformTransactionManager transactionManager,
        KafkaTemplate<Object, Object> template) {
    return InboxSkipRecoverer.builder(admin, new TransactionTemplate(transactionManager))
            .delegate(new DeadLetterPublishingRecoverer(template))
            .build();
}
```

- Declare the method's type as `InboxSkipRecoverer`, as above: under `ConsumerRecordRecoverer` it is not found, and the
  event is skipped without its dead letter record.
- Without `skip-after-attempts` the application does not start: the attempts would never end, and nothing would reach
  the dead letter topic.
- Create the dead letter topic with at least as many partitions as the original: a record that cannot be published
  there is retried, not skipped. Its name by default is the topic's followed by `-dlt`, or by `.DLT` on Spring
  Kafka 3.2 (Spring Boot 3.3); the second argument of `DeadLetterPublishingRecoverer` chooses another.
- The template's serializers must write what your listener reads, for example
  `spring.kafka.producer.value-serializer` set to `ByteArraySerializer` for a `byte[]` value.
- If you have an `EnvelopeReader` bean of your own, pass it with `.reader(...)`.

**With an error handler of your own**, give it the recoverer and a back off that **ends**, such as
`new FixedBackOff(1000, 4)`: `new ExponentialBackOff(1000, 2.0)` has no limit, so the recoverer never runs. Spring
Kafka's `DefaultErrorHandler` puts the thread to sleep between the attempts, so the other partitions of that thread
wait too: keep its pauses and its attempts few. In 0.1 this is the only way to a dead letter topic.

The skip goes on the mark of the inbox that failed on the event, under its consumer name and stream, also when the
listener sets its own. Only an inbox you build yourself with `MarkInbox.builder` needs both on the recoverer:
`.consumer(...)` and `.stream(...)`, the same names. An event held by the `FAIL` policy is never given to the
delegate nor skipped: the recoverer throws, and the record is retried. A record whose envelope cannot be read names
no id to skip: the recoverer logs it at `WARN` and passes over it.

### 3.2 A skip of the wrong id, or one to take back

A mistyped id does not block the aggregate: the poison event is still there, so skip it with the right id. The
mistyped one stays refused, and the event with that id, if the aggregate ever has one, is discarded as a
duplicate. To take a skip back, whatever its reason, stop the consumer and reset the mark from the skipped id:

```bash
tandem-inbox-cli marks reset --consumer billing --source orders-service --stream orders \
  --aggregate-id order-17 --from-id 4200 --reason "INC-1234: skipped 4200 instead of 42"
```

The reset undoes the skips from that id on, so every skip you still want above it is to be made again. If the mark
has passed the id since, the reset lowers it too, and it is a reprocessing of the later events ([section 5](#5-runbook-reprocess-after-a-handler-bug)).
To apply an event skipped and already read, move the offsets back as well.

## 4. Runbook: an event held by the `FAIL` policy

Under `OrderViolationPolicy.FAIL` an ordering violation rolls back and keeps its partition stopped
([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#4-ordering-violations)). The event is below the mark: a later event of its aggregate
was applied first.

1. **Understand why.** An unserialized producer, partitions added under lag, a regression of the
   producer's ids (section 7). Fix the cause first.
2. **Decide what the held event means.** If its effect must be applied, it is a reprocessing: reset the
   aggregate's mark below it and replay (section 5). If it must not, skip it:

    ```java
    admin.skip("billing", key, heldId, new Audit("alice", "INC-1240: stale event after a failover"));
    ```

    The mark is already above the id, so the skip only puts it among the mark's last ids; the retry is a duplicate and the partition moves on.

## 5. Runbook: reprocess after a handler bug

A handler bug applied wrong effects to some events, and you have fixed the handler. To apply those events
again:

1. **Stop the consumer.** A running consumer would apply a live event above the new mark and raise it
   again; the rewound events would then be discarded silently as redeliveries. Once every instance is down,
   `tandem-inbox-cli marks summary --consumer billing --watch` shows no write in the last minute and every
   partition's `APPLIED/S` at `0.0`.
2. **Undo or overwrite the wrong effects** if the handler does not set state (see the
   [handler contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/)).
3. **Count, then reset** the marks to just below the first event to apply again:

    ```java
    MarkSelector selector = MarkSelector.stream("billing", "orders-service", "orders");
    long marks = admin.resetDryRun(selector, firstId);
    admin.reset(selector, firstId, new Audit("alice", "INC-1250: VAT rounding bug, reprocess from " + firstId));
    ```

    With the command line, which sends the dry run first and asks:

    ```bash
    tandem-inbox-cli marks reset --consumer billing --source orders-service --stream orders \
      --from-id 1200 --reason "INC-1250: VAT rounding bug, reprocess from 1200"
    ```

    `fromId` is the first id to apply again: each selected mark above it drops to `fromId - 1`. A mark
    already below is not raised. The reset also forgets the position of the last applied record of each mark it
    lowers, so the rewound records are applied, not mistaken for redeliveries, and it undoes the skips from
    `fromId` on: a poison event among them fails again, so skip it again. The count holds every mark that
    changes, the ones that only lose a skip included.
4. **Move the group's offsets back** to before the first record to apply again.
5. **Start the consumer.** Every event from `fromId` on is applied again, once, in order. The events
   below it are duplicates.

The Admin API embedded in the consumer stops with it: run the reset from the
[standalone server](https://tandem-inbox.readthedocs.io/en/latest/admin-api/#3-standalone), or from the Java API in a job of your own. To follow the
reprocessing, `tandem-inbox-cli marks summary ... --watch` shows the writes and the offsets moving again, and
`marks get ... --watch` the mark of one aggregate climbing back.

A reset by stream or by source is a bulk operation: it lowers every mark of that selector above the
new mark and undoes every skip above it, whatever the aggregate. For a few aggregates, reset each with `MarkSelector.aggregate`.

## 6. Runbook: a restore of either database

| Database restored | What happens | What to do |
|---|---|---|
| The consumer's | Effects and marks go back together. | Section 1: move the offsets back to before the backup. |
| The producer's | New events reuse ids below your marks. | Section 7. |

## 7. Runbook: the producer's ids went back

A restore of the producer's database, a failover to a replica that lost transactions, a recreated outbox
table or identity sequence: new events reuse ids below your marks and are discarded
([Prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/#2-the-producers-ids-never-go-back)).

1. **Recognize it.** After a restore or a recreated table, `tandem.inbox.order_violation.count` rises
   across many aggregates of one `ce_source` at once. A failover shows only a few isolated violations.
2. **Stop the consumer**, if you can before the restored producer writes again: nothing is then discarded or
   applied in between, step 4 has nothing to bring back, and the warning below does not concern you.
3. **Choose a way out.**
    - Reset the marks of that source. `firstReusedId` is the first id the producer handed out again, and the
      first one to apply: each mark above it drops to just below it.

        ```java
        MarkSelector selector = MarkSelector.source("billing", "orders-service");
        admin.reset(selector, firstReusedId, new Audit("alice", "INC-1300: orders DB restored at 02:10"));
        ```

    - Or give the producer a new `ce_source` value, as an epoch: its events then start with no marks.
4. **Replay the producer's events** from the first reused id on, from its outbox, before any later event of
   the same aggregates reaches the consumer. The replay needs the producer's relay running, and its Admin API
   or `tandem-cli` to ask for it. A new event whose reused id was among the last ids of its aggregate was
   classified as a republish: it counts in `tandem.inbox.duplicates` with the harmless ones, never as a
   violation, and the replay is what brings it back.
5. **Start the consumer.**

!!! warning "If the consumer ran after the restore, the replay applies some events twice"
    Between the restore and step 2 the consumer discarded the new events below its marks and **applied**
    those above them. The reset lowers every mark of the source, so the replay hands over both kinds: the
    second is applied again, after effects that came later in the same aggregate.

    This is safe only if the handler sets state, so that applying the whole sequence again ends in the right
    one (see the [handler contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/)). If it adds up or sends something, undo the effects
    of the events from the first reused id on before step 5, as in [section 5](#5-runbook-reprocess-after-a-handler-bug).
    A new `ce_source` does not avoid it: its replayed events meet no mark at all.

## 8. Runbook: a rebuild under a new name

1. Start the rebuilt projection under a new consumer name, from the beginning of the topic.
2. Once it has caught up and the old one is retired, delete the old name's marks:

    ```java
    long marks = admin.deleteMarksDryRun("billing-v1");
    admin.deleteMarks("billing-v1", new Audit("alice", "billing-v1 retired after the rebuild as billing-v2"));
    ```

## 9. The record of the operations

Every skip, reset and delete writes one row in `tandem_inbox_operation`, in the transaction of the
operation: its kind, the consumer, the selector, the event id (the skipped one, or the first one to apply
again), the mark before (for one aggregate) and after (the same for a skip, which leaves it), how many marks changed, the operator, the reason
and the time. A reset that changed nothing is recorded too.

```sql
SELECT performed_at, kind, consumer, source, stream, aggregate_id, event_id, mark_before, mark_after,
       marks_changed, operator, reason
  FROM tandem_inbox_operation
 ORDER BY id DESC
 LIMIT 50;
```

The same trail through the Admin API, or the command line, without access to the database:

```bash
tandem-inbox-cli operations list --consumer billing
```

The table is never cleaned by the library: one row per operation.
