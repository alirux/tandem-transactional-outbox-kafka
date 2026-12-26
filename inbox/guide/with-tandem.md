# Tandem and Tandem Inbox Together

This page follows one event through the whole chain, from the transaction that creates it to the effect
that consumes it, on a runnable example. It shows what each side configures, what joins the two, and what
happens at each failure.

!!! question "The question this page answers"
    **How do Tandem and Tandem Inbox fit together, and what keeps an event's effect from being applied
    twice?**

## 1. Run it

Docker is the only prerequisite. From any directory of the repository:

```bash
examples/tandem-inbox-sample/run.sh        # run.cmd on Windows
```

The example starts PostgreSQL and Kafka in containers and runs five steps, printing each as it goes. It
ends with a check of the balances and exits with a non zero code if one is wrong. The code is in
`examples/tandem-inbox-sample`, in two packages that stand for two services:

| Package | Service | Uses |
|---|---|---|
| `...sample.orders` | Writes orders and their events | Tandem |
| `...sample.billing` | Adds each paid order to a customer's balance | Tandem Inbox, the Kafka client, JDBC |

The two services have their own databases (`orders` and `billing`, in one PostgreSQL container) and
neither reads the other's. The billing package imports no Tandem class, and a test of the example checks
it: Tandem Inbox reads the message format Tandem publishes, not its classes.

The balance is **not idempotent on purpose**. Each `OrderPaid` adds its amount, so an event applied twice
would show as a wrong balance.

## 2. The chain

```text
orders service                     Kafka                 billing service
┌───────────────────────┐                              ┌────────────────────────────┐
│ BEGIN                 │                              │ poll                       │
│ write the order       │   Tandem's relay             │ BEGIN                      │
│ write the event       │   publishes the   ┌───────┐  │ inbox.apply(event, effect) │
│ COMMIT                │ ─ outbox rows ──► │ topic │ ►│ COMMIT                     │
└───────────────────────┘                   └───────┘  │ commit the Kafka offset    │
   Tandem: outbox table                                └────────────────────────────┘
                                                          Tandem Inbox: one mark per aggregate
```

Every arrow can deliver twice: the relay can publish a row again after a crash before it recorded the
publish, and Kafka can hand a record again after a crash before the offset was committed. Tandem's
guarantee is **at least once**. The mark turns the second delivery into a no-op.

## 3. What the producer configures

Tandem's own guide covers the producer side
([Tandem](https://github.com/alirux/tandem-transactional-outbox-kafka)): the outbox, the relay, the
buckets, the envelope. The example uses it as is. Two choices matter to the consumer.

**The order and its event commit together.** `OrderService.place` is one transaction with two writes:

```java
inTransaction(orderId, (connection, outbox) -> {
    // INSERT INTO orders ...
    outbox.insert(event(orderId, "OrderPlaced", customer, amount));
});
```

**Every event is written with `lockedWrite()`:**

```java
OutboxMessage.builder()
        .aggregateId(orderId)
        .aggregateType("Order")
        .type(type)
        .unsequenced()
        .lockedWrite()    // serialized writers: what the mark of Tandem Inbox relies on
        .payload(json)
        .build();
```

The relay is configured and started once (`OrdersRelay`), in the same process here. Its `ce_source` is
`/orders`, which becomes part of the mark's key on the consumer side. The relay keys each Kafka record by
the aggregate, so the events of one order stay on one partition, in order.

## 4. What the consumer configures

The billing service is the plain Java consumer of [Getting Started](getting-started.md): the schema of
Tandem Inbox in its own database, a `MarkInbox` named `billing`, and a poll loop. Its whole use of the
library is in one class, `billing.BalanceHandler`, in two pieces.

**Setup, once:**

```java
transactions = new JdbcTransactions(dataSource);
reader = new CloudEventsReader();
inbox = MarkInbox.builder("billing", new JdbcMarkStore(transactions), transactions).build();
```

**One call per record, in a transaction:**

```java
InboxEvent event = reader.read(KafkaDelivery.of(record));
return transactions.call(connection ->
        inbox.apply(event, () -> credit(connection, "balance", record)));
```

Everything else in the billing package (`BillingService`: the poll loop, the offset commits, the
narration) is plain Kafka client code.

`credit` adds the amount of an `OrderPaid` to the customer's balance, through the connection of the
transaction. The mark is written in that transaction too, so the balance and the mark commit or fail
together. The loop commits the Kafka offsets **after** the transactions, and on a failure it seeks back to
the failed record and tries it again before any later one.

## 5. What joins the two sides

The mark is one number per aggregate: the highest `ce_id` applied. It means something only when three
things hold. The [prerequisites](prerequisites.md) page lists them for any producer; here is where each one
sits in the example.

| Prerequisite | In the example |
|---|---|
| **Serialized writers**: the ids of an aggregate follow the order of the commits | The producer writes with `lockedWrite()`. Without it, two transactions on one order could commit in the opposite order of their ids, and the consumer would discard the event that arrives late and report an [ordering violation](errors.md#4-ordering-violations). |
| **Ids that never go back** | `ce_id` is Tandem's outbox id, a sequence of the orders database. The example never restores that database. After a restore the ids would start again below the marks, and billing would discard new events. |
| **One consumer at a time per aggregate** | The record key is the order, so an order stays on one partition, and the billing service is one consumer group, which hands a partition to one member at a time. |

Nothing checks these for you at startup. The ordering ones are the producer team's settings.

## 6. What happens at each failure

The example's five steps are the failures, one by one.

| Step | What happens | What the example shows |
|---|---|---|
| 1 | Orders are placed and paid, interleaved. | Each order and its event commit together. Had a transaction failed, neither would exist, and nothing would be published. |
| 2 | The events arrive for the first time. | Every event is `APPLIED`, the balances are right. |
| 3 | Billing dies after a transaction commits and before its offset is committed, then starts again in the same consumer group (`subscribe`). | Each partition resumes from the offset the group committed on the broker, so the record not yet committed comes again. The mark says `DUPLICATE`: the balance does not change. |
| 4 | The whole topic is read again from the start. The example takes the partitions without joining the group (`assign`) and seeks to the beginning, so the committed offsets do not count; in production the same comes from a reset of the offsets or a new consumer group. | Every record is `DUPLICATE`. A full re read is safe, however old the events. |
| 5 | The same re read, with a handler that does not use the inbox. | The balances double. This is what the mark prevents. |

Why one record in step 3: the loop commits the offsets once per poll, after the transactions of its
records (see [Getting Started](getting-started.md)), so a crash sends back the records of the last
poll. The example reads one record per poll (`max.poll.records=1`, a demo setting) so that exactly
one comes back; with Kafka's default of 500 a crash sends back up to a whole batch, and the mark
discards them all the same. How often the offsets are committed changes how many records come back,
never how many times an effect is applied.

Two failures are not in the story because they need no example: a handler that throws leaves the offset
where it was and the loop retries the record in place (see [Errors](errors.md)), and an event whose id
is not above the mark with no sign of a redelivery or a republish is an `ORDER_VIOLATION`, logged and
counted (see [ordering violations](errors.md#4-ordering-violations)). The example's producer serializes
its writers, so it never sees one.

The output of steps 3 to 5:

```text
Step 3: billing starts again after the stop
[CONSUMER] billing starts again in the same group 'billing': Kafka resumes each partition from the offset the group committed
[CONSUMER] that offset is before the last record applied, so Kafka delivers that record again
  [TANDEM INBOX]  order-4  ce_id=8   OrderPaid  DUPLICATE
[CONSUMER] balances: {alice=70, bob=75} (unchanged)

Step 4: billing reads the whole topic again from the start
[CONSUMER] a new consumer takes the partitions without joining the group 'billing' and seeks to the beginning,
[CONSUMER] not to the group's committed offsets as in step 3: every record comes back
  [TANDEM INBOX]  order-2  ce_id=2   OrderPlaced DUPLICATE
  ... every record DUPLICATE ...
[CONSUMER] balances: {alice=70, bob=75} (unchanged)

Step 5: for contrast, the same re read without the inbox
  [CONSUMER]      order-2  ce_id=2   OrderPlaced HANDLED AGAIN
  [CONSUMER]      order-3  ce_id=4   OrderPlaced HANDLED AGAIN
  [CONSUMER]      order-2  ce_id=5   OrderPaid  ADDED AGAIN
  ... every record handled again, every OrderPaid added again ...
[CONSUMER] balances without the inbox: {alice=140, bob=150} (doubled)
```

Each line is tagged with who owns it: `[PRODUCER]` and `[CONSUMER]` are the applications' code, `[TANDEM]`
and `[TANDEM INBOX]` the libraries (configured and started, never called inside), `[DEMO-ONLY]` the
containers and the narration.

## 7. The same story on Spring

`examples/tandem-inbox-sample-spring` tells the same story with the same five steps and the same
balances: sections 2, 5 and 6 hold unchanged, and so do the producer's two choices of section 3 (the
order and its event in one transaction, `lockedWrite()`). Only the integration differs. The tier it uses
is the one of [Getting Started with Spring](getting-started-spring.md), which explains the annotation and
its defaults; this section shows where the example puts them.

```bash
examples/tandem-inbox-sample-spring/run.sh        # run.cmd on Windows
```

The code is in `examples/tandem-inbox-sample-spring`, in the same two packages, `...sample.spring.orders`
and `...sample.spring.billing`. The billing package imports no Tandem class here either, and a test checks
it.

### The orders side

The service uses Tandem's Spring modules (`tandem-spring-producer` and `tandem-spring-relay`), which
[Tandem's guide](https://github.com/alirux/tandem-transactional-outbox-kafka) covers. `OrderService`
writes the order and its event inside `TransactionalOutboxTemplate.executeWithoutResult`, one
transaction, and the event is the same `OutboxMessage` with `lockedWrite()`. The relay starts itself from
`orders.yml`, whose two settings that matter here are the same as in section 3:

```yaml
tandem:
  kafka:
    # ce_source of every event: the producer's identity, part of the mark's key on the consumer side.
    source: /orders
```

### The billing side

One listener is the whole use of Tandem Inbox, `billing.BalanceListener`:

```java
@KafkaListener(topics = "order-topic", groupId = "billing")
@TransactionalInbox
public void on(ConsumerRecord<String, byte[]> record) {
    credit(jdbc, "balance", record);
}
```

`@TransactionalInbox` runs the method in a transaction, only for an event the inbox has not seen; for a
duplicate the method does not run. The mark and the balance commit together, as in section 4, and a
thrown exception rolls both back and retries the record in place. `billing.yml` configures Spring Kafka
as a consumer of byte arrays and nothing else: the group is on the listener, and the inbox is named after
it (`billing`).

### Steps 3 to 5 on Spring

The plain example drives the failures from inside its poll loop. Here the listener is the application's,
so the story drives the billing context from outside, as an operator would:

| Step | How the example produces it |
|---|---|
| 3 | The billing context is stopped after it caught up. The admin client moves the group's committed offsets back by one record on each partition, the state a crash between the transaction and the offset commit leaves, and the context starts again. Those records come again as `DUPLICATE`. |
| 4 | The same, with the committed offsets moved to the beginning of every partition. |
| 5 | `ContrastListener` has the same effect on a table of its own, no `@TransactionalInbox`, and a group of its own (`billing-contrast`), so it reads the whole topic. The balances double. |

The annotated method does not run on a duplicate, so the example counts the outcomes through the
inbox's metrics port (a `[DEMO-ONLY]` bean) to print `APPLIED` and `DUPLICATE`.

The two services are two Spring Boot contexts in one process, each with the beans of its own service
and its own configuration file (`orders.yml`, `billing.yml`), so the billing context can be stopped and
started without touching the orders one. Two deployments would need no such arrangement.

### Live mode: try the command line

`run.sh --live` runs the same two services without a story: an order is placed and another paid every 200 ms,
billing applies them, and the [standalone Admin API server](admin-api.md#3-standalone) runs on the billing
database. It prints the URL for the [command line](cli.md) and reads commands from the terminal, the operator's
side of the [runbooks](recovery.md): `stop` and `start` billing, `rewind` its group's offsets to the beginning
while it is stopped, `poison` to send an event billing cannot apply, `quit`. Billing runs with a consumer per
partition, as three instances would.

Every 10 seconds a line counts what billing did, over the last 10 seconds and since the start:

```text
[LIVE] last 10s: 94 events applied, 0 duplicates, 0 failed attempts. Since the start: 424 orders, 847 applied, 0 duplicates, 0 failed attempts.
```

An event applied ran its effect and committed; a duplicate was discarded by the mark without running it; a
failed attempt threw, was rolled back and will be retried in place. Orders count twice in events: placed and
paid.

```bash
examples/tandem-inbox-sample-spring/run.sh --live
```

```bash
export TANDEM_INBOX_ADMIN_URL=http://localhost:55515/tandem-inbox/admin/v1    # the URL it prints
tandem-inbox-cli marks summary --consumer billing --watch --interval 2s
```

To reprocess as after a handler bug: type `stop`, lower the marks with
`tandem-inbox-cli marks reset --consumer billing --source /orders --stream order-topic --from-id 50 --reason "..."`,
type `rewind`, then `start`. The events below 50 come back as `DUPLICATE`, those from 50 are applied again, and
`operations list` shows the reset. The effect is not idempotent, so the balances grow by what was applied twice:
in a real reprocessing the handler's own data is repaired first.

To pass over a poison event: type `poison`. It places and pays an order for `mallory`, a customer billing refuses,
and prints the `marks skip` command for its payment. The payment fails at every attempt (the failed attempts
climb, its `WARN` log names it) and holds its partition: on the dashboard that partition's `LAST_APPLIED` grows
and turns yellow after a minute while the others move. Run the printed command, billing running: at its next
retry, up to a minute later with the default back off, the record is a duplicate, the partition moves on and
the failed attempts stop. The mark of the aggregate stays where it was, and `marks get` lists the payment among its
skipped ids. This is the runbook of [a poison event](recovery.md#3-runbook-a-poison-event).

## 8. Next

- [Prerequisites](prerequisites.md): the conditions on the producer and the consumer, with a checklist.
- [The Handler Contract](handler-contract.md): what the effect in `BalanceHandler.credit` may and may not do.
- The READMEs of the examples, `examples/tandem-inbox-sample/README.md` and
  `examples/tandem-inbox-sample-spring/README.md`: what is inside and how to run their tests.
