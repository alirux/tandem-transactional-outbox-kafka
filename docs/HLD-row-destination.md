# Tandem: A Destination Chosen Per Row (Design Note)

**Version:** 1.0  
**Status:** Built, for 1.1.  
**Companion to:** [HLD-spring-modulith.md](HLD-spring-modulith.md) §6; [LLD-kafka.md](LLD-kafka.md) §5;
[LLD-rabbitmq.md](LLD-rabbitmq.md) §6; [HLD-alternative-envelope.md](HLD-alternative-envelope.md)

A writer may name the topic of one row. The relay honours the name when it is told to, and routes every other
row as it does today.

---

## 1. The problem

The relay derives the topic from the row's `aggregate_type`: `Order` goes to `order-topic`. Some writers already
know the topic, and expect it as written:

- Spring Modulith, where the application names it in `@Externalized("orders::#{id()}")`;
- an adapter behind a messaging API, where the channel or binding carries it.

A `TopicRouter` bean can route such rows, but it sees only the row, and nothing in the row says whether
`aggregate_type` is a name to transform or a topic to use. An outbox that holds both kinds needs the row to
say it.

| Row | Today | With this design |
|---|---|---|
| `aggregateType` = `Order`, no destination | `order-topic` | `order-topic` |
| `aggregateType` = `invoices`, destination `invoices` | `invoices-topic` | `invoices` |

---

## 2. Decisions

1. **The destination is a row header**, `tandem-destination`, declared as `TandemHeaders.DESTINATION`. No schema
   change: `headers` exists in every version.
2. **The relay honours it only when told to**: `tandem.kafka.topic-from-header`, default `false`.
3. **A row without the header follows the default rule**, so both kinds share one outbox.
4. **The header never reaches the wire.** It is an instruction to the relay, not data.
5. **Only the topic is chosen.** The Kafka key stays the aggregate id, and no partition can be named: ordering per
   aggregate is not the writer's to give up.

---

## 3. The writer

```java
OutboxMessage.builder()
        .aggregateId(invoice.id())
        .aggregateType("Invoice")
        .header(TandemHeaders.DESTINATION, "invoices")
        ...
```

There is no builder method of its own: most applications never name a topic, and the header keeps the common API
as it is (HLD §1.1). The value is the topic name, unchanged: no case conversion, no suffix.

**The name.** The `tandem-` prefix is already Tandem's: the guide reserves it for the raw envelope
([message-format.md](../guide/message-format.md)), so the name is unlikely to meet a header of the
application's.

**Spring Modulith.** The recorder writes the target as the destination, after the event's own headers, so none of
them can replace it. `aggregateType` stays the target as well, so the Admin API still filters by it.

---

## 4. The relay

**Routing.** The core gains one factory on `TopicRouter`:

```java
static TopicRouter fromHeaderOr(TopicRouter fallback);   // the row's destination, else what fallback says
```

With `topic-from-header` on, the Spring tier wraps its default router in it. An application's own
`TopicRouter` bean still decides alone, as today, and can use the same factory.

| Case | Outcome |
|---|---|
| On, header present | the header's value is the topic |
| On, header absent | the default rule |
| On, header blank | the row is `FAILED` at once: the writer asked for a destination and named none |
| Off, header present | the default rule, and one `WARN` per relay process naming the row and the key to set (the Spring default router; a relay wired by hand, or an application's own `TopicRouter`, says nothing) |

The last line exists because the event would otherwise land on a topic nobody chose, with nothing to say so. It is
not a failure: turning the feature off must not block an aggregate.

**The envelopes.** Both built-in ones, CloudEvents and raw, drop the header whatever the setting says. A custom
`MessageEncoder` receives the row headers as they are stored, and drops it itself; it also names its own
destination, so it honours the row's only if it asks a `TopicRouter`. The contract kit accepts an encoder
that drops the header, and one that does not: failing the latter would break suites that pass today.

---

## 5. What can go wrong

**A wrong name.** Today the topics come from a short list of aggregate types; with this feature a typo in one
row names a new one.

| The broker | What happens |
|---|---|
| creates topics on first use | the event lands on a new topic nobody reads, and the row is `DONE` |
| does not create them | each attempt waits up to `max.block.ms` (10 s) on the worker, which publishes nothing else meanwhile; the row retries, then becomes `FAILED` and blocks its aggregate |
| finds the name illegal | the row is `FAILED` at once |

The guide therefore recommends `auto.create.topics.enable=false` wherever the setting is on, and taking the name
from code or configuration, never from user input. The broker's ACLs remain the control on where a relay may write.

**Order.** The relay still publishes an aggregate's rows in order. If they name different topics, a consumer sees
that order only within each topic. The guide says so.

**Replay.** A replayed row goes to the destination it was written with, also after the writer's configuration
changed.

---

## 6. Versions running together

| Writer | Relay | Outcome |
|---|---|---|
| any, no destination | any | unchanged |
| names a destination | 1.0 | ignored: the default rule decides, and the header reaches the message |
| names a destination | 1.1, off | the default rule, and the `WARN` |
| names a destination | 1.1, on | honoured |

So the relay is upgraded and configured before the writers start naming destinations.

---

## 7. RabbitMQ

`tandem-rabbitmq` needs no change to route: the application's `RabbitRouter` can use the core factory and take its
result as the routing key, on the configured exchange. The CloudEvents envelope drops the header there too,
because `tandem-cloudevents` does it for both transports, once the application runs that library at 1.1.

A factory of its own on `RabbitRouter` would raise the connector's floor to 1.1. It waits for a request.

---

## 8. Rejected alternatives

- **A relay-wide mode that uses `aggregate_type` as the topic.** It applies to every row, so an outbox holding
  both kinds would still need a router of its own.
- **A column.** It would be a schema change, read by every version, for a value most rows never carry.
- **On by default.** A row would then choose where a relay writes without the relay's operator having agreed.
- **Failing a row whose destination is not honoured.** It would block aggregates for a missing setting, where
  the `WARN` names it.
- **A list of allowed destinations.** The broker already has one, in its topics and ACLs; a second in Tandem's
  configuration would have to be kept in step with it.
- **Choosing the key or the partition.** It would break ordering per aggregate, which every Tandem contract
  states.

---

## 9. What changes

| Where | Change |
|---|---|
| `tandem-core` | `TandemHeaders.DESTINATION`, `TopicRouter.fromHeaderOr`; the raw envelope drops the header |
| `tandem-cloudevents` | the header is not passed through |
| `tandem-test` | the encoder contract kit accepts an encoder that drops the header |
| `tandem-spring-relay` | `tandem.kafka.topic-from-header` and the `WARN` |
| `tandem-spring-modulith` and its sample | the recorder writes the destination; the sample's relay honours it |
| Documents | HLD-spring-modulith §6, §12, §13; LLD-core; LLD-kafka §5; LLD-spring-config; the guide |

The schema, the Admin API contract and the messages of every existing application stay as they are.

**Tests.** The table of §4, each row of it. One outbox with both kinds of row reaches both topics on a real broker,
keyed by the aggregate, without the header on the wire; the raw envelope's half is a unit test. The Modulith integration test reaches the
target named in `@Externalized` next to a row of another tier.
