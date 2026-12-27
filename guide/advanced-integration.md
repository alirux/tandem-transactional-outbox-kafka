# Advanced Integration

---

## 0. Who this page is for

The basics are in place and you want to go further: control exactly how events reach Kafka, write
events in other ways than a plain insert, work with the outbox from your own code, or replace one of
Tandem's defaults with something of yours.

!!! question "The question this page answers"
    **Which knobs and extension points does Tandem offer once the defaults stop being enough, and how
    do I use each one?**

Each section stands on its own; read the ones you need.

---

## 1. The Kafka producer

The relay publishes through an ordinary Kafka producer, and you configure it with ordinary Kafka
properties: under `tandem.kafka.producer.*` in Spring, or as the `Map` given to `KafkaRelay` in plain
Java.

```yaml
tandem:
  kafka:
    source: /orders/service
    producer:
      bootstrap.servers: kafka-1:9093,kafka-2:9093
      security.protocol: SASL_SSL
      sasl.mechanism: PLAIN
      sasl.jaas.config: "org.apache.kafka.common.security.plain.PlainLoginModule required username='...' password='...';"
      ssl.truststore.location: /etc/tandem/truststore.jks
      compression.type: lz4
```

Anything the Kafka client understands is passed through as it is: security, compression, timeouts,
client id. Keep credentials in your secret store and inject them as you would for any other Kafka
client; Tandem never logs them.

### 1.1 The settings Tandem protects

Delivery guarantees rest on a few producer settings, so Tandem sets them itself and **refuses to
start** (with a `TandemConfigurationException` naming the setting) if you weaken them.

| Property | Tandem's value | Why it is protected |
|---|---|---|
| `enable.idempotence` | `true`. Setting `false` is refused. | The producer's own retries must not duplicate or reorder a batch. |
| `acks` | `all`. Anything other than `all` or `-1` is refused. | A row is marked `DONE` only after a durable acknowledgement. `0` or `1` could acknowledge before the write is replicated, and lose the event. |
| `max.in.flight.requests.per.connection` | At most `5`. A higher value is refused. | Idempotent ordering needs it. |
| `retries` | A very large number by default. | Transient errors are retried by the producer, within the time limit below. |
| `delivery.timeout.ms` | `30s` unless you set it. | Caps how long the producer keeps retrying one send. It must stay **below** the relay's `row-lease` (see [Reliability](reliability.md#25-a-relay-that-crashes-mid-send)). |
| `max.block.ms` | `10s` unless you set it (**Since 1.1**; Kafka's own 60 seconds in 1.0). | How long one send may wait for the topic's metadata, or for room in the producer's buffer, before `delivery.timeout.ms` starts. The worker waits with it. The relay's `row-lease` should be longer than the two together: a shorter one is reported with a warning at startup. |

Two more details. The key and value serializers are fixed (a string key and a byte array value, which
is what the CloudEvents binding produces) and are not yours to set. And when you do not set
`delivery.timeout.ms`, Tandem raises its default as far as Kafka's own rule requires (the timeout must
be at least `linger.ms + request.timeout.ms`), so a Kafka client upgrade cannot break producer
construction.

---

## 2. Topics, keys and partitions

### 2.1 Which topic

By default the topic comes from the **aggregate type**: kebab-cased, plus a suffix.

| Aggregate type | Topic (default suffix `-topic`) |
|---|---|
| `Order` | `order-topic` |
| `OrderLine` | `order-line-topic` |

Change the suffix with `tandem.kafka.topic-suffix`. To route differently, supply your own
**`TopicRouter`**: a function from the stored row to a topic name.

=== "Spring Boot"

    Define a bean; it replaces the default.

    ```java
    @Bean
    TopicRouter topicRouter() {
        return record -> switch (record.aggregateType()) {
            case "Order", "OrderLine" -> "orders";
            case "Customer" -> "customers";
            default -> record.aggregateType().toLowerCase() + "-events";
        };
    }
    ```

=== "Plain Java"

    ```java
    TopicRouter router = record -> record.aggregateType().equals("Order") ? "orders" : "other-events";

    OutboxDispatcher kafka = new KafkaRelay(producerConfig, router, KafkaRelayConfig.of("/orders/service"));
    ```

The router receives the whole stored row, but routes by **aggregate type**, not by the finer event
type, on purpose: the topic is a property of the kind of thing, not of what happened to it. A router
that throws makes the row fail permanently.

An event that belongs to no aggregate still needs an aggregate type, since the column is required and
the topic comes from it. Name the stream the event belongs to: `Notification`, `ScheduledReport`,
`AuditEntry`. Events of one such type share a topic, as `Order` events do, whatever id each one carries
(§2.4). If those events should land on a topic that already exists, route that type there with a
`TopicRouter`.

### 2.2 A topic chosen by the writer

**Since 1.1.** The code that writes the event can name its topic, for the one event that belongs
elsewhere or when it already knows the name:

```java
OutboxMessage.builder()
        .aggregateType("Invoice")
        .aggregateId(invoice.id())
        .header(TandemHeaders.DESTINATION, "billing.invoices")   // the topic, exactly as written
        ...
```

The relay follows it only when told to. Events that name no topic keep the rule of §2.1, so both kinds
share one outbox.

=== "Spring Boot"

    ```yaml
    tandem.kafka.topic-from-header: true
    ```

=== "Plain Java"

    ```java
    TopicRouter router = TopicRouter.fromHeaderOr(TopicRouter.kebabWithSuffix("-topic"));
    ```

- **Configure the relay first**, then the code that names topics. Without the setting, the Spring Boot
  relay uses the rule of §2.1 and logs one warning. A plain Java relay without `fromHeaderOr`, or a
  `TopicRouter` of your own that does not use it, ignores the name silently; so does a 1.0 relay, which
  also passes the header on to the consumer.
- **Create the topic, and turn off your cluster's auto-creation** (`auto.create.topics.enable=false`).
  With it on, a misspelled name becomes a new topic nobody reads, and the event counts as delivered.
  With it off, the event is retried and then marked `FAILED`, where you can see it. Until then each
  attempt holds up its worker for up to `max.block.ms`, as any missing topic does.
- **Take the name from your code or configuration**, never from user input.
- **Keep one aggregate on one topic if its order matters.** The key is still the aggregate id, but a
  consumer sees the order only within each topic.

The header itself does not reach the consumer, with the default envelope or the raw one. An
[encoder of your own](message-format.md) names its destination itself: to follow the writer's choice it
must ask a `TopicRouter`, and it should leave the header out of the message.

A replayed event goes to the topic it was written with.

### 2.3 The key, and what it means for partitions

The Kafka **key is always the aggregate id**. That is what puts all events of one aggregate on one
partition, in order, while different aggregates spread over the partitions. Two consequences follow.

- **Tandem does not create topics.** Create them with the partition count your consumers need, or rely
  on your cluster's auto-creation.
- **Adding partitions later changes which partition a key maps to.** This is how Kafka works, not
  something Tandem controls: after the change, an aggregate's new events can land on a different
  partition from its old ones, and a consumer reading in parallel may see the two interleaved. Choose
  the partition count with room to grow, or plan the change.

### 2.4 The aggregate id is the ordering key

Despite its name, `aggregate_id` is more than the id of a domain aggregate: it is **the ordering key**.
Everything Tandem orders, it orders by that value and by nothing else. Events sharing it go out one at
a time, in the order they were written, through one bucket and onto one Kafka partition; events with
different values have no order between them. So the question to ask is not "which aggregate is this
about?" but "**which events must this one never overtake?**"

| What the events need | Key to use | What follows |
|---|---|---|
| Ordered with the other events of one domain object | The object's id (`order-7`) | The common case. One object's events form one chain. |
| Ordered with each other, with no domain object behind them (successive runs of one job) | One **stable synthetic id** per stream (`scheduled-report:daily-close`) | The whole stream is one chain, on one bucket and one partition: fine at low volume, a bottleneck if the stream carries much of your traffic. |
| No order at all (unrelated notifications) | A **fresh random id** per event (a UUID) | Full parallelism. The id says nothing to the consumer, so carry any real id in the payload or a header. |

The last two cases are written `unsequenced()`: with no domain object, there is no version to number
the events with. The
[Adoption Guide](adoption.md#6-events-with-no-natural-aggregate-batch-jobs-notifications-fire-and-forget)
goes through the three cases in detail, including an event about an aggregate that does not need the
aggregate's order.

### 2.5 Hot keys and the partition count

One key is one lane, end to end: one bucket in the relay, one partition in Kafka, one consumer thread
behind it. A key that carries much of the volume caps throughput at that lane however many workers,
partitions or consumers you add ([Performance and Sizing](performance-and-sizing.md#4-when-you-need-more-throughput)).

- **A constant key is the extreme case.** A key that is the same for every event (a fixed string, the
  service name, a tenant id when there is one tenant) turns the whole outbox into one chain and one
  partition. Use a constant only for a stream that genuinely needs total order and is small.
- **Recognising a hot key.** The symptom is a backlog that grows on a few buckets while the others stay
  empty. Under `LEASE`, `tandem-cli relay buckets` (or `GET /relay/buckets`) shows the pending count per
  bucket. To see which keys are behind it, count the waiting rows per key in the database:

    ```sql
    SELECT aggregate_id, count(*) AS pending
      FROM tandem_outbox
     WHERE status = 0          -- PENDING
     GROUP BY aggregate_id
     ORDER BY pending DESC
     LIMIT 10;
    ```

    On the Kafka side, the same key shows as one partition whose consumer lag grows while the others
    keep up.
- **The partition count.** Tandem does not choose it. It bounds how many consumers of one group can
  work in parallel, so size it from the consumer parallelism you expect to need, with room to grow,
  since raising it later moves keys between partitions (§2.3). More partitions do not help a hot key:
  its events stay on one partition whatever the count.

---

## 3. Writing several events at once

`OutboxRepository` has a second method for a transaction that produces more than one event:

```java
outbox.insertAll(List.of(placed, reserved, notified));
```

It inserts them in order, in your transaction. If any message asks for the write lock
(`lockedWrite()`), the locks the batch needs are taken **in sorted aggregate-id order** before any row
is inserted, which prevents two such transactions from deadlocking each other. Across separate
`insert` calls in one transaction that ordering is yours to keep.

---

## 4. The other ways to write an event

[Getting Started](getting-started.md#52-insert-it-inside-your-transaction) shows the explicit insert and
the template. There are two more, for code that already has a shape they fit. The
[Adoption Guide](adoption.md#31-which-write-side-tier) helps you choose; this is how each one works.
All of them insert in **your transaction**, and all use the same messages as before.

### 4.1 `@TransactionalOutbox`: the aggregate carries its events

Your aggregate implements `TandemAggregate`, exposing the messages its mutations produced. A method
annotated `@TransactionalOutbox` opens a transaction, and after the method returns, Tandem reads the
pending messages of the aggregate it returned and inserts them, still inside that transaction.

```java
final class Order implements TandemAggregate {

    private final List<OutboxMessage> pending = new ArrayList<>();

    void place() {
        pending.add(OutboxMessage.builder()
            .aggregateType("Order")
            .aggregateId(id)
            .type("com.acme.order.placed")
            .unsequenced()
            .payload(json(this))
            .contentType("application/json")
            .build());
    }

    @Override
    public Collection<OutboxMessage> pendingOutboxMessages() {
        return pending;
    }
}

@Service
class OrderService {

    @TransactionalOutbox
    public Order place(String id) {
        Order order = store.load(id);
        order.place();
        store.save(order);
        return order;                 // the annotation extracts and inserts its events
    }
}
```

The annotation is a `@Transactional` with every attribute you would expect (`rollbackFor`,
`isolation`, `timeout`, `transactionManager`), so a method never needs both. Where the application has
several transaction managers, name the one bound to the `DataSource` Tandem writes to:
`@TransactionalOutbox(transactionManager = "ordersTx")`. It also accepts an optional
`aggregateType = "Order"`, which fails the insert if a message carries a different one. The method may
return one aggregate or an `Iterable` of aggregates. The annotation needs Spring AOP and AspectJ on the
classpath, which your Boot version's AOP starter provides.

Within one transaction each pending message is written **once**: an annotated method that calls another
and returns the same aggregate does not write the first method's events a second time, while two changes
that produce equal messages remain two events. Across operations, build each aggregate's pending list
**fresh**: an aggregate kept and returned again by a later transaction would have its old events
inserted again.

### 4.2 Spring application events: existing `publishEvent` calls

If your code already publishes domain events with Spring's `ApplicationEventPublisher`, register an
`OutboxEventMapper` for the event type and change nothing at the call site.

```java
record OrderNoted(String orderId) {}

@Component
class OrderNotedMapper implements OutboxEventMapper<OrderNoted> {

    @Override
    public Collection<OutboxMessage> map(OrderNoted event) {
        return List.of(OutboxMessage.builder()
            .aggregateType("Order")
            .aggregateId(event.orderId())
            .type("com.acme.order.noted")
            .unsequenced()
            .payload(json(event))
            .contentType("application/json")
            .build());
    }
}

@Transactional
public void note(String id) {
    events.publishEvent(new OrderNoted(id));      // becomes an outbox row, in this transaction
}
```

The mapper is what opts an event type in: an event with no mapper is left alone, so unrelated events
are never touched. A mapper may return several messages for one event. You can also publish an
`OutboxMessage` itself as the event. The listener runs inline, so it **requires an active
transaction** and fails immediately if there is none, rather than inserting under autocommit.

---

## 5. Object payloads and the serializer

The template and the collector's `record(...)` methods take an **object** and serialize it for you,
through a `PayloadSerializer`. The interface is two methods:

```java
public interface PayloadSerializer {
    byte[] serialize(Object payload);        // must produce valid JSON
    String contentType();                    // stored as the row's content type
}
```

Tandem contributes a Jackson serializer whenever Jackson is on the classpath, Jackson 2 or Jackson 3,
and it serializes with **the mapper your application renders its HTTP responses with**, so the payload
follows the JSON settings you already have (`spring.jackson.*`, your own mapper bean):

- On **Spring Boot 4** that is Jackson 3's `JsonMapper`. If you opted back into Jackson 2
  (`spring-boot-jackson2`) and set `spring.http.converters.preferred-json-mapper=jackson2`, it is
  Jackson 2's `ObjectMapper` instead, as for Spring's own converters.
- On **Spring Boot 3** it is your `ObjectMapper`.
- With no mapper bean at all, Tandem uses a plain mapper of the generation on the classpath.

To serialize some other way, supply your own serializer as a bean:

```java
@Bean
PayloadSerializer payloadSerializer(MyCodec codec) {
    return new PayloadSerializer() {
        public byte[] serialize(Object payload) { return codec.toJson(payload); }
        public String contentType() { return "application/json"; }
    };
}
```

A bean of your own always wins over the default. In plain Java there is no default at all: pass bytes
straight to the message builder, or implement this interface around whichever library you use.

---

## 6. Working with the outbox from your own code

The [Admin API](admin-api.md) and the [CLI](cli.md) are the operator's tools. When your own code needs
the same operations, the services behind them are plain classes in `tandem-jdbc`, built from a
`DataSource`, with no HTTP in between. Use a plain, non-transaction-aware `DataSource` here: these are
administrative operations, not part of a business transaction.

```java
ReplayService replay = new JdbcReplayService(dataSource);
DiscardService discard = new JdbcDiscardService(dataSource);
OutboxQuery query = new JdbcOutboxQuery(dataSource);
```

**Read the outbox:**

```java
Map<OutboxStatus, Long> counts = query.statusCounts();

List<OutboxRowView> failed = query.search(OutboxSearchCriteria.builder()
    .status(OutboxStatus.FAILED)
    .aggregateType("Order")
    .limit(100)
    .build());

Optional<OutboxRowDetail> detail = query.findById(7);       // with payload and headers
```

`search` returns rows in ascending id order. To read the next page, pass the last id you received as
`afterId(...)` in the next criteria.

**Replay:**

```java
ReplayResult preview = replay.replay(ReplayCriteria.builder()
    .aggregateType("Order")
    .statuses(Set.of(OutboxStatus.FAILED))
    .dryRun(true)
    .build());
System.out.println(preview.matched() + " rows would be replayed");
```

`ReplayCriteria` selects by aggregate id, aggregate type, id range (`fromId`, `toId`) and a set of
statuses, and requires at least one of them; it cannot be built empty. `dryRun(true)` reports what
would match without changing any row. Without statuses it takes `DONE` and `FAILED` rows only. **Since 1.1** it
also replays a `DISCARDED` row, only when you list that status.

**Discard** a `FAILED` row, with the same effect and the same warning as through the API (it skips the
event, and no replay can put that aggregate back in order):

```java
boolean discarded = discard.discard(7, "obsolete event");   // false if it is not FAILED
```

**Read and steer the relay.** The relay endpoints of the Admin API have two services of their own,
built the same way:

```java
RelayQuery relayQuery = new JdbcRelayQuery(dataSource);
RelayControl relayControl = new JdbcRelayControl(dataSource);

RelayStatusView status = relayQuery.status();   // alive, paused, bucket count, uncovered buckets, workers
relayControl.pauseAll();                         // relays pause at their next refresh
relayControl.resumeAll();
```

A relay follows these only when it was built with a `JdbcRelayControlSource`, as in
[Reliability](reliability.md#33-single-and-lease); the Spring module wires one by default. The
whole-relay operations work in every coordination mode. The per-bucket ones (`buckets`, `bucket`
and `workers` on `RelayQuery`; `pauseBucket`, `resumeBucket` and `releaseBucket` on `RelayControl`)
mean something only under `LEASE`, where instances share the buckets: check
`relayQuery.coordinationMode()` first, as the Admin API does before it answers them.

These services do the work and nothing more. The Admin API adds an audit log line with the acting user
around each write; calling the services directly does not, so log what you do.

---

## 7. Replacing a default

Most of Tandem's behavior sits behind a small interface with a default you can swap. In Spring, define a
bean of the type and the default steps aside. In plain Java, hand your implementation to the
constructor that takes it.

| Extension point | What it is for | Spring | Plain Java |
|---|---|---|---|
| `TopicRouter` | Which topic a row goes to (§2). | Bean | `KafkaRelay` constructor |
| `PayloadSerializer` | Object to JSON bytes (§5). | Bean | Yours to call |
| `MessageEncoder` | The whole message format, see [Message Format](message-format.md). | Bean | `KafkaRelay.builder` |
| `TandemMetrics` | Where the relay's measurements go. | Bean | `WorkerPool.builder` |
| `TracePropagator` | What is captured at write time for tracing. | Bean | `JdbcOutboxRepository.builder` |
| `TandemSpanRecorder` | The relay's publish span. | Bean | `KafkaRelay.builder` |
| `BackoffStrategy` | The wait between retries. | No property | `WorkerPool.builder` |
| `FailureHandler` (**Since 1.1**) | What happens to an event that can no longer be delivered (§7.1). | Bean | `WorkerPool.builder` |

**Your own metrics.** `TandemMetrics` has a default (empty) method for each measurement, so you
override only what you want, **and `isEnabled()` must return `true`**: the relay skips every metric call
while it is false.

```java
class MyMetrics implements TandemMetrics {
    @Override public boolean isEnabled() { return true; }
    @Override public void recordLagAgeSeconds(double age) { myGauge.set(age); }
    @Override public void incrementRetry() { myCounter.increment(); }
}
```

If you use Micrometer, `tandem-micrometer` already does this (see
[Observability](observability.md#3-metrics)).

**Your own retry wait.** `BackoffStrategy` is one method, from the number of attempts made so far to a
delay. The default is the full-jitter ladder of [Reliability](reliability.md#21-one-delivery-step-by-step):

```java
BackoffStrategy steady = attempts -> Duration.ofSeconds(Math.min(60, 2L << attempts));

WorkerPool relay = WorkerPool.builder(store, kafka, cfg)
    .backoff(steady)
    .build();
```

**The ordering detector.** The relay watches the order it publishes each aggregate's events in, and
reports a write side that broke the ordering rule (an `ERROR` and a metric). It is on by default
because that defect is otherwise invisible. Switch it off only where writers to one aggregate are
serialized by construction:

```yaml
tandem:
  relay:
    order-violation-detection: false
```

Its reach is limited (it forgets what it published across a relay restart, a bucket rebalance and
after tracking a very large number of aggregates), so a quiet detector is not proof of a correct write
side. That is covered in [Observability](observability.md#34-what-the-metrics-cannot-tell-you).

### 7.1 Your own answer to a failed event

**Since 1.1.** When an event's retries are over, the relay can ask your code what to do with it: **block** its
aggregate, as it does by default, or **discard** the event and go on. For the common case, a list of
aggregate types is enough and needs no code: read
[Discarding an event instead of blocking](reliability.md#27-discarding-an-event-instead-of-blocking) first, for what a
discard costs your consumers. Write a `FailureHandler` when the choice depends on more than the type.

Here every price quote may be skipped, whatever the reason it failed, because the next one replaces it:

```java
@Bean
FailureHandler failureHandler() {
    return failure -> failure.record().aggregateType().equals("PriceQuote")
        ? FailureDecision.discard("The next quote replaces it")
        : FailureDecision.block();
}
```

In plain Java, pass it to `WorkerPool.builder(store, kafka, cfg).failureHandler(...)`. In Spring a bean decides
alone, and `tandem.relay.discard.aggregate-types` is then ignored, with a warning at startup.

`FailedDelivery` gives you the row (`record()`, payload and headers included), the error, the attempts made,
`isPermanent()`, and `isMessageFault()`, which is `true` when the message itself is what cannot be
delivered. **Look at `isMessageFault()` unless you mean to skip events during an outage too**: the example
above does, since a broker that is down long enough uses up the attempts of healthy events.

What to know before you write one:

- **It must be quick.** It runs on the relay worker's thread, so the worker's other aggregates wait for it. Any
  I/O needs a timeout of its own, of a few seconds: Tandem sets none.
- **It must be thread-safe**: one instance serves every worker.
- **It may be asked twice** about the same event, if the relay dies before it writes your answer. A side
  effect has to tolerate a repetition.
- **It can never lose an event by failing.** An exception, or a `null` answer, blocks the row, and the log says so.
- **The guard still applies.** Your handler answers what it wants; past the limit the relay blocks instead.
- **The reason is stored with the row** and shown by the Admin API: no personal data, no payload.
- **A discarded event may have been delivered**, when it is the attempts that ran out: an acknowledgement can be lost.
- **It is not asked about every failed row.** When a relay dies during the last attempt of a row, there is no error to
  judge, and the row stays `FAILED` for an operator.

You can test a handler alone: build its argument with
`FailedDelivery.builder().record(row).error(error).build()` and check the decision it returns.

### 7.2 A dead letter

**Since 1.1.** Tandem has no dead letter of its own. A handler can keep a copy of the event before it is
discarded, with `discardAfter`: the relay runs your action **only once the guard has admitted the discard**, and
discards the event only if the action succeeds. If it throws, the row is blocked, so an event that could not be
copied is not lost.

```java
class DeadLetter implements FailureHandler {

    private final Producer<String, byte[]> producer;

    DeadLetter(Producer<String, byte[]> producer) {
        this.producer = producer;
    }

    @Override
    public FailureDecision onFailure(FailedDelivery failure) {
        if (!failure.isMessageFault()) {
            return FailureDecision.block();                 // the broker or the configuration, not this event
        }
        return FailureDecision.discardAfter("Copied to dead-letters", () -> copy(failure.record()));
    }

    private void copy(OutboxRecord row) throws Exception {
        var copy = new ProducerRecord<>("dead-letters", row.aggregateId().value(), row.payload());
        copy.headers().add("outbox-id", Long.toString(row.id()).getBytes(StandardCharsets.UTF_8));
        producer.send(copy).get(3, TimeUnit.SECONDS);       // never wait without a limit
    }
}
```

- **Bound the whole wait.** `get(3, SECONDS)` covers the acknowledgement, but `send` itself can wait for the
  topic's metadata for `max.block.ms`, a minute by default: give this producer its own configuration, with
  `max.block.ms` at 2000.
- **The topic must accept what the first one refused.** An event that is too large for its topic is usually too
  large for another topic of the same cluster: raise `max.message.bytes` on the dead letter topic and
  `max.request.size` on this producer. If you do not need a topic, **a table is the simpler place**: make
  the outbox row's id its primary key, insert with `ON CONFLICT DO NOTHING`, and set a query timeout.
- **Expect a copy twice, or beside a row that is still in the outbox**: the relay can stop after the copy, or the
  wait can end just before the acknowledgement arrives. `outbox-id` is what tells a repetition.
- **If the dead letter is down, the guard trips** after ten failed copies, although nothing was discarded. The rows
  are blocked and safe, and the relay stops spending seconds on each of them.
- **The copy holds the payload**: give it a retention and an access control
  ([Personal Data](personal-data.md#3-how-long-the-outbox-keeps-it)).
