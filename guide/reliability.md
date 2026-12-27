# Reliability and Topology

---

## 0. Who this page is for

You have Tandem running and now you want to know what it does **when things go wrong**, and how to
**arrange it in your deployment**: which process runs the relay, what happens with several
instances, what the bucket count really is, and what Tandem keeps in your database and for how long.

!!! question "The question this page answers"
    **What does Tandem guarantee under failure, how do I shape the deployment around it, and what
    must I never change?**

It builds on [Getting Started](getting-started.md) and assumes Kafka as the destination.

---

## 1. What is guaranteed, in four lines

- **At least once.** An event is marked `DONE` only after Kafka has durably acknowledged it. A relay
  that dies between the acknowledgement and that update publishes the event again on restart: a
  **duplicate**, never a loss.
- **In order, per aggregate.** Events of one aggregate are published in the order they were written.
  Events of different aggregates have no order between them, by design.
- **A failure stops the aggregate, not the relay.** An event that cannot be delivered blocks the
  events behind it **for the same aggregate** and nothing else.
- **Nothing is skipped silently.** Skipping an event is a decision an operator takes explicitly, with
  a reason, through the [Admin API](admin-api.md#33-recovering-messages), or, **since 1.1**, one your
  application takes in advance for the events it names (§2.7). The relay never takes it by itself.

Everything below is how those four lines hold up when Kafka, the database or a relay instance fails.

---

## 2. Failure handling

### 2.1 One delivery, step by step

When the relay claims a row it sends it to Kafka and waits for the acknowledgement. Then one of
three things happens:

| Outcome | What Tandem does |
|---|---|
| Kafka acknowledges | The row becomes `DONE`, and the relay moves to the next event of that aggregate. |
| The send fails in a way that may pass | The row goes back to `PENDING`, scheduled for a later attempt after a **backoff**. Each failure counts as an attempt. |
| The send fails in a way that will never pass, or the attempts run out | The row becomes `FAILED`. Its aggregate is blocked until an operator resolves it, unless you have said that such an event may be discarded (**Since 1.1**, §2.7). |

The backoff is **exponential with full jitter**: the wait before the next attempt is a random value
between zero and `min(5 minutes, 1 second × 2^attempts)`. The attempt budget is `tandem.relay.max-attempts`,
**10** by default. Both the delay and the number of attempts are counted per row, and a replay gives a
row a fresh budget.

### 2.2 What is retried and what fails at once

Tandem sorts each Kafka error into one of two classes.

| Class | Errors | Result |
|---|---|---|
| **Transient**, retried | Timeouts, not enough replicas, leadership changes and any error Tandem does not recognize. | Backoff and retry, until the attempts run out. |
| **Permanent**, fails at once | Record too large, serialization failure, authorization or authentication failure, an invalid topic, an unsupported protocol version. | The row becomes `FAILED` immediately: retrying a problem that cannot pass only keeps the aggregate blocked for longer. |

A failure to **build the message** (an event that cannot be encoded, or a topic that cannot be chosen)
is treated as permanent too, since encoding the same row again fails the same way.

A row that fails for good stops its aggregate until somebody acts. **Since 1.1** you can let the relay go on
without some of these events instead: see [§2.7](#27-discarding-an-event-instead-of-blocking).

Every failure is logged with the row id, the aggregate and the topic (see
[Observability](observability.md#24-the-lines-worth-knowing)), and a `FAILED` row shows up in
`tandem.outbox.failed.count`.

### 2.3 Kafka unavailable for a while

The producer has its own retry window, capped by `delivery.timeout.ms` (30 seconds by default), and
Tandem's ladder sits on top of it. With the defaults, ten attempts, each waiting out the producer's
timeout and then a backoff, add up to **on the order of ten minutes**. If Kafka is unreachable for longer than that, rows start to run out of
attempts and become `FAILED`, and their aggregates block even though the cause was not the events at
all.

A send can also fail before that window starts: without the topic's metadata (the topic does not exist,
or Kafka was already unreachable when the relay started) it waits for the producer's `max.block.ms`
alone. That is 10 seconds by default **since 1.1**, against 60 in 1.0, so such a row can use up its
attempts sooner: ten attempts add up to about six minutes with the defaults.

That is deliberate: a relay that retried forever would hide a real poison message. The right response
is to plan for it:

- **Alert on `failed.count`** (see [Observability](observability.md#33-alerts-worth-having)) so you
  hear about it.
- **After the outage, replay what failed.** One bulk replay resets every `FAILED` row back to
  `PENDING`, and the relay delivers them in their original order:

    ```bash
    tandem-cli outbox replay-bulk --status FAILED --dry-run     # count first
    tandem-cli outbox replay-bulk --status FAILED --yes
    ```

- **If your Kafka maintenance windows are longer than the ladder, raise `max-attempts`.** More
  attempts stretch the ladder; the cost is that a genuine poison message takes longer to surface.

The events written during the outage are not lost in any of this: they sit in the outbox as `PENDING`
and go out as soon as the relay can send.

**When only some partitions stop answering** (a broker that hangs, a partition without enough replicas),
**since 1.1** the others keep flowing. A worker has a limited number of sends in flight, shared by all
partitions: if those to a stopped partition kept their places, none would be left for the healthy ones. So:

- **A send unanswered for a second stops holding its place.** The worker claims other events meanwhile, up
  to five times `tandem.relay.batch-size` rows in flight.
- **Events for a partition that has stopped wait in the outbox** instead of being sent. They go back to
  `PENDING` with a later `nextAttemptAt` and **no attempt counted**, so a long outage uses up the attempts of
  the few events that test the partition, not those of every event behind it. The wait grows with the
  outage, from 1 second to 5 minutes, and ends early when that partition answers again.

Order holds throughout: an event that waits still blocks the later events of its aggregate. Three things to
know:

- **When a partition answers again, its waiting events go out at once**, with whatever capacity the relay has
  to spare. While other events want to go out too, those that waited take one place in five, so a healthy
  partition may still slow down while a long backlog drains.
- **Your database works harder while it lasts**
  ([Performance and sizing](performance-and-sizing.md#6-what-quietly-costs-you-capacity)).
- **The relay must be able to tell an event's partition.** With a `partitioner.class` of your own, or
  `partitioner.ignore.keys`, it cannot, and only the first rule applies. The same goes for
  `tandem-rabbitmq` and for a dispatcher of yours that does not implement `stopped`. The healthy
  partitions then hold out for less: once the five batches are full, they wait too.

There is nothing to configure. The relay logs `Kafka partition stopped answering` and
`Kafka partition no longer stopped`, with the topic and the partition, and counts the stopped ones in
`tandem.outbox.destination.stopped`. A very long outage can still build a backlog large enough to slow the healthy
partitions too, or stop them: [the alerts that tell](observability.md#33-alerts-worth-having). In 1.0 the unanswered sends hold the
workers, and the healthy partitions wait with the others.

### 2.4 The database unavailable

Your own transactions fail while the database is down, exactly as they would without Tandem, so no
outbox row is written for a change that did not commit. On the relay side, every housekeeping task
that cannot reach the database logs an `ERROR` and tries again on its next tick, and a worker that
hits an unexpected error is restarted by the relay. When the database is back the relay resumes on its
own, with nothing to reset.

### 2.5 A relay that crashes mid-send

A row being sent is `IN_FLIGHT` under a **row lease** (`tandem.relay.row-lease`, 60 seconds by
default). If the relay dies, the lease expires, the row is reclaimed and goes back to `PENDING`, and
it is sent again. That is where duplicates come from, and it is what `tandem.outbox.lease_expired.count`
counts.

How many can repeat: **since 1.1**, the relay claims up to `tandem.relay.max-rows-per-aggregate` **consecutive events of
one aggregate** at once (16 by default) and sends them one after another, marking the acknowledged ones
`DONE` on its next pass. A crash in between can therefore send **up to `max-rows-per-aggregate` (16 by
default) events per aggregate** again, in their original order. That is the bound to
size your consumer's deduplication for (with 1.0 it was one event per aggregate); it is never a loss and never a reorder of first deliveries.
Over all its aggregates, a worker has at most `batch-size` rows in flight, and up to five times as many while
Kafka leaves sends unanswered (**since 1.1**, [§2.3](#23-kafka-unavailable-for-a-while)).

There is one hard rule tying this to Kafka: **the row lease must be longer than the producer's
`delivery.timeout.ms`**. Otherwise a lease could expire while its send is still legitimately in
progress and the row would be delivered twice for no reason. Tandem checks this at startup, refuses to
run if it is violated, and the error tells you the values and a recommended minimum (twice the delivery
timeout). It reads the timeout the producer will actually use, including one Tandem raised itself to
satisfy Kafka's own floor, so a client upgrade cannot silently break it.

A send may also wait **before** that timeout starts, up to the producer's `max.block.ms`, when the
producer has no metadata for the topic or its buffer is full. **Since 1.1** Tandem sets `max.block.ms`
to 10 seconds unless you set it, and a worker sends a claimed event only while its lease leaves room for
the two together; the events it cannot send in time go back in the queue with no attempt counted. A lease that is too short for
both is reported with a warning at startup, not refused. In 1.0 a missing topic could hold a batch past
its lease, and the events behind it could be delivered twice.

**Recovering faster after a crash.** The events of an aggregate that a crashed relay was sending stay
held until their row lease expires, and the aggregate's later events wait behind them. With the default
60 second lease that is about a minute. A shorter lease frees them sooner: with
`tandem.relay.row-lease: 45s` (`.rowLease(Duration.ofSeconds(45))`) and the producer's timeouts at their
defaults (10 seconds of `max.block.ms`, 30 of `delivery.timeout.ms`), the aggregates a killed relay held were free again
after 47 to 48 seconds, against 60 to 62 seconds with the default lease (measured with the benchmark's
crash scenario, S5: 1 000 events/s, the relay process killed with `SIGKILL`, two runs each). Keep the lease
longer than the two timeouts together.

The price is paid when a relay is not dead but paused (a long garbage collection, a frozen VM) for longer
than the lease. Its rows are reclaimed and sent again by another relay; when the paused one resumes it
can still send its own copy, which then arrives **after newer events of the same aggregate**. A consumer
that deduplicates on the event id, or drops any `seq` at or below the last one it applied, is not
affected; one that does not deduplicate sees an old event again after newer ones. The default lease has
the same risk for pauses longer than 60 seconds, so the choice is how long a pause you want to cover
against how long a crash holds its aggregates.

### 2.6 Stopping cleanly

A normal shutdown (`relay.stop()` in plain Java, the application shutdown in Spring) stops taking new
work, waits up to 5 seconds for the sends in flight to be acknowledged and records them, puts back in
the queue the events it had claimed but not yet sent, and under `LEASE` coordination releases the
buckets the instance owned so that others take them over at once. A send still unanswered after those
5 seconds is recovered by its lease, as in a crash. Either way the worst outcome is a duplicate. Waiting
for the sends and putting events back are **Since 1.1**: in 1.0, rows in flight are left to their lease.

### 2.7 Discarding an event instead of blocking

**Since 1.1.** By default nothing is ever discarded: an event that fails for good blocks its aggregate,
because skipping it would break the order Tandem promises. For some events that is the wrong trade. A
note in an activity feed that is too large for its topic should not hold back every later note until
somebody wakes up. For those, you can tell the relay to go on without the event.

**Name the aggregate types that may lose an event:**

=== "Spring Boot"

    ```yaml
    tandem:
      relay:
        discard:
          aggregate-types: [ActivityNote]
    ```

=== "Plain Java"

    ```java
    WorkerPool relay = WorkerPool.builder(store, kafka, cfg)
        .failureHandler(FailureHandler.discardMessageFaults(List.of("ActivityNote")))
        .build();
    ```

Names match exactly, case included, and there is no wildcard. The relay then discards an event of a
listed type only when **the message itself** is at fault: sent again unchanged, to a healthy broker, it
would fail again.

| Failure | An event of a listed type |
|---|---|
| The event is larger than the producer or the topic accepts; a stored `dataschema` that is not a URI; an encoder of yours that throws `OutboxDispatchException.messageFault(...)` | Discarded |
| Everything else: attempts used up, authentication or authorization, an invalid topic, any other failure to build the message | Blocked, as always |

The second row is what protects you in an outage. A missing permission or a broker that is down fails
**every** event, and a rule that discarded those would empty the outbox. With `tandem-rabbitmq` the
setting discards nothing yet, because the connector does not say when a message is at fault. For a rule of
your own, see
[Advanced Integration](advanced-integration.md#71-your-own-answer-to-a-failed-event).

**List a type only if its consumers can live without one of its events.** The later events of the
aggregate arrive without it, and nothing in what they receive says that one is missing. Do not list a type when:

- **its events are changes to add up** (a stock movement, a payment): a consumer that misses one is wrong
  from then on. An event that carries the whole state heals with the next one;
- **its consumers expect `ce_seq` without gaps**: they would wait for one that never comes.

**A guard limits the damage.** A few bad messages are an exception; many at once are an incident, and in an
incident blocking loses nothing. Each relay instance allows **10 discards in any minute**. The next one is
refused, and from then on such events block their aggregates as if no type were listed. They are
`FAILED`, so nothing more is lost, and every other aggregate keeps flowing.

The guard allows discards again **by itself**, after five minutes in which no minute held more than two
requests to discard. The aggregates blocked meanwhile stay blocked: find what the failures had in common
(a topic limit lowered by mistake, say), fix it, then replay them.

The limit and its window are [settings](configuration.md#32-delivery-and-retries). The quiet time is always
five windows, and the calmer rate a fifth of the limit. The guard bounds the loss, it does not prevent it: it
counts per instance and in memory, so three instances allow three times as many and a restart begins from
zero, and a loss of one event an hour never trips it. That is why turning discards on goes with **two
[alerts](observability.md#33-alerts-worth-having)**: `failed.count` does not see a discarded event.

**Seeing and replaying what was discarded.** The relay logs a `WARN` with the row id for each event
(`Outbox row discarded, its aggregate goes on without it`), and the row stays in the outbox as `DISCARDED`,
with its last error and a `discardReason` that begins with `relay: `. If it should have been delivered
after all, fix the cause first, or it may be discarded again, then replay it by name:

```bash
tandem-cli outbox get 1042                                                    # lastError, discardReason
tandem-cli outbox replay 1042
tandem-cli outbox replay-bulk --aggregate-type ActivityNote --status DISCARDED --dry-run
```

It reaches the consumers **after** the later events that have already gone out. This works until the
retention deletes the row, 14 days by default (§5.3). Start from the row ids in the log:
`tandem-cli outbox search --status DISCARDED` lists the rows too, but on a large outbox it reads through
the delivered ones to find them and can be slow.

---

## 3. Deployment topology

Two choices describe a relay deployment, and they are independent.

| Choice | Options |
|---|---|
| **Where the relay runs** | **Embedded** in your application, or **split** into a process of its own. |
| **How instances share the work** | **`SINGLE`**: exactly one relay instance. **`LEASE`**: any number, coordinated through the database. |

Only the write side must run inside your application, because it takes part in your transaction.
Everything else works from the database alone.

| | `SINGLE` | `LEASE` |
|---|---|---|
| **Embedded** | The default: one deployable, one instance hosting the relay. | Your application runs several replicas, each hosting a relay. |
| **Split** | One dedicated relay process. | Several relay processes. |

Guarantees are identical in all four. They are properties of the database, the hashing and the Kafka
settings, not of where the relay runs.

### 3.1 Embedded

The default, and the right one until you have a reason not to. Your application hosts the relay, so it
needs both modules and Kafka on its classpath. This is what
[Getting Started](getting-started.md#6-step-4-start-the-relay) sets up.

### 3.2 Split

Run the relay as its own process when you want your application to stay free of the Kafka client and
its dependency tree, or want the relay to have its own lifecycle and failure domain: a relay restart
or garbage collection pause then never touches request handling.

The two sides share **only the database** and one agreed value, the bucket count (§4). Nothing calls
between them.

=== "Your application (writes)"

    ```kotlin
    dependencies {
        implementation(platform("com.codingful:tandem-bom:x.y.z"))
        implementation("com.codingful:tandem-spring-producer")   // no Kafka client
    }
    ```

    ```yaml
    tandem:
      outbox:
        bucket-count: 256
    ```

=== "The relay (its own application)"

    ```kotlin
    dependencies {
        implementation(platform("com.codingful:tandem-bom:x.y.z"))
        implementation("com.codingful:tandem-spring-relay")
        implementation("com.codingful:tandem-kafka")
        implementation("org.springframework.boot:spring-boot-starter-jdbc")
        runtimeOnly("org.postgresql:postgresql")
    }
    ```

    ```yaml
    spring:
      main:
        web-application-type: none          # nothing to serve
      datasource:
        url: jdbc:postgresql://db:5432/orders
    tandem:
      outbox:
        bucket-count: 256                   # the same value as the write side
      kafka:
        source: /orders/relay
        producer:
          bootstrap.servers: kafka:9092
    ```

The relay is an ordinary Spring Boot application with a `main` and the two Tandem starters. The
schema is applied once, by your own migrations, exactly as for an embedded relay.

Rather not write that application? [The Relay Image](relay-image.md) is the same relay prebuilt as a
container, configured through environment variables. It is built in the repository and released on tags
of its own.

**One image, two roles.** If you prefer to build a single application that can play either role, put
both modules in it and choose with a property: `tandem.relay.enabled: false` loads the module without
starting a relay.

The database schema is the one contract the two sides share. They may run different Tandem versions
for a while, as long as both work against the schema in place (see
[Testing and Upgrades](testing-and-upgrades.md#2-upgrades)).

### 3.3 `SINGLE` and `LEASE`

`SINGLE` is the default and costs nothing: the one instance owns every bucket in memory, and there is
no coordination table to maintain.

`LEASE` is for **more than one relay instance**. Buckets are owned one instance at a time under a
renewable lease stored in the database. If an instance dies its leases expire (30 seconds by default,
`tandem.relay.bucket-lease`) and the survivors take its buckets over, so coverage heals itself. Each
instance also registers itself, so when a new instance starts, the others release a fair share to it.

=== "Spring Boot"

    ```yaml
    tandem:
      relay:
        coordination: LEASE
        instance-id: orders-relay-1        # optional, see below
    ```

=== "Plain Java"

    ```java
    RelayConfig cfg = RelayConfig.builder()
        .bucketCount(256)
        .coordination(Coordination.LEASE)
        .instanceId("orders-relay-1")
        .build();

    BucketSource buckets = BucketSource.forCoordination(cfg, dataSource);
    RelayControlSource control =
        new JdbcRelayControlSource(dataSource, cfg.coordination(), cfg.reclaimInterval());

    WorkerPool relay = WorkerPool.builder(store, kafka, cfg)
        .bucketSource(buckets)
        .controlSource(control)
        .build();
    ```

The **instance id** identifies one running instance and must be **unique** among concurrent ones, at
most 64 characters. Left unset, Tandem derives one from the host, the process and a random suffix.
Set it yourself when you want a stable name in logs, the metrics and the Admin API across restarts,
for example the pod or host name.

Two facts make `LEASE` safe to turn on:

- **One instance under `LEASE` works.** It simply owns every bucket, so enabling it "to be safe" is
  cheap. The default stays `SINGLE` because most deployments never need the extra table traffic.
- **A brief overlap is harmless.** While buckets move between instances, two of them may for a moment
  both consider a bucket theirs. Row-level claiming means the worst case is a duplicate, never a
  reordering.

!!! warning "More than one relay without `LEASE` is a misconfiguration"
    Ordering and single-claim still hold, because they are enforced on the row and not by bucket
    ownership, so it does not corrupt anything. But every instance polls every bucket, which is wasted
    work, and worse, **each instance keeps its own view of what it published**. One aggregate's history
    is split across them, and the detector that reports out-of-order publishing (see
    [Observability](observability.md#33-alerts-worth-having)) goes largely blind, with nothing to tell
    you. If more than one relay runs, use `LEASE`.

**Count the relays your deployment actually runs.** With the relay embedded, every replica of your
application is a relay instance, so scaling the application past one replica means `LEASE`. A rolling
update counts too: it starts the new pod before stopping the old one, which is two relays for a
moment. With a single replica under `SINGLE`, deploy it with `strategy: Recreate` on Kubernetes, or
turn on `LEASE`, which is built for instances coming and going.

The mode is **declared, not detected**, because an instance cannot know whether it is one of several
without the very table `LEASE` provides. The relay records the mode it runs in, so the
[Admin API](admin-api.md#16-two-coordination-modes) knows which per-bucket operations apply.

---

## 4. The bucket count

### 4.1 What it is

Tandem spreads aggregates over a fixed number of **virtual buckets**, `bucket-count`, 256 by default.
When a row is written, its bucket is computed from the aggregate id (a hash of it, modulo the bucket
count) and stored on the row. Every event of one aggregate therefore lands in the same bucket, a
bucket is owned by one worker at a time, and that is what makes the aggregate's events go out in order
with no per-aggregate lock. The hash is computed in Java and is stable across databases and versions,
so an aggregate never changes bucket.

### 4.2 The rules

- **The write side and the relay must use the same value.**
- **It must never change after the first event is written**, because it is baked into every stored
  row. The valid range is 1 to 32,767.
- **The default is right for most deployments.** Leave it unset unless you have a reason.

### 4.3 The startup guard

If the write side used 256 and the relay 512, new rows would land in buckets no worker owns. Nothing
would fail: events would pile up as `PENDING` and delivery would silently stop. Tandem closes that gap
with a check at startup:

- On the **first** start, the value is recorded in the database (the `tandem_meta` table).
- On every later start, on either side, a **different** value is refused, with a message that names
  both values and says which is which.

Spring runs the check for you on both sides. In plain Java, call it once per process at startup,
against the plain `DataSource` and not inside a transaction:

```java
BucketCountGuard.check(dataSource, bucketCount);
```

The guard reads what the first process to start wrote, so it also protects a new environment: whatever
value is configured first becomes the reference.

### 4.4 Changing it

There is **no supported way to change the bucket count** once events exist. Doing it would mean moving
every stored row to a new bucket and coordinating the switch across every writer and relay at once,
which a startup check cannot do safely. The guard's job is to detect a mismatch, never to accept it.
Treat the value as part of your data's identity, choose it before the first deployment, and keep it.

---

## 5. What Tandem keeps in your database

### 5.1 The tables

Tandem writes only its own `tandem_*` tables and never touches a table of yours.

| Table | When | What it holds |
|---|---|---|
| `tandem_outbox` | Always | The events and their delivery state. |
| `tandem_meta` | Always | A few named settings and states: the bucket count, whether the relay is paused, the coordination mode, and the relay's heartbeat. |
| `tandem_bucket_lease` | `LEASE` | Which instance owns which bucket, and until when. |
| `tandem_relay_member` | `LEASE` | Which instances are alive, so the split rebalances when one joins. |

The schema you apply creates all four whether or not you use `LEASE`. The two lease tables simply stay
unused under `SINGLE`.

### 5.2 The life of a row

```mermaid
stateDiagram-v2
    [*] --> PENDING: written in your transaction
    PENDING --> IN_FLIGHT: a worker claims it
    IN_FLIGHT --> DONE: Kafka acknowledged
    IN_FLIGHT --> PENDING: transient failure, backoff
    IN_FLIGHT --> FAILED: permanent failure, or attempts exhausted
    FAILED --> DISCARDED: an operator gives up on it
    IN_FLIGHT --> DISCARDED: the relay gives up on it, if you allow it (since 1.1)
    DONE --> PENDING: replay
    FAILED --> PENDING: replay
    DISCARDED --> PENDING: replay by name (since 1.1)
    DONE --> [*]: cleanup
    DISCARDED --> [*]: cleanup
```

A row is never edited apart from its delivery state. The payload, the headers, the sequence number and
the aggregate stay exactly as your application wrote them, which is what makes replay safe.

The relay discards only the events you allow it to ([§2.7](#27-discarding-an-event-instead-of-blocking)).

Two details worth knowing when you read a row after a replay: its `lastError` is **kept**, so you still
see why it failed, and its `replays` counter records how many times an operator replayed it.

### 5.3 Cleanup and retention

The relay periodically deletes finished rows so the table does not grow forever. It removes rows that
are `DONE` or `DISCARDED` and older than the **retention** period. `FAILED` rows are **never** deleted:
they are waiting for a person.

| Property | Default | Meaning |
|---|---|---|
| `tandem.relay.retention` | 14 days | How long finished rows are kept. Judged on when the row was **created**. |
| `tandem.relay.cleanup-interval` | 15 minutes | How often the cleanup runs. |
| `tandem.relay.cleanup-batch-size` | 1000 | Rows deleted per statement; a pass repeats it until nothing past retention is left. |

Retention is how far back you can **replay and audit**: a `DONE` or `DISCARDED` row that has been cleaned
up can no longer be replayed. Choose it by how long you want that safety net to reach, not by table size. Under
`LEASE` the cleanup runs on every instance and steps over rows another instance is already deleting, so
running several is safe.
