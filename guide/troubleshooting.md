# Troubleshooting

---

## 0. Who this page is for

Something is not working and you want the shortest path from **what you see** to **what to do**. The
sections below are organized by symptom. Each cause says how to recognize it, so you can rule it in or
out before changing anything.

!!! question "The question this page answers"
    **Events are not arriving, the application will not start, or the data looks wrong: what is the
    cause, and how do I fix it?**

The tools it uses are the ones from the other chapters: the [CLI](cli.md) (or the
[Admin API](admin-api.md)), the relay's [logs](observability.md#2-logs), and its
[metrics](observability.md#3-metrics).

---

## 1. The first two minutes

Before reading a specific section, take three readings. They separate most problems from each other.

```bash
tandem-cli relay status            # is a relay alive? paused?
tandem-cli outbox summary          # what is waiting, what failed, how old
tandem-cli outbox search --status FAILED --limit 5
```

| What you see | Go to |
|---|---|
| `state: DOWN`, or no relay log line since start | [§2.1](#21-the-relay-is-not-running) |
| `state: PAUSED` | [§2.2](#22-the-relay-is-paused) |
| `FAILED` above zero in `outbox summary` or `outbox search`, or the `tandem.outbox.blocked.count` metric above zero | [§3](#3-a-row-is-failed-or-an-aggregate-is-stuck) |
| `PENDING` growing with a healthy `RUNNING` relay | [§2.3](#23-the-relay-runs-but-rows-stay-pending) |
| The application did not start | [§4](#4-the-application-does-not-start) |
| Writing an event throws, or seems to do nothing | [§5](#5-writing-events) |
| The outbox is fine but a consumer disagrees | [§6](#6-what-consumers-see) |

---

## 2. Events are not reaching Kafka

Rows sit in `PENDING` and nothing is published.

### 2.1 The relay is not running

**Recognize it.** `relay status` reports `DOWN`, and the application log has no `Starting relay` line.

| Cause | Fix |
|---|---|
| The relay role was never deployed, or the process is down. | Start it. In a split deployment the relay is its own application. |
| `tandem.relay.enabled` is `false` in the application that should host it. | Set it to `true`, or run the relay elsewhere. |
| **Spring did not find exactly one `DataSource`.** Tandem's write and relay configuration only load when the application has a single `DataSource` (or a primary one). With two and no primary, it does nothing and the application still starts; an application with `tandem-spring-producer` logs a `WARN` from `TandemDataSourceDiagnosticsAutoConfiguration` (`Tandem write side not configured, several DataSources and none is primary`); a relay-only application logs nothing. | Mark the one Tandem should use as `@Primary`, or declare Tandem's own beans explicitly (an `OutboxRepository` on the `DataSource` your transactions use, and the tiers you need) instead of relying on the autoconfiguration. |
| `tandem-spring-relay` is on the classpath but `tandem-kafka` is not. | Add `tandem-kafka`; the startup message names it (see §4). |

### 2.2 The relay is paused

**Recognize it.** `relay status` reports `PAUSED`, or `relay buckets` shows `paused: true` for some
buckets. Someone paused it through the Admin API or the CLI.

**Fix.** `tandem-cli relay resume` (add `--bucket <n>` for a single bucket). The change reaches every
instance within a few seconds.

### 2.3 The relay runs but rows stay pending

`relay status` says `RUNNING`, yet the backlog grows or its age climbs. Go through these in order.

| Cause | How to recognize it | Fix |
|---|---|---|
| **Kafka is unreachable, or the topic does not exist.** | The relay logs `Outbox row dispatch failed, retrying` for the same `rowId`, and the exception is a timeout, often naming the topic. `attempts` on the row climbs. A missing topic also delays rows bound for other topics: each send to it waits up to the producer's `max.block.ms` (10 seconds by default **since 1.1**, 60 in 1.0) on the worker thread, so the worker's whole share of buckets is held up. Since 1.1 the worker puts the rest of its batch back in the queue once the row lease no longer leaves time to send it. | Fix connectivity or create the topic (Tandem does not create topics). The retries continue on their own. |
| **The rows are waiting out a backoff.** | Rows have `attempts` above zero and a `nextAttemptAt` in the future. | Nothing: they retry on schedule. If it lasts, see the row above. |
| **A Kafka partition has stopped answering** (**Since 1.1**). | The relay logs `Kafka partition stopped answering` with the topic and the partition. Its rows have a `nextAttemptAt` in the future, most of them with `attempts` at zero; the other partitions flow. | Fix the broker that leads the partition. The rows go out on their own as soon as it answers again. |
| **The rows are behind a `FAILED` row of the same aggregate.** | The `tandem.outbox.blocked.count` metric is above zero ([Observability](observability.md#32-what-is-published)); `outbox search --status FAILED` finds the `FAILED` row of that aggregate. | See [§3](#3-a-row-is-failed-or-an-aggregate-is-stuck). |
| **Buckets have no owner (`LEASE`).** | `tandem-cli relay buckets --uncovered-only` lists buckets, and `uncoveredBuckets` above zero in `relay status`. | An instance died or none is running: start one. For a zombie owner with a stale heartbeat, `relay release-bucket <n>`. |
| **The write side and the relay use a different bucket count and nothing checked.** | Rows accumulate silently in buckets no worker owns; the relay is healthy and idle. | Set the same value on both. Spring checks this at startup; in plain Java call `BucketCountGuard.check(...)` on both sides. |
| **The relay reads a different database from the writers.** | The relay's outbox is empty while the application's is not. | Point both at the same schema. |
| **The rows are not committed yet.** | The row is not visible at all, only after the writing transaction commits. | Nothing: a long transaction delays its own events. |

If none of these fits, raise the log level of `com.codingful.tandem.jdbc` to `DEBUG` for a few
minutes; it shows each claim cycle and what it found.

---

## 3. A row is `FAILED` or an aggregate is stuck

A `FAILED` row blocks its own aggregate, and every event behind it waits as `PENDING`. Nothing else
is affected.

**Find the cause.**

```bash
tandem-cli outbox search --status FAILED
tandem-cli outbox get <id>            # read lastError
```

The relay's `ERROR` line for the row (`Outbox row dispatch failed permanently`) carries the same
`rowId` and the full exception.

| `lastError` says | Cause | Fix |
|---|---|---|
| A record too large error | The event is bigger than the broker accepts. | Raise the broker and topic limit, or shrink the payload; then replay. |
| An authorization or authentication error | The Kafka credentials or ACLs do not allow this topic. | Fix them; then replay. |
| An invalid topic error | The router produced a name Kafka rejects, or the code that wrote the event named one (**Since 1.1**, the `tandem-destination` header). | Fix the router or the suffix; then replay. A name stored on the row stays wrong on every replay: discard the row and write the event again. |
| A failure to encode the message | The event cannot be built into the envelope. | Fix the row's data or the encoder. It fails the same way every time. |
| A timeout, repeated until the attempts ran out | Kafka was unavailable for longer than the retry ladder covers (about ten minutes with the defaults). | Once Kafka is back, replay every failed row in one go (below). |

**Recover.**

```bash
tandem-cli outbox replay-bulk --status FAILED --dry-run     # count first
tandem-cli outbox replay-bulk --status FAILED --yes
```

The rows go back to `PENDING` with a fresh set of attempts, and the relay delivers them in their
original order. Discard a row only if that event can never be delivered and its consumers can live
without it: the later events go out at once, and no replay can put them back in order. Details in
[Reliability](reliability.md#23-kafka-unavailable-for-a-while).

If the events of a type may always be skipped when they cannot be delivered, the relay can do it for you,
**since 1.1**: see [Discarding an event instead of blocking](reliability.md#27-discarding-an-event-instead-of-blocking).

**It is blocked although I listed its type** in `tandem.relay.discard.aggregate-types` (**Since 1.1**):

| Cause | How to recognize it |
|---|---|
| The message is not at fault: the attempts ran out, a permission is missing, the topic is invalid. | `lastError` says so. Only an event that could never be delivered as it is gets discarded. |
| The name does not match. | Compare it with the row's `aggregateType`: the match is exact, case included. |
| Too many were discarded in a short time. | The log says `Too many discards; failed rows are blocked instead`, and `discard.suspended` is `1`. Find the common cause, then replay. |
| `guard-limit` is `0`. | Nothing is ever discarded, and nothing is logged about it. |
| The application has a `FailureHandler` bean. | A `WARN` at startup says that the setting is ignored: the bean decides alone. |
| The lease of the row expired on its last attempt, because the relay that held it died. | No `Outbox row dispatch failed permanently` line for the row. The event may have been delivered, so it is left to you. |
| The relay publishes to RabbitMQ. | The connector does not say when a message is at fault, so the setting has no effect there. |

---

## 4. The application does not start

Tandem checks its configuration when it starts and stops with a message that names the problem. These
are the messages, with what to do.

| Message begins | Cause | Fix |
|---|---|---|
| `Missing required configuration: tandem.kafka.source` | The one setting without a default. | Set it to a URI naming your application, for example `/orders/service`. |
| `The relay has no OutboxDispatcher` | Nothing to publish with: `tandem-kafka` is not on the classpath and you supplied no dispatcher. | Add `tandem-kafka`. |
| `Unsafe Kafka producer config: ...` | You set `enable.idempotence`, `acks` or `max.in.flight.requests.per.connection` to a value that would allow loss or reordering. | Remove the override. |
| `Unsafe relay config: rowLease (=...) must be > Kafka producer delivery.timeout.ms` | The row lease is not longer than the producer's delivery timeout. | Raise `tandem.relay.row-lease`, or lower the producer's `delivery.timeout.ms`. The message recommends a value. |
| `The row lease may expire while a send waits for the broker` (a warning, **Since 1.1**) | The row lease is not longer than `max.block.ms` plus `delivery.timeout.ms`. The relay runs, but while Kafka makes a send wait an event may be delivered twice. | Raise `tandem.relay.row-lease` above the sum of the two, or lower the producer's `max.block.ms`. |
| `An aggregate type to discard must not be blank` (**Since 1.1**) | `tandem.relay.discard.aggregate-types` holds an empty name. | Remove it from the list. |
| `The application's FailureHandler decides alone` (a warning, **Since 1.1**) | The application has a `FailureHandler` bean and `tandem.relay.discard.aggregate-types` is set too. The relay runs, and the bean decides. | Remove one of the two. |
| `Bucket count mismatch: this process is configured with bucketCount=... but the database was first initialised with bucketCount=...` | The two sides disagree. | Align the side that reports the wrong value. The message says which. |
| `Reading tandem_meta bucket_count failed`, caused by `relation "tandem_meta" does not exist` | The schema has not been applied to this database. | Apply it: see [Getting Started](getting-started.md#4-step-2-create-the-schema). |
| `Unsafe relay config: the tandem_relay_member table is missing or unreadable ...` | `LEASE` is on but its tables are absent or the bucket count does not match. | Apply the baseline schema (it creates the lease tables) and check the bucket count, or run `SINGLE`. |
| `Two OutboxEventMappers are registered for the same event type` | Two mapper beans for one event class. | Keep one. |

If the application starts but the relay does not, and there is no error, go back to
[§2.1](#21-the-relay-is-not-running): the usual cause is more than one `DataSource`.

---

## 5. Writing events

### 5.1 It fails with an exception

| You see | Cause | Fix |
|---|---|---|
| `IllegalStateException: no seq mode stated ...` | The message states neither `seq(long)` nor `unsequenced()`. | State one; `unsequenced()` is the usual answer. |
| `IllegalArgumentException: aggregateId exceeds 255 chars` | The aggregate id is too long. | Use a shorter identifier. |
| `OutboxInsertException: failed to insert outbox row ...`, caused by `relation "tandem_outbox" does not exist` | The schema has not been applied. | Apply it. |
| `IllegalArgumentException: The payload is not UTF-8 text ...` (**Since 1.1**; before, the bytes that could not be read were replaced and the event was stored altered) | The payload was turned into bytes with another encoding. | Encode it as UTF-8, for example `json.getBytes(StandardCharsets.UTF_8)`. |
| `IllegalArgumentException: A text field holds an unpaired surrogate ...` (**Since 1.1**; before, the event was stored with a `?` in its place) | A string was cut in the middle of a character such as an emoji. `field` in the message says which one. | Cut strings by code points, for example with `offsetByCodePoints`. |
| `OutboxInsertException: failed to insert outbox row ...`, cause with SQLSTATE `22P02` | The payload is not valid JSON. | The column stores JSON: send JSON bytes. |
| `DuplicateSeqException: duplicate (aggregate_id, seq) = ...` | Two events of one aggregate carry the same `seq`. With an ORM the usual cause is reading the version before it is flushed. | Flush before building the message, or use `unsequenced()`. See [Adoption Guide](adoption.md#1-the-one-precondition-that-can-actually-block-you). |
| `OutboxInsertException: A Tandem outbox event was published outside an active transaction` | A Spring application event was published with no transaction open. | Publish it from inside a `@Transactional` method. |
| `OutboxInsertException: The active transaction is not bound to the DataSource Tandem writes to ...` | The domain transaction runs on a different `DataSource` from the one Tandem writes to (for example Tandem on the `@Primary`, the domain on `@Transactional("ordersTx")`). Without this check the domain change would roll back while the outbox row stayed and was published. | Point Tandem at the `DataSource` your transaction uses (an explicit `OutboxRepository` bean; the check then no longer applies, since Tandem cannot know where your repository writes). If the transaction is atomic by other means and the check misjudges it (for example a `DataSource` wrapped by a third-party proxy), set `tandem.outbox.verify-transaction-binding=false`. |
| `OutboxInsertException: The DataSource Tandem writes to is in autocommit inside an active transaction ...` | The insert would run on a connection that commits by itself, so it could never roll back with your change. | Same fix as above: use the `DataSource` your transaction is bound to. There is no switch for this one. |
| `OutboxInsertException: Extracted outbox message does not match the @TransactionalOutbox declaration` | The annotation names an `aggregateType` and a message carries another. | Align them, or drop the attribute. |

### 5.2 It does nothing, without an error

These are the quiet ones, so they deserve a check whenever an expected event never appears.

| Symptom | Cause | Fix |
|---|---|---|
| No row is written by a `@TransactionalOutbox` method. | The annotation's processing is only registered when AspectJ is on the classpath. | Add your Boot version's AOP starter. |
| No row is written for a published Spring event. | An event type is opted in by registering an `OutboxEventMapper`; without one it is ignored, by design. | Register a mapper for the type. |
| The row exists even though the business change rolled back. | The insert ran on a **different connection** from your transaction (plain Java with a pool `DataSource`, so it committed on its own). | Give the repository a `DataSource` that joins your transaction; see [Getting Started](getting-started.md#52-insert-it-inside-your-transaction). Test it as in [Testing](testing-and-upgrades.md#15-the-tests-only-you-can-write). |
| The event never appears although the method ran. | The transaction rolled back, or is still open. Rows exist only after commit. | Check the transaction outcome. |

---

## 6. What consumers see

### 6.1 The same event twice

Expected, and not a fault: delivery is at least once. A relay that stops between the Kafka
acknowledgement and recording it, a lease that expired mid-send, or a replay all publish an event
again. Make the consumer idempotent, by hand or with Tandem Inbox; see
[Consuming Events](consuming-events.md#4-idempotency). If duplicates are
frequent rather than occasional, look at the relay: `lease_expired.count` growing means workers are
dying mid-send, and `Relay worker died; restarting` in the log says why.

### 6.2 Events out of order

Events of one aggregate must arrive in the order they were written. If they do not:

| Cause | How to recognize it |
|---|---|
| **Concurrent writers to one aggregate are not serialized.** | The relay logs `Published an aggregate's events out of insert order` at `ERROR`, and `order_violation.count` increases. This is a write side defect Tandem cannot repair. See the [precondition](adoption.md#1-the-one-precondition-that-can-actually-block-you). |
| **More than one relay without `LEASE`.** | Several instances run against one database under `SINGLE`. Ordering on the row still holds, but the detector above goes blind. Switch to `LEASE`. |
| **An operator replayed a `DONE` or a `DISCARDED` row.** | The row's `replays` is above zero. The event arrives after the later ones that had already gone out, as a replay does. |
| **The topic gained partitions.** | After adding partitions, an aggregate's key can map to a different partition than before, so old and new events are read from two partitions. |
| **A consumer processes one partition's messages in parallel.** | Order is lost after Kafka, not before it. |

A quiet detector does not prove a correct write side: it only reports what it can see.

### 6.3 An event is missing

Trace it from the outbox outward. `tandem-cli outbox search --aggregate-id <id>` shows the row.

| Row status | Meaning |
|---|---|
| Not there | It was never written: see [§5.2](#52-it-does-nothing-without-an-error). |
| `PENDING` or `IN_FLIGHT` | Not delivered yet: see [§2](#2-events-are-not-reaching-kafka). |
| `FAILED` | Blocked: see [§3](#3-a-row-is-failed-or-an-aggregate-is-stuck). |
| `DISCARDED` | It was given up on purpose, by an operator or, **since 1.1**, by the relay where you [allow it](reliability.md#27-discarding-an-event-instead-of-blocking): its `discardReason` then begins with `relay: `. **Since 1.1** you can replay it by name, if the retention has not deleted it yet: it arrives after the later events of its aggregate. |
| `DONE` | Kafka acknowledged it. Look at the consumer side: the topic name (the aggregate type is kebab-cased and suffixed, unless the row [names its own topic](advanced-integration.md#22-a-topic-chosen-by-the-writer)), the consumer group's offsets, and the topic's retention. If the consumer uses Tandem Inbox, check whether it discarded the event as an [ordering violation](https://tandem-inbox.readthedocs.io/en/latest/errors/#4-ordering-violations). |

### 6.4 The payload is not byte for byte what was written

The outbox stores the payload as `jsonb`, so what is published is **semantically identical, not
identical bytes**: key order, whitespace and number formatting can change. Do not sign or hash the
payload you insert, and do not compare it as a string.

---

## 7. The Admin API and the CLI

| Symptom | Cause | Fix |
|---|---|---|
| Every call answers `404` | The API is off (`tandem.admin.enabled` is not `true`), the module or a web starter is missing, or the URL lacks the prefix. | Enable it; use the full `.../tandem/admin/v1` URL, or your configured base path. |
| `401` | Your application's security rejected the credentials. Tandem checks none itself. | Fix the credentials. The CLI exits with `3`. |
| `409` with `relay-coordination-unsupported` on buckets, workers or a per-bucket pause | The relay runs under `SINGLE`, which has no per-bucket ownership. Not an error and not transient. | Use `relay status` and whole-relay `pause`, which work under both modes. The CLI exits with `6`. |
| `409` with `message-not-replayable` or `message-not-discardable` | The row is in a status that does not allow the action. | Check its status first. |
| The CLI exits with `8` | It could not reach the API at all: wrong URL, network, TLS, or the timeout. | Check `--base-url`, `--ca-cert` for a private CA, and `--timeout`. |
| The CLI exits with `2` | A usage error, most often a missing base URL. | Set `TANDEM_ADMIN_URL` or pass `--base-url`. |
| `relay status` says `DOWN` but the application is up | No relay instance has reported in for a few seconds: the relay is not running, or it is blocked. | See [§2.1](#21-the-relay-is-not-running). |

---

## 8. Metrics, logs and traces are missing

| Symptom | Cause | Fix |
|---|---|---|
| No `tandem_*` meters | `tandem-micrometer` is not on the relay's classpath, or there is no `MeterRegistry` bean, or you are looking at the write side (metrics come from the relay). | Add the module where the relay runs, and check its registry is exported. |
| A lag series stops updating | The relay is down: it is the one that reads them. | Alert on the series being absent; see [Observability](observability.md#34-what-the-metrics-cannot-tell-you). |
| No Tandem lines in the log outside Spring Boot | `System.Logger` is not bridged to your backend. | Add `org.slf4j:slf4j-jdk-platform-logging`, and only one such bridge. |
| No trace for an event | Sampling dropped it (frozen when the event was written), or `tandem.tracing.enabled` is off, or the propagation format is not one the relay can read. | See [Observability](observability.md#43-turning-them-on). |
| No `tandem.relay.publish` span | `tandem.tracing.publish-span` is off, or the row carries no trace context. | Enable it on the relay, and capture on the write side. |

---

## 9. When to ask for help

If you have gone through the relevant section and it is still unexplained, gather these before opening
an issue, because they answer the first questions asked:

- the Tandem version, and your Spring Boot and Kafka client versions;
- whether you run embedded or split, and under `SINGLE` or `LEASE`;
- `tandem-cli relay status` and `tandem-cli outbox summary`;
- for a specific event, `tandem-cli outbox get <id>`;
- the relay's log lines around the problem, at `INFO` or `DEBUG` (they carry identifiers, not
  payloads, so they are safe to share).
