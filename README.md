<div align="center">

<img src="docs/tandem-logo-blackbg-shade.png" alt="Tandem logo" width="200" />

# Tandem

**Transactional outbox and inbox for Java and Apache Kafka: events reliably delivered, in order, and effects applied once. No CDC, no Kafka Connect, no two-phase commit.**

[![Outbox](https://img.shields.io/badge/outbox-stable-brightgreen.svg)](https://github.com/alirux/tandem-transactional-outbox-kafka/releases/latest)
[![Inbox](https://img.shields.io/badge/inbox-0.x-yellow.svg)](inbox/README.md)
[![CI](https://github.com/alirux/tandem-transactional-outbox-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/alirux/tandem-transactional-outbox-kafka/actions/workflows/ci.yml)
[![codecov](https://codecov.io/github/alirux/tandem-transactional-outbox-kafka/graph/badge.svg?token=YKA7T7YCFD)](https://codecov.io/github/alirux/tandem-transactional-outbox-kafka)
[![Docs](https://img.shields.io/readthedocs/tandem-codingful)](https://tandem-codingful.readthedocs.io/)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Java](https://img.shields.io/badge/Java-17%2B-orange.svg)](#)
[![Maven Central](https://img.shields.io/maven-central/v/com.codingful/tandem-core.svg?label=maven%20outbox)](https://central.sonatype.com/artifact/com.codingful/tandem-core)
[![Maven Central, inbox](https://img.shields.io/maven-central/v/com.codingful/tandem-inbox-core.svg?label=maven%20inbox)](https://central.sonatype.com/artifact/com.codingful/tandem-inbox-core)
[![javadoc](https://javadoc.io/badge2/com.codingful/tandem-core/javadoc.svg)](https://javadoc.io/doc/com.codingful/tandem-core)

**[tandem.codingful.com](https://tandem.codingful.com)**

</div>

> **This branch is the next release of the outbox, 1.1.** What is marked **Since 1.1** is not on Maven Central yet.
> For the current release, 1.0, see the
> [`1.0.x` branch](https://github.com/alirux/tandem-transactional-outbox-kafka/tree/1.0.x) and
> [its guide](https://tandem-codingful.readthedocs.io/1.0.x/). The inbox has versions of its own.

## What is Tandem?

Tandem is a Java library for reliable events between services on Apache Kafka. It has two sides, one for
each end of the topic:

- **The outbox publishes.** You insert an event into an `outbox` table **inside the same transaction**
  that changes your domain, so both are saved or neither is. A separate **relay** then polls the outbox
  and publishes to Kafka, at least once, in the order of each aggregate.
- **The inbox consumes.** At-least-once delivery means that an event can arrive again. The inbox
  recognizes the repeat, in the same transaction as your handler's effect, so that **the effect is
  applied once**.

<img src="inbox/docs/tandem-flow.svg" alt="Tandem's chain animated: the order service writes its change and an outbox row in one transaction; Tandem's relay publishes the row to Kafka, one partition per aggregate; Tandem Inbox applies each event whose id is above the mark of its aggregate; event 1042 of order-7, published again by the relay, finds the mark at 1042 and is dropped" width="100%" />

*A simplified simulation. A live, interactive version is at
[tandem.codingful.com/how-it-works](https://tandem.codingful.com/how-it-works/).*

### Which side do you need?

| | Outbox | Inbox |
|---|---|---|
| **Use it in** | The service that publishes events | The Java services that read them |
| **What it needs** | PostgreSQL and Kafka (or [RabbitMQ](https://tandem-codingful.readthedocs.io/rabbitmq/)) | PostgreSQL, Kafka, and events published by Tandem's outbox |
| **Status** | Stable, 1.x | 0.x: a minor version may still change what you rely on |
| **Maven** | `tandem-bom` | `tandem-inbox-bom` |
| **Start here** | [Getting started](https://tandem-codingful.readthedocs.io/getting-started/) | [Getting started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/), or [with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/) |

**The outbox is complete on its own.** Its messages are plain CloudEvents, so any Kafka consumer can read
them, in any language. **The inbox builds on it:** it relies on the ids that the producer's outbox gives to
its events, while the consuming service needs no outbox of its own. The published message is the only thing
the two sides share, and each has its own version. More on the inbox: [inbox/README.md](inbox/README.md).

Tandem targets the gap between a **hand-rolled outbox** (correct, but every subtle trap is yours to
get right) and **Debezium/CDC** (powerful, but it reads the database's replication log: a
replication privilege, a slot that retains log while its single reader is down, and on Kafka
Connect a cluster to operate). It needs no extra infrastructure and no replication log, just
your relational database and Kafka, with the correctness traps already handled.

## Why Tandem?

**On the publishing side**, the classic **double write** (write to the DB, then publish to Kafka as two
non-atomic steps) diverges permanently on partial failure. The outbox removes it:

```
BEGIN TX
  UPDATE aggregate SET status = ? WHERE id = ?
  INSERT INTO tandem_outbox (aggregate_id, type, payload, ...)
COMMIT TX                  ← both or neither, guaranteed by the DB
```

If the relay crashes after publishing but before marking the row done, it republishes: a
**duplicate**, never a **divergence**.

**On the consuming side**, that duplicate has to be harmless. The inbox keeps **one number per aggregate**,
the highest event id applied, and no table of processed messages:

```
BEGIN TX
  advance the aggregate's mark   ← only if the event's id is above it
  your handler's effect          ← skipped when it is not
COMMIT TX                        ← both or neither, again
```

A consumer without the inbox has to be idempotent by other means:
[Consuming Events](https://tandem-codingful.readthedocs.io/consuming-events/#4-idempotency) shows how.

## Try it

Each sample is self-contained: it starts real PostgreSQL and Kafka containers and prints what each step
does. **Prerequisites:** Java 17+, Docker (Docker Desktop or Colima).

```bash
# macOS / Linux
git clone https://github.com/alirux/tandem-transactional-outbox-kafka.git tandem
cd tandem
./examples/tandem-sample/run.sh
```

```cmd
:: Windows
git clone https://github.com/alirux/tandem-transactional-outbox-kafka.git tandem
cd tandem
examples\tandem-sample\run.cmd
```

This first one writes 5 outbox events for two interleaved orders and verifies that the relay delivers them
in per-aggregate order. The containers stay up until you press ENTER, so you can connect your own clients.

The others start the same way, with the `run.sh` (or `run.cmd`) of their directory:

| Sample | What it shows |
|---|---|
| [`examples/tandem-sample`](examples/tandem-sample/README.md) | The outbox in plain Java |
| [`examples/tandem-sample-spring`](examples/tandem-sample-spring/README.md) | The outbox on Spring Boot: the write-side tiers, the relay, and an Admin API to call with `curl` or `tandem-cli` |
| [`examples/tandem-sample-jpa`](examples/tandem-sample-jpa/README.md) | JPA/Hibernate: how concurrent writers to one aggregate stay in order |
| [`examples/tandem-sample-modulith`](examples/tandem-sample-modulith/README.md) | Tandem behind Spring Modulith's event externalization |
| [`inbox/examples/tandem-inbox-sample`](inbox/examples/tandem-inbox-sample/README.md) | **Outbox and inbox together**, in plain Java: a balance that stays right when events are delivered again |
| [`inbox/examples/tandem-inbox-sample-spring`](inbox/examples/tandem-inbox-sample-spring/README.md) | The same two services on Spring Boot |

What operating the outbox looks like, both reproducible from this repository:

<p align="center"><img src="docs/tandem-cli-status-watch.png" alt="tandem-cli outbox summary --watch: a live terminal dashboard with color-coded bar charts for pending, in-flight, and failed message counts" width="700" /></p>

<p align="center"><em><code>tandem-cli outbox summary --watch</code>: the outbox, redrawing in place
(<a href="examples/tandem-sample-spring/README.md#the-command-line">try it on the Spring sample</a>).</em></p>

<p align="center"><img src="docs/tandem-metrics-dashboard.png" alt="Tandem relay metrics: a live Grafana dashboard, showing the backlog and the blocked-vs-claimable split during a failing aggregate" width="800" /></p>

<p align="center"><em>The relay's own signals on a live Grafana, during a failing aggregate
(<a href="tools/tandem-benchmark/README.md#live-dashboards">run the dashboards</a>).</em></p>

## Measured performance

These are the outbox's figures; the inbox's are [at the end of this section](#what-the-inbox-costs).

On a small **2 vCPU / 8 GB** cloud VM sharing one machine with PostgreSQL, Kafka and the load driver,
Tandem delivers COMMIT→ack at a **median of 13 ms** and a p99 of 87 ms while carrying 600 events/s,
and sustains **1200 to 1400 events/s**. Zero ordering violations and zero lost events in every
scenario, at every rate, including the rates the machine could not keep up with.

<img src="docs/tandem-benchmark-latency.svg" alt="COMMIT to ack latency at 600 events per second: p50 12.6, p95 45.9, p99 87.0 and p99.9 231.6 milliseconds, with the spread between three runs shown as a whisker" width="100%" />

Up to the ceiling the relay delivers one event for every event offered and the backlog stays flat.
Past it nothing fails and nothing is dropped: the excess accumulates in the outbox and drains once
the offered rate falls back.

<img src="docs/tandem-benchmark-throughput.svg" alt="Delivered throughput against offered rate. Delivery keeps pace one for one up to 1250 events per second; past that the relay stays at its ceiling and the excess accumulates as backlog" width="100%" />

At the rates where the ceiling sits, what runs out on this host is CPU rather than disk — 94% of
both cores against under 1% disk utilisation.

**Recovering from a backlog costs what the backlog costs, not what the table costs.** A 30-minute
relay outage at 400 events/s leaves ~713 000 undelivered rows, and the outbox clears them in
**405 s**; a 15-minute outage, ~358 000 rows, in 146 s. On the 2 vCPU host 240 000 and 479 000 rows
cleared at 3 656 and 3 440 rows/s — the same rate at twice the backlog. Zero ordering violations, zero
lost events and zero duplicates at every backlog. This is what the `v5` schema's partial index over
pending rows buys, for **+0.6% WAL per insert**; an existing deployment picks it up with the `v5`
migration.

Treat these as a floor. Those two cores also carry PostgreSQL, Kafka and the load driver alongside
the relay, and the host is a burstable instance whose ceiling has ranged from 575 to 1450 events/s
with recent CPU use; latency is stable across the same runs. A host with cores of its own should do
better on both counts.

The median is what the relay's own timing sets, and it moved when that timing did: the same runs
measured 54 ms before the idle backoff became adaptive
([relay-sizing.md](docs/relay-sizing.md)). The p99 improved by less, and the p99.9 not at all;
above the poll term the distribution belongs to the host, not to the knob.

Every figure above is backed by its raw run in
[docs/benchmark-results/](docs/benchmark-results/) — the recovery numbers in
[2026-08-31-outage-recovery](docs/benchmark-results/2026-08-31-outage-recovery/) — logs, resource samples, and the script that
redraws these charts from them. A summary is on
**[tandem.codingful.com/performance](https://tandem.codingful.com/performance/)**.

### What the inbox costs

One round trip to PostgreSQL per event, inside the transaction your handler already has: 0.57 to 0.70 ms at
the median, measured on a laptop. The heavier the handler, the smaller its share. The method, the
throughput and how the marks grow are in the
[inbox's performance page](https://tandem-inbox.readthedocs.io/en/latest/performance/).

## Key features

### Outbox

- **Per-aggregate happens-before ordering** — strict order within an `aggregate_id`, full
  parallelism across aggregates (the Kafka partition-key model, preserved end to end).
- **At-least-once relay** with sharded `SKIP LOCKED` polling, lease-based failover, exponential
  backoff, and poison-message isolation (a stuck event blocks only its aggregate).
- **A poll interval that adapts to traffic** — the relay polls fast while a bucket is receiving
  events and backs off when it goes quiet, so low delivery latency does not cost a tight poll
  running all day against an idle database. Defaults, both bounds and the measurements behind them:
  [relay-sizing.md](docs/relay-sizing.md).
- **CloudEvents by default, and both halves of that are a port**: messages are published using the
  CNCF CloudEvents envelope (binary mode), interoperable with the wider ecosystem. The envelope is a
  default, not a premise. Publish your own by implementing one interface that names no broker type,
  and the same class runs on every transport adapter; a contract kit in `tandem-test` checks it keeps
  Tandem's guarantees. A raw passthrough encoder (the payload as is, with its event id and type) ships
  opt-in. The transport is a port too, with
  `tandem-kafka` and `tandem-rabbitmq` on it. How to write either:
  [Publishing Your Own Message Format](https://tandem-codingful.readthedocs.io/message-format/).
- **First-class, per-aggregate replay** — re-publish a single aggregate's history through a
  programmatic Java API (`ReplayService`).
- **Pluggable metrics port** — `TandemMetrics` reports the signals an operator alerts on: backlog
  age, failures, blocked/waiting events, worker health, and bucket coverage under `LEASE`. No-op
  until an adapter is wired; `tandem-micrometer` binds it to Micrometer, autoconfigured by
  `tandem-spring-relay`.
- **Embedded or standalone, single or multi-instance** — the relay runs in your app or a separate
  process, coordinating via a declared mode: `SINGLE` (one instance, zero cost) or `LEASE`
  (lease-partitioned ownership across multiple instances). Only the outbox INSERT must live in the
  client, which stays dependency-light.
- **An Admin API to see and act on a stuck outbox** — `tandem-admin`, an optional REST module
  (off by default) for outbox inspection and replay/discard, plus relay status/pause/resume.
  API-first, every write audit-logged. Contract:
  [HLD-admin-api.md](docs/HLD-admin-api.md) · [admin-api.openapi.yaml](docs/admin-api.openapi.yaml).
  [`tandem-cli`](apps/tandem-cli/) is a Go frontend over the same contract — never a second control path.
- **Framework-agnostic core** — works with plain Java, no container required. Spring Boot
  autoconfiguration covers both the write side (`tandem-spring-producer`) and the relay
  (`tandem-spring-relay`), one artifact per module serving Boot 3.x and 4.x alike. See the
  [Spring sample](#try-it) and [Usage](#usage).
- **Trace and correlation propagation across the outbox boundary** — off by default, so a consumed
  event traces back to the domain transaction that produced it. Ships for Spring (bridged to
  Micrometer Tracing) and, via the optional `tandem-tracing-otel` module, for plain OpenTelemetry.
  The correlation id alone needs no tracing library and is searchable through the Admin API.
  Design: [HLD-tracing.md](docs/HLD-tracing.md).

### Inbox

- **An effect applied once**: the check and your handler's writes are one transaction, so they succeed or
  fail together.
- **No table of processed messages**: the state is one row per aggregate, whatever the number of messages. A
  redelivery is recognized however old it is, and reading a whole topic again is safe.
- **Late events are reported, not hidden**: an event that arrives below the mark and is not a known
  redelivery is counted and logged as an ordering violation.
- **Spring Kafka or plain Java**: `@TransactionalInbox` on a `@KafkaListener`, or one call in your own poll
  loop. One artifact serves Boot 3.x and 4.x.
- **Operations included**: recorded skip, reset and delete of marks, from Java or an opt-in Admin API, with
  Micrometer metrics and OpenTelemetry spans that continue the producer's trace.
- **An adoption skill for Claude Code** that inspects a consumer, asks what only you can decide, and writes
  the integration and a test: [Adopting with an Agent](https://tandem-inbox.readthedocs.io/en/latest/adoption/).

## Architecture in detail

<img src="docs/tandem-architecture.png" alt="Tandem architecture: your application writes the domain change and the outbox row in one transaction to PostgreSQL; the Tandem relay polls tandem_outbox, publishes to Apache Kafka keyed by aggregate_id, and marks the row done; no CDC, no Kafka Connect, no extra infrastructure" width="100%" />

The four stages of the outbox, and what each one buys you:

1. **The write.** Your domain change and the outbox row are inserted in the *same* transaction, so
   they commit together or not at all — no dual write, no distributed transaction.
2. **The store.** The outbox row lands in `tandem_outbox`. The database is the **only** coordination
   point: relay instances claim work, take leases and hand over there, and nowhere else.
3. **The relay.** Workers poll their own shard of buckets with `SKIP LOCKED`, publish, and mark the
   row done. A failure leaves the row for the next attempt rather than losing it.
4. **The publish.** Messages reach Kafka as CloudEvents, keyed by `aggregate_id`, so a single
   aggregate's events land on one partition in order while different aggregates run in parallel.

Only the **write-side** must run in the client; the relay and housekeeping are DB-coordinated and
can be deployed independently. See [HLD §3.2](docs/HLD.md).

When an event fails, only its own aggregate waits:

<img src="docs/tandem-message-flow.svg" alt="Three outbox events moving through commit, tandem_outbox, relay claim and Kafka publish; one of them fails at the relay stage and stays blocked while the other two, sharing its bucket, keep flowing" width="100%" />

A fifth stage runs in the consuming service, when it uses the inbox: the event's id is compared with the
mark of its aggregate, and the effect is applied only if the id is above it. See the
[inbox's HLD](inbox/docs/HLD.md).

## Add the dependency

### Outbox

Tandem is published to Maven Central under the `com.codingful` group. Import the
[BOM](.github/CONTRIBUTING.md#project-layout) to keep module versions aligned, then declare only the
modules you need (no per-module version). Use the current version from
[Maven Central](https://central.sonatype.com/artifact/com.codingful/tandem-core) (also linked from
the badge above) or the [Releases](https://github.com/alirux/tandem-transactional-outbox-kafka/releases) page in place of
`x.y.z` below.

**Gradle (Kotlin DSL)**

```kotlin
dependencies {
    implementation(platform("com.codingful:tandem-bom:x.y.z"))
    implementation("com.codingful:tandem-jdbc")     // write-side + relay engine (PostgreSQL)
    implementation("com.codingful:tandem-kafka")    // Kafka publish + CloudEvents binding
    testImplementation("com.codingful:tandem-test") // in-memory doubles + Testcontainers helper
}
```

**Maven**

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>com.codingful</groupId>
      <artifactId>tandem-bom</artifactId>
      <version>x.y.z</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>

<dependencies>
  <dependency>
    <groupId>com.codingful</groupId>
    <artifactId>tandem-jdbc</artifactId>
  </dependency>
  <dependency>
    <groupId>com.codingful</groupId>
    <artifactId>tandem-kafka</artifactId>
  </dependency>
</dependencies>
```

The write-side alone (`tandem-jdbc`) pulls no Kafka dependency; add `tandem-kafka` only where the
relay runs. On Spring Boot, take `tandem-spring-producer` where you write and `tandem-spring-relay`
where the relay runs, each bringing its own tier of the stack and leaving Spring itself to your
application's versions. `tandem-spring-relay` redistributes no transport either: it wires whichever
publish adapter is on the classpath, so declare `tandem-kafka` (or another adapter) alongside it.

To publish to RabbitMQ instead, declare `tandem-rabbitmq` in place of `tandem-kafka`. It is versioned
independently of the library, so the BOM does not cover it and it takes its own version, the current
one from [Maven Central](https://central.sonatype.com/artifact/com.codingful/tandem-rabbitmq). How to
wire it, and the minimum Tandem version it needs: [Publishing to RabbitMQ](https://tandem-codingful.readthedocs.io/rabbitmq/). See [CONTRIBUTING.md](.github/CONTRIBUTING.md#project-layout) for the full module
list, and [API reference](#api-reference) for each module's javadoc. What changed between versions,
breaking changes included, is on the [Releases](https://github.com/alirux/tandem-transactional-outbox-kafka/releases) page.

### Inbox

In the consuming service. The inbox has its own BOM and its own version, the current one from
[Maven Central](https://central.sonatype.com/artifact/com.codingful/tandem-inbox-bom):

```kotlin
dependencies {
    implementation(platform("com.codingful:tandem-inbox-bom:x.y.z"))
    implementation("com.codingful:tandem-inbox-spring-kafka")   // Spring Kafka; brings the core and the PostgreSQL store
}
```

Without Spring, declare `tandem-inbox-core`, `tandem-inbox-jdbc` and `tandem-inbox-kafka` instead. Its
tables, like the outbox's, are applied by you: [Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#3-create-the-schema).

### Spring Boot compatibility

This is the outbox's matrix; the inbox's is in [its guide](https://tandem-inbox.readthedocs.io/en/latest/compatibility/).

`tandem-spring-producer` and `tandem-spring-relay` ship **one artifact for both Spring Boot
generations** — Spring is `compileOnly`, so your application's own Boot BOM controls the runtime
version, and Tandem never appears in your dependency tree.

| | Spring Boot | Spring Framework |
|---|---|---|
| Compiled against (baseline) | 3.3.x | 6.1.x |
| Verified via `bootLatestThreeTest` | 3.5.x | 6.2.x |
| Verified via `bootFourTest` | 4.1.x | 7.0.x |

Any Boot 3.x ≥ the baseline or Boot 4.x ≥ the verified 4.x line is expected to work; CI pins and tests
exactly these three versions (see [gradle/libs.versions.toml](gradle/libs.versions.toml) for the exact
pins), not every intermediate release.

`tandem-admin` follows the same rule and adds one of its own, because it renders JSON: Boot 4 changed
the default JSON binding to **Jackson 3** starting at **4.0.0**, so the module compiles against
Jackson's *annotations* only and works on either binding. Verified with Jackson 3 on 4.1.x (automated)
and 4.0.x (checked by hand), and with Jackson 2 on 4.x for applications that opt back into it via
`spring-boot-jackson2`. `tandem-spring-producer`'s default payload serializer runs on either binding
too, with the mapper the application renders HTTP with; it is tested on a stock Boot 4.1.x classpath and
on one carrying both generations.

## Usage

**Write-side** — insert the event inside your own transaction (the relay never runs here):

```java
@Transactional
public Order placeOrder(Order order) {
    orderRepository.save(order);
    outboxRepository.insert(OutboxMessage.builder()
        .aggregateId(order.id())
        .aggregateType("Order")
        .type("com.acme.order.placed")
        .unsequenced()                 // one of two modes, and one is required: this one
                                       // asks nothing of your domain; see below
        .payload(serialize(order))     // plain write-side takes bytes; the Spring producer tiers accept an object
        .contentType("application/json")
        .build());
    return order;
}
```

**That line is a choice, and one of the two is required.** `unsequenced()` above stores no sequence
number: consumers deduplicate on the event id, which is unique by construction and always present.
It is the fastest mode to adopt, since it asks nothing of your domain, and the one that keeps its
options open: adding a number later is additive for consumers, while taking one away is not.

The alternative, when consumers want a number on the event: `seq(...)` supplies the number your
aggregate assigns to each event, increasing within it. It is also what buys the **strongest ordering
detection**: a number *you* assigned is an order independent of the one rows were inserted in, so the
relay can check the published order against it. A message stating neither fails to build, because the
choice fixes what consumers read and cannot be changed later without breaking them:
[HLD-seq §4.4](docs/HLD-seq.md#44-choosing-a-mode).

**Whichever mode you pick, concurrent writers to one aggregate must be serialized.** Tandem preserves
the order your write side established; it does not create one. With an ORM this turns on flush timing:
the domain `UPDATE` — and the row lock that comes with it — is deferred to flush, while the outbox
insert happens earlier, so by default the lock is taken too late to order anything. Build the outbox
row after an explicit flush, and it does its job. That still doesn't cover writers that only touch
*children* of the aggregate, where there is no shared row to lock; `lockedWrite()` asks Tandem to take
its own advisory lock on the aggregate id instead. Details and measurements:
[HLD §4.2](docs/HLD.md#42-ordering-established-at-write-time), [HLD-seq §3 and §4](docs/HLD-seq.md).

**If you pick `seq(...)`, that same flush timing is a second trap.** A JPA `@Version` only advances at
flush, so a write-side tier running inside the caller's transaction reads the pre-increment value —
two mutations in one transaction then collide on `UNIQUE(aggregate_id, seq)`. The explicit flush above
fixes this too; a mode that asks nothing of your domain avoids it entirely.

**Relay** — wire it directly (no Spring required); it polls the outbox and publishes to Kafka,
preserving per-aggregate order:

```java
OutboxRepository repo = new JdbcOutboxRepository(dataSource, /* bucketCount */ 256);

// Fail-fast guard: write-side and relay must agree on bucketCount, or rows silently land in
// buckets no worker polls. Call once per process (write-side and relay usually run separately).
BucketCountGuard.check(dataSource, /* bucketCount */ 256);

OutboxStore      store      = new JdbcOutboxStore(dataSource, /* maxAttempts */ 10);
TopicRouter      router     = TopicRouter.kebabWithSuffix("-topic");
OutboxDispatcher dispatcher = new KafkaRelay(kafkaProducerConfig, router, KafkaRelayConfig.of("/tandem/orders"));
WorkerPool       relay      = new WorkerPool(store, dispatcher, RelayConfig.defaults());
relay.start();   // on shutdown: relay.stop();  (in-flight rows recovered by lease)
```

Spring users write none of the above: `tandem-spring-producer` autoconfigures the write side (plus
the `TransactionalOutboxTemplate`, `@TransactionalOutbox`, and Spring-events tiers) and
`tandem-spring-relay` autoconfigures and starts the relay. Both bind from `tandem.*` properties with
IDE completion and a commented reference YAML. See the [Spring sample](#try-it),
[LLD-spring-producer.md](docs/LLD-spring-producer.md) and [LLD-spring-config.md](docs/LLD-spring-config.md).

**Relay as a container**: [`tandem-relay`](apps/tandem-relay/) is that relay prebuilt as a container image
(and an executable jar), configured through environment variables, for when the relay should run as a
process of its own without you writing one. It is built in this repository and released on its own
`relay-v*` tags, apart from the library, and published as `ghcr.io/alirux/tandem-relay` for
`linux/amd64` and `linux/arm64`. Running it, its probes and its versions:
[The Relay Image](https://tandem-codingful.readthedocs.io/relay-image/).

**Consume-side**: with the inbox on Spring Kafka, one annotation makes the listener's effect happen once:

```java
@KafkaListener(topics = "order-topic", groupId = "billing")
@TransactionalInbox
public void on(ConsumerRecord<String, byte[]> record) {
    invoices.record(record.value());   // runs once per event, in the transaction that advances the mark
}
```

It is sound only when the producer serializes the writers of each aggregate (above), a failed event is
retried in place rather than moved to a retry topic, and an ordinary consumer group reads the topic. Read the
[prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/) before going live.

## Logging

Tandem ships **no logging configuration** — routing and formatting are the consuming application's
job, not the library's:

| Module | Logs via | To see its logs |
|---|---|---|
| `tandem-jdbc` (relay lifecycle, claim/reclaim cycles) | `java.lang.System.Logger` (JDK built-in, zero dependencies) | Needs a bridge — see below |
| `tandem-kafka` (publish/encode/send failures) | SLF4J | Nothing to do: picked up by the same SLF4J binding your Kafka client already uses |
| `tandem-core`, `tandem-test` | Nothing — no I/O, errors surface as exceptions | — |

Bridge `System.Logger` to your backend with one dependency — no code, it self-registers via
`ServiceLoader`:

```kotlin
runtimeOnly("org.slf4j:slf4j-jdk-platform-logging:2.0.16")
```

`INFO` covers relay lifecycle; `DEBUG` covers per-cycle detail (claims, reclaims) for
troubleshooting a stalled relay — set on the `com.codingful.tandem.jdbc` and
`com.codingful.tandem.kafka` logger names. Full policy, including a bridge-free alternative and
what Tandem never logs: [HLD-logging.md](docs/HLD-logging.md).

## Documentation

### User guides

Each side has its own guide: [the outbox's](https://tandem-codingful.readthedocs.io/) and
[the inbox's](https://tandem-inbox.readthedocs.io/en/latest/).

| If you want to... | Read |
|---|---|
| Publish your first event | [Getting Started](https://tandem-codingful.readthedocs.io/getting-started/) |
| Adopt the outbox in an application with real traffic | [Adoption Guide](https://tandem-codingful.readthedocs.io/adoption/) |
| Read events, with or without the inbox | [Consuming Events](https://tandem-codingful.readthedocs.io/consuming-events/) |
| Apply each event once with the inbox | [Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/), [with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/), [Prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/) |
| See both sides work together, failures included | [Tandem and Tandem Inbox Together](https://tandem-inbox.readthedocs.io/en/latest/with-tandem/) |
| Know what happens under failure, and shape a deployment | [Reliability and Topology](https://tandem-codingful.readthedocs.io/reliability/) |
| Run the relay as a container | [The Relay Image](https://tandem-codingful.readthedocs.io/relay-image/) |
| Check that your database is supported (Aurora, AlloyDB, Neon, Supabase, ...) | [Database Compatibility](https://tandem-codingful.readthedocs.io/compatibility/) |
| Monitor, alert, and follow an event across services | [Observability](https://tandem-codingful.readthedocs.io/observability/), [the inbox's](https://tandem-inbox.readthedocs.io/en/latest/observability/) |
| Act on a stuck outbox | [Admin API](https://tandem-codingful.readthedocs.io/admin-api/), [Command Line](https://tandem-codingful.readthedocs.io/cli/) |
| Recover a consumer: skip, reset or delete marks | [Recovery and Operations](https://tandem-inbox.readthedocs.io/en/latest/recovery/) |
| Size and tune it | [Performance and Sizing](https://tandem-codingful.readthedocs.io/performance-and-sizing/) |
| Test your use of it, and upgrade safely | [Testing and Upgrades](https://tandem-codingful.readthedocs.io/testing-and-upgrades/), [testing a consumer](https://tandem-inbox.readthedocs.io/en/latest/testing/) |
| Publish to RabbitMQ, or in your own format | [Publishing to RabbitMQ](https://tandem-codingful.readthedocs.io/rabbitmq/), [Publishing Your Own Message Format](https://tandem-codingful.readthedocs.io/message-format/) |
| Tune the producer and the extension points | [Advanced Integration](https://tandem-codingful.readthedocs.io/advanced-integration/) |
| Look up a property | [Outbox](https://tandem-codingful.readthedocs.io/configuration/), [inbox](https://tandem-inbox.readthedocs.io/en/latest/configuration/) |
| Find the cause of a problem | [Outbox](https://tandem-codingful.readthedocs.io/troubleshooting/), [inbox](https://tandem-inbox.readthedocs.io/en/latest/troubleshooting/) |
| Handle personal data and erasure requests | [Personal Data and GDPR](https://tandem-codingful.readthedocs.io/personal-data/) |

### API reference

Javadoc for every published module of the outbox, served from the artifacts on Maven Central. `latest` follows
the newest release; replace it with a version (`.../tandem-core/0.6.0/index.html`) to read the API
of the version you actually depend on.

| Module | Contents |
|---|---|
| [tandem-core](https://javadoc.io/doc/com.codingful/tandem-core/latest/index.html) | Models, ports, exceptions and pure logic (zero runtime dependencies) |
| [tandem-jdbc](https://javadoc.io/doc/com.codingful/tandem-jdbc/latest/index.html) | Write-side insert and the relay engine (PostgreSQL baseline) |
| [tandem-cloudevents](https://javadoc.io/doc/com.codingful/tandem-cloudevents/latest/index.html) | The CloudEvents envelope for a stored row, independent of the transport that carries it |
| [tandem-kafka](https://javadoc.io/doc/com.codingful/tandem-kafka/latest/index.html) | `OutboxDispatcher` over the Kafka producer (CloudEvents binary binding) |
| [tandem-rabbitmq](https://javadoc.io/doc/com.codingful/tandem-rabbitmq/latest/index.html) | `OutboxDispatcher` over AMQP 0.9.1 (CloudEvents binary binding); independently versioned, outside the BOM |
| [tandem-test](https://javadoc.io/doc/com.codingful/tandem-test/latest/index.html) | In-memory collaborators and the Testcontainers helper |
| [tandem-spring-producer](https://javadoc.io/doc/com.codingful/tandem-spring-producer/latest/index.html) | Spring Boot autoconfiguration — write-side (outbox INSERT + the convenience tiers) |
| [tandem-spring-relay](https://javadoc.io/doc/com.codingful/tandem-spring-relay/latest/index.html) | Spring Boot autoconfiguration — relay engine, wiring whichever publish adapter is present |
| [tandem-spring-modulith](https://javadoc.io/doc/com.codingful/tandem-spring-modulith/latest/index.html) | Spring Modulith integration (Boot 4 only): Tandem as the outbox behind its event externalization |
| [tandem-micrometer](https://javadoc.io/doc/com.codingful/tandem-micrometer/latest/index.html) | `TandemMetrics` backed by a Micrometer `MeterRegistry` |
| [tandem-tracing-otel](https://javadoc.io/doc/com.codingful/tandem-tracing-otel/latest/index.html) | Trace capture and relay publish spans without Spring |
| [tandem-admin](https://javadoc.io/doc/com.codingful/tandem-admin/latest/index.html) | Optional REST operations layer over the outbox and the relay |

`tandem-bom` is a version platform and carries no javadoc; `tandem-cli` is a Go module with its own
[command reference](apps/tandem-cli/docs/cli/tandem-cli.md). The inbox's modules, each with a README of its
own, are listed in [inbox/README.md](inbox/README.md#modules).

### Design documents

Tandem is designed spec-first — every feature has an HLD (architecture/decisions) and, where there's
a swappable boundary, a per-module LLD. Start with [HLD.md](docs/HLD.md) for the overall
architecture; the full index of every design document, what it covers, and its status is in
[CONTRIBUTING.md#design-documents](.github/CONTRIBUTING.md#design-documents). The inbox's documents are in
[inbox/docs/](inbox/docs/HLD.md).

## Design principles

- **Pareto's Law** — simple for ≥ 80% of use cases; minority-case complexity is opt-in or out of scope.
- **Hexagonal (Ports & Adapters)** — a pure core defines ports; technology modules are adapters.
- **Minimal client footprint** — the part you import has minimal, ideally zero, external dependencies.
- **API-first** — external APIs are defined contract-first (OpenAPI) before implementation.

## Building & testing

Gradle (Kotlin DSL), Java 17 toolchain (auto-provisioned). Use the wrapper:

```bash
./gradlew test     # unit tests only — no Docker required
./gradlew check    # full verification, incl. @Tag("integration") Testcontainers tests (need Docker)
./gradlew build    # compile + unit tests + assemble
```

Integration tests spin up real PostgreSQL and Kafka via Testcontainers, so they need a running
Docker daemon (Docker Desktop or Colima); without one, run `./gradlew check -x integrationTest`.
Per-module coverage is written to each module's `build/reports/jacoco/test/jacocoTestReport.xml`.
For a single project-wide report that also credits cross-module coverage (e.g. a `tandem-jdbc`
integration test exercising a `tandem-core` class) to the class that owns it, run:

```bash
./gradlew :tandem-coverage:aggregatedCoverageReport   # unit + integration + e2e, all modules
```

It lands in `tools/tandem-coverage/build/reports/jacoco/aggregated/` (HTML + XML) and is the report CI
uploads to Codecov.

Tandem Inbox, the consumer side, lives under [`inbox/`](inbox/) as a build of its own: run `./gradlew` from
that directory ([inbox/README.md](inbox/README.md)).

## Build & license

- **Build:** Gradle · **Java:** 17+ · **Published to:** Maven Central (`com.codingful`)
- **Database:** PostgreSQL 14+ (14, 16 and 18 verified in CI; managed and PostgreSQL-derived
  engines are covered by the
  [compatibility matrix](https://tandem-codingful.readthedocs.io/compatibility/))
- **License:** Apache 2.0 ([LICENSE](LICENSE)); the
  [user guide](https://tandem-codingful.readthedocs.io/) is published under
  [CC BY 4.0](LICENSE-docs)

Tandem publishes standard, non-shaded JARs — third-party libraries are not bundled and
are resolved separately from Maven Central under their own licenses. The runtime footprint
is listed in [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).

Contributor conventions are in [AGENTS.md](AGENTS.md).

## Known issues & limitations

Behaviours of what **is** shipped that can surprise you in production. Each one is a deliberate
trade-off or a tracked gap — none is a bug report. (For what is *not yet* shipped, see
[Future work](#future-work) below.)

- **A permanently failed event stops its aggregate.** A row that exhausts `maxAttempts` (default
  10) blocks every later event of that aggregate; other aggregates are unaffected. `blocked.count`
  makes the blast radius observable. **Resolution:** the Admin API's replay/discard endpoints
  unblock it: see the [Admin API guide](https://tandem-codingful.readthedocs.io/admin-api/).

- **Tandem preserves ordering, it doesn't create it.** Concurrent writers to one aggregate must be
  serialized by your write side — a row lock, an explicit flush before the outbox insert, or
  `lockedWrite()`. The relay reports the violations it sees (`tandem.outbox.order_violation.count`),
  but the check is in-memory, per-worker and bounded: it is lost on a restart, on a `LEASE` rebalance,
  and past 4096 aggregates per worker, so a non-zero reading is always real while zero is never proof
  of absence. Its reach also depends on the mode: `seq(...)` additionally catches a numbering
  that disagrees with insert order, since an `unsequenced()` row is judged on `id`. See [Usage](#usage), [HLD §4.2](docs/HLD.md#42-ordering-established-at-write-time)
  and [HLD-seq §6](docs/HLD-seq.md#6-detection-what-it-sees-and-what-it-reads-to-see-it).

- **The inbox trusts the producer's ids.** It discards an event whose id is not above the mark, so ids that
  do not grow within an aggregate, or that go back after the producer's database is restored, make it discard
  real events. Its [prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/) say how to prevent it
  and [Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/) what to do if it happens. It supports PostgreSQL and
  Kafka only, and keeps one row per aggregate ever seen.

- **Discovery latency is a poll by default.** A row is found by the next claim of the worker owning
  its bucket. That wait adapts to the traffic: it restarts at `pollIntervalFloor` (10 ms) after every
  claim that found work and climbs to `pollInterval` (100 ms) while a bucket stays quiet, so a row
  written into a live stream waits milliseconds, while the first row after a quiet stretch can wait
  the full interval. Both ends are knobs rather than floors. On PostgreSQL that last case can be
  removed with the **opt-in post-commit wakeup** (`tandem.outbox.wakeup: pg-notify`): the write-side
  signals the bucket it wrote inside its own transaction and the relay, listening on a connection of
  its own, claims at once. It is off by default, it can only make discovery faster (a lost or
  unheard signal costs latency and nothing else), and MySQL has no equivalent primitive.
  Sizing guide: [relay-sizing.md](docs/relay-sizing.md); why the latency is there and what the
  wakeup does about it: [dispatch-latency.md](docs/dispatch-latency.md).

- **`bucketCount` is immutable after the first deploy.** Re-sharding an existing outbox isn't
  supported — pick `B` once (default 256).

- **Configuration is read once, at startup.** The relay (or a single `LEASE` bucket) can be
  paused/resumed at runtime, but tunables like `pollInterval` need a restart to change.

- **Blocking JDBC only.** The relay is a thread-per-worker pool over a `DataSource`; R2DBC and
  reactive pipelines are not supported. This is not a limit on *your* runtime: an application on
  virtual threads is supported and needs no configuration, because Tandem's write path holds no
  monitor and so cannot pin a carrier, and the relay keeps its own platform threads whatever the
  host is configured to use. Measured and reasoned in
  [virtual-threads-decision.md](docs/virtual-threads-decision.md).

- **Throughput has been measured only on a burstable host.** Its capacity changes with recent CPU
  use, so the measured ceiling has ranged from 575 to 1450 events/s; latency is stable across the same
  runs (see [Measured performance](#measured-performance)). What a host with dedicated cores
  sustains is not yet known.

- **Saturation recovery is unverified on small hardware.** The saturation scenario drives past the
  ceiling and expects the backlog to drain inside a fixed window; two cores need longer than that,
  so it fails there. Nothing is lost or reordered while it happens — only the recovery deadline is
  missed.

## Future work

Not yet shipped, in no particular order:

- **Cross-aggregate causal ordering** via Lamport clocks: fully designed
  ([HLD-causal-ordering.md](docs/HLD-causal-ordering.md)) but **not built**, and nothing of it ships: no
  type, no header, no `lamport` column, no clock table, no consumer-side adapter, and no way to switch
  it on. Building it is an additive change; what it would add is listed in
  [HLD-causal-ordering.md §0](docs/HLD-causal-ordering.md).
- **MySQL support.** Fully specified and verified against MySQL 8.4
  ([LLD-jdbc §5](docs/LLD-jdbc.md)), but **not built** — no MySQL baseline DDL and no engine variant
  ship, so PostgreSQL remains the only supported database. It is more than a dialect swap: MySQL
  has no `UPDATE ... RETURNING`, so the claim becomes a two-step transaction, and the relay has to
  run at `READ COMMITTED` — under MySQL's `REPEATABLE READ` default, four relay workers are
  measurably *slower* than one, with nothing in the logs to say why.
- **Attempt-level forensic history** — a timeline of every delivery attempt per message
  (when it ran, how long it took, which worker, which error), for forensic debugging. Fully
  designed in [HLD-attempt-archive.md](docs/HLD-attempt-archive.md) but **not built**: no port,
  no table, and no Admin API endpoints ship today. It would be opt-in and off by default like
  the capabilities above, and adding it back to the API contract stays an additive change.

The full per-module status is in [CONTRIBUTING.md](.github/CONTRIBUTING.md#project-layout).

---

> **On the name.** A tandem is a bicycle whose riders share one frame and one drivetrain: they
> cannot pedal off to different destinations, and neither of them arrives without the other. The
> domain change and the event announcing it ride the same way — one transaction, committed or
> rolled back together.
>
> The word is Latin for *at length*, borrowed into English as a pun about horses harnessed one
> behind the other rather than side by side. That sense is in here too: events for one aggregate
> leave single file, in the order they were committed.
