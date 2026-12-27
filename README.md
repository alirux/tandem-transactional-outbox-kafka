<div align="center">

<img src="docs/tandem-logo-blackbg-shade.png" alt="Tandem logo" width="200" />

# Tandem

**Transactional outbox and inbox pattern for Java: reliable, ordered events from PostgreSQL to Kafka, each applied once by an idempotent consumer. Spring Boot autoconfiguration. No CDC, no Kafka Connect.**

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
| **Status** | Stable (1.x) | Early (0.x) |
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

**Outbox.** On a 2 vCPU / 8 GB cloud VM shared with PostgreSQL, Kafka and the load driver, from your `COMMIT`
to Kafka's acknowledgement:

| Latency at 600 events/s | Sustained throughput | Recovery after an outage | Lost or reordered events |
|---|---|---|---|
| **13 ms** median, 87 ms p99 | **1200 to 1400 events/s** | about 3400 to 3700 rows/s | **zero**, at every rate |

Treat them as a floor: the host is small, shared and burstable, and its ceiling has ranged from 575 to 1450
events/s. Past the ceiling nothing is dropped: the excess waits in the outbox.

**Inbox.** One round trip to PostgreSQL per event, 0.57 to 0.70 ms at the median on a laptop.

Charts: [tandem.codingful.com/performance](https://tandem.codingful.com/performance/). Method and sizing:
[the outbox's](https://tandem-codingful.readthedocs.io/performance-and-sizing/) and [the inbox's](https://tandem-inbox.readthedocs.io/en/latest/performance/)
guide. Raw runs: [docs/benchmark-results/](docs/benchmark-results/).

## Key features

**Outbox**

- **Order per aggregate**, with full parallelism across aggregates.
- **At-least-once relay** with retries, backoff and failover. A stuck event blocks only its own aggregate.
- **Embedded or standalone**, one instance or many, coordinated through the database alone.
- **Low latency without a tight poll**: polling adapts to the traffic.
- **CloudEvents by default**, on Kafka or RabbitMQ, or [your own format](https://tandem-codingful.readthedocs.io/message-format/).
- **A light client**: the part you import is the outbox insert, and `tandem-core` has no dependencies.
- **Plain Java or Spring Boot** 3.x and 4.x, [with one artifact](guide/testing-and-upgrades.md#25-spring-boot-generations).
- **Operations included**, all opt-in: [metrics and traces](https://tandem-codingful.readthedocs.io/observability/), an
  [Admin API](https://tandem-codingful.readthedocs.io/admin-api/) and a [command line](https://tandem-codingful.readthedocs.io/cli/)
  to inspect, replay and discard.

**Inbox**

- **One transaction** for the check and your handler's writes: they succeed or fail together.
- **No table of processed messages**: one row per aggregate, and a repeat is recognized however old it is.
- **Late events are reported**, not silently dropped.
- **One annotation on Spring Kafka**, or one call in plain Java.
- **Recorded recovery operations** on the marks, metrics, traces and an opt-in Admin API.
- **[An adoption skill](https://tandem-inbox.readthedocs.io/en/latest/adoption/)** for Claude Code, which writes the integration
  and a test.

## Architecture in detail

<img src="docs/tandem-architecture.png" alt="Tandem architecture: your application writes the domain change and the outbox row in one transaction to PostgreSQL; the Tandem relay polls tandem_outbox, publishes to Apache Kafka keyed by aggregate_id, and marks the row done; no CDC, no Kafka Connect, no extra infrastructure" width="100%" />

Only the write must run in your application: the relay can run anywhere that reaches the database. When an event
fails, only its own aggregate waits:

<img src="docs/tandem-message-flow.svg" alt="Three outbox events moving through commit, tandem_outbox, relay claim and Kafka publish; one of them fails at the relay stage and stays blocked while the other two, sharing its bucket, keep flowing" width="100%" />

The design is in the [outbox's HLD](docs/HLD.md) and the [inbox's HLD](inbox/docs/HLD.md).

## Add the dependency

Each side has its own BOM and version. Take the current one from Maven Central
([outbox](https://central.sonatype.com/artifact/com.codingful/tandem-bom),
[inbox](https://central.sonatype.com/artifact/com.codingful/tandem-inbox-bom)); what changed is on the
[Releases](https://github.com/alirux/tandem-transactional-outbox-kafka/releases) page.

```kotlin
// the service that publishes, on Spring Boot
implementation(platform("com.codingful:tandem-bom:x.y.z"))
implementation("com.codingful:tandem-spring-producer")      // the write
implementation("com.codingful:tandem-spring-relay")         // the relay
implementation("com.codingful:tandem-kafka")                // publishing to Kafka

// the service that consumes, on Spring Kafka
implementation(platform("com.codingful:tandem-inbox-bom:x.y.z"))
implementation("com.codingful:tandem-inbox-spring-kafka")
```

Maven, plain Java and the database schema are in the getting started guides
([outbox](https://tandem-codingful.readthedocs.io/getting-started/), [inbox](https://tandem-inbox.readthedocs.io/en/latest/getting-started/)). For
RabbitMQ, take [`tandem-rabbitmq`](https://tandem-codingful.readthedocs.io/rabbitmq/) in place of `tandem-kafka`: it has a
version of its own.

## Usage

**Publish**: insert the event inside your own transaction.

```java
@Transactional
public Order placeOrder(Order order) {
    orderRepository.save(order);
    outboxRepository.insert(OutboxMessage.builder()
        .aggregateId(order.id())
        .aggregateType("Order")          // published to order-topic
        .type("com.acme.order.placed")
        .unsequenced()                   // or seq(...): one of the two is required
        .payload(serialize(order))
        .build());
    return order;
}
```

On Spring Boot the relay starts with your application. It can also run
[in plain Java](https://tandem-codingful.readthedocs.io/getting-started/#6-step-4-start-the-relay), or as a
[prebuilt container image](https://tandem-codingful.readthedocs.io/relay-image/), `ghcr.io/alirux/tandem-relay`.

> **Writers to one aggregate must be serialized.** Tandem preserves the order your write side establishes; it
> does not create one. With JPA, flush before the insert; where there is no row to lock, use `lockedWrite()`.
> Read [the precondition](https://tandem-codingful.readthedocs.io/adoption/#1-the-one-precondition-that-can-actually-block-you)
> before going live. The inbox relies on it too.

**Consume**: with the inbox, one annotation makes the listener's effect happen once.

```java
@KafkaListener(topics = "order-topic", groupId = "billing")
@TransactionalInbox
public void on(ConsumerRecord<String, byte[]> record) {
    invoices.record(record.value());   // runs once per event, in the transaction that advances the mark
}
```

It needs a few things from the producer and from your consumer: read its
[prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/) first.

## Documentation

| | Outbox | Inbox |
|---|---|---|
| **Start** | [Getting Started](https://tandem-codingful.readthedocs.io/getting-started/), [Adoption Guide](https://tandem-codingful.readthedocs.io/adoption/) | [Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/), [with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/), [both sides together](https://tandem-inbox.readthedocs.io/en/latest/with-tandem/) |
| **Understand** | [Reliability and Topology](https://tandem-codingful.readthedocs.io/reliability/), [Consuming Events](https://tandem-codingful.readthedocs.io/consuming-events/) | [Prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/), [Handler Contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/) |
| **Operate** | [Observability](https://tandem-codingful.readthedocs.io/observability/), [Admin API](https://tandem-codingful.readthedocs.io/admin-api/), [Command Line](https://tandem-codingful.readthedocs.io/cli/) | [Observability](https://tandem-inbox.readthedocs.io/en/latest/observability/), [Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/) |
| **Look up** | [Configuration](https://tandem-codingful.readthedocs.io/configuration/), [Databases](https://tandem-codingful.readthedocs.io/compatibility/), [Troubleshooting](https://tandem-codingful.readthedocs.io/troubleshooting/) | [Configuration](https://tandem-inbox.readthedocs.io/en/latest/configuration/), [Compatibility](https://tandem-inbox.readthedocs.io/en/latest/compatibility/), [Troubleshooting](https://tandem-inbox.readthedocs.io/en/latest/troubleshooting/) |

The full lists are in [the outbox's guide](https://tandem-codingful.readthedocs.io/) and
[the inbox's guide](https://tandem-inbox.readthedocs.io/en/latest/). For how Tandem treats personal data, see
[Personal Data and GDPR](https://tandem-codingful.readthedocs.io/personal-data/). The design documents are indexed in
[CONTRIBUTING](.github/CONTRIBUTING.md#design-documents).

### API reference

Javadoc of the outbox's published modules. `latest` follows the newest release; put a version in its place to read
the one you depend on. The inbox's modules are listed in [inbox/README.md](inbox/README.md#modules).

| Module | Contents |
|---|---|
| [tandem-core](https://javadoc.io/doc/com.codingful/tandem-core/latest/index.html) | Models, ports, exceptions and pure logic (zero runtime dependencies) |
| [tandem-jdbc](https://javadoc.io/doc/com.codingful/tandem-jdbc/latest/index.html) | Write-side insert and the relay engine (PostgreSQL baseline) |
| [tandem-cloudevents](https://javadoc.io/doc/com.codingful/tandem-cloudevents/latest/index.html) | The CloudEvents envelope for a stored row, independent of the transport that carries it |
| [tandem-kafka](https://javadoc.io/doc/com.codingful/tandem-kafka/latest/index.html) | `OutboxDispatcher` over the Kafka producer (CloudEvents binary binding) |
| [tandem-rabbitmq](https://javadoc.io/doc/com.codingful/tandem-rabbitmq/latest/index.html) | `OutboxDispatcher` over AMQP 0.9.1 (CloudEvents binary binding); independently versioned, outside the BOM |
| [tandem-test](https://javadoc.io/doc/com.codingful/tandem-test/latest/index.html) | In-memory collaborators and the Testcontainers helper |
| [tandem-spring-producer](https://javadoc.io/doc/com.codingful/tandem-spring-producer/latest/index.html) | Spring Boot autoconfiguration for the write side (outbox INSERT + the convenience tiers) |
| [tandem-spring-relay](https://javadoc.io/doc/com.codingful/tandem-spring-relay/latest/index.html) | Spring Boot autoconfiguration for the relay engine, wiring whichever publish adapter is present |
| [tandem-spring-modulith](https://javadoc.io/doc/com.codingful/tandem-spring-modulith/latest/index.html) | Spring Modulith integration (Boot 4 only): Tandem as the outbox behind its event externalization |
| [tandem-micrometer](https://javadoc.io/doc/com.codingful/tandem-micrometer/latest/index.html) | `TandemMetrics` backed by a Micrometer `MeterRegistry` |
| [tandem-tracing-otel](https://javadoc.io/doc/com.codingful/tandem-tracing-otel/latest/index.html) | Trace capture and relay publish spans without Spring |
| [tandem-admin](https://javadoc.io/doc/com.codingful/tandem-admin/latest/index.html) | Optional REST operations layer over the outbox and the relay |

## Known issues & limitations

Deliberate trade-offs that can surprise you. Each is explained in
[Known Limitations](guide/known-limitations.md).

- **A permanently failed event stops its aggregate** until you replay or discard it. The others keep flowing.
  **Since 1.1** you can list the aggregate types that may go on without an event that can never be delivered.
- **Order is preserved, not created**: concurrent writers to one aggregate must be serialized by your write side.
- **The first event after a quiet stretch waits for a poll**, up to 100 ms by default; an opt-in wakeup removes it.
- **The bucket count cannot change** after the first deployment.
- **Settings are read at startup**: changing one needs a restart.
- **PostgreSQL and blocking JDBC only.** Virtual threads are fine; R2DBC is not supported.
- **Throughput has been measured only on a small, burstable host.**
- **The inbox trusts the producer's ids**: if they go back, for example after a restore of its database, it
  discards real events until you [reset the marks](https://tandem-inbox.readthedocs.io/en/latest/recovery/).

## Future work

Designed, not built: [causal ordering across aggregates](docs/HLD-causal-ordering.md),
[MySQL support](docs/LLD-jdbc.md#5-postgresql-vs-mysql) and a
[history of every delivery attempt](docs/HLD-attempt-archive.md).

## Building & contributing

```bash
./gradlew test     # unit tests, no Docker
./gradlew check    # everything, with real PostgreSQL and Kafka in Docker
```

The inbox is a build of its own: run the same commands from [`inbox/`](inbox/). How to contribute, the modules and
the coverage report are in [CONTRIBUTING](.github/CONTRIBUTING.md), the conventions in [AGENTS.md](AGENTS.md).

## License

[Apache 2.0](LICENSE); the outbox's user guide is under [CC BY 4.0](LICENSE-docs). Tandem's jars bundle no third-party
library: what they bring to your classpath is in [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).

---

> **On the name.** A tandem is a bicycle whose riders share one frame and one drivetrain: they
> cannot pedal off to different destinations, and neither of them arrives without the other. The
> domain change and the event announcing it ride the same way: one transaction, committed or
> rolled back together.
>
> The word is Latin for *at length*, borrowed into English as a pun about horses harnessed one
> behind the other rather than side by side. That sense is in here too: events for one aggregate
> leave single file, in the order they were committed.
