<div align="center">

<img src="docs/tandem-inbox-logo.svg" alt="Tandem Inbox logo" width="200" />

# Tandem Inbox

**Exactly-once effects for the events Tandem delivers at least once: one number per aggregate, no message table.**

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Java](https://img.shields.io/badge/Java-17%2B-orange.svg)](#)
[![Status](https://img.shields.io/badge/status-0.x-yellow.svg)](docs/HLD.md)

</div>

## What is Tandem Inbox?

The consumer side of [Tandem](https://github.com/alirux/tandem-transactional-outbox-kafka): it turns Tandem's at-least-once
delivery into an effect applied exactly once.

<img src="docs/tandem-flow.svg" alt="Tandem's chain animated: the order service writes its change and an outbox row in one transaction; Tandem's relay publishes the row to Kafka, one partition per aggregate; Tandem Inbox applies each event whose id is above the mark of its aggregate; event 1042 of order-7, published again by the relay, finds the mark at 1042 and is dropped" width="100%" />

A simplified simulation, to show how the pieces work together: times are shortened and failures are left
out.

**An inbox that stores no messages.** The default mode does not store the messages it receives.
It keeps one number per aggregate: the highest `ce_id` applied, written in the same transaction as the
handler's effect. A redelivered event has a `ce_id` that is not higher, and is discarded. The state
grows with the number of aggregates, not of messages: a redelivery is recognized however old it is,
and a full re-read of the topic is safe.

The price is one row per aggregate ever seen, which is never removed. It suits aggregates that
receive many events; with short lived aggregates the rows can outgrow a table of processed messages
that has a retention window.

<img src="docs/tandem-inbox-flow.svg" alt="Three Kafka records moving through Tandem Inbox: event 42 of order-7 advances its mark from 41 to 42 and its handler runs in the same transaction; the redelivery of event 41 finds the mark at 42 and is discarded without running the handler; order-9 advances on its own mark" width="100%" />

## Modes

| Mode | What it does | When |
|---|---|---|
| **Inline** (default) | Deduplicates with the high-water mark inside the transaction of the effect, then commits the Kafka offset. | You only need deduplication. |
| **Parallel per aggregate** (later) | The same, with the aggregates of one partition processed in parallel. | A slow or failing event must not hold back the other aggregates of its partition. |
| **Durable** (opt-in, later) | Stores each message in a table and commits the offset; a worker applies it in its own transaction. | You need per-aggregate blocking, retries with backoff, slow handlers or an operator console. |

## Prerequisites

The high-water mark relies on `ce_id` growing within each aggregate, and on the events of an
aggregate reaching one consumer at a time, in order. An event that arrives late is discarded and
reported, not applied. That holds when:

- the producer's writers are **serialized per aggregate** (Tandem's `lockedWrite()` or an explicit
  flush on the aggregate root);
- the producer's ids **never go back** (a restore of its database, or a failover that loses its last
  transactions, needs an operator's action on the consumer);
- the consumer is an ordinary Kafka consumer group, not a share group, and **partitions are added to
  a topic only once its consumers have no lag**;
- a failed event is **retried in place**, never moved to a retry topic.

See [docs/HLD.md](docs/HLD.md).

## Databases

PostgreSQL 14 or later. **Since 0.2**, MySQL 8.4 and 9.7 too: what differs there is in the guide, [On MySQL](guide/mysql.md).
The marks live in the database of your effects; the producer's can be another one.

## Modules

| Module | Role |
|---|---|
| [`tandem-inbox-bom`](libs/tandem-inbox-bom/README.md) | The bill of materials: one version for every published module. |
| [`tandem-inbox-core`](libs/tandem-inbox-core/README.md) | The deduplication decision, the operations on the marks and the ports. |
| [`tandem-inbox-jdbc`](libs/tandem-inbox-jdbc/README.md) | The store of the mark, on PostgreSQL and MySQL. |
| [`tandem-inbox-kafka`](libs/tandem-inbox-kafka/README.md) | The Kafka side, and the ids of the event in the logging context. |
| [`tandem-inbox-spring`](libs/tandem-inbox-spring/README.md) | The join with Spring's transaction, `@TransactionalInbox` and the autoconfiguration. |
| [`tandem-inbox-spring-kafka`](libs/tandem-inbox-spring-kafka/README.md) | `@KafkaListener` support, the default error handler and the recorded skip. |
| [`tandem-inbox-micrometer`](libs/tandem-inbox-micrometer/README.md) | The metrics on a Micrometer `MeterRegistry`. |
| [`tandem-inbox-tracing-otel`](libs/tandem-inbox-tracing-otel/README.md) | One OpenTelemetry span per record, child of the producer's trace. |
| [`tandem-inbox-admin`](libs/tandem-inbox-admin/README.md) | The REST Admin API over the operations on the marks, on Spring MVC, off by default. |
| [`tandem-inbox-test`](libs/tandem-inbox-test/README.md) | Test support for applications and adapter authors. |
| [`tandem-inbox-admin-server`](apps/tandem-inbox-admin-server/README.md) | The Admin API with no consumer, as a container image and a jar under `apps/`, not on Maven Central. |
| [`tandem-inbox-cli`](apps/tandem-inbox-cli/README.md) | The command line over the Admin API, a Go binary under `apps/` released on its own. |
| [`tandem-inbox-sample`](examples/tandem-inbox-sample/README.md) | A runnable example with Tandem, not published. |
| [`tandem-inbox-sample-spring`](examples/tandem-inbox-sample-spring/README.md) | The same example on Spring Boot, not published. |
| [`tandem-inbox-benchmark`](tools/tandem-inbox-benchmark/README.md) | The benchmark harness under `tools/`, not published. |

Each module's README says what is inside it, its dependencies and how to run its tests.

Tandem Inbox reads the message format Tandem publishes (CloudEvents headers on Kafka records). It does
not depend on Tandem's classes, so it works with any Tandem release that keeps that format.

## Build

```bash
./gradlew build
```

Requires JDK 17 or later (the toolchain is provisioned automatically). The command line is a Go module
outside the Gradle build: `make -C apps/tandem-inbox-cli build test`.

## Documentation and adoption

The user guide is in [guide/](guide/index.md): getting started, the handler contract, errors, recovery, the
Admin API and the command line, observability, troubleshooting, compatibility and performance. The design is in [docs/](docs/HLD.md).

A Claude Code skill adds Tandem Inbox to a consumer: it inspects the application, asks for the decisions
only you can take, and writes the integration and a test. This repository is its marketplace:

```text
/plugin marketplace add alirux/tandem-transactional-outbox-kafka
/plugin install tandem-inbox@tandem
```

What it does and never does is in the [guide](guide/adoption.md).

## Status

Increments 1 to 5 are implemented: the plain tier on PostgreSQL, the Spring Kafka tier, the operations on
the marks (skip, reset, delete, each recorded), the observability adapters (Micrometer, OpenTelemetry, the
MDC), and the first release. Increment 12 adds the REST Admin API, its standalone server and the command
line. MySQL 8.4 and 9.7, from increment 7, come with 0.2. The released versions are on
[Maven Central](https://central.sonatype.com/artifact/com.codingful/tandem-inbox-bom), and the
[guide](guide/index.md#adding-it-to-your-build) has the coordinates. Before 1.0.0 a minor version may change what
an application relies on ([Compatibility](guide/compatibility.md#3-what-100-freezes)).

## License

Apache License 2.0, see [LICENSE](LICENSE).
