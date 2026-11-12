<div align="center">

<img src="docs/tandem-inbox-logo.svg" alt="Tandem Inbox logo" width="200" />

# Tandem Inbox

**Exactly-once effects for the events Tandem delivers at least once: one number per aggregate, no message table.**

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Java](https://img.shields.io/badge/Java-17%2B-orange.svg)](#)
[![Status](https://img.shields.io/badge/status-early%20design-lightgrey.svg)](docs/HLD.md)

</div>

## What is Tandem Inbox?

The consumer side of [Tandem](https://github.com/alirux/tandem-transactional-outbox-kafka): it turns Tandem's at-least-once
delivery into an effect applied exactly once.

**An inbox without the costs of an inbox.** The default mode does not store the messages it receives.
It keeps one number per aggregate: the highest `ce_id` applied, written in the same transaction as the
handler's effect. A redelivered event has a `ce_id` that is not higher, and is discarded. The state
grows with the number of aggregates, not of messages: no retention window, no cleanup, and a full
re-read of the topic is safe.

## Modes

| Mode | What it does | When |
|---|---|---|
| **Inline** (default) | Deduplicates with the high-water mark inside the transaction of the effect, then commits the Kafka offset. | You only need deduplication. |
| **Durable** (opt-in, later) | Stores each message in a table and commits the offset; a worker applies it in its own transaction. | You need per-aggregate blocking, retries with backoff, slow handlers or an operator console. |

## Prerequisite

The high-water mark relies on `ce_id` growing within each aggregate, which holds only when the
producer's writers are **serialized per aggregate** (Tandem's `lockedWrite()` or an explicit flush on
the aggregate root). See [docs/HLD.md](docs/HLD.md).

## Modules

| Module | Content |
|---|---|
| `tandem-inbox-core` | The deduplication decision, the ports and the handler contract. JDK only. |
| `tandem-inbox-jdbc` | The high-water mark store on PostgreSQL. |
| `tandem-inbox-kafka` | The Kafka consumer loop: reads Tandem's CloudEvents records, commits offsets after the transaction. |

Tandem Inbox reads the message format Tandem publishes (CloudEvents headers on Kafka records). It does
not depend on Tandem's classes, so it works with any Tandem release that keeps that format.

## Build

```bash
./gradlew build
```

Requires JDK 17 or later (the toolchain is provisioned automatically).

## Status

Early design. Nothing is published yet.

## License

Apache License 2.0, see [LICENSE](LICENSE).
