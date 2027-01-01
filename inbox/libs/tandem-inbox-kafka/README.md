# tandem-inbox-kafka

The Kafka adapter of Tandem Inbox. Today it is the mapping of a Kafka record to the delivery an
envelope reader works on, and the ids of the event in the logging context around the handler; the
library's own consumer loop comes with a later increment.

- **Artifact**: `com.codingful:tandem-inbox-kafka`.
- **Dependencies**: `tandem-inbox-core`, `kafka-clients`, and `slf4j-api`, which `kafka-clients` already
  brings.
- **Design**: [LLD-kafka](../../docs/LLD-kafka.md), [HLD §3](../../docs/HLD.md).

## What is inside

| Type | Role |
|---|---|
| `KafkaDelivery` | Builds the `Delivery` of a `ConsumerRecord`: its headers, key, payload, stream and position (partition and offset). |
| `InboxRebalanceListener` | Given to `consumer.subscribe`, tells the inbox the partitions the consumer lost, so that it no longer reports them as stuck ([Observability](../../guide/observability.md#11-plain-java)). |
| `MdcInboxSpanRecorder` | Puts `ce_id`, `ce_subject`, `ce_source` and, when present, `correlation_id` and `trace_id` in the SLF4J MDC around the handler ([Observability](../../guide/observability.md#4-the-ids-in-your-logs)). |

- `KafkaDelivery.of(record)`: the stream is the record's topic.
- `KafkaDelivery.of(record, stream)`: a logical stream name of your choice.
- `KafkaDelivery.fromRetryTopic(record, originStream)`: a record read from a retry or dead letter
  topic. It takes the stream of its origin topic and carries no position.

## How it is used

The consumer loop is the application's for now. It is written out in
[Getting started](../../guide/getting-started.md); the conditions the consumer must meet are the
prerequisites of [the main README](../../README.md#prerequisites).

## Tests

Unit tests of the mapping, of the rebalance listener and of the MDC, and an end to end integration test: a released Tandem from Maven
Central produces real events through its relay, and a consumer applies them with the inbox on
PostgreSQL and on MySQL. It needs Docker.

```bash
./gradlew :tandem-inbox-kafka:integrationTest
```
