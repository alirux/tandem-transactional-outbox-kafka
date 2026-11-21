# tandem-inbox-micrometer

The Micrometer adapter of Tandem Inbox: the inbox's metrics (applied, duplicates, ordering violations,
failures, unrecorded skips, skips, stuck partitions, latencies) on the application's `MeterRegistry`.

- **Artifact**: `com.codingful:tandem-inbox-micrometer`.
- **Dependencies**: `tandem-inbox-core` and `micrometer-core`. No Spring.
- **Design**: [LLD-observability](../../docs/LLD-observability.md) §3,
  [HLD-observability](../../docs/HLD-observability.md).

## What is inside

| Type | Role |
|---|---|
| `MicrometerInboxMetrics` | The `InboxMetrics` port on a `MeterRegistry`: the meters, their names (as constants) and their tags. |

## How it is used

```java
Inbox inbox = MarkInbox.builder("billing", store, transactions)
        .metrics(new MicrometerInboxMetrics(meterRegistry))
        .build();
```

On Spring Boot, adding the module next to the actuator is enough: the autoconfiguration of
[tandem-inbox-spring](../tandem-inbox-spring/README.md) binds it. The metrics, and the alerts to set on
them, are in [Observability](../../guide/observability.md).

## Tests

Unit tests on a `SimpleMeterRegistry`; no Docker.

```bash
./gradlew :tandem-inbox-micrometer:test
```
