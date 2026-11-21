# tandem-inbox-tracing-otel

The OpenTelemetry adapter of Tandem Inbox: one consumer span per record, child of the trace context the
producer propagated, with the handler running inside it.

- **Artifact**: `com.codingful:tandem-inbox-tracing-otel`.
- **Dependencies**: `tandem-inbox-core` and `opentelemetry-api`. The SDK is the application's. No Spring.
- **Design**: [LLD-observability](../../docs/LLD-observability.md) §4,
  [HLD-observability](../../docs/HLD-observability.md) §3.

## What is inside

| Type | Role |
|---|---|
| `OtelInboxSpanRecorder` | The `InboxSpanRecorder` port on the application's `OpenTelemetry`: its tracer and its propagator. |

## How it is used

```java
Inbox inbox = MarkInbox.builder("billing", store, transactions)
        .spans(new OtelInboxSpanRecorder(openTelemetry))
        .build();
```

The span, its attributes, and the Spring alternative on Spring Kafka's observation are in
[Observability](../../guide/observability.md#3-traces).

## Tests

Unit tests on the OpenTelemetry SDK with an in memory exporter; no Docker.

```bash
./gradlew :tandem-inbox-tracing-otel:test
```
