# tandem-inbox-core

The functional core of Tandem Inbox: it decides whether an event is applied or discarded, from the
high-water mark of its aggregate, and defines the ports the adapters implement.

- **Artifact**: `com.codingful:tandem-inbox-core`.
- **Dependencies**: none at runtime, JDK only. This is an invariant of the module.
- **Project overview**: [the main README](../../README.md).
- **Design**: [LLD-core](../../docs/LLD-core.md), [HLD](../../docs/HLD.md).

## What is inside

| Package | Content |
|---|---|
| `core` | `MarkInbox`, the implementation of the inbox, with its builder; `MarkAdmin`, the implementation of the operations on the marks; the values they work on (`InboxEvent`, `MarkKey`, `Mark`, `Position`, `Delivery`, `Advance`, `Outcome`, `MarkSelector`, `Audit`, `Operation`, `MarkSummary`); `OrderViolationPolicy`; `InboxSpanAttributes`, the span name and attribute keys; the exceptions. |
| `core.port` | The ports. Provided: `Inbox`, `InboxAdmin`. To implement: `InboxHandler` (the application), `MarkStore`, `MarkAdminStore` and `TransactionContext` (a store adapter), `EnvelopeReader` (a message format), `InboxMetrics` and `InboxSpanRecorder` (no-op by default). |
| `core.envelope` | The built in envelope readers: `CloudEventsReader` for Tandem's CloudEvents headers, `TandemRawReader` for its raw envelope. |

## How it is used

An application rarely depends on this module alone: it takes a store adapter
([tandem-inbox-jdbc](../tandem-inbox-jdbc/README.md)) and a transport adapter
([tandem-inbox-kafka](../tandem-inbox-kafka/README.md)), which bring the core with them.

```java
Inbox inbox = MarkInbox.builder("billing", store, transactions)
        .window(8)                                          // ids kept per aggregate, default 8
        .orderViolationPolicy(OrderViolationPolicy.DISCARD) // or FAIL
        .metrics(metrics)                                   // default: no-op
        .spans(spans)                                       // default: no-op
        .build();
```

The whole flow, with the handler and the consumer loop, is in the guide:
[Getting started](../../guide/getting-started.md) and [The handler contract](../../guide/handler-contract.md).
The operations (skip, reset, delete) are in [Recovery and Operations](../../guide/recovery.md).

## Tests

Unit tests only, on the in-memory collaborators of
[tandem-inbox-test](../tandem-inbox-test/README.md); no Docker.

```bash
./gradlew :tandem-inbox-core:test
```
