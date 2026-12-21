# tandem-inbox-sample

A runnable example of Tandem and Tandem Inbox together, on plain Java: an orders service that writes
events with Tandem, and a billing service that applies them once with Tandem Inbox. Not published.

- **Artifact**: none. It is an application, outside the BOM and the libraries' publishing and javadoc
  conventions.
- **Dependencies**: `tandem-inbox-core`, `tandem-inbox-jdbc` and `tandem-inbox-kafka` as project
  dependencies; Tandem (the `tandem` version of the catalog, from Maven Central, never the outbox's working tree);
  Testcontainers and the PostgreSQL driver for the demo infrastructure.
- **Design**: [HLD-examples](../../docs/HLD-examples.md). The story, the five steps and the tags of the
  output are in the [guide chapter](../../guide/with-tandem.md).

## What is inside

| Type | Role |
|---|---|
| `sample.SampleApplication` | The entry point: starts the infrastructure, runs the story, exits non zero if a check fails. |
| `sample.Story` | The five steps and the final check, callable from a test. |
| `sample.Infrastructure` | Demo only: PostgreSQL with two databases (`orders`, `billing`), Kafka, the topic. |
| `sample.orders.OrderService` | The producer: an order and its event in one transaction, with `lockedWrite()`. |
| `sample.orders.OrdersRelay` | Tandem's relay, configured and started in process. |
| `sample.billing.BalanceHandler` | The consumer's handler and all its use of Tandem Inbox: the setup of the inbox and `Inbox.apply` on a non idempotent balance. Read it first. |
| `sample.billing.BillingService` | The consumer around the handler: the poll loop, the offset commits, the replays of the story. |

The billing package imports no Tandem class.

## How to run it

Docker is the only prerequisite. From any directory:

```bash
examples/tandem-inbox-sample/run.sh        # run.cmd on Windows
```

## Tests

```bash
./gradlew :tandem-inbox-sample:check
```

A unit test checks that the billing package names no Tandem class; an integration test (needs Docker) runs
the whole story and asserts the balances.
