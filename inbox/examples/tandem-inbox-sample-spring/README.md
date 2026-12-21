# tandem-inbox-sample-spring

A runnable example of Tandem and Tandem Inbox together, on Spring Boot: an orders service that writes
events with Tandem's Spring modules, and a billing service that applies them once with the Spring Kafka
tier of Tandem Inbox. The same story as the [plain example](../tandem-inbox-sample/README.md). Not published.

- **Artifact**: none. It is an application, outside the BOM and the libraries' publishing and javadoc
  conventions.
- **Dependencies**: `tandem-inbox-spring-kafka` as a project dependency; Spring Boot and Spring Kafka as
  real dependencies; Tandem's `tandem-spring-producer`, `tandem-spring-relay` and `tandem-kafka` (the
  `tandem` version of the catalog, from Maven Central, never the outbox's working tree); Testcontainers and the
  PostgreSQL driver for the demo infrastructure.
- **Design**: [HLD-examples](../../docs/HLD-examples.md) §6. The story, the steps and the tags of the
  output are in the [guide chapter](../../guide/with-tandem.md).

## What is inside

One process, two Spring Boot contexts, each with the beans of one service only and its own
configuration file.

| Type | Role |
|---|---|
| `sample.spring.SampleSpringApplication` | The entry point: starts the infrastructure, runs the story, exits non zero if a check fails. |
| `sample.spring.Live` | Demo only: the live mode, orders without end and the standalone Admin API server, driven from the terminal. |
| `sample.spring.Story` | The five steps and the final check, callable from a test; starts and stops the two contexts. |
| `sample.spring.Infrastructure`, `Offsets`, `Outcomes` | Demo only: PostgreSQL with two databases and Kafka; the admin client that moves the group's offsets; the `InboxMetrics` that counts the inbox's decisions for the narration. |
| `sample.spring.orders.OrderService` | The producer: an order and its event in one transaction, with Tandem's `TransactionalOutboxTemplate` and `lockedWrite()`. Tandem's relay starts itself from `orders.yml`. |
| `sample.spring.billing.BalanceListener` | The consumer's listener and all its use of Tandem Inbox: `@KafkaListener` and `@TransactionalInbox` on one method. Read it first. |
| `sample.spring.billing.ContrastListener` | Step 5 only: the same effect without the inbox, in a group of its own. |

The billing package imports no Tandem class. A Spring Boot application class and a YAML file per service
(`orders.yml`, `billing.yml`) complete it.

## How to run it

Docker is the only prerequisite. From any directory:

```bash
examples/tandem-inbox-sample-spring/run.sh        # run.cmd on Windows
```

`run.sh --live` tells no story: it places and pays orders without end and starts the standalone Admin API
server on the billing database, to try `tandem-inbox-cli` on a real consumer until `quit`; `poison` sends an
event billing cannot apply, to try the skip. It builds the
server's image of this commit first. The walkthrough is in the
[guide](../../guide/with-tandem.md#live-mode-try-the-command-line).

## Tests

```bash
./gradlew :tandem-inbox-sample-spring:check
```

A unit test checks that the billing package names no Tandem class; an integration test (needs Docker) runs
the whole story and asserts the balances.
