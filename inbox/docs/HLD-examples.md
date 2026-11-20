# Tandem Inbox: Examples

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#21-examples).

Runnable applications that use Tandem and Tandem Inbox together, on the model of Tandem's
`examples/tandem-sample*`. They show the whole chain, from the producer's transaction to the
consumer's effect; the guide chapter of §4 explains it.

## 1. Where they live

- In this repository, under `examples/`, with flat project paths as every module
  (`:tandem-inbox-sample`). Never in Tandem's repository.
- Not published: out of the BOM, out of the javadoc and publishing conventions of the libraries, out
  of the stability contracts ([HLD-api-stability §1](HLD-api-stability.md#1-what-100-freezes)).
- Tandem is a released artifact from Maven Central, the `tandem` version of the catalog, the same one
  the integration tests use. Tandem Inbox is a project dependency: an example always shows the code
  of its own commit.

## 2. The modules

| Module | Shows | Increment |
|---|---|---|
| `tandem-inbox-sample` | Plain Java: Tandem's outbox and in process relay on the producer, `Inbox.apply` with `JdbcTransactions` on the consumer. | 1 |
| `tandem-inbox-sample-spring` | The same story on Spring Boot: Tandem's Spring starter on the producer, the Spring Kafka tier of Tandem Inbox on the consumer. | 2 |

Each later integration tier gets its example in the same increment (RabbitMQ in 8, Quarkus in 9),
with the same story. The examples have no LLD: this file and each module's README are their design.

## 3. The story

One story for every example, so that they differ only in the integration:

- **Two services, two databases.** An orders service writes an order and its events with Tandem
  (`lockedWrite()`, so its writers are serialized). A billing service applies them to a customer
  balance with Tandem Inbox. One PostgreSQL container holds two databases, `orders` and `billing`;
  neither service reads the other's.
- **An effect that is not idempotent on purpose.** Each `OrderPaid` adds its amount to the
  customer's balance. A duplicate applied twice would show as a wrong balance.
- **Steps**, each printed as it runs:

| # | Step | What it shows |
|---|---|---|
| 1 | Place and pay orders for two customers, interleaved. | The producer's transaction: the order and its event commit together. |
| 2 | The billing service applies the events. | Every event `APPLIED`, the balances right. |
| 3 | The billing service stops after its transaction commits and before its offsets are committed, then starts again. | The redelivered events are `DUPLICATE`: the balances do not change. |
| 4 | The billing service reads the whole topic again from the start. | A full re read is safe: every event `DUPLICATE`. |
| 5 | For contrast, the same re read with a handler that does not use the inbox. | The balances double: what Tandem Inbox prevents. |

- **It checks itself.** At the end the example compares the balances with the expected ones and exits
  with a non zero code on any difference.
- The story stops at deduplication. Poison events, recovery operations and observability belong to
  the guide's chapters and, from increment 3 and 4, may be added as further steps.

## 4. Code and narration

- Tandem's style: Docker is the only prerequisite, Testcontainers start PostgreSQL and Kafka, the
  relay runs in process, `run.sh` and `run.cmd` start the example from any directory.
- Each step is tagged with who owns it, as in Tandem's sample: `[PRODUCER]` and `[CONSUMER]` (the
  application's code), `[TANDEM]` and `[TANDEM INBOX]` (the libraries, configured and started, never
  called inside), `[DEMO-ONLY]` (containers, topic creation, the narration).
- The two services are two packages, `...sample.orders` and `...sample.billing`. The billing package
  imports no Tandem class: only Tandem Inbox and the Kafka client, as a real consumer would. A test
  of the module checks it.
- One integration test per example runs the story end to end and asserts the balances; `check` runs
  it like any other integration test.

## 5. Documentation

- The guide chapter "Tandem and Tandem Inbox together"
  ([HLD-documentation §2](HLD-documentation.md#2-user-guide)) walks through the chain on the plain
  example: what each side configures, the prerequisites that join them (serialized writers, ids that
  never go back, one consumer per aggregate), what happens at each failure. It quotes the example's
  code and links to it; it does not repeat Tandem's guide on the producer side, it links to it.
- Getting Started ends with the command that runs the example of its tier.
- Each example has its README, as every module.

## 6. Open questions

- Whether the Spring example is one application with both services or two applications started
  together: settled in the LLD of increment 2.
