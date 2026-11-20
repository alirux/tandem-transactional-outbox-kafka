# Tandem Inbox: Quarkus Integration

Status: draft. Direction only, not designed yet: increment 9 of the roadmap
([HLD §6.1](HLD.md#61-roadmap-after-the-first-release)); the content below records the direction, not
a committed design. Part of the [HLD](HLD.md); the reasoning is in
[background.md](background.md#9-quarkus-integration).

Tandem has no Quarkus extension: its write side runs on Quarkus through the container's transactional
`DataSource`. Tandem Inbox offers one, because on the consumer side the integration point is the
messaging framework, not only the `DataSource`.

## 1. Module

`tandem-inbox-quarkus`: a Quarkus extension, with the usual `runtime` and `deployment` artifacts. It
builds on **SmallRye Reactive Messaging** (`@Incoming`), the messaging model Quarkus applications
already use, not on the consumer loops of `tandem-inbox-kafka` and `tandem-inbox-rabbitmq`. One
extension covers both transports, since both are SmallRye connectors.

## 2. Usage

| Tier | API | How it works |
|---|---|---|
| **Plain** | Inject `Inbox`, call it in a `@Transactional` method | `inbox.apply(event, handler)` updates the mark and runs the handler only for a new event. |
| **Annotation** | `@TransactionalInbox` on an `@Incoming` method | An interceptor updates the mark before the method, in its JTA transaction, and skips the method on a duplicate. |

- Imperative model first: a blocking, ordered `@Incoming` method, a JTA transaction (Narayana), the
  mark written through the Agroal `DataSource` enlisted in it. It commits with Hibernate ORM, Panache
  or plain JDBC writes on the same datasource.
- The event identity comes from the connector's CloudEvents metadata when it is present, from the
  headers otherwise ([HLD §2](HLD.md#2-event-identity)).
- The stream defaults to the channel's topic or queue, configurable per channel; a dead letter topic
  re-driven later is read under the stream of its origin topic ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)).
- No active transaction: fail fast.
- The message is acknowledged after the method returns, hence after the commit.
- Each processing attempt runs in a transaction of its own.
- Unordered processing (`@Blocking(ordered = false)`) on an inbox channel fails at build time. So does a
  channel consuming through a Kafka share group, if the connector offers one
  ([HLD §3.4](HLD.md#34-prerequisite-one-consumer-at-a-time-per-aggregate)).
- The reactive model (Hibernate Reactive, Mutiny, reactive SQL clients) is later: the mark store needs
  a non blocking port of its own.

## 3. Errors

The connectors' failure strategies decide what happens to a message the method rejects. On an inbox
channel:

| Strategy | Effect for the inbox | Decision |
|---|---|---|
| `fail` (Kafka default) | The channel stops and the application turns unhealthy. | Allowed. |
| `ignore` | The message is acknowledged without its effect: a silent skip. | Fails at build time. |
| `dead-letter-queue` | A skip. | Allowed only through the recorded skip of [HLD-recovery §2](HLD-recovery.md#2-operations). |
| `delayed-retry-topic` | Later events of the aggregate are applied first on the main topic: the retried one, read under the stream of its origin topic ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)), falls below the mark and is lost as an ordering violation. | Fails at build time. |

- The posture common to every integration holds: an unrecorded skip, whatever its cause, is detected
  and reported ([HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips)). The build time
  refusals above add a prevention where the configuration makes the silent skip certain before start.
- Retry in place, without limit and with backoff, before the failure strategy is reached: the inline
  behaviour of [HLD-modes §1](HLD-modes.md#1-inline-default).
- RabbitMQ channels follow [HLD-rabbitmq §2, §3](HLD-rabbitmq.md#2-prerequisite-one-consumer-at-a-time-per-aggregate):
  one consumer per aggregate, no requeue, no reject without the recorded skip.

## 4. Configuration and observability

- Configuration under `tandem.inbox.*` through `@ConfigMapping`, validated at build time where
  possible, with the same names as on Spring (the policy on an ordering violation among them).
- Metrics bind to `quarkus-micrometer` when present. Traces: Quarkus' OpenTelemetry already opens a
  span for each incoming message, so Tandem Inbox adds its attributes to it
  ([HLD-observability §3](HLD-observability.md#3-traces)).
- A SmallRye Health readiness check reports a channel stuck longer than a configured age.
- The mark table ships as Flyway and Liquibase migrations, for the application to include.
- Works in native mode; Dev Services (Kafka, PostgreSQL) need nothing from the extension.

## 5. Open questions

- How the in place retry is wired: SmallRye Fault Tolerance around the transaction, or the
  interceptor's own loop. The order of the two interceptors decides whether each attempt gets a new
  transaction.
- How a retry without limit coexists with the Kafka connector's throttled commit strategy, which marks
  the channel unhealthy when a record stays unacknowledged too long.
- Whether the extension belongs in this repository or in the Quarkiverse.
