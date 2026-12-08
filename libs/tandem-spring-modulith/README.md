<div align="center">

<img src="docs/tandem-spring-modulith-logo.png" alt="Tandem for Spring Modulith logo" width="200" />

# tandem-spring-modulith

</div>

An outbox provider for Spring Modulith's event externalization in `outbox` mode
(`spring.modulith.events.externalization.mode=outbox`, Spring Modulith 2.1 or later, Spring Boot 4.1
or later).

Everything Spring Modulith decides stays Spring Modulith's: which events are externalized
(`@Externalized`, or your `EventExternalizationConfiguration`), their target, their key, the `map`
step and the headers. What this provider replaces is the part after the selection: how the event is
stored in your transaction and how it reaches the broker.

The design is in [HLD-spring-modulith](../../docs/HLD-spring-modulith.md); a runnable application is
the [Modulith sample](../../examples/tandem-sample-modulith/README.md).

## What is different from the other outbox providers

The outbox providers Spring Modulith documents store the event in your transaction, then hand it back
to a Spring Modulith broker module (`spring-modulith-events-kafka`, `-amqp`, `-jms`, `-messaging`),
which sends it with the application's own template. Tandem is the store **and** the transport:

| | Other outbox providers | Tandem |
|---|---|---|
| Who writes the row | the provider, in your transaction | the same: one `tandem_outbox` row, same connection, same commit |
| Who sends it | the Spring Modulith broker module, inside your application | the **Tandem relay**: in your application, or a separate process (the [relay image](../../guide/relay-image.md)) that needs nothing of your code |
| Broker module needed | yes | **no**; one left on the classpath stays inert |
| Order on the topic | the provider's | **commit order per key**, kept across retries and relay restarts |
| Message on the wire | the mapped payload | the mapped payload as the record value, plus [CloudEvents](https://cloudevents.io) binary headers (`ce_id`, `ce_type`, `ce_source`, `ce_subject`, …) |
| Operations | the provider's | Tandem's: retries with a quarantine after `max-attempts`, metrics, the Admin API and CLI to inspect and replay rows |

Only one outbox provider may be active: two would each record and publish every event. The module
refuses to start when it finds one of the providers Spring Modulith documents (see
[What fails](#what-fails-and-when)).

## Why it works this way

- **Tandem sends the message itself, instead of handing it back to a broker module.** If the relay
  called Spring Modulith's broker transport, it would need your application's Spring context, so it
  could no longer run as a separate process; the message would lose its CloudEvents envelope; and
  delivery would rest on a template call instead of Tandem's publisher, which keeps the order per key
  through retries. It is also the smaller integration: no broker module needs code for Tandem.
- **The target is the topic, as written.** You name the topic in `@Externalized` and expect to find
  it there. The module names it on each row, in a header the relay reads and does not publish, so rows
  you write in other ways keep Tandem's own naming.
- **An event without a key gets a random one, rather than being refused.** A bare `@Externalized`,
  Spring Modulith's default, keeps working without a key expression, and gives what the default mode
  gives: delivery, with no order. Sending no key at all is not possible, because every Tandem row
  belongs to an aggregate, and that is what Tandem's ordering and sharding are built on.
- **`locked-write` is off by default.** Turning it on makes concurrent writers of one key wait for
  each other: a change of behaviour you choose, not one you inherit.
- **A misconfiguration fails, and fails early.** A missing write side, a second provider or an event
  selected twice would otherwise lose or duplicate events without a word, which is what an outbox is
  there to prevent. So the module stops the application at startup, or rolls the transaction back,
  rather than staying silently inactive.
- **The Event Publication Registry is left alone.** It retries your listeners inside the application;
  Tandem delivers what leaves it. Two separate jobs, so neither replaces the other.

## Setup

**1. Swap the provider.** Remove the other outbox provider and, unless something else uses it, the
Spring Modulith broker module. Add this module, and the relay with its Kafka transport where the relay
runs in your application:

```kotlin
dependencies {
    implementation(platform("com.codingful:tandem-bom:x.y.z"))
    implementation("com.codingful:tandem-spring-modulith")
    // The relay. Leave both out when it runs as the tandem-relay image.
    implementation("com.codingful:tandem-spring-relay")
    implementation("com.codingful:tandem-kafka")
}
```

**2. Create Tandem's tables** with your migration tool, as the other providers need theirs:
[Getting Started, step 2](../../guide/getting-started.md#4-step-2-create-the-schema). Spring
Modulith's own `event_publication` table is unrelated and stays as it is.

**3. Configure:**

```yaml
spring:
  modulith:
    events:
      externalization:
        mode: outbox              # unchanged: outbox mode, now served by Tandem

tandem:
  kafka:
    source: /orders/service       # the CloudEvents source of every message this application publishes
    topic-from-header: true       # publish to the target Spring Modulith computes, unchanged
    producer:
      bootstrap.servers: localhost:9092
```

`topic-from-header: true` is what makes the target in `@Externalized("orders::…")` the topic
name. Without it the relay applies its own naming (`orders` would become `orders-topic`)
and logs one warning. Events you write with Tandem's other APIs keep that naming, in the same outbox.
The relay must run Tandem 1.1 or later.

**4. Your events and listeners do not change.**

```java
@Externalized("orders::#{orderId()}")
public record OrderCompleted(String orderId) {}

@Transactional
public void complete(String orderId) {
    // ... change the order ...
    events.publishEvent(new OrderCompleted(orderId));   // written to tandem_outbox in this transaction
}
```

## How Spring Modulith's concepts map

| Spring Modulith | With Tandem |
|---|---|
| `supports(event)`, `@Externalized` selection | unchanged: only selected events are written |
| target (`orders` in `orders::#{orderId()}`) | the Kafka topic, as written (with `topic-from-header: true`) |
| default target of a bare `@Externalized` (`order.OrderCompleted`) | that same string as the topic |
| key (`#{orderId()}`) | the Kafka key, **and the unit of ordering**: events of one key are published in commit order |
| no key | a random UUID per event, used as the Kafka key and the CloudEvents `subject`; such events have no order between them |
| key expressions that call beans (`#{@keys.of(#this)}`) | resolved against your `BeanFactory`, as in the broker modules |
| `map(event)` | the record value, serialized by your Jackson (Tandem's `PayloadSerializer`) |
| `headers(event)` | Kafka headers, each value as a string; `null` values are dropped |
| the event's class | `ce_type`, the fully qualified class name |
| Event Publication Registry, `@ApplicationModuleListener` | unchanged: the registry keeps tracking and retrying your listeners; Tandem's recorder is not a transactional listener and adds no entry |
| `spring.modulith.events.externalization.serialize-externalization` | does not apply: ordering per key is Tandem's |
| `spring.modulith.events.externalization.enabled=false` | turns this module off too |
| `mode: module-listener` (the default) | this module does nothing, and logs a `WARN` at startup naming the `mode` property |

## Ordering per key

Events of one key are published in the order their transactions committed, as long as those
transactions are serialized on that key. Saving the aggregate root in the method that publishes the
event does that already. When the writers of one key only insert rows that do not conflict (children
of the aggregate, for example), set `tandem.modulith.locked-write: true`: each event then takes a
transaction-scoped lock on its key before it is written. It is off by default, because it makes
concurrent writers of one key wait for each other.

## What fails, and when

**At startup**, with `mode: outbox`:

- another outbox provider for Spring Modulith on the classpath. The check knows the providers Spring
  Modulith documents today, by class name, so it is best effort: keep one provider per application;
- no Tandem write side (configured by `tandem-spring-producer` when the application has a single
  `DataSource`);
- no `PayloadSerializer` (one is configured when Jackson is on the classpath).

**When an event is published**, with an `OutboxInsertException` that rolls the business transaction
back:

- the event is published outside a transaction, where its row could not commit with your change;
- the event is also selected by a Tandem `OutboxEventMapper` (Tandem's own Spring events tier), so it
  would be written twice;
- `map` turns the event into a Spring `Message`, or into `null`.

## Configuration

| Property | Default | Meaning |
|---|---|---|
| `tandem.modulith.locked-write` | `false` | Each event takes a transaction-scoped lock on its key before it is written (see [Ordering per key](#ordering-per-key)). |

The relay's settings, `topic-from-header` included, are in the
[configuration guide](../../guide/configuration.md); what consumers receive is in
[Consuming events](../../guide/consuming-events.md).

---

*Spring and Spring Modulith are trademarks of Broadcom Inc. and/or its subsidiaries. Tandem is an
independent project and is not affiliated with or endorsed by Broadcom.*
