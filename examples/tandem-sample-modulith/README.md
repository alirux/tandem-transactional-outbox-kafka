# Spring Modulith with Spring Boot 4

A runnable example of Tandem as the outbox behind Spring Modulith's event externalization
([HLD-spring-modulith](../../docs/HLD-spring-modulith.md)), on Spring Boot 4, PostgreSQL and Kafka.
How to set the module up in an application of your own is in its
[README](../../libs/tandem-spring-modulith/README.md).

With Docker running, use `./examples/tandem-sample-modulith/run.sh` (or `run.cmd` on Windows).
Alternatively, from the repository root:

```sh
./gradlew :tandem-sample-modulith:run
./gradlew :tandem-sample-modulith:check
```

## What the application is

Two Spring Modulith application modules, and no Tandem code in either:

- **`order`** places orders, adds lines and completes them, each in a transaction that changes the
  order's row and publishes an event. The events are marked `@Externalized("orders::#{orderId()}")`:
  topic `orders`, keyed by the order id.
- **`shipping`** reacts to a completed order with an `@ApplicationModuleListener`, the Spring Modulith
  way, and publishes `ShipmentScheduled`, marked `@Externalized` with no value: Spring Modulith names
  its topic after the type (`shipping.ShipmentScheduled`) and gives it no key.

What puts Tandem behind it is configuration (`application.yml`) and one dependency,
`tandem-spring-modulith`:

```yaml
spring.modulith.events.externalization.mode: outbox   # Spring Modulith hands its events to Tandem
tandem.kafka.topic-routing: aggregate-type            # the relay publishes to the topic Modulith names
```

## What the runner shows

1. The order module used as an application would: two orders with interleaved calls, and a third
   whose completion fails after its event was published.
2. `tandem_outbox`: one row per externalized event, written in the transaction that published it.
   The aggregate type is Spring Modulith's topic and the aggregate id its key. The failed completion
   left no row: it rolled back with the order's change.
3. `event_publication`: Spring Modulith's registry still tracks the deliveries to the shipping
   listener, and retries them. Tandem's recorder adds no entry of its own.
4. The `orders` topic, read with a real Kafka consumer: each order's events in commit order.
5. The `shipping.ShipmentScheduled` topic: the keyless events, each delivered with a random key and
   no order relative to the others.

The application exits when the narration ends. `check` runs `SampleModulithSmokeIT`, which boots the
same application and asserts the same story end to end.
