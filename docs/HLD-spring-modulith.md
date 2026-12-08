# Tandem: Spring Modulith Outbox Externalization

**Version:** 0.1  
**Status:** Accepted. Implemented in `tandem-spring-modulith` against Spring Modulith 2.1 and 2.2, not released.  
**Companion to:** [HLD.md](HLD.md) §1.1, §1.3, §1.4, §3.2, §4.2;
[LLD-spring-producer.md](LLD-spring-producer.md) §5; [LLD-spring-config.md](LLD-spring-config.md) §1, §2;
[HLD-seq.md](HLD-seq.md) §4; [LLD-kafka.md](LLD-kafka.md) §3, §5; [HLD-api-stability.md](HLD-api-stability.md)

This note decides how a Spring Modulith application uses Tandem as the outbox behind Modulith's event
externalization: what the integration module contains, how a Modulith event becomes an outbox row,
how the row reaches the topic Modulith names, what ordering it gets, how it coexists with the rest of
Modulith and of Tandem, and how it is versioned and tested.

---

## 1. Summary

- Spring Modulith externalizes selected application events to a broker. Since 2.1 it can delegate
  that work to an outbox library with `spring.modulith.events.externalization.mode=outbox` (§3).
- **Tandem is the outbox and the transport together.** A new module, `tandem-spring-modulith`,
  contributes one **recorder**: a synchronous listener that turns each selected event into an
  `OutboxMessage` and inserts it in the publisher's transaction. The Tandem relay then publishes it
  as it publishes every other row. No Modulith broker module is involved (§4).
- **Modulith decides what and where, Tandem decides how.** Selection, target and key come from
  Modulith's `EventExternalizationConfiguration`; the row, the envelope, the ordering and the
  delivery are Tandem's (§5).
- **The target is the topic.** The recorder stores it as the row's `aggregateType`; the relay routes
  such rows with a new routing mode that uses the aggregate type as the topic unchanged (§6).
- **The key is the aggregate.** Events with a key are published in commit order per key, under the
  preconditions of HLD §4.2. Events without a key, which is Modulith's default, are delivered
  without an order, each as an aggregate of its own (§5.2, §7).
- **Spring Boot 4.1 and later only**, because Modulith 2.1 requires it. The module is versioned with
  the library and listed in the BOM (§9).
- Nothing upstream has to change for it to work. Hosting the recorder in Spring Modulith is a later,
  separate step (§10).

---

## 2. Goals and non-goals

**Goals.**

- A Modulith application that already marks events with `@Externalized` (or configures an
  `EventExternalizationConfiguration` bean) moves to Tandem by adding one dependency and setting
  `mode=outbox`, without touching its events.
- The guarantees of the other write-side tiers hold unchanged: the row commits or rolls back with the
  business change, and the relay cannot tell it from a row any other Tandem writer inserted.
- **The split topology stays available** (HLD §3.2): the application carries the write side only, no
  broker client, and the relay may run as the `tandem-relay` image.
- **Modulith's own semantics are kept where Tandem has an equivalent**: its selection, its target as
  the topic, its key as the message key, its headers as message headers.

**Non-goals.**

- Replacing Modulith's Event Publication Registry, or changing how `@ApplicationModuleListener`
  listeners inside the application are invoked (§8.1).
- Supporting Modulith's native mode (`module-listener`): there the broker module sends after commit,
  and Tandem has no part in it.
- Brokers other than those the relay already serves. The recorder is broker neutral; the routing mode
  of §6 is defined for Kafka first.

---

## 3. What Spring Modulith provides

The design depends on four parts of Modulith, all public API of `spring-modulith-events-api` and
`spring-modulith-events-core`:

| Part | What it gives the recorder |
|---|---|
| `EventExternalizationConfiguration` | `supports(event)` (is it externalized), `map(event)` (the object to send), `determineTarget(event)` (a `RoutingTarget`), `getHeadersFor(event)` |
| `RoutingTarget` and `BrokerRouting` | the target (`orders` in `@Externalized("orders::#{id()}")`) and the key, evaluated from the SpEL expression against the event; the key may be `null` |
| `ExternalizationMode` | the property `spring.modulith.events.externalization.mode`, `module-listener` by default, `outbox` to delegate |
| The default configuration | events annotated `@Externalized` (or jMolecules `@Externalized`) in the application's packages; an annotation without a value targets the type name relative to its package (`order.OrderCompleted`) **with no key** |

**Outbox mode has no provider SPI.** Each provider Modulith ships today consists of a module of its
own holding the recorder, plus a block in every broker module (Kafka, AMQP, JMS, Spring Messaging)
that hands rows back to Modulith's broker transport for sending. The only shared pieces are the mode
and a factory for that transport. Tandem uses neither the broker modules nor the factory (§4, §11).

---

## 4. Shape: a recorder, and the relay as the transport

```
@Transactional business method
  └─ publishEvent(event)                      ordinary Spring event
       └─ TandemModulithEventRecorder          synchronous, in the publisher's transaction
            ├─ configuration.supports(event)   Modulith selects
            ├─ target, key, headers            Modulith routes
            └─ OutboxRepository.insert(row)    Tandem writes (same connection, same commit)

tandem relay (in process, or the tandem-relay image)
  └─ claims the row, publishes the CloudEvent to topic = target, key = aggregate id
```

**Why this shape.** Fitting Tandem into the existing provider shape would make Tandem store an opaque
row and call Modulith's broker transport back from its relay. That loses what Tandem is for: the
relay would need the application's Spring context, so the split topology is gone; Modulith's
transport sends the bare payload, so the CloudEvents envelope (HLD-cloudevents) is gone; and the
publisher with its delivery guarantees (HLD §4.4) is replaced by a `KafkaTemplate` call. The recorder
shape keeps all three, and it is also the smaller integration: no broker module needs a Tandem block.

**What the application adds**: `tandem-spring-modulith`, the Tandem schema (as for every tier), and
`spring.modulith.events.externalization.mode=outbox`. It does **not** need
`spring-modulith-events-kafka` or any other broker module; if one is present in outbox mode it
registers nothing for Tandem and stays inert.

---

## 5. The write side

### 5.1 Activation

The recorder is registered when both of these hold:

- `spring.modulith.events.externalization.mode=outbox`;
- `spring.modulith.events.externalization.enabled` is not `false` (Modulith's own switch).

What it needs from the context is looked up when the recorder is created, not put in its conditions:
Modulith's `EventExternalizationConfiguration`, the listener of Tandem's application events tier (the
write side `tandem-spring-producer` configures) and a `PayloadSerializer`. A missing one fails startup
with a `TandemConfigurationException` naming it. A bean condition would leave the recorder silently
absent instead, with the mode set to `outbox` and every event lost; a lookup at creation time also needs
no ordering against the autoconfigurations that contribute those beans.

With the module present and the mode left at `module-listener`, nothing is registered and one `WARN`
line at startup names the property to set. It is a `WARN`, not an error, because the application
still runs, on Modulith's native externalization; and not an `INFO`, because nobody adds this module
to leave it off.

### 5.2 From event to row

For each event the configuration `supports`, in the publisher's thread:

| Row field | Source | Rule |
|---|---|---|
| `aggregateType` | `determineTarget(event)`, the target | the topic, unchanged (§6) |
| `aggregateId` | the key from `BrokerRouting.getKey(event)` | when the key is `null`, a random UUID: the event is an aggregate of its own (§7) |
| `seq` | none | always `unsequenced()`: Modulith events carry no number (HLD-seq §4.1, §4.4) |
| `lockedWrite` | `tandem.modulith.locked-write` | off by default (§7) |
| `type` | the class of the original event | fully qualified name, the CloudEvents `type` |
| `payload` | `map(event)`, serialized by the application's `PayloadSerializer` | the same serializer, and the same Jackson rules, as the other Spring tiers (LLD-spring-producer §2.1) |
| `headers` | `getHeadersFor(event)` | each value rendered with `String.valueOf`; a `null` value is dropped. Row headers reach the wire as Kafka headers (LLD-kafka §3.3) |

**The key is evaluated as Modulith's own transports evaluate it**: `BrokerRouting` receives an
`EvaluationContext` whose bean resolver is the application's `BeanFactory`. A key expression that
references a bean (`@Externalized("orders::#{@keys.of(#this)}")`) therefore resolves the same way in
both modes; without the resolver it would work in `module-listener` mode and fail with Tandem.

**The insert goes through the application events tier.** The recorder hands the message it built to the
listener of LLD-spring-producer §5, which inserts an `OutboxMessage` as it is; the transaction checks of
§5.3 are that listener's, so both paths into the outbox apply them identically. The recorder runs before
every other listener of the event, so the check for an event selected twice (§5.3) happens before either
path inserts anything.

Trace and correlation capture is the repository's, as for every tier (HLD-tracing §7): nothing in
the recorder.

**Where `map` and `determineTarget` apply.** Selection, target, key and headers are computed on the
original event; only the payload goes through `map`. That is the order Modulith's own transports
follow, so a configuration written for the native mode routes the same way here.

### 5.3 Fail-fasts

All of them throw `OutboxInsertException` in the publisher's thread, so the business transaction
rolls back and nothing is published half way:

- **No active transaction.** A synchronous listener also runs under autocommit, where the insert
  would not be atomic with the business change. Same check, same message shape as the application
  events tier (LLD-spring-producer §5).
- **A connection the transaction does not own.** The `TransactionBindingGuard` of
  `tandem-spring-producer` applies unchanged.
- **An event selected twice.** An event that the Modulith configuration supports **and** for which
  the application events tier has a mapper would be inserted twice. An `OutboxMessage` published
  directly is not one: the recorder leaves it to the events tier, which writes it once, as it is. The recorder refuses it on the first such event. The check cannot run at startup: which
  types Modulith selects is a predicate over instances, not a list.
- **A payload `map` turns into a Spring `Message`.** Modulith's transports honour the message's own
  headers; Tandem would have to decide which of them are its row headers and which are transport
  settings. Refused, with the event type, until a real use case defines the mapping (§12).
- **A payload `map` turns into `null`.** No payload is left to write, and serializing `null` would
  give the row a meaning nobody chose. Refused, with the event type: an event that should not leave
  the application belongs outside the selection.

A serializer failure propagates as `PayloadSerializationException`, as on the other tiers.

---

## 6. Routing: the target is the topic

The relay routes a row with its `TopicRouter`; the default is `kebab-case(aggregateType) + suffix`
(LLD-kafka §5), so a target `orders` would land on `orders-topic`, and the default target
`order.OrderCompleted` on a name nobody chose. Modulith users name their topic in `@Externalized` and
expect it as written.

**Decision: a routing mode that uses the aggregate type as the topic.** A new relay key,
`tandem.kafka.topic-routing`, with two values:

- `kebab-with-suffix`, the default, today's behaviour;
- `aggregate-type`, the topic is the row's `aggregateType` unchanged.

The key is additive (HLD §1.4): a relay that never sets it behaves as today. An application bean of
type `TopicRouter` still takes precedence over both, as it does now. The same key serves the
`tandem-relay` image, which is how a split deployment selects it.

**The consequence to state.** The mode applies to every row the relay publishes. An outbox that
holds both Modulith rows and rows from the other tiers must, in this mode, give those rows an
`aggregateType` that is their topic too, or contribute a `TopicRouter` of its own that tells the two
apart. A service that externalizes through Modulith usually does so for all its events, so the mixed
case is the minority one (HLD §1.1).

**Where else the aggregate type shows.** The topic name becomes the row's aggregate type everywhere
Tandem reads that field, not only in routing:

- the Admin API, as a field of every row and as a filter, so a replay by aggregate type is a replay
  by topic (HLD-admin-api);
- the relay's `ERROR` line for a row it cannot encode, as `aggregateType`;
- the CloudEvents `type` fallback (LLD-kafka §3), which the recorder never reaches, since it always
  sets `type`.

It is not a metric tag, and it is not the CloudEvents `subject`, which is the aggregate id (§7).

**Rejected: a routing header on the row**, read by the default router when present. It would work
for mixed outboxes without a mode, but the header would reach the wire with the other row headers
unless a stripping rule were added, and either way it is a new name in two contracts, the row and the
message (HLD §1.4), to serve the minority case.

---

## 7. Ordering

**With a key**, the key is the aggregate id. Rows of one key are published in `id` order, which is
commit order under the precondition of HLD §4.2: writers of one aggregate are serialized before the
row is inserted. In a Modulith application the event usually comes from a method that saved the
aggregate root, and the flush that saves it is that serialization (HLD-seq §3.3). A writer that only
inserts children of the aggregate sets `tandem.modulith.locked-write=true`, and every row the recorder
writes takes the transaction-scoped advisory lock of HLD-seq §4.2. It is off by default because it
turns concurrent writers of one key into waiters, a behaviour change to choose, not to inherit.

Order is decided by the database, never by the clock of the instance that wrote the row, and a
reorder is counted by the relay's ordering violation detector (HLD-seq §6), as for every
unsequenced row.

**Without a key**, each event gets a random aggregate id: it is delivered, retried and replayable,
and has no order relative to any other event. That is what Modulith's native mode gives every event,
and it keeps the default `@Externalized` working.

The random id is also what the consumer sees, and that is a difference from the native mode to
state. It is the Kafka key, where native mode sends no key at all, so a consumer cannot tell a keyless
event by its key, and the producer spreads such events across partitions one record at a time instead
of filling a batch per partition as it does for keyless records. It is the CloudEvents `subject` too,
an id that names no entity. Sending no key would need a row without an aggregate, which the schema,
the bucket assignment and the ordering model of every Tandem contract rule out; the difference is the
price of keeping one row shape.

**Rejected: failing on a `null` key.** It would turn the default `@Externalized` into a startup or
runtime error for every application that has not written a key expression, to protect an ordering
the application never asked for.

**Modulith's `serialize-externalization` flag** does not apply: it serializes Modulith's own
after-commit sends, and in outbox mode those do not exist. Ordering is Tandem's, per key.

---

## 8. Coexistence

### 8.1 Modulith's Event Publication Registry

The recorder is a plain synchronous listener, not a transactional event listener, so the registry
does not record a publication for it. Every `@ApplicationModuleListener` in the application is
recorded and retried by the registry as before. The two mechanisms have separate jobs: the registry
for listeners inside the application, Tandem for what leaves it.

### 8.2 The application events tier of `tandem-spring-producer`

Both can be active in one application: the tier for events with an `OutboxEventMapper`, the recorder
for events Modulith selects. An event both would handle fails (§5.3), so a row is never written
twice.

### 8.3 Another outbox provider for Modulith

With outbox mode on, every provider on the classpath records the selected events, so two providers
would publish each event twice, through two outboxes. The module refuses to start when it detects
another provider, and names it.

**The detection is best effort, and documented as such.** It looks for the providers Modulith ships
today by the names of their recorder classes, which are internal to Modulith and may change in any
release. It checks every bean of the context, however it listens for events. The floor and latest test runs (§9) catch a rename in the lines they cover; a provider they
do not cover, or one added later, goes undetected. The documentation therefore states the rule, one
outbox provider per application, rather than presenting the check as a guarantee.

---

## 9. Module, dependencies and versions

- **`tandem-spring-modulith`**, package `com.codingful.tandem.spring.modulith`, published, versioned
  with the library and listed in `tandem-bom`. Its only public type is the autoconfiguration; the
  recorder is package private.
- **Dependencies**: `tandem-spring-producer` (repository, binding guard, serializer, tracing) as
  `api`; Spring Modulith's `spring-modulith-events-api` and `spring-modulith-events-core` as
  `compileOnly`, since the application that wants this module already has Modulith. The client
  footprint rule holds (HLD §1.3): no broker client, no CloudEvents SDK.
- **Lines**: Spring Boot 4.1 and later, Spring Modulith 2.1 and later. Unlike the two Spring modules
  serving 3.x and 4.x with one jar, this one has no 3.x line, so it compiles against Boot 4 directly
  and has no `bootFourTest`. It renders no JSON itself, so the Jackson axis of LLD-spring-config §1.3
  reaches it only through the serializer, already gated in `tandem-spring-producer`.
- **Floor and latest**: the module compiles and runs its tests against the lowest supported Modulith
  line (2.1, on Boot 4.1); `modulithLatestTest` re-runs the unit tests against the latest one (2.2, on
  Boot 4.2), because the parts of §3 are public API but not under a compatibility promise of Modulith's,
  and §8.3 reads class names internal to it.
- Registration follows AGENTS.md (Adding a module): settings, BOM, coverage, THIRD-PARTY-NOTICES,
  module lists, and `springMetadataModules` for `tandem.modulith.locked-write`.

The `tandem.kafka.topic-routing` key of §6 belongs to `tandem-spring-relay` and to the relay image,
not to this module.

---

## 10. Upstream

The module works without any change to Spring Modulith. The path from there:

1. the module and a sample application in this repository;
2. a proposal to Spring Modulith to host the recorder as `spring-modulith-events-tandem`, which needs
   no block in any broker module and so adds less to maintain upstream than the existing providers;
3. if a provider SPI is preferred upstream, Tandem implements it as its first user.

Whether the module is hosted upstream changes where users find it, not what it does.

---

## 11. Testing

Integration tests on `TandemTestContainer` (real PostgreSQL and Kafka) with a real Modulith context,
no mocks (AGENTS.md, Testing):

- an event with a key reaches the topic named by its target, keyed by the key, as a CloudEvent with
  the event's type and Modulith's headers;
- a key expression that references a bean resolves as in `module-listener` mode;
- a rolled back business transaction publishes nothing;
- events of one key are published in commit order; events without a key are all delivered;
- a published event under autocommit, an event selected twice, and a second provider each fail as
  §5.3 and §8.3 state;
- with the mode left at `module-listener`, no row is written;
- the relay in `aggregate-type` routing mode publishes the default target unchanged.

Unit tests cover the row mapping of §5.2 against `InMemoryOutbox`.

---

## 12. Rejected alternatives

- **Tandem in the existing provider shape** (an opaque row handed back to Modulith's broker transport):
  loses the split topology, the CloudEvents envelope and Tandem's publisher (§4).
- **Reusing the application events tier with a generic mapper**: the tier selects by mapper type, and
  Modulith selects by a predicate over instances; a mapper registered for `Object` would intercept
  every payload event of the application.
- **Modulith support inside `tandem-spring-producer`**: that module serves Boot 3.x and 4.x with one
  jar, and Modulith exists only on 4.x; a conditional dependency there would add a third axis to its
  gates for a minority of its users.
- **A routing header on the row** (§6) and **failing on a `null` key** (§7).

---

## 13. Open points

- The value names of `tandem.kafka.topic-routing`, and whether the AMQP adapter gets the same mode.
- The mapping of a Spring `Message` returned by `map` (§5.3), if a use case asks for it.
