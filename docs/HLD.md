# Tandem — High-Level Design

**Version:** 1.0  
**Status:** Draft  
**License:** Apache 2.0

---

## 1. Purpose & Scope

Tandem is a Java library that implements the **Transactional Outbox Pattern**: reliable event delivery, ordered per aggregate, from a relational database to a message broker (Apache Kafka; RabbitMQ through a separately versioned connector), without external CDC infrastructure, Kafka Connect, or two-phase commit.

**In scope:**
- Atomic insertion of outbox messages within existing domain transactions
- Sharded, at-least-once relay from the outbox table to the broker, embedded in the application or run as the standalone `tandem-relay` image, by one instance or several coordinated by bucket leases (§3.2)
- CloudEvents (CNCF) as the default publication envelope, behind a replaceable message format (§4.8)
- Per-aggregate happens-before ordering, with the relay reporting any order violation it observes (§4.2, §7)
- Replay of failed or historical messages, and discard of a failed one (§8)
- Port-based operational monitoring (`TandemMetrics`; optional Micrometer adapter) and opt-in trace propagation (§7.1)
- An optional, contract-first Admin API, and the `tandem-cli` client built on it (§7.2)
- Optional Spring Boot autoconfiguration, split into a producer and a relay module, with four write-side usage tiers (plain, template, annotation, Spring application events)

**Designed, not yet built:**
- MySQL support: specified and verified by experiment, with PostgreSQL the only database that ships today (§5.4)
- Cross-aggregate causal ordering via per-aggregate Lamport clocks, together with its Kafka Streams and Flink adapters (opt-in; §9)

**Out of scope:**
- Consumer-side deduplication (responsibility of consuming services, which deduplicate on the event id, unique by construction)
- Schema registry / Avro / Protobuf serialization (the payload serializer is pluggable; none of these is built in)
- Strict global total ordering across aggregates (the §9 design offers causal, happens-before, ordering only)
- Vector-clock concurrency *detection* (Lamport clocks order causally but cannot detect concurrency)

### 1.1 Design philosophy: Pareto's Law

Tandem optimises for the **80%**: a service backed by a relational database (PostgreSQL; MySQL once built) and Kafka that needs reliable, ordered event delivery. For that majority, Tandem must be a near-drop-in: add the dependency, create the table, insert in your existing transaction. Everything the common case needs (per-aggregate ordering, failover, monitoring, replay) works out of the box with sensible defaults.

The hard **20%** (extreme scale, cross-aggregate causal ordering, exotic datastores, massive analytical fan-out) is served **without taxing the 80%**:

- **Complexity is opt-in, never imposed.** Spring is optional; tracing, the Admin API and lease coordination are off until configured; the RabbitMQ connector and the benchmark harness are separate modules; cross-aggregate causal ordering is designed as opt-in. The simple path stays simple.
- **Sensible defaults over configuration.** The common case should need almost no tuning: workers = cores × 2, a 60 s row lease, exponential backoff with jitter on retries, a single relay instance owning every bucket, and, in the Spring tiers, a payload serializer on the application's own Jackson.
- **Provide the key, don't reinvent the engine.** For the 20% that needs a stream processor or exotic ordering, Tandem integrates rather than re-implementing those systems: the §9 design feeds its Lamport key to Kafka Streams and Flink through adapters.
- **Scope discipline.** A feature that would complicate the 80% path to serve a fraction of the 20% is pushed out of scope or into an optional module, not folded into the core.

**Decision rule:** if a proposed feature makes the common case harder, slower, or more confusing in order to serve a minority case, it does not belong in the core path. Make it opt-in, an adapter, or out of scope.

### 1.2 Architecture: Hexagonal (Ports & Adapters)

Where a component has a clear functional core with at least one port and one adapter, Tandem uses the **Hexagonal (Ports & Adapters)** architecture. The core holds the pure logic and *defines* the ports (interfaces); technology-specific modules are *adapters* that implement them. The invariant: **adapters depend on the core; the core never depends on an adapter.** This is the shape of Tandem's modules:

| Hexagonal role | Tandem |
|---|---|
| Functional core | `tandem-core`: models, contracts, pure logic (bucket hash, status state machine); zero external runtime deps |
| Ports (defined by the core) | Write side: `OutboxRepository`. Relay side: `OutboxStore`, `BucketCountStore`, `OutboxDispatcher` (publish). Format: `MessageEncoder`, `PayloadSerializer`, `TopicRouter`. Observability: `TandemMetrics`, `TracePropagator`, `TandemSpanRecorder` (all three default to no-op). Operations: `OutboxQuery`, `RelayQuery`, `ReplayService`, `DiscardService`, `RelayControl` |
| Driven (outbound) adapters | `tandem-jdbc` (JDBC persistence and the relay engine), `tandem-kafka` and `tandem-rabbitmq` (publish, each with its message format), `tandem-cloudevents` (the CloudEvents envelope both share), `tandem-test` `InMemoryOutbox` (in-memory persistence) |
| Driving (inbound) adapters | `tandem-spring-producer` usage tiers (template, annotation, Spring events); `tandem-admin` REST layer over the operations ports |
| Observability adapters | `tandem-micrometer` (metrics), `tandem-tracing-otel` (trace capture and relay spans) |

Two consequences:

- **Testability** (a primary payoff): the core is exercised against the in-memory adapter (`InMemoryOutbox`) with no database, matching the no-mocks testing approach.
- **Pragmatic boundary** (Pareto, §1.1): apply hexagonal only where a real core/port/adapter split exists. Do not impose port-and-adapter ceremony on modules with no swappable boundary (e.g. the BOM, the benchmark harness): that would be complexity for its own sake.

### 1.3 Minimal client footprint

The part of Tandem the **client application must import**, the **write-side** (the outbox INSERT; §3.2), must carry the **minimum possible external dependencies, ideally none**.

- `tandem-core` has **zero runtime dependencies** and stays that way.
- The write-side built on it (core + the JDBC insert in `tandem-jdbc`) must not drag in heavy transitive libraries: **no broker client, no CloudEvents SDK, no tracing library, no mandatory JSON binding, and no Spring unless the user opts into a Spring tier.** JDBC itself is the JDK's `java.sql` (not an external dependency); the client supplies the `DataSource`.
- Everything that *requires* an external dependency (the broker clients, the CloudEvents SDK (§4.8), tracing adapters (§7.1), the planned stream-processing adapters (§9)) lives on the **relay / optional side**, never on the client path.
- Where the write-side genuinely needs a library (e.g. JSON serialization of the payload), prefer the **client's already-present one** (a `provided`/optional dependency) or a **pluggable SPI with no forced default**, rather than bundling a heavy transitive tree.

**Why:** the client must not inherit Tandem's delivery-side dependencies, which would risk version conflicts with its own libraries (dependency hell) and bloat its artifact. This reinforces the split deployment topology (§3.2) and the zero-dependency-core rule, and is a hard constraint on every write-side LLD.

### 1.4 Backward & forward compatibility: every contract, not just the API

Every long-lived contract (the REST Admin API, the `tandem_*` schema, the published CloudEvents envelope and headers) evolves **additively only**: new optional columns, fields, endpoints and extension attributes, never a removal, rename, retype or changed identifier. A breaking change is a new major version (`/v2`, a versioned migration). **Readers are tolerant**: SQL selects named columns and tolerates extra ones, consumers ignore unknown headers and extension attributes, REST readers ignore unknown fields and enum values and schemas stay open. This is structural, not a nicety: in the split topology (§3.2) client, relay and admin run at different versions on the same database and event stream, so every rolling upgrade mixes versions. Full rules and gates: [HLD-api-stability.md](HLD-api-stability.md) §7, §5.

---

## 2. Problem Statement

### 2.1 The Double Write Problem

Writing a state change to a relational database *and* publishing an event to Kafka are two independent I/O operations with no shared transaction coordinator. The naive approach:

```
BEGIN TX
  UPDATE aggregate ...
COMMIT TX
producer.send(event)          ← crash here → event lost
```

Or reversed:

```
producer.send(event)          ← crash here → event sent but DB not updated
BEGIN TX
  UPDATE aggregate ...
COMMIT TX
```

Both orderings produce permanent divergence between database state and the event stream.

### 2.2 Why 2PC Is Not the Answer

Distributed two-phase commit (XA transactions) is theoretically correct but impractical:
- Kafka's producer does not support XA
- 2PC is a distributed availability risk: one slow participant blocks all
- Most JDBC connection pools and ORMs do not support XA in production configurations

### 2.3 The Outbox Solution

The outbox pattern eliminates the dual write by making the event write part of the same local transaction as the domain mutation:

```
BEGIN TX
  UPDATE aggregate SET ... WHERE id = ?
  INSERT INTO tandem_outbox (aggregate_id, payload, ...) VALUES (...)
COMMIT TX                        ← both or neither, guaranteed by DB ACID
```

A separate **relay** reads committed outbox rows and publishes them to the broker. If the relay crashes after publishing but before marking the row `DONE`, the row is published again once its lease expires: a **duplicate**, not a divergence. Consumers handle duplicates (idempotent processing, or deduplication on the event id, `ce_id`, unique by construction and present on every event, unlike the optional `seq`).

Ordering within an aggregate additionally needs concurrent writers to that aggregate to be serialized, by the domain's own lock or by Tandem's opt-in `lockedWrite()`; §4.2 states the precondition and the `seq` the application may attach to each event.

### 2.4 When the pattern is needed, and why it is skipped (and where Tandem fits)

The outbox is essential for one specific class of service: those whose emitted events drive *other services' state* (sagas, inventory, payments: anywhere a lost or phantom event causes divergence). It is *not* needed for best-effort eventing (analytics, notifications, cache invalidation). Even where it is needed, teams often skip it:

- **The risk is invisible and deferred.** The naive `save(); publish();` works almost always; divergence appears only on partial failure and is easily misdiagnosed as a fluke. The cost of skipping the outbox is probabilistic and late; the cost of adopting it is upfront and certain.
- **"Idempotent consumers" are mistaken for the guarantee.** Deduplication handles *duplicates*; it does nothing about *lost events / divergence*, which is the actual double-write failure.
- **It looks trivial but is full of traps.** "Write a row and poll it" hides `SKIP LOCKED` contention, per-aggregate ordering under concurrent writers, mark-DONE-only-after-ack, producer reordering, poison messages, and lease failover. Naive versions appear to work; the bugs surface rarely and are hard to attribute.

**Where Tandem fits:** a team that already has a relational database and Kafka, wants no separate CDC or Connect cluster to operate, and needs the traps above handled rather than rediscovered. Tandem's answer is a library whose guarantees are stated and tested: per-aggregate order kept under failover and multiple relay instances (§4.3, §6.1), order violations reported rather than silent (§7), a poison message that blocks its aggregate and nothing else (§4.6), and a write-side that adds no dependency to the client (§1.3).

---

## 3. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Application Process                          │
│                                                                     │
│  ┌──────────────┐   same TX   ┌──────────────────────────────────┐  │
│  │  Domain Code │────────────▶│  tandem_outbox (PostgreSQL)      │  │
│  │  (aggregate  │             │  id, aggregate_id, seq, payload, │  │
│  │   mutation)  │             │  status, locked_by, ...          │  │
│  └──────────────┘             └────────────────┬─────────────────┘  │
│                                                │                    │
│  ┌─────────────────────────────────────────────▼─────────────────┐  │
│  │               WorkerPool  (tandem-jdbc)                       │  │
│  │                                                               │  │
│  │  Worker A      Worker B      Worker C    ...                  │  │
│  │  (buckets 0..)  (buckets ..)  (buckets ..)                    │  │
│  │                                                               │  │
│  │  Aggregates → fixed virtual buckets (by hash);                │  │
│  │  each bucket owned by one worker → its rows ORDER BY id       │  │
│  │                                                               │  │
│  └────────────────────────────┬──────────────────────────────────┘  │
│                               │                                     │
│  ┌────────────────────────────▼──────────────────────────────────┐  │
│  │               KafkaRelay  (tandem-kafka)                      │  │
│  │                                                               │  │
│  │  producer.send(topic, key=aggregate_id, value=payload)        │  │
│  │  await ack (acks=all, enable.idempotence=true)                │  │
│  │  UPDATE tandem_outbox SET status=DONE                         │  │
│  └────────────────────────────┬──────────────────────────────────┘  │
└───────────────────────────────┼─────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │    Apache Kafka       │
                    │  (partitioned by      │
                    │   aggregate_id key)   │
                    └───────────────────────┘
```

> **This diagram shows the embedded topology with the Kafka adapter**: the relay runs in the same process as the client. The relay (and the Admin API) can also run as **standalone processes**; only the write-side (the outbox INSERT) must run inside the client. See §3.2. With `tandem-rabbitmq` the publish box speaks AMQP 0.9.1 instead (§4.4).

### 3.1 Module Dependency Graph

```
tandem-core             zero external runtime deps; defines models + ports
tandem-jdbc   ──▶ core   JDBC adapter: outbox INSERT + the relay engine (poll/lease/cleanup; NO broker)
tandem-cloudevents ─▶ core   the CloudEvents envelope, with no transport binding of its own
tandem-kafka  ──▶ cloudevents   Kafka publish adapter (implements the OutboxDispatcher port)
tandem-rabbitmq ─▶ cloudevents  AMQP 0.9.1 publish adapter (same port; its own version, LLD-rabbitmq §9)

# Spring autoconfig: split by role so the client can avoid the broker (§3.2); no aggregator
tandem-spring-producer  ──▶ tandem-jdbc                  write-side tiers (client; NO broker)
tandem-spring-relay     ──▶ tandem-jdbc                  relay autoconfig; the publish adapter is
                                                         optional and wired if present, never carried
tandem-relay (runnable) ──▶ tandem-spring-relay          prebuilt standalone relay app (own version)

# Optional operations and observability
tandem-admin       ──▶ tandem-jdbc   Admin API REST layer (§7.2)
tandem-micrometer  ──▶ core          TandemMetrics on a Micrometer MeterRegistry (§7)
tandem-tracing-otel ─▶ core          OpenTelemetry trace capture and relay spans (§7.1)
tandem-cli (Go)                      Admin API client, outside the Gradle build (own version)

tandem-bom              version alignment only, no code
tandem-test   ──▶ core   InMemoryOutbox + TandemTestContainer (+ optional tandem-jdbc/kafka)

# Designed, not built: causal-ordering adapters (§9)
tandem-kafka-streams ──▶ core   (Kafka Streams TimestampExtractor for the Lamport header)
tandem-flink         ──▶ core   (Flink TimestampAssigner/WatermarkStrategy for the Lamport header)
```

`tandem-core` is the only module with zero external runtime dependencies; all others depend on it.

The client's write-side offers four optional tiers, from lowest to highest abstraction: plain (`OutboxRepository.insert()`), template, annotation and Spring events. The tiers, their mechanics and the correctness rules of the two highest are in [LLD-spring-producer.md](LLD-spring-producer.md) §1, §3 to §5.

### 3.2 Deployment topology & coordination mode: write-side in the client, relay embeddable or standalone, single or lease-coordinated

Only the **write-side** (the outbox INSERT) must run inside the client, because it joins the domain transaction. Everything else (polling, publishing, marking `DONE`, lease, retry, poison handling, cleanup, the Admin API) is DB-coordinated and runs embedded or standalone.

A relay deployment is described by two independent axes:

- **Location:** embedded in the client (default) or split into its own deployable (opt-in), so the client carries no broker client and the two have independent lifecycles.
- **Coordination:** `SINGLE` (default, one instance owns all buckets, no coordination table) or `LEASE` (opt-in, bucket ownership partitioned across instances through `tandem_bucket_lease`).

**Running more than one relay instance requires `LEASE`.** Without it nothing is corrupted or reordered (the row carries ordering and single-claim exclusivity), but every instance polls every bucket and the write-side ordering detector (§7) largely goes blind. The mode is declared, not auto-detected, because an instance cannot discover its peers without the table `LEASE` provides.

Ordering and all delivery guarantees are identical across topologies: they belong to the DB, the hash-sharding and the publish adapter's config (§4.4), not to where the relay runs.

The combinations, the cost of the `SINGLE` misconfiguration and the module support are in [HLD-relay-engine.md](HLD-relay-engine.md) §1.

---

## 4. Key Architectural Decisions

### 4.1 Per-Aggregate Ordering, Not Global

**Decision:** Events are ordered within an `aggregate_id`, not across all aggregates.

**Rationale:** Global total ordering requires serializing all writes through a single sequence — this destroys parallel throughput and is unnecessary. Two events on `Order#42` must be ordered; events on `Order#42` and `Customer#7` have no causal relationship and can be processed concurrently. This maps directly to Kafka's partition-key model.

**Implication:** Cross-aggregate ordering is not provided by default. Consumers that need it implement their own correlation logic; an opt-in Lamport-clock capability is designed but not built (§9).

### 4.2 Ordering Established at Write Time

**Decision:** An aggregate's event order is fixed inside the domain transaction, by serializing its writers, not reconstructed by the relay. The relay publishes in that order (`id` order within the aggregate).

**Rationale:** The relay cannot reconstruct an order that was never imposed at the source; the only correct place to serialize per-aggregate writes is where the aggregate mutation happens.

`seq` is the application's own number for an event and is optional. It is **not** the relay's ordering key (the claim orders by `id`, §6); `UNIQUE(aggregate_id, seq)` is a safety net against a write-side bug. A message states one of two modes and there is no default: `seq(long)` supplies the aggregate's number (strongest ordering detection), `unsequenced()` gives the row no number. Building a message that states neither fails.

`lockedWrite()` is an opt-in, per-message flag: the write-side adapter takes a transaction-scoped advisory lock on the aggregate before its insert, so concurrent writers to it wait.

**Hard precondition.** Writers to one aggregate must be serialized, and the lock must be taken before the outbox row is inserted (with an ORM, flush first). Otherwise rows reorder silently in the data, and only the relay's `tandem.outbox.order_violation.count` (§7; [HLD-seq.md](HLD-seq.md) §6) reports it, partly.

Measurements: [HLD-seq.md](HLD-seq.md) §3; the two mechanisms and the choice of mode: §4; detection: §6.

### 4.3 Bucket-Sharded Relay Preserves Ordering

**Decision:** Aggregates are partitioned into a fixed, large number of virtual buckets (`B`, e.g. 256). The bucket is computed in Java at insert with a 64-bit FNV-1a hash of `aggregate_id`, so it is identical across DB engines and versions. Each bucket has exactly one owner at a time, so an aggregate's events are published in `id` order with no per-aggregate lock. `B` is fixed once and never changes, so changing the worker count never needs a schema migration.

**Rationale:** Structural exclusivity removes the fragility of a per-aggregate lock and makes the failure mode loud: an uncovered bucket stalls and `lag.age_seconds` climbs, which is alertable. For a library whose primary contract is ordering, fewer silent ways to reorder is the decisive property.

Instances are assigned buckets by the coordination mode (`SINGLE` or `LEASE`, §3.2). Prior art, the rejected alternatives and the membership detail are in [HLD-relay-engine.md](HLD-relay-engine.md) §2.

### 4.4 A Publish Adapter Must Be Configured for No Loss and No Reordering

**Decision:** every publish adapter must be configured so a message is neither lost nor reordered, and **fails fast** (`TandemConfigurationException` at startup) if an operator weakens a setting the guarantee rests on. On Kafka that is `acks=all` and `enable.idempotence=true`; on AMQP 0.9.1 it is publisher confirms, persistent delivery and the `mandatory` flag.

**Rationale:** retried batches can be reordered even from one thread unless the producer is idempotent, and a confirm that guarantees nothing would let a row be marked DONE for a lost message (§4.5). Publish order per aggregate is the relay's guarantee on every adapter; on AMQP, consumer-observed order is the operator's queue arrangement. See [LLD-kafka.md](LLD-kafka.md) §1 and [LLD-rabbitmq.md](LLD-rabbitmq.md) §1, §7.

### 4.5 Mark DONE Only After the Broker Acks

**Decision:** `status=DONE` is written to the database only after the broker has durably acknowledged the message: a producer ack under `acks=all` on Kafka, a publisher confirm for a persistent message on AMQP.

**Rationale:** The failure modes are asymmetric:
- Mark DONE before ack, then the broker unavailable → **event permanently lost**
- Mark DONE after ack, relay crashes before marking → **duplicate on restart**, recoverable

Duplicates are a known, managed outcome. Data loss is not.

### 4.6 Poison Messages Block the Aggregate, Not the Relay

**Decision:** If an event fails after N retry attempts, its `status` is set to `FAILED`. The relay stops processing subsequent events for that `aggregate_id` until the failed message is resolved.

**Rationale:** Skipping a failed message and publishing the next would violate happens-before for that aggregate. The ordering invariant is the primary contract of the library; it must not be silently broken under error conditions.

**Operator path:** Failed messages are visible via metrics (`tandem.outbox.failed.count`, and `tandem.outbox.blocked.count` for the rows queued behind them) and are resolved by a replay or, acknowledging the ordering break, a discard (§5.3, §7.2).

### 4.7 Immutable Rows, Deferred Cleanup

**Decision:** Outbox rows are never updated in their event content and never deleted on delivery. Successful rows are marked `DONE`; the relay's maintenance job deletes terminal rows (`DONE`, `DISCARDED`) in batches once they are older than the retention window, and time-partitioning on `created_at` is an opt-in alternative for high volume (LLD-jdbc §3.7).

**Rationale:**
- Row-by-row `DELETE` under high write rates causes table bloat and index churn
- Immutable rows make replay trivial: reset `status=PENDING, attempts=0`
- Audit trail is preserved for the retention window (default 14 days)

### 4.8 CloudEvents as the Publication Format

**Decision:** the relay publishes **CloudEvents 1.0** in **binary content mode** by default, behind a replaceable message format; a raw passthrough encoder (`RawMessageEncoder`) is the opt-in escape hatch. Formatting is a **relay-side** concern: the client write-side never depends on CloudEvents, it only captures the event `type`.

**Rationale:** a standard envelope is interoperable with the CNCF ecosystem and exposes routing metadata without deserializing the payload, while `partitionkey` and `subject` map onto `aggregate_id`, so per-aggregate ordering is unchanged. Mapping, content modes, extensions and event versioning: [HLD-cloudevents.md](HLD-cloudevents.md); other envelopes: [HLD-alternative-envelope.md](HLD-alternative-envelope.md).

---

## 5. Data Model

### 5.1 Outbox Table (PostgreSQL)

**The authoritative definition is the Liquibase changelog** at `schema/postgres/changelog/`, from
which the flat `schema/postgres/tandem-baseline.sql` an operator applies is generated (LLD-jdbc §6);
Tandem ships the changelog and does not run migrations itself. What follows is a **deliberate
excerpt**, not a copy: the columns that carry a design decision, so the rest of this document can
refer to them. Everything else, delivery state and the operator-facing columns, is elided here and
listed in §5.2. A full transcription would only drift.

```sql
CREATE TABLE tandem_outbox (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aggregate_id    VARCHAR(255) NOT NULL,   -- Kafka message key; the ordering scope
    aggregate_type  VARCHAR(255) NOT NULL,   -- routes to the Kafka topic (§5.2)
    bucket          SMALLINT     NOT NULL,   -- Math.floorMod(fnv1a64(aggregate_id), B), computed in Java; §4.3
    seq             BIGINT,                  -- the application's number for the event; NULL when the row declares none (§4.2)
    payload         JSONB        NOT NULL,   -- JSON only (§5.2)
    status          SMALLINT     NOT NULL DEFAULT 0,
    -- 0 = PENDING, 1 = IN_FLIGHT, 2 = DONE, 3 = FAILED, 4 = DISCARDED
    -- … plus type, headers, the delivery-state columns (locked_by, locked_until, attempts,
    -- replays, last_error, next_attempt_at, created_at) and the operator-facing
    -- discard_reason / correlation_id, all of them listed in §5.2
    UNIQUE (aggregate_id, seq)               -- the per-aggregate ordering safety net (§4.2); inert for a
                                             -- row with no seq, since PostgreSQL treats NULLs as distinct
);
```

**Indexes.** All but one are **partial** (restricted to the statuses the relay and the metrics tick
query constantly), so they stay small while `DONE` rows accumulate between cleanup passes. The index
table and the reason the correlation index is not partial are in LLD-jdbc §1 and §1.1.

### 5.2 Column Semantics

The full semantics of each column are in LLD-jdbc §1.2. In one line each:

| Column | Purpose |
|---|---|
| `id` | Surrogate key; global tie-break for the relay's `ORDER BY` |
| `aggregate_id` | Business identity of the aggregate; Kafka message key |
| `aggregate_type` | Routes to the Kafka topic (`Order` → `order-topic` by default) |
| `type` | CloudEvents `type` (§4.8) |
| `bucket` | Virtual bucket, computed in Java at insert; the unit of worker ownership (§4.3) |
| `seq` | The application's number for the event, or `NULL`; enforced by `UNIQUE(aggregate_id, seq)` (§4.2) |
| `payload` | Event data, stored as `JSONB`: it must be valid JSON, and a `BYTEA` column is not supported |
| `headers` | Optional Kafka headers, including the payload's `content-type` |
| `status` | The state machine of §5.3 |
| `locked_by`, `locked_until` | Worker identity and lease expiry, for lease-based failover |
| `attempts`, `next_attempt_at` | Retry count of the current delivery round and the earliest next retry (backoff) |
| `replays` | How many times an operator replayed the row; survives a replay, unlike `attempts` (§8) |
| `last_error` | Last delivery failure, for operators only (§8) |
| `created_at` | Insertion time, for lag metrics and retention cleanup (§4.7) |
| `discard_reason` | Reason an operator gave when discarding a `FAILED` row (HLD-admin-api §6.1) |
| `correlation_id` | Searchable copy of `headers['correlation-id']` (HLD-tracing §4) |

### 5.3 Status State Machine

```
         ┌─────────┐
         │ PENDING │  (status = 0)
         └────┬────┘
              │ worker acquires lease
              ▼
         ┌──────────┐
         │ IN_FLIGHT│  (status = 1)
         └────┬─────┘
              │                      │ attempts < max_attempts
     ack OK   │                      ▼
              │              ┌───────────────┐
              │  error ──────▶  backoff wait │
              │              └───────┬───────┘
              │                      │ next_attempt_at elapsed
              │                      ▼
              │              ┌─────────┐
              │ attempts=max ▶  FAILED │  (status = 3)
              │              └────┬────┘
              │                   │  ↑ blocks aggregate processing
              │                   │  admin discard (acknowledged ordering break)
              │                   ▼
              │              ┌───────────┐
              │              │ DISCARDED │  (status = 4)
              │              └───────────┘
              │                   ↑ not polled, does NOT block the aggregate
              ▼
         ┌──────┐
         │ DONE │  (status = 2)
         └──────┘
              │ cleanup job (batch delete or partition drop)
              ▼
           (gone)
```

`DISCARDED` (4) is reachable **only** via the Admin API discard operation on a `FAILED` row,
with an explicit ordering-break acknowledgement (HLD-admin-api). A discarded row is never
polled and is **not** counted by the head-of-chain check (§6, statuses 0/1/3), so it unblocks
the aggregate. It is otherwise immutable (subject to the same cleanup/retention as `DONE`).

**Replay edges (not drawn above):** `ReplayService` / the Admin API can reset a `DONE` (2) or
`FAILED` (3) row back to `PENDING` (0): `DONE → PENDING` and `FAILED → PENDING`, resetting
`attempts`, `next_attempt_at` and the lease, counting the replay in `replays` and keeping
`last_error` (§8). These are the only backward transitions;
`DISCARDED` is terminal and is never replayed.

### 5.4 MySQL Considerations

The MySQL port is not built (LLD-jdbc §5 specifies it). Its design claim holds in two statements: the claim stops being a single atomic statement, because MySQL has no `UPDATE … RETURNING`, and **the relay must run at `READ COMMITTED`**, as it always has on PostgreSQL, since MySQL's `REPEATABLE READ` default makes the relay scale negatively with no error to reveal it. The measurements, the type mappings and the statement rewrites are in LLD-jdbc §5.

### 5.5 The Other Tables Tandem Owns

`tandem_outbox` is the one every deployment revolves around, but it is not the only table Tandem
creates. The boundary matters as much as the contents: **Tandem writes only its own `tandem_*`
tables and never a domain table** (§9 records the same rule for the causal-ordering clock).

| Table | Present when | Purpose |
|---|---|---|
| `tandem_outbox` | always | §5.1 |
| `tandem_meta` | always | Cross-cutting key/value settings and state, keyed by name |
| `tandem_bucket_lease` | `LEASE` coordination only | Per-bucket ownership under a renewable lease (§3.2, §4.3) |
| `tandem_relay_member` | `LEASE` coordination only | Relay-instance presence, so the fair-share split rebalances on a plain scale-up and not only on failover (§4.3) |
| `tandem_aggregate_clock` | *(never: §9 is designed, not implemented; no clock table ships today)* | Lamport clock store, kept in a `tandem_*` table rather than on the client's aggregate row (§9) |

`tandem_meta` is the one place a `SINGLE`-mode deployment can be reached at all, which is why settings
share it instead of getting tables of their own; its keys are explained in LLD-jdbc §1.3.

---

## 6. End-to-End Flow

The write-side (application thread) and the relay communicate only through committed outbox rows, so the relay portion runs embedded or standalone (§3.2) with no change to the steps:

1. **Write.** In the domain transaction, the application serializes writes per aggregate, updates its own state and INSERTs the outbox row (the bucket is computed by `tandem-jdbc`), then commits.
2. **Claim.** Each worker, owning a subset of the buckets (§4.3), claims **in one statement** the head of each aggregate's pending chain in its buckets: a row is claimable only when no earlier row of the same aggregate is `PENDING`, `IN_FLIGHT` or `FAILED`, using `FOR UPDATE SKIP LOCKED`. Per-aggregate order is therefore structural.
3. **Dispatch.** The claimed rows are one per aggregate, hence independent: they are sent concurrently on one async producer.
4. **Ack.** A row is marked `DONE` only after the broker acks (§4.5).
5. **Failure.** A failed row is retried with backoff (`PENDING` plus `next_attempt_at`) until `max_attempts`, then becomes `FAILED`, which blocks that aggregate (and only that aggregate) until it is resolved (§4.6).

### 6.1 Lease Failover

If a worker crashes while holding `IN_FLIGHT` rows, a periodic reclaim job returns the rows whose lease (`locked_until`) has expired to `PENDING` (or to `FAILED` once attempts are exhausted). A reclaim counts as an attempt. Delivery stays at-least-once, at the cost of possible duplicates for the reclaimed batch.

The claim statement, the poll loop and the reclaim SQL are in [HLD-relay-engine.md](HLD-relay-engine.md) §3.

---

## 7. Monitoring

Metrics are emitted through a **`TandemMetrics` port** (`tandem-core`, **no-op by default**), so core and `tandem-jdbc` never depend on a metrics library. The optional **`tandem-micrometer`** adapter binds it to a Micrometer `MeterRegistry` and is wired only where the relay runs, so the client write-side never inherits Micrometer (§1.3). The metric names are a contract. The key signals:

- `tandem.outbox.lag.age_seconds`: age of the oldest PENDING row, the critical lag signal.
- `tandem.outbox.blocked.count`: PENDING rows stuck behind a `FAILED` row of the same aggregate.
- `tandem.outbox.failed.count`: rows in `FAILED` right now.
- `tandem.outbox.order_violation.count`: events published behind an already published one for the same aggregate.
- `tandem.outbox.workers.cycle_age_seconds`: time since the slowest live worker last completed a claim cycle.

The rule that matters most: **`lag.age_seconds` high with `blocked.count == 0` means the relay is stalled or under-provisioned**; without the second half the alert latches on after the first poison message. Any increase of `order_violation.count` is a write-side bug (§4.2), and the counter under-reports by construction, so zero is not proof. The full catalogue, the remaining alerting rules and the absent-relay detection are in [HLD-monitoring.md](HLD-monitoring.md) §1–§5.

### 7.1 Trace & Correlation Propagation (optional, off by default)

The event is produced in the domain transaction (trace context live) but sent later by the relay (context gone), so propagation is split in two. At produce time the W3C `traceparent`/`tracestate` and a `correlation-id` are captured into the existing `headers` column; the relay already publishes `headers` as message headers, so propagation needs no relay change and no tracing library in core. A `TracePropagator` port (no-op by default) does the capture, and it is off by default with zero cost when off. An optional relay span is emitted one per record. Full design: [HLD-tracing.md](HLD-tracing.md) §1–§9.

### 7.2 Admin API (optional, off by default)

An optional REST operations layer over the outbox and the relay (read, replay, discard, pause/resume, bucket control). It is built **contract-first**: the OpenAPI document ([admin-api.openapi.yaml](admin-api.openapi.yaml)) is the source of truth, reviewed before the implementation. It is off unless `tandem.admin.enabled` is set, and authentication is the host's job: Tandem ships the endpoints, not the credentials. Operations are core ports implemented by `tandem-jdbc`, and REST is a driving adapter in the optional `tandem-admin` module. It runs embedded or standalone, needing only access to the outbox database, because the database is the coordination point. `tandem-cli` is a client of the same contract. Full design: [HLD-admin-api.md](HLD-admin-api.md) §1–§6.

---

## 8. Replay

Replay resets `DONE` or `FAILED` rows to `PENDING` so the relay re-publishes them. It is safe because the event is immutable (only delivery state changes, never `payload`, `headers` or `seq`), the row keeps its bucket so order is preserved by the head-of-chain claim, and consumers dedupe on the unchanged event identity `(ce_source, ce_id)`. `last_error` survives a replay, and `replays` counts operator replays on the row. A `ReplayService` port (`tandem-core`, implemented by `tandem-jdbc`) wraps the reset and backs the Admin API's replay endpoints. The reset SQL and its rationale are in [HLD-admin-api.md](HLD-admin-api.md) §6.2, §6.1 and §3.

---

## 9. Cross-Aggregate Causal Ordering (Optional)

> **Status: designed, not implemented.** Nothing of it ships (no type, header, column, clock table or engine adapter), and there is **no way to enable it**. Full design, and what building it adds: [HLD-causal-ordering.md](HLD-causal-ordering.md) (start at §0).

By default Tandem orders events only within an aggregate (§4.1). Some consumers need to apply events from *different* aggregates in an order that never shows an effect before its cause — a materialized view folding several aggregates into one global timeline being the canonical case. For those, the design adds an **opt-in** per-aggregate **Lamport clock** producing a total order consistent with cross-aggregate causality.

**What it would guarantee:** if event A happened-before event B (across any aggregates), then `lamport(A) < lamport(B)`. The converse does **not** hold — Lamport values cannot *detect* concurrency, only impose a causally-consistent order. Strict global total ordering and vector-clock concurrency detection are out of scope.

### 9.1 `seq` vs `lamport`

| | `seq` | `lamport` |
|---|---|---|
| Scope | Single aggregate | Across all aggregates |
| Purpose | Order within one aggregate | Causally-consistent global order |
| Owner | The application (the aggregate's number for the event) | Tandem (managed clock) |
| Presence | Optional: absent on an `unsequenced()` row (§4.2) | Only when causal ordering is enabled |
| Comparable across aggregates? | No | Yes |

The two coexist: `seq`, where supplied, keeps the `UNIQUE(aggregate_id, seq)` safety net and the ordering detection (§8); `lamport` is an additional, optional ordering key.

### 9.2 The architectural decisions

Everything else — the merge mechanism, the consumer's buffering burden, the engine landscape, and the future `tandem-projection` inbox — is in [HLD-causal-ordering.md](HLD-causal-ordering.md). Only the decisions that bind the rest of this document are recorded here:

- **The clock lives in a `tandem_*` table**, never on the client's aggregate row (design §3.1). A `lamport_clock` column on a domain table was rejected: it would intrude on the client's schema *and* force Tandem to write tables it does not own. The boundary holds: Tandem writes only its own `tandem_*` tables (§5.5), the clock table among them.
- **Ship (a) clock + propagation and (b) the engine adapters together** (design §7). (a) alone writes a number into a Kafka header that no consumer can act on, so it delivers nothing on its own — "implement causal ordering" therefore includes two new modules, `tandem-kafka-streams` and `tandem-flink`.
- **Tandem supplies the ordering key, never the reordering engine** (§1.1). No mainstream stream processor does *causal* reordering from an application clock; they do *event-time* reordering, and the adapters simply feed them the Lamport value in place of a timestamp. That is correct for ordering but breaks every time-based semantic of those engines — windows, grace periods, retention.
- **Delivery semantics are unchanged.** At-least-once still holds and consumers must still deduplicate on the event id; a causal clock orders events, it does not deliver them.

## 10. Non-Functional Requirements

> The throughput and latency targets are verified by the load-testing plan: [HLD-load-testing.md](HLD-load-testing.md). That plan also flags refinements these targets need to be testable (a hardware baseline, a reference payload size, latency percentiles beyond the median, and precise definitions of "normal load" and "sustained").

All throughput/latency targets are stated against the **reference baseline** (single host ≥ 8 cores / ≥ 32 GB / NVMe, PostgreSQL 16, single KRaft broker co-located, `N=8`, `batch_size=100`, **1 KB JSON payload**, `acks=all` + `enable.idempotence=true`) defined in [HLD-load-testing.md](HLD-load-testing.md) §5. The numbers are meaningless detached from that baseline.

| Requirement | Target |
|---|---|
| Throughput | Sustain ≥ 10k events/s **per shard** (≈80k/s aggregate at `N=8`) on the reference baseline, where *sustained* = rate held ≥ 10 min with `lag.age_seconds` flat (not growing) **and `blocked.count` == 0** — a run containing even one terminally failed row makes the age climb for ever regardless of throughput, so the flatness criterion is only meaningful with nothing blocked (§7) |
| Relay latency — median | `COMMIT` → broker ack **p50 < 200 ms** at *normal load* (≈50% of measured sustainable max). Runtime-verifiable via the `tandem.outbox.publish.latency` metric (§7) — an `INSERT`→ack approximation of this `COMMIT`→ack target, not an exact measurement of it |
| Relay latency — tail | `COMMIT` → broker ack **p99 < 1 s** at normal load. Same metric and caveat as above |
| Ordering guarantee | Strict per-aggregate, best-effort cross-aggregate; **zero per-aggregate ordering violations** under all load scenarios |
| Delivery semantics | At-least-once; consumers must be idempotent; **zero lost events** under all load scenarios |
| Java compatibility | Java 17+ (LTS) |
| DB compatibility | PostgreSQL 14+ (primary; 14, 16 and 18 CI-verified; the floor rises only by decision, [HLD-api-stability.md](HLD-api-stability.md) §2), MySQL 8.0+ (secondary; specified, not yet built: §5.4). Managed and PostgreSQL-derived engines, and the engines permanently out of scope for want of `SKIP LOCKED`, are stated in [guide/compatibility.md](../guide/compatibility.md) |
| Kafka compatibility | Kafka client 3.x |
| Spring Boot | **3.x and 4.x** autoconfiguration (see §10.1); usable without Spring |
| Dependency footprint | `tandem-core` zero runtime deps; the client-imported write-side carries minimal/ideally-zero external deps (§1.3); no mandatory Spring dependency |

### 10.1 Spring Boot 3.x / 4.x compatibility strategy

**Decision:** each Spring module is **one artifact serving Boot 3.x and 4.x**, compiled against the 3.x baseline with Spring `compileOnly`, so the consumer's own Boot supplies the version at runtime.

**Rationale:** both generations share every Spring API Tandem uses, and a split into per-generation modules would double the published surface while protecting no invariant. Because one jar claims two generations, a dual-line test matrix in the build is part of the design. Mechanism, matrix and fallback: [LLD-spring-config.md](LLD-spring-config.md) §1, §1.1, §1.2.

---

## 11. Comparison with Alternatives

Tandem is positioned between a hand-rolled outbox (you build and maintain every trap of §2.4) and log-based CDC (powerful, but a separate distributed system to operate). The per-alternative analysis, the stream processors as complements rather than alternatives, the trade-offs and a "when *not* to choose Tandem" section are in the companion note: [comparison.md](comparison.md).

---

## 12. Open Decisions

A settled decision is recorded in the section that states it, not here; this table lists only what is still undecided at this level.

| Area | Options | Notes |
|---|---|---|
| MySQL port | A dialect seam inside `tandem-jdbc` vs. a separate module; test matrix; gap-lock behaviour under `LEASE` with several instances | Specified and verified by experiment, not built (§5.4, LLD-jdbc §5.5, Q28) |
| Cross-aggregate causal ordering | Build it (clock + propagation and the Kafka Streams / Flink adapters together) or keep it as a design | Designed, not built (§9); its open details are the Lamport → engine timestamp mapping and header naming (HLD-causal-ordering §7, Q27) |
