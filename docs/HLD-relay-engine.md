# Tandem: Relay Engine (Design Note)

**Status:** Implemented. The relay engine of `tandem-jdbc`, as it ships.
**Companion to:** [HLD.md](HLD.md), [LLD-jdbc.md](LLD-jdbc.md)

This note is the detail behind [HLD.md](HLD.md) §3.2, §4.3 and §6: how the relay engine is deployed,
how it shards the outbox into buckets and coordinates ownership between instances, how a worker claims
and dispatches rows, and how a crashed worker's rows are recovered. The engine lives in `tandem-jdbc`.
It is not the `tandem-relay` container application, which wraps the engine and is documented in
[LLD-relay.md](LLD-relay.md). Section references written `HLD §x` point to HLD.md; bare `§x` references
point to this note.

---

## 1. Deployment topology & coordination mode: write-side in the client, relay embeddable or standalone, single or lease-coordinated

Because the database is Tandem's coordination point, only one thing *must* run inside the client application: the **write-side** (the outbox INSERT), because it participates in the domain transaction. Everything else (polling, publishing to the broker, marking `DONE`, lease/failover, retry/backoff, poison handling, and table housekeeping/cleanup) is DB-coordinated and can run **embedded in the client or as a fully standalone process**.

| Component | Where it can run | Needs |
|---|---|---|
| Write-side (outbox INSERT) | **Client only** (in the domain transaction) | DB; core + JDBC; **no broker client** |
| Relay (poll, publish, mark DONE, lease, retry, poison, cleanup) | Embedded in the client **or** standalone | DB + broker |
| Admin API ([HLD-admin-api.md](HLD-admin-api.md) §4.1) | Embedded **or** standalone | DB (relay control mediated via DB) |

**Two orthogonal axes.** A relay deployment is described by *two independent* choices — **where** the relay process runs and **how** multiple relay instances coordinate bucket ownership. They compose freely; do not conflate them.

**Axis 1 — deployment location (where the relay runs):**

- **Embedded (default — Pareto 80%).** The relay runs in-process in the client app: one deployable, simplest setup. The client depends on the broker client because it hosts the relay — fine for the common case.
- **Split (opt-in — robustness / isolation).** The relay runs as its own deployable, pointed at the client's outbox DB and the broker. Benefits:
  - **Dependency isolation** — the client depends only on the write-side (`tandem-spring-producer` → core + JDBC), with **no broker client** or its transitive tree, avoiding version conflicts with the app's own libraries.
  - **Physical separation / robustness** — relay and client have independent lifecycles, scaling, and failure domains: the client scales for request load, the relay for outbox throughput; a relay crash or GC pause does not touch request handling.
  - **No runtime coupling** — relay and client communicate only through the outbox DB. The sole shared contract is the DB *schema* (versioned), exactly as for the Admin API ([HLD-admin-api.md](HLD-admin-api.md) §4.1).

**Axis 2 — coordination mode (how concurrent relay instances share buckets):**

- **`SINGLE` (default).** The relay instance owns **all** `B` buckets in-process; no coordination table. Correct **only when exactly one relay instance** runs against the outbox. Zero extra cost — the Pareto default.
- **`LEASE` (opt-in — multi-instance).** Bucket ownership is **partitioned across instances via the `tandem_bucket_lease` table** (§2): each bucket is owned by one instance under a renewable lease, a dead instance's leases expire and survivors reclaim them. Instances also **self-register their presence** (`tandem_relay_member`) so the fair-share split rebalances on a plain scale-up, not just on failover (§2, LLD-jdbc §3.2). Correct for **any number** of concurrent relay instances. Requires the lease + member tables and a unique `instanceId` per instance.

> **Why coordination is a *declared* static option, not auto-detected.** An instance cannot reliably discover "am I one of several?" without the very `tandem_bucket_lease` table that `LEASE` provides — the detection is circular. So the operator **declares** the mode (`tandem.relay.coordination`). `LEASE` with a single instance degrades gracefully (one owner claims all `B` buckets), so turning it on "to be safe" is cheap; but `SINGLE` stays the zero-cost default so the 80% pay nothing.

**Combinations (both axes compose):**

| Deployment × Coordination | When to use |
|---|---|
| **Embedded + `SINGLE`** | The Pareto default: one client deployable, a **single** instance hosting the relay. |
| **Embedded + `LEASE`** | The client app is scaled to **N replicas** with the relay co-located — each replica hosts a relay instance and they partition buckets safely. Without `LEASE`, N embedded relays would each own all buckets: correctness (ordering, no double-claim) still holds via the DB, but every instance re-scans every bucket — wasted DB load and amplified duplicate windows, no throughput gain. `LEASE` removes the overlap. |
| **Split + `LEASE`** | The standalone relay scaled out to multiple processes for outbox throughput. |
| **Split + `SINGLE`** | A single dedicated relay process (isolation without horizontal scale). |

> **Running more than one relay instance without `LEASE` is a misconfiguration, not a corruption.** Per-aggregate ordering and single-claim exclusivity are carried by `status = IN_FLIGHT` + `FOR UPDATE SKIP LOCKED` at the row (§2, §3), *not* by bucket ownership, so multiple `SINGLE` instances never reorder or double-claim a row — they merely all poll every bucket, multiplying DB work for no gain. **It does cost one thing beyond wasted work:** every instance keeps its own in-memory ordering watermarks, so one aggregate's history is split across peers and the write-side ordering detector ([HLD-seq.md](HLD-seq.md) §6, [HLD-monitoring.md](HLD-monitoring.md) §2) goes largely blind — with no event marking the division and no way for an instance to notice. The signal that would tell you your write side is broken is the one this configuration degrades. `LEASE` is the correct answer whenever more than one relay instance runs.

The relay is **fully domain-agnostic**: it reads rows (`aggregate_id`, `aggregate_type`, serialized `payload`, `headers`) and ships them to the broker (on Kafka: topic from `aggregate_type`, key = `aggregate_id`, value = payload bytes, headers copied). It never deserializes domain types, so it needs nothing from the client's code.

**Module support.** To let the client avoid the broker dependency, the Spring write-side autoconfig is separated from the relay autoconfig (see the module graph in HLD §3.1 and LLD-base):

- `tandem-spring-producer`: write-side tiers + autoconfig (JDBC only, **no broker**) → used by the client; the only module the write-side needs in the split topology.
- `tandem-spring-relay`: relay autoconfig (JDBC); wires the Kafka adapter when `tandem-kafka` is present, or takes the application's own `OutboxDispatcher` bean (e.g. `tandem-rabbitmq`'s).
- `tandem-relay`: a prebuilt **standalone runnable** relay (Spring Boot app / container over `tandem-spring-relay`, Kafka adapter included): point it at DB + Kafka and run.

The modules split by **role only** (write-side vs. relay), not by Spring Boot generation, and there is **no all-in-one aggregator**: an application that both writes and hosts an embedded relay declares both modules, which costs one dependency line and keeps the published surface at two artifacts. The reasoning is in [LLD-spring-config.md](LLD-spring-config.md) §1 (resolves Q21).

Ordering and all delivery guarantees are **identical regardless of topology** — they are properties of the DB, the hash-sharding, and the publish adapter's config (HLD §4.4), not of where the relay process runs.


---

## 2. Bucket-Sharded Relay Preserves Ordering

**Decision:** Aggregates are partitioned into a **fixed, large number of virtual buckets** (`B`, e.g. 256), computed **in Java** by `tandem-jdbc` at insert: `bucket = Math.floorMod(fnv1a64(aggregate_id), B)` — a 64-bit FNV-1a hash over the UTF-8 bytes of `aggregate_id`, reduced with `Math.floorMod` (always non-negative, overflow-free even for the minimum hash value, and works for any `B`). `B` is fixed once and **never changed**. Each bucket is owned by **exactly one worker at a time**; a worker owns a subset of buckets. All events of an aggregate fall in the same bucket → the same worker → published in `id` order. There is **no per-aggregate lock** — exclusivity is *structural* (by partitioning), so it cannot be lost to a non-fencing lock.

> **Why the hash is computed in Java, not in SQL.** The `bucket` is stored on the row at insert, and `B` is immutable, so an aggregate's events must *always* hash to the same bucket. A DB-side hash (`hashtextextended` / `CRC32`) ties that value to one engine's hash implementation: a **major Postgres upgrade** (no cross-version stability guarantee) or a **DB-engine migration** could change the hash for new rows and split an aggregate across buckets, the exact reorder hazard of changing `B` ([q8-worker-model-decision.md](q8-worker-model-decision.md), B5). A fixed, portable Java hash (FNV-1a) is identical across engines and versions, so the bucket is stable for the life of the data. It also lets `InMemoryOutbox` (the in-memory test adapter) compute the *same* bucket as the real database.

**Instance → bucket assignment (the coordination mode, §1 axis 2):**
- **`SINGLE` (single relay instance):** the instance owns **all** `B` buckets; its N worker threads split them in-process (`bucket % workerCount`). No coordination table, no lock; coverage is all-or-nothing (process liveness). Correct only when exactly one relay instance runs.
- **`LEASE` (multi-instance):** instances claim bucket ownership via a **`tandem_bucket_lease` table** — each bucket is a row owned under a renewable lease; a dead instance's lease expires and another instance claims the bucket, so **coverage self-heals**. Instances additionally **self-register presence** in `tandem_relay_member`, and the fair-share divisor counts live members rather than bucket owners — so a newly-scaled-up instance that starts with zero buckets is still visible to the incumbent, which releases its excess and the fleet rebalances (without this, an incumbent holding every bucket would never see the newcomer and starve it — LLD-jdbc §3.2). Within an instance, its owned buckets are still split across its worker threads (`bucket % workerCount`). Ownership is queryable (the Admin API reads it for relay status) and needs no per-worker dedicated connection. A brief membership-change window where two instances transiently own a bucket is rare and harmless (head-of-chain + `SKIP LOCKED` → first deliveries stay in order, at worst an event is delivered twice, and the second copy may arrive after later events of the aggregate; HLD §4.5, §3). `LEASE` is available in **either** deployment location — co-located in a horizontally-scaled client (embedded) or across standalone relay processes (§1).

Because `B` is fixed, **changing the worker count never requires a schema migration** — only the bucket→worker assignment changes.

**Rationale:** Structural exclusivity removes the per-aggregate lock fragility (no new-insert race, no fencing concern) and makes the failure mode **loud**: an uncovered bucket simply stalls and `lag.age_seconds` climbs (alertable). For a library whose primary contract is ordering, *fewer silent ways to reorder* is the decisive property.

**Kafka partition alignment:** key = `aggregate_id` closes the full ordering chain: DB write lock → outbox `id` order → bucket → worker → Kafka partition.

**Prior art.** Virtual-bucket sharding is a long-established distributed-systems pattern, not a Tandem invention:
- **Consistent hashing with virtual nodes** — a fixed, large set of virtual partitions mapped onto physical nodes, so membership changes reassign buckets without reshuffling data. Canonically described in *Dynamo: Amazon's Highly Available Key-value Store* (DeCandia et al., SOSP 2007); used by Cassandra, Riak, and Hazelcast (which defaults to 271 partitions).
- **Single-owner partitions with rebalance** — exactly one owner per partition at a time, reassigned on membership change — as in **Apache Kafka consumer groups** (partition assignment) and **Akka/Pekko Cluster Sharding** (per-entity ordering via shard ownership).

Tandem applies the pattern to *outbox-table polling* (a bucket is an internal relay partition) and keeps the assignment **in the database** (a `tandem_bucket_lease` table) rather than in an external coordinator (§1).

> Per-aggregate dynamic claim (opaque UUID workers, advisory lock per aggregate) was analysed in [q8-worker-model-decision.md](q8-worker-model-decision.md) and **not chosen**: more elastic, but its ordering correctness is condition-dependent and lock-based, with *silent* failure modes. A single-leader sequential relay was also rejected — it forgoes the parallelism that is Tandem's reason for existing.

---

## 3. End-to-End Flow

The flow below is shown as a single sequence for clarity. The boundary after `COMMIT TX` is the DB: the **write-side** (application thread) and the **relay** communicate only through committed outbox rows, so the relay portion runs either embedded in the client or as a standalone process (§1) with no change to the steps.

```
[Application Thread]
    │
    ├── BEGIN TX (existing domain transaction)
    ├── SELECT version FROM aggregates WHERE id=? FOR UPDATE  ← serialize writes per aggregate
    ├── UPDATE aggregates SET version = version+1, ...
    ├── INSERT INTO tandem_outbox
    │       (aggregate_id, aggregate_type, type, bucket, seq, payload, headers)
    │       -- seq: the application's number for the event, or NULL (unsequenced)
    │       -- bucket is computed by tandem-jdbc; the client never sees it
    └── COMMIT TX
              │
              │  (committed row is now visible to relay)
              ▼
[WorkerPool — each worker owns a subset of the fixed virtual buckets (§2)]
    │
    ├── Poll loop — claims back-to-back while work remains; sleeps only when a claim is
    │   empty (idle backoff, NOT a per-batch throttle; §3.1 LLD-jdbc). That wait adapts:
    │   from pollIntervalFloor (10ms) after a claim that found rows, growing to
    │   pollInterval (100ms) while claims keep coming back empty, ±20% jitter.
    │   A cycle that throws backs off exponentially instead. The wait is bounded, not
    │   blind: with the opt-in wakeup (PostgreSQL, LLD-jdbc §3.10) the write-side signals
    │   the bucket it wrote inside its own transaction and the wait ends there instead.
    │
    ├── Claim, in ONE statement, the HEAD of each aggregate's pending chain in this worker's
    │   buckets (E2: never leapfrog a not-yet-DONE earlier row; this also subsumes the poison gate),
    │   plus a RUN of up to maxRowsPerAggregate - 1 PENDING rows that follow each head in its
    │   chain (LLD-jdbc §3.3). Head gate shown in its simplest form:
    │   WITH claimed AS (
    │   SELECT o.id
    │     FROM tandem_outbox o
    │    WHERE o.bucket = ANY(:my_buckets)
    │      AND o.status = 0
    │      AND (o.next_attempt_at IS NULL OR o.next_attempt_at <= now())
    │      AND NOT EXISTS (                          -- only the earliest unfinished row per aggregate
    │          SELECT 1 FROM tandem_outbox e
    │           WHERE e.aggregate_id = o.aggregate_id
    │             AND e.id < o.id
    │             AND e.status IN (0, 1, 3) )        -- PENDING / IN_FLIGHT / FAILED
    │    ORDER BY o.id
    │    FOR UPDATE SKIP LOCKED                      -- guards the brief slot-handoff window
    │    LIMIT :batch_size )
    │   UPDATE tandem_outbox SET status = 1 (IN_FLIGHT), locked_by = '<worker>',
    │       locked_until = now() + :row_lease
    │     FROM claimed WHERE tandem_outbox.id = claimed.id
    │   RETURNING <named columns>                     -- one statement on PostgreSQL (LLD-jdbc §5.1)
    │
    ▼
[KafkaRelay]
    ├── The claimed batch is ONE run per aggregate (head first) → independent runs.
    │   A run's rows go out one after another, each after the previous one's ack.
    │   Dispatch the runs with OVERLAPPING in-flight sends on one ASYNC producer
    │   (up to batch_size in flight = the per-shard concurrency window, HLD §10; a send
    │   waiting over 1 s leaves it, and rows for a stopped partition are put off, LLD-jdbc §3.4):
    │     -- wrap each row as a CloudEvent (binary mode) → ce_* headers + body (HLD §4.8)
    │     future = producer.send(                       ← async; ack on producer I/O thread
    │       topic    = TopicRouter.topicFor(record),     ← default: kebab(aggregate_type)+suffix
    │       key      = aggregate_id,                    ← = CloudEvents partitionkey
    │       value    = payload,                         ← CloudEvents data (body)
    │       headers  = ce_id, ce_source, ce_type, ce_subject, ... + headers
    │     )                                             ← acks=all, enable.idempotence
    │
    ├── On each ack (success): collect id → batched UPDATE … SET status=2 (DONE)
    │
    ├── On each failure:
    │     attempts++
    │     If attempts < max_attempts: status=0 (PENDING), next_attempt_at = now()+backoff
    │     Else:                       status=3 (FAILED)   ← this aggregate is now blocked
    │       or, if the application's failure handler gives the event up (since 1.1):
    │                                 status=4 (DISCARDED) ← this aggregate goes on (HLD §4.6)
    │
    └── Per-aggregate order is STRUCTURAL, not an inner loop: the head-of-chain claim keeps
        at most one run per aggregate claimed, its rows sent one at a time, and the rows after
        the run only become claimable once the whole run has left IN_FLIGHT (E6). A failed/retrying row stays non-DONE, so the aggregate's
        later rows stay blocked next cycle (E2/Q10) — the aggregate stops with no explicit
        break, and the worker keeps its bucket ownership.
```

### 3.1 Lease Failover

If a worker crashes while holding `IN_FLIGHT` rows, the lease expiry (`locked_until`) allows recovery:

```sql
-- Lease reclaim job (runs periodically, e.g. every 5s)
UPDATE tandem_outbox
   SET attempts = attempts + 1, last_error = 'lease expired (worker crash or stall) before ack',
       status = CASE WHEN attempts + 1 >= :max_attempts THEN 3 ELSE 0 END,   -- FAILED or PENDING
       locked_by = NULL, locked_until = NULL
 WHERE status = 1
   AND locked_until < now();
```

This ensures at-least-once delivery even across worker crashes, at the cost of potential duplicates for the reclaimed batch (up to one claimed run per aggregate, `maxRowsPerAggregate` rows, 16 by default; LLD-jdbc §3.3). If the original worker was only paused, its own copy can still reach the broker after the reclaimed row and later events of the aggregate (HLD §4.5). A reclaim counts as an attempt, so a row whose publication keeps stalling its worker ends `FAILED` instead of cycling for ever.

